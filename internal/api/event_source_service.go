package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/quantity"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// EventSourceService stores, reads and evaluates event sources
// (docs/EVENT_SOURCES.md). Its instances run on source hosts, kept by the
// source's own workflow.
//
// One namespace decides every request: the source's own (docs/ACCESS.md,
// "A request that carries a document"). A create, an update and a
// candidate's evaluation act in the namespace the source message names,
// empty meaning default; the access rows decide them there, and the
// handlers read that one field and no other.

// evaluationsPerNamespace bounds the evaluations one namespace runs at once
// on a replica: a third is refused while two run.
const evaluationsPerNamespace = 2

// inspectsPerMinute bounds the image inspections one namespace asks of a
// replica in a minute: each is an outbound fetch with the engine's registry
// credentials.
const inspectsPerMinute = 30

// maxPauseReasonBytes bounds an operator's pause reason.
const maxPauseReasonBytes = 256

// sourceAuthGuard refuses every RPC of the service where callers are not
// authenticated and the operator has not accepted that.
func (s *Service) sourceAuthGuard() error {
	if s.enforcingAuth() || s.eventSourceSettings.AllowAsserted {
		return nil
	}
	return sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonRequireAuthentication,
		"callers of this deployment are not authenticated: enforce authentication (auth.mode: enforce), "+
			"or set event_sources.allow_asserted to write, read and evaluate sources meanwhile")
}

// enforcingAuth reports whether this engine enforces authentication.
func (s *Service) enforcingAuth() bool { return s.access != nil && s.access.enforcing() }

// sourceStore is the registry, or the refusal of an engine that has none.
func (s *Service) sourceStore() (eventsources.Store, error) {
	if s.eventSources == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition,
			errors.New("this engine has no event-source store configured"))
	}
	return s.eventSources, nil
}

// sourceReadGuard is what every read passes.
func (s *Service) sourceReadGuard() (eventsources.Store, error) {
	if err := s.sourceAuthGuard(); err != nil {
		return nil, err
	}
	return s.sourceStore()
}

// sourceWriteGuard is what every write passes: authentication, then the
// feature, then a versioned deployment.
func (s *Service) sourceWriteGuard() (eventsources.Store, error) {
	if err := s.sourceAuthGuard(); err != nil {
		return nil, err
	}
	if !s.eventSourceSettings.Enabled {
		return nil, sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonDisabled,
			"event sources are off on this deployment: set event_sources.enabled")
	}
	if s.system.BuildID == "" {
		return nil, sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonRequireVersioning,
			"this deployment runs with no build id: event sources need it run as a release (ORK_BUILD_ID on ork and orker, then orkctl release promote)")
	}
	return s.sourceStore()
}

func sourceRefusal(code connect.Code, reason, sentence string) error {
	return connect.NewError(code, fmt.Errorf("%s: %s", reason, sentence))
}

// sourceNamespace is the one namespace a request is decided and acted in:
// validated by the name rule, never folded; empty is default.
func sourceNamespace(ns string) (string, error) {
	if ns == "" {
		return artifacts.DefaultNamespace, nil
	}
	if !eventsources.ValidName(ns) {
		return "", connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"namespace %q is not a namespace name (^[a-z][a-z0-9-]*$, at most %d bytes)", ns, eventsources.MaxNameBytes))
	}
	return ns, nil
}

// sourceName validates a source's name by the name rule: a request that
// names no source is a bad request, never a store failure.
func sourceName(name string) error {
	if !eventsources.ValidName(name) {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"name %q is not an event source's name (^[a-z][a-z0-9-]*$, at most %d bytes)", name, eventsources.MaxNameBytes))
	}
	return nil
}

// recheckSource decides perm again at the source a handler read: the access
// row decided at the source it read, and a source deleted and created again
// under the name between the two reads may bind another Orkflow.
func (s *Service) recheckSource(ctx context.Context, perm authz.Permission, src *orkstackv1.EventSource) error {
	allowed, err := s.mayAnswer(ctx, perm, authz.Resource{Namespace: src.GetNamespace(), Orkflow: src.GetOrkflowName()})
	if err != nil {
		return sourceStoreError(err, src.GetNamespace(), src.GetName())
	}
	if !allowed {
		return connect.NewError(connect.CodePermissionDenied, fmt.Errorf(
			"%s is not granted at Orkflow %q of namespace %q", perm, src.GetOrkflowName(), src.GetNamespace()))
	}
	return nil
}

// sourceError maps a document's refusal to its code.
func sourceError(err error) error {
	var e *eventsources.Error
	if !errors.As(err, &e) {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return err
		}
		return connect.NewError(connect.CodeInternal, err)
	}
	code := connect.CodeInvalidArgument
	switch e.Reason {
	case eventsources.ReasonLimit:
		code = connect.CodeResourceExhausted
	case eventsources.ReasonImageUnsupported, eventsources.ReasonOrkflowUnsupported:
		code = connect.CodeFailedPrecondition
	}
	return connect.NewError(code, e)
}

// sourceStoreError maps a registry failure to its code: nothing a store
// failed at is ever answered as a success or as absent.
func sourceStoreError(err error, namespace, name string) error {
	var unreadable *eventsources.UnreadableError
	switch {
	case errors.Is(err, eventsources.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, fmt.Errorf("event source %q not found in namespace %q", name, namespace))
	case errors.Is(err, eventsources.ErrNameTaken):
		return connect.NewError(connect.CodeAlreadyExists, fmt.Errorf("namespace %q already has an event source named %q", namespace, name))
	case errors.Is(err, eventsources.ErrChanged):
		return connect.NewError(connect.CodeAborted, fmt.Errorf(
			"event source %q in namespace %q changed since it was read: read it again and resend", name, namespace))
	case errors.As(err, &unreadable):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"%s: event source %q in namespace %q cannot be read by this engine (%s): a newer release's document is read by an engine of that release; "+
				"a damaged one can still be deleted by its id (orkctl event-source delete NAME --id ID)",
			eventsources.ReasonDocumentUnreadable, name, namespace, eventsources.SafeText(unreadable.Cause, 256)))
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	default:
		return connect.NewError(connect.CodeUnavailable, err)
	}
}

// checkedSource is what the write checks found, which the save records.
type checkedSource struct {
	ns     *orkstackv1.Namespace
	image  string
	labels eventsources.Image
}

// checkSource runs a write's checks in the documented order: the
// document's bounds; the Orkflow, its declared inputs and what a source
// cannot give it; the image, its labels, the image's interface and the
// image policy; the pool; the memory a message in hand needs; the secrets.
// The quotas follow in the caller, which knows whether it creates. prev is
// the stored source of an update, nil for a create.
func (s *Service) checkSource(ctx context.Context, src, prev *orkstackv1.EventSource) (*checkedSource, error) {
	limits := s.eventSourceSettings.Limits
	if err := eventsources.Validate(src, limits); err != nil {
		return nil, sourceError(err)
	}
	ns, err := s.namespace(ctx, src.GetNamespace())
	if err != nil {
		return nil, err
	}
	_, inputs, err := s.sourceOrkflow(ctx, ns.GetName(), src)
	if err != nil {
		return nil, err
	}
	if err := eventsources.CheckMapping(src, inputs); err != nil {
		return nil, sourceError(err)
	}
	out := &checkedSource{ns: ns}
	if err := s.checkSourceImage(ctx, ns, src, prev, out); err != nil {
		return nil, err
	}
	if err := s.checkSourcePool(ns, src); err != nil {
		return nil, err
	}
	if memory := src.GetResources().GetMemory(); memory != "" {
		bytes, err := quantity.Memory(memory)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("resources.memory: %w", err))
		}
		e := eventsources.Effective(src, limits)
		if err := eventsources.CheckMemory(int64(bytes), e.GetConcurrency(), e.GetMaxBytes()); err != nil {
			return nil, sourceError(err)
		}
	}
	if cpu := src.GetResources().GetCpu(); cpu != "" {
		if _, err := quantity.CPU(cpu); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("resources.cpu: %w", err))
		}
	}
	if allowed := ns.GetAllowedSecrets(); len(allowed) > 0 {
		for i, secret := range src.GetSecrets() {
			if err := dsl.CheckSecretSource(allowed, secret.GetSource()); err != nil {
				return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
					"secrets[%d] (%s): %w", i, secret.GetName(), err))
			}
		}
	}
	return out, nil
}

// sourceOrkflow reads the Orkflow a source binds, at its pinned version or
// the current one, refuses one a run started by a message cannot be given,
// and returns its declared inputs as a source reads them.
func (s *Service) sourceOrkflow(ctx context.Context, namespace string, src *orkstackv1.EventSource) (*orkstackv1.Orkflow, map[string]eventsources.Input, error) {
	wf, err := s.orkflows.Get(ctx, namespace, src.GetOrkflowName(), src.GetOrkflowVersion())
	if err != nil {
		return nil, nil, orkflowStoreError(err, "orkflow %q version %q in namespace %q",
			src.GetOrkflowName(), src.GetOrkflowVersion(), namespace)
	}
	for _, t := range wf.GetTasks() {
		if t.GetAwait().GetCallback() {
			return nil, nil, sourceError(&eventsources.Error{Reason: eventsources.ReasonOrkflowUnsupported, Field: "orkflow",
				Message: fmt.Sprintf("task %q awaits a callback whose token nobody would receive from a run a message starts", t.GetId())})
		}
	}
	inputs := map[string]eventsources.Input{}
	for name, decl := range wf.GetInputs().GetFields() {
		d := dsl.ReadInput(decl)
		inputs[name] = eventsources.Input{Type: d.Type, Required: d.Required, HasDefault: d.Default != nil}
	}
	return wf, inputs, nil
}

// sourceImagePreflight holds a reference to the namespace's registry
// allow-list before anything is asked of a registry, so no request makes
// the engine reach a registry its namespace may not use.
func (s *Service) sourceImagePreflight(ctx context.Context, ns *orkstackv1.Namespace, field, reference string) (*orkstackv1.ImagePolicySelection, error) {
	sel, err := s.imagePolicySelection(ctx, ns)
	if err != nil {
		return nil, err
	}
	if allowed := sel.GetAllowedRegistries(); len(allowed) > 0 {
		parsed, err := dsl.ParseReference(reference)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("%s: %q is not an OCI reference", field, reference))
		}
		if !task.RegistryAllowed(allowed, parsed.Registry, parsed.Repository) {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
				"%s: IMAGE_NOT_PERMITTED: %s/%s is outside the registries namespace %q may use (%s)",
				field, parsed.Registry, parsed.Repository, ns.GetName(), strings.Join(allowed, ", ")))
		}
	}
	return sel, nil
}

// sourceReference is the registry reference `uses` names: a first-party
// name's entry in the deployment's source catalog, or uses itself.
func (s *Service) sourceReference(uses string) string {
	if !eventsources.IsFirstPartyName(uses) {
		return uses
	}
	if ref, ok := s.sourceCatalog[uses]; ok {
		return ref
	}
	return eventsources.BuiltinSourceImages()[uses]
}

// checkSourceImage resolves the source's image, reads its labels and holds
// the source to them and to the namespace's image policy. A registry
// reference is resolved to a digest when its text is new; an update that
// leaves it as it was reads the digest it was resolved to before, so a tag
// that moved changes nothing.
func (s *Service) checkSourceImage(ctx context.Context, ns *orkstackv1.Namespace, src, prev *orkstackv1.EventSource, out *checkedSource) error {
	uses := src.GetUses()
	if s.resolver == nil {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New(
			"this engine has no image resolver configured, so it cannot read a source image"))
	}
	reference := s.sourceReference(uses)
	if prev != nil && prev.GetUses() == uses && prev.GetImage() != "" {
		reference = prev.GetImage()
	}
	sel, err := s.sourceImagePreflight(ctx, ns, "uses", reference)
	if err != nil {
		return err
	}
	res, err := s.resolver.Inspect(ctx, uses, reference)
	if err != nil {
		return applyResolveError(err)
	}
	img, err := eventsources.ReadServiceLabels(res.ServiceLabels)
	if err != nil {
		return sourceError(err)
	}
	if err := eventsources.CheckImage(img, src); err != nil {
		return sourceError(err)
	}
	probe := &orkstackv1.Orkflow{Name: src.GetOrkflowName(), Tasks: []*orkstackv1.Task{{Id: "event-source", Uses: uses, Image: res.Image}}}
	if err := s.checkImagePolicy(ctx, ns, sel, probe); err != nil {
		return connect.NewError(connect.CodeOf(err), fmt.Errorf("uses: %s",
			strings.ReplaceAll(strings.ReplaceAll(errorText(err), "tasks[0].uses", "uses"), `task "event-source": `, "")))
	}
	out.image = res.Image.GetPinned()
	out.labels = img
	return nil
}

// errorText is a Connect error's message without its code.
func errorText(err error) string {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce.Message()
	}
	return err.Error()
}

// checkSourcePool holds the source's pool to the namespace's allow-list, in
// the name the pool answers to here.
func (s *Service) checkSourcePool(ns *orkstackv1.Namespace, src *orkstackv1.EventSource) error {
	if s.pools == nil {
		return nil
	}
	probe := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "event-source", Pool: src.GetPool()}}}
	err := s.pools.CheckAllowedPools(ns, probe)
	var refusal *engine.PoolNotAllowedError
	if errors.As(err, &refusal) {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"pool: pool %q is not allowed in namespace %q (allowed: %s)",
			refusal.Pool, ns.GetName(), strings.Join(refusal.Allowed, ", ")))
	}
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("pool: %w", err))
	}
	return nil
}

// sourceConsent decides the consent a source's save records, by the rule
// schedules and triggers follow (consent_save.go). binds is a create, or a
// save that changes what the source submits.
func (s *Service) sourceConsent(ctx context.Context, src *orkstackv1.EventSource, binds bool, given string, prior *orkstackv1.ConsentView, by string) (*orkstackv1.ConsentView, error) {
	if !binds && given == "" {
		// Nothing binds and nothing is given: the consent stays as it is,
		// and the Orkflow need not be read.
		return prior, nil
	}
	asks, unknown, err := s.asksForSave(ctx, src.GetNamespace(), src.GetOrkflowName(), src.GetOrkflowVersion())
	if err != nil {
		return nil, err
	}
	c, err := decideConsent(consentSave{Kind: "event-source", Name: src.GetName(), Orkflow: src.GetOrkflowName(), Binds: binds,
		Given: given, Asks: asks, Unknown: unknown, Prior: consentFromView(prior), By: by, Now: s.now().UTC()})
	if err != nil {
		return nil, err
	}
	return c.view(), nil
}

// consentFromView is a stored ConsentView as the consent rule reads it.
func consentFromView(v *orkstackv1.ConsentView) consentRecord {
	c := consentRecord{Digest: v.GetDigest(), Audiences: v.GetAudiences(), Grants: v.GetGrants()}
	if v.GetAt() != nil {
		c.At = v.GetAt().AsTime()
	}
	return c
}

// sourceQuotas holds a write to the namespace's quotas and sums and the
// deployment's count.
func (s *Service) sourceQuotas(ctx context.Context, store eventsources.Store, src *orkstackv1.EventSource) error {
	namespace, skipped, err := store.List(ctx, src.GetNamespace())
	if err != nil {
		return sourceStoreError(err, src.GetNamespace(), src.GetName())
	}
	if len(skipped) > 0 {
		// A source this release cannot read still counts: refusing is the
		// only answer that cannot overshoot a quota.
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"%s: namespace %q holds %d event source(s) this engine cannot read, so its quotas cannot be counted; ask an engine of the release that wrote them",
			eventsources.ReasonDocumentUnreadable, src.GetNamespace(), len(skipped)))
	}
	count, err := store.Count(ctx)
	if err != nil {
		return sourceStoreError(err, src.GetNamespace(), src.GetName())
	}
	if err := eventsources.CheckQuotas(namespace, count, src, s.eventSourceSettings.Limits); err != nil {
		return sourceError(err)
	}
	return nil
}

// sourceBinderBinding is the binding that grants a verified binder run.submit
// on src's Orkflow, recorded with it so that a run a message starts is judged
// by it (docs/TASK_IDENTITY.md, "Who started the run"); nil for an asserted
// binder, and where no access document decides or none grants.
func (s *Service) sourceBinderBinding(ctx context.Context, src *orkstackv1.EventSource, verified bool) (*orkstackv1.BindingRef, error) {
	if !verified {
		return nil, nil
	}
	b, err := s.binderBindingFor(ctx, src.GetNamespace(), src.GetOrkflowName())
	if err != nil || b == nil {
		return nil, err
	}
	return &orkstackv1.BindingRef{Name: b.Name, Selector: b.Selector, Role: b.Role, Scope: b.Scope}, nil
}

// recordedWriter is who a save records as its writer and, where it binds,
// as the binder: an asserted caller stays asserted.
func recordedWriter(ctx context.Context, header http.Header) (string, bool) {
	who := authn.Recorded(ctx, header)
	return recordedBinder(who.ID), who.Verified && who.ID != ""
}

// CreateEventSource stores a new source after every check, with its
// counters at 1, its writer as its binder, and its first service spec.
func (s *Service) CreateEventSource(ctx context.Context, req *connect.Request[orkstackv1.CreateEventSourceRequest]) (*connect.Response[orkstackv1.CreateEventSourceResponse], error) {
	store, err := s.sourceWriteGuard()
	if err != nil {
		return nil, err
	}
	if req.Msg.GetEventSource() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("event_source is required"))
	}
	src := proto.Clone(req.Msg.GetEventSource()).(*orkstackv1.EventSource)
	if src.Namespace, err = sourceNamespace(src.GetNamespace()); err != nil {
		return nil, err
	}
	eventsources.ClearOutputOnly(src)
	checked, err := s.checkSource(ctx, src, nil)
	if err != nil {
		return nil, err
	}
	who, verified := recordedWriter(ctx, req.Header())
	src.Namespace = checked.ns.GetName()
	consented, err := s.sourceConsent(ctx, src, true, req.Msg.GetConsent(), nil, who)
	if err != nil {
		return nil, err
	}
	if err := s.sourceQuotas(ctx, store, src); err != nil {
		return nil, err
	}
	// A name that is taken is refused before anything is written under an id
	// that would then be no source's.
	if _, err := store.Get(ctx, src.GetNamespace(), src.GetName()); err == nil {
		return nil, sourceStoreError(eventsources.ErrNameTaken, src.GetNamespace(), src.GetName())
	} else if !errors.Is(err, eventsources.ErrNotFound) {
		return nil, sourceStoreError(err, src.GetNamespace(), src.GetName())
	}
	id, err := eventsources.NewID()
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	now := timestamppb.New(s.now().UTC())
	src.Id = id
	src.Namespace = checked.ns.GetName()
	src.Image = checked.image
	src.ServiceRevision, src.JudgingRevision = 1, 1
	src.CreatedAt, src.UpdatedAt = now, now
	src.CreatedBy, src.UpdatedBy, src.BoundBy, src.BoundByVerified = who, who, who, verified
	if src.BinderBinding, err = s.sourceBinderBinding(ctx, src, verified); err != nil {
		return nil, err
	}
	src.Consented = consented
	admitWarning, err := s.writeServiceSpec(ctx, store, src, checked.ns, checked.labels, true, saveBuild)
	if err != nil {
		return nil, err
	}
	stored, err := store.Create(ctx, src)
	if err != nil {
		if errors.Is(err, eventsources.ErrNameTaken) {
			// Another create took the name since it was looked at: the spec is
			// under an id that is now no source's. Any other failure may have
			// made the source.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), startBound)
			defer cancel()
			if rerr := store.RemoveSpec(cleanup, src.GetId(), src.GetServiceDigest()); rerr != nil {
				s.logger.WarnContext(ctx, "a service spec of a source that was not created could not be removed", "event_source_id", src.GetId(), "error", rerr)
			}
		}
		return nil, sourceStoreError(err, src.GetNamespace(), src.GetName())
	}
	noteAudit(ctx, "id="+stored.GetId()+" sha256="+documentDigest(stored))
	return connect.NewResponse(&orkstackv1.CreateEventSourceResponse{EventSource: s.sourceView(ctx, nil, stored),
		SaveWarnings: withWarning(admitWarning, s.startSource(ctx, stored))}), nil
}

// GetEventSource returns one source and its status.
func (s *Service) GetEventSource(ctx context.Context, req *connect.Request[orkstackv1.GetEventSourceRequest]) (*connect.Response[orkstackv1.GetEventSourceResponse], error) {
	store, err := s.sourceReadGuard()
	if err != nil {
		return nil, err
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if err := sourceName(req.Msg.GetName()); err != nil {
		return nil, err
	}
	src, err := store.Get(ctx, ns, req.Msg.GetName())
	if err != nil {
		return nil, sourceStoreError(err, ns, req.Msg.GetName())
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceRead, src); err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.GetEventSourceResponse{EventSource: s.sourceView(ctx, nil, src), Status: s.sourceStatus(ctx, src)}), nil
}

// ListEventSources returns a namespace's sources, by name, narrowed by the
// request's filters. A source this engine cannot read refuses the list
// rather than being left out of it, so a list never looks shorter than it
// is.
func (s *Service) ListEventSources(ctx context.Context, req *connect.Request[orkstackv1.ListEventSourcesRequest]) (*connect.Response[orkstackv1.ListEventSourcesResponse], error) {
	store, err := s.sourceReadGuard()
	if err != nil {
		return nil, err
	}
	set, err := compileFilters(req.Msg)
	if err != nil {
		return nil, err
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	docs, skipped, err := store.List(ctx, ns)
	if err != nil {
		return nil, sourceStoreError(err, ns, "")
	}
	if len(skipped) > 0 {
		// The count alone: an unreadable source binds no Orkflow this engine
		// can read, so its name could not be filtered by what the caller may
		// see.
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"%s: namespace %q holds %d event source(s) this engine cannot read; ask an engine of the release that wrote them, or delete a damaged one by its id",
			eventsources.ReasonDocumentUnreadable, ns, len(skipped)))
	}
	out := make([]*orkstackv1.EventSource, 0, len(docs))
	memo := asksMemo{}
	for _, src := range docs {
		if row := s.sourceView(ctx, memo, src); set.Match(row) {
			out = append(out, row)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetName() < out[j].GetName() })
	return connect.NewResponse(&orkstackv1.ListEventSourcesResponse{EventSources: out}), nil
}

// UpdateEventSource replaces what a user writes of a source under the
// etag it read, after the create's checks, and carries over everything
// that is OrkStack's.
func (s *Service) UpdateEventSource(ctx context.Context, req *connect.Request[orkstackv1.UpdateEventSourceRequest]) (*connect.Response[orkstackv1.UpdateEventSourceResponse], error) {
	store, err := s.sourceWriteGuard()
	if err != nil {
		return nil, err
	}
	if req.Msg.GetEventSource() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("event_source is required"))
	}
	next := proto.Clone(req.Msg.GetEventSource()).(*orkstackv1.EventSource)
	if next.Namespace, err = sourceNamespace(next.GetNamespace()); err != nil {
		return nil, err
	}
	etag := next.GetEtag()
	if etag == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(
			"event_source.etag is required: send back the etag a read of the source returned"))
	}
	stored, err := store.Get(ctx, next.GetNamespace(), next.GetName())
	if err != nil {
		return nil, sourceStoreError(err, next.GetNamespace(), next.GetName())
	}
	if next.GetOrkflowName() != stored.GetOrkflowName() {
		return nil, sourceRefusal(connect.CodeInvalidArgument, eventsources.ReasonNamespaceMismatch, fmt.Sprintf(
			"the source names Orkflow %q in namespace %q, which is not the Orkflow event source %q binds; it is fixed at creation; nothing was written",
			next.GetOrkflowName(), next.GetNamespace(), next.GetName()))
	}
	if err := sourceMarked(stored); err != nil {
		return nil, err
	}
	if etag != stored.GetEtag() {
		return nil, sourceStoreError(eventsources.ErrChanged, next.GetNamespace(), next.GetName())
	}
	eventsources.ClearOutputOnly(next)
	checked, err := s.checkSource(ctx, next, stored)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetInPlace() {
		if err := s.inPlaceRefusal(ctx, store, stored); err != nil {
			return nil, err
		}
	}
	// The table of workload-identity §3.2: a save that changes what the
	// source submits binds its caller and needs a consent when the Orkflow
	// asks for an identity; --rebind binds and keeps the consent; a consent
	// given leaves the binder as it is.
	who, verified := recordedWriter(ctx, req.Header())
	binds := eventsources.ChangesWhatItSubmits(stored, next)
	rebinds := req.Msg.GetRebind() || binds
	next.Namespace = stored.GetNamespace()
	consented, err := s.sourceConsent(ctx, next, binds, req.Msg.GetConsent(), stored.GetConsented(), who)
	if err != nil {
		return nil, err
	}
	if err := s.sourceQuotas(ctx, store, next); err != nil {
		return nil, err
	}
	service, judging := eventsources.Classify(stored, next)
	now := timestamppb.New(s.now().UTC())

	eventsources.CarryOutputOnly(stored, next)
	next.Image = checked.image
	next.UpdatedAt, next.UpdatedBy = now, who
	changed := service || next.GetImage() != stored.GetImage()
	if !changed {
		// A save that binds another writer admits the spec again under a
		// new save, a new service revision its instances move to one at a
		// time, so no instance goes on holding what the first writer
		// admitted.
		if changed, err = s.bindReadmits(ctx, stored, next, req.Msg.GetRebind()); err != nil {
			return nil, err
		}
	}
	if changed {
		next.ServiceRevision++
		if req.Msg.GetInPlace() {
			next.InPlaceRevision = next.ServiceRevision
		}
	}
	if judging {
		next.JudgingRevision++
	}
	next.Consented = consented
	if rebinds {
		next.BoundBy, next.BoundByVerified = who, verified
		if next.BinderBinding, err = s.sourceBinderBinding(ctx, next, verified); err != nil {
			return nil, err
		}
	}
	admitWarning, err := s.writeServiceSpec(ctx, store, next, checked.ns, checked.labels, changed, saveBuild)
	if err != nil {
		return nil, err
	}
	saved, err := store.Replace(ctx, next, etag)
	if err != nil {
		return nil, sourceStoreError(err, next.GetNamespace(), next.GetName())
	}
	noteAudit(ctx, "id="+saved.GetId()+" sha256="+documentDigest(saved))
	return connect.NewResponse(&orkstackv1.UpdateEventSourceResponse{EventSource: s.sourceView(ctx, nil, saved),
		SaveWarnings: withWarning(admitWarning, s.startSource(ctx, saved))}), nil
}

// PauseEventSource sets a source's pause with the operator's reason.
func (s *Service) PauseEventSource(ctx context.Context, req *connect.Request[orkstackv1.PauseEventSourceRequest]) (*connect.Response[orkstackv1.PauseEventSourceResponse], error) {
	store, err := s.sourceWriteGuard()
	if err != nil {
		return nil, err
	}
	reason := strings.TrimSpace(req.Msg.GetReason())
	if reason == "" || len(reason) > maxPauseReasonBytes {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("reason is required, at most %d bytes", maxPauseReasonBytes))
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if err := sourceName(req.Msg.GetName()); err != nil {
		return nil, err
	}
	who, _ := recordedWriter(ctx, req.Header())
	stored, err := store.Get(ctx, ns, req.Msg.GetName())
	if err != nil {
		return nil, sourceStoreError(err, ns, req.Msg.GetName())
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceOperate, stored); err != nil {
		return nil, err
	}
	if err := sourceMarked(stored); err != nil {
		return nil, err
	}
	var warnings []string
	saved := stored
	if stored.GetPause() != nil {
		// A pause is kept as it was, who made it and why included: a second
		// pause changes nothing and says so.
		warnings = append(warnings, "source was already paused; nothing changed")
	} else if saved, err = s.replaceSource(ctx, store, stored, who, func(src *orkstackv1.EventSource) {
		src.Pause = &orkstackv1.EventSourcePause{Cause: orkstackv1.PauseCause_PAUSE_CAUSE_OPERATOR,
			Reason: eventsources.SafeText(reason, maxPauseReasonBytes), Since: timestamppb.New(s.now().UTC()), Principal: who}
	}); err != nil {
		return nil, err
	}
	warnings = append(warnings, s.startSource(ctx, saved)...)
	if eventsources.Effective(saved, s.eventSourceSettings.Limits).GetDelivery() == orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE {
		warnings = append(warnings, "this source is at-most-once: messages published while it is paused are lost")
	}
	return connect.NewResponse(&orkstackv1.PauseEventSourceResponse{EventSource: s.sourceView(ctx, nil, saved), Warnings: warnings}), nil
}

// ResumeEventSource clears a source's pause after the create's checks other
// than its quotas. It neither rebinds nor consents; a source that is not
// paused is left as it is, and the answer says so.
func (s *Service) ResumeEventSource(ctx context.Context, req *connect.Request[orkstackv1.ResumeEventSourceRequest]) (*connect.Response[orkstackv1.ResumeEventSourceResponse], error) {
	store, err := s.sourceWriteGuard()
	if err != nil {
		return nil, err
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if err := sourceName(req.Msg.GetName()); err != nil {
		return nil, err
	}
	stored, err := store.Get(ctx, ns, req.Msg.GetName())
	if err != nil {
		return nil, sourceStoreError(err, ns, req.Msg.GetName())
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceOperate, stored); err != nil {
		return nil, err
	}
	if err := s.recheckSource(ctx, authz.PermRunSubmit, stored); err != nil {
		return nil, err
	}
	if err := sourceMarked(stored); err != nil {
		return nil, err
	}
	if stored.GetPause() == nil {
		// It makes the start where the workflow is the only thing missing.
		return connect.NewResponse(&orkstackv1.ResumeEventSourceResponse{EventSource: s.sourceView(ctx, nil, stored),
			Notice: strings.Join(append([]string{"source was not paused; nothing changed"}, s.startSource(ctx, stored)...), "; ")}), nil
	}
	if _, err := s.checkSource(ctx, stored, stored); err != nil {
		return nil, err
	}
	who, _ := recordedWriter(ctx, req.Header())
	saved, err := s.replaceSource(ctx, store, stored, who, func(src *orkstackv1.EventSource) {
		src.ResumeSeq++
		// A code of the closed set a source is paused with, or none.
		src.TrialCode = ""
		if code := src.GetPause().GetCode(); eventsources.PauseSentence(code) != "" {
			src.TrialCode = code
		}
		src.Pause = nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.ResumeEventSourceResponse{EventSource: s.sourceView(ctx, nil, saved), Notice: strings.Join(s.startSource(ctx, saved), "; ")}), nil
}

// replaceSource applies change to a source read with its etag and writes it
// under that etag, once: a source that changed meanwhile is Aborted, never
// overwritten.
func (s *Service) replaceSource(ctx context.Context, store eventsources.Store, stored *orkstackv1.EventSource, who string, change func(*orkstackv1.EventSource)) (*orkstackv1.EventSource, error) {
	next := proto.Clone(stored).(*orkstackv1.EventSource)
	change(next)
	next.UpdatedAt, next.UpdatedBy = timestamppb.New(s.now().UTC()), who
	saved, err := store.Replace(ctx, next, stored.GetEtag())
	if err != nil {
		return nil, sourceStoreError(err, stored.GetNamespace(), stored.GetName())
	}
	return saved, nil
}

// startBound is how long a write waits for its source's workflow to be told.
const startBound = 10 * time.Second

// startSource makes the one start there is of a source's workflow, for a
// write that is done whatever this comes to: what was not told finds the
// write at its next pass, and the answer says so.
func (s *Service) startSource(ctx context.Context, src *orkstackv1.EventSource) (warnings []string) {
	outcome, err := s.tellSource(ctx, src)
	log := s.logger.With("namespace", src.GetNamespace(), "event_source", src.GetName(), "event_source_id", src.GetId())
	switch {
	case err != nil || outcome == engine.SourceUnanswered:
		log.WarnContext(ctx, "an event source's workflow was not told of a write; it finds it at the next pass", "outcome", string(outcome), "error", err)
		return []string{"the source was saved; what runs could not be told yet, and is at the engines' next pass, within a minute or two"}
	case outcome == engine.SourceDeletedCopy:
		return []string{eventsources.ReasonDeletedDocumentReappeared + ": this source was deleted, and its document has come back into the store; it is not run"}
	case outcome == engine.SourceNewerCarry:
		return []string{"the source was saved; a newer release last ran it, and an engine of that release applies it"}
	}
	return nil
}

// tellSource makes the start, whoever gave up on the write that asks for it.
func (s *Service) tellSource(ctx context.Context, src *orkstackv1.EventSource) (engine.SourceStart, error) {
	if s.sourceWorkflows == nil {
		return engine.SourceNotRun, nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), startBound)
	defer cancel()
	return s.sourceWorkflows.Start(ctx, src)
}

// sourceMarked refuses a write to a source a delete has marked.
func sourceMarked(src *orkstackv1.EventSource) error {
	if src.GetDeletingSince() == nil {
		return nil
	}
	return sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonDeleting, fmt.Sprintf(
		"event source %q in namespace %q is being deleted; its name is free once its instances have ended and what it kept is removed", src.GetName(), src.GetNamespace()))
}

// DeleteEventSource marks the source of the id the request names, and leaves
// its tombstone: its workflow stops its instances, removes what it kept and
// ends, and its document, which keeps its name meanwhile, is removed then. It
// is repeatable. One of another id under the name is refused
// EVENT_SOURCE_ID_MISMATCH, naming it, and nothing is written. A request with
// no id deletes whatever the name holds. A delete is never refused for the
// feature being off: a source written before it was turned off can always be
// removed. An engine that does not run as a release refuses it and
// writes nothing, since nothing there would finish it.
func (s *Service) DeleteEventSource(ctx context.Context, req *connect.Request[orkstackv1.DeleteEventSourceRequest]) (*connect.Response[orkstackv1.DeleteEventSourceResponse], error) {
	store, err := s.sourceReadGuard()
	if err != nil {
		return nil, err
	}
	if s.sourceRecords == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine keeps no record of deleted event sources"))
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	name, id := req.Msg.GetName(), req.Msg.GetId()
	if err := sourceName(name); err != nil {
		return nil, err
	}
	if id != "" && !eventsources.ValidID(id) {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("id %q is not an event source's id (evs- and 16 hex digits)", id))
	}
	stored, err := store.Get(ctx, ns, name)
	unreadable, _ := errors.AsType[*eventsources.UnreadableError](err)
	missing := errors.Is(err, eventsources.ErrNotFound)
	// What a caller may delete is decided before anything else is said: one
	// that cannot be read, or is not there, at its namespace, never at an
	// Orkflow a reader resolved of another.
	who := stored
	switch {
	case unreadable != nil || missing:
		who = &orkstackv1.EventSource{Id: id, Namespace: ns, Name: name}
	case err != nil:
		return nil, sourceStoreError(err, ns, name)
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceWrite, who); err != nil {
		return nil, err
	}
	if id == "" && err != nil {
		return nil, sourceStoreError(err, ns, name)
	}
	if unreadable == nil && !missing && (id == "" || stored.GetId() == id) {
		if err := s.deleteFinishes(); err != nil {
			return nil, err
		}
		return s.markSource(ctx, req.Header(), store, stored)
	}
	// Deleted, or being: one that names this source in this namespace.
	switch tombNS, tombName, found, err := s.sourceRecords.TombstoneOf(ctx, id); {
	case err != nil:
		return nil, sourceStoreError(err, ns, name)
	case found && tombNS == ns && tombName == name && (unreadable == nil || (unreadable.ID != "" && unreadable.ID != id)):
		noteAudit(ctx, "id="+id)
		return connect.NewResponse(&orkstackv1.DeleteEventSourceResponse{}), nil
	}
	switch {
	case missing:
		return nil, sourceStoreError(eventsources.ErrNotFound, ns, name)
	case unreadable != nil && (unreadable.ID == "" || unreadable.ID == id):
		if unreadable.ID != "" {
			if err := s.deleteFinishes(); err != nil {
				return nil, err
			}
		}
		return s.deleteUnreadable(ctx, req.Header(), store, unreadable, id)
	}
	holds := stored.GetId()
	if unreadable != nil {
		holds = unreadable.ID
	}
	return nil, sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonIDMismatch, fmt.Sprintf(
		"event source %q in namespace %q is %s now, not %s; nothing was deleted", name, ns, holds, id))
}

// deleteFinishes refuses a delete on an engine that is no release: it starts no
// source's workflow, so nothing would finish what is begun.
func (s *Service) deleteFinishes() error {
	if s.system.BuildID != "" {
		return nil
	}
	return sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonRequireVersioning,
		"this engine runs with no build id, and only one that runs as a release (ORK_BUILD_ID) stops a source's instances and removes what it kept; nothing was deleted")
}

// tombstoneTries is how often a delete tries to leave its tombstone.
const tombstoneTries = 2

// markSource writes the mark, then the tombstone, then makes the one start, in
// that order: a mark whose tombstone could not be left makes the start all the
// same, whose workflow leaves it, and is answered as a failure that is safe to
// repeat.
func (s *Service) markSource(ctx context.Context, header http.Header, store eventsources.Store, src *orkstackv1.EventSource) (*connect.Response[orkstackv1.DeleteEventSourceResponse], error) {
	if src.GetDeletingSince() == nil {
		who, _ := recordedWriter(ctx, header)
		marked, err := s.replaceSource(ctx, store, src, who, func(next *orkstackv1.EventSource) { next.DeletingSince = timestamppb.New(s.now().UTC()) })
		if err != nil {
			return nil, err
		}
		src = marked
	}
	var left error
	for range tombstoneTries {
		if left = s.sourceRecords.Tombstone(ctx, src.GetId(), src.GetNamespace(), src.GetName(), s.now()); left == nil {
			break
		}
	}
	s.startSource(ctx, src)
	if left != nil {
		s.logger.ErrorContext(ctx, "a deleted event source's tombstone could not be written", "namespace", src.GetNamespace(), "event_source", src.GetName(),
			"event_source_id", src.GetId(), "error", left)
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("the source is marked for deletion, and the record of it could not be written; delete it again"))
	}
	noteAudit(ctx, "id="+src.GetId())
	return connect.NewResponse(&orkstackv1.DeleteEventSourceResponse{}), nil
}

// unreadableTries is how often a document that cannot be decoded, and changes
// under its delete, is looked at again.
const unreadableTries = 3

// deleteUnreadable removes a document this engine cannot decode, so a damaged
// one never blocks its name. It is the delete of a source only where its own
// id can be read there: a caller's id alone marks no source. Once the
// tombstone is left the source is deleted, whatever its document becomes
// meanwhile, so the delete goes on with what the name then holds of it.
func (s *Service) deleteUnreadable(ctx context.Context, header http.Header, store eventsources.Store, doc *eventsources.UnreadableError, id string) (*connect.Response[orkstackv1.DeleteEventSourceResponse], error) {
	done := func() (*connect.Response[orkstackv1.DeleteEventSourceResponse], error) {
		noteAudit(ctx, "id="+id)
		return connect.NewResponse(&orkstackv1.DeleteEventSourceResponse{}), nil
	}
	if doc.ID != "" {
		if err := s.sourceRecords.Tombstone(ctx, doc.ID, doc.Namespace, doc.Name, s.now()); err != nil {
			return nil, sourceStoreError(err, doc.Namespace, doc.Name)
		}
		// Told while its document is there to be deleted again by: no pass finds
		// a source that has none.
		outcome, err := s.tellSource(ctx, &orkstackv1.EventSource{Id: doc.ID, Namespace: doc.Namespace, Name: doc.Name, DeletingSince: timestamppb.New(s.now().UTC())})
		if err != nil || outcome == engine.SourceUnanswered {
			s.logger.WarnContext(ctx, "a deleted event source's workflow was not told", "namespace", doc.Namespace, "event_source", doc.Name, "event_source_id", doc.ID,
				"outcome", string(outcome), "error", err)
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("the source is deleted, and what runs could not be told; delete it again"))
		}
		if outcome == engine.SourceNewerCarry {
			return nil, sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonDocumentUnreadable,
				"the source is deleted, and a newer release last ran it: delete it again from an engine of that release, which removes what it kept and its document")
		}
	} else {
		s.logger.WarnContext(ctx, "an event source's document that cannot be decoded, its id included, is removed: what runs of it, if anything does, is not stopped (docs/DEPLOY.md, \"A source with no document\")",
			"namespace", doc.Namespace, "event_source", doc.Name, "named_id", id)
	}
	etag := doc.Etag
	for range unreadableTries {
		err := store.Remove(ctx, doc.Namespace, doc.Name, etag)
		if err == nil {
			return done()
		}
		if !errors.Is(err, eventsources.ErrChanged) {
			return nil, sourceStoreError(err, doc.Namespace, doc.Name)
		}
		if doc.ID == "" {
			return nil, sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonIDMismatch, fmt.Sprintf(
				"event source %q in namespace %q changed while it was being deleted; nothing was deleted", doc.Name, doc.Namespace))
		}
		now, err := store.Get(ctx, doc.Namespace, doc.Name)
		again, unreadable := errors.AsType[*eventsources.UnreadableError](err)
		switch {
		case errors.Is(err, eventsources.ErrNotFound), err == nil && now.GetId() != doc.ID, unreadable && again.ID != doc.ID:
			// Its name holds nothing of it.
			return done()
		case err == nil:
			return s.markSource(ctx, header, store, now)
		case !unreadable:
			return nil, sourceStoreError(err, doc.Namespace, doc.Name)
		}
		etag = again.Etag
	}
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("the source is deleted, and its document, which keeps changing, could not be removed; delete it again"))
}

// EvaluateEventSourceMessage runs a stored or candidate source over one
// message, with the package an Orker judges by, and says what would happen.
// It starts nothing and writes nothing.
func (s *Service) EvaluateEventSourceMessage(ctx context.Context, req *connect.Request[orkstackv1.EvaluateEventSourceMessageRequest]) (*connect.Response[orkstackv1.EvaluateEventSourceMessageResponse], error) {
	store, err := s.sourceReadGuard()
	if err != nil {
		return nil, err
	}
	limits := s.eventSourceSettings.Limits
	if int64(len(req.Msg.GetBody())) > limits.MaxMessageBytes {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"body is %d bytes; event_sources.max_message_bytes is %d", len(req.Msg.GetBody()), limits.MaxMessageBytes))
	}
	var src *orkstackv1.EventSource
	switch which := req.Msg.GetSource().(type) {
	case *orkstackv1.EvaluateEventSourceMessageRequest_Name:
		ns, err := sourceNamespace(req.Msg.GetNamespace())
		if err != nil {
			return nil, err
		}
		if err := sourceName(which.Name); err != nil {
			return nil, err
		}
		if src, err = store.Get(ctx, ns, which.Name); err != nil {
			return nil, sourceStoreError(err, ns, which.Name)
		}
		if err := s.recheckSource(ctx, authz.PermEventSourceRead, src); err != nil {
			return nil, err
		}
	case *orkstackv1.EvaluateEventSourceMessageRequest_Candidate:
		if which.Candidate == nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("candidate is empty"))
		}
		src = proto.Clone(which.Candidate).(*orkstackv1.EventSource)
		if src.Namespace, err = sourceNamespace(src.GetNamespace()); err != nil {
			return nil, err
		}
		if err := eventsources.Validate(src, limits); err != nil {
			return nil, sourceError(err)
		}
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name a stored source or give a candidate"))
	}
	release, ok := s.evaluations.take(src.GetNamespace())
	if !ok {
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"namespace %q already has %d evaluations running on this engine; try again", src.GetNamespace(), evaluationsPerNamespace))
	}
	defer release()
	ns, err := s.namespace(ctx, src.GetNamespace())
	if err != nil {
		return nil, err
	}
	wf, inputs, err := s.sourceOrkflow(ctx, ns.GetName(), src)
	if err != nil {
		return nil, err
	}
	if err := eventsources.CheckMapping(src, inputs); err != nil {
		return nil, sourceError(err)
	}
	res := eventsources.Evaluate(src, messageOf(req.Msg), eventsources.Judge{
		Inputs: inputs, MaxInputBytes: limits.MaxInputBytes, MaxMessageBytes: limits.MaxMessageBytes})
	out := &orkstackv1.EvaluateEventSourceMessageResponse{Outcome: res.Outcome, Reason: res.Reason,
		Detail: res.Detail, Artifacts: res.Artifacts, OrkflowVersion: wf.GetVersion()}
	for _, t := range res.Tests {
		out.Tests = append(out.Tests, &orkstackv1.MatchResult{Index: int32(t.Index), Selector: t.Selector, Held: t.Held, Selected: t.Selected})
	}
	if res.Input != nil {
		if out.Input, err = mappedInputPayload(res.Input); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(out), nil
}

// messageOf is the request's message as the package reads one.
func messageOf(req *orkstackv1.EvaluateEventSourceMessageRequest) eventsources.Message {
	md := req.GetMetadata()
	msg := eventsources.Message{ID: md.GetId(), Subject: md.GetSubject(), Group: md.GetGroup(), Body: req.GetBody()}
	if md.GetPublishedAt() != nil {
		msg.PublishedAt = md.GetPublishedAt().AsTime()
	}
	if len(md.GetAttributes()) > 0 {
		msg.Attributes = make(map[string][]string, len(md.GetAttributes()))
		for k, v := range md.GetAttributes() {
			msg.Attributes[k] = v.GetValues()
		}
	}
	return msg
}

func mappedInputPayload(input map[string]jsontext.Value) (*orkstackv1.Payload, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, fmt.Errorf("encode the mapped input: %w", err)
	}
	data := &structpb.Struct{}
	if err := protojson.Unmarshal(raw, data); err != nil {
		return nil, fmt.Errorf("decode the mapped input: %w", err)
	}
	return &orkstackv1.Payload{Data: data}, nil
}

// InspectSourceImage reads what one image declares. Asked with no
// reference it lists the first-party source images this release ships,
// which are none.
func (s *Service) InspectSourceImage(ctx context.Context, req *connect.Request[orkstackv1.InspectSourceImageRequest]) (*connect.Response[orkstackv1.InspectSourceImageResponse], error) {
	if _, err := s.sourceReadGuard(); err != nil {
		return nil, err
	}
	nsName, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if s.resolver == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(
			"this engine has no image resolver configured, so it cannot read a source image"))
	}
	// The namespace's image policy is held before and after the registry is
	// asked: a caller who may read sources makes the engine reach only a
	// registry the namespace may use.
	ns, err := s.namespace(ctx, nsName)
	if err != nil {
		return nil, err
	}
	// Counted only for a namespace that exists, so the limiter's keys are
	// the registry's namespaces and never a caller's invention.
	if !s.inspections.allow(ns.GetName(), s.now()) {
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"namespace %q has asked this engine for %d image inspections in the last minute; try again shortly", ns.GetName(), inspectsPerMinute))
	}
	// An empty reference lists the first-party source images, one entry a
	// name, each read as `uses: <name>` would be.
	names := []string{req.Msg.GetReference()}
	if names[0] == "" {
		names = eventsources.FirstPartyNames()
	}
	out := &orkstackv1.InspectSourceImageResponse{}
	for _, name := range names {
		info, err := s.inspectSourceImage(ctx, ns, name)
		if err != nil {
			return nil, err
		}
		out.Images = append(out.Images, info)
	}
	return connect.NewResponse(out), nil
}

// inspectSourceImage reads what one source image declares: name is a
// first-party name or a registry reference.
func (s *Service) inspectSourceImage(ctx context.Context, ns *orkstackv1.Namespace, name string) (*orkstackv1.SourceImage, error) {
	reference := s.sourceReference(name)
	sel, err := s.sourceImagePreflight(ctx, ns, "reference", reference)
	if err != nil {
		return nil, err
	}
	res, err := s.resolver.Inspect(ctx, reference, reference)
	if err != nil {
		return nil, applyResolveError(err)
	}
	probe := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "event-source", Uses: reference, Image: res.Image}}}
	if err := s.checkImagePolicy(ctx, ns, sel, probe); err != nil {
		return nil, connect.NewError(connect.CodeOf(err), fmt.Errorf("reference: %s", errorText(err)))
	}
	img, err := eventsources.ReadServiceLabels(res.ServiceLabels)
	if err != nil {
		return nil, sourceError(err)
	}
	return &orkstackv1.SourceImage{Reference: name, Image: res.Image.GetPinned(),
		ContractVersions: img.Contracts, ProfileVersions: img.Profiles, Interface: img.Interface}, nil
}

// sourceView is a stored source as a caller reads it, with what is derived
// on read.
func (s *Service) sourceView(ctx context.Context, memo asksMemo, src *orkstackv1.EventSource) *orkstackv1.EventSource {
	out := proto.Clone(src).(*orkstackv1.EventSource)
	out.Paused = out.GetPause() != nil
	// What its Orkflow asks for now; unset when it cannot be read, so "could
	// not tell" is never "asks for nothing".
	asks, err := s.asksForMemo(ctx, memo, src.GetNamespace(), src.GetOrkflowName(), src.GetOrkflowVersion())
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("what an event source's Orkflow asks for could not be read; it is not shown",
				slog.String("namespace", src.GetNamespace()), slog.String("event_source", src.GetName()), slog.String("error", err.Error()))
		}
		return out
	}
	out.AsksFor = &orkstackv1.AsksFor{Digest: asks.Digest, Audiences: asks.Audiences, Grants: asks.Grants}
	out.ConsentStale = consentStale(out.GetConsented(), out.GetAsksFor())
	return out
}

// sourceStatus is a source's state, derived on read and never stored: what
// its document says, then what its workflow and its instances' records say.
func (s *Service) sourceStatus(ctx context.Context, src *orkstackv1.EventSource) *orkstackv1.EventSourceStatus {
	delivery := eventsources.Effective(src, s.eventSourceSettings.Limits).GetDelivery()
	if st := s.documentStatus(src); st != nil {
		st.Delivery = delivery
		return st
	}
	st := s.runningStatus(ctx, src)
	st.Delivery = delivery
	return st
}

// documentStatus is a source's state where its document, or this engine,
// says it alone, before anything runs it is read: nil for a source that may
// run.
func (s *Service) documentStatus(src *orkstackv1.EventSource) *orkstackv1.EventSourceStatus {
	st := &orkstackv1.EventSourceStatus{}
	set := func(state orkstackv1.EventSourceState, reason, message string) *orkstackv1.EventSourceStatus {
		st.State, st.Reason, st.Message = state, reason, message
		return st
	}
	switch {
	case src.GetDeletingSince() != nil && s.system.BuildID == "":
		return set(orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DELETING, eventsources.ReasonRequireVersioning,
			"being deleted, and nothing finishes it here: this engine runs with no build id, and an engine that runs as a release (ORK_BUILD_ID) removes it")
	case src.GetDeletingSince() != nil:
		return set(orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DELETING, eventsources.ReasonDeleting,
			"being deleted; its name is free once its instances have ended and what it kept is removed")
	case !s.eventSourceSettings.Enabled:
		return set(orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED, eventsources.ReasonDisabled,
			"event sources are off on this deployment")
	case s.system.BuildID == "":
		return set(orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED, eventsources.ReasonRequireVersioning,
			"this deployment does not run as a release, which event sources need")
	case !s.enforcingAuth():
		return set(orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED, eventsources.ReasonRequireAuthentication,
			"no instance runs until the deployment enforces authentication")
	case src.GetPause() != nil:
		return set(orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED, eventsources.ReasonPaused,
			"paused: "+src.GetPause().GetReason())
	}
	return nil
}

// writeServiceSpec stores the service spec of the source's service revision
// under its id and digest, and gives the document that digest, so a document
// that is written names a spec that is there. The spec is written at every
// save: it is create-only, and one whose document was then not written is
// removed with the source. A save that changes no service field keeps the
// spec its revision has, whatever one built now would say: a bound that is a
// judging field, or the deployment's, is in it, and restarts nothing.
//
// A spec it writes is admitted before the document names it (admitSource):
// a save's under a new save, a restart's under the save it derives from,
// and its admission record is written first. It answers the admission's
// warning, if any.
func (s *Service) writeServiceSpec(ctx context.Context, store eventsources.Store, src *orkstackv1.EventSource, ns *orkstackv1.Namespace,
	img eventsources.Image, changed bool, build sourceBuild) (string, error) {
	spec, body, digest, err := serviceSpec(src, img, s.eventSourceSettings.Limits)
	if err != nil {
		return "", connect.NewError(connect.CodeInternal, fmt.Errorf("event source %q: its service spec: %w", src.GetName(), err))
	}
	if !changed && src.GetServiceDigest() != digest {
		return "", nil
	}
	if err := store.PutSpec(ctx, src.GetId(), digest, body); err != nil {
		s.logger.Error("event source: write its service spec", "namespace", src.GetNamespace(), "name", src.GetName(), "id", src.GetId(), "error", err)
		return "", connect.NewError(connect.CodeUnavailable, errors.New("the source's service spec could not be stored; nothing was written; try again"))
	}
	src.ServiceDigest = digest
	if !changed {
		// The spec its revision has, written again: admitted when it was
		// first written, under the save the document names.
		return "", nil
	}
	return s.admitSource(ctx, src, ns, spec, digest, build)
}

// serviceSpec is a source's service spec: what its containers are started
// with, and the digest that names it (eventsources.BuildServiceSpec). The
// park is the default: event_sources.park arrives with the source workflow,
// which then builds the spec with it here and there alike.
func serviceSpec(src *orkstackv1.EventSource, img eventsources.Image, l eventsources.Limits) (eventsources.ServiceSpec, []byte, string, error) {
	return eventsources.BuildServiceSpec(src, img, l, 0)
}

// withWarning is warnings with w first, when there is one.
func withWarning(w string, warnings []string) []string {
	if w == "" {
		return warnings
	}
	return append([]string{w}, warnings...)
}

// documentDigest is the SHA-256 of a stored document, for its audit
// record.
func documentDigest(src *orkstackv1.EventSource) string {
	view := proto.Clone(src).(*orkstackv1.EventSource)
	view.Etag = ""
	raw, err := protojson.Marshal(view)
	if err != nil {
		return "unencodable"
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// namespaceSlots bounds how many of something run at once for each
// namespace, on this replica only: process memory, never shared.
type namespaceSlots struct {
	mu    sync.Mutex
	limit int
	held  map[string]int
}

func newNamespaceSlots(limit int) *namespaceSlots {
	return &namespaceSlots{limit: limit, held: map[string]int{}}
}

// take holds a slot of ns, or reports that every slot is held.
func (n *namespaceSlots) take(ns string) (release func(), ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.held[ns] >= n.limit {
		return nil, false
	}
	n.held[ns]++
	var once sync.Once
	return func() {
		once.Do(func() {
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.held[ns]--; n.held[ns] <= 0 {
				delete(n.held, ns)
			}
		})
	}, true
}

// namespaceRate admits at most limit events a minute for each namespace, on
// this replica only: process memory, never shared, gone with the process.
type namespaceRate struct {
	mu     sync.Mutex
	limit  int
	window map[string][]time.Time
}

func newNamespaceRate(limit int) *namespaceRate {
	return &namespaceRate{limit: limit, window: map[string][]time.Time{}}
}

// allow records one event of ns at now, or reports that the minute's are
// spent.
func (r *namespaceRate) allow(ns string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Every namespace's window is pruned on each call, and an empty one is
	// dropped, so what this holds is bounded by the namespaces asking.
	for key, times := range r.window {
		if key == ns {
			continue
		}
		if len(times) == 0 || now.Sub(times[len(times)-1]) >= time.Minute {
			delete(r.window, key)
		}
	}
	kept := r.window[ns][:0]
	for _, at := range r.window[ns] {
		if now.Sub(at) < time.Minute {
			kept = append(kept, at)
		}
	}
	if len(kept) >= r.limit {
		r.window[ns] = kept
		return false
	}
	r.window[ns] = append(kept, now)
	return true
}
