package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/typeid"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// SourceAdmitStore is what an event source's admission reads and writes on
// this replica (docs/TASK_IDENTITY.md, "An event source's instance"): the
// namespace's identity policy and the access document, read fresh, and the
// admission records.
type SourceAdmitStore interface {
	NamespacePolicy(ctx context.Context, namespace string, after time.Time) (artifacts.NamespacePolicy, time.Time, error)
	AccessPolicy(ctx context.Context, after time.Time) (*authz.Policy, time.Time, error)
	ReadSourceAdmission(ctx context.Context, namespace, sourceID, sha256Hex, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error)
	WriteSourceAdmission(ctx context.Context, a artifacts.SourceAdmission) (artifacts.SourceAdmission, bool, error)
}

// AdmitEventSources gives the service what admits a source's spec that
// declares an identity, a credential or a grant secret. Called before the
// API serves; without it such a save is refused.
func (s *Service) AdmitEventSources(store SourceAdmitStore) {
	s.sourceAdmit = store
	if s.sourceHostsOf == nil {
		s.sourceHostsOf = s.inventorySourceHosts
	}
}

// sourceBuild says which path builds a spec: a save, or a restart of the
// stored source, whose save it derives from.
type sourceBuild struct {
	builtBy   string
	restarter string
	stored    *orkstackv1.EventSource
}

// saveBuild is the build of a create or an update.
var saveBuild = sourceBuild{builtBy: artifacts.SourceBuiltBySave}

// newSaveID is a fresh save's id: time-ordered, never reused.
func newSaveID() string { return "sv-" + typeid.New() }

// admitSource admits spec, which src's service revision is started with,
// and sets src.AdmissionSave to the save its instances are issued under:
// a new one for a save, the stored one for a restart, none for a spec that
// declares nothing an identity covers. A refusal writes nothing and is the
// save's; it answers the admission's warning, if any.
func (s *Service) admitSource(ctx context.Context, src *orkstackv1.EventSource, ns *orkstackv1.Namespace, spec eventsources.ServiceSpec, digest string, b sourceBuild) (string, error) {
	declared := identity.DeclaredFromSpec(spec)
	if !declared.Any() {
		src.AdmissionSave = ""
		return "", nil
	}
	if s.sourceIdentityUnavailable != "" {
		return "", sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonSourceIdentityUnavailable, fmt.Sprintf(
			"event source %q declares an identity, a credential or a secret through a grant, and this engine's identity settings cannot hold its instances' tokens: %s; the source was not changed",
			src.GetName(), s.sourceIdentityUnavailable))
	}
	if s.sourceAdmit == nil || s.issuer == nil {
		return "", sourceRefusal(connect.CodeFailedPrecondition, identity.ReasonNotAdmitted, fmt.Sprintf(
			"event source %q declares an identity, a credential or a secret through a grant, and this engine issues none: it needs identity.issuer and auth.mode enforce; the source was not changed",
			src.GetName()))
	}
	// The pool its instances wait in, resolved as the source workflow
	// resolves it, so the record and the hosts asked are that pool's.
	channel, pool, err := engine.SourcePool(eventsources.Effective(src, eventsources.Limits{}).GetPool(), ns, s.rawQueue)
	if err != nil {
		return "", sourceRefusal(connect.CodeFailedPrecondition, identity.ReasonNotAdmitted, fmt.Sprintf(
			"event source %q's pool cannot be resolved: %v; the source was not changed", src.GetName(), err))
	}
	ask := identity.SourceAdmitAsk{
		Namespace: src.GetNamespace(), SourceID: src.GetId(), Source: src.GetName(), Pool: pool, Orkflow: src.GetOrkflowName(),
		Resource: authz.Resource{Namespace: src.GetNamespace(), Orkflow: src.GetOrkflowName()},
		Digest:   digest, BuiltBy: b.builtBy, Restarter: b.restarter, Declared: declared,
		Reserved: s.reservedAudiences, AllowedSecrets: ns.GetAllowedSecrets(), Providers: s.providers.ByName,
		SubjectFormat: s.issuer.SubjectFormat(), TrustDomain: s.issuer.TrustDomain(), Build: s.engineBuild, Now: s.now().UTC(),
	}
	if authn.ModeFrom(ctx) != authn.ModeAsserted {
		ask.Writer = subjectOf(authn.FromContext(ctx))
	}
	if b.builtBy == artifacts.SourceBuiltBySave {
		ask.Save = newSaveID()
	} else {
		ask.Save = b.stored.GetAdmissionSave()
		if ask.Save == "" {
			return "", sourceRefusal(connect.CodeFailedPrecondition, identity.ReasonNotAdmitted, fmt.Sprintf(
				"event source %q declares an identity, a credential or a secret through a grant, and no save of it was admitted; re-save the source; it was not changed", src.GetName()))
		}
		if _, err := artifacts.SourceAdmissionKey(src.GetNamespace(), src.GetId(), b.stored.GetServiceDigest(), ask.Save); err != nil {
			return "", sourceRefusal(connect.CodeFailedPrecondition, identity.ReasonNotAdmitted, fmt.Sprintf(
				"event source %q's admission cannot be found (%v); re-save the source; it was not changed", src.GetName(), err))
		}
		read, err := s.sourceAdmit.ReadSourceAdmission(ctx, src.GetNamespace(), src.GetId(), b.stored.GetServiceDigest(), ask.Save)
		switch {
		case err != nil:
			return "", sourceRefusal(connect.CodeUnavailable, identity.ReasonUnavailable, fmt.Sprintf(
				"the admission record of event source %q's save %s could not be read; the source was not changed; try again", src.GetName(), ask.Save))
		case read.Answer == artifacts.RecordFound:
			rec := read.Value
			ask.SaveRecord = &rec
		case read.Answer != artifacts.RecordNone:
			return "", sourceRefusal(connect.CodeFailedPrecondition, identity.ReasonNotAdmitted, fmt.Sprintf(
				"the admission record of event source %q's save %s cannot be used (%s); re-save the source; it was not changed", src.GetName(), ask.Save, read.Reason))
		}
	}
	hosts := func(ctx context.Context, _ string) ([]string, []string, error) {
		if s.sourceHostsOf == nil {
			return nil, nil, errors.New("no Orker inventory to list the pool's source hosts")
		}
		return s.sourceHostsOf(ctx, channel)
	}
	answer := identity.AdmitSourceSpec(ctx, sourceAdmitReads{SourceAdmitStore: s.sourceAdmit, hosts: hosts}, ask)
	switch answer.Verdict {
	case identity.SourceAdmitted:
		src.AdmissionSave = ask.Save
		return answer.Warning, nil
	case identity.SourceAdmitRefused:
		return "", sourceAdmitRefusal(src.GetName(), answer)
	}
	s.logger.WarnContext(ctx, "event source: its spec could not be admitted", "namespace", src.GetNamespace(), "name", src.GetName(),
		"id", src.GetId(), "message", answer.Message)
	return "", sourceRefusal(connect.CodeUnavailable, identity.ReasonUnavailable, fmt.Sprintf(
		"event source %q could not be admitted: %s; the source was not changed; try again", src.GetName(), answer.Message))
}

// bindReadmits reports whether a save that binds its caller (one that
// changes what the source submits, or a --rebind) admits stored's spec again
// under a new save: its save was admitted under a writer other than this
// request's, and a binding makes the binder's eventsource.write what the
// source's identities rest on from then on (docs/TASK_IDENTITY.md,
// "Consent"). A judging-only update binds nobody and is never asked. A
// source whose spec declares nothing has no save and is not admitted. A
// record that is not there, or of another writer, is admitted again; one the
// store does not answer refuses the save, changing nothing.
func (s *Service) bindReadmits(ctx context.Context, stored, next *orkstackv1.EventSource, rebind bool) (bool, error) {
	save := stored.GetAdmissionSave()
	if save == "" || s.sourceAdmit == nil || !(rebind || eventsources.ChangesWhatItSubmits(stored, next)) {
		return false, nil
	}
	if authn.ModeFrom(ctx) == authn.ModeAsserted {
		// Admission refuses it: an asserted writer admits nothing.
		return true, nil
	}
	read, err := s.sourceAdmit.ReadSourceAdmission(ctx, stored.GetNamespace(), stored.GetId(), stored.GetServiceDigest(), save)
	if err != nil {
		return false, sourceRefusal(connect.CodeUnavailable, identity.ReasonUnavailable, fmt.Sprintf(
			"the admission record of event source %q's save %s could not be read; the source was not changed; try again", stored.GetName(), save))
	}
	if read.Answer != artifacts.RecordFound {
		return true, nil
	}
	writer := subjectOf(authn.FromContext(ctx))
	return writer == nil || read.Value.Writer != writer.ID, nil
}

// sourceAdmitRefusal is a refused admission as the save's error: its own
// reason, or IDENTITY_NOT_ADMITTED where the admission names a code.
func sourceAdmitRefusal(name string, a identity.SourceAdmitAnswer) error {
	code, reason := connect.CodeFailedPrecondition, a.Reason
	switch a.Reason {
	case "INVALID_ARGUMENT":
		code, reason = connect.CodeInvalidArgument, identity.ReasonNotAdmitted
	case "PERMISSION_DENIED":
		code, reason = connect.CodePermissionDenied, identity.ReasonNotAdmitted
	case identity.ReasonAudienceReserved, identity.ReasonSubjectTooLong:
		code = connect.CodeInvalidArgument
	}
	return sourceRefusal(code, reason, fmt.Sprintf("event source %q cannot be admitted (%s): %s; the source was not changed", name, a.Cause, a.Message))
}

// sourceAdmitReads are AdmitSourceSpec's reads: the store's, and the pool's
// source hosts from the Orker inventory.
type sourceAdmitReads struct {
	SourceAdmitStore
	hosts func(ctx context.Context, pool string) (supporting, lacking []string, err error)
}

func (r sourceAdmitReads) PoolIdentitySupport(ctx context.Context, pool string) ([]string, []string, error) {
	if r.hosts == nil {
		return nil, nil, errors.New("no Orker inventory to list the pool's source hosts")
	}
	return r.hosts(ctx, pool)
}

// inventorySourceHosts names the source hosts that poll channel, the
// source channel a pool resolves to, split by whether they serve task
// identity, from the Orker inventory.
func (s *Service) inventorySourceHosts(ctx context.Context, channel string) (supporting, lacking []string, err error) {
	rows, err := s.orkerInventory(ctx)
	if err != nil {
		return nil, nil, err
	}
	supporting, lacking = sourceHostsOn(rows, channel, s.rawQueue)
	return supporting, lacking, nil
}

// sourceHostsOn splits the rows' source hosts that poll channel by whether
// they serve task identity. A row is matched by the channel its own pool
// resolves to under this engine's default, so the default pool under
// either of its names is one.
func sourceHostsOn(rows []*orkstackv1.Orker, channel, rawQueue string) (supporting, lacking []string) {
	for _, row := range rows {
		if row.GetServiceHost().GetMaxInstances() <= 0 {
			continue
		}
		polls, err := task.QueueForSource(row.GetPool(), rawQueue)
		if err != nil || polls != channel {
			continue
		}
		if row.GetIdentitySupported() {
			supporting = append(supporting, row.GetOrkerId())
		} else {
			lacking = append(lacking, row.GetOrkerId())
		}
	}
	return supporting, lacking
}
