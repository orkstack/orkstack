package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/consent"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/provider/image"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// reasonStoreUnscoped refuses a run that would hold an identity while a
// live Orker's storage credential reaches the control plane or has not been
// checked (docs/REASONS.md).
const reasonStoreUnscoped = "IDENTITY_STORE_UNSCOPED"

// checkIdentityAtSubmit is task identity's part of a submit's preparation,
// for one definition of the run's tree as it runs in namespace ns
// (workload-identity §10): every audience its tasks ask for is one the
// namespace allows now; each of its tokens' subjects fits; with
// identities_current_only, it is the version its owner's current pointer
// names. A definition that asks for nothing
// reads nothing. Every refusal comes before a run id is minted. It answers the
// provider each grant the definition uses is for, which the pools its tasks
// run on must declare (PoolResolver.CheckIdentitySupport).
func (s *Service) checkIdentityAtSubmit(ctx context.Context, ns *orkstackv1.Namespace, wf *orkstackv1.Orkflow, owner, rootOrigin string) (map[string]engine.ProviderNeed, error) {
	if !identity.AsksForIdentity(wf) {
		return nil, nil
	}
	if err := s.checkSubjects(ns, wf, owner); err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, unlessTyped(refusalPause, "IDENTITY_SUBJECT_INVALID", err))
	}
	p, err := s.namespacePolicy(ctx, ns)
	if err != nil {
		return nil, policyReadError(ns.GetName(), err)
	}
	if err := identity.CheckAudiences(ns.GetName(), s.reservedAudiences, p.Audiences, wf); err != nil {
		var reserved *identity.AudienceReservedError
		if errors.As(err, &reserved) {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	if p.IdentitiesCurrentOnly {
		current, err := s.orkflows.Get(ctx, owner, wf.GetName(), "")
		if err != nil {
			return nil, orkflowStoreError(err, "the current version of orkflow %q in namespace %q", wf.GetName(), owner)
		}
		if current.GetVersion() != wf.GetVersion() {
			return nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_NOT_PERMITTED", fmt.Errorf(
				"%s: namespace %q lets only an Orkflow's current version hold identities, and %s@%s is not current (%s is)",
				identity.ReasonNotPermitted, ns.GetName(), wf.GetName(), wf.GetVersion(), current.GetVersion())))
		}
	}
	used, err := s.checkGrants(ctx, ns, p, wf, owner, rootOrigin, true)
	if err != nil {
		return nil, grantRefusal(err)
	}
	return s.providerNeeds(used)
}

// providerNeeds is, by grant, the provider each of used is for. checkGrants
// has judged that the deployment declares it, so one it does not is this
// engine's own fault, and never a grant that nobody is asked about.
func (s *Service) providerNeeds(used map[string]artifacts.GrantSelection) (map[string]engine.ProviderNeed, error) {
	needs := make(map[string]engine.ProviderNeed, len(used))
	for grant, selected := range used {
		p, ok := s.providers.ByName(selected.Provider)
		if !ok {
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("grant %q was judged for provider %q, which this engine does not declare", grant, selected.Provider))
		}
		need := engine.ProviderNeed{Name: p.Name(), Type: p.Type()}
		if ip, ok := p.(*image.Provider); ok {
			// Orkers name an image provider by its digest alone.
			_, need.Image, _ = strings.Cut(ip.Image(), "@")
		}
		needs[grant] = need
	}
	return needs, nil
}

// checkSubjects refuses a definition one of whose tokens' subjects does not
// fit, as it runs in ns and owner owns it, in the form this deployment's
// issuer issues and, with a trust domain, in the other too. An engine that
// issues none holds it to the colon form, the one every deployment has.
func (s *Service) checkSubjects(ns *orkstackv1.Namespace, wf *orkstackv1.Orkflow, owner string) error {
	format, trustDomain := identity.FormatOrk, ""
	if s.issuer != nil {
		format, trustDomain = s.issuer.SubjectFormat(), s.issuer.TrustDomain()
	}
	return identity.CheckSubjects(format, trustDomain, ns.GetName(), owner, wf)
}

// checkGrants judges the grants wf's tasks name as it runs in namespace ns
// under policy p (identity.CheckGrants). rootOrigin is the kind of start of
// the run tree's root. With submitted, a grant for the current version only
// is asked of the Orkflow's owner; before a submit there is no run to judge.
func (s *Service) checkGrants(ctx context.Context, ns *orkstackv1.Namespace, p artifacts.NamespacePolicy, wf *orkstackv1.Orkflow,
	owner, rootOrigin string, submitted bool) (map[string]artifacts.GrantSelection, error) {
	ask := identity.GrantAsk{Namespace: ns.GetName(), Grants: p.Grants, Allowed: ns.GetAllowedSecrets(),
		Owner: owner, Orkflow: wf.GetName(), Origin: rootOrigin, Providers: s.providers.ByName}
	if submitted {
		// One answer for the whole definition, read at most once.
		ask.Current = sync.OnceValues(func() (bool, error) {
			current, err := s.orkflows.Get(ctx, owner, wf.GetName(), "")
			if err != nil {
				return false, orkflowStoreError(err, "the current version of orkflow %q in namespace %q", wf.GetName(), owner)
			}
			return current.GetVersion() == wf.GetVersion(), nil
		})
	}
	return identity.CheckGrants(ask, wf)
}

// checkChildIdentity judges a composed child's subjects and grants at
// validate and create, where no run is: a definition that names no grant
// reads no policy.
func (s *Service) checkChildIdentity(ctx context.Context, ns *orkstackv1.Namespace, wf *orkstackv1.Orkflow, owner string) error {
	if err := s.checkSubjects(ns, wf, owner); err != nil {
		return err
	}
	named := false
	for _, t := range wf.GetTasks() {
		named = named || len(engine.TaskGrants(t)) > 0
	}
	if !named {
		return nil
	}
	p, err := s.namespacePolicy(ctx, ns)
	if err != nil {
		return policyReadError(ns.GetName(), err)
	}
	_, err = s.checkGrants(ctx, ns, p, wf, owner, "", false)
	return err
}

// grantRefusal is a grant's refusal at a submit, FAILED_PRECONDITION: the
// request is right and the namespace or the deployment does not allow it
// now. Any other error is returned as it is.
func grantRefusal(err error) error {
	var refused *identity.GrantRefusedError
	if errors.As(err, &refused) {
		return connect.NewError(connect.CodeFailedPrecondition, err)
	}
	return err
}

// originWord is an origin's kind as a grant and an admission name it.
func originWord(o *orkstackv1.RunOrigin) string {
	return artifacts.OriginWord(o.GetKind())
}

// checkStoreScopedForIdentity refuses, IDENTITY_STORE_UNSCOPED, a run that
// would hold an identity while any live Orker of the deployment reports a
// storage credential that reaches the control plane, or no verdict; with
// identity.unscoped_orkers: report the Orkers are only reported (the
// engine's own report logs them). An inventory that cannot be read is
// unavailable, never "every Orker is scoped".
func (s *Service) checkStoreScopedForIdentity(ctx context.Context) error {
	if s.identityUnscopedOrkers == identity.UnscopedReport {
		return nil
	}
	if s.fleet == nil {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"%s: this engine reads no Orker inventory, so it cannot confirm that every Orker's storage credential is scoped", reasonStoreUnscoped))
	}
	fleet, err := engine.ReadFleet(ctx, s.fleet)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("the Orker inventory could not be read: %w", err)))
	}
	unscoped := engine.UnscopedOrkers(fleet)
	if len(unscoped) == 0 {
		return nil
	}
	names := make([]string, 0, len(unscoped))
	for _, u := range unscoped {
		names = append(names, u.OrkerID+" ("+u.Verdict+")")
	}
	return connect.NewError(connect.CodeFailedPrecondition, refused(refusalWait, waitPool, fmt.Errorf(
		"%s: a run that holds an identity is refused while an Orker's storage credential is not confirmed scoped: %s "+
			"(docs/SECURITY_MODEL.md; identity.unscoped_orkers: report reports them instead)",
		reasonStoreUnscoped, strings.Join(names, ", "))))
}

// treeAsksForIdentity reports whether wf or any Orkflow it composes holds
// an identity. A child that is not there answers false: planChildren
// refuses the run with that reason, which is the one to give. A store that
// does not answer is an error, never "asks for nothing".
func (s *Service) treeAsksForIdentity(ctx context.Context, ns string, wf *orkstackv1.Orkflow) (bool, error) {
	if identity.AsksForIdentity(wf) {
		return true, nil
	}
	// Only a definition that composes reads anything more: the hot path of
	// a submit of a plain Orkflow stays as it was.
	composes := false
	for _, t := range wf.GetTasks() {
		composes = composes || t.GetOrkflow() != nil
	}
	if !composes {
		return false, nil
	}
	asks, err := s.asksFor(ctx, ns, wf.GetName(), wf.GetVersion())
	switch {
	case errors.Is(err, consent.ErrChildMissing), connect.CodeOf(err) == connect.CodeNotFound:
		return false, nil
	case unknownAsks(err):
		// A tree the projection cannot follow is held to every check.
		return true, nil
	case err != nil:
		return false, err
	}
	return !asks.Empty(), nil
}

// The refusals of a run nobody submitted that would hold an identity
// (workload-identity §3.2; docs/REASONS.md).
const (
	reasonStarterNotRecorded  = "IDENTITY_STARTER_NOT_RECORDED"
	reasonStarterNotPermitted = "IDENTITY_STARTER_NOT_PERMITTED"
	reasonStarterNotConsented = "IDENTITY_STARTER_NOT_CONSENTED"
)

// starter is what a schedule's or a trigger's record says of who bound it.
type starter struct {
	kind, name string // the orkctl noun and the object's handle
	binder     string
	verified   bool
	binding    *artifacts.BinderBinding
	consent    consentRecord
}

// checkStarter holds a run a schedule, a trigger or an event source starts,
// that would hold an identity, to the three checks of workload-identity §3.2: a verified
// binder is recorded with the binding that let it bind; that binding still
// grants it run.submit on the Orkflow (no group or claim is read again);
// and its consent is to what the version the run resolves asks for now.
// Each is a refusal only when the fact was read: a record, an access
// document or a definition that could not be read is unavailable, so a
// fire tries again and an invoke answers 503.
func (s *Service) checkStarter(ctx context.Context, ns *orkstackv1.Namespace, msg *orkstackv1.SubmitRunRequest, origin *orkstackv1.RunOrigin) error {
	_, err := s.checkedBinder(ctx, ns, msg, origin)
	return err
}

// checkedBinder is checkStarter, answering the binder it judged as the
// run's admission records it.
func (s *Service) checkedBinder(ctx context.Context, ns *orkstackv1.Namespace, msg *orkstackv1.SubmitRunRequest, origin *orkstackv1.RunOrigin) (*artifacts.AdmittedBinder, error) {
	st, err := s.readStarter(ctx, ns.GetName(), msg, origin)
	if err != nil {
		return nil, err
	}
	return s.judgeStarter(ctx, ns, origin, st, msg.GetOrkflowName(), msg.GetOrkflowVersion())
}

// judgeStarter is checkedBinder's judgement of st, the starter of a run of
// orkflow at version (as written: "" is the current one): its binder
// recorded with the binding that let it bind, that binding still granting
// it run.submit, and its consent to what the version asks for now.
func (s *Service) judgeStarter(ctx context.Context, ns *orkstackv1.Namespace, origin *orkstackv1.RunOrigin, st starter, orkflow, version string) (*artifacts.AdmittedBinder, error) {
	if !st.verified || st.binder == "" || st.binding == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_STARTER_NOT_RECORDED", fmt.Errorf(
			"%s: %s %s has no verified binder recorded with the binding that let it bind; rebind it as a principal who may submit Orkflow %s: `orkctl %s update %s --rebind`",
			reasonStarterNotRecorded, st.kind, st.name, orkflow, st.kind, st.name)))
	}
	s.access.init()
	policy, unavailable := s.access.policy(ctx)
	if unavailable {
		return nil, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("the access document could not be read to judge %s %s's binder", st.kind, st.name)))
	}
	res, err := s.withIDs(ctx, policy, authz.Resource{Namespace: ns.GetName(), Orkflow: orkflow})
	if err != nil {
		return nil, err
	}
	recorded := authz.BinderBinding{Name: st.binding.Name, Selector: st.binding.Selector, Role: st.binding.Role, Scope: st.binding.Scope}
	if ok, why := policy.StillGrants(recorded, st.binder, authz.PermRunSubmit, res); !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, refused(refusalPause, "IDENTITY_STARTER_NOT_PERMITTED", fmt.Errorf(
			"%s: %s %s's binder %s may no longer submit Orkflow %s: %s; rebind it as a principal who may",
			reasonStarterNotPermitted, st.kind, st.name, st.binder, orkflow, why)))
	}
	asks, err := s.asksFor(ctx, ns.GetName(), orkflow, version)
	if err != nil {
		return nil, err
	}
	if st.consent.Digest != asks.Digest {
		return nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_STARTER_NOT_CONSENTED", fmt.Errorf(
			"%s: what Orkflow %s asks for is not what %s %s's consent covers: %s. Consent with `orkctl %s update %s --consent=%s`",
			reasonStarterNotConsented, orkflow, st.kind, st.name, consent.Difference(st.consent.view(), asks), st.kind, st.name, asks.Digest)))
	}
	return &artifacts.AdmittedBinder{Principal: st.binder, Verified: st.verified, Binding: *st.binding}, nil
}

// judgeResumedStarter holds a resume of a run a schedule, a trigger or an
// event source started, that holds an identity, to its starter as a fire is
// held (AGENTS.md §7 reads a run's admission for this one decision): the
// binder is the one the run's admission recorded at submit, never one found
// from what the run submitted, which a schedule whose version floats does not
// name. That binder must still be granted run.submit by the binding recorded
// with it, and the consent its starter holds for it now must be to what the
// run's version asks for now: a trigger's own when that binder still binds
// it, or the newest entry of the schedule for this Orkflow by that binder,
// whatever version it names, or an event source's own while that binder
// still binds it. A consent changed or revoked since refuses; so does a run
// whose admission recorded no binder.
func (s *Service) judgeResumedStarter(ctx context.Context, ns *orkstackv1.Namespace, origin *orkstackv1.RunOrigin, admitted *artifacts.AdmittedBinder, orkflow, version string) error {
	var st starter
	switch origin.GetKind() {
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE:
		st = starter{kind: "schedule", name: origin.GetDescription()}
		if admitted != nil && s.scheduleBindings != nil {
			doc, err := s.scheduleBindings.Get(ctx, ns.GetName(), origin.GetId())
			if err != nil {
				return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("schedule %s's record could not be read: %w", st.name, err)))
			}
			for i := len(doc.Entries) - 1; i >= 0; i-- {
				// Only an entry a verified binder saved holds its consent: one
				// saved since under the same name, unverified, is nobody's.
				if e := doc.Entries[i]; e.OrkflowName == orkflow && e.Binder == admitted.Principal && e.BinderVerified {
					st.consent = scheduleConsentOf(e)
					break
				}
			}
		}
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER:
		st = starter{kind: "trigger", name: origin.GetId()}
		if admitted != nil && s.triggers != nil {
			t, found, err := s.triggers.Get(ctx, origin.GetId())
			if err != nil {
				return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("trigger %s's record could not be read: %w", origin.GetId(), err)))
			}
			if found && t.Binding.Binder == admitted.Principal && t.Binding.Verified {
				st.consent = triggerConsentOf(t.Binding)
			}
		}
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_EVENT_SOURCE:
		st = starter{kind: "event-source", name: origin.GetDescription()}
		if admitted != nil && s.eventSources != nil && st.name != "" {
			src, err := s.eventSources.Get(ctx, ns.GetName(), st.name)
			switch {
			case errors.Is(err, eventsources.ErrNotFound):
			case err != nil:
				return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("event source %s's record could not be read: %w", st.name, err)))
			case src.GetId() == origin.GetId() && src.GetOrkflowName() == orkflow && src.GetBoundBy() == admitted.Principal && src.GetBoundByVerified():
				// Only while that binder still binds the source does it hold a
				// consent for the run.
				st.consent = consentFromView(src.GetConsented())
			}
		}
	default:
		return unknownStart(origin)
	}
	if admitted != nil {
		binding := admitted.Binding
		st.binder, st.verified = admitted.Principal, admitted.Verified
		if binding != (artifacts.BinderBinding{}) {
			st.binding = &binding
		}
	}
	_, err := s.judgeStarter(ctx, ns, origin, st, orkflow, version)
	return err
}

// readStarter reads the record of the object that starts the run. A record
// that cannot be read is unavailable; one that holds no entry for what the
// run submits is a starter with no binder.
func (s *Service) readStarter(ctx context.Context, ns string, msg *orkstackv1.SubmitRunRequest, origin *orkstackv1.RunOrigin) (starter, error) {
	switch origin.GetKind() {
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE:
		st := starter{kind: "schedule", name: origin.GetDescription()}
		if s.scheduleBindings == nil {
			return st, nil
		}
		doc, err := s.scheduleBindings.Get(ctx, ns, origin.GetId())
		if err != nil {
			return st, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("schedule %s's record could not be read: %w", st.name, err)))
		}
		held, err := scheduleSubmission(&orkstackv1.ScheduleRecord{OrkflowName: msg.GetOrkflowName(), OrkflowVersion: msg.GetOrkflowVersion(), Input: msg.GetInput()})
		if err != nil {
			return st, connect.NewError(connect.CodeInternal, err)
		}
		if e, ok := doc.Find(held); ok {
			st.binder, st.verified, st.binding, st.consent = e.Binder, e.BinderVerified, e.BinderBinding, scheduleConsentOf(e)
		}
		return st, nil
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER:
		if s.triggers == nil {
			// An engine that keeps no triggers records no trigger's binder.
			return starter{kind: "trigger", name: origin.GetId()}, nil
		}
		t, found, err := s.triggers.Get(ctx, origin.GetId())
		if err != nil {
			return starter{}, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("trigger %s's record could not be read: %w", origin.GetId(), err)))
		}
		st := starter{kind: "trigger", name: origin.GetId()}
		if !found {
			return st, nil
		}
		b := t.Binding
		st.binder, st.verified, st.consent = b.Binder, b.Verified, triggerConsentOf(b)
		if b.BinderBindingName != "" {
			st.binding = &artifacts.BinderBinding{Name: b.BinderBindingName, Selector: b.BinderBindingSelector, Role: b.BinderBindingRole, Scope: b.BinderBindingScope}
		}
		return st, nil
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_EVENT_SOURCE:
		return s.readSourceStarter(ctx, ns, msg, origin)
	}
	return starter{}, unknownStart(origin)
}

// readSourceStarter reads the event source whose message starts the run. A
// source of another id under the name, or one that binds another Orkflow or
// version than the run submits, is not what its binder bound: a starter with
// no binder.
func (s *Service) readSourceStarter(ctx context.Context, ns string, msg *orkstackv1.SubmitRunRequest, origin *orkstackv1.RunOrigin) (starter, error) {
	st := starter{kind: "event-source", name: origin.GetDescription()}
	if s.eventSources == nil || st.name == "" || origin.GetId() == "" {
		return st, nil
	}
	src, err := s.eventSources.Get(ctx, ns, st.name)
	if errors.Is(err, eventsources.ErrNotFound) {
		return st, nil
	}
	if err != nil {
		return st, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf("event source %s's record could not be read: %w", st.name, err)))
	}
	pinned := src.GetOrkflowVersion()
	if src.GetId() != origin.GetId() || src.GetOrkflowName() != msg.GetOrkflowName() || (pinned != "" && pinned != msg.GetOrkflowVersion()) {
		return st, nil
	}
	st.binder, st.verified, st.consent = src.GetBoundBy(), src.GetBoundByVerified(), consentFromView(src.GetConsented())
	if b := src.GetBinderBinding(); b != nil {
		st.binding = &artifacts.BinderBinding{Name: b.GetName(), Selector: b.GetSelector(), Role: b.GetRole(), Scope: b.GetScope()}
	}
	return st, nil
}

// startedByAnObject reports a run a schedule, a trigger or an event source
// starts: the runs nobody submitted that checkStarter judges. A start that is neither
// that nor a person's is refused: a kind this function does not name must
// never pass for a submit.
func startedByAnObject(origin *orkstackv1.RunOrigin) (bool, error) {
	switch origin.GetKind() {
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE, orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER,
		orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_EVENT_SOURCE:
		return true, nil
	case orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT, orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_RUN_AGAIN:
		return false, nil
	}
	return false, unknownStart(origin)
}

// unknownStart refuses a run that would hold an identity and whose kind of
// start has no binder to judge and no person who submitted it.
func unknownStart(origin *orkstackv1.RunOrigin) error {
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%s: a run started by %q holds no identity: that start is neither a person's nor one whose binder is recorded",
		reasonStarterNotRecorded, originWord(origin)))
}
