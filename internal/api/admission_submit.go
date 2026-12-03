package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The admission record at submit (docs/TASK_IDENTITY.md, "The admission
// record"; workload-identity §3.1 rules 2 to 5). A run of a tree in which any
// run holds an identity is admitted: before its key is claimed or it is
// started, an engine writes, under the candidate run id, a record of what
// each of its tasks may hold and who may start it, named by its own SHA-256.
// The run's plan carries that digest, so the record and the plan are one
// value. Its children are admitted the same way, each naming its parent's
// run id and record, top-down.
//
// prepare decides everything but the ids (prepareAdmission); admitRun draws
// a nonce for one candidate id, builds the tree's records, writes them, and
// sets each plan's digest. It is the one step the submit paths and a fire
// call, right after they draw an id and before the claim or the start.

// AdmissionRecords is the store of the admission and chain records: the
// deployment's identity record store.
type AdmissionRecords interface {
	WriteAdmission(ctx context.Context, a artifacts.Admission) (sha256Hex string, created bool, err error)
	DeleteAdmission(ctx context.Context, namespace, runID, sha256Hex string) error
	CompleteChain(ctx context.Context, namespace, runID string, c artifacts.Chain) error
}

// admissionWriteBound is rule 3's bound on rule 4's writes, on the engine's
// own clock.
const admissionWriteBound = 10 * time.Second

// The reasons of a tree that cannot be admitted (docs/REASONS.md).
const (
	reasonIdentityOff = "IDENTITY_OFF"
	// reasonIdentityNotEnforced is a tree that holds an identity on an
	// engine that does not enforce authentication: task identity exists only
	// where callers are authenticated (AGENTS.md §6).
	reasonIdentityNotEnforced = "IDENTITY_AUTH_NOT_ENFORCED"
	reasonAttemptsOverLimit   = "IDENTITY_ATTEMPTS_OVER_LIMIT"
	reasonTableTooLarge       = "IDENTITY_TABLE_TOO_LARGE"
)

// admissionTree is a tree's admissions as prepare decides them: everything
// but each run's id, nonce, starter and time, which admitRun fills for one
// candidate.
type admissionTree struct {
	root *admittedRun
}

// admittedRun is one run's admission before its ids, and the plan that
// will carry its digest.
type admittedRun struct {
	template artifacts.Admission
	plan     *engine.RunPlan
	children []admittedChild
}

// admittedChild is a composed task's child run: its plan entry, whose run
// id mintChildren draws after prepareAdmission, and its admission.
type admittedChild struct {
	taskID string
	entry  *engine.ChildRunPlan
	run    *admittedRun
	// passes is the artifacts the task passes its child.
	passes []passedArtifact
}

// passedArtifact is one artifact a composed task passes under input: from, of
// a task of the composing run, or that run's own received artifact through.
type passedArtifact struct {
	input   string
	from    artifacts.StartArtifact
	through string
}

// placeholderAdmission is the digest a plan carries while prepare measures
// it: the same length as the one admitRun sets.
func placeholderAdmission() string { return strings.Repeat("0", 64) }

// prepareAdmission decides the admissions of a tree that holds an
// identity or is sealed, and nil for any other: a sealed tree is an admitted
// tree, whose record GetPayloadKey releases its key against, and whose
// digest its plans' PayloadKey carries where they carry no Identity. It reads the namespace's
// policy and ids, and refuses before anything is minted: an engine with no
// issuer, a task whose attempts would pass identity.attempts.max. Each plan
// of the tree is given a placeholder digest, so the plan's size is measured
// with it.
func (s *Service) prepareAdmission(ctx context.Context, ns *orkstackv1.Namespace, planned *orkstackv1.Orkflow,
	plan *engine.RunPlan, origin *orkstackv1.RunOrigin, binder *artifacts.AdmittedBinder, holds, sealed bool) (*admissionTree, error) {
	if !holds && !sealed {
		return nil, nil
	}
	if s.issuer == nil || s.identityAdmissions == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"%s: Orkflow %s@%s %s, and this engine issues none (identity.issuer is unset)",
			reasonIdentityOff, planned.GetName(), planned.GetVersion(), admittedWhy(holds)))
	}
	// The mode the API enforces with (AccessControl.Mode, what its middleware
	// gives every request), read here for a submit, a fire and a trigger
	// alike. A lowering that lands while a run is open is the mint's to
	// refuse: it issues no token outside enforce.
	if mode := s.enforcedMode(); mode != authn.ModeEnforce {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"%s: Orkflow %s@%s %s, and this engine does not enforce authentication (auth.mode is %s): "+
				"a run is admitted only for callers that were authenticated",
			reasonIdentityNotEnforced, planned.GetName(), planned.GetVersion(), admittedWhy(holds), mode))
	}
	policy, err := s.namespacePolicy(ctx, ns)
	if err != nil {
		return nil, policyReadError(ns.GetName(), err)
	}
	extra := int32(s.identityAttemptsExtra)
	if policy.AttemptsExtra != nil {
		extra = *policy.AttemptsExtra
	}
	nsID, err := s.namespaceID(ctx, ns.GetName(), true)
	if err != nil {
		return nil, err
	}
	common := artifacts.Admission{
		Version:       1,
		Namespace:     artifacts.ResolveNamespace(ns.GetName()),
		Origin:        admittedOrigin(origin, binder),
		EngineBuild:   s.engineBuild,
		Issuer:        s.issuer.URL(),
		SubjectFormat: string(s.issuer.SubjectFormat()),
		TrustDomain:   s.issuer.TrustDomain(),
		NamespaceID:   nsID,
		TokenTTL:      int32(s.identityTokenTTL / time.Second),
		AttemptsExtra: extra,
		CommitWait:    int32(s.identityCommitWait / time.Second),
		SpecVersion:   int(task.IdentitySpecVersion),
		ValueRecords:  artifacts.RecordFormat,
	}
	root, err := s.admittedRunOf(ctx, grantsIn{ns: ns, policy: policy, rootOrigin: originWord(origin), identity: holds}, common, planned, plan, nil)
	if err != nil {
		return nil, err
	}
	return &admissionTree{root: root}, nil
}

// admittedRunOf is one run's admission and, recursively, its children's.
// start is what the start of a run below the root follows, under placeholder
// run ids as long as the ids buildAdmissions writes; nil for the root.
func (s *Service) admittedRunOf(ctx context.Context, in grantsIn, common artifacts.Admission, wf *orkstackv1.Orkflow, plan *engine.RunPlan, start *startFollows) (*admittedRun, error) {
	// Another namespace's definition, and whatever runs below it, is not told
	// who submitted the tree: its tokens are read by that namespace's code.
	if wf.GetDefinitionNamespace() != "" {
		common.Origin.Principal, common.Origin.Verified = "", false
	}
	a := common
	// Before anything is read or written of the Orkflow (orkflowID ensures
	// its id): a definition with no digest admits nothing.
	if _, err := definitionDigestOf(wf); err != nil {
		return nil, err
	}
	// A shared child's planned definition is in the namespace it runs in and
	// names its owner apart; its record, and so its tokens, are its owner's.
	owner := common.Namespace
	if o := engine.DefinitionOwner(wf); wf.GetDefinitionNamespace() != "" && o != common.Namespace {
		owner = o
		a.OrkflowNamespace = owner
	}
	orkflowID, err := s.orkflowID(ctx, owner, wf.GetName(), true)
	if err != nil {
		return nil, err
	}
	a.OrkflowID = orkflowID
	// Judged again under the one policy this admission is made from: what
	// the record pins was allowed by what the record was read from.
	if a.Grants, err = s.checkGrants(ctx, in.ns, in.policy, wf, owner, in.rootOrigin, true); err != nil {
		return nil, grantRefusal(err)
	}
	var completes []string
	if a, completes, err = admissionTemplate(a, wf, plan, s.identityAttemptsMax); err != nil {
		return nil, err
	}
	a.SessionTags = s.sessionTagsOf(a)
	if start != nil {
		a.Completes, a.StartFollows, a.StartArtifacts = completes, start.refs, start.artifacts
	}
	if err := checkAdmissionTemplate(a); err != nil {
		return nil, err
	}
	if err := s.pinAdmission(plan, in.identity, a, placeholderAdmission()); err != nil {
		return nil, err
	}
	run := &admittedRun{template: a, plan: plan}
	for _, t := range wf.GetTasks() {
		entry := plan.Children[t.GetId()]
		if t.GetOrkflow() == nil || entry == nil {
			continue
		}
		def, err := entry.Definition()
		if err != nil {
			return nil, notAdmissible(fmt.Errorf("task %q's child run: %w", t.GetId(), err))
		}
		passes := passedBy(wf, t)
		child, err := s.admittedRunOf(ctx, in, common, def, &entry.Plan, &startFollows{refs: followedAbove(a, t.GetId(), placeholderRunID),
			artifacts: receivedAbove(a, passes, placeholderRunID)})
		if err != nil {
			return nil, err
		}
		run.children = append(run.children, admittedChild{taskID: t.GetId(), entry: entry, run: child, passes: passes})
	}
	return run, nil
}

// startFollows is what a child run's start follows, and the artifacts it
// receives.
type startFollows struct {
	refs      []artifacts.FollowRef
	artifacts map[string]artifacts.StartArtifact
}

// passedBy is what t, a composed task of wf, passes its child.
func passedBy(wf *orkstackv1.Orkflow, t *orkstackv1.Task) []passedArtifact {
	var out []passedArtifact
	handler := t.GetJoin() == orkstackv1.JoinPolicy_JOIN_POLICY_ANY_FAILED || t.GetJoin() == orkstackv1.JoinPolicy_JOIN_POLICY_ALL_DONE
	for _, b := range t.GetChildArtifacts() {
		if b.GetTaskId() == dsl.InputsProducer {
			out = append(out, passedArtifact{input: b.GetInput(), through: b.GetName()})
			continue
		}
		src := artifacts.StartArtifact{TaskID: b.GetTaskId(), Kind: artifacts.FollowContainer, Name: b.GetName(), Handler: handler}
		for _, producer := range wf.GetTasks() {
			if producer.GetId() == b.GetTaskId() {
				src.Kind = identity.RecordKind(producer)
			}
		}
		out = append(out, passedArtifact{input: b.GetInput(), from: src})
	}
	return out
}

// receivedAbove is what the child receives of the artifacts passes, in the
// composing run admitted as a, whose id is runID. One passed through keeps
// its first passer's word on whether a record must be there: the run that
// passes it on received it.
func receivedAbove(a artifacts.Admission, passes []passedArtifact, runID string) map[string]artifacts.StartArtifact {
	if len(passes) == 0 {
		return nil
	}
	out := make(map[string]artifacts.StartArtifact, len(passes))
	for _, p := range passes {
		src := p.from
		src.RunID = runID
		if p.through != "" {
			src = a.StartArtifacts[p.through]
		}
		out[p.input] = src
	}
	return out
}

// placeholderRunID is as long as a run id.
var placeholderRunID = "ork-" + strings.Repeat("0", 26)

// followedAbove is what the start of the child that task composes follows,
// in the parent admitted as a, whose run is runID: what task follows, each
// named with its run.
func followedAbove(a artifacts.Admission, taskID, runID string) []artifacts.FollowRef {
	refs := slices.Clone(identity.FollowedBy(a, taskID))
	for i := range refs {
		if refs[i].RunID == "" {
			refs[i].RunID = runID
		}
	}
	return refs
}

// admittedTasks is the table of every task of wf that runs a container,
// and the distinct identity sets they name. A task whose attempts would
// pass identity.attempts.max is refused, naming it.
func admittedTasks(wf *orkstackv1.Orkflow, plan *engine.RunPlan, extra, tokenTTL int32, grants map[string]artifacts.GrantSelection, attemptsMax int) (map[string]artifacts.AdmittedTask, []artifacts.IdentitySet, error) {
	tasks := map[string]artifacts.AdmittedTask{}
	var sets []artifacts.IdentitySet
	for _, t := range wf.GetTasks() {
		if t.GetAwait() != nil || t.GetSleep() != nil || t.GetOrkflow() != nil {
			continue
		}
		digest, members, err := task.IdentitySpecDigest(task.IdentitySpecVersion, task.IdentitySpecOfTask(t, engine.IdentityGrants(t, grants)))
		if err != nil {
			return nil, nil, notAdmissible(fmt.Errorf("task %q: %w", t.GetId(), err))
		}
		pool := t.GetPool()
		if pool == "" {
			pool = task.DefaultPool
		}
		row := artifacts.AdmittedTask{Pool: pool, SpecSHA256: digest, SpecMembers: identity.SpecMemberPrefixes(members), MaxItems: t.GetEach().GetMaxItems(), Inputs: slices.Clone(t.GetInputArtifacts())}
		if identity.TaskHoldsIdentity(t) {
			slots, err := identity.Slots(int(t.GetRetry().GetMaximumAttempts()), int(extra), attemptsMax)
			var over *identity.AttemptsOverLimitError
			switch {
			case errors.As(err, &over):
				return nil, nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_ATTEMPTS_OVER_LIMIT", fmt.Errorf(
					"%s: task %q of Orkflow %s@%s: %d attempts may hold its identities (max(1, retry.maximum_attempts) + attempts_extra %d), over identity.attempts.max (%d)",
					reasonAttemptsOverLimit, t.GetId(), wf.GetName(), wf.GetVersion(), over.Slots, extra, over.Limit)))
			case err != nil:
				return nil, nil, notAdmissible(fmt.Errorf("task %q: %w", t.GetId(), err))
			}
			if len(t.GetIdentities()) > 0 {
				row.Set = setIndex(&sets, admittedSet(t, tokenTTL))
			}
			row.Grants = engine.TaskGrants(t)
			row.IdentitySlots = int32(slots)
			deadline := engine.AttemptDeadlineSeconds(t, plan.TransferBudgetSeconds)
			if deadline > math.MaxInt32 {
				return nil, nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_DEADLINE_TOO_LARGE", fmt.Errorf(
					"task %q of Orkflow %s@%s: an attempt's deadline of %d s cannot be admitted", t.GetId(), wf.GetName(), wf.GetVersion(), deadline)))
			}
			row.AttemptDeadline = int32(deadline)
		}
		tasks[t.GetId()] = row
	}
	return tasks, sets, nil
}

// grantsIn is what a tree's grants are judged by: the namespace it runs in,
// its policy as read once for the tree, and what started the root.
type grantsIn struct {
	ns         *orkstackv1.Namespace
	policy     artifacts.NamespacePolicy
	rootOrigin string
	// identity is a tree that holds an identity: its plans carry their
	// admission as Identity. A sealed tree that holds none carries it on
	// its PayloadKey, and its results are not recorded by the engine.
	identity bool
}

// admittedSet is t's identities as the admission holds them. An identity
// that names no life, as the DSL allows, is admitted with tokenTTL, the
// deployment's identity.token.ttl the admission pins: the record says the
// life each token is asked for, and the mint asks for it.
func admittedSet(t *orkstackv1.Task, tokenTTL int32) artifacts.IdentitySet {
	var set artifacts.IdentitySet
	for _, id := range t.GetIdentities() {
		refresh := artifacts.RefreshRequired
		if id.GetRefresh() == orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT {
			refresh = artifacts.RefreshBestEffort
		}
		ttl := id.GetTtlSeconds()
		if ttl == 0 {
			ttl = tokenTTL
		}
		set.Identities = append(set.Identities, artifacts.AdmittedIdentity{
			Name: id.GetName(), Audience: id.GetAudience(), TTLSeconds: ttl, Refresh: refresh})
	}
	return set
}

// setIndex is set's 1-based position in sets, appended when it is new:
// tasks that declare the same identities share one entry.
func setIndex(sets *[]artifacts.IdentitySet, set artifacts.IdentitySet) int {
	for i, s := range *sets {
		if slices.Equal(s.Identities, set.Identities) {
			return i + 1
		}
	}
	*sets = append(*sets, set)
	return len(*sets)
}

// admittedOrigin is what started the run, as admitted, with a stored
// starter's binder.
func admittedOrigin(o *orkstackv1.RunOrigin, binder *artifacts.AdmittedBinder) artifacts.AdmittedOrigin {
	return artifacts.AdmittedOrigin{
		Kind:      originWord(o),
		ID:        o.GetId(),
		Principal: o.GetPrincipal(),
		Verified:  o.GetPrincipalVerified(),
		Binder:    binder,
	}
}

// admittedRecords is what one admitRun created: the only records a cleanup
// may delete.
type admittedRecords struct {
	namespace string
	created   []admittedRecord
}

type admittedRecord struct{ runID, sha256Hex string }

// admitRun admits the tree for the candidate runID: it draws a nonce for
// each run, builds the root's record and then each child's, each naming its
// parent's run id and digest, writes them create-only, children first, and
// sets each plan's digest. A tree with no admission writes nothing and
// returns nil. A write that fails is unavailable, and what this call
// created is deleted on the engine's own clock before it answers (rule 5).
func (s *Service) admitRun(ctx context.Context, sub *submission, runID string, starter artifacts.Starter) (*admittedRecords, error) {
	if sub.admission == nil {
		return nil, nil
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionWriteBound)
	defer cancel()
	at := s.now().UTC().Truncate(time.Millisecond)
	built, err := buildAdmissions(sub.admission.root, runID, "", startFollows{}, starter, at)
	if err != nil {
		return nil, notAdmissible(fmt.Errorf("the run's admission: %w", err))
	}
	records := &admittedRecords{namespace: artifacts.ResolveNamespace(sub.namespace)}
	// Children first, the run's own last: no record is written before a
	// record it names.
	for i := len(built) - 1; i >= 0; i-- {
		b := built[i]
		sha, created, err := s.identityAdmissions.WriteAdmission(work, b.admission)
		if err == nil && sha != b.sha256Hex {
			if created {
				records.created = append(records.created, admittedRecord{runID: b.admission.RunID, sha256Hex: sha})
			}
			err = errors.New("the store named it by another digest")
		}
		if err != nil {
			// A write that failed may still have landed: it is deleted with
			// the rest, and a delete of what is not there is no error.
			records.created = append(records.created, admittedRecord{runID: b.admission.RunID, sha256Hex: b.sha256Hex})
			s.deleteAdmissions(ctx, records)
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf(
				"write the admission record of run %s: %w; %s", b.admission.RunID, withoutDigest(err, b.sha256Hex), submitAgain(*sub)))
		}
		if created {
			records.created = append(records.created, admittedRecord{runID: b.admission.RunID, sha256Hex: sha})
		}
	}
	for _, b := range built {
		// The root's plan is the submission's own; a child's is its entry
		// in that plan's tree.
		plan := b.run.plan
		if b.run == sub.admission.root {
			plan = &sub.plan
		}
		if err := s.pinAdmission(plan, plan.Identity != nil, b.admission, b.sha256Hex); err != nil {
			s.deleteAdmissions(ctx, records)
			return nil, err
		}
	}
	return records, nil
}

// builtAdmission is one run's record, its digest, and the run it was built
// for.
type builtAdmission struct {
	run       *admittedRun
	admission artifacts.Admission
	sha256Hex string
}

// buildAdmissions builds run's record for runID and then, recursively, each
// child's after its parent's. rootRunID is "" for the root itself, and
// start is what the run's start follows and receives, nothing for the root.
func buildAdmissions(run *admittedRun, runID, rootRunID string, start startFollows, starter artifacts.Starter, at time.Time) ([]builtAdmission, error) {
	a, err := Admitted(run.template, runID, rootRunID, starter, at)
	if err != nil {
		return nil, err
	}
	a.StartFollows, a.StartArtifacts = start.refs, start.artifacts
	// Each composed task's child run, by id: what ties a child's start to
	// the task of its parent that composes it, not only to the parent run.
	for _, c := range run.children {
		if c.entry.RunID == "" {
			return nil, fmt.Errorf("task %q's child run has no id yet", c.taskID)
		}
		if a.Children == nil {
			a.Children = map[string]string{}
		}
		a.Children[c.taskID] = c.entry.RunID
	}
	_, sha, err := artifacts.EncodeAdmission(a)
	if err != nil {
		return nil, err
	}
	out := []builtAdmission{{run: run, admission: a, sha256Hex: sha}}
	root := rootRunID
	if root == "" {
		root = runID
	}
	for _, c := range run.children {
		below, err := buildAdmissions(c.run, c.entry.RunID, root, startFollows{refs: followedAbove(a, c.taskID, runID),
			artifacts: receivedAbove(a, c.passes, runID)}, artifacts.Starter{
			Kind: artifacts.StarterParentRun, RunID: runID, AdmissionSHA256: sha, TaskID: c.taskID}, at)
		if err != nil {
			return nil, err
		}
		out = append(out, below...)
	}
	return out, nil
}

// deleteAdmissions deletes what one admitRun created, for a candidate no
// start was attempted for, on the engine's own clock. What it cannot delete
// is logged and counted: an orphan the operator's sweep removes.
func (s *Service) deleteAdmissions(ctx context.Context, records *admittedRecords) {
	if records == nil || len(records.created) == 0 {
		return
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionWriteBound)
	defer cancel()
	for _, r := range records.created {
		if err := s.identityAdmissions.DeleteAdmission(work, records.namespace, r.runID, r.sha256Hex); err != nil {
			s.logger.Warn("an admission record of a run that never started could not be deleted; the operator's sweep removes it",
				"run_id", r.runID, "err", withoutDigest(err, r.sha256Hex))
			if s.onAdmissionOrphan != nil {
				s.onAdmissionOrphan(ctx)
			}
		}
	}
	records.created = nil
}

// admitCandidate admits the tree for a candidate an engine is about to claim
// or start itself, and writes the run's definition, when it is passed by
// reference, and its tree's run-context object under the id too: everything
// the start will reference is
// written before the key is claimed (rule 4). It returns nil records for a
// tree with no admission, and writes nothing then.
func (s *Service) admitCandidate(ctx context.Context, sub *submission, runID string) (*admittedRecords, error) {
	records, err := s.admitRun(ctx, sub, runID, artifacts.Starter{Kind: artifacts.StarterEngine})
	if err != nil || records == nil {
		return records, err
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionWriteBound)
	defer cancel()
	// Its definition, when passed by reference, and its tree's run-context
	// object (E86), so an admitted tree's tasks get their run context.
	if err := s.writeRunObjects(work, runID, *sub); err != nil {
		s.deleteAdmissions(ctx, records)
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("%w; %s", err, submitAgain(*sub)))
	}
	return records, nil
}

// chainWriteBound bounds the eager write of a root's chain record after its
// start: any engine that needs the record later completes it.
const chainWriteBound = 5 * time.Second

// completeChain writes a root's chain record from its start's answer: the
// execution the start opened and the admission its plan names. A failure is
// logged and nothing more: whichever engine first needs the record writes
// it from the start itself (docs/TASK_IDENTITY.md, "The start").
func (s *Service) completeChain(ctx context.Context, sub submission, runID, executionID string) {
	if sub.plan.AdmissionSHA256() == "" || s.identityAdmissions == nil {
		return
	}
	if executionID == "" {
		s.logger.Debug("a started run's chain record is left to the first engine that needs it: the start named no execution", "run_id", runID)
		return
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), chainWriteBound)
	defer cancel()
	err := s.identityAdmissions.CompleteChain(work, artifacts.ResolveNamespace(sub.namespace), runID,
		artifacts.Chain{FirstExecutionID: executionID, AdmissionSHA256: sub.plan.AdmissionSHA256()})
	switch {
	case err == nil:
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled):
		s.logger.Warn("a started run's chain record was not written in time; the first engine that needs it writes it",
			"run_id", runID, "err", err)
	default:
		s.logger.Error("a started run's chain record was not written; the first engine that needs it writes it from the run's first start",
			"run_id", runID, "err", err)
	}
}

// IdentityPlanOf is what a run's plan carries of its admission a, named
// sha256Hex: derived from the record, never built beside it, and the boot's
// answer that the cluster indexes the mark such a run is started with.
func IdentityPlanOf(a artifacts.Admission, sha256Hex string, indexed bool) *engine.IdentityPlan {
	p := &engine.IdentityPlan{AdmissionSHA256: sha256Hex, Issuer: a.Issuer, TokenTTLSeconds: a.TokenTTL,
		SpecVersion: uint32(a.SpecVersion), AttemptsExtra: a.AttemptsExtra, CommitWaitSeconds: a.CommitWait, Indexed: indexed}
	if len(a.Grants) > 0 {
		p.Grants = maps.Clone(a.Grants)
	}
	if a.ValueRecords > 0 {
		budget := engine.DefaultRecordBudget
		p.ValueRecords, p.RecordBudget = a.ValueRecords, &budget
		p.ResolutionsPerPass, p.NonesPerAwait = engine.DefaultResolutionsPerPass, engine.DefaultNonesPerAwait
	}
	return p
}

// withoutDigest is err with an admission's digest taken out of its text: a
// store's error names the object it failed on, and a record's name is a
// secret until its run starts. Its chain is kept for errors.Is and As.
func withoutDigest(err error, sha256Hex string) error {
	if err == nil || sha256Hex == "" || !strings.Contains(err.Error(), sha256Hex) {
		return err
	}
	return &scrubbedError{msg: strings.ReplaceAll(err.Error(), sha256Hex, "<admission>"), err: err}
}

type scrubbedError struct {
	msg string
	err error
}

func (e *scrubbedError) Error() string { return e.msg }
func (e *scrubbedError) Unwrap() error { return e.err }

// checkAdmissionTemplate refuses, before any id is drawn, a run whose
// record could never be written: what it holds is held to the record's
// rules, and its table to the record's bound with room for the ids,
// starter and nonce admitRun adds (IDENTITY_TABLE_TOO_LARGE, a property of
// the definition, so every submit and fire of it would fail alike).
func checkAdmissionTemplate(a artifacts.Admission) error {
	probe := a
	probe.RunID = placeholderRunID
	probe.Nonce = strings.Repeat("0", 32)
	probe.AdmittedAt = time.Unix(0, 0).UTC()
	probe.Starter = artifacts.Starter{Kind: artifacts.StarterEngine}
	if len(a.StartArtifacts) > 0 {
		probe.Starter = artifacts.Starter{Kind: artifacts.StarterParentRun, RunID: placeholderRunID, AdmissionSHA256: placeholderAdmission(), TaskID: "t"}
	}
	raw, _, err := artifacts.EncodeAdmission(probe)
	if errors.Is(err, artifacts.ErrAdmissionTooLarge) || (err == nil && len(raw) > artifacts.MaxAdmissionBytes-admissionHeadroom) {
		return connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_TABLE_TOO_LARGE", fmt.Errorf(
			"%s: Orkflow %s@%s's tasks do not fit one admission record of %d KiB; split it into composed Orkflows",
			reasonTableTooLarge, a.Orkflow, a.OrkflowVersion, artifacts.MaxAdmissionBytes>>10)))
	}
	if err != nil {
		return notAdmissible(fmt.Errorf("the Orkflow %s@%s: %w", a.Orkflow, a.OrkflowVersion, err))
	}
	return nil
}

// admissionHeadroom is the room checkAdmissionTemplate leaves for what a
// record's ids and starter add to the template it measures.
const admissionHeadroom = 1 << 10

// admittedWhy is why a tree is admitted, for a refusal's words.
func admittedWhy(holds bool) string {
	if holds {
		return "holds a task identity"
	}
	return "runs in a namespace whose payloads are encrypted"
}

// unadmittedPlan says whether plan would start an admitted run before its
// record was written: the placeholder prepare measured with is still there.
func unadmittedPlan(plan engine.RunPlan) bool {
	return plan.AdmissionSHA256() == placeholderAdmission()
}

// pinAdmission puts a's digest on plan: as its Identity for a tree that
// holds an identity, else on its PayloadKey, which a sealed tree's plan
// always has.
func (s *Service) pinAdmission(plan *engine.RunPlan, identity bool, a artifacts.Admission, sha256Hex string) error {
	if identity {
		plan.Identity = IdentityPlanOf(a, sha256Hex, s.resultsRecordedIndexed)
		return nil
	}
	if plan.PayloadKey == nil {
		// An admitted run whose plan could carry no digest would start
		// unadmitted: never.
		return notAdmissible(fmt.Errorf("run %s's plan has neither an identity nor a payload key to name its admission by", a.RunID))
	}
	plan.PayloadKey.AdmissionSHA256 = sha256Hex
	return nil
}

// enforcedMode is the authentication mode this engine's API enforces with:
// asserted where it decides none.
func (s *Service) enforcedMode() string {
	if s.access == nil || s.access.Mode == "" {
		return authn.ModeAsserted
	}
	return s.access.Mode
}

// AdmissionTemplate is what an admission says of the planned definition wf
// and its plan, beside what common holds (the engine's and the namespace's
// part, and the grants the run was allowed): the Orkflow and its digest, each
// task's admitted row, and what each task follows. It is the one way SubmitRun
// makes it, and a test that admits a run makes it so too. attemptsMax is
// identity.attempts.max. It decides nothing else: the grants, the Orkflow's
// id and the template's own check are SubmitRun's (admittedRunOf), and a
// caller that writes its result has checked none of them.
func AdmissionTemplate(common artifacts.Admission, wf *orkstackv1.Orkflow, plan *engine.RunPlan, attemptsMax int) (artifacts.Admission, error) {
	a, _, err := admissionTemplate(common, wf, plan, attemptsMax)
	return a, err
}

// admissionTemplate is AdmissionTemplate, and the tasks whose records a child
// run's outputs complete with.
func admissionTemplate(common artifacts.Admission, wf *orkstackv1.Orkflow, plan *engine.RunPlan, attemptsMax int) (artifacts.Admission, []string, error) {
	a := common
	a.Orkflow, a.OrkflowVersion = wf.GetName(), wf.GetVersion()
	digest, err := definitionDigestOf(wf)
	if err != nil {
		return artifacts.Admission{}, nil, err
	}
	a.DefinitionDigest = digest
	tasks, sets, err := admittedTasks(wf, plan, common.AttemptsExtra, common.TokenTTL, a.Grants, attemptsMax)
	if err != nil {
		return artifacts.Admission{}, nil, err
	}
	a.Tasks, a.Sets = tasks, sets
	follows, completes := identity.Follows(wf)
	a.Follows = follows
	return a, completes, nil
}

// definitionDigestOf is wf's digest as a record holds it: its bytes, where a
// definition names its algorithm too; one with no SHA-256 digest is refused.
func definitionDigestOf(wf *orkstackv1.Orkflow) (string, error) {
	digest, ok := strings.CutPrefix(wf.GetDefinitionDigest(), "sha256:")
	if !ok {
		return "", notAdmissible(fmt.Errorf("the Orkflow %s@%s has no SHA-256 definition digest: %q",
			wf.GetName(), wf.GetVersion(), wf.GetDefinitionDigest()))
	}
	return digest, nil
}

// Admitted is template admitted for run runID, started by starter at at,
// below root rootRunID ("" for a root), with a nonce of its own: the record
// SubmitRun writes before it starts the run. It checks nothing. The template's
// maps are shared with what it answers, as they are between a tree's runs.
func Admitted(template artifacts.Admission, runID, rootRunID string, starter artifacts.Starter, at time.Time) (artifacts.Admission, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return artifacts.Admission{}, fmt.Errorf("draw the admission's nonce: %w", err)
	}
	a := template
	a.RunID, a.Starter, a.RootRunID, a.Nonce, a.AdmittedAt = runID, starter, rootRunID, hex.EncodeToString(nonce), at
	return a, nil
}

// notAdmissible refuses a run whose admission cannot be built: a refusal
// with its own reason, never an internal error, and nothing is written. The
// message names what could not be admitted.
func notAdmissible(err error) error {
	return connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "IDENTITY_NOT_ADMISSIBLE",
		fmt.Errorf("IDENTITY_NOT_ADMISSIBLE: %w", err)))
}
