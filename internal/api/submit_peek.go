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
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// peekState is what the read-only peek leaves for the rest of one submission:
// a transient key-read wait to fold into a later refusal, an unstarted claim
// the exact retry saw, and whether the key was read unbound (so the keyed
// submit knows no slot existed before it started its own head read; the head
// CAS remains authoritative).
type peekState struct {
	transient error
	unstarted *unstartedClaim
	unbound   bool
}

// unstartedClaim names a claimed key whose run the peek found in neither the
// cluster nor the archive, with the head slot's exact claim execution so a
// later refusal answers from its life.
type unstartedClaim struct {
	key    string
	target claimCoords
	slot   artifacts.ClaimSlot
}

// sourceRead is the source-run facts one submission reads, kept so the peek
// and originForRequest share a single runFactsIn read.
type sourceRead struct {
	runID string
	facts runFacts
	err   error
	done  bool
}

func (s *Service) factsForSource(ctx context.Context, source *sourceRead, runID, namespace string) (runFacts, error) {
	if source != nil && source.done && source.runID == runID {
		return source.facts, source.err
	}
	facts, err := s.runFactsIn(ctx, runID, namespace)
	if source != nil {
		source.runID, source.facts, source.err, source.done = runID, facts, err, true
	}
	return facts, err
}

// peekResult is the internal result of one read-only peek.
type peekResult struct {
	resp      *connect.Response[orkstackv1.SubmitRunResponse]
	answered  bool
	err       error
	transient error
}

// peekKeyed is the three-value entry the design names: it peeks with no source
// facts pre-read and no state, for a caller that only wants a final answer or
// a wait.
func (s *Service) peekKeyed(ctx context.Context, msg *orkstackv1.SubmitRunRequest, origin *orkstackv1.RunOrigin) (*connect.Response[orkstackv1.SubmitRunResponse], bool, error) {
	res := s.peekKeyedWith(ctx, msg, origin, nil, &peekState{})
	if res.answered {
		return res.resp, true, res.err
	}
	return nil, false, res.transient
}

// peekKeyedWith is the one read-only peek for every keyed submission. It
// runs the keyed entry gate before any head read, reads the claim head once,
// evaluates only the caller's own owner slot digest, the shared slot and the
// head's state, answers exact retries and D4 run-again retries from head slot
// metadata and the run read, and falls through for everything else. It never
// CASes or poisons the head, never Attach/Admit/Start, and starts nothing.
func (s *Service) peekKeyedWith(
	ctx context.Context,
	msg *orkstackv1.SubmitRunRequest,
	origin *orkstackv1.RunOrigin,
	source *sourceRead,
	state *peekState,
) peekResult {
	key := msg.GetIdempotencyKey()
	if key == "" {
		return peekResult{}
	}
	if err := validateClaimKey(key); err != nil {
		return peekResult{answered: true, err: err}
	}
	ns, err := s.namespace(ctx, msg.GetNamespace())
	if err != nil {
		return peekResult{} // the same refusal comes from the source check or prepare
	}
	if err := s.checkKeyedEntryGate(ctx); err != nil {
		return peekResult{answered: true, err: err}
	}
	coords, err := s.resolveClaimCoords(ctx, ns.GetName(), key, origin)
	if err != nil {
		return peekResult{answered: true, err: err}
	}
	binding, err := s.binding(ns.GetName())
	if err != nil {
		return peekResult{}
	}
	// A key is answered from the cluster's head and run reads only. With no
	// Reader there is no answer, and the peek never falls back to process-local
	// starts.
	if binding.Reader == nil || firstStartOf(binding) == nil {
		return peekResult{}
	}
	fingerprint, err := submissionFingerprint(msg)
	if err != nil {
		return peekResult{answered: true, err: connect.NewError(connect.CodeInvalidArgument, err)}
	}
	head, _, exists, err := s.readClaimHeadRaw(ctx, coords.headKey)
	if err != nil {
		answer, transient := s.keyReadFailure(ctx, "head", key, err)
		if answer != nil {
			return peekResult{answered: true, err: answer}
		}
		state.transient = transient
		return peekResult{transient: transient}
	}
	if !exists || head == nil {
		state.unbound = true
		return peekResult{}
	}
	slot, createSlot, selErr := claimSlotFor(head, coords)
	if selErr != nil {
		return peekResult{answered: true, err: selErr}
	}
	if slot == nil && createSlot == "" {
		return s.peekRetiredOrBlocked(ns.GetName(), msg, coords, key, origin, head)
	}
	if slot == nil && createSlot != "" {
		// An active head with no slots (or only other-owner slots in enforce,
		// where creating the caller's own slot is allowed): unbound for this
		// caller. The claim path still reads and CASes the head fresh.
		state.unbound = true
		return peekResult{}
	}
	if slot.Slot == artifacts.ClaimSlotShared {
		if err := s.mayTakeSharedSlot(ctx, ns.GetName(), key, origin, slot, coords.enforce); err != nil {
			return peekResult{answered: true, err: err}
		}
	}
	if slot.SlotState == artifacts.ClaimSlotStatePoisoned {
		return s.peekRetiredSlot(ctx, msg, ns.GetName(), binding, coords, key, origin, slot, slot.PoisonReason, fingerprint)
	}
	if head.State == artifacts.ClaimHeadStateRetired {
		return s.peekRetiredSlot(ctx, msg, ns.GetName(), binding, coords, key, origin, slot, head.RetiredReason, fingerprint)
	}
	obs, err := s.observeClaimSlot(ctx, coords, slot, false)
	if err != nil {
		s.countPeekReadFailure(ctx, "claim", peekReadVerdict(err), err)
		return peekResult{answered: true, err: err}
	}
	switch obs.kind {
	case obsAbnormal, obsCompletedLingering:
		// An abnormal or lingering slot is left to the claim path, which
		// poisons or retires it before refusing or answering an existing
		// run; the peek itself never mutates the head. A prepared request
		// proceeds to that claim path (and a refused one still leaves the
		// active slot blocking any new claim).
		return peekResult{}
	case obsLegacyRunning:
		a := claimAnswerCtx{key: key, namespace: ns.GetName(), msg: msg, origin: origin, binding: binding, fingerprint: fingerprint}
		match, merr := s.matchSlot(ctx, a, slot)
		if merr != nil {
			return peekResult{answered: true, err: merr}
		}
		if match.kind == slotMatchExact || match.kind == slotMatchRunAgain {
			read, stage, rerr := s.readSlotRun(ctx, binding, slot, false)
			if rerr != nil {
				answer, transient := s.keyReadFailure(ctx, stage, key, rerr)
				if answer != nil {
					return peekResult{answered: true, err: answer}
				}
				state.transient = transient
				return peekResult{transient: transient}
			}
			if read.state == idOwn || read.state == idArchived {
				if match.kind == slotMatchRunAgain && match.versionMismatch {
					return peekResult{answered: true, err: slotVersionMismatch(key, slot)}
				}
				if read.state == idArchived {
					return peekResult{answered: true, resp: connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived})}
				}
				fallback := s.claimSnapshotFallback(ctx, coords, key, slot)
				resp, aerr := s.answerKeyedRun(ctx, key, slot.RunID, fallback)
				if aerr != nil {
					s.countPeekReadFailure(ctx, "run", peekReadVerdict(aerr), aerr)
					return peekResult{answered: true, err: aerr}
				}
				return peekResult{answered: true, resp: resp}
			}
		}
		return peekResult{answered: true, err: errKeyHeldClaiming(key, "held by a legacy claim; use another key")}
	case obsRebindPending:
		// Peek is read-only: it cannot reconcile or poison the head. Leave the
		// key to the claim path (which reconciles or poisons), answering
		// nothing and starting nothing.
		return peekResult{}
	case obsUnattached, obsSealing, obsActive:
		return s.peekActiveSlot(ctx, msg, ns.GetName(), binding, coords, key, origin, slot, obs, fingerprint, source, state)
	default:
		return peekResult{}
	}
}

// peekActiveSlot evaluates an active claim slot read-only: an exact retry or
// D4 run-again retry whose run exists (live or archived) is answered; an
// active exact match whose run is absent leaves state.unstarted so a later
// refusal (or the claim path) answers it; a key-only D4 run-again whose run
// is absent and whose source is gone/dropped is answered with the unstarted
// answer including the source cause.
func (s *Service) peekActiveSlot(
	ctx context.Context,
	msg *orkstackv1.SubmitRunRequest,
	namespace string,
	binding engine.Binding,
	coords claimCoords,
	key string,
	origin *orkstackv1.RunOrigin,
	slot *artifacts.ClaimSlot,
	obs slotObservation,
	fingerprint string,
	source *sourceRead,
	state *peekState,
) peekResult {
	a := claimAnswerCtx{key: key, namespace: namespace, msg: msg, origin: origin, binding: binding, fingerprint: fingerprint}
	match, err := s.matchSlot(ctx, a, slot)
	if err != nil {
		return peekResult{answered: true, err: err}
	}
	if match.kind == slotMatchNone {
		return peekResult{}
	}
	read, stage, rerr := s.readSlotRun(ctx, binding, slot, false)
	if rerr != nil {
		answer, transient := s.keyReadFailure(ctx, stage, key, rerr)
		if answer != nil {
			return peekResult{answered: true, err: answer}
		}
		state.transient = transient
		return peekResult{transient: transient}
	}
	switch match.kind {
	case slotMatchExact:
		switch read.state {
		case idOwn:
			fallback := s.claimSnapshotFallback(ctx, coords, key, slot)
			resp, aerr := s.answerKeyedRun(ctx, key, slot.RunID, fallback)
			if aerr != nil {
				s.countPeekReadFailure(ctx, "run", peekReadVerdict(aerr), aerr)
				return peekResult{answered: true, err: aerr}
			}
			return peekResult{resp: resp, answered: true}
		case idArchived:
			return peekResult{resp: connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), answered: true}
		case idForeign:
			return peekResult{}
		default: // idAbsent
			slotCopy := *slot
			state.unstarted = &unstartedClaim{key: key, target: coords, slot: slotCopy}
			return peekResult{}
		}
	case slotMatchRunAgain:
		switch read.state {
		case idOwn:
			if match.versionMismatch {
				return peekResult{answered: true, err: slotVersionMismatch(key, slot)}
			}
			fallback := s.claimSnapshotFallback(ctx, coords, key, slot)
			resp, aerr := s.answerKeyedRun(ctx, key, slot.RunID, fallback)
			if aerr != nil {
				s.countPeekReadFailure(ctx, "run", peekReadVerdict(aerr), aerr)
				return peekResult{answered: true, err: aerr}
			}
			return peekResult{resp: resp, answered: true}
		case idArchived:
			if match.versionMismatch {
				return peekResult{answered: true, err: slotVersionMismatch(key, slot)}
			}
			return peekResult{resp: connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), answered: true}
		case idForeign:
			return peekResult{}
		default: // idAbsent
			if obs.kind != obsSealing && obs.kind != obsUnattached && !runAgainShape(msg) {
				slotCopy := *slot
				state.unstarted = &unstartedClaim{key: key, target: coords, slot: slotCopy}
				return peekResult{}
			}
			if !runAgainShape(msg) {
				slotCopy := *slot
				state.unstarted = &unstartedClaim{key: key, target: coords, slot: slotCopy}
				return peekResult{}
			}
			facts, ferr := s.factsForSource(ctx, source, msg.GetSourceRunId(), namespace)
			if ferr != nil && !errors.Is(ferr, ErrRunNotInNamespace) {
				answer, transient := s.keyReadFailure(ctx, "source", key, ferr)
				if answer != nil {
					return peekResult{answered: true, err: answer}
				}
				state.transient = transient
				return peekResult{transient: transient}
			}
			cause := s.sourceRefusal(ctx, msg.GetSourceRunId(), namespace, msg, facts, ferr)
			if cause == nil {
				return peekResult{}
			}
			cv := classifyRefusal(cause)
			if cv.class != refusalReject || (cv.code != "SOURCE_RUN_GONE" && cv.code != "SOURCE_INPUT_DROPPED") {
				return peekResult{}
			}
			resp, uerr := s.unstartedClaimAnswerFor(ctx, key, slot, cause)
			return peekResult{resp: resp, answered: true, err: uerr}
		}
	}
	return peekResult{}
}

// peekRetiredOrBlocked answers a peek with no selected slot: a retired head
// with no matching slot (RETIRED, or CLAIM_RESET for a reset reason), or a
// shared request blocked by other owners' slots with poisoned-before-active
// precedence and uniform text.
func (s *Service) peekRetiredOrBlocked(
	namespace string,
	msg *orkstackv1.SubmitRunRequest,
	coords claimCoords,
	key string,
	origin *orkstackv1.RunOrigin,
	head *artifacts.ClaimHead,
) peekResult {
	if head.State == artifacts.ClaimHeadStateRetired {
		return peekResult{answered: true, err: retiredRefusal(key, head.RetiredReason)}
	}
	hasPoisoned := false
	for i := range head.Slots {
		if head.Slots[i].SlotState == artifacts.ClaimSlotStatePoisoned {
			hasPoisoned = true
			break
		}
	}
	if hasPoisoned {
		return peekResult{answered: true, err: retiredRefusal(key, "")}
	}
	if len(head.Slots) > 0 {
		return peekResult{answered: true, err: errKeyHeldByOwner()}
	}
	// Empty active head: unbound.
	return peekResult{}
}

// peekRetiredSlot answers a peek for a retired/poisoned/abnormal slot
// read-only: a matching existing run (live or archived) is answered; no run
// is a retired/CLAIM_RESET refusal. It never CASes, poisons or starts.
func (s *Service) peekRetiredSlot(
	ctx context.Context,
	msg *orkstackv1.SubmitRunRequest,
	namespace string,
	binding engine.Binding,
	coords claimCoords,
	key string,
	origin *orkstackv1.RunOrigin,
	slot *artifacts.ClaimSlot,
	reason string,
	fingerprint string,
) peekResult {
	a := claimAnswerCtx{key: key, namespace: namespace, msg: msg, origin: origin, binding: binding, fingerprint: fingerprint}
	match, err := s.matchSlot(ctx, a, slot)
	if err != nil {
		return peekResult{answered: true, err: err}
	}
	if match.kind == slotMatchNone {
		return peekResult{answered: true, err: retiredRefusal(key, retiredReasonOf(slot, reason))}
	}
	read, stage, rerr := s.readSlotRun(ctx, binding, slot, false)
	if rerr != nil {
		answer, transient := s.keyReadFailure(ctx, stage, key, rerr)
		if answer != nil {
			return peekResult{answered: true, err: answer}
		}
		return peekResult{answered: true, err: transient}
	}
	if read.state == idOwn || read.state == idArchived {
		if match.kind == slotMatchRunAgain && match.versionMismatch {
			return peekResult{answered: true, err: slotVersionMismatch(key, slot)}
		}
		if read.state == idArchived {
			return peekResult{answered: true, resp: connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived})}
		}
		// Retired and poisoned slots carry no pending snapshot; the run must
		// be readable from the cluster (or archive) to be answered.
		resp, aerr := s.answerKeyedRun(ctx, key, slot.RunID, nil)
		if aerr != nil {
			s.countPeekReadFailure(ctx, "run", peekReadVerdict(aerr), aerr)
			return peekResult{answered: true, err: aerr}
		}
		return peekResult{answered: true, resp: resp}
	}
	return peekResult{answered: true, err: retiredRefusal(key, retiredReasonOf(slot, reason))}
}

func runAgainShape(msg *orkstackv1.SubmitRunRequest) bool {
	return msg.GetSourceRunId() != "" && msg.GetInput().GetData() == nil
}

// requireRunReadOnOrkflow is D4's authorization check for a key-only run
// again: the interceptor checked run.submit on an empty orkflow_name, so the
// caller must also be allowed to read the Orkflow the claim's slot names.
func (s *Service) requireRunReadOnOrkflow(ctx context.Context, namespace, orkflow, key string) error {
	if !s.access.enabled() {
		return nil
	}
	policy, unavailable := s.access.policy(ctx)
	_, err := s.authorizeWithIDs(ctx, authz.Request{Action: authz.Action(authz.PermRunRead), Subject: subjectOf(authn.FromContext(ctx)),
		Resource: authz.Resource{Namespace: namespace, Orkflow: orkflow}, Policy: policy})
	if err == nil {
		return nil
	}
	var denied *authz.DeniedError
	if errors.As(err, &denied) && !unavailable {
		return connect.NewError(connect.CodePermissionDenied, fmt.Errorf(
			"idempotency key %q names a run of orkflow %q, which this caller may not read (%s)",
			key, orkflow, authz.PermRunRead))
	}
	return errOtherClaimUnread(key, fmt.Errorf("whether the caller may read its run could not be decided: %w", err))
}

func isIntegrityRecordError(err error) bool {
	return errors.Is(err, engine.ErrContinuationObjectInvalid) ||
		errors.Is(err, engine.ErrSnapshotOverlayInvalid) ||
		errors.Is(err, engine.ErrRunRecordUndecodable)
}

func verdictLabel(v verdict) string {
	if v.code != "" {
		return v.code
	}
	if v.cause != "" {
		return v.cause
	}
	return codeUnclassified
}

// peekReadVerdict names the closed-set classification of a failed run,
// archive, head or claim-life read the peek was answered from.
func peekReadVerdict(err error) string {
	switch {
	case errors.Is(err, artifacts.ErrClaimHeadUnreadable), errors.Is(err, artifacts.ErrClaimHeadInvalid):
		return reasonIdempotencyHeadUnreadable
	case errors.Is(err, engine.ErrClaimUndecodable):
		return "UNDECODABLE"
	case errors.Is(err, engine.ErrClaimLifeUnreadable):
		return engine.ClaimLifeUnreadableCode
	case errors.Is(err, engine.ErrClaimReset):
		return engine.ClaimResetCode
	case isIntegrityRecordError(err):
		return engine.RunStateUnreadableCode
	}
	v := outageVerdict(err)
	if v.class == refusalUncertain {
		return v.code
	}
	return verdictLabel(v)
}

func (s *Service) countPeekReadFailure(ctx context.Context, stage, verdict string, err error) {
	if s.onPeekReadFailure != nil {
		s.onPeekReadFailure(ctx, stage, verdict)
	}
	logger := s.claimLog()
	if err != nil {
		logger.Warn("idempotency key read failed", "stage", stage, "verdict", verdict, "error", redactedCause(err))
	} else {
		logger.Warn("idempotency key read failed", "stage", stage, "verdict", verdict)
	}
}

// keyReadFailure classifies a read of the key, its head, its run, its claim
// life or the source: integrity failures and refused stores/clusters are
// Internal with their code; a wait or timeout is a transient Unavailable;
// both carry the same-key guidance and never the raw error.
func (s *Service) keyReadFailure(ctx context.Context, stage, key string, err error) (answer, transient error) {
	if errors.Is(err, artifacts.ErrClaimHeadUnreadable) || errors.Is(err, artifacts.ErrClaimHeadInvalid) {
		s.countPeekReadFailure(ctx, stage, reasonIdempotencyHeadUnreadable, err)
		return redacted(connect.CodeInternal,
			fmt.Sprintf("%s: idempotency key %q could not be read", reasonIdempotencyHeadUnreadable, key),
			"use another key and inspect object storage", err), nil
	}
	if errors.Is(err, engine.ErrClaimUndecodable) {
		s.countPeekReadFailure(ctx, "lookup_decode", "UNDECODABLE", err)
		return redacted(connect.CodeInternal,
			fmt.Sprintf("idempotency key %q could not be read", key), "submit again under the same key", err), nil
	}
	if isIntegrityRecordError(err) {
		s.countPeekReadFailure(ctx, stage, engine.RunStateUnreadableCode, err)
		return redacted(connect.CodeInternal,
			fmt.Sprintf("%s: idempotency key %q could not be read", engine.RunStateUnreadableCode, key),
			"submit again under the same key", err), nil
	}
	if errors.Is(err, engine.ErrClaimLifeUnreadable) {
		s.countPeekReadFailure(ctx, stage, engine.ClaimLifeUnreadableCode, err)
		return redacted(connect.CodeInternal,
			fmt.Sprintf("%s: idempotency key %q could not be read", engine.ClaimLifeUnreadableCode, key),
			"submit again under the same key", err), nil
	}
	if errors.Is(err, engine.ErrClaimReset) {
		s.countPeekReadFailure(ctx, stage, engine.ClaimResetCode, err)
		return redacted(connect.CodeInternal,
			fmt.Sprintf("%s: idempotency key %q's claim was reset by hand", engine.ClaimResetCode, key),
			"use another key", err), nil
	}
	v := outageVerdict(err)
	if v.class == refusalUncertain {
		s.countPeekReadFailure(ctx, stage, v.code, err)
		return redacted(connect.CodeInternal,
			fmt.Sprintf("%s: idempotency key %q could not be read", v.code, key),
			"submit again under the same key", err), nil
	}
	s.countPeekReadFailure(ctx, stage, verdictLabel(v), err)
	return nil, redacted(connect.CodeUnavailable,
		fmt.Sprintf("idempotency key %q could not be read", key),
		"submit again under the same key", err)
}

// claimLifeFailure answers a failed claim-life read: a reset claim and an
// unreadable life are Internal with their reason code (no free-by for reset),
// and other failures are classified like a key read.
func (s *Service) claimLifeFailure(ctx context.Context, key, runID string, err error) (answer, transient error) {
	if errors.Is(err, engine.ErrClaimReset) {
		s.countPeekReadFailure(ctx, "claim_life", engine.ClaimResetCode, err)
		return connect.NewError(connect.CodeInternal, refused(refusalPause, engine.ClaimResetCode, fmt.Errorf(
			"%s: idempotency key %q names run %q: its claim was reset by hand; use another key",
			engine.ClaimResetCode, key, runID))), nil
	}
	return s.keyReadFailure(ctx, "claim_life", key, err)
}

// foldPeekRefusal answers a later refusal in the place of a transient key-read
// wait, appending the later refusal's safe sentence. Neither raw error text
// reaches the client.
func foldPeekRefusal(peekErr, later error) error {
	if peekErr == nil {
		return later
	}
	var ce *connect.Error
	if !errors.As(peekErr, &ce) || later == nil {
		return later
	}
	text := ce.Message() + "; it would also be refused now: " + refusalSentence(later)
	return connect.NewError(ce.Code(), &redactedError{text: text, cause: errors.Join(peekErr, later)})
}

// unstartedClaimAnswerFor answers a retry whose claimed run never started.
// It reads the exact claim execution's life (ClaimHeadLife) and follows the
// head protocol's answer wording: unattached/sealing/release-in-progress
// answers are held with no free-by; unresolved pending starts say
// IDEMPOTENCY_START_PENDING with no free-by; a young attached active claim
// asks to submit again later; the cause's own reason is answered with the
// AttachedAt-anchored free-by when the cause is a later refusal; an old claim
// past cluster retention names a new key.
func (s *Service) unstartedClaimAnswerFor(ctx context.Context, key string, slot *artifacts.ClaimSlot, cause error) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	runID := slot.RunID
	life, err := s.idempotency.ClaimHeadLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	if err != nil {
		if errors.Is(err, engine.ErrClaimEnded) {
			// The claim has ended: answer the plain refusal with no key named.
			return nil, cause
		}
		if errors.Is(err, engine.ErrClaimReset) {
			answer, _ := s.claimLifeFailure(ctx, key, runID, err)
			return nil, answer
		}
		answer, transient := s.claimLifeFailure(ctx, key, runID, err)
		if answer != nil {
			return nil, answer
		}
		return nil, transient
	}
	if !life.Attached || life.AttachedAt == nil {
		return nil, errKeyHeldClaiming(key, "attaching")
	}
	if life.Sealing || claimLifePastTTL(life, s.claimNow()) {
		if life.PendingCount > 0 {
			return nil, errKeyStartPending(key, runID)
		}
		return nil, errKeyHeldClaiming(key, "sealing")
	}
	if life.PendingCount > 0 || len(life.PendingStarts) > 0 {
		return nil, errKeyStartPending(key, runID)
	}
	claimedAt := life.ClaimedAt
	if claimedAt.IsZero() {
		claimedAt = *life.AttachedAt
	}
	if s.claimNow().Sub(claimedAt) <= submitWorkBound+30*time.Second {
		text := fmt.Sprintf("idempotency key %q names a run that has not started yet; submit again under the same key later; %s",
			key, unstartedCauseSentence(cause))
		return nil, connect.NewError(connect.CodeUnavailable, errors.New(text))
	}
	if s.retention != nil {
		retention, rerr := s.clusterRetention(ctx)
		if rerr != nil {
			answer, transient := s.keyReadFailure(ctx, "retention", key, rerr)
			if answer != nil {
				return nil, answer
			}
			return nil, transient
		}
		if s.claimNow().Sub(claimedAt) >= retention {
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("idempotency key %q: %w", key, errClaimTooOld))
		}
	}
	freeBy := life.FreeBy
	if freeBy.IsZero() && life.AttachedAt != nil && life.TTL > 0 {
		earliestFree := life.AttachedAt.Add(life.TTL)
		grace := life.ClaimGrace
		if grace <= 0 {
			grace = 5 * time.Minute
		}
		freeBy = earliestFree.Add(grace)
	}
	v := classifyRefusal(cause)
	switch v.class {
	case refusalWait:
		label, sentence := admissionCauseWords(cause, v)
		return nil, connect.NewError(connect.CodeUnavailable, errors.New(s.waitUnstartedText(key, runID, label, sentence, freeBy)))
	case refusalReject:
		code := v.code
		if code == "SOURCE_RUN_GONE" {
			text := fmt.Sprintf("SOURCE_RUN_GONE: idempotency key %q names run %q, which never started and can no longer start: its source run is gone%s",
				key, runID, keyFreeTail(freeBy, runID))
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(text))
		}
		if code == "SOURCE_INPUT_DROPPED" {
			text := fmt.Sprintf("SOURCE_INPUT_DROPPED: idempotency key %q names run %q, which never started and cannot start now: "+
				"a request with no input cannot start it; if the first request carried its own input, resending exactly that input under the same key starts it%s",
				key, runID, keyFreeTail(freeBy, runID))
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(text))
		}
		if code == "" {
			code = "REJECT"
		}
		text := fmt.Sprintf("%s: idempotency key %q names run %q, which never started and cannot start now: %s%s",
			code, key, runID, refusalSentenceBody(cause), keyFreeTail(freeBy, runID))
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(text))
	case refusalPause:
		code := v.code
		if code == "ORKFLOW_VERSION_GONE" {
			code = "ORKFLOW_NOT_FOUND"
		}
		if code == "" {
			code = "PAUSE"
		}
		text := fmt.Sprintf("%s: idempotency key %q names run %q, which never started and cannot start now: %s%s",
			code, key, runID, refusalSentenceBody(cause), keyFreeTail(freeBy, runID))
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(text))
	default: // refusalUncertain
		switch v.code {
		case codeStoreRefused, codeClusterRefused:
			text := fmt.Sprintf("%s: idempotency key %q names run %q, which never started and cannot start now: %s; submit again under the same key%s",
				v.code, key, runID, refusalSentenceBody(cause), keyFreeTail(freeBy, runID))
			return nil, connect.NewError(connect.CodeInternal, errors.New(text))
		case codeUnclassified:
			cc := connect.CodeOf(cause)
			if cc == connect.CodeUnavailable {
				text := s.waitUnstartedText(key, runID, waitLabel(waitOutage), waitSentenceFor(waitOutage), freeBy)
				return nil, connect.NewError(connect.CodeUnavailable, errors.New(text))
			}
			text := fmt.Sprintf("idempotency key %q names run %q, which never started and cannot start now: %s%s",
				key, runID, refusalSentence(cause), keyFreeTail(freeBy, runID))
			return nil, redacted(cc, text, refusalGuidance(cc), cause)
		default:
			code := prepareRefusalCode(cause)
			text := fmt.Sprintf("%s: idempotency key %q names run %q, which never started and cannot start now: %s; resend under the same key once the pool can run it%s",
				v.code, key, runID, refusalSentenceBody(cause), keyFreeTail(freeBy, runID))
			return nil, connect.NewError(code, errors.New(text))
		}
	}
}

func (s *Service) waitUnstartedText(key, runID, causeLabel, causeSentence string, freeBy time.Time) string {
	b := fmt.Sprintf("%s: idempotency key %q names run %q: %s",
		causeLabel, key, runID, causeSentence)
	b += fmt.Sprintf("; the key keeps naming run %q", runID)
	if !freeBy.IsZero() {
		b += fmt.Sprintf(", and the key is free again by %s", fmtInstant(freeBy))
	}
	b += "; submit again under the same key once this lifts"
	return b
}

func keyFreeTail(freeBy time.Time, runID string) string {
	if freeBy.IsZero() {
		return ""
	}
	return fmt.Sprintf("; the key is free again by %s; after that the same key claims afresh, and run %q, which had not started when this was checked, can no longer be started",
		fmtInstant(freeBy), runID)
}
