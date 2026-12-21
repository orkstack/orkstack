package api

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/api/serviceerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The submit path after prepare: coordinate the claim head, admit and start a
// run, and decide what a start whose answer was lost means (docs/API.md,
// "Idempotency keys"; docs/DEPLOY.md §5).
//
// It rests on two authorities. The claim-head record (artifacts.ClaimHeadStore)
// is the single compare-and-swap point that decides which claim execution
// holds a slot and whether the raw key is retired. The per-token claim
// execution (engine.ClaimHeadWorkflow) is the start authority: no keyed
// StartRun is issued without a successful AdmitClaimStart, and a run id is
// started at most once by the cluster. An archive body survives after the
// cluster forgets a run.

// submitWorkBound is how long the engine spends, on its own clock, on a
// submission's claim and start once it has a candidate. The caller's
// deadline decides only whether it hears the answer: a caller that left
// learns the outcome by submitting again under its key. It also bounds the
// claim-head CAS retry loop.
const submitWorkBound = 30 * time.Second

// clusterRetentionMaxAge is how old the cluster's reported retention may be
// when a claim's age is compared with it.
const clusterRetentionMaxAge = time.Minute

// idState is what the two reads of a key's run id say of it.
type idState int

const (
	// idOwn: the cluster holds the id and its first start is this key's.
	idOwn idState = iota
	// idForeign: the cluster holds the id, and its first start was read and
	// is not this key's.
	idForeign
	// idArchived: the cluster does not hold it; the archive does.
	idArchived
	// idAbsent: the cluster has no such execution and the archive no such
	// run. Only this starts anything.
	idAbsent
)

// idRead is one read of a run id: its state, and the archived run for
// idArchived.
type idRead struct {
	state    idState
	archived *orkstackv1.Run
}

// firstStartReader is the cluster read a key's run id needs, which
// engine.TemporalRunReader provides.
type firstStartReader interface {
	FirstStart(ctx context.Context, runID string) (engine.FirstStartRead, error)
}

// The production reader is the one that answers it.
var _ firstStartReader = (*engine.TemporalRunReader)(nil)

// firstStartOf is the first-start reader of a binding: its reader's, else
// its starter's (a unit test's stand-in cluster), else none.
func firstStartOf(binding engine.Binding) firstStartReader {
	if reader, ok := binding.Reader.(firstStartReader); ok {
		return reader
	}
	if starter, ok := binding.Starter.(firstStartReader); ok {
		return starter
	}
	return nil
}

// processStarts is the stand-in cluster of a Service with no reader wired (a
// unit test): the ids this process started, with the fingerprint each start
// carried. It is never consulted behind a wired reader.
type processStarts struct {
	mu  sync.Mutex
	ids map[string]string
}

func (p *processStarts) record(runID, fingerprint string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ids == nil {
		p.ids = map[string]string{}
	}
	p.ids[runID] = fingerprint
}

func (p *processStarts) read(runID string) engine.FirstStartRead {
	p.mu.Lock()
	defer p.mu.Unlock()
	fp, ok := p.ids[runID]
	return engine.FirstStartRead{Held: ok, Fingerprint: fp}
}

// retentionReading caches the cluster's reported retention for at most
// clusterRetentionMaxAge.
type retentionReading struct {
	mu    sync.Mutex
	value time.Duration
	at    time.Time
}

// submitUnkeyed starts a submission that carries no idempotency key.
func (s *Service) submitUnkeyed(
	ctx context.Context,
	sub submission,
) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), submitWorkBound)
	defer cancel()
	if err := s.profileCensusFresh(sub); err != nil {
		return nil, err
	}
	run := s.newPendingRun(s.newRunID(), sub.wf, sub.input, sub.origin)
	if _, err := s.admitCandidate(work, &sub, run.GetId()); err != nil {
		return nil, err
	}
	s.runs.Save(run)
	return s.startRun(work, run, sub, false, true)
}

// profileCensusFresh refuses, Unavailable, to mint a run whose plan pinned
// profile contracts from a census older than engine.ProfileCensusMaxAge.
func (s *Service) profileCensusFresh(sub submission) error {
	read := sub.plan.ProfileCensusReadAt()
	if read.IsZero() || s.now().Sub(read) <= engine.ProfileCensusMaxAge {
		return nil
	}
	return connect.NewError(connect.CodeUnavailable, fmt.Errorf(
		"the pool's Orkers were read more than %s ago, which is too long to pin this run's profile contracts on; %s",
		engine.ProfileCensusMaxAge, submitAgain(sub)))
}

// submitAgain is what an unavailable answer asks of the caller.
func submitAgain(sub submission) string {
	if sub.key == "" {
		return "submit again"
	}
	return "submit again under the same key"
}

// submitKeyedWith is the keyed start path. The peek's unbound answer is only
// an optimization hint: the claim head is always read and CASed fresh here,
// and no candidate, run id, admission or StartRun is made until the rules
// say to create or continue a claimed id (design.md §2.3, §3, §5).
func (s *Service) submitKeyedWith(
	ctx context.Context,
	sub submission,
	peekedUnbound bool,
) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	_ = peekedUnbound // the head is authoritative; a peeked unbound never skips it
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), submitWorkBound)
	defer cancel()
	if err := validateClaimKey(sub.key); err != nil {
		return nil, err
	}
	if err := s.checkKeyedEntryGate(work); err != nil {
		return nil, err
	}
	c, err := s.resolveClaimCoords(work, sub.namespace, sub.key, sub.origin)
	if err != nil {
		return nil, err
	}
	sub.claim = c
	return s.claimKeyedLoop(work, sub)
}

// claimKeyedLoop is the claim-head CAS coordinator: read the head, evaluate
// the atomic rules, answer/inspect/poison/rebind/create, and re-read on a
// lost CAS while the request's work bound lasts. A store outage or exhausted
// contention fails closed STORE_REFUSED with no claim or start.
func (s *Service) claimKeyedLoop(ctx context.Context, sub submission) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	c := sub.claim
	for {
		if err := ctx.Err(); err != nil {
			return nil, s.storeRefused(sub.key, "coordinated", err)
		}
		head, etag, exists, err := s.readClaimHeadRaw(ctx, c.headKey)
		if err != nil {
			return nil, s.claimHeadReadError(sub.key, err)
		}
		if head == nil {
			head = prepareHeadWrite(nil)
			exists = false
		}
		slot, createSlot, selErr := claimSlotFor(head, c)
		if selErr != nil {
			return nil, selErr
		}
		if slot == nil && createSlot == "" {
			return s.retiredNoSlot(ctx, sub, head)
		}
		if slot == nil && createSlot != "" {
			if head.State == artifacts.ClaimHeadStateRetired {
				return s.retiredNoSlot(ctx, sub, head)
			}
			if len(head.Slots) >= artifacts.ClaimHeadMaxSlots {
				return nil, errSlotTableFull(sub.key)
			}
			resp, err := s.createClaimSlot(ctx, &sub, head, etag, exists, createSlot)
			if errors.Is(err, errClaimHeadRetry) {
				continue
			}
			return resp, err
		}
		// A shared slot's authorization is checked before any comparison or
		// disclosure of its metadata.
		if slot.Slot == artifacts.ClaimSlotShared {
			if err := s.mayTakeSharedSlot(ctx, sub.namespace, sub.key, sub.origin, slot, c.enforce); err != nil {
				return nil, err
			}
		}
		if slot.SlotState == artifacts.ClaimSlotStatePoisoned {
			reason := slot.PoisonReason
			if slot.Slot == artifacts.ClaimSlotShared && head.State != artifacts.ClaimHeadStateRetired {
				if _, applied, err := s.poisonSlotCAS(ctx, c, head, etag, exists, slot.Slot, reason); err != nil {
					return nil, err
				} else if !applied {
					continue
				}
			}
			return s.answerRetiredOrRefuse(ctx, answerCtxOf(sub), slot, reason)
		}
		if head.State == artifacts.ClaimHeadStateRetired {
			return s.answerRetiredOrRefuse(ctx, answerCtxOf(sub), slot, head.RetiredReason)
		}

		obs, err := s.observeClaimSlot(ctx, c, slot, true)
		if err != nil {
			return nil, err
		}
		switch obs.kind {
		case obsAbnormal:
			reason := obs.reason
			next, applied, perr := s.poisonSlotCAS(ctx, c, head, etag, exists, slot.Slot, reason)
			if perr != nil {
				return nil, perr
			}
			if !applied || next == nil {
				continue
			}
			return s.answerRetiredOrRefuse(ctx, answerCtxOf(sub), next.Slot(slot.Slot), reason)
		case obsCompletedLingering:
			// A normal COMPLETED claim should have released its slot itself.
			// Re-read the head once; if the slot is gone proceed as free, if it
			// is still present poison/retire as inconsistent (never remove, never
			// answer as a normal free key).
			fresh, freshETag, freshExists, ferr := s.readClaimHeadRaw(ctx, c.headKey)
			if ferr != nil {
				return nil, s.claimHeadReadError(sub.key, ferr)
			}
			if fresh == nil || fresh.Slot(slot.Slot) == nil ||
				fresh.Slot(slot.Slot).Token != slot.Token || fresh.Slot(slot.Slot).ClaimExecution != slot.ClaimExecution {
				continue
			}
			next, applied, perr := s.poisonSlotCAS(ctx, c, fresh, freshETag, freshExists, slot.Slot, "completed_slot_lingering")
			if perr != nil {
				return nil, perr
			}
			if !applied || next == nil {
				continue
			}
			return s.answerRetiredOrRefuse(ctx, answerCtxOf(sub), next.Slot(slot.Slot), "completed_slot_lingering")
		case obsLegacyRunning:
			return s.answerLegacyRunning(ctx, sub, slot)
		case obsRebindPending:
			next, perr := s.reconcilePendingRebind(ctx, &sub, head, etag, exists, slot)
			resp, err := next, perr
			if errors.Is(err, errClaimHeadRetry) {
				continue
			}
			return resp, err
		case obsSealing:
			a := answerCtxOf(sub)
			match, merr := s.matchSlot(ctx, a, slot)
			if merr != nil {
				return nil, merr
			}
			if match.kind == slotMatchExact || match.kind == slotMatchRunAgain {
				if resp, answered, rerr := s.answerSlotRead(ctx, a, c, slot, match, true, true); rerr != nil {
					return nil, unavailableRead(sub.key, slot.RunID, rerr)
				} else if answered {
					if match.kind == slotMatchExact {
						s.confirmSlotStarted(ctx, slot, sub.key)
					}
					return resp, nil
				}
			}
			if obs.life.PendingCount > 0 {
				s.noteStartPending(ctx, "pending")
				if s.claimMetrics.StartPendingAge != nil && obs.life.AttachedAt != nil {
					age := s.claimNow().Sub(*obs.life.AttachedAt).Seconds()
					if age < 0 {
						age = 0
					}
					s.claimMetrics.StartPendingAge(ctx, age)
				}
				return nil, errKeyStartPending(sub.key, slot.RunID)
			}
			return nil, errKeyHeldClaiming(sub.key, "sealing")
		case obsActive:
			resp, err := s.startOrAnswerActiveSlot(ctx, sub, head, etag, exists, slot, obs.life)
			if errors.Is(err, errClaimHeadRetry) {
				continue
			}
			return resp, err
		case obsUnattached:
			// Claim path always allows Attach; obsUnattached only arises if the
			// workflow returned unattached after Attach was attempted.
			return nil, errKeyHeldClaiming(sub.key, "attaching")
		}
	}
}

// startOrAnswerActiveSlot handles an active, attached, synced slot before its
// TTL: answer a matching existing run, start a claimed id whose run is
// absent, or rebind a foreign holder through the head.
func (s *Service) startOrAnswerActiveSlot(ctx context.Context, sub submission, head *artifacts.ClaimHead, etag string, exists bool,
	slot *artifacts.ClaimSlot, life engine.ClaimLife) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	c := sub.claim
	a := answerCtxOf(sub)
	match, err := s.matchSlot(ctx, a, slot)
	if err != nil {
		return nil, err
	}
	switch match.kind {
	case slotMatchNone:
		return nil, errKeyUsedElsewhere(sub.key)
	case slotMatchRunAgain:
		read, _, rerr := s.readSlotRun(ctx, sub.binding, slot, true)
		if rerr != nil {
			return nil, unavailableRead(sub.key, slot.RunID, rerr)
		}
		if read.state != idOwn && read.state != idArchived {
			return nil, errKeyUsedElsewhere(sub.key)
		}
		if match.versionMismatch {
			return nil, slotVersionMismatch(sub.key, slot)
		}
		if read.state == idArchived {
			s.confirmSlotStarted(ctx, slot, sub.key)
			return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), nil
		}
		s.confirmSlotStarted(ctx, slot, sub.key)
		fallback := s.claimSnapshotFallback(ctx, c, sub.key, slot)
		return s.answerKeyedRun(ctx, sub.key, slot.RunID, fallback)
	case slotMatchExact:
		read, _, rerr := s.readSlotRun(ctx, sub.binding, slot, true)
		if rerr != nil {
			return nil, unavailableRead(sub.key, slot.RunID, rerr)
		}
		switch read.state {
		case idOwn:
			s.confirmSlotStarted(ctx, slot, sub.key)
			fallback := s.claimSnapshotFallback(ctx, c, sub.key, slot)
			return s.answerKeyedRun(ctx, sub.key, slot.RunID, fallback)
		case idArchived:
			s.confirmSlotStarted(ctx, slot, sub.key)
			return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), nil
		case idForeign:
			return s.rebindClaimSlot(ctx, &sub, slot, slot.RunID)
		default: // idAbsent
			return s.startExistingClaimSlot(ctx, sub, slot, life)
		}
	}
	return nil, errKeyUsedElsewhere(sub.key)
}

// retiredNoSlot answers a retired head or blocked shared request with no
// selected slot: other owners' poison answers IDEMPOTENCY_KEY_RETIRED
// uniformly; active other owners answer IDEMPOTENCY_KEY_HELD uniformly (no
// metadata, no timestamp); a retired head with no slots answers retired (or
// CLAIM_RESET for a reset reason).
func (s *Service) retiredNoSlot(ctx context.Context, sub submission, head *artifacts.ClaimHead) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	if head.State == artifacts.ClaimHeadStateRetired {
		return nil, retiredRefusal(sub.key, head.RetiredReason)
	}
	hasPoisoned := false
	for i := range head.Slots {
		if head.Slots[i].SlotState == artifacts.ClaimSlotStatePoisoned {
			hasPoisoned = true
			break
		}
	}
	if hasPoisoned {
		return nil, retiredRefusal(sub.key, "")
	}
	if len(head.Slots) > 0 {
		return nil, errKeyHeldByOwner()
	}
	return nil, errKeyUsedElsewhere(sub.key)
}

// createClaimSlot prepares a new candidate, starts its unique unattached
// claim execution, CASes its slot into the head (IfAbsent for a new head,
// IfMatch otherwise), abandons it and deletes candidate admissions on a lost
// CAS or error, then sends Attach(token, execution) before any AdmitStart.
func (s *Service) createClaimSlot(ctx context.Context, sub *submission, head *artifacts.ClaimHead, etag string, exists bool,
	slotName string) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	c := sub.claim
	if slotName == "" {
		slotName = claimSlotNameFor(c, slotName)
	}
	if err := s.profileCensusFresh(*sub); err != nil {
		return nil, err
	}
	candidate := s.newPendingRun(s.newRunID(), sub.wf, sub.input, sub.origin)
	admitted, err := s.admitCandidate(ctx, sub, candidate.GetId())
	if err != nil {
		return nil, err
	}
	claim, err := newClaim(candidate, sub.plan.IdempotencyFingerprint)
	if err != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	token, err := newClaimToken()
	if err != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	workflowID := engine.ClaimHeadWorkflowID(c.headDigest, slotName, token)
	if workflowID == "" {
		s.deleteAdmissions(ctx, admitted)
		return nil, connect.NewError(connect.CodeInternal, errors.New("compose the claim workflow id: invalid head digest, slot or token"))
	}
	inputKey := c.ownedKey()
	if slotName == artifacts.ClaimSlotShared {
		inputKey = c.shared
	}
	in := engine.ClaimWorkflowInput{
		Key:         inputKey,
		Token:       token,
		HeadRelease: &engine.HeadRelease{RawDigest: c.headDigest, Slot: slotName, Token: token},
		Protocol:    engine.ClaimHeadProtocol,
	}
	execution, _, err := s.idempotency.StartClaimHead(ctx, workflowID, in, claim)
	if err != nil {
		s.deleteAdmissions(ctx, admitted)
		// The answer was lost or refused after the execution may have been
		// created: best-effort abandon an unattached orphan of this workflow
		// id; otherwise it exits at its bounded attachment deadline.
		if desc, derr := s.idempotency.DescribeClaimHead(ctx, workflowID, ""); derr == nil && desc.Execution != "" {
			s.abandonClaimHead(workflowID, desc.Execution)
		}
		return nil, s.clusterRefused(sub.key, "start", err)
	}
	if execution == "" {
		s.deleteAdmissions(ctx, admitted)
		s.abandonClaimHead(workflowID, execution)
		return nil, s.clusterRefused(sub.key, "start", errors.New("start returned no claim execution"))
	}
	newSlot := artifacts.ClaimSlot{
		Slot:            slotName,
		Token:           token,
		ClaimWorkflowID: workflowID,
		ClaimExecution:  execution,
		RunID:           candidate.GetId(),
		BindingState:    artifacts.ClaimBindingSynced,
		Legacy:          false,
		Fingerprint:     sub.plan.IdempotencyFingerprint,
		Identity:        claimIdentityOf(candidate, sub.origin),
		SlotState:       artifacts.ClaimSlotStateActive,
	}
	next := prepareHeadWrite(head)
	// Re-check the creation rules against the prepared copy: a shared slot
	// appears only on an empty active head; an owner slot only while no
	// shared slot exists; the owner's own slot is never overwritten.
	if next.Slot(slotName) != nil || next.State != artifacts.ClaimHeadStateActive {
		s.deleteAdmissions(ctx, admitted)
		s.abandonClaimHead(workflowID, execution)
		return nil, errClaimHeadRetry
	}
	if slotName == artifacts.ClaimSlotShared {
		if len(next.Slots) != 0 {
			s.deleteAdmissions(ctx, admitted)
			s.abandonClaimHead(workflowID, execution)
			return nil, errClaimHeadRetry
		}
	} else if next.Slot(artifacts.ClaimSlotShared) != nil {
		s.deleteAdmissions(ctx, admitted)
		s.abandonClaimHead(workflowID, execution)
		return nil, errClaimHeadRetry
	}
	if len(next.Slots) >= artifacts.ClaimHeadMaxSlots {
		s.deleteAdmissions(ctx, admitted)
		s.abandonClaimHead(workflowID, execution)
		return nil, errSlotTableFull(sub.key)
	}
	next.Slots = append(next.Slots, newSlot)
	_, applied, werr := s.writeClaimHeadCAS(ctx, c, next, exists, etag)
	if werr != nil {
		s.deleteAdmissions(ctx, admitted)
		s.abandonClaimHead(workflowID, execution)
		return nil, werr
	}
	if !applied {
		s.deleteAdmissions(ctx, admitted)
		s.abandonClaimHead(workflowID, execution)
		return nil, errClaimHeadRetry
	}
	// The slot is durable: attach the claim execution before any admit/start.
	if err := s.idempotency.AttachClaimHead(ctx, workflowID, execution, token); err != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, s.clusterRefused(sub.key, "attach", err)
	}
	sub.claimSlot = &newSlot
	s.runs.Save(candidate)
	return s.admitAndStartSlot(ctx, sub, &newSlot, candidate, admitted, true, false)
}

// startExistingClaimSlot starts a claimed id whose run is in neither the
// cluster nor the archive: check claim age against retention, profile census
// freshness, admit candidate under the claimed id, then AdmitClaimStart and
// StartRun.
func (s *Service) startExistingClaimSlot(ctx context.Context, sub submission, slot *artifacts.ClaimSlot, life engine.ClaimLife) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	if err := s.checkClaimAge(ctx, slot); err != nil {
		if errors.Is(err, errClaimHeadRetry) {
			return nil, errClaimHeadRetry
		}
		return nil, s.claimAgeRefusal(ctx, sub.key, err)
	}
	if err := s.profileCensusFresh(sub); err != nil {
		return nil, err
	}
	admitted, err := s.admitCandidate(ctx, &sub, slot.RunID)
	if err != nil {
		return nil, err
	}
	run := s.newPendingRun(slot.RunID, sub.wf, sub.input, sub.origin)
	if slot.Identity.CreatedAt != nil && !slot.Identity.CreatedAt.IsZero() {
		run.CreatedAt = timestamppb.New(slot.Identity.CreatedAt.UTC())
	}
	if _, held := s.runs.Get(run.GetId()); !held {
		s.runs.Save(run)
	}
	return s.admitAndStartSlot(ctx, &sub, slot, run, admitted, false, false)
}

// admitAndStartSlot mints a fresh attempt token, asks the exact claim
// execution to admit this start attempt, and only on admitted/started calls
// startRun. A refused or unanswered admission deletes the candidate's
// admissions (when one was created for this attempt) and starts nothing.
func (s *Service) admitAndStartSlot(ctx context.Context, sub *submission, slot *artifacts.ClaimSlot, run *orkstackv1.Run,
	admitted *admittedRecords, fresh, reissued bool) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	attemptToken, err := newClaimToken()
	if err != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	res, err := s.idempotency.AdmitClaimStart(ctx, slot.ClaimWorkflowID, slot.ClaimExecution, slot.RunID, attemptToken)
	if err != nil {
		s.noteStartPending(ctx, "unavailable")
		s.deleteAdmissions(ctx, admitted)
		return nil, s.clusterRefused(sub.key, "admit start", err)
	}
	s.noteStartPending(ctx, res.Outcome)
	switch res.Outcome {
	case engine.AdmitStartOutcomeAdmitted, engine.AdmitStartOutcomeStarted:
		slotCopy := *slot
		sub.claimSlot = &slotCopy
		sub.attemptToken = attemptToken
		return s.startRun(ctx, run, *sub, reissued, fresh)
	case engine.AdmitStartOutcomeRefused:
		s.deleteAdmissions(ctx, admitted)
		switch res.Reason {
		case engine.AdmitStartReasonLimit:
			return nil, errKeyStartPending(sub.key, slot.RunID)
		case engine.AdmitStartReasonUnattached:
			return nil, errKeyHeldClaiming(sub.key, "not attached yet")
		case engine.AdmitStartReasonSealed, engine.AdmitStartReasonTTL:
			return nil, errKeyHeldClaiming(sub.key, "sealing")
		default:
			return nil, s.clusterRefused(sub.key, "admit start", fmt.Errorf("admission refused: %s", res.Reason))
		}
	default:
		s.deleteAdmissions(ctx, admitted)
		return nil, s.clusterRefused(sub.key, "admit start", fmt.Errorf("admission outcome %q", res.Outcome))
	}
}

// reconcilePendingRebind handles a head slot whose binding_state is
// rebind_pending: only an exact claim execution bound to the pending
// candidate is CASed synced (no start yet; the next loop re-evaluates);
// a closed/mismatched execution poisons/retires the slot safely and never
// answers a stale run id.
func (s *Service) reconcilePendingRebind(ctx context.Context, sub *submission, head *artifacts.ClaimHead, etag string, exists bool,
	slot *artifacts.ClaimSlot) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	c := sub.claim
	binding, err := s.idempotency.QueryClaimBinding(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	if err != nil {
		return nil, s.clusterRefused(sub.key, "rebind binding read", err)
	}
	if binding.RunID == slot.RunID && binding.Fingerprint == slot.Fingerprint {
		next := prepareHeadWrite(head)
		cur := next.Slot(slot.Slot)
		if cur == nil || cur.Token != slot.Token || cur.ClaimExecution != slot.ClaimExecution ||
			cur.RunID != slot.RunID || cur.Fingerprint != slot.Fingerprint ||
			cur.BindingState != artifacts.ClaimBindingRebindPending ||
			cur.SlotState != artifacts.ClaimSlotStateActive || next.State != artifacts.ClaimHeadStateActive {
			return nil, errClaimHeadRetry
		}
		cur.BindingState = artifacts.ClaimBindingSynced
		_, applied, werr := s.writeClaimHeadCAS(ctx, c, next, exists, etag)
		if werr != nil {
			return nil, werr
		}
		if !applied {
			return nil, errClaimHeadRetry
		}
		return nil, errClaimHeadRetry
	}
	next, applied, perr := s.poisonSlotCAS(ctx, c, head, etag, exists, slot.Slot, "rebind_failed")
	if perr != nil {
		return nil, perr
	}
	if !applied || next == nil {
		return nil, errClaimHeadRetry
	}
	return s.answerRetiredOrRefuse(ctx, answerCtxOf(*sub), next.Slot(slot.Slot), "rebind_failed")
}

// rebindClaimSlot moves a slot whose run id is foreign/taken to a fresh
// candidate through the head: CAS binding_state=rebind_pending with R2
// metadata, call RebindClaimHead R1->R2, CAS binding_state=synced, then
// admit a fresh start token and StartRun R2. No StartRun happens before
// synced; a failure/crash leaves no start and reconciliation either confirms
// synced from matching binding evidence or poisons/retires.
func (s *Service) rebindClaimSlot(ctx context.Context, sub *submission, slot *artifacts.ClaimSlot, refused string) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	c := sub.claim
	if err := s.profileCensusFresh(*sub); err != nil {
		return nil, err
	}
	nextRun := s.newPendingRun(s.newRunID(), sub.wf, sub.input, sub.origin)
	admitted, err := s.admitCandidate(ctx, sub, nextRun.GetId())
	if err != nil {
		return nil, err
	}
	claim, err := newClaim(nextRun, sub.plan.IdempotencyFingerprint)
	if err != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	head, etag, exists, err := s.readClaimHeadRaw(ctx, c.headKey)
	if err != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, s.claimHeadReadError(sub.key, err)
	}
	if head == nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, errClaimHeadRetry
	}
	pending := prepareHeadWrite(head)
	cur := pending.Slot(slot.Slot)
	if cur == nil || pending.State != artifacts.ClaimHeadStateActive ||
		cur.SlotState != artifacts.ClaimSlotStateActive ||
		cur.BindingState != artifacts.ClaimBindingSynced ||
		cur.Token != slot.Token || cur.ClaimExecution != slot.ClaimExecution ||
		cur.RunID != refused || cur.RunID != slot.RunID {
		s.deleteAdmissions(ctx, admitted)
		return nil, errClaimHeadRetry
	}
	cur.RunID = nextRun.GetId()
	cur.PreviousRunID = refused
	cur.Fingerprint = sub.plan.IdempotencyFingerprint
	cur.Identity = claimIdentityOf(nextRun, sub.origin)
	cur.BindingState = artifacts.ClaimBindingRebindPending
	pendingSlot := *cur
	pendingETag, applied, werr := s.writeClaimHeadCAS(ctx, c, pending, exists, etag)
	if werr != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, werr
	}
	if !applied {
		s.deleteAdmissions(ctx, admitted)
		return nil, errClaimHeadRetry
	}
	rebindErr := s.idempotency.RebindClaimHead(ctx, pendingSlot.ClaimWorkflowID, pendingSlot.ClaimExecution, claim, refused)
	if rebindErr != nil {
		// Reconcile: T may have applied the rebind and lost its answer, or
		// still hold the old binding; a closed/abnormal execution is handled
		// by the poison path. A cluster read failure leaves the head pending
		// and starts nothing.
		binding, qerr := s.idempotency.QueryClaimBinding(ctx, pendingSlot.ClaimWorkflowID, pendingSlot.ClaimExecution)
		if qerr != nil {
			s.deleteAdmissions(ctx, admitted)
			return nil, s.clusterRefused(sub.key, "rebind reconcile", qerr)
		}
		if binding.RunID != pendingSlot.RunID || binding.Fingerprint != pendingSlot.Fingerprint {
			poisoned, papplied, perr := s.poisonSlotCAS(ctx, c, pending, pendingETag, true, pendingSlot.Slot, "rebind_failed")
			if perr != nil {
				s.deleteAdmissions(ctx, admitted)
				return nil, perr
			}
			if !papplied || poisoned == nil {
				s.deleteAdmissions(ctx, admitted)
				return nil, errClaimHeadRetry
			}
			s.deleteAdmissions(ctx, admitted)
			return s.answerRetiredOrRefuse(ctx, answerCtxOf(*sub), poisoned.Slot(pendingSlot.Slot), "rebind_failed")
		}
		// Binding evidence matches R2: the Rebind took effect despite the
		// error; continue to CAS synced below.
	}
	synced := prepareHeadWrite(pending)
	cur = synced.Slot(pendingSlot.Slot)
	if cur == nil || cur.Token != pendingSlot.Token || cur.ClaimExecution != pendingSlot.ClaimExecution ||
		cur.RunID != pendingSlot.RunID || cur.BindingState != artifacts.ClaimBindingRebindPending {
		s.deleteAdmissions(ctx, admitted)
		return nil, errClaimHeadRetry
	}
	cur.BindingState = artifacts.ClaimBindingSynced
	_, applied, werr = s.writeClaimHeadCAS(ctx, c, synced, true, pendingETag)
	if werr != nil {
		s.deleteAdmissions(ctx, admitted)
		return nil, werr
	}
	if !applied {
		s.deleteAdmissions(ctx, admitted)
		return nil, errClaimHeadRetry
	}
	syncedSlot := *cur
	return s.admitAndStartSlot(ctx, sub, &syncedSlot, nextRun, admitted, true, true)
}

// answerLegacyRunning answers a migrated legacy active slot: never joined,
// advanced or started by new claims; a matching existing run may be answered,
// otherwise the key is held (no free-by).
func (s *Service) answerLegacyRunning(ctx context.Context, sub submission, slot *artifacts.ClaimSlot) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	a := answerCtxOf(sub)
	match, err := s.matchSlot(ctx, a, slot)
	if err != nil {
		return nil, err
	}
	if match.kind == slotMatchExact || match.kind == slotMatchRunAgain {
		if slot.Fingerprint == "" && match.kind == slotMatchExact {
			// A legacy v0.3.0 binding: answer as before (live run or its
			// pending snapshot), never start it.
			binding, berr := s.idempotency.QueryClaimBinding(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
			if berr != nil {
				return nil, s.clusterRefused(sub.key, "legacy binding read", berr)
			}
			binding.Execution = slot.ClaimExecution
			return s.answerLegacyBinding(ctx, sub.key, binding)
		}
		read, _, rerr := s.readSlotRun(ctx, sub.binding, slot, false)
		if rerr != nil {
			return nil, unavailableRead(sub.key, slot.RunID, rerr)
		}
		if read.state == idOwn || read.state == idArchived {
			if match.kind == slotMatchRunAgain && match.versionMismatch {
				return nil, slotVersionMismatch(sub.key, slot)
			}
			if read.state == idArchived {
				return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), nil
			}
			fallback := s.claimSnapshotFallback(ctx, sub.claim, sub.key, slot)
			return s.answerKeyedRun(ctx, sub.key, slot.RunID, fallback)
		}
	}
	return nil, errKeyHeldClaiming(sub.key, "held by a legacy claim; use another key")
}

// errKeyUsedElsewhere is the refusal of a key reused for another submission.
func errKeyUsedElsewhere(key string) error {
	return connect.NewError(connect.CodeAlreadyExists,
		fmt.Errorf("idempotency key %q was used for another submission "+
			"(another Orkflow, version as written, source run or input); use one key for one submission", key))
}

// unavailableRead answers a key whose run id could not be read. Integrity
// failures, refused stores and an Internal answer keep their code; a wait is
// Unavailable; every reply carries the same-key guidance and no raw text.
func unavailableRead(key, runID string, err error) error {
	subject := fmt.Sprintf("idempotency key %q names run %q, which could not be read", key, runID)
	if isIntegrityRecordError(err) {
		return redacted(connect.CodeInternal,
			fmt.Sprintf("%s: %s", engine.RunStateUnreadableCode, subject),
			"submit again under the same key", err)
	}
	v := outageVerdict(err)
	if v.class == refusalUncertain {
		return redacted(connect.CodeInternal, v.code+": "+subject, "submit again under the same key", err)
	}
	var ce *connect.Error
	if errors.As(err, &ce) && ce.Code() == connect.CodeInternal {
		return redacted(connect.CodeInternal, subject, "submit again under the same key", err)
	}
	return redacted(connect.CodeUnavailable, subject, "submit again under the same key", err)
}

// answerKeyedRun answers with the run a key's own start made, as any read
// reads it. No callback token is disclosed: only the submission that
// started a run discloses them. The cluster has just said it holds the run,
// so a read that finds nothing yet is answered with pending, the claim's
// snapshot fallback; any other failure is unavailable.
func (s *Service) answerKeyedRun(
	ctx context.Context,
	key, runID string,
	fallback *orkstackv1.Run,
) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	run, err := s.LookupRun(ctx, runID)
	switch {
	case err == nil:
		return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: run}), nil
	case connect.CodeOf(err) == connect.CodeNotFound && fallback != nil:
		return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: fallback}), nil
	default:
		return nil, unavailableRead(key, runID, err)
	}
}

// answerLegacyBinding answers a binding with no fingerprint as v0.3.0
// answered it: the run if it is found, the claim's pending snapshot if not.
// It never starts anything and never moves the key.
func (s *Service) answerLegacyBinding(
	ctx context.Context,
	key string,
	binding engine.Claim,
) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	switch run, err := s.LookupRun(ctx, binding.RunID); {
	case err == nil:
		return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: run}), nil
	case connect.CodeOf(err) != connect.CodeNotFound:
		return nil, err
	}
	run, err := claimedSnapshot(binding)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal,
			fmt.Errorf("idempotency key %q refers to run %q: %w", key, binding.RunID, err))
	}
	if run == nil {
		return nil, connect.NewError(connect.CodeInternal,
			fmt.Errorf("idempotency key %q refers to missing run %q", key, binding.RunID))
	}
	s.logger.Warn("idempotency key claimed by an earlier release answered with a pending run that was not found",
		"key", key, "run_id", binding.RunID)
	if s.onLegacyPending != nil {
		s.onLegacyPending(ctx)
	}
	return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: run}), nil
}

// readRunID reads a key's run id: the cluster first, then the archive. The
// other order could miss a run archived and retired between the two reads.
// Every failure is an error: only two definite "no"s are idAbsent.
func (s *Service) readRunID(
	ctx context.Context,
	binding engine.Binding,
	runID, fingerprint string,
) (idRead, error) {
	read, _, err := s.readRunIDStaged(ctx, binding, runID, fingerprint, true)
	return read, err
}

// readRunIDStaged is readRunID reporting which stage failed: first_start for
// the cluster read, run for the archive read. allowStarts false (the peek)
// never reads the process-local starts store.
func (s *Service) readRunIDStaged(
	ctx context.Context,
	binding engine.Binding,
	runID, fingerprint string,
	allowStarts bool,
) (idRead, string, error) {
	var first engine.FirstStartRead
	if reader := firstStartOf(binding); reader != nil {
		var err error
		if first, err = reader.FirstStart(ctx, runID); err != nil {
			return idRead{}, "first_start", err
		}
	} else if allowStarts {
		first = s.starts.read(runID)
	} else {
		return idRead{}, "first_start", fmt.Errorf("no cluster reader to read run %q", runID)
	}
	if first.Held {
		if first.Fingerprint == fingerprint {
			return idRead{state: idOwn}, "", nil
		}
		return idRead{state: idForeign}, "", nil
	}
	if s.archive == nil {
		return idRead{state: idAbsent}, "", nil
	}
	run, err := s.archive.LoadRun(ctx, runID)
	switch {
	case err == nil:
		return idRead{state: idArchived, archived: run}, "", nil
	case errors.Is(err, artifacts.ErrNotFound):
		return idRead{state: idAbsent}, "", nil
	default:
		return idRead{}, "run", fmt.Errorf("read run %q from the archive: %w", runID, err)
	}
}

// errClaimTooOld is checkClaimAge's refusal: the claim is older than the
// retention the cluster reports, so a run that finished and was never
// archived cannot be told from one that never started.
var errClaimTooOld = errors.New("this key's run can no longer be told from one that never started; use a new key")

// claimAgeReadFailure is a read checkClaimAge could not make: a store or
// cluster read failed, not a refusal of the key.
type claimAgeReadFailure struct {
	stage string
	err   error
}

func (e *claimAgeReadFailure) Error() string { return e.err.Error() }
func (e *claimAgeReadFailure) Unwrap() error { return e.err }

// checkClaimAge refuses a start under a claim at least as old as the retention
// the cluster reports, using the claim execution's ClaimHeadLife (ClaimedAt is
// AttachedAt, never a fresh read clock). A reset/missing/non-running execution
// returns errClaimHeadRetry so the caller re-inspects and poisons/retires it.
func (s *Service) checkClaimAge(ctx context.Context, slot *artifacts.ClaimSlot) error {
	if s.retention == nil {
		return nil
	}
	retention, err := s.clusterRetention(ctx)
	if err != nil {
		return &claimAgeReadFailure{stage: "retention", err: err}
	}
	life, err := s.idempotency.ClaimHeadLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	if err != nil {
		if errors.Is(err, engine.ErrClaimReset) || errors.Is(err, engine.ErrClaimEnded) || errors.Is(err, engine.ErrClaimNotFound) {
			return errClaimHeadRetry
		}
		return &claimAgeReadFailure{stage: "claim_life", err: err}
	}
	claimedAt := life.ClaimedAt
	if claimedAt.IsZero() && life.AttachedAt != nil {
		claimedAt = *life.AttachedAt
	}
	if claimedAt.IsZero() {
		return &claimAgeReadFailure{stage: "claim_life", err: fmt.Errorf("%w: no claim attached time", engine.ErrClaimLifeUnreadable)}
	}
	if s.claimNow().Sub(claimedAt) >= retention {
		return errClaimTooOld
	}
	return nil
}

// claimAgeRefusal answers checkClaimAge's error for a start: a refusal stays
// Unavailable naming the key, and a read failure is redacted without naming
// a new key.
func (s *Service) claimAgeRefusal(ctx context.Context, key string, err error) error {
	var read *claimAgeReadFailure
	if errors.As(err, &read) {
		answer, transient := s.keyReadFailure(ctx, read.stage, key, read.err)
		if answer != nil {
			return answer
		}
		return transient
	}
	return connect.NewError(connect.CodeUnavailable, fmt.Errorf("idempotency key %q: %w", key, err))
}

// clusterRetention is the cluster's own reported retention, read at most
// clusterRetentionMaxAge ago.
func (s *Service) clusterRetention(ctx context.Context) (time.Duration, error) {
	now := s.now()
	s.retentionRead.mu.Lock()
	cached, at := s.retentionRead.value, s.retentionRead.at
	s.retentionRead.mu.Unlock()
	if !at.IsZero() && now.Sub(at) < clusterRetentionMaxAge {
		return cached, nil
	}
	d, err := s.retention.ClusterRetention(ctx)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("the cluster reported no retention")
	}
	s.retentionRead.mu.Lock()
	s.retentionRead.value, s.retentionRead.at = d, now
	s.retentionRead.mu.Unlock()
	return d, nil
}

// startOutcome classifies a start's answer.
type startOutcome int

const (
	startAccepted startOutcome = iota
	// startTaken: the id is already an execution.
	startTaken
	// startRefused: the cluster said no, and nothing started.
	startRefused
	// startUnknown: it may have started, or may yet.
	startUnknown
)

// classifyStart sorts a start's answer. Only the answers in which the
// cluster definitely refused are refusals; everything else, a transport
// error and the engine's own bound included, is unknown.
func classifyStart(err error) startOutcome {
	if err == nil {
		return startAccepted
	}
	if errors.Is(err, engine.ErrRunIDTaken) {
		return startTaken
	}
	if errors.Is(err, errSealedStartLocal) || errors.Is(err, engine.ErrSealedStartMismatch) {
		return startRefused
	}
	var (
		invalid      *serviceerror.InvalidArgument
		notFound     *serviceerror.NotFound
		nsNotFound   *serviceerror.NamespaceNotFound
		denied       *serviceerror.PermissionDenied
		precondition *serviceerror.FailedPrecondition
		unimpl       *serviceerror.Unimplemented
	)
	if errors.As(err, &invalid) || errors.As(err, &notFound) || errors.As(err, &nsNotFound) ||
		errors.As(err, &denied) || errors.As(err, &precondition) || errors.As(err, &unimpl) {
		return startRefused
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.InvalidArgument, codes.NotFound, codes.PermissionDenied,
			codes.FailedPrecondition, codes.Unimplemented:
			return startRefused
		}
	}
	return startUnknown
}

// unknownStartCode is the code a start whose outcome is unknown answers
// with: ResourceExhausted when the cluster said it was rate-limiting, and
// Unavailable otherwise.
func unknownStartCode(errs ...error) connect.Code {
	var exhausted *serviceerror.ResourceExhausted
	for _, err := range errs {
		if errors.As(err, &exhausted) {
			return connect.CodeResourceExhausted
		}
		if st, ok := status.FromError(err); ok && st.Code() == codes.ResourceExhausted {
			return connect.CodeResourceExhausted
		}
	}
	return connect.CodeUnavailable
}

// callerGaveUp answers a caller whose own context ended before its
// submission was answered.
func callerGaveUp(ctx context.Context, err error) error {
	if ctx.Err() == nil {
		return err
	}
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return err
	}
	if code := ce.Code(); code != connect.CodeUnavailable && code != connect.CodeResourceExhausted {
		return err
	}
	gone := connect.CodeCanceled
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		gone = connect.CodeDeadlineExceeded
	}
	return connect.NewError(gone, ce.Unwrap())
}

// startRun writes the run's definition when it is passed by reference, then
// starts it, and decides what each answer means. reissued is true for a
// fresh id that already replaced a refused one: a second refusal ends the
// submission. Every keyed StartRun must carry a successful AdmitClaimStart
// (sub.claimSlot and sub.attemptToken); there is no keyed start without one.
func (s *Service) startRun(
	ctx context.Context,
	run *orkstackv1.Run,
	sub submission,
	reissued, fresh bool,
) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	if sub.key != "" && (sub.claimSlot == nil || sub.attemptToken == "") {
		return nil, connect.NewError(connect.CodeInternal, errors.New("start run: keyed start has no admitted claim attempt"))
	}
	runID := run.GetId()
	fingerprint := sub.plan.IdempotencyFingerprint
	forgetFresh := func() {
		if fresh {
			s.forget(runID)
		}
	}
	// A failure before the starter is invoked is a definite no-start: the
	// admitted attempt token is withdrawn so repeated pre-start failures
	// cannot fill PendingStarts. Unknown start outcomes keep their token.
	withdrawUnstarted := func() {
		if sub.key != "" {
			s.refuseSlotStart(ctx, sub.claimSlot, sub.attemptToken, sub.key)
		}
	}
	if sub.admission == nil {
		if err := s.writeRunObjects(ctx, runID, sub); err != nil {
			withdrawUnstarted()
			forgetFresh()
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("%w; submit again", err))
		}
	}
	if err := s.claimReceived(ctx, runID, sub.plan.InputArtifacts); err != nil {
		withdrawUnstarted()
		forgetFresh()
		return nil, err
	}
	if unadmittedPlan(sub.plan) {
		withdrawUnstarted()
		forgetFresh()
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("start run %s: its admission record was never written", runID))
	}
	var executionID string
	var err error
	if sub.sealing != nil {
		executionID, err = sub.sealing.start(ctx, sub.binding.Starter, runID, sub.startDefinition(), sub.input, sub.plan)
	} else if starter, ok := sub.binding.Starter.(engine.ExecutionStarter); ok && sub.plan.Identity != nil {
		executionID, err = starter.StartRunExecution(ctx, runID, sub.startDefinition(), sub.input, sub.plan)
	} else {
		err = sub.binding.Starter.StartRun(ctx, runID, sub.startDefinition(), sub.input, sub.plan)
	}
	switch classifyStart(err) {
	case startAccepted:
		if sub.key != "" {
			s.confirmSlotStarted(ctx, sub.claimSlot, sub.key)
		}
		s.completeChain(ctx, sub, runID, executionID)
		if firstStartOf(sub.binding) == nil {
			s.starts.record(runID, fingerprint)
		}
		if s.acceptedRuns != nil {
			s.acceptedRuns.NoteAccepted(runID, time.Now())
		}
		return s.startedResponse(run, sub), nil
	case startRefused:
		if sub.key != "" {
			s.refuseSlotStart(ctx, sub.claimSlot, sub.attemptToken, sub.key)
		}
		return nil, s.recordFailedStart(ctx, run, err)
	case startTaken:
		if sub.key == "" {
			s.forget(runID)
			if reissued {
				return nil, connect.NewError(connect.CodeUnavailable,
					fmt.Errorf("start run: two run ids in a row were already taken: %w", err))
			}
			next := s.newPendingRun(s.newRunID(), sub.wf, sub.input, sub.origin)
			if _, err := s.admitCandidate(ctx, &sub, next.GetId()); err != nil {
				return nil, err
			}
			s.runs.Save(next)
			return s.startRun(ctx, next, sub, true, true)
		}
	}
	// Taken under a key, or unknown: read the id. Never record a failed
	// start beside a run that may have landed, and never start the id again
	// from here: this submission has just tried.
	read, readErr := s.readRunID(ctx, sub.binding, runID, fingerprint)
	if readErr != nil {
		forgetFresh()
		return nil, connect.NewError(unknownStartCode(err, readErr),
			fmt.Errorf("start run %s: %w; whether it started could not be read (%w); %s",
				runID, err, readErr, submitAgain(sub)))
	}
	switch read.state {
	case idOwn:
		if sub.key == "" {
			return s.startedResponse(run, sub), nil
		}
		s.confirmSlotStarted(ctx, sub.claimSlot, sub.key)
		return s.answerKeyedRun(ctx, sub.key, runID, run)
	case idArchived:
		if sub.key != "" {
			s.confirmSlotStarted(ctx, sub.claimSlot, sub.key)
		}
		return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), nil
	case idForeign:
		s.forget(runID)
		if sub.key == "" || reissued {
			return nil, connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("start run %s: the id is held by a run this submission did not start; submit again", runID))
		}
		return s.rebindClaimSlot(ctx, &sub, sub.claimSlot, runID)
	default: // idAbsent
		forgetFresh()
		return nil, connect.NewError(unknownStartCode(err),
			fmt.Errorf("start run %s: %w; it may still start; %s", runID, err, submitAgain(sub)))
	}
}

// startedResponse is the answer of the submission that started a run.
func (s *Service) startedResponse(run *orkstackv1.Run, sub submission) *connect.Response[orkstackv1.SubmitRunResponse] {
	return connect.NewResponse(&orkstackv1.SubmitRunResponse{
		Run:            run,
		AwaitCallbacks: awaitCallbacksFor(run.GetId(), sub.callbacks),
	})
}

// forget drops a candidate this process holds in memory and will not answer
// for.
func (s *Service) forget(runID string) {
	s.runs.Delete(runID)
	s.bus.Discard(runID)
}

// newClaim packs a pending run and the submission's fingerprint into the
// claim that binds a key to it. The snapshot travels so a replica can answer
// a legacy binding or a not-yet-readable run with the winner's pending run.
func newClaim(run *orkstackv1.Run, fingerprint string) (engine.Claim, error) {
	snapshot, err := proto.Marshal(run)
	if err != nil {
		return engine.Claim{}, fmt.Errorf("encode run %s: %w", run.GetId(), err)
	}
	return engine.Claim{RunID: run.GetId(), Snapshot: snapshot, Fingerprint: fingerprint}, nil
}
