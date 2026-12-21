package engine

import (
	"fmt"
	"sort"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

// AdmitStartResult is the answer of the admit_start update. A refusal is an
// application outcome, not a failed update: the caller decides whether to
// retry or start. Outcome is admitted, started or refused; Reason is set on a
// refusal.
type AdmitStartResult struct {
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
}

// Outcomes of an admit_start update.
const (
	AdmitStartOutcomeAdmitted = "admitted"
	AdmitStartOutcomeStarted  = "started"
	AdmitStartOutcomeRefused  = "refused"
)

// Reasons an admit_start update refuses.
const (
	AdmitStartReasonInvalid         = "invalid"
	AdmitStartReasonBindingMismatch = "binding_mismatch"
	AdmitStartReasonUnattached      = "unattached"
	AdmitStartReasonSealed          = "sealed"
	AdmitStartReasonTTL             = "ttl"
	AdmitStartReasonLimit           = "limit"
)

// ClaimAttachRequest attaches a new-protocol claim execution to its binding.
type ClaimAttachRequest struct {
	Token     string `json:"token"`
	Execution string `json:"execution"`
}

// ClaimAdmitStartRequest asks to admit one per-attempt start token.
type ClaimAdmitStartRequest struct {
	RunID        string `json:"run_id"`
	AttemptToken string `json:"attempt_token"`
}

// ClaimConfirmStartedRequest records that the claimed run is started.
type ClaimConfirmStartedRequest struct {
	RunID string `json:"run_id"`
}

// ClaimRefuseStartRequest records a definite refusal of one attempt token.
type ClaimRefuseStartRequest struct {
	RunID        string `json:"run_id"`
	AttemptToken string `json:"attempt_token"`
}

// ClaimRebindRequest is the rebind update's request shape. It is an alias of
// ClaimRequest so the rebind handler and the bounded claim binding share the
// same wire fields (candidate and supersedes).
type ClaimRebindRequest = ClaimRequest

// The release activity's options. It runs as a local activity on the engine
// worker (which is LocalActivityWorkerOnly and holds the engine credential):
// a store outage must hold the claim workflow and its key until the store
// recovers, so the schedule-to-close bound is effectively unlimited while
// each attempt stays bounded and retries back off.
const (
	claimHeadReleaseStartToClose       = 30 * time.Second
	claimHeadReleaseScheduleToClose    = 100 * 365 * 24 * time.Hour
	claimHeadReleaseInitialInterval    = time.Second
	claimHeadReleaseBackoffCoefficient = 2.0
	claimHeadReleaseMaximumInterval    = time.Minute
)

// claimHeadProtocolInput reports whether in is a new-protocol input. An input
// carrying none of the new fields is the legacy shape and replays the legacy
// Sleep/COMPLETED path unchanged.
func claimHeadProtocolInput(in ClaimWorkflowInput) bool {
	return in.LeaseOnly || in.Protocol != "" || in.Token != "" || in.HeadRelease != nil
}

// ClaimHeadWorkflow holds one claim attempt's lifecycle. It has three input
// modes:
//
//   - A legacy input (no Protocol, Token, HeadRelease or LeaseOnly) runs the
//     legacy IdempotencyClaimWorkflow body unchanged.
//   - LeaseOnly is the fixed-key resume lease: no head access, no attach, no
//     release activity and its own TTL sleep from workflow start.
//   - A new-protocol claim starts Unattached with its binding snapshot, waits
//     for Attach(token, execution) after the head CAS, then anchors its TTL
//     and internal claimGrace deadline to AttachedAt. It seals at TTL and
//     releases its own slot through the head release activity before
//     returning; unresolved per-attempt starts hold it past TTL and fail at
//     the internal deadline without releasing the slot.
//
// It never continues as new and its start options carry no execution timeout
// and no RetryPolicy.
func ClaimHeadWorkflow(ctx workflow.Context, in ClaimWorkflowInput) (Claim, error) {
	if !claimHeadProtocolInput(in) {
		return IdempotencyClaimWorkflow(ctx, in)
	}
	// New command paths are version-gated. The gates are asked at the points
	// where the command stream diverges from the legacy claim and lease paths;
	// old inputs returned above, before any gate.
	workflow.GetVersion(ctx, ClaimHeadAttachChange, workflow.DefaultVersion, 1)
	if in.Protocol != "" && in.Protocol != ClaimHeadProtocol {
		return Claim{}, fmt.Errorf("claim head workflow: unsupported protocol %q", in.Protocol)
	}
	if in.LeaseOnly {
		return leaseOnlyClaimWorkflow(ctx, in)
	}
	return newClaimHeadWorkflow(ctx, in)
}

// newClaimHeadWorkflow runs the new per-execution claim protocol.
func newClaimHeadWorkflow(ctx workflow.Context, in ClaimWorkflowInput) (Claim, error) {
	ttl := in.TTL
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	grace := in.ClaimGrace
	if grace <= 0 {
		grace = claimGrace
	}
	info := workflow.GetInfo(ctx)
	startedAt := info.WorkflowStartTime
	if startedAt.IsZero() {
		startedAt = workflow.Now(ctx)
	}
	w := &claimHeadRun{
		workflowID:       info.WorkflowExecution.ID,
		currentExecution: info.WorkflowExecution.RunID,
		token:            in.Token,
		in:               in,
		startedAt:        startedAt,
		wake:             workflow.NewBufferedChannel(ctx, 1),
		state: claimHeadState{
			ttl:     ttl,
			grace:   grace,
			pending: map[string]struct{}{},
		},
	}
	if err := w.register(ctx); err != nil {
		return Claim{}, err
	}
	return w.loop(ctx)
}

// leaseOnlyClaimWorkflow preserves ResumeClaims' fixed-key lease contract
// using the new workflow type. It reads no head and registers only claim,
// binding and claim_life. Its TTL runs from workflow start, not from Attach,
// and its completion returns the winner without a release activity. A frozen
// legacy execution holding the same fixed workflow id is never attached to:
// no worker polls the legacy type, so a start/update against it fails closed
// until its finite timeout closes.
func leaseOnlyClaimWorkflow(ctx workflow.Context, in ClaimWorkflowInput) (Claim, error) {
	ttl := in.TTL
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	grace := in.ClaimGrace
	if grace <= 0 {
		grace = claimGrace
	}
	startedAt := workflow.Now(ctx)
	st := &claimHeadState{
		ttl:        ttl,
		grace:      grace,
		leaseOnly:  true,
		attached:   true,
		attachedAt: startedAt,
		pending:    map[string]struct{}{},
	}
	if err := workflow.SetUpdateHandler(ctx, ClaimUpdateName, func(_ workflow.Context, req ClaimRequest) (Claim, error) {
		return st.applyClaim(req, true)
	}); err != nil {
		return Claim{}, fmt.Errorf("register %s handler: %w", ClaimUpdateName, err)
	}
	if err := workflow.SetQueryHandler(ctx, ClaimQueryName, func() (Claim, error) {
		return st.binding, nil
	}); err != nil {
		return Claim{}, fmt.Errorf("register %s query: %w", ClaimQueryName, err)
	}
	if err := workflow.SetQueryHandler(ctx, ClaimLifeQueryName, func() (ClaimLife, error) {
		// A lease has no attach handshake: it is held from workflow start,
		// so its life reports attached at start and its free-by at
		// start + TTL + claimGrace, matching its finite execution timeout.
		return st.life(workflow.Now(ctx)), nil
	}); err != nil {
		return Claim{}, fmt.Errorf("register %s query: %w", ClaimLifeQueryName, err)
	}
	// Sleeping is what holds the lease: a released key can start a second
	// run. Cancellation returns the binding held so history records it.
	if err := workflow.Sleep(ctx, ttl); err != nil {
		return st.binding, err
	}
	return st.binding, nil
}

// claimHeadState is one claim execution's deterministic lifecycle state.
// Every field is touched only from workflow coroutines (update handlers and
// the main loop) and the update handlers run serialized by Temporal.
type claimHeadState struct {
	binding    Claim
	attached   bool
	attachedAt time.Time
	started    bool
	pending    map[string]struct{}
	sealing    bool
	ttl        time.Duration
	grace      time.Duration
	leaseOnly  bool
}

// applyClaim is the claim update handler's transition: the first candidate
// binds, or a lease's holder may reissue onto a fresh id as v0.3.0 did. A new
// protocol claim never moves its binding with this update; rebind is its own
// coordinated update.
func (s *claimHeadState) applyClaim(req ClaimRequest, leaseOnly bool) (Claim, error) {
	if req.Candidate.RunID == "" {
		return Claim{}, ErrInvalidClaim
	}
	switch {
	case s.binding.RunID == "":
		s.binding = req.Candidate
	case leaseOnly && req.Supersedes != "" && req.Supersedes == s.binding.RunID:
		s.binding = req.Candidate
	}
	return s.binding, nil
}

// attach applies Attach(token, execution): it must match the start input's
// token and the workflow's current execution RunID, and an unattached
// execution must attach before its deadline. A repeated matching Attach is
// idempotent and preserves AttachedAt.
func (s *claimHeadState) attach(now time.Time, currentExecution, inputToken string, deadline time.Time, req ClaimAttachRequest) error {
	if s.attached {
		if inputToken != "" && req.Token == inputToken && req.Execution == currentExecution {
			return nil
		}
		return fmt.Errorf("claim attach: execution is already attached to another token or execution")
	}
	if !now.Before(deadline) {
		return fmt.Errorf("claim attach: attachment deadline passed")
	}
	if inputToken == "" || req.Token == "" || req.Token != inputToken {
		return fmt.Errorf("claim attach: token does not match the claim start")
	}
	if currentExecution == "" || req.Execution != currentExecution {
		return fmt.Errorf("claim attach: execution does not match the claim execution")
	}
	s.attached = true
	s.attachedAt = now
	return nil
}

// admitStart applies AdmitStart(runID, attemptToken). It never blocks; a
// refusal is returned as an outcome.
func (s *claimHeadState) admitStart(now time.Time, req ClaimAdmitStartRequest) AdmitStartResult {
	if req.RunID == "" || req.AttemptToken == "" {
		return AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonInvalid}
	}
	if s.binding.RunID == "" || req.RunID != s.binding.RunID {
		return AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonBindingMismatch}
	}
	if !s.attached {
		return AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonUnattached}
	}
	if s.sealing {
		return AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonSealed}
	}
	if !s.attachedAt.IsZero() && !now.Before(s.attachedAt.Add(s.ttl)) {
		// At or past TTL the claim has sealed: no new start can issue.
		s.sealing = true
		return AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonTTL}
	}
	if s.started {
		return AdmitStartResult{Outcome: AdmitStartOutcomeStarted}
	}
	if _, ok := s.pending[req.AttemptToken]; ok {
		return AdmitStartResult{Outcome: AdmitStartOutcomeAdmitted}
	}
	if len(s.pending) >= artifacts.ClaimHeadMaxPendingStarts {
		return AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonLimit}
	}
	s.pending[req.AttemptToken] = struct{}{}
	return AdmitStartResult{Outcome: AdmitStartOutcomeAdmitted}
}

// confirmStarted applies ConfirmStarted(runID): the binding must match and the
// claim must be attached. It is idempotent, including while sealing: it adds
// no start and clearing pending attempts lets a sealing claim release.
func (s *claimHeadState) confirmStarted(runID string) error {
	if runID == "" || s.binding.RunID == "" || runID != s.binding.RunID {
		return fmt.Errorf("confirm started: run does not match the claim binding")
	}
	if !s.attached {
		return fmt.Errorf("confirm started: claim is not attached")
	}
	s.started = true
	clear(s.pending)
	return nil
}

// refuseStart applies RefuseStart(runID, attemptToken): it removes exactly
// that token and is a no-op when the token is absent or already refused. It
// is allowed while pending and while sealing. A repeated refusal cannot remove
// another attempt's token.
func (s *claimHeadState) refuseStart(runID, attemptToken string) error {
	if runID == "" || s.binding.RunID == "" || runID != s.binding.RunID {
		return fmt.Errorf("refuse start: run does not match the claim binding")
	}
	if attemptToken != "" {
		delete(s.pending, attemptToken)
	}
	return nil
}

// rebind applies Rebind(next, supersedes): the claim must be attached, not
// sealed and before its TTL; the current binding must name supersedes. On
// success the binding moves to next and admitted/started state is cleared so
// the new binding requires a fresh admission. The TTL stays anchored to the
// original AttachedAt.
func (s *claimHeadState) rebind(now time.Time, req ClaimRequest) (Claim, error) {
	if req.Candidate.RunID == "" {
		return Claim{}, ErrInvalidClaim
	}
	if !s.attached {
		return Claim{}, fmt.Errorf("rebind claim: claim is not attached")
	}
	if s.sealing {
		return Claim{}, fmt.Errorf("rebind claim: claim is sealed")
	}
	if !s.attachedAt.IsZero() && !now.Before(s.attachedAt.Add(s.ttl)) {
		s.sealing = true
		return Claim{}, fmt.Errorf("rebind claim: claim TTL elapsed")
	}
	if req.Supersedes == "" || req.Supersedes != s.binding.RunID {
		return Claim{}, fmt.Errorf("rebind claim: binding names run %q, not %q", s.binding.RunID, req.Supersedes)
	}
	s.binding = req.Candidate
	s.started = false
	clear(s.pending)
	return s.binding, nil
}

// life snapshots the queryable state. Sealing is effective at or past the
// attached TTL even if the state transition has not yet run, so a query never
// promises a free-by the claim can no longer honor.
func (s *claimHeadState) life(now time.Time) ClaimLife {
	pending := make([]string, 0, len(s.pending))
	for token := range s.pending {
		pending = append(pending, token)
	}
	sort.Strings(pending)
	var attachedAt *time.Time
	if s.attached && !s.attachedAt.IsZero() {
		at := s.attachedAt
		attachedAt = &at
	}
	sealing := s.sealing
	if !sealing && !s.leaseOnly && s.attached && !s.attachedAt.IsZero() && !now.Before(s.attachedAt.Add(s.ttl)) {
		sealing = true
	}
	return ClaimLife{
		Attached:      s.attached,
		AttachedAt:    attachedAt,
		TTL:           s.ttl,
		ClaimGrace:    s.grace,
		Started:       s.started,
		PendingStarts: pending,
		PendingCount:  len(pending),
		Sealing:       sealing,
	}
}

// claimHeadRun is one new-protocol claim execution: its input, deterministic
// start time, state and wake channel.
type claimHeadRun struct {
	workflowID       string
	currentExecution string
	token            string
	in               ClaimWorkflowInput
	startedAt        time.Time
	state            claimHeadState
	wake             workflow.Channel
	deadlineGated    bool
	releaseGated     bool
}

func (w *claimHeadRun) poke() { w.wake.SendAsync(struct{}{}) }

func (w *claimHeadRun) register(ctx workflow.Context) error {
	if err := workflow.SetUpdateHandler(ctx, ClaimUpdateName, w.claim); err != nil {
		return fmt.Errorf("register %s handler: %w", ClaimUpdateName, err)
	}
	if err := workflow.SetUpdateHandler(ctx, ClaimAttachUpdateName, w.attach); err != nil {
		return fmt.Errorf("register %s handler: %w", ClaimAttachUpdateName, err)
	}
	if err := workflow.SetUpdateHandler(ctx, ClaimAdmitStartUpdateName, w.admitStart); err != nil {
		return fmt.Errorf("register %s handler: %w", ClaimAdmitStartUpdateName, err)
	}
	if err := workflow.SetUpdateHandler(ctx, ClaimConfirmStartedUpdateName, w.confirmStarted); err != nil {
		return fmt.Errorf("register %s handler: %w", ClaimConfirmStartedUpdateName, err)
	}
	if err := workflow.SetUpdateHandler(ctx, ClaimRefuseStartUpdateName, w.refuseStart); err != nil {
		return fmt.Errorf("register %s handler: %w", ClaimRefuseStartUpdateName, err)
	}
	if err := workflow.SetUpdateHandler(ctx, ClaimRebindUpdateName, w.rebind); err != nil {
		return fmt.Errorf("register %s handler: %w", ClaimRebindUpdateName, err)
	}
	if err := workflow.SetQueryHandler(ctx, ClaimQueryName, func() (Claim, error) {
		return w.state.binding, nil
	}); err != nil {
		return fmt.Errorf("register %s query: %w", ClaimQueryName, err)
	}
	if err := workflow.SetQueryHandler(ctx, ClaimLifeQueryName, func() (ClaimLife, error) {
		return w.state.life(workflow.Now(ctx)), nil
	}); err != nil {
		return fmt.Errorf("register %s query: %w", ClaimLifeQueryName, err)
	}
	return nil
}

func (w *claimHeadRun) claim(_ workflow.Context, req ClaimRequest) (Claim, error) {
	return w.state.applyClaim(req, false)
}

func (w *claimHeadRun) attach(ctx workflow.Context, req ClaimAttachRequest) (Claim, error) {
	now := workflow.Now(ctx)
	if err := w.state.attach(now, w.currentExecution, w.token, w.startedAt.Add(ClaimAttachDeadline), req); err != nil {
		return Claim{}, err
	}
	w.poke()
	return w.state.binding, nil
}

func (w *claimHeadRun) admitStart(ctx workflow.Context, req ClaimAdmitStartRequest) (AdmitStartResult, error) {
	res := w.state.admitStart(workflow.Now(ctx), req)
	w.poke()
	return res, nil
}

func (w *claimHeadRun) confirmStarted(_ workflow.Context, req ClaimConfirmStartedRequest) (Claim, error) {
	if err := w.state.confirmStarted(req.RunID); err != nil {
		return Claim{}, err
	}
	w.poke()
	return w.state.binding, nil
}

func (w *claimHeadRun) refuseStart(_ workflow.Context, req ClaimRefuseStartRequest) (Claim, error) {
	if err := w.state.refuseStart(req.RunID, req.AttemptToken); err != nil {
		return Claim{}, err
	}
	w.poke()
	return w.state.binding, nil
}

func (w *claimHeadRun) rebind(ctx workflow.Context, req ClaimRequest) (Claim, error) {
	winner, err := w.state.rebind(workflow.Now(ctx), req)
	if err != nil {
		return Claim{}, err
	}
	w.poke()
	return winner, nil
}

// wait blocks until at, a poke, or cancellation, reusing the cached timer
// while the target instant is unchanged. It returns nil when either the timer
// fires or a poke arrives; the caller re-evaluates state from the top.
func (w *claimHeadRun) wait(
	ctx workflow.Context,
	timer *workflow.Future,
	timerAt *time.Time,
	cancelTimer *workflow.CancelFunc,
	at time.Time,
) error {
	now := workflow.Now(ctx)
	if !at.After(now) {
		return nil
	}
	if *timer == nil || !timerAt.Equal(at) {
		if *cancelTimer != nil {
			(*cancelTimer)()
			*cancelTimer = nil
		}
		tctx, cancel := workflow.WithCancel(ctx)
		*timer = workflow.NewTimer(tctx, at.Sub(now))
		*timerAt = at
		*cancelTimer = cancel
	}
	fired := false
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(w.wake, func(c workflow.ReceiveChannel, _ bool) { c.ReceiveAsync(nil) })
	sel.AddFuture(*timer, func(workflow.Future) { fired = true })
	sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	sel.Select(ctx)
	if fired {
		// A fired timer needs no cancellation; dropping the handle keeps the
		// next wait from cancelling an already-fired timer.
		*timer = nil
		*timerAt = time.Time{}
		*cancelTimer = nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// loop runs the new claim lifecycle until normal release or a deliberate
// abnormal ending. It is the only coroutine issuing timers or activities.
func (w *claimHeadRun) loop(ctx workflow.Context) (Claim, error) {
	var timer workflow.Future
	var timerAt time.Time
	var cancelTimer workflow.CancelFunc
	defer func() {
		if cancelTimer != nil {
			cancelTimer()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return w.state.binding, err
		}
		now := workflow.Now(ctx)
		if !w.state.attached {
			deadline := w.startedAt.Add(ClaimAttachDeadline)
			if !now.Before(deadline) {
				return w.state.binding, fmt.Errorf(
					"claim head workflow %s was not attached within %s; the head slot is left for poisoning",
					w.workflowID, ClaimAttachDeadline)
			}
			if err := w.wait(ctx, &timer, &timerAt, &cancelTimer, deadline); err != nil {
				return w.state.binding, err
			}
			continue
		}

		if !w.deadlineGated {
			workflow.GetVersion(ctx, ClaimHeadDeadlineChange, workflow.DefaultVersion, 1)
			w.deadlineGated = true
		}
		ttlAt := w.state.attachedAt.Add(w.state.ttl)
		internalDeadline := ttlAt.Add(w.state.grace)
		if !now.Before(ttlAt) {
			w.state.sealing = true
		}

		if len(w.state.pending) > 0 {
			if !now.Before(internalDeadline) {
				return w.state.binding, fmt.Errorf(
					"claim head workflow %s still had %d unresolved start attempts at its internal deadline; the head slot is left for poisoning",
					w.workflowID, len(w.state.pending))
			}
			// Before TTL the seal at TTL is the next tick; at/after TTL the
			// internal deadline bounds how long unresolved attempts hold the
			// claim.
			wakeAt := ttlAt
			if !now.Before(ttlAt) {
				wakeAt = internalDeadline
			}
			if err := w.wait(ctx, &timer, &timerAt, &cancelTimer, wakeAt); err != nil {
				return w.state.binding, err
			}
			continue
		}
		if now.Before(ttlAt) {
			if err := w.wait(ctx, &timer, &timerAt, &cancelTimer, ttlAt); err != nil {
				return w.state.binding, err
			}
			continue
		}

		// TTL reached, sealed, and no unresolved start remains: release our
		// own slot before returning. Release is the only slot remover; a
		// reset execution's different RunID makes it a no-op and leaves the
		// slot for poisoning.
		if !w.releaseGated {
			workflow.GetVersion(ctx, ClaimHeadReleaseChange, workflow.DefaultVersion, 1)
			w.releaseGated = true
		}
		if rel := w.in.HeadRelease; rel != nil {
			actCtx := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
				StartToCloseTimeout:    claimHeadReleaseStartToClose,
				ScheduleToCloseTimeout: claimHeadReleaseScheduleToClose,
				RetryPolicy: &temporal.RetryPolicy{
					InitialInterval:    claimHeadReleaseInitialInterval,
					BackoffCoefficient: claimHeadReleaseBackoffCoefficient,
					MaximumInterval:    claimHeadReleaseMaximumInterval,
				},
			})
			if err := workflow.ExecuteLocalActivity(actCtx, ClaimHeadReleaseActivity, *rel).Get(ctx, nil); err != nil {
				return w.state.binding, err
			}
		}
		return w.state.binding, nil
	}
}
