package api

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// IdempotencyClaimer is the API's seam to the per-execution claim workflow
// (engine.ClaimHeadWorkflow). The claim head record itself lives in object
// storage (artifacts.ClaimHeadStore) and is coordinated by the API; this seam
// starts a new claim execution, inspects one, sends Attach / AdmitStart /
// ConfirmStarted / RefuseStart / Rebind / Abandon updates, and reads its
// binding and lifecycle queries.
//
// The decision cannot live in the API process: two engine replicas behind one
// address hold two of everything, so the head CAS and the per-token claim
// execution are shared through the cluster and object storage. `ork` wires
// engine.TemporalIdempotency; nil substitutes an in-memory test double.
type IdempotencyClaimer interface {
	// StartClaimHead starts one new-protocol claim execution at workflowID,
	// binding candidate, and returns the execution RunID and the binding.
	StartClaimHead(ctx context.Context, workflowID string, in engine.ClaimWorkflowInput, candidate engine.Claim) (execution string, binding engine.Claim, err error)

	// DescribeClaimHead describes workflowID's exact execution, or its newest
	// when execution is empty. A missing execution is engine.ErrClaimNotFound.
	DescribeClaimHead(ctx context.Context, workflowID, execution string) (engine.ClaimDescription, error)

	// QueryClaimBinding reads the claim execution's bound candidate snapshot.
	QueryClaimBinding(ctx context.Context, workflowID, execution string) (engine.Claim, error)

	// QueryClaimLife reads the deterministic lifecycle state of an exact
	// claim execution.
	QueryClaimLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error)

	// AttachClaimHead sends Attach(token, execution) to the exact execution.
	AttachClaimHead(ctx context.Context, workflowID, execution, token string) error

	// AdmitClaimStart asks the exact execution to admit one per-attempt start
	// token for runID. A refusal is reported in the result with a nil error.
	AdmitClaimStart(ctx context.Context, workflowID, execution, runID, attemptToken string) (engine.AdmitStartResult, error)

	// ConfirmClaimStarted records that runID started and clears pending
	// attempt tokens; it is idempotent, including while sealing.
	ConfirmClaimStarted(ctx context.Context, workflowID, execution, runID string) error

	// RefuseClaimStart removes exactly attemptToken from the pending set.
	RefuseClaimStart(ctx context.Context, workflowID, execution, runID, attemptToken string) error

	// RebindClaimHead moves the exact claim execution's binding from
	// supersedes to next.
	RebindClaimHead(ctx context.Context, workflowID, execution string, next engine.Claim, supersedes string) error

	// AbandonClaimHead best-effort terminates an unattached claim execution
	// created before its head CAS lost or its caller errored.
	AbandonClaimHead(ctx context.Context, workflowID, execution string) error

	// ClaimHeadLife reads an exact running claim execution's description and
	// life, deriving AttachedAt-anchored free times and returning ErrClaimReset
	// with the life read so far when reset.
	ClaimHeadLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error)
}

// The production claimer has to satisfy the seam here, not only where `ork`
// wires it, so a signature drifting apart from this interface is a compile
// error in the package that defines the contract.
var _ IdempotencyClaimer = (*engine.TemporalIdempotency)(nil)

// inMemoryClaimer is the process-local claim workflow double, and the default
// when nothing is wired. It models one ClaimHeadWorkflow execution per
// workflow id with the same visible lifecycle the engine implements: starts
// unattached with a bounded attachment deadline, anchors TTL to AttachedAt,
// admits per-attempt start tokens (max 32), seals at TTL, and refuses
// AdmitStart/Rebind once sealed or past TTL. The head record itself is still
// the Service's artifacts.ClaimHeadStore CAS object.
//
// It is correct for exactly one engine process, which makes it right for unit
// tests and wrong for production — `cmd/ork` always wires the Temporal
// claimer. It is a named seam so the single-process behaviour it provides is
// a deliberate test double rather than a fallback something could silently
// degrade to.
type inMemoryClaimer struct {
	mu    sync.Mutex
	now   func() time.Time
	seq   int
	execs map[string]*memoryClaimExec
}

type memoryClaimExec struct {
	workflowID string
	execution  string
	token      string
	binding    engine.Claim
	attached   bool
	attachedAt time.Time
	startTime  time.Time
	ttl        time.Duration
	grace      time.Duration
	started    bool
	pending    map[string]struct{}
	sealing    bool
	leaseOnly  bool
	status     enumspb.WorkflowExecutionStatus
	reset      bool
	firstRunID string
	lastReset  *time.Time
	abandoned  bool
}

func newInMemoryClaimer() *inMemoryClaimer {
	return &inMemoryClaimer{
		now:   time.Now,
		execs: map[string]*memoryClaimExec{},
	}
}

func (c *inMemoryClaimer) clock() time.Time {
	if c.now != nil {
		return c.now().UTC()
	}
	return time.Now().UTC()
}

// SetClock wires a Service's clock into the in-memory double so tests with a
// fixed clock see the same instant in both.
func (c *inMemoryClaimer) setClock(now func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
}

func defaultClaimTTLAndGrace(ttl, grace time.Duration) (time.Duration, time.Duration) {
	if ttl <= 0 {
		ttl = engine.DefaultClaimTTL
	}
	if grace <= 0 {
		grace = 5 * time.Minute
	}
	return ttl, grace
}

func (c *inMemoryClaimer) refreshLocked(e *memoryClaimExec, now time.Time) {
	if e.status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || e.leaseOnly {
		return
	}
	if !e.attached {
		if !e.startTime.IsZero() && !now.Before(e.startTime.Add(engine.ClaimAttachDeadline)) {
			e.status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
		}
		return
	}
	if e.attachedAt.IsZero() {
		return
	}
	ttlAt := e.attachedAt.Add(e.ttl)
	if !now.Before(ttlAt) {
		e.sealing = true
	}
	deadline := e.attachedAt.Add(e.ttl + e.grace)
	if !now.Before(deadline) && len(e.pending) > 0 {
		e.status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	}
}

func (c *inMemoryClaimer) exactLocked(workflowID, execution string) (*memoryClaimExec, error) {
	e, ok := c.execs[workflowID]
	if !ok {
		return nil, engine.ErrClaimNotFound
	}
	if execution != "" && e.execution != execution {
		return nil, engine.ErrClaimNotFound
	}
	c.refreshLocked(e, c.clock())
	return e, nil
}

func (c *inMemoryClaimer) StartClaimHead(ctx context.Context, workflowID string, in engine.ClaimWorkflowInput, candidate engine.Claim) (string, engine.Claim, error) {
	if err := ctx.Err(); err != nil {
		return "", engine.Claim{}, err
	}
	if workflowID == "" || candidate.RunID == "" {
		return "", engine.Claim{}, engine.ErrInvalidClaim
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.execs[workflowID]; exists {
		return "", engine.Claim{}, fmt.Errorf("claim workflow %q already exists", workflowID)
	}
	now := c.clock()
	ttl, grace := defaultClaimTTLAndGrace(in.TTL, in.ClaimGrace)
	c.seq++
	e := &memoryClaimExec{
		workflowID: workflowID,
		execution:  fmt.Sprintf("claim-exec-%d", c.seq),
		token:      in.Token,
		binding:    candidate,
		startTime:  now,
		ttl:        ttl,
		grace:      grace,
		pending:    map[string]struct{}{},
		status:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		leaseOnly:  in.LeaseOnly,
	}
	e.binding.Execution = e.execution
	if in.LeaseOnly {
		e.attached = true
		e.attachedAt = now
	}
	c.execs[workflowID] = e
	return e.execution, e.binding, nil
}

func (c *inMemoryClaimer) DescribeClaimHead(ctx context.Context, workflowID, execution string) (engine.ClaimDescription, error) {
	if err := ctx.Err(); err != nil {
		return engine.ClaimDescription{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return engine.ClaimDescription{}, err
	}
	desc := engine.ClaimDescription{
		WorkflowID:    workflowID,
		Execution:     e.execution,
		Status:        e.status,
		StartTime:     e.startTime,
		FirstRunID:    e.firstRunID,
		LastResetTime: e.lastReset,
		Reset:         e.reset || (e.firstRunID != "" && e.firstRunID != e.execution),
	}
	if desc.FirstRunID == "" {
		desc.FirstRunID = e.execution
	}
	return desc, nil
}

func (c *inMemoryClaimer) QueryClaimBinding(ctx context.Context, workflowID, execution string) (engine.Claim, error) {
	if err := ctx.Err(); err != nil {
		return engine.Claim{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return engine.Claim{}, err
	}
	b := e.binding
	b.Execution = e.execution
	return b, nil
}

func (c *inMemoryClaimer) lifeLocked(e *memoryClaimExec) engine.ClaimLife {
	pending := make([]string, 0, len(e.pending))
	for token := range e.pending {
		pending = append(pending, token)
	}
	sort.Strings(pending)
	var attachedAt *time.Time
	if e.attached && !e.attachedAt.IsZero() {
		at := e.attachedAt
		attachedAt = &at
	}
	sealing := e.sealing
	if !sealing && !e.leaseOnly && e.attached && !e.attachedAt.IsZero() && !c.clock().Before(e.attachedAt.Add(e.ttl)) {
		sealing = true
	}
	return engine.ClaimLife{
		Attached:      e.attached,
		AttachedAt:    attachedAt,
		TTL:           e.ttl,
		ClaimGrace:    e.grace,
		Started:       e.started,
		PendingStarts: pending,
		PendingCount:  len(pending),
		Sealing:       sealing,
		Reset:         e.reset,
	}
}

func (c *inMemoryClaimer) QueryClaimLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error) {
	if err := ctx.Err(); err != nil {
		return engine.ClaimLife{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return engine.ClaimLife{}, err
	}
	return c.lifeLocked(e), nil
}

func (c *inMemoryClaimer) ClaimHeadLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error) {
	if execution == "" {
		return engine.ClaimLife{}, fmt.Errorf("%w: no claim execution named for %s", engine.ErrClaimLifeUnreadable, workflowID)
	}
	if err := ctx.Err(); err != nil {
		return engine.ClaimLife{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		if errors.Is(err, engine.ErrClaimNotFound) {
			return engine.ClaimLife{}, fmt.Errorf("%w: claim at %s/%s not found", engine.ErrClaimLifeUnreadable, workflowID, execution)
		}
		return engine.ClaimLife{}, err
	}
	if e.status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return engine.ClaimLife{}, engine.ErrClaimEnded
	}
	life := c.lifeLocked(e)
	life.Reset = e.reset || (e.firstRunID != "" && e.firstRunID != e.execution)
	if life.Attached && life.AttachedAt != nil && !life.AttachedAt.IsZero() && !life.Sealing {
		at := *life.AttachedAt
		life.ClaimedAt = at
		life.EarliestFree = at.Add(life.TTL)
		life.FreeBy = at.Add(life.TTL + life.ClaimGrace)
	}
	if life.Reset {
		return life, fmt.Errorf("%w: claim at %s", engine.ErrClaimReset, workflowID)
	}
	return life, nil
}

func (c *inMemoryClaimer) AttachClaimHead(ctx context.Context, workflowID, execution, token string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return err
	}
	if e.status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return engine.ErrClaimEnded
	}
	now := c.clock()
	if e.attached {
		if e.token != "" && token == e.token && execution == e.execution {
			return nil
		}
		return errors.New("claim attach: execution is already attached to another token or execution")
	}
	if !now.Before(e.startTime.Add(engine.ClaimAttachDeadline)) {
		return errors.New("claim attach: attachment deadline passed")
	}
	if e.token == "" || token == "" || token != e.token {
		return errors.New("claim attach: token does not match the claim start")
	}
	e.attached = true
	e.attachedAt = now
	return nil
}

func (c *inMemoryClaimer) AdmitClaimStart(ctx context.Context, workflowID, execution, runID, attemptToken string) (engine.AdmitStartResult, error) {
	if err := ctx.Err(); err != nil {
		return engine.AdmitStartResult{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return engine.AdmitStartResult{}, err
	}
	now := c.clock()
	if e.status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonSealed}, nil
	}
	res := e.admitResult(now, runID, attemptToken)
	return res, nil
}

func (e *memoryClaimExec) admitResult(now time.Time, runID, attemptToken string) engine.AdmitStartResult {
	if runID == "" || attemptToken == "" {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonInvalid}
	}
	if e.binding.RunID == "" || runID != e.binding.RunID {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonBindingMismatch}
	}
	if !e.attached {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonUnattached}
	}
	if e.sealing {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonSealed}
	}
	if !e.attachedAt.IsZero() && !now.Before(e.attachedAt.Add(e.ttl)) {
		e.sealing = true
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonTTL}
	}
	if e.started {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeStarted}
	}
	if _, ok := e.pending[attemptToken]; ok {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeAdmitted}
	}
	if len(e.pending) >= artifacts.ClaimHeadMaxPendingStarts {
		return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonLimit}
	}
	e.pending[attemptToken] = struct{}{}
	return engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeAdmitted}
}

func (c *inMemoryClaimer) ConfirmClaimStarted(ctx context.Context, workflowID, execution, runID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return err
	}
	if runID == "" || e.binding.RunID == "" || runID != e.binding.RunID {
		return errors.New("confirm started: run does not match the claim binding")
	}
	if !e.attached {
		return errors.New("confirm started: claim is not attached")
	}
	e.started = true
	clear(e.pending)
	return nil
}

func (c *inMemoryClaimer) RefuseClaimStart(ctx context.Context, workflowID, execution, runID, attemptToken string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return err
	}
	if runID == "" || e.binding.RunID == "" || runID != e.binding.RunID {
		return errors.New("refuse start: run does not match the claim binding")
	}
	if attemptToken != "" {
		delete(e.pending, attemptToken)
	}
	return nil
}

func (c *inMemoryClaimer) RebindClaimHead(ctx context.Context, workflowID, execution string, next engine.Claim, supersedes string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, err := c.exactLocked(workflowID, execution)
	if err != nil {
		return err
	}
	if next.RunID == "" {
		return engine.ErrInvalidClaim
	}
	if !e.attached {
		return errors.New("rebind claim: claim is not attached")
	}
	if e.sealing {
		return errors.New("rebind claim: claim is sealed")
	}
	now := c.clock()
	if !e.attachedAt.IsZero() && !now.Before(e.attachedAt.Add(e.ttl)) {
		e.sealing = true
		return errors.New("rebind claim: claim TTL elapsed")
	}
	if supersedes == "" || supersedes != e.binding.RunID {
		return fmt.Errorf("rebind claim: binding names run %q, not %q", e.binding.RunID, supersedes)
	}
	e.binding = next
	e.binding.Execution = e.execution
	e.started = false
	clear(e.pending)
	return nil
}

func (c *inMemoryClaimer) AbandonClaimHead(ctx context.Context, workflowID, execution string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.execs[workflowID]
	if !ok || (execution != "" && e.execution != execution) {
		return nil
	}
	e.status = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	e.abandoned = true
	return nil
}
