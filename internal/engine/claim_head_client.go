package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// ErrClaimNotFound reports a claim head workflow/execution that the cluster
// does not know. It is returned by DescribeClaimHead; ClaimHeadLife maps it
// to ErrClaimLifeUnreadable.
var ErrClaimNotFound = errors.New("engine: idempotency claim not found")

// ClaimDescription is what DescribeClaimHead reads: the execution's status,
// start time, first run id and reset evidence. Reset is true when the cluster
// reports LastResetTime or when FirstRunID differs from the execution.
type ClaimDescription struct {
	WorkflowID    string                          `json:"workflow_id"`
	Execution     string                          `json:"execution"`
	Status        enumspb.WorkflowExecutionStatus `json:"status"`
	StartTime     time.Time                       `json:"start_time"`
	FirstRunID    string                          `json:"first_run_id,omitempty"`
	LastResetTime *time.Time                      `json:"last_reset_time,omitempty"`
	Reset         bool                            `json:"reset,omitempty"`
}

// ClaimLife is a claim's lifecycle state and derived timings.
//
// The query returns the state fields only (Attached, AttachedAt, TTL,
// ClaimGrace, Started, PendingStarts, PendingCount, Sealing); ClaimedAt,
// EarliestFree, FreeBy and Reset are derived by ClaimHeadLife and carry no
// query payload. ClaimedAt is AttachedAt, EarliestFree is AttachedAt+TTL and
// FreeBy is AttachedAt+TTL+ClaimGrace when attached and not sealing; all are
// zero when unattached or sealing, so no answer promises a free-by while the
// claim is held or releasing.
type ClaimLife struct {
	Attached      bool          `json:"attached"`
	AttachedAt    *time.Time    `json:"attached_at"`
	TTL           time.Duration `json:"ttl"`
	ClaimGrace    time.Duration `json:"claim_grace"`
	Started       bool          `json:"started"`
	PendingStarts []string      `json:"pending_starts"`
	PendingCount  int           `json:"pending_count"`
	Sealing       bool          `json:"sealing"`
	Reset         bool          `json:"reset,omitempty"`
	ClaimedAt     time.Time     `json:"-"`
	EarliestFree  time.Time     `json:"-"`
	FreeBy        time.Time     `json:"-"`
}

// normalizeClaimInput fills a claim start input's defaults: TTL and the
// pinned claimGrace. New head claims also carry the protocol token.
func (t *TemporalIdempotency) normalizeClaimInput(in ClaimWorkflowInput) ClaimWorkflowInput {
	if in.TTL <= 0 {
		in.TTL = t.ttl
	}
	if in.TTL <= 0 {
		in.TTL = DefaultClaimTTL
	}
	if in.ClaimGrace <= 0 {
		in.ClaimGrace = claimGrace
	}
	if in.Protocol == "" && !in.LeaseOnly {
		in.Protocol = ClaimHeadProtocol
	}
	return in
}

// StartClaimHead starts one new-protocol claim execution at workflowID (the
// caller's ClaimHeadWorkflowID(headDigest, slot, token)) and binds candidate
// with the claim update in one UpdateWithStart round trip.
//
// A duplicate running or previously used workflow id is refused: the start
// uses WorkflowIDConflictPolicy FAIL and WorkflowIDReusePolicy REJECT_DUPLICATE
// and carries WorkflowExecutionTimeout 0 (no execution timeout) and no
// RetryPolicy. It returns the started execution RunID and the winning binding
// with Execution filled from the update handle.
func (t *TemporalIdempotency) StartClaimHead(
	ctx context.Context,
	workflowID string,
	in ClaimWorkflowInput,
	candidate Claim,
) (execution string, binding Claim, err error) {
	if workflowID == "" || candidate.RunID == "" {
		return "", Claim{}, ErrInvalidClaim
	}
	in = t.normalizeClaimInput(in)
	start := t.client.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                t.queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, ClaimHeadWorkflowType, in)
	handle, err := t.client.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions: client.UpdateWorkflowOptions{
			UpdateName:   ClaimUpdateName,
			Args:         []any{ClaimRequest{Candidate: candidate}},
			WaitForStage: client.WorkflowUpdateStageCompleted,
		},
	})
	if err != nil {
		return "", Claim{}, fmt.Errorf("start idempotency claim at %s: %w", workflowID, err)
	}
	if err := handle.Get(ctx, &binding); err != nil {
		return "", Claim{}, fmt.Errorf("read idempotency claim at %s: %w", workflowID, err)
	}
	if binding.RunID == "" {
		return "", Claim{}, fmt.Errorf("idempotency claim at %s named no run", workflowID)
	}
	execution = handle.RunID()
	binding.Execution = execution
	return execution, binding, nil
}

// DescribeClaimHead describes workflowID's exact execution, or its newest
// execution when execution is empty. A missing workflow/execution is
// ErrClaimNotFound; other cluster errors are wrapped.
func (t *TemporalIdempotency) DescribeClaimHead(
	ctx context.Context,
	workflowID, execution string,
) (ClaimDescription, error) {
	resp, err := t.client.DescribeWorkflowExecution(ctx, workflowID, execution)
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return ClaimDescription{}, ErrClaimNotFound
		}
		return ClaimDescription{}, fmt.Errorf("describe idempotency claim at %s: %w", workflowID, err)
	}
	desc := ClaimDescription{WorkflowID: workflowID}
	if resp == nil {
		return desc, nil
	}
	info := resp.GetWorkflowExecutionInfo()
	desc.Execution = info.GetExecution().GetRunId()
	if desc.Execution == "" {
		// An exact describe names its own run id; leave it empty so
		// ClaimHeadLife reports the unreadable life rather than guessing.
		return desc, nil
	}
	desc.Status = info.GetStatus()
	if st := info.GetStartTime(); st != nil {
		desc.StartTime = st.AsTime()
	}
	desc.FirstRunID = info.GetFirstRunId()
	if ext := resp.GetWorkflowExtendedInfo(); ext != nil && ext.GetLastResetTime() != nil {
		resetAt := ext.GetLastResetTime().AsTime()
		desc.LastResetTime = &resetAt
	}
	desc.Reset = desc.LastResetTime != nil ||
		(desc.FirstRunID != "" && desc.FirstRunID != desc.Execution)
	return desc, nil
}

// QueryClaimBinding queries workflowID's exact execution for its binding and
// decodes it. Execution is filled with the queried execution. A binding that
// does not decode is ErrClaimUndecodable.
func (t *TemporalIdempotency) QueryClaimBinding(
	ctx context.Context,
	workflowID, execution string,
) (Claim, error) {
	value, err := t.client.QueryWorkflow(ctx, workflowID, execution, ClaimQueryName)
	if err != nil {
		return Claim{}, fmt.Errorf("query idempotency claim at %s: %w", workflowID, err)
	}
	if value == nil {
		return Claim{}, fmt.Errorf("%w: query idempotency claim at %s returned no value", ErrClaimUndecodable, workflowID)
	}
	var binding Claim
	if err := value.Get(&binding); err != nil {
		return Claim{}, fmt.Errorf("%w: decode idempotency claim at %s: %w", ErrClaimUndecodable, workflowID, err)
	}
	if execution != "" {
		binding.Execution = execution
	}
	return binding, nil
}

// QueryClaimLife queries workflowID's exact execution for its claim_life
// state. A query failure or decode failure wraps ErrClaimLifeUnreadable; the
// derived times are zero until ClaimHeadLife computes them.
func (t *TemporalIdempotency) QueryClaimLife(
	ctx context.Context,
	workflowID, execution string,
) (ClaimLife, error) {
	value, err := t.client.QueryWorkflow(ctx, workflowID, execution, ClaimLifeQueryName)
	if err != nil {
		return ClaimLife{}, fmt.Errorf("%w: query idempotency claim life at %s: %w", ErrClaimLifeUnreadable, workflowID, err)
	}
	if value == nil {
		return ClaimLife{}, fmt.Errorf("%w: query idempotency claim life at %s returned no value", ErrClaimLifeUnreadable, workflowID)
	}
	var life ClaimLife
	if err := value.Get(&life); err != nil {
		return ClaimLife{}, fmt.Errorf("%w: decode idempotency claim life at %s: %w", ErrClaimLifeUnreadable, workflowID, err)
	}
	normalizeClaimLife(&life)
	return life, nil
}

func normalizeClaimLife(life *ClaimLife) {
	if life.TTL <= 0 {
		life.TTL = DefaultClaimTTL
	}
	if life.ClaimGrace <= 0 {
		life.ClaimGrace = claimGrace
	}
	if life.PendingStarts == nil {
		life.PendingStarts = []string{}
	}
	sort.Strings(life.PendingStarts)
	life.PendingCount = len(life.PendingStarts)
}

// AttachClaimHead sends Attach(token, execution) to workflowID's exact claim
// execution. The update is targeted at execution and waits for Completed.
func (t *TemporalIdempotency) AttachClaimHead(
	ctx context.Context,
	workflowID, execution, token string,
) error {
	req := ClaimAttachRequest{Token: token, Execution: execution}
	handle, err := t.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		RunID:        execution,
		UpdateName:   ClaimAttachUpdateName,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("attach idempotency claim at %s/%s: %w", workflowID, execution, err)
	}
	if err := handle.Get(ctx, nil); err != nil {
		return fmt.Errorf("attach idempotency claim at %s/%s: %w", workflowID, execution, err)
	}
	return nil
}

// AdmitClaimStart asks workflowID's exact claim execution to admit one
// per-attempt start token for runID. A refusal is reported in the result's
// Outcome/Reason with a nil error; only a transport/update failure is an error.
func (t *TemporalIdempotency) AdmitClaimStart(
	ctx context.Context,
	workflowID, execution, runID, attemptToken string,
) (AdmitStartResult, error) {
	req := ClaimAdmitStartRequest{RunID: runID, AttemptToken: attemptToken}
	handle, err := t.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		RunID:        execution,
		UpdateName:   ClaimAdmitStartUpdateName,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return AdmitStartResult{}, fmt.Errorf("admit idempotency claim start at %s/%s: %w", workflowID, execution, err)
	}
	var result AdmitStartResult
	if err := handle.Get(ctx, &result); err != nil {
		return AdmitStartResult{}, fmt.Errorf("admit idempotency claim start at %s/%s: %w", workflowID, execution, err)
	}
	return result, nil
}

// ConfirmClaimStarted records that runID started in workflowID's exact claim
// execution, setting Started and clearing pending attempts.
func (t *TemporalIdempotency) ConfirmClaimStarted(
	ctx context.Context,
	workflowID, execution, runID string,
) error {
	req := ClaimConfirmStartedRequest{RunID: runID}
	handle, err := t.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		RunID:        execution,
		UpdateName:   ClaimConfirmStartedUpdateName,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("confirm idempotency claim started at %s/%s: %w", workflowID, execution, err)
	}
	if err := handle.Get(ctx, nil); err != nil {
		return fmt.Errorf("confirm idempotency claim started at %s/%s: %w", workflowID, execution, err)
	}
	return nil
}

// RefuseClaimStart removes exactly attemptToken from workflowID's exact claim
// execution, for a definite start refusal. A repeated call is a no-op.
func (t *TemporalIdempotency) RefuseClaimStart(
	ctx context.Context,
	workflowID, execution, runID, attemptToken string,
) error {
	req := ClaimRefuseStartRequest{RunID: runID, AttemptToken: attemptToken}
	handle, err := t.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		RunID:        execution,
		UpdateName:   ClaimRefuseStartUpdateName,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("refuse idempotency claim start at %s/%s: %w", workflowID, execution, err)
	}
	if err := handle.Get(ctx, nil); err != nil {
		return fmt.Errorf("refuse idempotency claim start at %s/%s: %w", workflowID, execution, err)
	}
	return nil
}

// RebindClaimHead moves workflowID's exact claim execution binding from
// supersedes to next. The returned binding must name next or the call fails;
// the update is targeted at execution. The API coordinates the head record
// around this call (rebind_pending -> Rebind -> synced).
func (t *TemporalIdempotency) RebindClaimHead(
	ctx context.Context,
	workflowID, execution string,
	next Claim,
	supersedes string,
) error {
	req := ClaimRequest{Candidate: next, Supersedes: supersedes}
	handle, err := t.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		RunID:        execution,
		UpdateName:   ClaimRebindUpdateName,
		Args:         []any{req},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("rebind idempotency claim at %s/%s: %w", workflowID, execution, err)
	}
	var winner Claim
	if err := handle.Get(ctx, &winner); err != nil {
		return fmt.Errorf("rebind idempotency claim at %s/%s: %w", workflowID, execution, err)
	}
	if winner.RunID != next.RunID {
		return fmt.Errorf("rebind idempotency claim to run %s: the claim names run %s",
			next.RunID, winner.RunID)
	}
	return nil
}

// AbandonClaimHead best-effort terminates an unattached claim execution the
// API created before its head CAS lost or its caller errored. Callers ignore
// its error: the unattached execution also exits at its attachment deadline,
// and either way it has no head slot and can start no run. The caller passes
// the claim's exact workflow id and execution so a newer execution is never
// targeted; an empty execution targets the token workflow id's latest, which
// is the only execution that unique id has.
func (t *TemporalIdempotency) AbandonClaimHead(ctx context.Context, workflowID, execution string) error {
	if err := t.client.TerminateWorkflow(ctx, workflowID, execution, "abandon unattached claim head"); err != nil {
		return fmt.Errorf("abandon idempotency claim at %s/%s: %w", workflowID, execution, err)
	}
	return nil
}

// ClaimHeadLife reads one claim execution's life: its exact description
// (status and reset evidence), its deterministic claim_life Query state and
// the derived instants. The execution must be named and running:
//
//   - empty execution, not found, empty described execution -> ErrClaimLifeUnreadable
//   - non-running status -> ErrClaimEnded
//   - reset (LastResetTime or FirstRunID mismatch) -> ErrClaimReset with the
//     life read so far when available
//   - query failure/decode failure -> ErrClaimLifeUnreadable, never guessed
//
// When attached and not sealing, ClaimedAt is AttachedAt (the deterministic
// workflow time of Attach), EarliestFree is AttachedAt+TTL and FreeBy is
// AttachedAt+TTL+ClaimGrace. When unattached or sealing all three are zero:
// no free-by timestamp is promised while the claim is held or releasing.
func (t *TemporalIdempotency) ClaimHeadLife(
	ctx context.Context,
	workflowID, execution string,
) (ClaimLife, error) {
	if execution == "" {
		return ClaimLife{}, fmt.Errorf("%w: no claim execution named for %s", ErrClaimLifeUnreadable, workflowID)
	}
	desc, err := t.DescribeClaimHead(ctx, workflowID, execution)
	if err != nil {
		if errors.Is(err, ErrClaimNotFound) {
			return ClaimLife{}, fmt.Errorf("%w: claim at %s/%s not found", ErrClaimLifeUnreadable, workflowID, execution)
		}
		return ClaimLife{}, err
	}
	if desc.Execution == "" {
		return ClaimLife{}, fmt.Errorf("%w: claim at %s has no execution", ErrClaimLifeUnreadable, workflowID)
	}
	if desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return ClaimLife{}, ErrClaimEnded
	}
	life, qerr := t.QueryClaimLife(ctx, workflowID, execution)
	if desc.Reset {
		life.Reset = true
		if qerr == nil {
			computeClaimLifeTimes(&life)
		}
		return life, fmt.Errorf("%w: claim at %s", ErrClaimReset, workflowID)
	}
	if qerr != nil {
		return ClaimLife{}, qerr
	}
	life.Reset = false
	computeClaimLifeTimes(&life)
	return life, nil
}

func computeClaimLifeTimes(life *ClaimLife) {
	if !life.Attached || life.AttachedAt == nil || life.AttachedAt.IsZero() || life.Sealing {
		life.ClaimedAt = time.Time{}
		life.EarliestFree = time.Time{}
		life.FreeBy = time.Time{}
		return
	}
	at := *life.AttachedAt
	life.ClaimedAt = at
	life.EarliestFree = at.Add(life.TTL)
	life.FreeBy = at.Add(life.TTL + life.ClaimGrace)
}
