package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/orkstack/orkstack/internal/task"
)

// claimGrace is how much longer than its TTL a claim execution may live before
// the server closes it. The workflow body owns the lifetime; this bound only
// catches a claim no worker ever picked up, so it never becomes an execution
// that outlives the fleet that created it.
//
// It is also part of how ClaimLifeOf derives a claim's earliest free instant
// and free-by bound from the execution timeout the cluster recorded when the
// claim started (timeout − claimGrace is the TTL it sleeps). A claim already
// running was started with this value, so changing it would misread claims
// alive at the change: a change needs a gate of its own. TestClaimGrace_IsFixed
// pins it.
const claimGrace = 5 * time.Minute

// ClaimKeyLife is how long a claim made with ttl can hold its key: its TTL,
// or DefaultClaimTTL for a non-positive one, plus the grace. The cluster
// keeps a finished run at least this long
// (archive.RetentionController.WithKeyLife).
//
// It was named ClaimLife before the ClaimLife lifecycle struct took that
// name; cmd/ork's backstop-life calculation calls it.
func ClaimKeyLife(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	return ttl + claimGrace
}

// claimClient is the slice of client.Client the claimer uses. Narrowing it
// keeps the start options testable without a cluster — the options are the
// whole mechanism, so they are what a test has to be able to read.
type claimClient interface {
	NewWithStartWorkflowOperation(
		options client.StartWorkflowOptions,
		workflow any,
		args ...any,
	) client.WithStartWorkflowOperation
	UpdateWithStartWorkflow(
		ctx context.Context,
		options client.UpdateWithStartWorkflowOptions,
	) (client.WorkflowUpdateHandle, error)
	UpdateWorkflow(
		ctx context.Context,
		options client.UpdateWorkflowOptions,
	) (client.WorkflowUpdateHandle, error)
	DescribeWorkflowExecution(
		ctx context.Context,
		workflowID, runID string,
	) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	QueryWorkflow(
		ctx context.Context,
		workflowID, runID, queryType string,
		args ...any,
	) (converter.EncodedValue, error)
	TerminateWorkflow(
		ctx context.Context,
		workflowID, runID, reason string,
		details ...any,
	) error
}

// LookupBound is the most a submission spends asking what its key names
// before it mints anything (workload-identity.md §3.1 rule 1). The lookup
// only saves work; the claim decides, so a slow cluster costs this once.
const LookupBound = 3 * time.Second

// ErrClaimEnded reports a key whose claim execution has ended or never
// existed: the key names nothing now.
var ErrClaimEnded = errors.New("the idempotency claim has ended")

// ErrClaimUndecodable reports a claim binding that did not decode. It is
// corruption or version skew, never a transient read, so the API answers it
// Internal rather than as a wait.
var ErrClaimUndecodable = errors.New("engine: an idempotency claim does not decode")

// ClaimLifeUnreadableCode is the reason code a claim whose life cannot be read
// answers with (docs/REASONS.md). It is Internal: a claim with neither a
// recorded expiration nor a recorded execution timeout cannot say when it
// frees its key, and no past instant is substituted for it.
const ClaimLifeUnreadableCode = "CLAIM_LIFE_UNREADABLE"

// ClaimResetCode is the reason code a claim execution the cluster's reset
// tooling created answers with. Such an execution's start time need not be
// the start of its sleep timer, so its life cannot be read from the clock.
const ClaimResetCode = "CLAIM_RESET"

// ErrClaimLifeUnreadable reports a claim whose life the cluster did not
// record, or a life read asked for with no execution named.
var ErrClaimLifeUnreadable = errors.New("engine: the idempotency claim's life could not be read")

// ErrClaimReset reports a claim execution reset with the cluster's tooling:
// its start time need not be its sleep timer's start. ClaimLifeOf returns the
// timings it read beside this error so an answer can say when the key is free.
var ErrClaimReset = errors.New("engine: the idempotency claim was reset by hand")

// TemporalIdempotency makes Temporal the authority on which run an idempotency
// key names. It is the production implementation of the API's claimer seam.
//
// The mechanism is update-with-start against IdempotencyClaimWorkflow, whose
// id is derived from the key:
//
//   - WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING joins the execution that already
//     holds the key instead of starting a second one, and is required by
//     UpdateWithStartWorkflow (v1.50.0 client/client.go:1601-1612);
//   - the update in the same request reads back the winner.
//
// It is the only GA call in SDK v1.50 that both creates-or-joins an execution
// and returns application state in one round trip, so the decision of who wins
// is taken once, by the server, and never by a replica. The documented
// fallback — start with USE_EXISTING, then QueryWorkflow for the winner — needs
// two round trips with a gap in between, and atomicity in one call is the point.
//
// Both replicas of a race issue this call; the server serializes them onto one
// execution and both are told the same run id.
type TemporalIdempotency struct {
	client claimClient
	queue  string
	ttl    time.Duration
}

// NewTemporalIdempotency returns a claimer that hosts claims on queue, which
// must be a queue the engine's own workflow worker polls: a claim is engine
// state and no Orker should ever see it. An empty queue means
// task.DefaultQueue; a non-positive ttl means DefaultClaimTTL.
func NewTemporalIdempotency(c client.Client, queue string, ttl time.Duration) *TemporalIdempotency {
	if queue == "" {
		queue = task.DefaultQueue
	}
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	return &TemporalIdempotency{client: c, queue: queue, ttl: ttl}
}

// Claim binds key to candidate, or reports the binding that already holds it.
// It uses the lease-only mode of ClaimHeadWorkflow at the fixed
// ClaimWorkflowID(key), preserving the existing IdempotencyClaimer contract
// while the API moves to the per-token claim head path. Whether candidate won
// is judged by the run id in the answer and nothing else: a v0.3.0 worker
// answering for the claim drops the fingerprint.
//
// Asking again with the same candidate after an error is safe: a candidate
// that already won is told itself (see update).
func (t *TemporalIdempotency) Claim(ctx context.Context, key string, candidate Claim) (Claim, error) {
	return t.update(ctx, key, ClaimRequest{Candidate: candidate})
}

// Lookup reads what key names without claiming it, in at most LookupBound.
// No claim execution, or one that is not running, is no binding (bound
// false): a claim that has ended has freed its key, and a closed execution
// would still answer a query with its old winner. Any error is "no answer",
// never "unbound"; the caller goes on to the claim, which decides.
func (t *TemporalIdempotency) Lookup(ctx context.Context, key string) (Claim, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, LookupBound)
	defer cancel()
	claimID := ClaimWorkflowID(key)
	resp, err := t.describeAt(ctx, claimID, "")
	if errors.Is(err, ErrClaimEnded) {
		return Claim{}, false, nil
	}
	if err != nil {
		return Claim{}, false, err
	}
	info := resp.GetWorkflowExecutionInfo()
	if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return Claim{}, false, nil
	}
	execution := info.GetExecution().GetRunId()
	if execution == "" {
		return Claim{}, false, fmt.Errorf("%w: claim at %s named no execution", ErrClaimLifeUnreadable, claimID)
	}
	value, err := t.client.QueryWorkflow(ctx, claimID, execution, ClaimQueryName)
	if err != nil {
		return Claim{}, false, fmt.Errorf("query idempotency claim at %s: %w", claimID, err)
	}
	var binding Claim
	if err := value.Get(&binding); err != nil {
		return Claim{}, false, fmt.Errorf("%w: decode idempotency claim at %s: %w", ErrClaimUndecodable, claimID, err)
	}
	binding.Execution = execution
	return binding, binding.RunID != "", nil
}

// ClaimedAt is when key's named running claim execution was made, as the
// cluster recorded it. An empty execution, or a claim that is not running, is
// ErrClaimEnded or ErrClaimLifeUnreadable: "" would describe the key's newest
// execution, not the one the caller's binding came from.
func (t *TemporalIdempotency) ClaimedAt(ctx context.Context, key, execution string) (time.Time, error) {
	claimID := ClaimWorkflowID(key)
	if execution == "" {
		return time.Time{}, fmt.Errorf("%w: no claim execution named for %s", ErrClaimLifeUnreadable, claimID)
	}
	resp, err := t.describeAt(ctx, claimID, execution)
	if err != nil {
		return time.Time{}, err
	}
	info := resp.GetWorkflowExecutionInfo()
	if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return time.Time{}, ErrClaimEnded
	}
	if info.GetStartTime() == nil {
		return time.Time{}, fmt.Errorf("%w: claim at %s has no start time", ErrClaimLifeUnreadable, claimID)
	}
	return info.GetStartTime().AsTime(), nil
}

// ClaimLifeOf reports the life of the key's named claim execution: when it
// started, the earliest instant its key can be free, and the latest instant
// the cluster keeps it open. It describes that exact execution, never the
// key's newest one. Any status but running is ErrClaimEnded; an execution a
// cluster reset made, or one with no recorded life, is an explicit error.
//
// Deprecated: legacy compatibility for the fixed-key lease claim; new
// protocol code reads ClaimHeadLife with the exact claim workflow id and
// execution, anchored to AttachedAt and the pinned claimGrace.
func (t *TemporalIdempotency) ClaimLifeOf(ctx context.Context, key, execution string) (claimedAt, earliestFree, freeBy time.Time, err error) {
	claimID := ClaimWorkflowID(key)
	if execution == "" {
		return time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: no claim execution named for %s", ErrClaimLifeUnreadable, claimID)
	}
	resp, err := t.describeAt(ctx, claimID, execution)
	if err != nil {
		return time.Time{}, time.Time{}, time.Time{}, err
	}
	info := resp.GetWorkflowExecutionInfo()
	if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return time.Time{}, time.Time{}, time.Time{}, ErrClaimEnded
	}
	if info.GetStartTime() == nil {
		return time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: claim at %s has no start time", ErrClaimLifeUnreadable, claimID)
	}
	claimedAt = info.GetStartTime().AsTime()
	var timeout time.Duration
	if d := resp.GetExecutionConfig().GetWorkflowExecutionTimeout(); d != nil {
		timeout = d.AsDuration()
	}
	expiration := resp.GetWorkflowExtendedInfo().GetExecutionExpirationTime()
	switch {
	case timeout > 0:
		earliestFree = claimedAt.Add(timeout - claimGrace)
		freeBy = claimedAt.Add(timeout)
		if expiration != nil && expiration.IsValid() {
			freeBy = expiration.AsTime()
		}
	case expiration != nil && expiration.IsValid():
		freeBy = expiration.AsTime()
		earliestFree = freeBy.Add(-claimGrace)
	default:
		return time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: claim at %s has no expiration or execution timeout", ErrClaimLifeUnreadable, claimID)
	}
	ownRun := info.GetExecution().GetRunId()
	if ownRun == "" {
		ownRun = execution
	}
	// LastResetTime is set only for a reset execution; FirstRunId differs
	// from the execution's own run id only after a reset, and is kept as the
	// fallback for a server too old to set LastResetTime. AutoResetPoints
	// exists on every claim, and OriginalStartTime on every execution, so
	// neither says a reset.
	if resp.GetWorkflowExtendedInfo().GetLastResetTime() != nil ||
		(info.GetFirstRunId() != "" && info.GetFirstRunId() != ownRun) {
		return claimedAt, earliestFree, freeBy, fmt.Errorf("%w: claim at %s", ErrClaimReset, claimID)
	}
	return claimedAt, earliestFree, freeBy, nil
}

// describeAt describes one claim execution: the newest under claimID when
// execution is "", else that exact execution. The cluster answering that it
// holds none is ErrClaimEnded; any other error is returned as it is.
func (t *TemporalIdempotency) describeAt(ctx context.Context, claimID, execution string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	resp, err := t.client.DescribeWorkflowExecution(ctx, claimID, execution)
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, ErrClaimEnded
		}
		return nil, fmt.Errorf("describe idempotency claim at %s: %w", claimID, err)
	}
	return resp, nil
}

// Rebind moves key from a run id Temporal refused (ErrRunIDTaken) onto the
// fresh one its holder started under. It is not a release: the key is bound
// throughout, first to the discarded id and then to the real one, so no
// concurrent submission can slip between the two and start a second run.
//
// Deprecated: legacy compatibility for the lease-only fixed-key claim. New
// protocol callers coordinate the head record and call RebindClaimHead on
// the exact claim execution.
func (t *TemporalIdempotency) Rebind(
	ctx context.Context,
	key string,
	next Claim,
	supersedes string,
) error {
	winner, err := t.update(ctx, key, ClaimRequest{Candidate: next, Supersedes: supersedes})
	if err != nil {
		return err
	}
	if winner.RunID != next.RunID {
		return fmt.Errorf("rebind idempotency key to run %s: the key names run %s",
			next.RunID, winner.RunID)
	}
	return nil
}

// update issues one update-with-start and returns the binding it reports.
//
// Retrying it is safe and needs no request id of its own: a candidate that
// already won is told itself, and one that lost is told the winner, so a
// resent request cannot produce a second binding.
func (t *TemporalIdempotency) update(
	ctx context.Context,
	key string,
	request ClaimRequest,
) (Claim, error) {
	claimID := ClaimWorkflowID(key)
	start := t.client.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
		ID:        claimID,
		TaskQueue: t.queue,
		// Join the execution holding the key rather than starting a rival.
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		// Deliberately not RunWorkflow's REJECT_DUPLICATE (temporal.go): a run
		// id is single-use for all time, but a lease must be reusable once its
		// finite claim has expired, and a closed claim's id is exactly that
		// case. A frozen legacy execution at this id has no worker polling its
		// type, so a start or update against it fails closed until its finite
		// timeout closes; this release never attaches to the legacy type.
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		WorkflowExecutionTimeout: t.ttl + claimGrace,
	}, ClaimHeadWorkflowType, ClaimWorkflowInput{
		Key:        key,
		TTL:        t.ttl,
		ClaimGrace: claimGrace,
		LeaseOnly:  true,
		Protocol:   ClaimHeadProtocol,
	})

	handle, err := t.client.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions: client.UpdateWorkflowOptions{
			UpdateName: ClaimUpdateName,
			Args:       []any{request},
			// Completed, not Accepted: an accepted update has not run the
			// handler yet, so there is no winner to read.
			WaitForStage: client.WorkflowUpdateStageCompleted,
		},
	})
	if err != nil {
		return Claim{}, fmt.Errorf("claim idempotency key at %s: %w", claimID, err)
	}
	var winner Claim
	if err := handle.Get(ctx, &winner); err != nil {
		return Claim{}, fmt.Errorf("read idempotency claim at %s: %w", claimID, err)
	}
	if winner.RunID == "" {
		return Claim{}, fmt.Errorf("idempotency claim at %s named no run", claimID)
	}
	winner.Execution = handle.RunID()
	return winner, nil
}
