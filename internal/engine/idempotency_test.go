package engine_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// recordingClaimClient captures the update-with-start call TemporalIdempotency
// issues. The options are the whole mechanism — they are what makes the server
// rather than a replica decide the winner — so they are what a test has to be
// able to read.
type recordingClaimClient struct {
	client.Client

	startOptions client.StartWorkflowOptions
	workflowType any
	workflowArgs []any
	updateInput  client.UpdateWithStartWorkflowOptions

	winner   engine.Claim
	startErr error
	getErr   error

	// describe and query answer Lookup, ClaimedAt, ClaimHeadLife and the
	// claim-head client methods.
	describe          *workflowservice.DescribeWorkflowExecutionResponse
	describeErr       error
	described         []string
	describedWorkflow []string
	queried           engine.Claim
	queryLife         engine.ClaimLife
	queryErr          error
	queryDecode       error
	queryRunID        string
	queryWorkflowID   string
	queryType         string
	queries           int
	handleRunID       string

	// updateOptions answer UpdateWorkflow: exact-execution claim-head
	// mutations and the abandon termination.
	updateOptions []client.UpdateWorkflowOptions
	updateErr     error
	updateGetErr  error
	updateClaim   engine.Claim
	admitResult   engine.AdmitStartResult
	terminated    []string
	terminateErr  error
}

func (c *recordingClaimClient) DescribeWorkflowExecution(
	_ context.Context, workflowID, runID string,
) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.describedWorkflow = append(c.describedWorkflow, workflowID)
	c.described = append(c.described, runID)
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	if c.describe == nil {
		return nil, serviceerror.NewNotFound("no claim")
	}
	return c.describe, nil
}

func (c *recordingClaimClient) QueryWorkflow(
	_ context.Context, workflowID, runID, queryType string, _ ...any,
) (converter.EncodedValue, error) {
	c.queries++
	c.queryWorkflowID = workflowID
	c.queryRunID = runID
	c.queryType = queryType
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	if c.queryDecode != nil {
		return badEncodedValue{err: c.queryDecode}, nil
	}
	var value any = c.queried
	if queryType == engine.ClaimLifeQueryName {
		value = c.queryLife
	}
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(value)
	if err != nil {
		return nil, err
	}
	return encodedClaim{payloads: payloads}, nil
}

func (c *recordingClaimClient) UpdateWorkflow(
	_ context.Context, options client.UpdateWorkflowOptions,
) (client.WorkflowUpdateHandle, error) {
	c.updateOptions = append(c.updateOptions, options)
	if c.updateErr != nil {
		return nil, c.updateErr
	}
	return claimMutationHandle{client: c}, nil
}

type claimMutationHandle struct{ client *recordingClaimClient }

func (h claimMutationHandle) WorkflowID() string { return "" }
func (h claimMutationHandle) RunID() string      { return h.client.handleRunID }
func (h claimMutationHandle) UpdateID() string   { return "" }

func (h claimMutationHandle) Get(_ context.Context, valuePtr any) error {
	if h.client.updateGetErr != nil {
		return h.client.updateGetErr
	}
	if valuePtr == nil {
		return nil
	}
	switch target := valuePtr.(type) {
	case *engine.Claim:
		if h.client.updateClaim.RunID != "" {
			*target = h.client.updateClaim
		} else {
			*target = h.client.winner
		}
		return nil
	case *engine.AdmitStartResult:
		*target = h.client.admitResult
		return nil
	default:
		return errors.New("update result must decode into Claim or AdmitStartResult")
	}
}

func (c *recordingClaimClient) TerminateWorkflow(
	_ context.Context, workflowID, runID, reason string, _ ...any,
) error {
	c.terminated = append(c.terminated, workflowID+"/"+runID+":"+reason)
	return c.terminateErr
}

type badEncodedValue struct{ err error }

func (badEncodedValue) HasValue() bool  { return true }
func (b badEncodedValue) Get(any) error { return b.err }

type encodedClaim struct{ payloads *commonpb.Payloads }

func (e encodedClaim) HasValue() bool { return true }
func (e encodedClaim) Get(valuePtr any) error {
	return converter.GetDefaultDataConverter().FromPayloads(e.payloads, valuePtr)
}

func (c *recordingClaimClient) NewWithStartWorkflowOperation(
	options client.StartWorkflowOptions,
	workflowType any,
	args ...any,
) client.WithStartWorkflowOperation {
	c.startOptions = options
	c.workflowType = workflowType
	c.workflowArgs = args
	return stubStartOperation{}
}

func (c *recordingClaimClient) UpdateWithStartWorkflow(
	_ context.Context,
	options client.UpdateWithStartWorkflowOptions,
) (client.WorkflowUpdateHandle, error) {
	c.updateInput = options
	if c.startErr != nil {
		return nil, c.startErr
	}
	return stubUpdateHandle{winner: c.winner, err: c.getErr, runID: c.handleRunID}, nil
}

// request returns the ClaimRequest the caller sent, decoded the way the
// workflow's update handler receives it.
func (c *recordingClaimClient) request(t *testing.T) engine.ClaimRequest {
	t.Helper()
	args := c.updateInput.UpdateOptions.Args
	if len(args) != 1 {
		t.Fatalf("update carried %d args, want one ClaimRequest", len(args))
	}
	request, ok := args[0].(engine.ClaimRequest)
	if !ok {
		t.Fatalf("update arg is %T, want engine.ClaimRequest", args[0])
	}
	return request
}

type stubStartOperation struct{}

func (stubStartOperation) Get(context.Context) (client.WorkflowRun, error) { return nil, nil }

type stubUpdateHandle struct {
	winner engine.Claim
	err    error
	runID  string
}

func (stubUpdateHandle) WorkflowID() string { return "" }
func (h stubUpdateHandle) RunID() string    { return h.runID }
func (stubUpdateHandle) UpdateID() string   { return "" }

func (h stubUpdateHandle) Get(_ context.Context, valuePtr any) error {
	if h.err != nil {
		return h.err
	}
	if valuePtr == nil {
		return nil
	}
	claim, ok := valuePtr.(*engine.Claim)
	if !ok {
		return errors.New("update result must decode into an engine.Claim")
	}
	*claim = h.winner
	return nil
}

func claimOf(runID string) engine.Claim {
	return engine.Claim{RunID: runID, Snapshot: []byte(runID)}
}

// TestTemporalIdempotency_JoinsTheKeysClaimInOneRoundTrip pins the claim
// round trip: the dedupe decision is taken by the server, in one call, using GA v1.50
// APIs. USE_EXISTING is what makes a second replica join the claim already
// holding the key instead of starting a rival, and it is required by
// UpdateWithStartWorkflow; waiting for Completed is what makes that same call
// return the winner.
func TestTemporalIdempotency_JoinsTheKeysClaimInOneRoundTrip(t *testing.T) {
	c := &recordingClaimClient{winner: claimOf("ork-1-1")}
	idempotency := engine.NewTemporalIdempotency(c, "", time.Hour)

	winner, err := idempotency.Claim(context.Background(), "order-42", claimOf("ork-1-1"))
	must.OKf(t, err, "Claim")
	if winner.RunID != "ork-1-1" {
		t.Errorf("winner = %q, want ork-1-1", winner.RunID)
	}

	if got := c.startOptions.ID; got != engine.ClaimWorkflowID("order-42") {
		t.Errorf("claim workflow id = %q, want the key's derived id %q",
			got, engine.ClaimWorkflowID("order-42"))
	}
	if got := c.startOptions.WorkflowIDConflictPolicy; got != enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING {
		t.Errorf("conflict policy = %v, want USE_EXISTING: a second replica must join the "+
			"claim, not start a rival", got)
	}
	// A run id is single-use for all time (temporal.go); a key is not, once
	// its claim has expired, so it must not inherit REJECT_DUPLICATE.
	if got := c.startOptions.WorkflowIDReusePolicy; got != enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE {
		t.Errorf("reuse policy = %v, want ALLOW_DUPLICATE: an expired key has to be reusable", got)
	}
	if got := c.startOptions.TaskQueue; got != task.DefaultQueue {
		t.Errorf("claim task queue = %q, want the engine's own %q", got, task.DefaultQueue)
	}
	if got := c.workflowType; got != engine.ClaimHeadWorkflowType {
		t.Errorf("started workflow %v, want %q", got, engine.ClaimHeadWorkflowType)
	}
	if c.startOptions.RetryPolicy != nil {
		t.Errorf("lease start options carry RetryPolicy %+v; a claim start must not retry", c.startOptions.RetryPolicy)
	}
	if got, want := c.startOptions.WorkflowExecutionTimeout, engine.ClaimKeyLife(time.Hour); got != want {
		t.Errorf("lease execution timeout = %v, want ttl + claimGrace = %v", got, want)
	}
	in, ok := c.workflowArgs[0].(engine.ClaimWorkflowInput)
	if !ok {
		t.Fatalf("claim workflow arg is %T, want engine.ClaimWorkflowInput", c.workflowArgs[0])
	}
	if !in.LeaseOnly || in.Protocol != engine.ClaimHeadProtocol || in.Key != "order-42" || in.TTL != time.Hour {
		t.Errorf("lease input = %+v; want lease-only claim-head protocol for order-42 with a 1h ttl", in)
	}
	if want := engine.ClaimKeyLife(time.Hour) - time.Hour; in.ClaimGrace != want {
		t.Errorf("lease input claimGrace = %v, want pinned %v", in.ClaimGrace, want)
	}
	if got := c.updateInput.UpdateOptions.UpdateName; got != engine.ClaimUpdateName {
		t.Errorf("update name = %q, want %q", got, engine.ClaimUpdateName)
	}
	if got := c.updateInput.UpdateOptions.WaitForStage; got != client.WorkflowUpdateStageCompleted {
		t.Errorf("wait stage = %v, want Completed: an accepted update has not chosen a winner yet", got)
	}
	if c.updateInput.StartWorkflowOperation == nil {
		t.Error("update was not attached to a start operation, so it cannot create the claim")
	}
	if got := c.request(t); got.Candidate.RunID != "ork-1-1" || got.Supersedes != "" {
		t.Errorf("claim request = %+v, want candidate ork-1-1 superseding nothing", got)
	}
}

// TestTemporalIdempotency_TheClaimOutlivesItsTTLByAGraceOnly bounds a claim no
// worker ever picked up, without letting the server close one the workflow is
// still holding.
func TestTemporalIdempotency_TheClaimOutlivesItsTTLByAGraceOnly(t *testing.T) {
	c := &recordingClaimClient{winner: claimOf("ork-1-1")}
	idempotency := engine.NewTemporalIdempotency(c, "engine-queue", 2*time.Hour)

	if _, err := idempotency.Claim(context.Background(), "order-42", claimOf("ork-1-1")); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	if got := c.startOptions.WorkflowExecutionTimeout; got <= 2*time.Hour {
		t.Errorf("execution timeout = %v, want longer than the %v TTL the workflow sleeps",
			got, 2*time.Hour)
	}
	// The TTL reaches the workflow as an argument, never as an environment
	// read inside workflow code (AGENTS.md §2.1).
	if len(c.workflowArgs) != 1 {
		t.Fatalf("claim workflow got %d args, want one input", len(c.workflowArgs))
	}
	in, ok := c.workflowArgs[0].(engine.ClaimWorkflowInput)
	if !ok {
		t.Fatalf("claim workflow arg is %T, want engine.ClaimWorkflowInput", c.workflowArgs[0])
	}
	if in.TTL != 2*time.Hour || in.Key != "order-42" {
		t.Errorf("claim workflow input = %+v, want key order-42 and a 2h ttl", in)
	}
	if !in.LeaseOnly || in.Protocol != engine.ClaimHeadProtocol {
		t.Errorf("lease claim input = %+v; want LeaseOnly with claim-head protocol", in)
	}
	if got, want := c.startOptions.WorkflowExecutionTimeout, engine.ClaimKeyLife(2*time.Hour); got != want {
		t.Errorf("claim execution timeout = %v, want ttl + claimGrace = %v", got, want)
	}
	if c.startOptions.RetryPolicy != nil {
		t.Errorf("claim start options carry RetryPolicy %+v; want none", c.startOptions.RetryPolicy)
	}
	if got := c.startOptions.TaskQueue; got != "engine-queue" {
		t.Errorf("claim task queue = %q, want engine-queue", got)
	}
}

// TestTemporalIdempotency_ReportsALostCandidate: the caller has to be able to
// tell that it lost, because that is what stops it starting a run.
func TestTemporalIdempotency_ReportsALostCandidate(t *testing.T) {
	c := &recordingClaimClient{winner: claimOf("ork-9-9")}
	idempotency := engine.NewTemporalIdempotency(c, "", 0)

	winner, err := idempotency.Claim(context.Background(), "order-42", claimOf("ork-1-1"))
	must.OKf(t, err, "Claim")
	if winner.RunID != "ork-9-9" || string(winner.Snapshot) != "ork-9-9" {
		t.Errorf("winner = %+v, want the claim holder ork-9-9 with its own snapshot", winner)
	}
	if got := c.startOptions.WorkflowExecutionTimeout; got <= engine.DefaultClaimTTL {
		t.Errorf("a zero ttl produced timeout %v, want more than the %v default",
			got, engine.DefaultClaimTTL)
	}
}

// TestTemporalIdempotency_RebindNamesTheIDItReplaces: the move is a
// compare-and-swap, so the request has to carry the predecessor. Without it
// the claim workflow cannot tell the holder from any other caller.
func TestTemporalIdempotency_RebindNamesTheIDItReplaces(t *testing.T) {
	c := &recordingClaimClient{winner: claimOf("ork-2-2")}
	idempotency := engine.NewTemporalIdempotency(c, "", time.Hour)

	must.OKf(t, idempotency.Rebind(context.Background(), "order-42", claimOf("ork-2-2"), "ork-1-1"), "Rebind")
	got := c.request(t)
	if got.Candidate.RunID != "ork-2-2" || got.Supersedes != "ork-1-1" {
		t.Errorf("rebind request = %+v, want ork-2-2 superseding ork-1-1", got)
	}
}

// TestTemporalIdempotency_RebindFailsWhenTheKeyMovedElsewhere: a move the
// server refused must not be reported as done, or the key would be believed to
// name a run it does not.
func TestTemporalIdempotency_RebindFailsWhenTheKeyMovedElsewhere(t *testing.T) {
	c := &recordingClaimClient{winner: claimOf("ork-7-7")}
	idempotency := engine.NewTemporalIdempotency(c, "", time.Hour)

	err := idempotency.Rebind(context.Background(), "order-42", claimOf("ork-2-2"), "ork-1-1")
	if err == nil {
		t.Fatal("Rebind reported success while the key names another run")
	}
}

// TestTemporalIdempotency_ReportsAnUnreachableAuthority: the API turns this
// into a failed submission, so it must not be silently swallowed here.
func TestTemporalIdempotency_ReportsAnUnreachableAuthority(t *testing.T) {
	for _, tc := range []struct {
		name   string
		client *recordingClaimClient
	}{
		{"start", &recordingClaimClient{startErr: errors.New("frontend unreachable")}},
		{"read", &recordingClaimClient{getErr: errors.New("update lost")}},
		{"empty", &recordingClaimClient{winner: engine.Claim{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idempotency := engine.NewTemporalIdempotency(tc.client, "", time.Hour)
			if _, err := idempotency.Claim(context.Background(), "k", claimOf("ork-1-1")); err == nil {
				t.Fatal("Claim succeeded with no usable answer from the server")
			}
		})
	}
}

// TestClaimRequest_SurvivesTheDefaultDataConverter: the request crosses a
// process boundary as the update's argument, so a field the JSON converter
// drops would silently disable the reissue path or lose the winner's snapshot.
func TestClaimRequest_SurvivesTheDefaultDataConverter(t *testing.T) {
	request := engine.ClaimRequest{
		Candidate:  engine.Claim{RunID: "ork-1-1", Snapshot: []byte{0x00, 0x01, 0xff}, Fingerprint: "fp", Execution: "claim-exec-1"},
		Supersedes: "ork-0-0",
	}
	encoded, err := stablejson.Marshal(request)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded engine.ClaimRequest
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Candidate.RunID != request.Candidate.RunID ||
		decoded.Supersedes != request.Supersedes ||
		string(decoded.Candidate.Snapshot) != string(request.Candidate.Snapshot) ||
		decoded.Candidate.Fingerprint != request.Candidate.Fingerprint {
		t.Errorf("round trip lost detail: %+v -> %+v", request, decoded)
	}
	if decoded.Candidate.Execution != "" {
		t.Errorf("Claim.Execution crossed the wire as %q; it is json:\"-\" and never stored", decoded.Candidate.Execution)
	}
}

func claimDescribe(status enumspb.WorkflowExecutionStatus, started time.Time) *workflowservice.DescribeWorkflowExecutionResponse {
	return claimDescribeExecution(status, started, "claim-exec-1")
}

// claimDescribeExecution is claimDescribe for one named execution. A real
// describe always carries the execution's own run id, its first run id and
// its execution timeout (ttl + claimGrace).
func claimDescribeExecution(status enumspb.WorkflowExecutionStatus, started time.Time, execution string) *workflowservice.DescribeWorkflowExecutionResponse {
	return &workflowservice.DescribeWorkflowExecutionResponse{
		ExecutionConfig: &workflowpb.WorkflowExecutionConfig{
			WorkflowExecutionTimeout: durationpb.New(time.Hour + 5*time.Minute),
		},
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution:  &commonpb.WorkflowExecution{WorkflowId: "ork-idem", RunId: execution},
			Status:     status,
			StartTime:  timestamppb.New(started),
			FirstRunId: execution,
		},
	}
}

// TestTemporalIdempotency_LookupPinsItsQueryToTheDescribedExecution: a
// binding and its Execution must come from one claim, never from a newer
// execution that took the key after the described one closed.
func TestTemporalIdempotency_LookupPinsItsQueryToTheDescribedExecution(t *testing.T) {
	started := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	c := &recordingClaimClient{
		describe: claimDescribeExecution(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started, "exec-C1"),
		queried:  engine.Claim{RunID: "ork-1-1", Fingerprint: "fp"},
	}
	binding, bound, err := engine.NewTemporalIdempotency(c, "", time.Hour).Lookup(context.Background(), "k")
	must.OKf(t, err, "Lookup")
	if !bound || binding.RunID != "ork-1-1" || binding.Execution != "exec-C1" {
		t.Fatalf("Lookup = %+v, bound=%v; want the binding with execution exec-C1", binding, bound)
	}
	if c.queryRunID != "exec-C1" {
		t.Fatalf("QueryWorkflow run id = %q, want the described execution exec-C1", c.queryRunID)
	}
}

// TestTemporalIdempotency_LookupDecodeErrorIsMarked: a binding that does not
// decode is corruption or skew, marked so the API answers it Internal.
func TestTemporalIdempotency_LookupDecodeErrorIsMarked(t *testing.T) {
	started := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	c := &recordingClaimClient{
		describe:    claimDescribeExecution(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started, "exec-C1"),
		queryDecode: errors.New("bad claim json"),
	}
	_, bound, err := engine.NewTemporalIdempotency(c, "", time.Hour).Lookup(context.Background(), "k")
	if bound || !errors.Is(err, engine.ErrClaimUndecodable) {
		t.Fatalf("Lookup decode = bound=%v err=%v; want false and ErrClaimUndecodable", bound, err)
	}
}

// TestTemporalIdempotency_ClaimCarriesTheUpdateExecution: the update handle
// names the claim execution that accepted the candidate.
func TestTemporalIdempotency_ClaimCarriesTheUpdateExecution(t *testing.T) {
	c := &recordingClaimClient{winner: claimOf("ork-1-1"), handleRunID: "claim-exec-C1"}
	winner, err := engine.NewTemporalIdempotency(c, "", time.Hour).Claim(context.Background(), "k", claimOf("ork-1-1"))
	must.OKf(t, err, "Claim")
	if winner.Execution != "claim-exec-C1" {
		t.Fatalf("claim Execution = %q, want the update handle's run id claim-exec-C1", winner.Execution)
	}
}

// ordinaryClaimDescribe is what the cluster describes for an ordinary,
// never-reset claim: it carries an execution, its first run id, its
// expiration and timeout, an original start time and auto reset points.
func ordinaryClaimDescribe(started time.Time, ttl time.Duration) *workflowservice.DescribeWorkflowExecutionResponse {
	execution := "claim-exec-ordinary"
	resp := claimDescribeExecution(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started, execution)
	resp.ExecutionConfig.WorkflowExecutionTimeout = durationpb.New(ttl + 5*time.Minute)
	resp.WorkflowExtendedInfo = &workflowpb.WorkflowExecutionExtendedInfo{
		ExecutionExpirationTime: timestamppb.New(started.Add(ttl + 5*time.Minute)),
		OriginalStartTime:       timestamppb.New(started),
	}
	resp.WorkflowExecutionInfo.AutoResetPoints = &workflowpb.ResetPoints{
		Points: []*workflowpb.ResetPointInfo{{RunId: execution, BinaryChecksum: "build"}},
	}
	return resp
}

// TestTemporalIdempotency_ClaimLifeOf: the earliest free instant is the start
// plus the TTL derived from the execution timeout, freeBy is the recorded
// expiration, and the describe names the exact execution.
func TestTemporalIdempotency_ClaimLifeOf(t *testing.T) {
	ctx := context.Background()
	started := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	ttl := 2 * time.Hour
	c := &recordingClaimClient{describe: ordinaryClaimDescribe(started, ttl)}
	idem := engine.NewTemporalIdempotency(c, "", 24*time.Hour)

	claimedAt, earliestFree, freeBy, err := idem.ClaimLifeOf(ctx, "k", "claim-exec-ordinary")
	must.OKf(t, err, "ClaimLifeOf")
	if !claimedAt.Equal(started) {
		t.Errorf("claimedAt = %v, want %v", claimedAt, started)
	}
	if want := started.Add(ttl); !earliestFree.Equal(want) {
		t.Errorf("earliestFree = %v, want start + ttl %v", earliestFree, want)
	}
	if want := started.Add(ttl + 5*time.Minute); !freeBy.Equal(want) {
		t.Errorf("freeBy = %v, want %v", freeBy, want)
	}
	if len(c.described) != 1 || c.described[0] != "claim-exec-ordinary" {
		t.Fatalf("described %v, want exactly the named execution claim-exec-ordinary", c.described)
	}

	// A claim reset by hand is CLAIM_RESET, by LastResetTime or, for an older
	// server, by a first run id that differs from the execution's own.
	for name, mutate := range map[string]func(*workflowservice.DescribeWorkflowExecutionResponse){
		"last reset time": func(r *workflowservice.DescribeWorkflowExecutionResponse) {
			r.WorkflowExtendedInfo.LastResetTime = timestamppb.New(started.Add(time.Minute))
		},
		"first run id": func(r *workflowservice.DescribeWorkflowExecutionResponse) {
			r.WorkflowExecutionInfo.FirstRunId = "claim-exec-earlier"
		},
	} {
		t.Run(name, func(t *testing.T) {
			reset := ordinaryClaimDescribe(started, ttl)
			mutate(reset)
			_, _, _, err := engine.NewTemporalIdempotency(&recordingClaimClient{describe: reset}, "", 24*time.Hour).
				ClaimLifeOf(ctx, "k", "claim-exec-ordinary")
			if !errors.Is(err, engine.ErrClaimReset) {
				t.Fatalf("ClaimLifeOf of a reset claim = %v, want ErrClaimReset", err)
			}
		})
	}

	// An ordinary claim carries OriginalStartTime and AutoResetPoints and is
	// not reset.
	if reset := ordinaryClaimDescribe(started, ttl); reset.WorkflowExecutionInfo.FirstRunId != reset.WorkflowExecutionInfo.Execution.RunId {
		t.Fatal("fixture: ordinary claim's first run id differs from its execution")
	}

	// Any status but running is ErrClaimEnded.
	ended := ordinaryClaimDescribe(started, ttl)
	ended.WorkflowExecutionInfo.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	if _, _, _, err := engine.NewTemporalIdempotency(&recordingClaimClient{describe: ended}, "", 24*time.Hour).
		ClaimLifeOf(ctx, "k", "claim-exec-ordinary"); !errors.Is(err, engine.ErrClaimEnded) {
		t.Fatalf("ClaimLifeOf of an ended claim = %v, want ErrClaimEnded", err)
	}

	// No execution named never describes the newest one.
	c2 := &recordingClaimClient{describe: ordinaryClaimDescribe(started, ttl)}
	if _, _, _, err := engine.NewTemporalIdempotency(c2, "", 24*time.Hour).ClaimLifeOf(ctx, "k", ""); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
		t.Fatalf("ClaimLifeOf with no execution = %v, want ErrClaimLifeUnreadable", err)
	}
	if len(c2.described) != 0 {
		t.Fatalf("an empty execution described %v; it must never describe the newest execution", c2.described)
	}

	// A zero execution timeout with no expiration is unreadable, never a past
	// instant.
	noLife := claimDescribeExecution(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started, "claim-exec-ordinary")
	noLife.ExecutionConfig.WorkflowExecutionTimeout = durationpb.New(0)
	if _, _, _, err := engine.NewTemporalIdempotency(&recordingClaimClient{describe: noLife}, "", 24*time.Hour).
		ClaimLifeOf(ctx, "k", "claim-exec-ordinary"); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
		t.Fatalf("ClaimLifeOf with no recorded life = %v, want ErrClaimLifeUnreadable", err)
	}
}

// Lookup is the read a submission makes before it mints anything: only a
// running claim is a binding, and every failure is "no answer", never
// "unbound".
func TestTemporalIdempotency_Lookup(t *testing.T) {
	ctx := context.Background()
	started := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	held := engine.Claim{RunID: "ork-1-1", Fingerprint: "fp"}

	cases := []struct {
		name      string
		client    *recordingClaimClient
		bound     bool
		wantErr   bool
		wantQuery bool
	}{
		{"no claim execution", &recordingClaimClient{}, false, false, false},
		{"a claim that ended", &recordingClaimClient{describe: claimDescribe(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, started), queried: held}, false, false, false},
		{"a running claim", &recordingClaimClient{describe: claimDescribe(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started), queried: held}, true, false, true},
		{"a running claim with no winner yet", &recordingClaimClient{describe: claimDescribe(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started)}, false, false, true},
		{"the describe fails", &recordingClaimClient{describeErr: serviceerror.NewUnavailable("down")}, false, true, false},
		{"the query fails", &recordingClaimClient{describe: claimDescribe(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started), queryErr: errors.New("unknown query")}, false, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, bound, err := engine.NewTemporalIdempotency(tc.client, "", time.Hour).Lookup(ctx, "k")
			if (err != nil) != tc.wantErr || bound != tc.bound {
				t.Fatalf("Lookup = %+v, %v, %v; want bound=%v err=%v", got, bound, err, tc.bound, tc.wantErr)
			}
			if bound && (got.RunID != held.RunID || got.Fingerprint != held.Fingerprint) {
				t.Fatalf("binding = %+v, want %+v", got, held)
			}
			if (tc.client.queries > 0) != tc.wantQuery {
				t.Fatalf("queried %d times", tc.client.queries)
			}
		})
	}

	at, err := engine.NewTemporalIdempotency(&recordingClaimClient{
		describe: claimDescribe(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started)}, "", time.Hour).ClaimedAt(ctx, "k", "claim-exec-1")
	if err != nil || !at.Equal(started) {
		t.Fatalf("ClaimedAt = %v, %v; want %v", at, err, started)
	}
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{}, "", time.Hour).ClaimedAt(ctx, "k", "claim-exec-1"); !errors.Is(err, engine.ErrClaimEnded) {
		t.Fatalf("ClaimedAt of no claim = %v, want ErrClaimEnded", err)
	}
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{describe: claimDescribe(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, started)}, "", time.Hour).ClaimedAt(ctx, "k", ""); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
		t.Fatalf("ClaimedAt with no execution = %v, want ErrClaimLifeUnreadable", err)
	}
}

func chTestHeadRelease() *engine.HeadRelease {
	return &engine.HeadRelease{
		RawDigest: strings.Repeat("ab", 32),
		Slot:      "shared",
		Token:     "tok-1",
	}
}

// TestTemporalIdempotency_StartClaimHead pins the new per-token start: a
// unique workflow id, FAIL/REJECT_DUPLICATE so no execution is joined or
// reused, no execution timeout, no RetryPolicy, protocol and grace pinned in
// the input, and the winner and handle execution returned together.
func TestTemporalIdempotency_StartClaimHead(t *testing.T) {
	ctx := context.Background()
	c := &recordingClaimClient{winner: claimOf("ork-1-1"), handleRunID: "claim-exec-C1"}
	idem := engine.NewTemporalIdempotency(c, "engine-queue", 3*time.Hour)

	in := engine.ClaimWorkflowInput{
		Key:         "order-42",
		Token:       "tok-1",
		HeadRelease: chTestHeadRelease(),
	}
	execution, winner, err := idem.StartClaimHead(ctx, "ork-idem-per-token", in, claimOf("ork-1-1"))
	must.OKf(t, err, "StartClaimHead")
	if execution != "claim-exec-C1" || winner.RunID != "ork-1-1" || winner.Execution != "claim-exec-C1" {
		t.Fatalf("StartClaimHead = %q, %+v; want execution claim-exec-C1 and run ork-1-1", execution, winner)
	}
	if got := c.startOptions.ID; got != "ork-idem-per-token" {
		t.Errorf("start workflow id = %q, want the caller's unique claim id", got)
	}
	if got := c.startOptions.TaskQueue; got != "engine-queue" {
		t.Errorf("task queue = %q, want engine-queue", got)
	}
	if got := c.startOptions.WorkflowIDConflictPolicy; got != enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL {
		t.Errorf("conflict policy = %v, want FAIL: a duplicate token must not join an execution", got)
	}
	if got := c.startOptions.WorkflowIDReusePolicy; got != enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE {
		t.Errorf("reuse policy = %v, want REJECT_DUPLICATE: a claim workflow id is never reused", got)
	}
	if got := c.startOptions.WorkflowExecutionTimeout; got != 0 {
		t.Errorf("execution timeout = %v, want 0: no server-side kill of a claim", got)
	}
	if c.startOptions.RetryPolicy != nil {
		t.Errorf("start options carry RetryPolicy %+v; a claim start must not retry", c.startOptions.RetryPolicy)
	}
	if got := c.workflowType; got != engine.ClaimHeadWorkflowType {
		t.Errorf("started workflow %v, want %q", got, engine.ClaimHeadWorkflowType)
	}
	if len(c.workflowArgs) != 1 {
		t.Fatalf("start carried %d args, want one ClaimWorkflowInput", len(c.workflowArgs))
	}
	started, ok := c.workflowArgs[0].(engine.ClaimWorkflowInput)
	if !ok {
		t.Fatalf("workflow arg is %T, want engine.ClaimWorkflowInput", c.workflowArgs[0])
	}
	if started.Key != "order-42" || started.Token != "tok-1" || started.TTL != 3*time.Hour || started.LeaseOnly {
		t.Errorf("started input = %+v; want key/token/ttl 3h and not lease-only", started)
	}
	if started.Protocol != engine.ClaimHeadProtocol {
		t.Errorf("started protocol = %q, want %q", started.Protocol, engine.ClaimHeadProtocol)
	}
	if want := engine.ClaimKeyLife(time.Hour) - time.Hour; started.ClaimGrace != want {
		t.Errorf("started claimGrace = %v, want default %v", started.ClaimGrace, want)
	}
	if started.HeadRelease == nil || *started.HeadRelease != *in.HeadRelease {
		t.Errorf("started head_release = %+v, want %+v", started.HeadRelease, in.HeadRelease)
	}
	if got := c.updateInput.UpdateOptions.UpdateName; got != engine.ClaimUpdateName {
		t.Errorf("update name = %q, want %q", got, engine.ClaimUpdateName)
	}
	if got := c.updateInput.UpdateOptions.WaitForStage; got != client.WorkflowUpdateStageCompleted {
		t.Errorf("wait stage = %v, want Completed", got)
	}
	if c.updateInput.StartWorkflowOperation == nil {
		t.Error("update was not attached to a start operation")
	}
	req := c.request(t)
	if req.Candidate.RunID != "ork-1-1" || req.Supersedes != "" {
		t.Errorf("claim request = %+v, want candidate ork-1-1 with no supersedes", req)
	}

	// Explicit TTL, claimGrace and protocol are preserved.
	c2 := &recordingClaimClient{winner: claimOf("ork-1-1"), handleRunID: "claim-exec-C2"}
	in2 := engine.ClaimWorkflowInput{Key: "k", TTL: 7 * time.Hour, ClaimGrace: 9 * time.Minute, Token: "tok-2", Protocol: engine.ClaimHeadProtocol}
	if _, _, err := engine.NewTemporalIdempotency(c2, "", time.Hour).StartClaimHead(ctx, "wf-2", in2, claimOf("ork-1-1")); err != nil {
		t.Fatalf("StartClaimHead explicit defaults: %v", err)
	}
	got2 := c2.workflowArgs[0].(engine.ClaimWorkflowInput)
	if got2.TTL != 7*time.Hour || got2.ClaimGrace != 9*time.Minute || got2.Protocol != engine.ClaimHeadProtocol {
		t.Errorf("explicit input = %+v; want ttl 7h grace 9m protocol preserved", got2)
	}

	for name, bad := range map[string]*recordingClaimClient{
		"start error":  {startErr: errors.New("frontend down")},
		"update lost":  {getErr: errors.New("answer lost")},
		"empty winner": {winner: engine.Claim{}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := engine.NewTemporalIdempotency(bad, "", time.Hour).StartClaimHead(ctx, "wf", in, claimOf("ork-1-1")); err == nil {
				t.Fatal("StartClaimHead succeeded with no usable start answer")
			}
		})
	}
}

func TestTemporalIdempotency_DescribeClaimHead(t *testing.T) {
	ctx := context.Background()
	started := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	resp := &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution:  &commonpb.WorkflowExecution{WorkflowId: "wf-claim", RunId: "exec-1"},
			Status:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime:  timestamppb.New(started),
			FirstRunId: "exec-1",
		},
	}
	c := &recordingClaimClient{describe: resp}
	desc, err := engine.NewTemporalIdempotency(c, "", time.Hour).DescribeClaimHead(ctx, "wf-claim", "exec-1")
	must.OKf(t, err, "DescribeClaimHead")
	if desc.WorkflowID != "wf-claim" || desc.Execution != "exec-1" || desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING ||
		!desc.StartTime.Equal(started) || desc.FirstRunID != "exec-1" || desc.Reset || desc.LastResetTime != nil {
		t.Errorf("description = %+v; want running exec-1 started %v and not reset", desc, started)
	}
	if len(c.described) != 1 || c.described[0] != "exec-1" || c.describedWorkflow[0] != "wf-claim" {
		t.Errorf("described %v/%v, want exact wf-claim/exec-1", c.describedWorkflow, c.described)
	}

	// Latest execution when no execution is named: the described RunID comes
	// back in Execution.
	latest := &recordingClaimClient{describe: resp}
	descLatest, err := engine.NewTemporalIdempotency(latest, "", time.Hour).DescribeClaimHead(ctx, "wf-claim", "")
	must.OKf(t, err, "DescribeClaimHead latest")
	if descLatest.Execution != "exec-1" || len(latest.described) != 1 || latest.described[0] != "" {
		t.Errorf("latest description = %+v, described %v; want exec-1 from latest", descLatest, latest.described)
	}

	// Missing workflow/execution is ErrClaimNotFound; other errors are wrapped.
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{}, "", time.Hour).
		DescribeClaimHead(ctx, "wf-missing", ""); !errors.Is(err, engine.ErrClaimNotFound) {
		t.Fatalf("missing describe error = %v, want ErrClaimNotFound", err)
	}
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{describeErr: serviceerror.NewUnavailable("down")}, "", time.Hour).
		DescribeClaimHead(ctx, "wf-claim", "exec-1"); err == nil || errors.Is(err, engine.ErrClaimNotFound) {
		t.Fatalf("unavailable describe error = %v, want wrapped non-NotFound error", err)
	}

	// Reset by LastResetTime or by FirstRunId differing from the execution.
	for name, mutate := range map[string]func(*workflowservice.DescribeWorkflowExecutionResponse){
		"last reset time": func(r *workflowservice.DescribeWorkflowExecutionResponse) {
			r.WorkflowExtendedInfo = &workflowpb.WorkflowExecutionExtendedInfo{
				LastResetTime: timestamppb.New(started.Add(time.Minute)),
			}
		},
		"first run id": func(r *workflowservice.DescribeWorkflowExecutionResponse) {
			r.WorkflowExecutionInfo.FirstRunId = "exec-earlier"
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := &workflowservice.DescribeWorkflowExecutionResponse{
				WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Execution:  &commonpb.WorkflowExecution{WorkflowId: "wf-claim", RunId: "exec-1"},
					Status:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					StartTime:  timestamppb.New(started),
					FirstRunId: "exec-1",
				},
			}
			mutate(r)
			desc, err := engine.NewTemporalIdempotency(&recordingClaimClient{describe: r}, "", time.Hour).
				DescribeClaimHead(ctx, "wf-claim", "exec-1")
			must.OKf(t, err, "DescribeClaimHead reset")
			if !desc.Reset {
				t.Errorf("description = %+v; want Reset=true", desc)
			}
		})
	}

	// A response with no execution RunID does not guess one.
	empty := &recordingClaimClient{describe: &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
	}}
	descEmpty, err := engine.NewTemporalIdempotency(empty, "", time.Hour).DescribeClaimHead(ctx, "wf-claim", "exec-1")
	must.OKf(t, err, "DescribeClaimHead empty execution")
	if descEmpty.Execution != "" || descEmpty.Reset {
		t.Errorf("empty-execution description = %+v; want empty execution and not reset", descEmpty)
	}
}

func TestTemporalIdempotency_QueryClaimBindingAndLife(t *testing.T) {
	ctx := context.Background()

	c := &recordingClaimClient{queried: engine.Claim{RunID: "ork-1-1", Fingerprint: "fp"}}
	binding, err := engine.NewTemporalIdempotency(c, "", time.Hour).QueryClaimBinding(ctx, "wf-claim", "exec-1")
	must.OKf(t, err, "QueryClaimBinding")
	if binding.RunID != "ork-1-1" || binding.Fingerprint != "fp" || binding.Execution != "exec-1" {
		t.Errorf("binding = %+v; want run ork-1-1, fp and Execution exec-1", binding)
	}
	if c.queryWorkflowID != "wf-claim" || c.queryRunID != "exec-1" || c.queryType != engine.ClaimQueryName || c.queries != 1 {
		t.Errorf("query = %q/%q/%q (%d calls); want exact wf-claim/exec-1/%s", c.queryWorkflowID, c.queryRunID, c.queryType, c.queries, engine.ClaimQueryName)
	}

	// Decode errors and query errors stay distinct.
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{queryDecode: errors.New("bad binding")}, "", time.Hour).
		QueryClaimBinding(ctx, "wf-claim", "exec-1"); !errors.Is(err, engine.ErrClaimUndecodable) {
		t.Fatalf("binding decode error = %v, want ErrClaimUndecodable", err)
	}
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{queryErr: errors.New("query down")}, "", time.Hour).
		QueryClaimBinding(ctx, "wf-claim", "exec-1"); err == nil || errors.Is(err, engine.ErrClaimUndecodable) {
		t.Fatalf("binding query error = %v, want a plain wrapped query error", err)
	}

	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	lifeIn := engine.ClaimLife{
		Attached:      true,
		AttachedAt:    &at,
		TTL:           2 * time.Hour,
		ClaimGrace:    0, // defaulted by the client from claimGrace
		Started:       true,
		PendingStarts: []string{"b", "a"},
		PendingCount:  99,
		Sealing:       false,
	}
	lc := &recordingClaimClient{queryLife: lifeIn}
	life, err := engine.NewTemporalIdempotency(lc, "", time.Hour).QueryClaimLife(ctx, "wf-claim", "exec-2")
	must.OKf(t, err, "QueryClaimLife")
	if lc.queryWorkflowID != "wf-claim" || lc.queryRunID != "exec-2" || lc.queryType != engine.ClaimLifeQueryName || lc.queries != 1 {
		t.Errorf("life query = %q/%q/%q (%d calls); want exact wf-claim/exec-2/%s", lc.queryWorkflowID, lc.queryRunID, lc.queryType, lc.queries, engine.ClaimLifeQueryName)
	}
	if !life.Attached || life.AttachedAt == nil || !life.AttachedAt.Equal(at) || life.TTL != 2*time.Hour || !life.Started || life.Sealing {
		t.Errorf("life = %+v; want state fields preserved", life)
	}
	if got := life.PendingStarts; len(got) != 2 || got[0] != "a" || got[1] != "b" || life.PendingCount != 2 {
		t.Errorf("pending = %v, count %d; want sorted [a b] and count 2", got, life.PendingCount)
	}
	if want := engine.ClaimKeyLife(time.Hour) - time.Hour; life.ClaimGrace != want {
		t.Errorf("claimGrace = %v, want default %v", life.ClaimGrace, want)
	}
	if !life.ClaimedAt.IsZero() || !life.EarliestFree.IsZero() || !life.FreeBy.IsZero() {
		t.Errorf("QueryClaimLife derived times = %v/%v/%v; want zero (computed only by ClaimHeadLife)", life.ClaimedAt, life.EarliestFree, life.FreeBy)
	}

	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{queryErr: errors.New("query down")}, "", time.Hour).
		QueryClaimLife(ctx, "wf-claim", "exec-2"); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
		t.Fatalf("life query error = %v, want ErrClaimLifeUnreadable", err)
	}
	if _, err := engine.NewTemporalIdempotency(&recordingClaimClient{queryDecode: errors.New("bad life")}, "", time.Hour).
		QueryClaimLife(ctx, "wf-claim", "exec-2"); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
		t.Fatalf("life decode error = %v, want ErrClaimLifeUnreadable", err)
	}
}

func TestTemporalIdempotency_ClaimHeadMutationUpdatesTargetExactExecution(t *testing.T) {
	ctx := context.Background()
	const wf, exec = "wf-claim", "exec-C1"

	t.Run("attach", func(t *testing.T) {
		c := &recordingClaimClient{}
		must.OKf(t, engine.NewTemporalIdempotency(c, "", time.Hour).AttachClaimHead(ctx, wf, exec, "tok-1"), "AttachClaimHead")
		if len(c.updateOptions) != 1 {
			t.Fatalf("updates = %d, want 1", len(c.updateOptions))
		}
		got := c.updateOptions[0]
		if got.WorkflowID != wf || got.RunID != exec || got.UpdateName != engine.ClaimAttachUpdateName || got.WaitForStage != client.WorkflowUpdateStageCompleted {
			t.Errorf("attach update = %+v; want exact %s/%s name %s Completed", got, wf, exec, engine.ClaimAttachUpdateName)
		}
		req, ok := got.Args[0].(engine.ClaimAttachRequest)
		if !ok || req.Token != "tok-1" || req.Execution != exec {
			t.Errorf("attach arg = %#v, want ClaimAttachRequest{Token:tok-1, Execution:exec-C1}", got.Args[0])
		}
	})

	t.Run("admit_start", func(t *testing.T) {
		c := &recordingClaimClient{admitResult: engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeAdmitted}}
		res, err := engine.NewTemporalIdempotency(c, "", time.Hour).AdmitClaimStart(ctx, wf, exec, "ork-1-1", "attempt-1")
		must.OKf(t, err, "AdmitClaimStart")
		if res.Outcome != engine.AdmitStartOutcomeAdmitted {
			t.Errorf("admit result = %+v, want admitted", res)
		}
		got := c.updateOptions[0]
		if got.WorkflowID != wf || got.RunID != exec || got.UpdateName != engine.ClaimAdmitStartUpdateName || got.WaitForStage != client.WorkflowUpdateStageCompleted {
			t.Errorf("admit update = %+v; want exact target/name/Completed", got)
		}
		req, ok := got.Args[0].(engine.ClaimAdmitStartRequest)
		if !ok || req.RunID != "ork-1-1" || req.AttemptToken != "attempt-1" {
			t.Errorf("admit arg = %#v, want ClaimAdmitStartRequest{ork-1-1, attempt-1}", got.Args[0])
		}
		// A refused outcome is returned with a nil error.
		refused := &recordingClaimClient{admitResult: engine.AdmitStartResult{Outcome: engine.AdmitStartOutcomeRefused, Reason: engine.AdmitStartReasonSealed}}
		res2, err := engine.NewTemporalIdempotency(refused, "", time.Hour).AdmitClaimStart(ctx, wf, exec, "ork-1-1", "attempt-2")
		if err != nil || res2.Outcome != engine.AdmitStartOutcomeRefused || res2.Reason != engine.AdmitStartReasonSealed {
			t.Errorf("refused admit = %+v, %v; want refused/sealed with nil error", res2, err)
		}
	})

	t.Run("confirm_started", func(t *testing.T) {
		c := &recordingClaimClient{}
		must.OKf(t, engine.NewTemporalIdempotency(c, "", time.Hour).ConfirmClaimStarted(ctx, wf, exec, "ork-1-1"), "ConfirmClaimStarted")
		got := c.updateOptions[0]
		if got.WorkflowID != wf || got.RunID != exec || got.UpdateName != engine.ClaimConfirmStartedUpdateName || got.WaitForStage != client.WorkflowUpdateStageCompleted {
			t.Errorf("confirm update = %+v; want exact target/name/Completed", got)
		}
		req, ok := got.Args[0].(engine.ClaimConfirmStartedRequest)
		if !ok || req.RunID != "ork-1-1" {
			t.Errorf("confirm arg = %#v, want ClaimConfirmStartedRequest{ork-1-1}", got.Args[0])
		}
	})

	t.Run("refuse_start", func(t *testing.T) {
		c := &recordingClaimClient{}
		must.OKf(t, engine.NewTemporalIdempotency(c, "", time.Hour).RefuseClaimStart(ctx, wf, exec, "ork-1-1", "attempt-1"), "RefuseClaimStart")
		got := c.updateOptions[0]
		if got.WorkflowID != wf || got.RunID != exec || got.UpdateName != engine.ClaimRefuseStartUpdateName || got.WaitForStage != client.WorkflowUpdateStageCompleted {
			t.Errorf("refuse update = %+v; want exact target/name/Completed", got)
		}
		req, ok := got.Args[0].(engine.ClaimRefuseStartRequest)
		if !ok || req.RunID != "ork-1-1" || req.AttemptToken != "attempt-1" {
			t.Errorf("refuse arg = %#v, want ClaimRefuseStartRequest{ork-1-1, attempt-1}", got.Args[0])
		}
	})

	t.Run("rebind", func(t *testing.T) {
		c := &recordingClaimClient{updateClaim: claimOf("ork-2-2")}
		must.OKf(t, engine.NewTemporalIdempotency(c, "", time.Hour).RebindClaimHead(ctx, wf, exec, claimOf("ork-2-2"), "ork-1-1"), "RebindClaimHead")
		got := c.updateOptions[0]
		if got.WorkflowID != wf || got.RunID != exec || got.UpdateName != engine.ClaimRebindUpdateName || got.WaitForStage != client.WorkflowUpdateStageCompleted {
			t.Errorf("rebind update = %+v; want exact target/name/Completed", got)
		}
		req, ok := got.Args[0].(engine.ClaimRequest)
		if !ok || req.Candidate.RunID != "ork-2-2" || req.Supersedes != "ork-1-1" {
			t.Errorf("rebind arg = %#v, want ClaimRequest{ork-2-2, supersedes ork-1-1}", got.Args[0])
		}
		// A returned binding that names another run fails.
		wrong := &recordingClaimClient{updateClaim: claimOf("ork-9-9")}
		if err := engine.NewTemporalIdempotency(wrong, "", time.Hour).RebindClaimHead(ctx, wf, exec, claimOf("ork-2-2"), "ork-1-1"); err == nil {
			t.Fatal("RebindClaimHead accepted a binding that names another run")
		}
	})

	t.Run("errors propagate", func(t *testing.T) {
		boom := errors.New("update down")
		for name, call := range map[string]func(*engine.TemporalIdempotency) error{
			"attach": func(t *engine.TemporalIdempotency) error { return t.AttachClaimHead(ctx, wf, exec, "tok") },
			"admit": func(t *engine.TemporalIdempotency) error {
				_, err := t.AdmitClaimStart(ctx, wf, exec, "r", "a")
				return err
			},
			"confirm": func(t *engine.TemporalIdempotency) error { return t.ConfirmClaimStarted(ctx, wf, exec, "r") },
			"refuse":  func(t *engine.TemporalIdempotency) error { return t.RefuseClaimStart(ctx, wf, exec, "r", "a") },
			"rebind": func(t *engine.TemporalIdempotency) error {
				return t.RebindClaimHead(ctx, wf, exec, claimOf("r2"), "r1")
			},
		} {
			t.Run(name+"/send", func(t *testing.T) {
				c := &recordingClaimClient{updateErr: boom}
				if err := call(engine.NewTemporalIdempotency(c, "", time.Hour)); err == nil {
					t.Fatal("update send error was not returned")
				}
			})
			t.Run(name+"/get", func(t *testing.T) {
				c := &recordingClaimClient{updateGetErr: boom}
				if err := call(engine.NewTemporalIdempotency(c, "", time.Hour)); err == nil {
					t.Fatal("update outcome error was not returned")
				}
			})
		}
	})
}

func TestTemporalIdempotency_AbandonClaimHead(t *testing.T) {
	ctx := context.Background()
	c := &recordingClaimClient{}
	must.OKf(t, engine.NewTemporalIdempotency(c, "", time.Hour).AbandonClaimHead(ctx, "wf-claim", "exec-1"), "AbandonClaimHead")
	if len(c.terminated) != 1 || !strings.HasPrefix(c.terminated[0], "wf-claim/exec-1:") {
		t.Fatalf("terminated = %v, want exact wf-claim/exec-1 termination", c.terminated)
	}
	// An abandon forwards the exact ids it was given; an empty execution is
	// the caller's choice (a unique token workflow id makes latest the only
	// execution) and is not guessed here.
	empty := &recordingClaimClient{}
	if err := engine.NewTemporalIdempotency(empty, "", time.Hour).AbandonClaimHead(ctx, "wf-claim", ""); err != nil {
		t.Fatalf("AbandonClaimHead empty execution: %v", err)
	}
	if len(empty.terminated) != 1 || !strings.HasPrefix(empty.terminated[0], "wf-claim/:") {
		t.Fatalf("empty-execution abandon terminated %v; want the forwarded wf-claim/ termination", empty.terminated)
	}
	if err := engine.NewTemporalIdempotency(&recordingClaimClient{terminateErr: errors.New("cluster down")}, "", time.Hour).
		AbandonClaimHead(ctx, "wf-claim", "exec-1"); err == nil {
		t.Fatal("AbandonClaimHead swallowed a termination error")
	}
}

func TestTemporalIdempotency_ClaimHeadLife(t *testing.T) {
	ctx := context.Background()
	started := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	at := started.Add(30 * time.Second)
	running := func() *workflowservice.DescribeWorkflowExecutionResponse {
		return &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
				Execution:  &commonpb.WorkflowExecution{WorkflowId: "wf-claim", RunId: "exec-1"},
				Status:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				StartTime:  timestamppb.New(started),
				FirstRunId: "exec-1",
			},
		}
	}

	t.Run("empty execution", func(t *testing.T) {
		c := &recordingClaimClient{}
		if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", ""); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
			t.Fatalf("ClaimHeadLife with empty execution = %v, want ErrClaimLifeUnreadable", err)
		}
		if len(c.described) != 0 || c.queries != 0 {
			t.Fatalf("empty execution described %v, queried %d; want no reads", c.described, c.queries)
		}
	})

	t.Run("not found", func(t *testing.T) {
		c := &recordingClaimClient{}
		if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1"); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
			t.Fatalf("ClaimHeadLife missing = %v, want ErrClaimLifeUnreadable", err)
		}
		if c.queries != 0 {
			t.Fatalf("missing claim queried %d times, want none", c.queries)
		}
	})

	t.Run("empty described execution", func(t *testing.T) {
		c := &recordingClaimClient{describe: &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
		}}
		if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1"); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
			t.Fatalf("ClaimHeadLife with no described execution = %v, want ErrClaimLifeUnreadable", err)
		}
		if c.queries != 0 {
			t.Fatalf("claim with no described execution queried %d times, want none", c.queries)
		}
	})

	t.Run("ended", func(t *testing.T) {
		ended := running()
		ended.WorkflowExecutionInfo.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		c := &recordingClaimClient{describe: ended}
		if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1"); !errors.Is(err, engine.ErrClaimEnded) {
			t.Fatalf("ClaimHeadLife ended = %v, want ErrClaimEnded", err)
		}
		if c.queries != 0 {
			t.Fatalf("ended claim queried %d times, want none", c.queries)
		}
	})

	t.Run("query failures", func(t *testing.T) {
		for name, c := range map[string]*recordingClaimClient{
			"query":  {describe: running(), queryErr: errors.New("query down")},
			"decode": {describe: running(), queryDecode: errors.New("bad life json")},
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1"); !errors.Is(err, engine.ErrClaimLifeUnreadable) {
					t.Fatalf("ClaimHeadLife query %s error = %v, want ErrClaimLifeUnreadable", name, err)
				}
			})
		}
	})

	lifeWith := func(attached bool, sealing bool) engine.ClaimLife {
		l := engine.ClaimLife{Attached: attached, TTL: 2 * time.Hour, ClaimGrace: 5 * time.Minute, Sealing: sealing}
		if attached {
			ta := at
			l.AttachedAt = &ta
		}
		return l
	}

	t.Run("attached live life anchors at AttachedAt", func(t *testing.T) {
		c := &recordingClaimClient{describe: running(), queryLife: lifeWith(true, false)}
		life, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1")
		must.OKf(t, err, "ClaimHeadLife")
		if !life.ClaimedAt.Equal(at) {
			t.Errorf("ClaimedAt = %v, want AttachedAt %v", life.ClaimedAt, at)
		}
		if want := at.Add(2 * time.Hour); !life.EarliestFree.Equal(want) {
			t.Errorf("EarliestFree = %v, want AttachedAt+TTL %v", life.EarliestFree, want)
		}
		if want := at.Add(2*time.Hour + 5*time.Minute); !life.FreeBy.Equal(want) {
			t.Errorf("FreeBy = %v, want AttachedAt+TTL+claimGrace %v", life.FreeBy, want)
		}
		if life.Reset || !life.Attached || life.Sealing {
			t.Errorf("life = %+v; want attached, not sealing, not reset", life)
		}
		if len(c.described) != 1 || c.described[0] != "exec-1" {
			t.Errorf("described %v, want exact execution exec-1", c.described)
		}
		if c.queryRunID != "exec-1" || c.queryType != engine.ClaimLifeQueryName {
			t.Errorf("query = %q/%q, want pinned exact execution exec-1 and %s", c.queryRunID, c.queryType, engine.ClaimLifeQueryName)
		}
	})

	t.Run("unattached and sealing promise no free-by", func(t *testing.T) {
		for name, tc := range map[string]struct {
			life engine.ClaimLife
		}{
			"unattached": {life: lifeWith(false, false)},
			"sealing":    {life: lifeWith(true, true)},
		} {
			t.Run(name, func(t *testing.T) {
				c := &recordingClaimClient{describe: running(), queryLife: tc.life}
				life, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1")
				must.OKf(t, err, "ClaimHeadLife")
				if !life.ClaimedAt.IsZero() || !life.EarliestFree.IsZero() || !life.FreeBy.IsZero() {
					t.Errorf("times = %v/%v/%v; want all zero with no free-by", life.ClaimedAt, life.EarliestFree, life.FreeBy)
				}
			})
		}
	})

	t.Run("default claim grace", func(t *testing.T) {
		c := &recordingClaimClient{describe: running(), queryLife: engine.ClaimLife{
			Attached: true, AttachedAt: &at, TTL: time.Hour, ClaimGrace: 0,
		}}
		life, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1")
		must.OKf(t, err, "ClaimHeadLife")
		grace := engine.ClaimKeyLife(time.Hour) - time.Hour
		if got := life.FreeBy.Sub(life.EarliestFree); got != grace {
			t.Errorf("free-by window = %v, want default claimGrace %v", got, grace)
		}
	})

	t.Run("reset", func(t *testing.T) {
		for name, mutate := range map[string]func(*workflowservice.DescribeWorkflowExecutionResponse){
			"last reset time": func(r *workflowservice.DescribeWorkflowExecutionResponse) {
				r.WorkflowExtendedInfo = &workflowpb.WorkflowExecutionExtendedInfo{
					LastResetTime: timestamppb.New(started.Add(time.Minute)),
				}
			},
			"first run id": func(r *workflowservice.DescribeWorkflowExecutionResponse) {
				r.WorkflowExecutionInfo.FirstRunId = "exec-earlier"
			},
		} {
			t.Run(name, func(t *testing.T) {
				resp := running()
				mutate(resp)
				c := &recordingClaimClient{describe: resp, queryLife: lifeWith(true, false)}
				life, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1")
				if !errors.Is(err, engine.ErrClaimReset) {
					t.Fatalf("ClaimHeadLife reset = %v, want ErrClaimReset", err)
				}
				if !life.Reset {
					t.Errorf("life.Reset = false, want true")
				}
			})
		}
	})

	t.Run("describe error", func(t *testing.T) {
		c := &recordingClaimClient{describeErr: serviceerror.NewUnavailable("down")}
		if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).ClaimHeadLife(ctx, "wf-claim", "exec-1"); err == nil || errors.Is(err, engine.ErrClaimLifeUnreadable) {
			t.Fatalf("ClaimHeadLife describe error = %v, want the wrapped cluster error", err)
		}
	})
}

// TestTemporalIdempotency_LeaseFailsClosedOnAFrozenLegacyExecution covers the
// upgrade case where an old IdempotencyClaimWorkflow execution still holds the
// fixed lease id: no engine worker polls the legacy type, so an update-with-
// start against it cannot complete and the new lease start/update fails closed.
// Once that execution is closed (after its finite timeout), a new lease starts
// as ClaimHeadWorkflow's lease-only mode.
func TestTemporalIdempotency_LeaseFailsClosedOnAFrozenLegacyExecution(t *testing.T) {
	ctx := context.Background()
	frozen := &recordingClaimClient{startErr: errors.New("update timed out against frozen legacy execution")}
	if _, err := engine.NewTemporalIdempotency(frozen, "", time.Hour).Claim(ctx, "resume-reset:k", claimOf("ork-1-1")); err == nil {
		t.Fatal("Claim attached to a frozen legacy execution; want fail closed")
	}
	// Closed legacy execution: the same call starts a fresh ClaimHeadWorkflow
	// in lease-only mode.
	closed := &recordingClaimClient{winner: claimOf("ork-1-1"), handleRunID: "lease-exec-2"}
	winner, err := engine.NewTemporalIdempotency(closed, "", time.Hour).Claim(ctx, "resume-reset:k", claimOf("ork-1-1"))
	must.OKf(t, err, "lease Claim after old close")
	if winner.RunID != "ork-1-1" || winner.Execution != "lease-exec-2" {
		t.Fatalf("lease winner = %+v; want ork-1-1/lease-exec-2", winner)
	}
	if got := closed.workflowType; got != engine.ClaimHeadWorkflowType {
		t.Fatalf("closed lease started %v, want %q (never the legacy type)", got, engine.ClaimHeadWorkflowType)
	}
	in := closed.workflowArgs[0].(engine.ClaimWorkflowInput)
	if !in.LeaseOnly || in.Protocol != engine.ClaimHeadProtocol {
		t.Errorf("lease input = %+v; want LeaseOnly with claim-head protocol", in)
	}
	if closed.startOptions.ID != engine.ClaimWorkflowID("resume-reset:k") {
		t.Errorf("lease workflow id = %q, want fixed ClaimWorkflowID(key)", closed.startOptions.ID)
	}
}
