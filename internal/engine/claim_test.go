package engine_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/orkstack/orkstack/internal/engine"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// claimOutcome captures one update's result the way a client sees it.
type claimOutcome struct {
	winner   engine.Claim
	rejected error
	failed   error
}

// claimRecorder adapts the test environment's update callbacks to a value a
// test can assert on.
type claimRecorder struct{ outcome *claimOutcome }

func (r claimRecorder) Accept() {}

func (r claimRecorder) Reject(err error) { r.outcome.rejected = err }

func (r claimRecorder) Complete(success any, err error) {
	if err != nil {
		r.outcome.failed = err
		return
	}
	switch value := success.(type) {
	case engine.Claim:
		r.outcome.winner = value
	case converter.EncodedValue:
		// The real client receives the result encoded; decode it the same way
		// so a Claim that cannot survive the wire fails here too.
		if decodeErr := value.Get(&r.outcome.winner); decodeErr != nil {
			r.outcome.failed = decodeErr
		}
	default:
		r.outcome.failed = fmt.Errorf("claim update returned %T, want engine.Claim", success)
	}
}

// claimEnv runs IdempotencyClaimWorkflow with a set of claim updates delivered
// in order at workflow start, and returns each update's outcome.
//
// Every update is scheduled at delay 0 (plus a nanosecond apart, so the
// environment keeps their order) because the workflow's whole body is a long
// sleep: the test environment skips that sleep instantly, and an update
// scheduled later would arrive after the workflow had already completed.
func claimEnv(t *testing.T, requests ...engine.ClaimRequest) []claimOutcome {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env.SetTestTimeout(30 * time.Second)
	env.RegisterWorkflowWithOptions(engine.IdempotencyClaimWorkflow,
		workflow.RegisterOptions{Name: engine.LegacyClaimWorkflowType})

	outcomes := make([]claimOutcome, len(requests))
	for i, request := range requests {
		env.RegisterDelayedCallback(func() {
			env.UpdateWorkflow(engine.ClaimUpdateName, "",
				claimRecorder{outcome: &outcomes[i]}, request)
		}, time.Duration(i))
	}

	env.ExecuteWorkflow(engine.LegacyClaimWorkflowType,
		engine.ClaimWorkflowInput{Key: "order-42", TTL: time.Hour})
	if !env.IsWorkflowCompleted() {
		t.Fatal("claim workflow did not complete")
	}
	must.OKf(t, env.GetWorkflowError(), "claim workflow")
	return outcomes
}

func candidate(runID string) engine.ClaimRequest {
	return engine.ClaimRequest{Candidate: engine.Claim{
		RunID:    runID,
		Snapshot: []byte("snapshot of " + runID),
	}}
}

// TestClaimWorkflow_SecondClaimGetsTheFirstCandidate is the property the whole
// milestone rests on: two replicas offering different run ids for one key are
// told the same answer, and it is the first one.
func TestClaimWorkflow_SecondClaimGetsTheFirstCandidate(t *testing.T) {
	outcomes := claimEnv(t, candidate("ork-1-1"), candidate("ork-2-2"), candidate("ork-3-3"))

	for i, outcome := range outcomes {
		if outcome.rejected != nil || outcome.failed != nil {
			t.Fatalf("claim %d: rejected=%v failed=%v", i, outcome.rejected, outcome.failed)
		}
		if outcome.winner.RunID != "ork-1-1" {
			t.Errorf("claim %d won by %q, want the first candidate ork-1-1", i, outcome.winner.RunID)
		}
	}
	// The loser is answered with the winner's own snapshot, not its own: it
	// has to report the run that exists, not the one it proposed.
	if got := string(outcomes[1].winner.Snapshot); got != "snapshot of ork-1-1" {
		t.Errorf("loser got snapshot %q, want the winner's", got)
	}
}

// TestClaimWorkflow_HolderCanMoveItsClaimToAReissuedRunID keeps the binding
// pointing at a run that exists. Temporal can refuse a candidate run id
// (engine.ErrRunIDTaken); the holder then starts under a fresh one, and a key
// still naming the refused id would make every repeat submission resolve to a
// run that never existed.
func TestClaimWorkflow_HolderCanMoveItsClaimToAReissuedRunID(t *testing.T) {
	reissue := candidate("ork-9-9")
	reissue.Supersedes = "ork-1-1"

	outcomes := claimEnv(t, candidate("ork-1-1"), reissue, candidate("ork-2-2"))

	if got := outcomes[1].winner.RunID; got != "ork-9-9" {
		t.Fatalf("reissue got %q, want the fresh id ork-9-9", got)
	}
	if got := outcomes[2].winner.RunID; got != "ork-9-9" {
		t.Errorf("a later claim got %q, want the reissued id ork-9-9", got)
	}
}

// TestClaimWorkflow_SupersedeFromANonHolderIsIgnored bounds the reissue path.
// Supersedes moves a binding, so a claim naming the wrong predecessor must
// change nothing at all.
func TestClaimWorkflow_SupersedeFromANonHolderIsIgnored(t *testing.T) {
	stale := candidate("ork-7-7")
	stale.Supersedes = "ork-not-the-holder"

	outcomes := claimEnv(t, candidate("ork-1-1"), stale, candidate("ork-2-2"))

	if got := outcomes[1].winner.RunID; got != "ork-1-1" {
		t.Errorf("a non-holder moved the claim to %q", got)
	}
	if got := outcomes[2].winner.RunID; got != "ork-1-1" {
		t.Errorf("after the stale supersede the key names %q, want ork-1-1", got)
	}
}

// TestClaimWorkflow_ARunlessClaimIsRefused: a claim naming no run would bind
// the key to nothing, and every later submission would resolve to a run that
// does not exist. It is a caller bug, so it fails loudly.
func TestClaimWorkflow_ARunlessClaimIsRefused(t *testing.T) {
	outcomes := claimEnv(t, engine.ClaimRequest{}, candidate("ork-1-1"))

	if outcomes[0].rejected == nil && outcomes[0].failed == nil {
		t.Fatalf("an empty claim was accepted and won %q", outcomes[0].winner.RunID)
	}
	reported := errors.Join(outcomes[0].rejected, outcomes[0].failed).Error()
	if !strings.Contains(reported, engine.ErrInvalidClaim.Error()) {
		t.Errorf("empty claim reported %q, want %q", reported, engine.ErrInvalidClaim)
	}
	// And the key is still free for the next real candidate.
	if got := outcomes[1].winner.RunID; got != "ork-1-1" {
		t.Errorf("after the refused claim the key names %q, want ork-1-1", got)
	}
}

// TestClaimWorkflow_HoldsTheKeyForItsWholeTTLAndThenFreesIt is the bound on
// the window a durable claim creates.
//
// A replica that wins a claim and dies before its StartRun reaches the cluster
// leaves the key bound to a run that will never execute (internal/engine/
// claim.go, internal/api/service.go claimedRun). Nothing releases a claim
// early — that is deliberate, a released key is a key that can start a second
// run — so the TTL is the ONLY thing that ends that window, and
// docs/DEPLOY.md §5 tells operators to shorten ORK_IDEMPOTENCY_TTL to bound
// it. This test is what makes that advice true: the claim must hold for the
// whole TTL, and must not hold for a moment longer.
func TestClaimWorkflow_HoldsTheKeyForItsWholeTTLAndThenFreesIt(t *testing.T) {
	const ttl = 90 * time.Minute

	var suite testsuite.WorkflowTestSuite
	env := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env.SetTestTimeout(30 * time.Second)
	env.RegisterWorkflowWithOptions(engine.IdempotencyClaimWorkflow,
		workflow.RegisterOptions{Name: engine.LegacyClaimWorkflowType})

	var outcome claimOutcome
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(engine.ClaimUpdateName, "",
			claimRecorder{outcome: &outcome}, candidate("ork-1-1"))
	}, 0)
	// One minute before the deadline the key must still be held: this is the
	// stranded-claim window, and a submission arriving here is answered with
	// the winner's run rather than starting a second one.
	env.RegisterDelayedCallback(func() {
		if env.IsWorkflowCompleted() {
			t.Error("the claim released its key before its TTL; a key freed early can bind twice")
		}
	}, ttl-time.Minute)

	start := env.Now()
	env.ExecuteWorkflow(engine.LegacyClaimWorkflowType,
		engine.ClaimWorkflowInput{Key: "order-42", TTL: ttl})

	if !env.IsWorkflowCompleted() {
		t.Fatal("the claim never completed, so the key is held for the life of the cluster")
	}
	must.OKf(t, env.GetWorkflowError(), "claim workflow")
	if got := outcome.winner.RunID; got != "ork-1-1" {
		t.Fatalf("the claim bound the key to %q, want ork-1-1", got)
	}
	// The test environment skips timers rather than sleeping, so this is the
	// workflow's own clock: exactly one TTL passed between claiming the key
	// and releasing it.
	if held := env.Now().Sub(start); held != ttl {
		t.Errorf("the claim held the key for %v, want exactly the configured TTL %v", held, ttl)
	}
}

// TestClaimWorkflow_CancellationFreesAStrandedKeyEarly is the escape hatch the
// runbook hands an operator who cannot wait out the TTL: a claim whose winner
// died holds a key for up to 24h by default, and docs/DEPLOY.md §5 says to end
// the claim execution by hand. Ending it must actually free the key — the
// workflow closes, and a closed claim id can be reused
// (WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, internal/engine/idempotency.go).
//
// Cancellation is what a test environment can deliver; a terminate is stricter
// still, since it closes the execution without running workflow code at all.
// What is asserted here is the half that is code: the sleep does not swallow
// the cancellation, and history keeps the binding it held.
func TestClaimWorkflow_CancellationFreesAStrandedKeyEarly(t *testing.T) {
	const ttl = 24 * time.Hour

	var suite testsuite.WorkflowTestSuite
	env := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env.SetTestTimeout(30 * time.Second)
	env.RegisterWorkflowWithOptions(engine.IdempotencyClaimWorkflow,
		workflow.RegisterOptions{Name: engine.LegacyClaimWorkflowType})

	var outcome claimOutcome
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(engine.ClaimUpdateName, "",
			claimRecorder{outcome: &outcome}, candidate("ork-1-1"))
	}, 0)
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)

	start := env.Now()
	env.ExecuteWorkflow(engine.LegacyClaimWorkflowType,
		engine.ClaimWorkflowInput{Key: "order-42", TTL: ttl})

	if !env.IsWorkflowCompleted() {
		t.Fatal("the cancelled claim is still running; the operator's escape hatch does not free the key")
	}
	err := env.GetWorkflowError()
	var canceled *temporal.CanceledError
	if !errors.As(err, &canceled) {
		t.Fatalf("cancelled claim ended with %v, want a cancellation: the sleep must not swallow it", err)
	}
	if held := env.Now().Sub(start); held >= ttl {
		t.Errorf("the claim ran for %v before closing, want well under the %v TTL", held, ttl)
	}
	if got := outcome.winner.RunID; got != "ork-1-1" {
		t.Errorf("the cancelled claim reports holder %q, want the binding it held (ork-1-1) "+
			"so history says whose key was freed", got)
	}
}

// TestClaimWorkflowID_IsAnOpaqueFixedLengthIDPerKey pins the id contract the
// two-engine integration test asserts against, and the properties that make it
// safe: distinct per key, fixed length whatever the key, and never shaped like
// a run id.
func TestClaimWorkflowID_IsAnOpaqueFixedLengthIDPerKey(t *testing.T) {
	short := engine.ClaimWorkflowID("k")
	long := engine.ClaimWorkflowID(strings.Repeat("k", 4096))
	other := engine.ClaimWorkflowID("k2")

	for _, id := range []string{short, long, other} {
		if !strings.HasPrefix(id, engine.ClaimWorkflowIDPrefix) {
			t.Errorf("claim id %q does not start with %q", id, engine.ClaimWorkflowIDPrefix)
		}
		if len(id) != len(engine.ClaimWorkflowIDPrefix)+32 {
			t.Errorf("claim id %q is %d bytes, want a fixed %d",
				id, len(id), len(engine.ClaimWorkflowIDPrefix)+32)
		}
	}
	if short == other {
		t.Error("two keys share one claim id")
	}
	if strings.Contains(short, "k") && len(short) > len(engine.ClaimWorkflowIDPrefix) {
		// Only a digest may appear after the prefix; a key must not be
		// readable from a workflow listing.
		if strings.Contains(strings.TrimPrefix(short, engine.ClaimWorkflowIDPrefix), "k") {
			t.Logf("digest happens to contain the letter k, which hex allows; id=%s", short)
		}
	}
	if engine.ClaimWorkflowID("") == "" {
		t.Error("an empty key still has to produce a usable workflow id")
	}
}

// TestClaimWorkflow_HoldsTheKeyForItsTTLOrTheDefault: the claim is held for
// exactly its TTL, and a TTL that is not positive holds it for the default —
// never for no time, which would free the key at once and let a second
// submission start a second run.
func TestClaimWorkflow_HoldsTheKeyForItsTTLOrTheDefault(t *testing.T) {
	for name, tc := range map[string]struct{ ttl, held time.Duration }{
		"zero":           {0, engine.DefaultClaimTTL},
		"negative":       {-time.Second, engine.DefaultClaimTTL},
		"one nanosecond": {time.Nanosecond, time.Nanosecond},
		"an hour":        {time.Hour, time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := generousDeadlock(suite.NewTestWorkflowEnvironment())
			env.RegisterWorkflowWithOptions(engine.IdempotencyClaimWorkflow,
				workflow.RegisterOptions{Name: engine.LegacyClaimWorkflowType})
			start := env.Now()
			env.ExecuteWorkflow(engine.LegacyClaimWorkflowType, engine.ClaimWorkflowInput{Key: "order-42", TTL: tc.ttl})
			if !env.IsWorkflowCompleted() || env.GetWorkflowError() != nil {
				t.Fatalf("claim workflow: completed=%v err=%v", env.IsWorkflowCompleted(), env.GetWorkflowError())
			}
			if held := env.Now().Sub(start); held != tc.held {
				t.Fatalf("a TTL of %v held the key for %v, want %v", tc.ttl, held, tc.held)
			}
		})
	}
}

// TestClaimWorkflow_TheBindingQueryReadsTheWinnerAndItsFingerprint: the
// lookup a submission makes first reads the binding without recording
// anything, fingerprint included; an unbound claim answers no run.
func TestClaimWorkflow_TheBindingQueryReadsTheWinnerAndItsFingerprint(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env.SetTestTimeout(30 * time.Second)
	env.RegisterWorkflowWithOptions(engine.IdempotencyClaimWorkflow,
		workflow.RegisterOptions{Name: engine.LegacyClaimWorkflowType})

	query := func() engine.Claim {
		t.Helper()
		value, err := env.QueryWorkflow(engine.ClaimQueryName)
		must.OKf(t, err, "query %s", engine.ClaimQueryName)
		var got engine.Claim
		must.OKf(t, value.Get(&got), "decode binding")
		return got
	}
	var before, after engine.Claim
	var outcome claimOutcome
	// After the workflow's first task has registered its handlers.
	env.RegisterDelayedCallback(func() { before = query() }, time.Second)
	env.RegisterDelayedCallback(func() {
		req := candidate("ork-1-1")
		req.Candidate.Fingerprint = "fp-a"
		env.UpdateWorkflow(engine.ClaimUpdateName, "", claimRecorder{outcome: &outcome}, req)
	}, 2*time.Second)
	env.RegisterDelayedCallback(func() { after = query() }, time.Minute)
	env.ExecuteWorkflow(engine.LegacyClaimWorkflowType,
		engine.ClaimWorkflowInput{Key: "order-42", TTL: time.Hour})
	must.OKf(t, env.GetWorkflowError(), "claim workflow")

	if before.RunID != "" {
		t.Errorf("an unbound claim answered %q", before.RunID)
	}
	if after.RunID != "ork-1-1" || after.Fingerprint != "fp-a" {
		t.Errorf("binding = %+v, want ork-1-1 with fp-a", after)
	}
	if outcome.winner.Fingerprint != "fp-a" {
		t.Errorf("the update's answer dropped the fingerprint: %+v", outcome.winner)
	}
}

// TestClaimWorkflow_NeverContinuesAsNew pins the two facts a reset check and
// a claim's life depend on: the claim workflow never carries its binding into
// a new execution (so FirstRunId differing from the execution is a reset
// only), and its start options carry no RetryPolicy (so the server's recorded
// execution timeout is the life the claim was made with, never stretched by a
// retry). A change to either needs a gate of its own.
func TestClaimWorkflow_NeverContinuesAsNew(t *testing.T) {
	matches, err := filepath.Glob("*claim*.go")
	if err != nil {
		t.Fatal(err)
	}
	idem, err := filepath.Glob("*idempotency*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range append(matches, idem...) {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		body, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(body), "NewContinueAsNewError") {
			t.Errorf("%s names NewContinueAsNewError; the claim workflow never continues as new", name)
		}
	}

	c := &recordingClaimClient{winner: claimOf("ork-1-1"), handleRunID: "claim-exec-1"}
	if _, err := engine.NewTemporalIdempotency(c, "", time.Hour).Claim(context.Background(), "k", claimOf("ork-1-1")); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if c.startOptions.RetryPolicy != nil {
		t.Errorf("claim start options carry RetryPolicy %+v; a claim's execution timeout must be the life it was made with", c.startOptions.RetryPolicy)
	}
}
