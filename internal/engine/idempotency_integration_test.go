//go:build integration

package engine_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// claimNamespace is the Temporal namespace these tests use. AGENTS.md §11.1: a
// namespace is a hard partition, and these tests count executions inside it,
// so they must not share one with another agent's runs.
//
// ORK_TEMPORAL_NAMESPACE, when set, is the prefix this process extends: test
// processes run concurrently (AGENTS.md §11.1), and the one namespace a slot
// or an operator names is shared by every process started under it.
func claimNamespace() string {
	base := os.Getenv("ORK_TEMPORAL_NAMESPACE")
	if base == "" {
		base = "ork"
	}
	return fmt.Sprintf("%s-idempotency-%d", base, os.Getpid())
}

// claimQueue names a queue only this test's worker polls, so no other engine
// can execute its claims.
func claimQueue() string {
	return fmt.Sprintf("ork-claim-%d-%d", os.Getpid(), time.Now().UnixNano())
}

// dialClaimCluster connects to a real Temporal, provisioning the isolated
// namespace, and skips cleanly when no cluster is there.
func dialClaimCluster(t *testing.T, ctx context.Context) client.Client {
	t.Helper()
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()

	namespace := claimNamespace()
	bootstrap, err := client.DialContext(ctx, engine.ClientOptions(client.Options{
		HostPort:  address,
		Namespace: client.DefaultNamespace,
	}, nil))
	if err != nil {
		infraAbsent(t, "cannot dial temporal at %s: %v", address, err)
	}
	if err := task.EnsureNamespace(ctx, bootstrap, namespace); err != nil {
		bootstrap.Close()
		t.Fatalf("provision namespace %q: %v", namespace, err)
	}
	bootstrap.Close()

	// A freshly registered namespace is not immediately visible to the
	// frontend's namespace cache, so the first dial is retried rather than
	// failed.
	deadline := time.Now().Add(30 * time.Second)
	for {
		c, err := client.DialContext(ctx, engine.ClientOptions(client.Options{HostPort: address, Namespace: namespace}, nil))
		if err == nil {
			if _, probe := c.DescribeTaskQueue(ctx, claimQueue(), 0); probe == nil {
				t.Cleanup(c.Close)
				return c
			}
			c.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("namespace %q did not become usable: %v", namespace, err)
		}
		time.Sleep(time.Second)
	}
}

// startClaimWorker hosts ClaimHeadWorkflow and its claim head release
// activity on a private queue, which is what `ork` does on its own run
// worker. The release activity gets an empty in-memory head store: these
// tests assert claim bindings, not head slots, so a release is a no-op.
func startClaimWorker(t *testing.T, c client.Client, queue string) {
	t.Helper()
	w := worker.New(c, queue, worker.Options{
		DisableRegistrationAliasing: true,
		LocalActivityWorkerOnly:     true,
	})
	engine.RegisterWorkflows(w)
	engine.RegisterClaimActivities(w, artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS()))
	must.OKf(t, w.Start(), "start claim worker")
	t.Cleanup(w.Stop)
}

// claimKey names a key unique to this test run, so a rerun starts unbound.
func claimKey(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("claim-%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())
}

// TestIntegration_ConcurrentClaimsConvergeOnOneRun is the claim round trip
// against the real server: many callers offering different candidate run ids for one key
// at the same instant are all told the same answer, and the cluster holds one
// claim.
//
// Each caller has its own TemporalIdempotency, which is what a replica is at
// this layer: they share nothing but the cluster.
func TestIntegration_ConcurrentClaimsConvergeOnOneRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	c := dialClaimCluster(t, ctx)

	queue := claimQueue()
	startClaimWorker(t, c, queue)

	key := claimKey(t)
	claimID := engine.ClaimWorkflowID(key)
	t.Cleanup(func() {
		_ = c.TerminateWorkflow(context.Background(), claimID, "", "m8.2 claim test cleanup")
	})

	const callers = 16
	winners := make([]engine.Claim, callers)
	candidates := make([]string, callers)
	failures := make([]error, callers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range callers {
		candidates[i] = engine.NewRunID()
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			idempotency := engine.NewTemporalIdempotency(c, queue, time.Hour)
			<-start
			winner, err := idempotency.Claim(ctx, key, engine.Claim{
				RunID:    candidates[i],
				Snapshot: []byte("snapshot of " + candidates[i]),
			})
			winners[i], failures[i] = winner, err
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range failures {
		must.OKf(t, err, "caller %d", i)
	}
	winner := winners[0]
	for i, got := range winners {
		if got.RunID != winner.RunID {
			t.Fatalf("caller %d was told run %q, caller 0 was told %q: the key named two runs",
				i, got.RunID, winner.RunID)
		}
		if string(got.Snapshot) != "snapshot of "+winner.RunID {
			t.Errorf("caller %d got snapshot %q, want the winner's", i, string(got.Snapshot))
		}
	}
	if !contains(candidates, winner.RunID) {
		t.Fatalf("the winning run %q was offered by nobody", winner.RunID)
	}
	t.Logf("%d concurrent callers converged on run %s at claim %s", callers, winner.RunID, claimID)

	// One claim, not one per caller.
	executions := countExecutions(ctx, t, c, fmt.Sprintf("WorkflowId = %q", claimID))
	if executions != 1 {
		t.Fatalf("claim id %s names %d executions, want exactly one", claimID, executions)
	}

	// A repeat after the race still gets the same answer: the claim is held,
	// never released, which is what keeps a failed start deduplicated too.
	repeat, err := engine.NewTemporalIdempotency(c, queue, time.Hour).
		Claim(ctx, key, engine.Claim{RunID: engine.NewRunID()})
	must.OKf(t, err, "repeat claim")
	if repeat.RunID != winner.RunID {
		t.Errorf("a later claim got %q, want the holder %q", repeat.RunID, winner.RunID)
	}
}

// TestIntegration_ClaimFollowsAReissuedRunID is the reissue path on the real
// server: the holder moves its own binding, and a caller that is not the
// holder cannot.
func TestIntegration_ClaimFollowsAReissuedRunID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	c := dialClaimCluster(t, ctx)

	queue := claimQueue()
	startClaimWorker(t, c, queue)

	key := claimKey(t)
	t.Cleanup(func() {
		_ = c.TerminateWorkflow(context.Background(), engine.ClaimWorkflowID(key), "",
			"m8.2 claim test cleanup")
	})
	idempotency := engine.NewTemporalIdempotency(c, queue, time.Hour)

	held := engine.NewRunID()
	if _, err := idempotency.Claim(ctx, key, engine.Claim{RunID: held}); err != nil {
		t.Fatalf("first claim: %v", err)
	}

	// A stranger cannot take the binding over.
	if err := idempotency.Rebind(ctx, key, engine.Claim{RunID: engine.NewRunID()},
		"ork-not-the-holder"); err == nil {
		t.Fatal("a non-holder moved the claim")
	}

	reissued := engine.NewRunID()
	must.OKf(t, idempotency.Rebind(ctx, key, engine.Claim{RunID: reissued}, held), "rebind")
	after, err := idempotency.Claim(ctx, key, engine.Claim{RunID: engine.NewRunID()})
	must.OKf(t, err, "claim after rebind")
	if after.RunID != reissued {
		t.Errorf("the key names %q, want the reissued run %q", after.RunID, reissued)
	}
}

// countExecutions returns how many executions a visibility query matches,
// polling because standard visibility is updated asynchronously.
func countExecutions(ctx context.Context, t *testing.T, c client.Client, query string) int {
	t.Helper()
	namespace := claimNamespace()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var total int
		var token []byte
		for {
			resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Namespace:     namespace,
				Query:         query,
				NextPageToken: token,
			})
			must.OKf(t, err, "ListWorkflow(%s)", query)
			total += len(resp.GetExecutions())
			token = resp.GetNextPageToken()
			if len(token) == 0 {
				break
			}
		}
		if total > 0 || time.Now().After(deadline) {
			return total
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// TestIntegration_Idempotency_OnlyAResetClaimIsFenced: an ordinary claim's
// execution reads as not reset; the same claim reset with the cluster's own
// tooling to the WorkflowTaskCompleted that accepted its update keeps its
// binding and reads CLAIM_RESET, so a start under it is refused.
func TestIntegration_Idempotency_OnlyAResetClaimIsFenced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	c := dialClaimCluster(t, ctx)
	queue := claimQueue()
	startClaimWorker(t, c, queue)

	key := claimKey(t)
	claimID := engine.ClaimWorkflowID(key)
	t.Cleanup(func() {
		_ = c.TerminateWorkflow(context.Background(), claimID, "", "E140 reset test cleanup")
	})
	idem := engine.NewTemporalIdempotency(c, queue, time.Hour)
	candidate := engine.NewRunID()
	ordinary, err := idem.Claim(ctx, key, engine.Claim{RunID: candidate})
	must.OKf(t, err, "Claim")
	if ordinary.Execution == "" {
		t.Fatal("Claim returned no execution id")
	}
	if _, _, _, err := idem.ClaimLifeOf(ctx, key, ordinary.Execution); err != nil {
		t.Fatalf("an ordinary fresh claim read CLAIM_RESET or unreadable: %v", err)
	}

	// Find the WorkflowTaskCompleted that carried the update, so the binding
	// survives the reset.
	var resetEvent int64
	iter := c.GetWorkflowHistory(ctx, claimID, ordinary.Execution, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		must.OKf(t, err, "read claim history")
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetEvent = event.GetEventId()
		}
	}
	if resetEvent == 0 {
		t.Fatal("the claim history held no WorkflowTaskCompleted event to reset to")
	}
	reset, err := c.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 claimNamespace(),
		WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: claimID, RunId: ordinary.Execution},
		Reason:                    "E140 reset claim test",
		WorkflowTaskFinishEventId: resetEvent,
		RequestId:                 fmt.Sprintf("reset-claim-%d-%d", os.Getpid(), time.Now().UnixNano()),
	})
	must.OKf(t, err, "ResetWorkflowExecution")
	if reset.GetRunId() == "" || reset.GetRunId() == ordinary.Execution {
		t.Fatalf("reset run id = %q, want a new execution beside %q", reset.GetRunId(), ordinary.Execution)
	}

	deadline := time.Now().Add(30 * time.Second)
	var binding engine.Claim
	for {
		b, bound, lerr := idem.Lookup(ctx, key)
		if lerr == nil && bound && b.Execution == reset.GetRunId() {
			binding = b
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reset claim never became readable: binding=%+v bound=%v err=%v", b, bound, lerr)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if binding.RunID != candidate {
		t.Fatalf("reset claim binding = %q, want the surviving candidate %q", binding.RunID, candidate)
	}
	if _, _, _, err := idem.ClaimLifeOf(ctx, key, binding.Execution); !errors.Is(err, engine.ErrClaimReset) {
		t.Fatalf("ClaimLifeOf of the reset claim = %v, want ErrClaimReset", err)
	}
	if _, _, _, err := idem.ClaimLifeOf(ctx, key, ordinary.Execution); !errors.Is(err, engine.ErrClaimEnded) && !errors.Is(err, engine.ErrClaimReset) {
		t.Fatalf("ClaimLifeOf of the reset base = %v, want ErrClaimEnded or ErrClaimReset", err)
	}
}

// TestIntegration_Idempotency_AKeyFreesNoLaterThanTheInstantItsAnswerNamed:
// an unstarted claim's answer names earliestFree and freeBy; the key is free
// no earlier than earliestFree and no later than freeBy.
func TestIntegration_Idempotency_AKeyFreesNoLaterThanTheInstantItsAnswerNamed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	c := dialClaimCluster(t, ctx)
	queue := claimQueue()
	startClaimWorker(t, c, queue)

	key := claimKey(t)
	claimID := engine.ClaimWorkflowID(key)
	t.Cleanup(func() {
		_ = c.TerminateWorkflow(context.Background(), claimID, "", "E140 key-free test cleanup")
	})
	const ttl = 2 * time.Second
	idem := engine.NewTemporalIdempotency(c, queue, ttl)
	claim, err := idem.Claim(ctx, key, engine.Claim{RunID: engine.NewRunID()})
	must.OKf(t, err, "Claim")
	_, earliestFree, freeBy, err := idem.ClaimLifeOf(ctx, key, claim.Execution)
	must.OKf(t, err, "ClaimLifeOf")
	if earliestFree.IsZero() || freeBy.IsZero() || !freeBy.After(earliestFree) {
		t.Fatalf("claim life = earliestFree %v, freeBy %v; want a bounded life", earliestFree, freeBy)
	}
	var freed time.Time
	for {
		_, bound, lerr := idem.Lookup(ctx, key)
		if lerr == nil && !bound {
			freed = time.Now()
			break
		}
		if time.Now().After(freeBy.Add(30 * time.Second)) {
			t.Fatalf("the key did not free by freeBy %v (now %v, lookup err %v)", freeBy, time.Now(), lerr)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if freed.Before(earliestFree) {
		t.Fatalf("the key freed at %v, before the answer's earliest free instant %v", freed, earliestFree)
	}
	if freed.After(freeBy) {
		t.Fatalf("the key freed at %v, after the answer's free-by instant %v", freed, freeBy)
	}
}
