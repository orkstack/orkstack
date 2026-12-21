//go:build integration

package engine_test

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// heldClaimTTL is the key's TTL: seconds, so the hold below outlasts it.
const heldClaimTTL = 5 * time.Second

// keyedTestCapabilities answers the API's keyed capability guard: every live
// engine process advertises idempotency-head-1.
type keyedTestCapabilities struct{}

func (keyedTestCapabilities) MissingCapability(context.Context, string, engine.CapabilityScope) ([]string, error) {
	return nil, nil
}

func (keyedTestCapabilities) MissingEngineCapability(context.Context, string) ([]string, error) {
	return nil, nil
}

// TestIntegration_AKeyedRunWhoseFirstTaskIsHeldBackCompletes is AGENTS.md
// §11's run submitted under a key whose first workflow task is held back
// (proof-plan "the false-positive twin"): the real SubmitRun path starts the
// run under its key while no worker polls the run's channel, so its first
// workflow task waits, past the key's TTL. A retry under the key while it is
// bound is answered with that run and starts none; once a worker polls,
// after the TTL, the run completes: nothing in a run reads a clock against
// its submission. (A retry after the TTL starts a new run: a key is bound
// for its TTL, docs/LIMITATIONS.md.) The claims run on a
// queue of their own, which a claim worker polls throughout. (controls: the
// run is in the cluster, running, with no workflow task completed, for the
// whole hold; and after it, the run's history shows its first workflow task
// completed only once the worker started.)
func TestIntegration_AKeyedRunWhoseFirstTaskIsHeldBackCompletes(t *testing.T) {
	orkflows := newDurableOrkflowStore(t)
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c := dialRoutingCluster(t, ctx, address, routingNamespace())

	claims := claimQueue()
	startClaimWorker(t, c, claims)
	svc := api.NewService(api.Config{
		Orkflows:     orkflows,
		Runs:         engine.NewRunStore(),
		Bus:          engine.NewEventBus(),
		Starter:      engine.NewTemporalStarter(c, task.DefaultQueue),
		Idempotency:  engine.NewTemporalIdempotency(c, claims, heldClaimTTL),
		Capabilities: keyedTestCapabilities{},
	})
	source, err := os.ReadFile("../../internal/dsl/testdata/orkflows/hello.ork.yaml")
	must.OKf(t, err, "read example")
	_, err = svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: string(source)}))
	must.OKf(t, err, "Apply")
	submit := func(key string) string {
		t.Helper()
		resp, err := svc.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: key}))
		must.OKf(t, err, "SubmitRun under %s", key)
		return resp.Msg.GetRun().GetId()
	}
	key := "held-" + claims
	submitted := time.Now()
	id := submit(key)

	// held reports the run in the cluster, running, its first workflow task
	// not yet completed.
	held := func() (bool, string) {
		d, err := describeExecution(c, ctx, id, "")
		if err != nil {
			return false, err.Error()
		}
		if s := d.GetWorkflowExecutionInfo().GetStatus(); s != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return false, s.String()
		}
		return completedWorkflowTasks(ctx, t, c, id) == 0, "a workflow task completed"
	}
	// The hold: until the key's TTL has passed, the run is held every time
	// it is looked at; half way, while the key is bound, a retry under it is
	// answered with the run.
	retried := false
	for deadline := submitted.Add(heldClaimTTL + 2*time.Second); time.Now().Before(deadline); {
		if !retried && time.Since(submitted) >= heldClaimTTL/2 {
			if again := submit(key); again != id {
				t.Fatalf("a retry under the key while it is bound was answered with %s, not its run %s", again, id)
			}
			retried = true
		}
		if ok, why := held(); !ok {
			t.Fatalf("the run is not held back: %s", why)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	if !retried {
		t.Fatal("the hold ended before the retry under the key")
	}
	if ok, why := held(); !ok {
		t.Fatalf("the retry moved the held run: %s", why)
	}

	// Now a worker polls: the run completes.
	stopWorkers := startHelloWorkers(t, c)
	defer stopWorkers()
	for {
		d, err := describeExecution(c, ctx, id, "")
		must.OKf(t, err, "describe %s", id)
		switch s := d.GetWorkflowExecutionInfo().GetStatus(); s {
		case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
			if completedWorkflowTasks(ctx, t, c, id) == 0 {
				t.Fatal("the run completed with no workflow task completed")
			}
			return
		case enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
		default:
			t.Fatalf("the held run ended %v once a worker polled", s)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the held run never completed once a worker polled: %v", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// completedWorkflowTasks counts the workflow tasks run id's history says
// completed.
func completedWorkflowTasks(ctx context.Context, t *testing.T, c client.Client, id string) int {
	t.Helper()
	n := 0
	for it := c.GetWorkflowHistory(ctx, id, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); it.HasNext(); {
		e, err := it.Next()
		must.OKf(t, err, "history of %s", id)
		if e.GetEventType() == enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			n++
		}
	}
	return n
}

// startHelloWorkers starts what TestIntegration_HelloOrkRunSucceedsOnRealTemporal
// runs a run with: the engine's workflow worker, a stub Orker answering
// every task, and the projection worker.
func startHelloWorkers(t *testing.T, c client.Client) func() {
	t.Helper()
	runWorker := worker.New(c, task.DefaultQueue, worker.Options{DisableRegistrationAliasing: true, LocalActivityWorkerOnly: true})
	engine.RegisterWorkflows(runWorker)
	snapshots := newTestSnapshotStore()
	runWorker.RegisterActivityWithOptions(engine.NewSnapshotActivities(snapshots).WriteSnapshot,
		activity.RegisterOptions{Name: engine.ActivityWriteSnapshot})
	taskWorker := worker.New(c, task.DefaultQueue, worker.Options{DisableRegistrationAliasing: true, DisableWorkflowWorker: true})
	taskWorker.RegisterActivityWithOptions(func(_ context.Context, in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
		return &orkstackv1.ExecuteTaskResult{TaskId: in.TaskId, ValuesJson: valuesJSON(map[string]any{"ok": true})}, nil
	}, activity.RegisterOptions{Name: task.ActivityExecuteTask})
	eventWorker := worker.New(c, engine.EventQueue, worker.Options{DisableRegistrationAliasing: true, DisableWorkflowWorker: true})
	eventWorker.RegisterActivityWithOptions(engine.NewEventActivities(engine.NewEventBus(), engine.NewRunStore()).WithSnapshotStore(snapshots).PublishEvent,
		activity.RegisterOptions{Name: engine.ActivityPublishEvent})
	for _, w := range []worker.Worker{runWorker, taskWorker, eventWorker} {
		must.OKf(t, w.Start(), "start a worker")
	}
	return func() {
		for _, w := range []worker.Worker{eventWorker, taskWorker, runWorker} {
			w.Stop()
		}
	}
}
