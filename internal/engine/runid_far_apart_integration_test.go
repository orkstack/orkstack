//go:build integration

package engine_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// farApartGap is the real gap between a run's start and the second start of
// its id: bounded, and far longer than any race window.
const farApartGap = 60 * time.Second

// TestIntegration_TwoStartsOfARunIDFarApartYieldOneRun is AGENTS.md §11's two
// starts of one run ID, however far apart: a run submitted through the real
// SubmitRun path is held open (its one task sleeps), a real, bounded gap
// passes, and a second start of the same id, as a retry under its key or a
// second replica would make it, is refused; the cluster holds one execution
// of the id, the first. (controls: through the whole gap the run is seen
// open, the same execution, by a deadline loop; and during it another run is
// submitted and completes, so the system was making progress.)
func TestIntegration_TwoStartsOfARunIDFarApartYieldOneRun(t *testing.T) {
	orkflows := newDurableOrkflowStore(t)
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	namespace := routingNamespace() // a fresh name each call: kept once
	c := dialRoutingCluster(t, ctx, address, namespace)
	stop := startHelloWorkers(t, c)
	defer stop()

	starter := engine.NewTemporalStarter(c, task.DefaultQueue)
	svc := api.NewService(api.Config{Orkflows: orkflows, Runs: engine.NewRunStore(), Bus: engine.NewEventBus(), Starter: starter})
	apply := func(yaml string) {
		_, err := svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: yaml}))
		must.OKf(t, err, "Apply")
	}
	header := func(name string) string {
		return "apiVersion: orkstack/v1\nkind: Orkflow\nname: " + name + "\nversion: \"1\"\ntasks:\n"
	}
	apply(header("held-open") + "  - id: pause\n    sleep:\n      seconds: 120\n")
	apply(header("quick") + "  - id: pause\n    sleep:\n      seconds: 1\n")
	submit := func(name string) string {
		resp, err := svc.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: name}))
		must.OKf(t, err, "submit %s", name)
		return resp.Msg.GetRun().GetId()
	}
	execution := func(id string) (string, enums.WorkflowExecutionStatus) {
		d, err := describeExecution(c, ctx, id, "")
		must.OKf(t, err, "describe %s", id)
		return d.GetWorkflowExecutionInfo().GetExecution().GetRunId(), d.GetWorkflowExecutionInfo().GetStatus()
	}

	id := submit("held-open")
	started := time.Now()
	first, _ := execution(id)

	// The progress control, during the gap.
	quick := submit("quick")
	progressed := false
	for deadline := started.Add(farApartGap); time.Now().Before(deadline); {
		if exec, status := execution(id); exec != first || status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatalf("the held run is %s %v during the gap; want %s running", exec, status, first)
		}
		if _, status := execution(quick); status == enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			progressed = true
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	if !progressed {
		t.Fatalf("no other run completed during the %v gap: the system was not making progress", farApartGap)
	}

	// The second start, far apart.
	err = starter.StartRun(ctx, id, twoTaskOrkflow(), nil, defaultPlan())
	if !errors.Is(err, engine.ErrRunIDTaken) {
		t.Fatalf("a second start of %s after %v = %v, want engine.ErrRunIDTaken", id, time.Since(started), err)
	}
	if exec, status := execution(id); exec != first || status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("after the second start the run is %s %v; want the first, %s, running", exec, status, first)
	}
	// One execution of the id: visibility lags, so it is read until it
	// lists one, and any count but one when it does fails.
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: namespace, Query: fmt.Sprintf("WorkflowId = '%s'", id)})
		must.OKf(t, err, "list executions of %s", id)
		n := len(resp.GetExecutions())
		if n > 1 {
			t.Fatalf("the cluster holds %d executions of %s; want one", n, id)
		}
		if n == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the cluster's visibility never listed an execution of %s: %v", id, ctx.Err())
		case <-time.After(time.Second):
		}
	}
	must.OKf(t, c.TerminateWorkflow(ctx, id, "", "the far-apart check is done"), "end the held run")
}
