package engine_test

import (
	"context"
	"errors"
	"testing"

	"go.temporal.io/sdk/testsuite"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

const failFastDocument = `
apiVersion: orkstack/v1
kind: Orkflow
name: fail-fast
tasks:
  - id: bad
    uses: shell
    with: {op: exec}
  - id: slow
    uses: shell
    with: {op: exec}
`

// TestRun_ACollectThatReturnsAnErrorWhileTheRunIsEndingIsLogged: "bad" fails
// while "slow" is in flight, so the run ends and cancels "slow". Collecting
// "slow" returns its cancellation. The run is already ending and cannot act on
// it, but it must be in the log, naming the run and the task, never dropped.
func TestRun_ACollectThatReturnsAnErrorWhileTheRunIsEndingIsLogged(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	logs := &lineLogger{}
	suite.SetLogger(logs)
	h := newHarnessCtx(t, &suite, func(ctx context.Context, in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
		if in.GetTaskId() == "bad" {
			return nil, errors.New("bad failed")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	h.env.ExecuteWorkflow(engine.RunWorkflow, "ork-cancel-collect", compile(t, failFastDocument),
		payload(t, nil), defaultPlan(), (*orkstackv1.RunContinuation)(nil))
	if !h.env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	lines := logs.only("a task the run was ending was canceled")
	if len(lines) != 1 {
		t.Fatalf("logged %d lines for the dropped collect, want 1 (log: %v)", len(lines), logs.lines)
	}
	if got := lines[0].field("task_id"); got != "slow" {
		t.Errorf("task_id = %v, want slow", got)
	}
	if got := lines[0].field("run_id"); got != "ork-cancel-collect" {
		t.Errorf("run_id = %v, want ork-cancel-collect", got)
	}
}
