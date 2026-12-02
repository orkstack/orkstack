package engine_test

import (
	"context"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

const runRootConditionDocument = `apiVersion: orkstack/v1
kind: Orkflow
name: by-origin
version: "1"
tasks:
  - id: scheduled
    uses: shell
    condition: '{{ eq .run.origin.kind "SCHEDULE" }}'
    with: { op: eval, command: ["true"] }
  - id: triggered
    uses: shell
    condition: '{{ eq .run.origin.kind "TRIGGER" }}'
    with: { op: eval, command: ["true"] }
`

// TestRunWorkflow_ConditionBranchesOnTheRunsOrigin: a condition reads the
// run's origin kind from its plan, so a triggered run skips the task meant for
// a schedule's fire and runs the one meant for it.
func TestRunWorkflow_ConditionBranchesOnTheRunsOrigin(t *testing.T) {
	h := newEachHarness(t, func(_ context.Context, in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
		return itemResult(in), nil
	})
	plan := defaultPlan()
	plan.CommitRoot = "mem://commits"
	plan.Origin = &engine.RunOrigin{Kind: "RUN_ORIGIN_KIND_TRIGGER", ID: "trg-1", Reference: "SCHEDULE"}
	h.env.ExecuteWorkflow(engine.RunWorkflow, "run-origin", compile(t, runRootConditionDocument), payload(t, nil), plan,
		(*orkstackv1.RunContinuation)(nil))
	if !h.env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	run, ok := h.store.Get("run-origin")
	if !ok || run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("run = %v", run)
	}
	for id, want := range map[string]orkstackv1.Status{
		"scheduled": orkstackv1.Status_STATUS_SKIPPED,
		"triggered": orkstackv1.Status_STATUS_SUCCEEDED,
	} {
		if got := taskRunOf(t, run, id).GetStatus(); got != want {
			t.Errorf("task %s = %v, want %v", id, got, want)
		}
	}
}
