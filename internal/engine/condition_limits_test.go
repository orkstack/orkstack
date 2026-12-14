package engine_test

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// startStoredCondition runs a definition whose condition never met the
// validator, as a definition applied before the limits did not: it compiles a
// valid one and swaps the condition into the stored proto.
func startStoredCondition(t *testing.T, runID, condition string) *harness {
	t.Helper()
	h := newHarness(t, nil, okTask)
	wf := compile(t, brokenConditionDocument)
	for _, task := range wf.GetTasks() {
		if task.GetId() == "broken" {
			task.Condition = condition
		}
	}
	h.env.ExecuteWorkflow(engine.RunWorkflow, runID, wf, payload(t, map[string]any{"a": "x", "b": 1}), defaultPlan(), (*orkstackv1.RunContinuation)(nil))
	return h
}

// A definition applied before the limits and submitted after them fails its
// condition, with the reason in its words, and runs nothing past it.
func TestRunWorkflow_AStoredConditionPastTheLimitsFailsItsTask(t *testing.T) {
	for name, condition := range map[string]string{
		"function outside the list": `{{ printf "%100000d" 1 }}`,
		"range":                     `{{ range 100000000 }}{{ end }}`,
		"over the length limit":     strings.Repeat("{{if true}}", 8000) + strings.Repeat("{{end}}", 8000),
	} {
		t.Run(name, func(t *testing.T) {
			h := startStoredCondition(t, "run-stored-condition", condition)
			run := runOf(t, h, "run-stored-condition")
			if run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
				t.Fatalf("status = %v, want FAILED; error %v", run.GetStatus(), run.GetError())
			}
			if msg := run.GetError().GetMessage(); !strings.Contains(msg, "condition not allowed") && !strings.Contains(msg, "template too long") {
				t.Errorf("message = %q, want the condition limit named", msg)
			}
			for _, id := range h.taskOrder() {
				if id == "broken" || id == "after" {
					t.Errorf("task %q ran past the refused condition: %v", id, h.taskOrder())
				}
			}
		})
	}
}
