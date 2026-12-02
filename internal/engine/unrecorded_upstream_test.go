package engine_test

import (
	"testing"

	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/task"
)

// TestRunWorkflow_ATaskRowNamesTheUnrecordedUpstream: a task refused because
// a task it follows has no result on record names that task on its row,
// from the attempt's failure detail; a value that is not a task id, and the
// same field on another failure, name nothing.
func TestRunWorkflow_ATaskRowNamesTheUnrecordedUpstream(t *testing.T) {
	for _, tc := range []struct {
		name, reason, upstream, want string
	}{
		{"named", identity.ReasonRequiredResultNotRecorded, "approve", "approve"},
		{"not a task id", identity.ReasonRequiredResultNotRecorded, "Approve!", ""},
		{"another failure", "VALUES_MISSING", "approve", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil, func(in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
				detail := &orkstackv1.ActivityFailureDetail{ReasonCode: tc.reason,
					Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR, UnrecordedUpstream: tc.upstream}
				return nil, temporal.NewNonRetryableApplicationError(tc.reason+": refused", task.CategoryInfrastructureError, nil, detail)
			})
			h.start(t, "ork-upstream-1", dispatchDocument, nil)
			run, ok := h.store.Get("ork-upstream-1")
			if !ok {
				t.Fatal("the failed run was never projected")
			}
			for _, row := range run.GetTaskRuns() {
				if row.GetTaskId() == "build" && row.GetUnrecordedUpstream() != tc.want {
					t.Fatalf("the row names %q, want %q", row.GetUnrecordedUpstream(), tc.want)
				}
			}
		})
	}
}
