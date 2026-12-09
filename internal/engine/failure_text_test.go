package engine_test

import (
	"errors"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
)

// temporalWords are what the cluster's SDK writes around an activity's own
// error: the activity wrapper with its event ids and worker identity, and the
// application error's type and retryable flag. None is OrkStack's vocabulary
// (AGENTS.md §7), and none may reach a run's or a task's error, or an event.
var temporalWords = []string{"activity error", "scheduledEventID", "startedEventID", "identity:", "ExecuteTask", "(type: ", "retryable: "}

func assertNoTemporalWords(t *testing.T, where, text string) {
	t.Helper()
	for _, word := range temporalWords {
		if strings.Contains(text, word) {
			t.Errorf("%s = %q, carries the cluster's %q", where, text, word)
		}
	}
}

// A failed task's error, the run's error built from it, and every event the
// run published say what failed in OrkStack's own words: the Orker's sentence,
// never the wrapper the cluster's SDK puts around it.
func TestRunWorkflow_AFailedTaskIsRecordedInItsOwnWordsWithoutTheClustersWrapper(t *testing.T) {
	const document = `
apiVersion: orkstack/v1
kind: Orkflow
name: own-words
tasks:
  - id: doomed
    uses: shell
    with: {command: "exit 4"}
  - id: after
    uses: shell
    needs: [doomed]
    with: {command: "true"}
`
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"an Orker's failure with its detail": {
			err: temporal.NewNonRetryableApplicationError("task \"doomed\": the container exited 4", task.CategoryActivityFailed, nil,
				&orkstackv1.ActivityFailureDetail{ReasonCode: "CONTAINER_EXIT_NONZERO", ExitCode: 4, OrkerId: "orker-7"}),
			want: "task \"doomed\": the container exited 4",
		},
		"a failure with a cause of its own": {
			err:  temporal.NewNonRetryableApplicationError("the store refused the commit", task.CategoryInfrastructureError, errors.New("503 slow down")),
			want: "the store refused the commit: 503 slow down",
		},
		"a plain error": {
			err:  temporal.NewNonRetryableApplicationError("workload exited 1", "", nil),
			want: "workload exited 1",
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil, func(*orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
				return nil, tc.err
			})
			const runID = "run-own-words"
			h.env.ExecuteWorkflow(engine.RunWorkflow, runID,
				compile(t, document), payload(t, nil), defaultPlan(), (*orkstackv1.RunContinuation)(nil))
			if h.env.GetWorkflowError() == nil {
				t.Fatal("workflow error = nil, want the task's failure")
			}
			stored, ok := h.store.Get(runID)
			if !ok {
				t.Fatal("run read model was not populated")
			}
			doomed := taskRunOf(t, stored, "doomed")
			if got := doomed.GetError().GetMessage(); got != tc.want {
				t.Errorf("task error message = %q, want %q", got, tc.want)
			}
			if got := stored.GetError().GetMessage(); !strings.Contains(got, tc.want) {
				t.Errorf("run error message = %q, want it to hold %q", got, tc.want)
			}
			for _, row := range stored.GetTaskRuns() {
				assertNoTemporalWords(t, "task "+row.GetTaskId()+" error message", row.GetError().GetMessage())
				assertNoTemporalWords(t, "task "+row.GetTaskId()+" error details", row.GetError().GetDetails())
			}
			assertNoTemporalWords(t, "run error message", stored.GetError().GetMessage())
			assertNoTemporalWords(t, "run error details", stored.GetError().GetDetails())
			var sawFailure bool
			for _, event := range h.bus.Events(runID, 0) {
				assertNoTemporalWords(t, event.GetType().String()+" message", event.GetMessage())
				if event.GetType() == orkstackv1.EventType_EVENT_TYPE_TASK_FAILED && strings.Contains(event.GetMessage(), tc.want) {
					sawFailure = true
				}
			}
			if !sawFailure {
				t.Errorf("no TASK_FAILED event says %q", tc.want)
			}
		})
	}
}
