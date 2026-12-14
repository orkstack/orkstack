package engine_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// An event snapshot the store refuses for its size ends the run as the run's
// own RUN_STATE_TOO_LARGE, with no task named: the task being recorded did
// nothing wrong, and the same bytes would be refused again.
func TestRunWorkflow_ARefusedEventSnapshotEndsTheRunWithItsOwnCode(t *testing.T) {
	// A task's start and a task's end: each names a task the failure must not blame.
	for _, refused := range []int64{3, 5} {
		t.Run(fmt.Sprintf("event %d", refused), func(t *testing.T) { refusedSnapshotEndsTheRun(t, refused) })
	}
}

func refusedSnapshotEndsTheRun(t *testing.T, refused int64) {
	h := newHarnessCtx(t, nil, okBehavior)
	h.onSnapshot = func(_ *orkstackv1.Run, sequence int64) error {
		if sequence != refused {
			return nil
		}
		return temporal.NewNonRetryableApplicationError("too large", engine.ErrTypeSavedStateTooLarge,
			fmt.Errorf("store the snapshot: %w", artifacts.ErrObjectTooLarge))
	}
	h.env.ExecuteWorkflow(engine.RunWorkflow, "ork-state-too-large", compile(t, fmt.Sprintf(oneTaskDocument, "")),
		payload(t, nil), defaultPlan(), (*orkstackv1.RunContinuation)(nil))
	if err := h.env.GetWorkflowError(); err == nil {
		t.Fatal("the run succeeded though its state was refused")
	}
	run := mustFinalRun(t, h.store, "ork-state-too-large")
	if run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Fatalf("status = %s, want FAILED", run.GetStatus())
	}
	got := run.GetError()
	if got.GetCode() != engine.RunStateTooLargeCode {
		t.Fatalf("code = %q, want %q (message %q)", got.GetCode(), engine.RunStateTooLargeCode, got.GetMessage())
	}
	if got.GetDetails() != "" {
		t.Fatalf("the ending names %q; the run, not a task, is what the store refused", got.GetDetails())
	}
	if got.GetCategory() != orkstackv1.FailureCategory_FAILURE_CATEGORY_CONTRACT_VIOLATION {
		t.Fatalf("category = %s, want CONTRACT_VIOLATION", got.GetCategory())
	}
}

// A state the store refuses stays refused: every later snapshot is as large,
// the terminal one included. The run still ends with its own code as the
// workflow's own error, whatever the document: nothing wraps it, so a reader
// of the closed execution sees RUN_STATE_TOO_LARGE and no task row is failed
// with it.
func TestRunWorkflow_APersistentlyRefusedStateEndsTheRunWithItsOwnCode(t *testing.T) {
	for name, document := range map[string]string{
		"plain":   fmt.Sprintf(oneTaskDocument, ""),
		"handler": joinFailDocument,
	} {
		for _, from := range []int64{3, 4, 5, 6} {
			t.Run(fmt.Sprintf("%s from event %d", name, from), func(t *testing.T) {
				h := newHarnessCtx(t, nil, okBehavior)
				h.onSnapshot = func(_ *orkstackv1.Run, sequence int64) error {
					if sequence < from {
						return nil
					}
					return temporal.NewNonRetryableApplicationError("too large", engine.ErrTypeSavedStateTooLarge,
						fmt.Errorf("store the snapshot: %w", artifacts.ErrObjectTooLarge))
				}
				h.env.ExecuteWorkflow(engine.RunWorkflow, "ork-state-too-large-p", compile(t, document),
					payload(t, nil), defaultPlan(), (*orkstackv1.RunContinuation)(nil))
				err := h.env.GetWorkflowError()
				if err == nil {
					t.Fatal("the run succeeded though its state was refused")
				}
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || app.Type() != engine.RunStateTooLargeCode {
					t.Fatalf("the workflow ended with %T %v; want its own %s as the error a reader sees", err, err, engine.RunStateTooLargeCode)
				}
				run := mustFinalRun(t, h.store, "ork-state-too-large-p")
				for _, row := range run.GetTaskRuns() {
					if row.GetStatus() == orkstackv1.Status_STATUS_FAILED {
						t.Errorf("task %s is failed (%q) for the store's refusal", row.GetTaskId(), row.GetError().GetMessage())
					}
				}
			})
		}
	}
}

// A run that is already failing meets a state the store refuses: the refusal
// is the run's, so no task is failed with the store's words and no failure
// handler starts because of it.
func TestRunWorkflow_AStateRefusedWhileARunFailsFailsNoTaskForIt(t *testing.T) {
	for _, from := range []int64{3, 4, 5, 6, 7, 8, 9, 10, 11, 12} {
		t.Run(fmt.Sprintf("from event %d", from), func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			smokeCanceled := make(chan struct{})
			h := newHarnessCtx(t, &suite, joinFailBehavior(smokeCanceled))
			h.onSnapshot = func(_ *orkstackv1.Run, sequence int64) error {
				if sequence < from {
					return nil
				}
				return temporal.NewNonRetryableApplicationError("too large", engine.ErrTypeSavedStateTooLarge,
					fmt.Errorf("store the snapshot: %w", artifacts.ErrObjectTooLarge))
			}
			h.start(t, "ork-state-too-large-f", joinFailDocument, nil)
			if h.env.GetWorkflowError() == nil {
				t.Fatal("the run succeeded though a task failed")
			}
			run := mustFinalRun(t, h.store, "ork-state-too-large-f")
			for _, row := range run.GetTaskRuns() {
				if strings.Contains(row.GetError().GetMessage(), "larger than the store can read back") {
					t.Errorf("task %s is failed with the store's refusal: %q", row.GetTaskId(), row.GetError().GetMessage())
				}
			}
		})
	}
}
