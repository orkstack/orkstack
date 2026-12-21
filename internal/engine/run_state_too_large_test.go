package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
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

// A run superseded under a concurrency limit whose ending snapshot is refused
// for its size ends RUN_STATE_TOO_LARGE, not RUN_SUPERSEDED: whatever else
// was ending it, the store's refusal is the run's own reason.
func TestRunWorkflow_ASupersededRunWhoseEndingStateIsRefusedEndsRunStateTooLarge(t *testing.T) {
	h := newHarnessCtx(t, nil, func(ctx context.Context, _ *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	h.env.RegisterActivityWithOptions(func(context.Context, engine.AcquireConcurrencyInput) (engine.AcquireConcurrencyResult, error) {
		return engine.AcquireConcurrencyResult{Answer: engine.GateAnswerForTest{
			Proto: 1, Answer: engine.GateAnswerGrantedForTest, Seq: 1, ArrivedAt: time.Unix(1700000000, 0).UTC(),
		}}, nil
	}, activity.RegisterOptions{Name: engine.ActivityAcquireConcurrency})
	h.env.OnSignalExternalWorkflow(mock.Anything, "ork-conc-test", "", engine.GateSignalReleaseAll, mock.Anything).Return(nil)
	runSlot := 0
	plan := defaultPlan()
	plan.Concurrency = &engine.ConcurrencyPlan{
		Slots: []engine.ConcurrencySlotPlan{{GateID: "ork-conc-test", Key: "deploy", Label: "deploy", Limit: 1,
			Strategy: engine.ConcurrencyStrategyCancelOldest, QueueTimeoutSeconds: 3600}},
		Run: &runSlot, SeqBase: 1, GateQueue: "ork-tasks", Namespace: "default",
		AcquireTimeout: 2 * time.Minute, AcquireBackoffMin: 200 * time.Millisecond, AcquireBackoffMax: 10 * time.Second,
		RequeueInterval: time.Minute, RequeueBackoffFactor: 2, RequeueIntervalMax: 15 * time.Minute,
		PerSlotBytes: 2048, EventHoldersShown: 5, Gate: engine.DefaultGateTunables(),
	}
	const runID = "ork-state-too-large-superseded"
	// The canceled task's own failure event comes first; the run's ending
	// snapshot is the one after it, and it is that write the store refuses.
	endingSnapshots := 0
	h.onSnapshot = func(run *orkstackv1.Run, _ int64) error {
		if run.GetStatus() != orkstackv1.Status_STATUS_CANCELED || run.GetError().GetCode() != engine.RunSupersededCode {
			return nil
		}
		endingSnapshots++
		if endingSnapshots < 2 {
			return nil
		}
		return temporal.NewNonRetryableApplicationError("too large", engine.ErrTypeSavedStateTooLarge,
			fmt.Errorf("store the snapshot: %w", artifacts.ErrObjectTooLarge))
	}
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(engine.ConcurrencySupersedeSignal, engine.ConcurrencySupersede{
			Gate: "ork-conc-test", Run: runID, TaskIx: engine.GateRunLevelForTest, SeqBase: 1,
			By: "ork-newer", Strategy: engine.ConcurrencyStrategyCancelOldest})
	}, time.Second)
	h.env.ExecuteWorkflow(engine.RunWorkflow, runID, compile(t, fmt.Sprintf(oneTaskDocument, "")),
		payload(t, nil), plan, (*orkstackv1.RunContinuation)(nil))
	err := h.env.GetWorkflowError()
	if err == nil {
		t.Fatal("the run succeeded though its ending state was refused")
	}
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.RunStateTooLargeCode {
		t.Fatalf("the workflow ended with %T %v; want its own %s", err, err, engine.RunStateTooLargeCode)
	}
}
