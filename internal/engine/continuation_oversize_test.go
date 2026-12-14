package engine_test

import (
	"fmt"
	"sync"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

const logNoSwitch = "run will not carry on into a fresh history"

// A run whose saved state is larger than the store can read back is never
// written as a switch: the one refused write ends the attempt for good (no
// retry of a write that will always be refused, no later try after growth),
// and the run carries on in its current history to its end.
func TestContinuation_AnOversizedSavedStateIsNeverWrittenAndTheRunCarriesOn(t *testing.T) {
	engine.PassGuardForTest(t, spinPassLimit)
	budget := engine.NewDeadlockBudgetForTest(t)
	var suite testsuite.WorkflowTestSuite
	logs := &lineLogger{}
	suite.SetLogger(logs)
	plan := holdPlan()
	var (
		mu       sync.Mutex
		attempts int
	)
	g := runGenerationsIn(t, &suite, "ork-oversize-state", compile(t, spreadDocument), spreadInput(t, 16), plan, itemBehavior,
		func(h *harness, generation int) {
			h.env.SetWorkerOptions(budget.Options(worker.Options{}))
			if generation != 0 {
				return
			}
			raiseHistoryAt(h, 2, 650)
			h.onContinuation = func(kind string, _ int64) error {
				if kind != "snapshot" {
					return nil
				}
				mu.Lock()
				defer mu.Unlock()
				attempts++
				// What the activity returns for a write the store refused for its size
				// (TestWriteSwitchSnapshot_ASizeRefusalIsPermanent holds that half).
				return temporal.NewNonRetryableApplicationError("too large", engine.ErrTypeSavedStateTooLarge,
					fmt.Errorf("store the snapshot: %w", artifacts.ErrObjectTooLarge))
			}
		})
	generationsOK(t, g, 1)
	if len(g.harnesses) != 1 {
		t.Fatalf("%d generations, want the run to carry on in its one history", len(g.harnesses))
	}
	budget.Check(t)
	if attempts != 1 {
		t.Fatalf("%d write attempts, want 1: a write refused for its size is not retried", attempts)
	}
	if got := logs.only(logRetry); len(got) != 0 {
		t.Fatalf("the writer logged a retry after growth %d times, want none: the refusal is permanent", len(got))
	}
	if got := logs.only(logNoSwitch); len(got) != 1 {
		t.Fatalf("the writer logged %q %d times, want once", logNoSwitch, len(got))
	}
}
