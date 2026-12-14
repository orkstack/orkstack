package engine

import (
	"testing"
	"time"

	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// deferHoldRun drives a run holding a cancel_oldest run-level slot that
// carries a pause request it cannot record (deferHold), with a second task
// held, and calls arrive as the first task succeeds (E117b).
func deferHoldRun(t *testing.T, prod bool, arrive func(*concRunHarness)) *concRunHarness {
	h := newConcRunHarness(t, granted(1))
	plan := concPlan()
	plan.Concurrency.Slots[0].Strategy = gateStrategyCancelOldest
	plan.CommitRoot = "mem://commits"
	plan.History = &HistoryLimit{MaxEvents: 1000, MaxBytes: DefaultHistoryMaxBytes, Reserve: DefaultHistoryReserve}
	b := DefaultContinuationBudget(2, 1<<20, 5*time.Minute)
	plan.Continuation = &b
	plan.Pause = reservePausePlan(t).Pause
	plan.Pause.MaxDeferredRequests = 64
	if prod {
		h.env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: time.Second})
	} else {
		passGuard(t, 300)
	}
	wf := concOrkflow()
	wf.Tasks = append(wf.Tasks, &orkstackv1.Task{Id: "b", Needs: []string{"apply"}, Image: &orkstackv1.ImageRef{Reference: "alpine"}})
	h.onPublish = func(e *orkstackv1.Event) {
		if e.GetType() == orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED && e.GetTaskId() == "apply" {
			arrive(h)
		}
	}
	h.runOrkflow(plan, wf)
	return h
}

func supersedeNow(h *concRunHarness) {
	h.env.SignalWorkflow(ConcurrencySupersedeSignal, ConcurrencySupersede{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel, SeqBase: 1, Seq: 1, By: "ork-newer", Strategy: gateStrategyCancelOldest})
}

func pauseAndSupersede(h *concRunHarness) {
	h.env.SignalWorkflow(PauseSignal, namedPauseSignal(true, "req-1"))
	supersedeNow(h)
}

// A run carrying a pause request it could not record, newer-run superseded,
// ends superseded and not stranded RUN_HISTORY_LIMIT (E117b).
func TestSupersedeDeferHold_EndsSuperseded(t *testing.T) {
	requireSuperseded(t, deferHoldRun(t, false, pauseAndSupersede))
}

// The same under the SDK's deadlock detector.
func TestSupersedeDeferHold_NoDeadlock(t *testing.T) {
	requireSuperseded(t, deferHoldRun(t, true, pauseAndSupersede))
}
