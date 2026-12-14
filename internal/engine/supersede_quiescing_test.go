package engine

import (
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// cr2Run drives a run holding a cancel_oldest run-level slot past the history
// hold line with work held, optionally superseded as its last task succeeds.
func cr2Run(t *testing.T, supersede bool, prod bool) *concRunHarness {
	return cr2RunWith(t, prod, func(h *concRunHarness) {
		if supersede {
			h.env.SignalWorkflow(ConcurrencySupersedeSignal, ConcurrencySupersede{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel, SeqBase: 1, Seq: 1, By: "ork-newer", Strategy: gateStrategyCancelOldest})
		}
	})
}

// cr2RunWith runs it, calling arrive as the last task succeeds.
func cr2RunWith(t *testing.T, prod bool, arrive func(*concRunHarness)) *concRunHarness {
	h := newConcRunHarness(t, granted(1))
	plan := concPlan()
	plan.Concurrency.Slots[0].Strategy = gateStrategyCancelOldest
	plan.CommitRoot = "mem://commits"
	plan.History = &HistoryLimit{MaxEvents: 1000, MaxBytes: DefaultHistoryMaxBytes, Reserve: DefaultHistoryReserve}
	b := DefaultContinuationBudget(2, 1<<20, 5*time.Minute)
	plan.Continuation = &b
	if prod {
		h.env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: time.Second})
	} else {
		passGuard(t, 300)
	}
	wf := concOrkflow()
	wf.Tasks = append(wf.Tasks, &orkstackv1.Task{Id: "b", Needs: []string{"apply"}, Image: &orkstackv1.ImageRef{Reference: "alpine"}})
	h.onTask = func(id string) {
		if id == "apply" {
			h.env.SetCurrentHistoryLength(600)
		}
	}
	h.onPublish = func(e *orkstackv1.Event) {
		if e.GetType() == orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED && e.GetTaskId() == "apply" {
			arrive(h)
		}
	}
	h.runOrkflow(plan, wf)
	return h
}

// Without a supersede the run completes: the control.
func TestSupersedeQuiescing_ControlCompletes(t *testing.T) {
	h := cr2Run(t, false, false)
	if err := h.env.GetWorkflowError(); err != nil {
		t.Fatalf("control run failed: %v", err)
	}
}

// requireSuperseded fails unless the run ended CANCELED RUN_SUPERSEDED by the
// newer run, and the error is not a deadlock.
func requireSuperseded(t *testing.T, h *concRunHarness) {
	t.Helper()
	if err := h.env.GetWorkflowError(); err == nil || strings.Contains(err.Error(), "TMPRL1101") || !categoryOf(err).canceled {
		t.Fatalf("the run ended %v, want canceled as superseded", err)
	}
	got := h.last
	if got.GetStatus() != orkstackv1.Status_STATUS_CANCELED || got.GetError().GetCode() != RunSupersededCode || got.GetSupersededBy() != "ork-newer" {
		t.Fatalf("the run is %v %v, superseded by %q; want CANCELED RUN_SUPERSEDED by ork-newer", got.GetStatus(), got.GetError(), got.GetSupersededBy())
	}
}

// A supersede buffered while the run is quiescing with work held is read: the
// run ends superseded instead of spinning in the main loop (E117). The pass
// guard bounds the spin.
func TestSupersedeQuiescing_EndsSuperseded(t *testing.T) {
	requireSuperseded(t, cr2Run(t, true, false))
}

// The same under the SDK's own deadlock detector, as production runs it.
func TestSupersedeQuiescing_NoDeadlock(t *testing.T) {
	requireSuperseded(t, cr2Run(t, true, true))
}

// Control, not proof of the fix: a cancel arriving in the same state ends the
// run canceled through the idle block's own check, as it must.
func TestSupersedeQuiescing_CancelEndsRun(t *testing.T) {
	h := cr2RunWith(t, true, func(h *concRunHarness) { h.env.CancelWorkflow() })
	if err := h.env.GetWorkflowError(); err == nil || strings.Contains(err.Error(), "TMPRL1101") || !categoryOf(err).canceled {
		t.Fatalf("the run ended %v, want canceled", err)
	}
}

// A supersede of an earlier incarnation, read in the same state, is dropped:
// the run goes on and neither panics nor ends superseded.
func TestSupersedeQuiescing_StaleSupersedeIsDropped(t *testing.T) {
	h := cr2RunWith(t, false, func(h *concRunHarness) {
		h.env.SignalWorkflow(ConcurrencySupersedeSignal, ConcurrencySupersede{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel, SeqBase: 99, Seq: 1, By: "ork-newer", Strategy: gateStrategyCancelOldest})
	})
	err := h.env.GetWorkflowError()
	if err != nil && (strings.Contains(err.Error(), "nil pointer") || categoryOf(err).canceled) {
		t.Fatalf("the run ended %v, want it to carry on", err)
	}
	if h.last.GetSupersededBy() != "" {
		t.Fatalf("a stale supersede ended the run superseded by %q", h.last.GetSupersededBy())
	}
}
