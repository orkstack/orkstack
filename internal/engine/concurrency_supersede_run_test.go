package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/task"
)

func supersedePlan(strategy string) RunPlan {
	plan := concPlan()
	plan.Concurrency.Slots[0].Strategy = strategy
	return plan
}

// A queued replace run that a newer one replaced ends CANCELED
// RUN_SUPERSEDED, naming it, and never starts.
func TestConcurrencyRun_AQueuedRunReplacedEndsSuperseded(t *testing.T) {
	h := newConcRunHarness(t, queued(2, 1))
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(ConcurrencySupersedeSignal, ConcurrencySupersede{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel,
			SeqBase: 1, Seq: 2, By: "ork-newer", Strategy: gateStrategyReplace})
	}, 30*time.Second)
	h.run(supersedePlan(gateStrategyReplace))
	if err := h.env.GetWorkflowError(); err == nil || !categoryOf(err).canceled {
		t.Fatalf("the run ended %v, want canceled", err)
	}
	if h.ran != 0 {
		t.Fatalf("a replaced run ran %d tasks", h.ran)
	}
	got := h.last
	if got.GetStatus() != orkstackv1.Status_STATUS_CANCELED || got.GetError().GetCode() != RunSupersededCode || got.GetSupersededBy() != "ork-newer" ||
		!strings.Contains(got.GetError().GetMessage(), "replaced in the queue for key deploy by run ork-newer") {
		t.Fatalf("the run is %v %v, superseded by %q; want CANCELED RUN_SUPERSEDED by ork-newer", got.GetStatus(), got.GetError(), got.GetSupersededBy())
	}
}

// A supersede of another slot (another incarnation) is ignored.
func TestConcurrencyRun_AForeignSupersedeIsIgnored(t *testing.T) {
	h := newConcRunHarness(t, queued(2, 1))
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(ConcurrencySupersedeSignal, ConcurrencySupersede{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel,
			SeqBase: 7, Seq: 2, By: "ork-newer", Strategy: gateStrategyReplace})
	}, 10*time.Second)
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(ConcurrencyGrantSignal, ConcurrencyGrant{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel, SeqBase: 1, Seq: 2})
	}, 30*time.Second)
	h.run(supersedePlan(gateStrategyReplace))
	if err := h.env.GetWorkflowError(); err != nil {
		t.Fatalf("the run ended %v, want succeeded", err)
	}
	if h.last.GetSupersededBy() != "" {
		t.Fatalf("superseded by %q, want none", h.last.GetSupersededBy())
	}
}

// A cancel_oldest holder that a newer run superseded stops its running task
// and ends CANCELED RUN_SUPERSEDED, whatever ordinal the gate named; its
// failure handler does not start.
func TestConcurrencyRun_AHolderSupersededStopsAndStartsNoHandler(t *testing.T) {
	h := newConcRunHarness(t, granted(1))
	ran := map[string]int{}
	h.env.OnActivity(task.ActivityExecuteTask, mock.Anything, mock.Anything).Return(
		func(_ any, in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
			h.mu.Lock()
			ran[in.GetTaskId()]++
			h.mu.Unlock()
			return &orkstackv1.ExecuteTaskResult{TaskId: in.GetTaskId(), ValuesJson: []byte(`{}`)}, nil
		}).After(time.Hour)
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(ConcurrencySupersedeSignal, ConcurrencySupersede{Gate: "ork-conc-test", Run: concRunID, TaskIx: gateRunLevel,
			SeqBase: 1, Seq: 1, N: 3, By: "ork-newer", Strategy: gateStrategyCancelOldest})
	}, time.Minute)
	wf := concOrkflow()
	wf.Tasks = append(wf.Tasks, &orkstackv1.Task{Id: "cleanup", Image: &orkstackv1.ImageRef{Reference: "alpine"}, Needs: []string{"apply"},
		Join: orkstackv1.JoinPolicy_JOIN_POLICY_ANY_FAILED})
	h.runOrkflow(supersedePlan(gateStrategyCancelOldest), wf)
	if err := h.env.GetWorkflowError(); err == nil || !categoryOf(err).canceled {
		t.Fatalf("the run ended %v, want canceled", err)
	}
	got := h.last
	if got.GetStatus() != orkstackv1.Status_STATUS_CANCELED || got.GetError().GetCode() != RunSupersededCode || got.GetSupersededBy() != "ork-newer" ||
		!strings.Contains(got.GetError().GetMessage(), "superseded by run ork-newer under key deploy") {
		t.Fatalf("the run is %v %v, superseded by %q; want CANCELED RUN_SUPERSEDED by ork-newer", got.GetStatus(), got.GetError(), got.GetSupersededBy())
	}
	if ran["cleanup"] != 0 {
		t.Fatal("a superseded run started its failure handler")
	}
	if len(h.releases) != 1 {
		t.Fatalf("releases %+v, want the slot released once", h.releases)
	}
}
