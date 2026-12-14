package engine

import (
	"fmt"
	"github.com/orkstack/orkstack/internal/dsl"
	"strings"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// A task the in-flight cap holds back is not classified until it is
// dispatched: its condition is evaluated when there is room for it, so a wide
// stage under a cap does not evaluate every condition in the stretch of
// workflow code that starts it (each is run again on every replay).
func TestReadyLoop_HeldTasksConditionsAreEvaluatedWhenTheyDispatch(t *testing.T) {
	const tasks, capMax = 40, 3
	wf := &orkstackv1.Orkflow{Name: "held-conditions", Version: "v1", Namespace: "team-a"}
	for i := 0; i < tasks; i++ {
		wf.Tasks = append(wf.Tasks, &orkstackv1.Task{Id: fmt.Sprintf("t%d", i),
			Image: &orkstackv1.ImageRef{Reference: "alpine"}, Condition: "{{ eq 1 1 }}"})
	}
	probe := &readyLoopProbe{}
	var mu sync.Mutex
	var atFirstPass int64 = -1
	probe.selector = func() {
		mu.Lock()
		defer mu.Unlock()
		if atFirstPass < 0 {
			atFirstPass = probe.conditions.Load()
		}
	}
	readyLoopProbeForTest = probe
	defer func() { readyLoopProbeForTest = nil }()

	h := newRefusalHarnessOver(t, newMemSnapshotStore())
	h.env.SetTestTimeout(10 * time.Minute)
	plan := refusalRoutedPlan(t)
	plan.History, plan.Continuation = nil, nil
	plan.InFlight = &InFlightLimit{Max: capMax, HardStop: DefaultPendingActivityHardStop}
	h.env.ExecuteWorkflow(RunWorkflowType, refusalWorkflowID, wf, (*orkstackv1.Payload)(nil), plan, (*orkstackv1.RunContinuation)(nil))
	if !h.env.IsWorkflowCompleted() || h.env.GetWorkflowError() != nil {
		t.Fatalf("the run did not complete: %v", h.env.GetWorkflowError())
	}
	if got := probe.conditions.Load(); got != tasks {
		t.Errorf("%d conditions evaluated over the run, want each task's once (%d)", got, tasks)
	}
	if atFirstPass < 0 || atFirstPass > capMax {
		t.Errorf("%d conditions evaluated before the first pass ended, want at most the cap (%d)", atFirstPass, capMax)
	}
}

// A condition that meets the run's shared pool dry fails, and says why.
func TestEvaluateConditionIn_ADryPoolRefusesAndNamesIt(t *testing.T) {
	pool := dsl.NewConditionPool()
	cond := strings.Repeat("{{ eq 1 1 }}", 400)
	var err error
	for i := 0; i < 5000 && err == nil; i++ {
		_, err = evaluateConditionIn(pool, cond, nil, nil, nil)
	}
	if err == nil || !dsl.IsBudgetError(err) || !strings.Contains(err.Error(), "conditions evaluated together have used the work they share") {
		t.Fatalf("err = %v, want a budget refusal naming the shared work", err)
	}
	if _, err := evaluateConditionIn(nil, cond, nil, nil, nil); err != nil {
		t.Fatalf("a condition with no pool: %v", err)
	}
}

// A long condition costs its parse: a run whose tasks alias one 60 KiB
// condition that executes in a step still draws the pool down, so the run's
// conditions are bounded by what they read as well as by what they do.
func TestEvaluateConditionIn_ParsingIsChargedToThePool(t *testing.T) {
	pool := dsl.NewConditionPool()
	cond := "{{ true }}" + strings.Repeat(" ", 60<<10)
	var n int
	var err error
	for n = 0; n < 4000 && err == nil; n++ {
		_, err = evaluateConditionIn(pool, cond, nil, nil, nil)
	}
	if err == nil || !dsl.IsBudgetError(err) {
		t.Fatalf("%d conditions of 60 KiB drew no budget refusal: %v", n, err)
	}
	if n < 12 || n > 18 {
		t.Errorf("the pool lasted %d conditions of 60 KiB, want about 15 (two check parses, then one a run)", n)
	}
	// The same text again is not parsed twice for its checks: 4000 short
	// aliases of one condition are far inside the pool.
	pool = dsl.NewConditionPool()
	for i := 0; i < 4000; i++ {
		if _, err := evaluateConditionIn(pool, "{{ eq 1 1 }}", nil, nil, nil); err != nil {
			t.Fatalf("condition %d: %v", i, err)
		}
	}
}

// The pool is refilled by every pass: a wide stage of conditions that would
// run the pool dry together, held to a few a pass by the cap, all run.
func TestReadyLoop_EveryPassHasAFreshConditionPool(t *testing.T) {
	const tasks, capMax = 300, 3
	cond := strings.Repeat("{{ eq 1 1 }}", 380) // about 12k steps: the pool holds about 80 of these
	wf := &orkstackv1.Orkflow{Name: "pool-refill", Version: "v1", Namespace: "team-a"}
	for i := 0; i < tasks; i++ {
		wf.Tasks = append(wf.Tasks, &orkstackv1.Task{Id: fmt.Sprintf("t%d", i),
			Image: &orkstackv1.ImageRef{Reference: "alpine"}, Condition: cond + fmt.Sprintf("{{ eq %d %d }}", i, i)})
	}
	h := newRefusalHarnessOver(t, newMemSnapshotStore())
	h.env.SetTestTimeout(10 * time.Minute)
	plan := refusalRoutedPlan(t)
	plan.History, plan.Continuation = nil, nil
	plan.InFlight = &InFlightLimit{Max: capMax, HardStop: DefaultPendingActivityHardStop}
	h.env.ExecuteWorkflow(RunWorkflowType, refusalWorkflowID, wf, (*orkstackv1.Payload)(nil), plan, (*orkstackv1.RunContinuation)(nil))
	if !h.env.IsWorkflowCompleted() || h.env.GetWorkflowError() != nil {
		t.Fatalf("the run did not complete: %v", h.env.GetWorkflowError())
	}
}

// A held task whose condition is false is skipped once the cap lets it
// through, and one whose join says so is skipped at once.
func TestReadyLoop_HeldTasksAreSkippedByTheirConditionOrJoin(t *testing.T) {
	wf := &orkstackv1.Orkflow{Name: "held-skips", Version: "v1", Namespace: "team-a"}
	img := &orkstackv1.ImageRef{Reference: "alpine"}
	for i := 0; i < 6; i++ {
		wf.Tasks = append(wf.Tasks, &orkstackv1.Task{Id: fmt.Sprintf("a%d", i), Image: img})
	}
	wf.Tasks = append(wf.Tasks,
		&orkstackv1.Task{Id: "never", Image: img, Condition: "{{ eq 1 2 }}"},
		&orkstackv1.Task{Id: "after", Image: img, Needs: []string{"never"}})
	h := newRefusalHarnessOver(t, newMemSnapshotStore())
	h.env.SetTestTimeout(10 * time.Minute)
	plan := refusalRoutedPlan(t)
	plan.History, plan.Continuation = nil, nil
	plan.InFlight = &InFlightLimit{Max: 2, HardStop: DefaultPendingActivityHardStop}
	h.env.ExecuteWorkflow(RunWorkflowType, refusalWorkflowID, wf, (*orkstackv1.Payload)(nil), plan, (*orkstackv1.RunContinuation)(nil))
	if !h.env.IsWorkflowCompleted() || h.env.GetWorkflowError() != nil {
		t.Fatalf("the run did not complete: %v", h.env.GetWorkflowError())
	}
}
