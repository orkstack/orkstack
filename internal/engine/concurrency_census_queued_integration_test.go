//go:build integration

package engine_test

import (
	"context"
	"maps"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_ConcurrencyCensusCountsQueuedRunsPerNamespace: on the dev
// server's SQL visibility, which groups by no attribute of OrkStack's own, the
// census counts each namespace's queued runs; runs queued in a namespace whose
// gate is gone are counted under the unknown namespace, never dropped.
func TestIntegration_ConcurrencyCensusCountsQueuedRunsPerNamespace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	s := newConcRun(t, ctx, "conc-census", nil)
	s.starter = s.starter.WithNamespaceIndex(true).WithConcurrencyIndex(true)
	planIn := func(namespace, key string) engine.RunPlan {
		// A re-assert five minutes on: team-b's runs do not start its gate
		// again while the test reads the census with it gone.
		plan := concurrencyRunPlan(s.canStack, key, 600, 5*time.Minute, nil, nil)
		plan.Namespace, plan.Concurrency.Namespace = namespace, namespace
		plan.Concurrency.Slots[0].GateID = engine.GateID(namespace, "", key)
		return plan
	}
	keyA, keyB := s.key("cna"), s.key("cnb")
	gateB := engine.GateID("team-b", "", keyB)
	type run struct{ id, ns, key string }
	holders := []run{{s.id("ha"), "default", keyA}, {s.id("hb"), "team-b", keyB}}
	queued := []run{{s.id("qa"), "default", keyA}, {s.id("qb1"), "team-b", keyB}, {s.id("qb2"), "team-b", keyB}}
	// A run is indexed under its definition's namespace.
	start := func(r run) {
		t.Helper()
		wf := compile(t, concurrencyDocument("conc-census", "hold"))
		wf.Namespace = r.ns
		must.OKf(t, s.starter.StartRun(ctx, r.id, wf, nil, planIn(r.ns, r.key)), "StartRun %s", r.id)
	}
	for _, r := range holders {
		start(r)
		s.waitFor(r.id+" holding", func() bool { return s.holds.holding(r.id) })
	}
	for _, r := range queued {
		start(r)
	}
	s.waitGate(gateB, "two runs queued on team-b", func(v engine.GateStateView) bool { return len(waiting(v)) == 2 })

	sink := &censusSnapshots{}
	census := engine.NewCensusActivities(s.client, sink)
	var suite testsuite.WorkflowTestSuite
	pass := func() engine.CensusSnapshot {
		t.Helper()
		env := suite.NewTestActivityEnvironment()
		env.RegisterActivityWithOptions(census.RunConcurrencyCensus, activity.RegisterOptions{Name: engine.ActivityRunConcurrencyCensus})
		_, err := env.ExecuteActivity(engine.ActivityRunConcurrencyCensus, engine.DefaultCensusSettings())
		must.OKf(t, err, "the census pass")
		snap, _ := sink.last()
		return snap
	}
	// The cluster's index of open runs is eventually consistent.
	expect := func(what string, want map[string]int) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			got := pass()
			if !got.QueuedRunsUnknown && maps.Equal(got.QueuedRuns, want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: the census counts %v (unknown %v), want %v", what, got.QueuedRuns, got.QueuedRunsUnknown, want)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	expect("each namespace's queued runs", map[string]int{"default": 1, "team-b": 2})

	// team-b's gate is ended from outside while its runs wait to re-assert:
	// they are still queued, under no running gate.
	must.OKf(t, s.client.TerminateWorkflow(ctx, gateB, "", "the gate is lost"), "terminate team-b's gate")
	expect("team-b's queued runs with its gate gone", map[string]int{"default": 1, "_unknown": 2})
	for _, r := range append(holders, queued...) {
		_ = s.client.TerminateWorkflow(ctx, r.id, "", "the test is over")
	}
}
