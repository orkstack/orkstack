//go:build integration

package engine_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// supersedePlan is a limit of one on key under strategy.
func (c *concRun) supersedePlan(key, strategy string) engine.RunPlan {
	plan := concurrencyRunPlan(c.canStack, key, 120, time.Minute, nil, nil)
	plan.Concurrency.Slots[0].Strategy = strategy
	return plan
}

// requireSuperseded holds run id to CANCELED RUN_SUPERSEDED by by, its text
// containing text.
func (c *concRun) requireSuperseded(id, by, text string) {
	c.t.Helper()
	if err := c.end(id); err == nil {
		c.t.Fatalf("run %s ended without error, want canceled", id)
	}
	run, err := c.reader.GetRun(c.ctx, id)
	must.OKf(c.t, err, "GetRun %s", id)
	if run.GetStatus() != orkstackv1.Status_STATUS_CANCELED || run.GetError().GetCode() != engine.RunSupersededCode ||
		run.GetSupersededBy() != by || !strings.Contains(run.GetError().GetMessage(), text) {
		c.t.Fatalf("run %s is %s %v, superseded by %q; want CANCELED RUN_SUPERSEDED by %s", id, run.GetStatus(), run.GetError(), run.GetSupersededBy(), by)
	}
}

// TestIntegration_ConcurrencyCancelOldestSupersedesTheHolder: a cancel_oldest
// run at a full key cancels the oldest holder mid-task; it ends superseded,
// naming the newer run, which is then granted and runs.
func TestIntegration_ConcurrencyCancelOldestSupersedesTheHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	s := newConcRun(t, ctx, "conc-cold", nil)
	key := s.key("cold")
	gate := s.gate(key)
	a, b := s.id("ca"), s.id("cb")

	s.start(a, concurrencyDocument("conc-cold", "hold"), s.supersedePlan(key, engine.ConcurrencyStrategyCancelOldest))
	s.waitFor(a+" holding", func() bool { return s.holds.holding(a) })
	s.start(b, concurrencyDocument("conc-cold", "hold"), s.supersedePlan(key, engine.ConcurrencyStrategyCancelOldest))
	s.requireSuperseded(a, b, "superseded by run "+b+" under key "+key)
	s.waitFor(b+" holding", func() bool { return s.holds.holding(b) })
	s.holds.let(b)
	s.mustEnd(b)
	s.waitGate(gate, "the gate empty", isEmpty)
}

// TestIntegration_ConcurrencyReplaceSupersedesTheQueuedRun: a replace run at
// a full key takes the place of the replace run waiting in line, which ends
// superseded and never starts; the holder is untouched.
func TestIntegration_ConcurrencyReplaceSupersedesTheQueuedRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	s := newConcRun(t, ctx, "conc-repl", nil)
	key := s.key("repl")
	gate := s.gate(key)
	a, b, c := s.id("ra"), s.id("rb"), s.id("rc")
	plan := s.supersedePlan(key, engine.ConcurrencyStrategyReplace)

	s.start(a, concurrencyDocument("conc-repl", "hold"), plan)
	s.waitFor(a+" holding", func() bool { return s.holds.holding(a) })
	s.start(b, concurrencyDocument("conc-repl", "hold"), plan)
	s.waitGate(gate, b+" queued", func(v engine.GateStateView) bool { return slices.Equal(waiting(v), []string{b}) })
	s.start(c, concurrencyDocument("conc-repl", "hold"), plan)
	s.requireSuperseded(b, c, "replaced in the queue for key "+key+" by run "+c)
	if s.holds.holding(b) {
		t.Fatalf("replaced run %s ran", b)
	}
	s.waitGate(gate, c+" queued alone", func(v engine.GateStateView) bool {
		return slices.Equal(waiting(v), []string{c}) && slices.Equal(holders(v), []string{a})
	})
	s.holds.let(a)
	s.mustEnd(a)
	s.waitFor(c+" holding", func() bool { return s.holds.holding(c) })
	s.holds.let(c)
	s.mustEnd(c)
	s.waitGate(gate, "the gate empty", isEmpty)
}

// TestIntegration_ConcurrencyCancelOldestSupersedesAHolderThatCarriedOn: a
// cancel_oldest holder that has continued as new (a low continuation
// budget) still listens for its supersede in its later generation, and
// ends superseded there.
func TestIntegration_ConcurrencyCancelOldestSupersedesAHolderThatCarriedOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	s := newConcRun(t, ctx, "conc-coldcan", nil)
	key := s.key("coldcan")
	gate := s.gate(key)
	a, b := s.id("cca"), s.id("ccb")
	budget := engine.DefaultContinuationBudget(60, 1<<20, 3*time.Minute)
	planA := concurrencyRunPlan(s.canStack, key, 120, time.Minute, &budget, nil)
	planA.Concurrency.Slots[0].Strategy = engine.ConcurrencyStrategyCancelOldest

	s.start(a, concurrencyDocument("conc-coldcan", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "hold"), planA)
	first, err := s.client.DescribeWorkflowExecution(ctx, a, "")
	must.OKf(t, err, "describe %s", a)
	firstRun := first.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	s.waitFor(a+" holding", func() bool { return s.holds.holding(a) })
	now, err := s.client.DescribeWorkflowExecution(ctx, a, "")
	must.OKf(t, err, "describe %s", a)
	if now.GetWorkflowExecutionInfo().GetExecution().GetRunId() == firstRun {
		t.Fatalf("run %s holds in its first generation; the test needs it to have carried on", a)
	}

	s.start(b, concurrencyDocument("conc-coldcan", "hold"), s.supersedePlan(key, engine.ConcurrencyStrategyCancelOldest))
	s.requireSuperseded(a, b, "superseded by run "+b+" under key "+key)
	s.waitFor(b+" holding", func() bool { return s.holds.holding(b) })
	s.holds.let(b)
	s.mustEnd(b)
	s.waitGate(gate, "the gate empty", isEmpty)
}

// stackGateStarter is the stack's starter with one change to what it is
// given: a run's gates run on the stack's own engine queue, which its engine
// worker polls, where the API pins task.DefaultQueue for a deployment's one
// engine queue. Everything else of the submit is the API's own.
type stackGateStarter struct {
	*engine.TemporalStarter
	gateQueue string
}

func (s stackGateStarter) StartRun(ctx context.Context, runID string, wf *orkstackv1.Orkflow, input *orkstackv1.Payload, plan engine.RunPlan) error {
	if plan.Concurrency != nil {
		plan.Concurrency.GateQueue = s.gateQueue
	}
	return s.TemporalStarter.StartRun(ctx, runID, wf, input, plan)
}

// TestIntegration_ConcurrencySupersedingRunsAreSubmittedAtAFullKey: through
// the API's SubmitRun, with the key's real limit answering its admission, a
// second cancel_oldest run and a second and third replace run are admitted
// at a full key, and supersede as their strategies say (§6).
func TestIntegration_ConcurrencySupersedingRunsAreSubmittedAtAFullKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	s := newConcRun(t, ctx, "conc-submit", nil)
	seam := s.starter.WithNamespaceIndex(true).WithConcurrencyIndex(true)
	svc := api.NewService(api.Config{
		Orkflows: engine.NewMemoryOrkflowStore(), Reader: s.reader, Starter: stackGateStarter{TemporalStarter: seam, gateQueue: s.runQueue},
		RawQueue: s.orkerQueue, Pools: servedPools{}, Capabilities: everyEngineHolds{},
		ConcurrencyReader: engine.NewTemporalConcurrencyReader(s.client, 10*time.Second),
	})
	for _, strategy := range []string{engine.ConcurrencyStrategyCancelOldest, engine.ConcurrencyStrategyReplace} {
		t.Run(strategy, func(t *testing.T) {
			name := "sub-" + strings.ReplaceAll(strategy, "_", "-") + "-" + s.stamp
			doc := strings.Replace(concurrencyDocument(name, "hold"), "  limit: 1\n", "  limit: 1\n  on_limit: "+strategy+"\n", 1)
			_, err := svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: doc}))
			must.OKf(t, err, "apply %s", name)
			submit := func() string {
				t.Helper()
				resp, err := svc.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: name}))
				must.OKf(t, err, "SubmitRun %s at a full key", name)
				return resp.Msg.GetRun().GetId()
			}
			first := submit()
			s.waitFor(first+" holding", func() bool { return s.holds.holding(first) })
			second := submit()
			if strategy == engine.ConcurrencyStrategyCancelOldest {
				s.requireSuperseded(first, second, "superseded by run "+second)
				s.waitFor(second+" holding", func() bool { return s.holds.holding(second) })
				s.holds.let(second)
				s.mustEnd(second)
				return
			}
			gate := engine.GateID("default", "", engine.DefaultRunConcurrencyKey("default", name))
			s.waitGate(gate, second+" queued", func(v engine.GateStateView) bool { return slices.Equal(waiting(v), []string{second}) })
			third := submit()
			s.requireSuperseded(second, third, "replaced in the queue")
			s.holds.let(first)
			s.mustEnd(first)
			s.waitFor(third+" holding", func() bool { return s.holds.holding(third) })
			s.holds.let(third)
			s.mustEnd(third)
		})
	}
}
