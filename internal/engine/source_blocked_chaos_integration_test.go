//go:build integration

package engine_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// panicOnSync is the build the test registers whose source workflow cannot
// run what it is told after a write: once armed, its every workflow task that
// carries a sync panics, so an execution pinned to it is blocked (events/11,
// "The current release's source workflow fails at a signal"). A start's own
// sync (SignalWithStart) is a sync too, so it is armed only once the test's
// sources run: a source started on it after that blocks at its start. It is
// a fault a real release cannot be made to produce on demand.
type panicOnSync struct {
	interceptor.WorkerInterceptorBase
	armed *atomic.Bool
}

func (p *panicOnSync) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &panicOnSyncInbound{WorkflowInboundInterceptorBase: interceptor.WorkflowInboundInterceptorBase{Next: next}, armed: p.armed}
}

type panicOnSyncInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	armed *atomic.Bool
}

func (i *panicOnSyncInbound) HandleSignal(ctx workflow.Context, in *interceptor.HandleSignalInput) error {
	if i.armed.Load() && in.SignalName == engine.SignalSourceSync && workflow.GetInfo(ctx).WorkflowType.Name == engine.SourceWorkflowType {
		panic("this build cannot run a source's workflow past a write")
	}
	return i.Next.HandleSignal(ctx, in)
}

// oneSourceHost is the inventory as the hand-over reads it: one source host
// of release v1 on pool gpu, fit and with room. It stands in for the
// Orkers' control channels, which this harness has no Orker to answer, as the
// instances' host does for their containers.
type oneSourceHost struct{}

func (oneSourceHost) ObserveOrkers(context.Context) ([]engine.OrkerPresence, error) {
	return []engine.OrkerPresence{{Identity: "host-v1"}}, nil
}

func (oneSourceHost) DescribeOrkerByID(context.Context, string) (*orkstackv1.DescribeOrkerResult, error) {
	return &orkstackv1.DescribeOrkerResult{OrkerId: "host-v1", BuildId: "v1", Pool: "gpu",
		ServiceHost: &orkstackv1.ServiceHost{Fit: true, MaxInstances: 10, ContractVersions: []int32{1},
			Profiles: []*orkstackv1.ServiceProfileVersions{{Name: "event-source", Versions: []int32{1}}}}}, nil
}

// TestIntegration_EventSourceChaos_BlockedSourceEndedByTheOperator is the case
// AGENTS.md §2.1 does not reach (ET-11) and docs/DEPLOY.md's "A blocked event
// source" guides, with the mistake the guide forbids, on a real cluster with
// two releases' engines side by side: v1, and v2, whose source workflow
// panics at a sync.
//
// Two sources run on v2, current, and a write's sync blocks both: their
// workflow tasks fail, pinned to v2. OrkStack ends neither, over walk after
// walk of the pass, its hand-over included: after the rollback the hand-over
// moves a third source, healthy on v2, to v1, and tells neither blocked one. The mistake first: one is ended by hand while v2 is still
// the release the cluster routes to, and the pass starts it again there, from
// its record, where its start's own sync blocks it again. Then the release is
// rolled back. The execution started by the mistake never completed a
// workflow task, so it is pinned to no release, and v1 runs it by itself. The
// other, pinned to v2, still fails there, and the operator ends it with the
// cluster's own client: the pass starts it on v1 from the record its ended
// execution kept (the revision that worked, its epochs carried on,
// "abandoned" as how it came), and on v1 it takes a sync.
func TestIntegration_EventSourceChaos_BlockedSourceEndedByTheOperator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	namespace := chaosNamespace("evs-blocked")
	c := dialRoutingCluster(t, ctx, temporalAddress(), namespace)
	dir := t.TempDir()
	docs, err := artifacts.NewLocalEventSourceStore(dir)
	must.OKf(t, err, "the documents")
	records, err := artifacts.NewLocalEventSourceInstanceStore(dir)
	must.OKf(t, err, "the records")
	// The engines' log, printed when the test fails.
	var log lockedBuffer
	logger := slog.New(slog.NewTextHandler(&log, nil))
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the engines' log:\n%s", log.String())
		}
	})
	pin := eventsource.Pin(time.Hour, time.Minute, 5*time.Minute)
	name := fmt.Sprintf("ork-evs-blocked-%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	v1, v2 := task.Deployment{Name: name, BuildID: "v1"}, task.Deployment{Name: name, BuildID: "v2"}

	s := &sourceStack{t: t, ctx: ctx, c: c, docs: docs, records: records, ends: map[string]*orkstackv1.HostEventSourceResult{},
		starter: &engine.SourceStarter{Client: c, Tombstoned: records.Tombstoned, Namespaces: sourceNamespaces{}, Pin: pin, Versioned: true, Runs: true, Logger: logger}}

	var armed atomic.Bool
	// Each release's engine: its run worker on the channel a source's
	// workflow is started on, with the source activities, as cmd/ork has
	// them; v2's with the interceptor that makes it panic at a sync.
	for _, d := range []task.Deployment{v1, v2} {
		interceptors := append([]interceptor.WorkerInterceptor{engine.PayloadInterceptor(nil)}, engine.RunWorkerInterceptors()...)
		if d == v2 {
			interceptors = append(interceptors, &panicOnSync{armed: &armed})
		}
		w := worker.New(c, task.DefaultQueue, d.Apply(worker.Options{Interceptors: interceptors}))
		engine.RegisterWorkflows(w)
		engine.RegisterSourceActivities(w, &engine.SourceWorker{Documents: docs, Records: records, Namespaces: sourceNamespaces{}, Pin: pin,
			MaxEvents: engine.DefaultHistoryMaxEvents, MaxBytes: engine.DefaultHistoryMaxBytes, Now: time.Now, Logger: logger})
		// The stand-in source host of each release: an instance beats until
		// it is cancelled.
		hosts := worker.New(c, "ork-source-gpu", d.Apply(worker.Options{}))
		hosts.RegisterActivityWithOptions(s.host, activity.RegisterOptions{Name: task.ActivityHostEventSource})
		for _, w := range []worker.Worker{w, hosts} {
			must.OKf(t, w.Start(), "start %s's workers", d.BuildID)
			t.Cleanup(w.Stop)
		}
	}
	setCurrentVersion(t, ctx, c, v2, task.DefaultQueue)

	// Each source with a service spec a v1 host can run, as the hand-over
	// reads it.
	source := func(name string) *orkstackv1.EventSource {
		t.Helper()
		id, err := eventsources.NewID()
		must.OKf(t, err, "an id")
		src := &orkstackv1.EventSource{Id: id, Namespace: "default", Name: name, OrkflowName: "flow", Uses: "ghcr.io/acme/s:1",
			Image: "ghcr.io/acme/s@sha256:" + strings.Repeat("a", 64), Pool: "gpu", Instances: 2, ServiceRevision: 1, JudgingRevision: 1}
		_, body, digest, err := eventsources.BuildServiceSpec(src, eventsources.Image{Contracts: []int32{1}, Profiles: []int32{1}}, eventsources.Limits{}, 0)
		must.OKf(t, err, "the spec of %s", name)
		src.ServiceDigest = digest
		must.OKf(t, docs.PutSpec(ctx, id, digest, body), "store the spec of %s", name)
		out, err := docs.Create(ctx, src)
		must.OKf(t, err, "the document of %s", name)
		return out
	}
	a, b, healthy := source("a"), source("b"), source("c")
	for _, src := range []*orkstackv1.EventSource{a, b, healthy} {
		s.start(t, src)
		s.until(t, src.GetId(), "running both", func(open bool, _ eventsource.Carry, now eventsource.Now) bool {
			return open && now.Load == "ok" && len(now.Slots) == 2
		})
		s.ready(t, src)
		s.until(t, src.GetId(), "ready", func(open bool, _ eventsource.Carry, now eventsource.Now) bool {
			return open && len(now.Slots) == 2 && now.Slots[0].Current.Phase == eventsource.PhaseReady && now.Slots[1].Current.Phase == eventsource.PhaseReady
		})
	}

	// The engines' pass, as an engine runs it, counting its walks.
	// The pass is v1's engine's, with its hand-over: it tells only while v1
	// is current.
	var walks, handedOver atomic.Int64
	releases, err := engine.NewTemporalReleaseCluster(c, engine.NewTemporalRunReader(c), namespace, name, task.DefaultQueue, task.DefaultQueue)
	must.OKf(t, err, "the releases")
	pass := &engine.SourcePass{Starter: s.starter, Documents: docs, Confirmed: records.Confirmed, Interval: 2 * time.Second, Readmit: 5 * time.Minute,
		Logger: logger, Walked: func(time.Time) { walks.Add(1) },
		Did: func(d engine.PassDid) {
			if d == engine.PassHandover {
				handedOver.Add(1)
			}
		},
		Handover: &engine.SourceHandover{BuildID: "v1", Releases: releases, Fleet: oneSourceHost{}, Index: engine.SourceIndex(c, namespace),
			Spec: docs.ReadSpec, MaxSources: 10,
			Withheld: func(cause string, ids []string) { t.Logf("a walk withheld its hand-overs: %s %v", cause, ids) }}}
	passCtx, stopPass := context.WithCancel(ctx)
	passDone := make(chan struct{})
	go func() { defer close(passDone); pass.Run(passCtx) }()
	t.Cleanup(func() { stopPass(); <-passDone })
	awaitWalks := func(n int64) {
		t.Helper()
		target := walks.Load() + n
		deadline := time.Now().Add(2 * time.Minute)
		for walks.Load() < target {
			if time.Now().After(deadline) {
				t.Fatalf("the pass walked %d times in two minutes; want %d more", walks.Load(), n)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	// blocked waits until id's latest execution, on v2, has failed its
	// workflow task three times, and returns that execution.
	blocked := func(id string) (run string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for {
			resp, err := describeExecution(c, ctx, id, "")
			must.OKf(t, err, "describe %s", id)
			info := resp.GetWorkflowExecutionInfo()
			// Only v2 fails a workflow task: one that keeps failing is v2's.
			if resp.GetPendingWorkflowTask().GetAttempt() >= 3 {
				t.Logf("%s blocked: run %s, versioning %v", id, info.GetExecution().GetRunId(), info.GetVersioningInfo())
				return info.GetExecution().GetRunId()
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s did not block: its workflow task is at attempt %d", id, resp.GetPendingWorkflowTask().GetAttempt())
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	// A write's sync blocks both on v2.
	armed.Store(true)
	runs := map[string]string{}
	for _, src := range []*orkstackv1.EventSource{a, b} {
		must.OKf(t, c.SignalWorkflow(ctx, src.GetId(), "", engine.SignalSourceSync, nil), "a write's sync")
		runs[src.GetId()] = blocked(src.GetId())
	}

	// OrkStack ends neither: over three walks each is the same execution,
	// open.
	awaitWalks(3)
	for id, run := range runs {
		if latest, open, _, _ := s.memo(t, id); latest != run || !open {
			t.Fatalf("OrkStack ended or replaced the blocked execution of %s: %s open %t; it was %s", id, latest, open, run)
		}
	}

	// The mistake: b ended by hand while v2 is routed. The pass starts it
	// again there, and it blocks again at once: its start's own sync.
	must.OKf(t, c.TerminateWorkflow(ctx, b.GetId(), runs[b.GetId()], "ended by hand on a routed release: the guide's mistake"), "end b")
	ended := runs[b.GetId()]
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if run := blocked(b.GetId()); run != ended {
			runs[b.GetId()] = run
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("b was not started again on v2 after it was ended there")
		}
		time.Sleep(500 * time.Millisecond)
	}

	// The release rolled back; then the operator ends each, one execution at
	// a time, and each starts on v1 from the record its ended execution kept.
	setCurrentVersion(t, ctx, c, v1, task.DefaultQueue)
	// The hand-over is at work: it moves the healthy source to v1, where
	// the pass starts it from what its execution kept.
	// A source handed over stops its instances before it ends, within its
	// stop wait (CancelWait, two minutes), so it is given four.
	healthyRun, _, _, _ := s.memo(t, healthy.GetId())
	movedBy := time.Now().Add(4 * time.Minute)
	for {
		run, open, carry, now := s.memo(t, healthy.GetId())
		if run != healthyRun && open && now.Load == "ok" && carry.Continued != nil && carry.Continued.How == eventsource.EndedHandover {
			break
		}
		if time.Now().After(movedBy) {
			t.Fatalf("the hand-over did not move the healthy source in four minutes (told %d times): run %s, carry %+v", handedOver.Load(), run, carry)
		}
		time.Sleep(time.Second)
	}
	// Pinned, and told nothing: neither blocked source moves. Over three
	// more walks each is the same execution, its workflow task still
	// failing, which only v2 does; and the hand-over, which named the
	// healthy source, named neither.
	awaitWalks(3)
	for _, line := range strings.Split(log.String(), "\n") {
		if !strings.Contains(line, "handed over to the current release") {
			continue
		}
		if strings.Contains(line, a.GetId()) || strings.Contains(line, b.GetId()) {
			t.Fatalf("the hand-over told a blocked source: %s", line)
		}
	}
	if !strings.Contains(log.String(), "handed over to the current release\" event_source_id="+healthy.GetId()) {
		t.Fatalf("the engine's log names no hand-over of the healthy source")
	}
	// a ran on v2 and is pinned there: its execution is the same, and its
	// workflow task is seen failing again (between retries it is not
	// pending) within a minute. b's execution, started again by the
	// mistake, never completed a workflow task, so it is pinned to no
	// release, and the release the cluster now routes to runs it: the same
	// execution loads, by itself, with no operator's end.
	{
		id, run := a.GetId(), runs[a.GetId()]
		failing := time.Now().Add(time.Minute)
		for {
			resp, err := describeExecution(c, ctx, id, "")
			must.OKf(t, err, "describe %s", id)
			if got := resp.GetWorkflowExecutionInfo().GetExecution().GetRunId(); got != run {
				t.Fatalf("after the rollback %s is run %s; want %s, still pinned to v2", id, got, run)
			}
			if resp.GetPendingWorkflowTask().GetAttempt() >= 3 {
				break
			}
			if time.Now().After(failing) {
				t.Fatalf("after the rollback %s's workflow task was not seen failing again in a minute", id)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	loaded := time.Now().Add(2 * time.Minute)
	for {
		run, open, carry, now := s.memo(t, b.GetId())
		if run != runs[b.GetId()] {
			t.Fatalf("b's execution %s was replaced by %s; the release the cluster routes to was to run it", runs[b.GetId()], run)
		}
		if open && now.Load == "ok" && carry.Continued != nil && carry.Continued.How == eventsource.EndedAbandoned {
			break
		}
		if time.Now().After(loaded) {
			t.Fatalf("b's execution, pinned to no release, was not run on v1 in two minutes: carry %+v, now %+v", carry, now)
		}
		time.Sleep(time.Second)
	}
	for _, src := range []*orkstackv1.EventSource{a} {
		id := src.GetId()
		_, _, kept, _ := s.memo(t, id)
		must.OKf(t, c.TerminateWorkflow(ctx, id, runs[id], "blocked on a release no longer routed to (docs/DEPLOY.md, \"A blocked event source\")"), "end %s", id)
		started := s.until(t, id, "started on v1 from its record", func(open bool, carry eventsource.Carry, now eventsource.Now) bool {
			return open && now.Load == "ok" && carry.Continued != nil && carry.Continued.How == eventsource.EndedAbandoned
		})
		if started == runs[id] {
			t.Fatalf("%s was not started again", id)
		}
		_, _, carry, _ := s.memo(t, id)
		if (carry.Good == nil) != (kept.Good == nil) || carry.Good != nil && (carry.Good.Revision != kept.Good.Revision || carry.Good.Digest != kept.Good.Digest) {
			t.Errorf("%s: the revision that worked is %+v; the ended execution kept %+v", id, carry.Good, kept.Good)
		}
		if kept.Target == nil || carry.Target == nil || carry.Target.Revision != kept.Target.Revision || carry.Target.Digest != kept.Target.Digest {
			t.Errorf("%s: it runs revision %+v; the ended execution ran %+v", id, carry.Target, kept.Target)
		}
		if carry.NextEpoch < kept.NextEpoch {
			t.Errorf("%s: its epochs began again at %d; the ended execution had reached %d", id, carry.NextEpoch, kept.NextEpoch)
		}
		// It takes the sync that blocked it on v2, which only v1 does.
		must.OKf(t, c.SignalWorkflow(ctx, id, "", engine.SignalSourceSync, nil), "a sync on v1")
		awaitWalks(2)
		resp, err := describeExecution(c, ctx, id, started)
		must.OKf(t, err, "describe %s", id)
		if attempt := resp.GetPendingWorkflowTask().GetAttempt(); attempt > 1 || resp.GetWorkflowExecutionInfo().GetExecution().GetRunId() != started {
			t.Fatalf("%s on v1: its workflow task is at attempt %d, run %s", id, attempt, resp.GetWorkflowExecutionInfo().GetExecution().GetRunId())
		}
	}
}
