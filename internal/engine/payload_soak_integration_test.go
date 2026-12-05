//go:build integration

package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// sealedSoakStarter starts every run sealed under a tree key of its own, as
// the API does for a namespace that selects a payload key. The soak serves
// no authentication, under which alone the API admits a sealed tree, so the
// sealing is the starter's: the run, its engines and its Orkers are as they
// are for any sealed run.
type sealedSoakStarter struct {
	*engine.TemporalStarter
	data payloadcrypt.DataKeySource
	ek   *payloadcrypt.Key

	mu    sync.Mutex
	trees map[string]*payloadcrypt.Key
	// checked: the run's histories were checked for sealing (recorded).
	checked atomic.Bool
}

func (s *sealedSoakStarter) StartRun(ctx context.Context, runID string, wf *orkstackv1.Orkflow, input *orkstackv1.Payload, plan engine.RunPlan) error {
	_, err := s.StartRunExecution(ctx, runID, wf, input, plan)
	return err
}

func (s *sealedSoakStarter) StartRunExecution(ctx context.Context, runID string, wf *orkstackv1.Orkflow, input *orkstackv1.Payload, plan engine.RunPlan) (string, error) {
	tree, memo, err := payloadcrypt.NewRunTree(ctx, s.data, s.ek, "default", "ns_default", runID)
	if err != nil {
		return "", err
	}
	plan.PayloadKey = &engine.PayloadKeyPlan{Format: 1, DataKeyID: memo.DataKeyID, EngineKeyID: memo.EngineKeyID}
	s.mu.Lock()
	s.trees[runID] = tree
	s.mu.Unlock()
	return s.StartSealedRunExecution(ctx, runID, wf, input, plan,
		engine.SealedStart{Scope: payloadcrypt.NewScope(tree, payloadcrypt.RunContext(runID)), Memo: memo})
}

// tree is runID's key, or nil for a run this starter did not start.
func (s *sealedSoakStarter) tree(runID string) *payloadcrypt.Key {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trees[runID]
}

// sealedResults seals each task result a soak Orker returns under its run's
// key, as a real Orker given the run's key does (orker.sealTaskResult), so
// the run's history carries what a sealed run's does.
type sealedResults struct {
	interceptor.WorkerInterceptorBase
	trees func(runID string) *payloadcrypt.Key
}

func (r *sealedResults) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	return &sealedResult{ActivityInboundInterceptorBase: interceptor.ActivityInboundInterceptorBase{Next: next}, trees: r.trees}
}

type sealedResult struct {
	interceptor.ActivityInboundInterceptorBase
	trees func(runID string) *payloadcrypt.Key
}

func (r *sealedResult) ExecuteActivity(ctx context.Context, in *interceptor.ExecuteActivityInput) (any, error) {
	out, err := r.Next.ExecuteActivity(ctx, in)
	info := activity.GetInfo(ctx)
	runID := info.WorkflowExecution.ID
	tree := r.trees(runID)
	if err != nil || out == nil || tree == nil || info.ActivityType.Name != task.ActivityExecuteTask {
		return out, err
	}
	return payloadcrypt.Seal(payloadcrypt.NewScope(tree, payloadcrypt.RunContext(runID)), out), nil
}

// sealedSoak is the task soak's stack sealing every run: its replica holds
// the engines' key, its control client, readers and projection open with
// it, and its Orkers open each task's input and seal each result.
func sealedSoak(t *testing.T) (func(*chaosStack) soakSeams, *sealedSoakStarter) {
	t.Helper()
	ek, err := payloadcrypt.NewKey(bytes.Repeat([]byte{7}, payloadcrypt.KeySize))
	must.OK(t, err)
	dk, err := payloadcrypt.NewKey(bytes.Repeat([]byte{9}, payloadcrypt.KeySize))
	must.OK(t, err)
	keys, err := payloadcrypt.NewEngineKeys(ek)
	must.OK(t, err)
	starter := &sealedSoakStarter{data: payloadcrypt.NewStaticDataKeys("pk_soak", dk), ek: ek, trees: map[string]*payloadcrypt.Key{}}
	return func(s *chaosStack) soakSeams {
		s.runKeys = engine.NewRunKeys(s.control, keys)
		dc := engine.NewDataConverter(keys).WithReaderKeys(s.runKeys.KeyFor)
		sealing := func(o client.Options, _ *payloadcrypt.EngineKeys) client.Options {
			o = engine.ClientOptions(o, keys)
			o.DataConverter, o.FailureConverter = dc, payloadcrypt.NewFailureConverter(dc, true)
			return o
		}
		control, err := client.NewClientFromExisting(s.control, sealing(client.Options{Namespace: s.namespace}, nil))
		must.OKf(t, err, "the sealing control client")
		t.Cleanup(control.Close)
		s.control = control
		s.reader = engine.NewTemporalRunReader(control).WithSnapshotStore(s.store).WithPayloadKeys(s.runKeys)
		starter.TemporalStarter = engine.NewTemporalStarterWithOrkerQueue(control, s.runQueue, s.orkerQueue)
		s.starter = starter.TemporalStarter
		s.orkerInterceptors = []interceptor.WorkerInterceptor{&sealedResults{trees: starter.tree}}
		s.openHistory = func(t *testing.T, h *historypb.History) *historypb.History { return openedHistory(t, h, starter.tree) }
		s.replay = func(h *historypb.History, runID string) error { return replaySealed(h, runID, keys) }
		s.recorded = func(t *testing.T, runID string, chain []string, histories []*historypb.History) {
			requireSealedHistories(t, s, runID, chain, histories)
			starter.checked.Store(true)
		}
		return soakSeams{
			starter:  starter,
			register: func(worker.Worker) {},
			behavior: func(b chaosBehavior) chaosBehavior { return b },
			dial:     sealing,
		}
	}, starter
}

// requireSealedHistories fails unless every generation of runID started
// sealed and every task's input and result in its histories is sealed: a
// soak that ran in plaintext would otherwise pass by measuring the wrong run.
func requireSealedHistories(t *testing.T, s *chaosStack, runID string, chain []string, histories []*historypb.History) {
	t.Helper()
	inputs, results := 0, 0
	for i, h := range histories {
		info, err := describeExecution(s.control, s.ctx, runID, chain[i])
		must.OKf(t, err, "describe %s's execution %s", runID, chain[i])
		if _, ok := info.GetWorkflowExecutionInfo().GetMemo().GetFields()[payloadcrypt.MemoField]; !ok {
			t.Fatalf("execution %d of %s carries no key", i, runID)
		}
		for _, ev := range h.GetEvents() {
			var ps []*commonpb.Payload
			switch ev.GetEventType() {
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
				ps = ev.GetWorkflowExecutionStartedEventAttributes().GetInput().GetPayloads()
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
				a := ev.GetActivityTaskScheduledEventAttributes()
				if a.GetActivityType().GetName() != task.ActivityExecuteTask {
					continue
				}
				ps = a.GetInput().GetPayloads()
				inputs++
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
				ps = ev.GetActivityTaskCompletedEventAttributes().GetResult().GetPayloads()
				results++
			default:
				continue
			}
			for j, p := range ps {
				if !payloadcrypt.IsSealed(p) {
					t.Fatalf("execution %d of %s: event %d (%v) payload %d is not sealed", i, runID, ev.GetEventId(), ev.GetEventType(), j)
				}
			}
		}
	}
	if inputs == 0 || results == 0 {
		t.Fatalf("%s's histories hold %d task inputs and %d results; the check read nothing", runID, inputs, results)
	}
	t.Logf("%s: %d generations, %d task inputs and %d results, every one sealed", runID, len(histories), inputs, results)
}

// TestIntegration_ASealedTaskCeilingRunCarriesOnAtAReducedCeiling is the
// reduced task ceiling's run (TestIntegration_ATaskCeilingRunCarriesOnAtAReducedCeiling)
// with every payload sealed: the same thresholds, generations, definition by
// reference and overlays, held by a run whose history carries what a sealed
// run's does, and every workflow task of it inside the deadlock detector's
// budget with its key opened at each read (payload-encryption.md §3, "A
// run's history costs more").
func TestIntegration_ASealedTaskCeilingRunCarriesOnAtAReducedCeiling(t *testing.T) {
	const n = reducedTaskCeiling
	ctx, cancel := context.WithTimeout(context.Background(), taskSoakShapeTimeout)
	defer cancel()
	holdLock(t, ctx, taskSoakLock())
	var shape taskSoakShape
	for _, candidate := range taskSoakShapes {
		if candidate.name == "flat-short" {
			shape = candidate
		}
	}
	seams, starter := sealedSoak(t)
	e, metrics := startTaskSoakWith(t, ctx, shape, n, seams)
	rec := soakTaskRun(t, ctx, e, metrics, shape, n)
	rec.Shape += "-sealed"
	if starter.tree(rec.RunID) == nil {
		t.Fatalf("run %s was not started by the sealing starter", rec.RunID)
	}
	if !starter.checked.Load() {
		t.Fatalf("run %s's histories were never checked for sealing", rec.RunID)
	}
	if rec.GenerationCount < 2 {
		rec.Missed = append(rec.Missed, fmt.Sprintf("the sealed run used %d generations; a reduced ceiling must still carry on at least once",
			rec.GenerationCount))
	}
	if pending := pendingWhenCarried(rec); pending*reducedTaskCeilingPendingShare < n {
		rec.Missed = append(rec.Missed, fmt.Sprintf("the sealed run carried on with %d of its %d tasks still pending, under 1/%d",
			pending, n, reducedTaskCeilingPendingShare))
	}
	if !rec.ByReference {
		rec.Missed = append(rec.Missed, "the sealed run did not pass its definition by reference")
	}
	if !rec.Overlays {
		rec.Missed = append(rec.Missed, "the sealed run did not write snapshot overlays")
	}
	t.Logf("sealed reduced task ceiling: %d tasks, %d generations, definition by reference %t, overlays %t; carried on with %d tasks pending",
		n, rec.GenerationCount, rec.ByReference, rec.Overlays, pendingWhenCarried(rec))
	reportTaskSoak(t, rec)
}

// openedHistory is a copy of h with every payload sealed for a run trees
// knows opened, so the soak's checks read it as they read a plaintext run's.
func openedHistory(t *testing.T, h *historypb.History, trees func(runID string) *payloadcrypt.Key) *historypb.History {
	t.Helper()
	out := proto.Clone(h).(*historypb.History)
	eachPayload(out.ProtoReflect(), func(p *commonpb.Payload) {
		if !payloadcrypt.IsSealed(p) {
			return
		}
		c, err := payloadcrypt.ParseContext(string(p.GetMetadata()[payloadcrypt.MetaContext]))
		must.OKf(t, err, "a sealed payload's context")
		tree := trees(c.ID)
		if c.Kind != payloadcrypt.KindRun || tree == nil {
			t.Fatalf("a payload sealed for %v, which this soak did not start", c)
		}
		opened, err := payloadcrypt.OpenPayload(tree, c, p)
		must.OKf(t, err, "open a payload sealed for %v", c)
		proto.Reset(p)
		proto.Merge(p, opened)
	})
	return out
}

// eachPayload calls f with every Payload held anywhere in m.
func eachPayload(m protoreflect.Message, f func(*commonpb.Payload)) {
	if p, ok := m.Interface().(*commonpb.Payload); ok {
		f(p)
		return
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Message() != nil {
				for i, l := 0, v.List(); i < l.Len(); i++ {
					eachPayload(l.Get(i).Message(), f)
				}
			}
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					eachPayload(mv.Message(), f)
					return true
				})
			}
		case fd.Message() != nil:
			eachPayload(v.Message(), f)
		}
		return true
	})
}

// replaySealed replays a sealed run's recorded history as an engine holding
// keys does, deadlock detection on.
func replaySealed(h *historypb.History, runID string, keys *payloadcrypt.EngineKeys) error {
	dc := engine.NewDataConverter(keys)
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		DataConverter: dc, FailureConverter: payloadcrypt.NewFailureConverter(dc, true),
		Interceptors: append(engine.RunWorkerInterceptors(), engine.PayloadInterceptor(keys)),
	})
	if err != nil {
		return err
	}
	engine.RegisterWorkflows(replayer)
	return replayer.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{
		OriginalExecution: replayExecution(runID, h),
	})
}
