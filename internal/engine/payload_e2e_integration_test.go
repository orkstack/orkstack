//go:build integration

package engine_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	archivecleanup "github.com/orkstack/orkstack/internal/archive"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/internal/testsupport/canary"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// sealedE2E is a deployment that seals: an engine holding the engines' key, an
// Orker given its runs' keys, and a plain client that stands for whoever can
// read the cluster and holds nothing.
type sealedE2E struct {
	*eachE2E
	plain client.Client
	ek    *payloadcrypt.Key
	data  payloadcrypt.DataKeySource
	keys  *payloadcrypt.EngineKeys
	// runKeys opens what this engine's activities are given of a sealed run.
	runKeys *engine.RunKeys
	tasks   *e2eTaskKeys
}

// e2eTaskKeys gives the Orker the keys of the runs this test started, in
// place of the engine's GetPayloadKey (P20b).
type e2eTaskKeys struct {
	mu   sync.Mutex
	byID map[string]*payloadcrypt.Key
}

func (k *e2eTaskKeys) KeyFor(_ context.Context, c payloadcrypt.Context) (*payloadcrypt.Key, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if key, ok := k.byID[c.ID]; ok && c.Kind == payloadcrypt.KindRun {
		return key, nil
	}
	return nil, errors.New("no key for " + c.String())
}

func startSealedE2E(t *testing.T) *sealedE2E {
	t.Helper()
	ek, err := payloadcrypt.NewKey(bytes.Repeat([]byte{7}, payloadcrypt.KeySize))
	must.OK(t, err)
	dk, err := payloadcrypt.NewKey(bytes.Repeat([]byte{9}, payloadcrypt.KeySize))
	must.OK(t, err)
	keys, err := payloadcrypt.NewEngineKeys(ek)
	must.OK(t, err)
	s := &sealedE2E{ek: ek, data: payloadcrypt.NewStaticDataKeys("pk_e2e", dk), keys: keys,
		tasks: &e2eTaskKeys{byID: map[string]*payloadcrypt.Key{}}}
	s.eachE2E = startEachE2EOver(t, true, eachE2ETracing{}, func(e *eachE2E) client.Client {
		s.plain = e.temporal
		// The gate's start carries the run attributes too.
		usable, err := task.EnsureRunSearchAttributes(e.ctx, s.plain, e.namespace)
		must.OKf(t, err, "register the run attributes")
		if !usable {
			t.Fatal("the run attributes are not usable")
		}
		usable, err = task.EnsureConcurrencySearchAttributes(e.ctx, s.plain, e.namespace)
		must.OKf(t, err, "register the concurrency attributes")
		if !usable {
			t.Fatal("the concurrency attributes are not usable")
		}
		e.registerRun = func(w worker.Worker) { engine.RegisterGateActivities(w, engine.NewGateActivities(s.plain)) }
		s.runKeys = engine.NewRunKeys(s.plain, keys)
		o := engine.ClientOptions(client.Options{Namespace: e.namespace}, keys)
		dc := engine.NewDataConverter(keys).WithReaderKeys(s.runKeys.KeyFor)
		o.DataConverter, o.FailureConverter = dc, payloadcrypt.NewFailureConverter(dc, true)
		sealing, err := client.NewClientFromExisting(s.plain, o)
		must.OKf(t, err, "the sealing engine's client")
		return sealing
	})
	s.startSealingOrker()
	return s
}

// startSealingOrker starts a real Orker as cmd/orker registers one, hosting
// pins, dialed with converters that seal.
func (s *sealedE2E) startSealingOrker() {
	t := s.t
	indexes, err := artifacts.NewEachIndexStore(s.ctx, s.cfg)
	must.OKf(t, err, "open line-index store")
	refs, _ := s.store.(artifacts.RefPredictor)
	activities := orker.NewActivitiesWithOptions(s.store, orker.Options{
		Logs: s.logs, Commits: s.commits, Attempts: s.attempts, Refs: refs, EachIndexes: indexes,
		Pool: task.DefaultPool, OrkerID: proof.OrkerID("sealed-" + s.runQueue), WorkRoot: s.workRoot, MaxPins: 1,
	}).WithTaskKeys(s.tasks)
	if err := activities.Boot(s.ctx); err != nil {
		infraAbsent(t, "orker boot checks failed: %v", err)
	}
	dc := payloadcrypt.NewConverter(converter.GetDefaultDataConverter(), nil)
	c, err := client.NewClientFromExisting(s.plain, client.Options{Namespace: s.namespace,
		DataConverter: dc, FailureConverter: payloadcrypt.NewFailureConverter(dc, true)})
	must.OKf(t, err, "the Orker's client")
	t.Cleanup(c.Close)
	w := worker.New(c, s.orkerQueue, worker.Options{
		DisableRegistrationAliasing: true, DisableWorkflowWorker: true,
		EnableSessionWorker: true, MaxConcurrentSessionExecutionSize: 1,
		Interceptors: []interceptor.WorkerInterceptor{activities.WorkerInterceptor()},
	})
	activities.RegisterTaskActivities(w)
	must.OKf(t, w.Start(), "start the sealing Orker")
	t.Cleanup(w.Stop)
}

// startRun starts wf as a run, sealed under a tree key of its own or, for the
// control, in plaintext, and waits for its end.
func (s *sealedE2E) startRun(wf *orkstackv1.Orkflow, plan engine.RunPlan, sealed bool) (runID string, err error) {
	s.t.Helper()
	run := s.launchRun(wf, plan, sealed)
	return run.GetID(), run.Get(s.ctx, nil)
}

// launchRun starts wf as startRun does and does not wait for its end.
func (s *sealedE2E) launchRun(wf *orkstackv1.Orkflow, plan engine.RunPlan, sealed bool) client.WorkflowRun {
	t := s.t
	t.Helper()
	runID := engine.NewRunID()
	wf.Namespace = "default"
	input, err := structpbStruct(map[string]any{"who": engine.Canary})
	must.OK(t, err)
	memo := engine.RunStartMemo(wf, plan)
	scope := payloadcrypt.Unsealed()
	if sealed {
		tree, field, err := payloadcrypt.NewRunTree(s.ctx, s.data, s.ek, "default", "ns_default", runID)
		must.OK(t, err)
		memo[payloadcrypt.MemoField] = field
		scope = payloadcrypt.NewScope(tree, payloadcrypt.RunContext(runID))
		s.tasks.mu.Lock()
		s.tasks.byID[runID] = tree
		s.tasks.mu.Unlock()
	}
	terminateAll(t, s.plain, runID)
	run, err := s.temporal.ExecuteWorkflow(s.ctx, client.StartWorkflowOptions{ID: runID, TaskQueue: s.runQueue, Memo: memo},
		engine.RunWorkflowType, payloadcrypt.Seal(scope, runID), payloadcrypt.Seal(scope, wf),
		payloadcrypt.Seal(scope, &orkstackv1.Payload{Data: input}), payloadcrypt.Seal(scope, plan))
	must.OKf(t, err, "start run %s", runID)
	return run
}

// reader is a replica's reader holding the engines' key.
func (s *sealedE2E) reader() *engine.TemporalRunReader {
	return engine.NewTemporalRunReader(s.plain).WithSnapshotStore(s.snapshots).WithPayloadKeys(engine.NewRunKeys(s.plain, s.keys))
}

// restartSealingEngine replaces this process's engine with one whose engines'
// payload key file is keyFile: its workers stop and start again over a client
// that holds the new key, as an operator restarts an engine with a different
// key file. Its Orker is another process and keeps hosting the runs it was
// given. The old key is no longer in any engine's memory when this returns.
func (s *sealedE2E) restartSealingEngine(keyFile string) {
	t := s.t
	t.Helper()
	s.mu.Lock()
	oldRun, oldEvent := s.runWorker, s.eventWorker
	s.runWorker, s.eventWorker = nil, nil
	s.mu.Unlock()
	if oldRun != nil {
		oldRun.Stop()
	}
	if oldEvent != nil {
		oldEvent.Stop()
	}
	keys, err := payloadcrypt.LoadEngineKeys([]string{keyFile})
	must.OKf(t, err, "load the engines' payload key file")
	ek, err := payloadcrypt.LoadKeyFile(keyFile)
	must.OKf(t, err, "load the engines' payload key")
	runKeys := engine.NewRunKeys(s.plain, keys)
	o := engine.ClientOptions(client.Options{Namespace: s.namespace}, keys)
	dc := engine.NewDataConverter(keys).WithReaderKeys(runKeys.KeyFor)
	o.DataConverter, o.FailureConverter = dc, payloadcrypt.NewFailureConverter(dc, true)
	sealing, err := client.NewClientFromExisting(s.plain, o)
	must.OKf(t, err, "the restarted engine's client")
	t.Cleanup(sealing.Close)
	s.keys, s.ek, s.runKeys, s.temporal = keys, ek, runKeys, sealing
	s.startRunWorker()
	s.startEventWorker()
}

// describe is what the cluster says of workflowID's current execution.
func (s *sealedE2E) describe(workflowID string) *workflowservice.DescribeWorkflowExecutionResponse {
	s.t.Helper()
	described, err := s.plain.DescribeWorkflow(s.ctx, workflowID, "")
	must.OKf(s.t, err, "describe %s", workflowID)
	return described.RawResponse
}

// quotes is every place the cluster holds the canary of workflowID in
// plaintext, or a payload header a local activity's key travels in (never
// recorded): every generation's recorded events, its memo and its search
// attributes (canary.Find).
func (s *sealedE2E) quotes(workflowID string) []string {
	s.t.Helper()
	found, err := canary.Find(s.ctx, s.plain, workflowID, engine.Canary, "ork-payload-")
	must.OKf(s.t, err, "sweep %s", workflowID)
	return found
}

// plainLocalResults is every local activity of workflowID whose result its
// history holds unsealed, and how many results it holds.
func (s *sealedE2E) plainLocalResults(workflowID string) (plain []string, results int) {
	t := s.t
	t.Helper()
	events := s.plain.GetWorkflowHistory(s.ctx, workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		must.OKf(t, err, "history of %s", workflowID)
		marker := e.GetMarkerRecordedEventAttributes()
		if marker.GetMarkerName() != "LocalActivity" {
			continue
		}
		for _, p := range marker.GetDetails()["result"].GetPayloads() {
			results++
			if !payloadcrypt.IsSealed(p) {
				plain = append(plain, fmt.Sprintf("event %d: %s", e.GetEventId(), marker.GetDetails()["data"].GetPayloads()[0].GetData()))
			}
		}
	}
	return plain, results
}

func (s *sealedE2E) shell(id, script string, needs ...string) *orkstackv1.Task {
	return &orkstackv1.Task{Id: id, Uses: s.alpine, Image: &orkstackv1.ImageRef{Reference: s.alpine, Pinned: s.alpine},
		Needs: needs, Command: []string{"/bin/sh", "-c", script}, TimeoutSeconds: 120, Network: orkstackv1.NetworkMode_NETWORK_MODE_NONE}
}

const sealedValues = ` && printf '{"who":"` + engine.Canary + `"}' > /orkstack/output/values.json`

// TestIntegration_ASealedRunEndToEnd: a sealed run with a pin, a fan-out over
// an artifact's lines and a concurrency limit runs on a real Orker to success;
// of its input, its definition, its tasks' values, its artifacts' contents and
// its failures the cluster holds nothing in plaintext, and a replica that
// holds the engines' key reads all of it back.
func TestIntegration_ASealedRunEndToEnd(t *testing.T) {
	s := startSealedE2E(t)

	t.Run("a pin, a line index and a limit", func(t *testing.T) {
		rows := fmt.Sprintf(`printf '%%s\n' '{"n":"%s-1"}' '{"n":"%s-2"}' > /orkstack/output/artifacts/rows.jsonl`, engine.Canary, engine.Canary)
		with, err := structpbStruct(map[string]any{"n": "{{ .each.item.n }}"})
		must.OK(t, err)
		convert := s.shell("convert", `cat /orkstack/input/config.json`+sealedValues, "list")
		convert.With = with
		convert.Each = &orkstackv1.EachSpec{OverArtifact: "list/rows.jsonl", Format: orkstackv1.EachLineFormat_EACH_LINE_FORMAT_JSONL,
			As: "item", MaxItems: 10, MaxParallel: 2,
			Source: &orkstackv1.EachSource{Artifact: &orkstackv1.EachArtifactSource{Producer: "list", Name: "rows.jsonl"}}}
		keep := s.shell("keep", `printf `+engine.Canary+` > /orkstack/shared/note`+sealedValues, "convert")
		read := s.shell("read", `grep -q `+engine.Canary+` /orkstack/shared/note`+sealedValues, "keep")
		for _, pinned := range []*orkstackv1.Task{keep, read} {
			pinned.Pin, pinned.RunAsOrkerUser = "share", true
		}
		wf := &orkstackv1.Orkflow{Name: "sealed_e2e", Version: "1", Description: engine.Canary, Pins: []*orkstackv1.Pin{{Name: "share"}},
			Tasks: []*orkstackv1.Task{s.shell("list", rows+sealedValues), convert, keep, read}}
		plan := s.plan()
		plan.EachLines = engine.DefaultEachLinesPolicy()
		// A rendered key is readable in the cluster (ENC-D31), so this one
		// holds no run data.
		key := "sealed-e2e-" + s.namespace
		run := 0
		gate := engine.GateID("default", "", key)
		plan.Concurrency = &engine.ConcurrencyPlan{
			Slots: []engine.ConcurrencySlotPlan{{GateID: gate, Key: key, Label: key, Limit: 1,
				Strategy: engine.ConcurrencyStrategyQueue, QueueTimeoutSeconds: 120}},
			Run: &run, SeqBase: 1, GateQueue: s.runQueue, Namespace: "default",
			AcquireTimeout: 30 * time.Second, AcquireBackoffMin: 200 * time.Millisecond, AcquireBackoffMax: 2 * time.Second,
			RequeueInterval: time.Minute, RequeueBackoffFactor: 2, RequeueIntervalMax: 4 * time.Minute,
			PerSlotBytes: 2048, EventHoldersShown: 5, Gate: engine.DefaultGateTunables(),
		}
		runID, err := s.startRun(wf, plan, true)
		must.OKf(t, err, "the sealed run")
		for _, where := range s.quotes(runID) {
			t.Errorf("the cluster holds the run's data in plaintext at %s", where)
		}
		if plain, results := s.plainLocalResults(runID); len(plain) > 0 || results == 0 {
			t.Errorf("of the run's %d local activities' results the cluster holds in plaintext %v", results, plain)
		}
		for _, where := range s.quotes(gate) {
			t.Errorf("the limit's gate holds the run's data in plaintext at %s", where)
		}
		got, err := s.reader().GetRun(s.ctx, runID)
		must.OKf(t, err, "read the run back")
		if got.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || got.GetInput().GetData().AsMap()["who"] != engine.Canary ||
			len(got.GetTaskRuns()) != 4 || taskRunNamed(got, "convert").GetEach().GetCount() != 2 {
			t.Fatalf("read back %v", got)
		}
		events, err := s.reader().Events(s.ctx, runID, 0)
		must.OKf(t, err, "read the run's events back")
		if last := events[len(events)-1]; last.GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED {
			t.Fatalf("the last event is %v", last)
		}
		// A replica holding no key is told nothing of it.
		if blind, err := engine.NewTemporalRunReader(s.plain).Events(s.ctx, runID, 0); err == nil || strings.Contains(fmt.Sprint(blind, err), engine.Canary) {
			t.Fatalf("a reader with no key read %v, %v", blind, err)
		}
		s.awaitSlotFree(gate)
	})

	// The control: unsealed, the same data is in the cluster, so the scan sees
	// what there is to see.
	for _, sealed := range []bool{true, false} {
		t.Run(fmt.Sprintf("a failing run, sealed %v", sealed), func(t *testing.T) {
			wf := &orkstackv1.Orkflow{Name: "sealed_fails", Version: "1", Tasks: []*orkstackv1.Task{
				s.shell("fails", `echo `+engine.Canary+` >&2; exit 3`)}}
			runID, err := s.startRun(wf, s.plan(), sealed)
			if err == nil {
				t.Fatal("the run did not fail")
			}
			found := s.quotes(runID)
			if sealed && len(found) > 0 {
				t.Errorf("the cluster holds the failing run's data in plaintext at %v", found)
			}
			if !sealed && len(found) == 0 {
				t.Error("the scan found nothing in an unsealed run: it proves nothing of a sealed one")
			}
			got, err := s.reader().GetRun(s.ctx, runID)
			must.OKf(t, err, "read the failed run back")
			row := taskRunNamed(got, "fails")
			if got.GetStatus() != orkstackv1.Status_STATUS_FAILED || !strings.Contains(row.GetError().GetMessage(), "3") ||
				row.GetError().GetCategory() != orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED {
				t.Fatalf("read back %v / %v", got.GetError(), row.GetError())
			}
			if msg := got.GetError().GetMessage(); msg == "" || msg == got.GetError().GetCode() || msg == payloadcrypt.Withheld {
				t.Fatalf("the failure reads back as %q, not its own sentence", msg)
			}
		})
	}
}

// awaitSlotFree waits until the gate has closed or holds nothing: the sealed
// run's release reached a gate that holds no key.
func (s *sealedE2E) awaitSlotFree(gate string) {
	t := s.t
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		described := s.describe(gate)
		if described.GetWorkflowExecutionInfo().GetCloseTime() != nil {
			return
		}
		value, err := s.plain.QueryWorkflow(s.ctx, gate, "", engine.GateQueryState)
		must.OKf(t, err, "ask the gate")
		var view engine.GateStateView
		must.OKf(t, value.Get(&view), "read the gate")
		if len(view.State.Holders) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the sealed run's slot was never released: %v", view.State.Holders)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestIntegration_ASealedSchedulesFires: a sealed schedule's fires, on a real
// Schedule: one its preparation kept from starting a run completes with its
// code, and one it refuses fails. The fire opens its own preparation's
// failure, as the SDK wrote it into the history; neither its history nor its
// memo, which is plaintext, quotes the record, the reason's text or the
// refusal.
func TestIntegration_ASealedSchedulesFires(t *testing.T) {
	s := startSealedE2E(t)
	suffix := fmt.Sprintf("%08x", time.Now().UnixNano()&0xffffffff)
	scheduleID := "sch-00000000" + suffix
	key, field, err := payloadcrypt.NewSchedule(s.ctx, s.data, s.ek, "default", "ns_default", scheduleID)
	must.OK(t, err)
	scope := payloadcrypt.NewScope(key, payloadcrypt.ScheduleContext(scheduleID))

	var mu sync.Mutex
	var records []*orkstackv1.ScheduleRecord
	queue := s.runQueue + "-fires"
	w := worker.New(s.temporal, queue, worker.Options{DisableRegistrationAliasing: true, LocalActivityWorkerOnly: true})
	engine.RegisterWorkflows(w)
	w.RegisterActivityWithOptions(func(_ context.Context, rec *orkstackv1.ScheduleRecord, _ time.Time, _ time.Time) (*orkstackv1.ScheduledRunPreparation, error) {
		mu.Lock()
		defer mu.Unlock()
		records = append(records, rec)
		if len(records) == 1 {
			return nil, engine.NewFireNotStarted(engine.FireNotStarted{Code: engine.FireSkippedConcurrencyCode, Message: "key " + engine.Canary + " was full"})
		}
		return nil, temporal.NewNonRetryableApplicationError("no Orkflow for "+engine.Canary, engine.ScheduleFireRefusedType, nil)
	}, activity.RegisterOptions{Name: engine.ActivityPrepareScheduledRun})
	must.OKf(t, w.Start(), "start the fires' worker")
	t.Cleanup(w.Stop)

	input, err := structpbStruct(map[string]any{"who": engine.Canary})
	must.OK(t, err)
	rec := &orkstackv1.ScheduleRecord{ScheduleId: scheduleID, Name: "sealed_" + suffix, Namespace: "default",
		OrkflowName: "sealed_e2e", Input: &orkstackv1.Payload{Data: input},
		Spec: &orkstackv1.ScheduleSpec{Cron: []string{"0 2 * * *"}}}
	handle, err := s.temporal.ScheduleClient().Create(s.ctx, client.ScheduleOptions{
		ID: scheduleID, Spec: client.ScheduleSpec{CronExpressions: []string{"0 2 * * *"}},
		Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		Action: &client.ScheduleWorkflowAction{ID: engine.ScheduleFireWorkflowIDPrefix + scheduleID,
			Workflow: engine.ScheduleFireWorkflowType, TaskQueue: queue,
			Args: []any{payloadcrypt.Seal(scope, rec)}, Memo: map[string]any{payloadcrypt.MemoField: field}},
	})
	must.OKf(t, err, "create the sealed schedule")
	t.Cleanup(func() { _ = handle.Delete(context.Background()) })

	for n := 1; n <= 2; n++ {
		must.OKf(t, handle.Trigger(s.ctx, client.ScheduleTriggerOptions{Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL}), "fire %d", n)
		ids := scheduleFireIDs(t, s.ctx, s.plain, scheduleID, n)
		fire := ids[n-1]
		fireErr := s.plain.GetWorkflow(s.ctx, fire, "").Get(s.ctx, nil)
		described := s.describe(fire)
		memo := func(name string) string {
			var v string
			if p, ok := described.GetWorkflowExecutionInfo().GetMemo().GetFields()[name]; ok {
				must.OKf(t, converter.GetDefaultDataConverter().FromPayload(p, &v), "memo %s", name)
			}
			return v
		}
		switch n {
		case 1:
			must.OKf(t, fireErr, "a fire a limit kept from starting a run")
			if memo(engine.MemoScheduleFireSkipCode) != engine.FireSkippedConcurrencyCode || memo(engine.MemoScheduleFireSkipMessage) == "" {
				t.Fatalf("the skipped fire's memo says %q, %q", memo(engine.MemoScheduleFireSkipCode), memo(engine.MemoScheduleFireSkipMessage))
			}
		case 2:
			if fireErr == nil || memo(engine.MemoScheduleFireRefusal) == "" {
				t.Fatalf("a refused fire ended %v, memo %q", fireErr, memo(engine.MemoScheduleFireRefusal))
			}
		}
		for _, where := range s.quotes(fire) {
			t.Errorf("fire %d: the cluster holds its data in plaintext at %s", n, where)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(records) != 2 || records[0].GetInput().GetData().AsMap()["who"] != engine.Canary {
		t.Fatalf("the fires' preparations were given %v", records)
	}
	stored, err := handle.Describe(s.ctx)
	must.OKf(t, err, "describe the schedule")
	if strings.Contains(fmt.Sprint(stored.Schedule.Action), engine.Canary) {
		t.Error("the schedule's stored action holds its record in plaintext")
	}
}

// awayDataKeys is a payload-key provider that has gone away: every ask for a
// data key fails, and is counted.
type awayDataKeys struct{ asked atomic.Int32 }

func (a *awayDataKeys) DataKey(context.Context, string) (string, *payloadcrypt.Key, error) {
	a.asked.Add(1)
	return "", nil, errors.New("the payload-key provider does not answer")
}

// TestIntegration_ASealedRunOutlivesItsProvider: once a sealed run is
// started, its provider is never asked again: with the provider gone for the
// run's whole life, a run completes, is read back, a second is cancelled and
// read back, both are archived and read from the archive, and the first
// replays from its history (payload-encryption.md §11, the first bullet).
func TestIntegration_ASealedRunOutlivesItsProvider(t *testing.T) {
	s := startSealedE2E(t)
	away, provider := &awayDataKeys{}, s.data
	start := func(wf *orkstackv1.Orkflow) client.WorkflowRun {
		s.data = provider
		run := s.launchRun(wf, s.plan(), true)
		// The provider goes away the moment the run is started.
		s.data = away
		return run
	}

	done := start(&orkstackv1.Orkflow{Name: "outlives", Version: "1", Tasks: []*orkstackv1.Task{
		s.shell("first", `true`+sealedValues), s.shell("second", `true`+sealedValues, "first")}})
	must.OKf(t, done.Get(s.ctx, nil), "a sealed run with its provider away")

	long := start(&orkstackv1.Orkflow{Name: "outlives_cancel", Version: "1", Tasks: []*orkstackv1.Task{
		s.shell("wait", `sleep 300`+sealedValues)}})
	deadline := time.Now().Add(2 * time.Minute)
	for {
		got, err := s.reader().GetRun(s.ctx, long.GetID())
		if err == nil && taskRunNamed(got, "wait").GetStatus() == orkstackv1.Status_STATUS_RUNNING {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run to cancel never ran its task: %v, %v", got, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	must.OKf(t, s.plain.CancelWorkflow(s.ctx, long.GetID(), ""), "cancel the sealed run")
	_ = long.Get(s.ctx, nil)

	archive, err := artifacts.NewRunArchive(s.cfg)
	must.OKf(t, err, "open the run archive")
	archiver := engine.NewHistoryArchiver(s.reader(), engine.NewRunArchiver(archive))
	for runID, want := range map[string]orkstackv1.Status{done.GetID(): orkstackv1.Status_STATUS_SUCCEEDED, long.GetID(): orkstackv1.Status_STATUS_CANCELED} {
		got, err := s.reader().GetRun(s.ctx, runID)
		must.OKf(t, err, "read %s back", runID)
		if got.GetStatus() != want || got.GetInput().GetData().AsMap()["who"] != engine.Canary {
			t.Fatalf("%s read back %v with input %v, want %v", runID, got.GetStatus(), got.GetInput(), want)
		}
		for _, where := range s.quotes(runID) {
			t.Errorf("%s: the cluster holds the run's data in plaintext at %s", runID, where)
		}
		must.OKf(t, archiver.ArchiveFromHistory(s.ctx, runID), "archive %s", runID)
		body, err := archive.GetRun(s.ctx, runID)
		must.OKf(t, err, "read %s's archive", runID)
		archived, _, err := engine.UnmarshalRunArchive(body)
		must.OKf(t, err, "decode %s's archive", runID)
		if archived.GetStatus() != want || archived.GetInput().GetData().AsMap()["who"] != engine.Canary {
			t.Fatalf("%s archived %v with input %v, want %v", runID, archived.GetStatus(), archived.GetInput(), want)
		}
	}

	h := s.plain.GetWorkflowHistory(s.ctx, done.GetID(), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	history := &historypb.History{}
	for h.HasNext() {
		e, err := h.Next()
		must.OKf(t, err, "history of %s", done.GetID())
		history.Events = append(history.Events, e)
	}
	dc := engine.NewDataConverter(s.keys).WithReaderKeys(s.runKeys.KeyFor)
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		DataConverter: dc, FailureConverter: payloadcrypt.NewFailureConverter(dc, true),
		Interceptors: append(engine.RunWorkerInterceptors(), engine.PayloadInterceptor(s.keys)),
	})
	must.OKf(t, err, "a replayer")
	engine.RegisterWorkflows(replayer)
	must.OKf(t, replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{
		OriginalExecution: replayExecution(done.GetID(), history)}), "replay the sealed run with its provider away")

	if n := away.asked.Load(); n != 0 {
		t.Fatalf("the provider was asked %d times after the runs started", n)
	}
}

// writeSealedEngineKeyFile writes an engines' payload key file, owner-only as
// payloadcrypt.LoadKeyFile requires, and returns its path.
func writeSealedEngineKeyFile(t *testing.T, fill byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.key")
	if err := os.WriteFile(path, bytes.Repeat([]byte{fill}, payloadcrypt.KeySize), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// sealedSweepObserver is cmd/ork's sweepObserver wiring: it hands each pass to
// the engine's telemetry observer, which records the key-unavailable gauge and
// the archived_without_key outcome.
type sealedSweepObserver struct {
	o   *telemetry.EngineObserver
	now func() time.Time
}

var _ archivecleanup.SweepObserver = sealedSweepObserver{}

func (s sealedSweepObserver) ObserveSweep(ctx context.Context, r archivecleanup.SweepResult) {
	now := s.now()
	var seconds float64
	if r.Unconfirmed > 0 && !r.EarliestExpiry.IsZero() {
		seconds = r.EarliestExpiry.Sub(now).Seconds()
	}
	var outcome string
	var short float64
	if c := r.RetentionCheck; c != nil {
		outcome = c.Outcome
		if c.Outcome == archivecleanup.RetentionShort || c.ShortBefore {
			short = (c.Needed - c.Found).Seconds()
		}
	}
	s.o.RecordArchiveSweep(ctx, telemetry.ArchiveSweepPass{
		RetentionOutcome:      outcome,
		RetentionShortSeconds: short,
		Archived:              int64(r.Archived),
		Unverified:            int64(r.Unverified),
		Failed:                int64(r.Failed),
		Expired:               int64(r.Expired),
		Unconfirmed:           int64(r.Unconfirmed),
		KeyUnavailable:        int64(r.KeyUnavailable),
		ArchivedWithoutKey:    int64(r.ArchivedWithoutKey),
		SecondsToExpiry:       seconds,
		ListFailed:            r.ListFailed,
		StoreFailed:           r.StoreFailed,
		IntervalTooLong:       r.IntervalTooLong,
		At:                    now,
	})
}

type sealedSweepMetrics struct {
	keyUnavailable int64
	keySeen        bool
	outcomes       map[string]int64
	outcomeSeen    map[string]bool
}

func readSealedSweepMetrics(t *testing.T, reader sdkmetric.Reader) sealedSweepMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	must.OKf(t, reader.Collect(context.Background(), &rm), "collect the sweep's metrics")
	got := sealedSweepMetrics{outcomes: map[string]int64{}, outcomeSeen: map[string]bool{}}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Gauge[int64]:
				if m.Name == "ork.archive.sweep.key_unavailable" {
					if len(data.DataPoints) != 1 {
						t.Fatalf("%s has %d data points, want 1", m.Name, len(data.DataPoints))
					}
					got.keyUnavailable, got.keySeen = data.DataPoints[0].Value, true
				}
			case metricdata.Sum[int64]:
				if m.Name == "ork.archive.sweep.runs" {
					for _, dp := range data.DataPoints {
						outcome, _ := dp.Attributes.Value(telemetry.AttrOutcome)
						got.outcomes[outcome.AsString()] += dp.Value
						got.outcomeSeen[outcome.AsString()] = true
					}
				}
			}
		}
	}
	return got
}

func awaitTaskStatus(ctx context.Context, t *testing.T, reader *engine.TemporalRunReader, runID, taskID string, want orkstackv1.Status, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		got, err := reader.GetRun(ctx, runID)
		if err == nil && taskRunNamed(got, taskID).GetStatus() == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %s of run %s never reached %v: %v, %v", taskID, runID, want, got, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("task %s of run %s: %v", taskID, runID, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func awaitTerminatedRun(ctx context.Context, t *testing.T, s *sealedE2E, runID string) time.Time {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		info := s.describe(runID).GetWorkflowExecutionInfo()
		if info.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED && info.GetCloseTime() != nil {
			return info.GetCloseTime().AsTime()
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s did not close Terminated: %v", runID, info.GetStatus())
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run %s: %v", runID, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func awaitFinishedRunListed(ctx context.Context, t *testing.T, reader *engine.TemporalRunReader, closedBefore time.Time, runID string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		found := false
		err := reader.EachFinishedRun(ctx, closedBefore, 100, func(id string, _ time.Time) error {
			if id == runID {
				found = true
			}
			return nil
		})
		if err != nil {
			t.Fatalf("list finished runs: %v", err)
		}
		if found {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cluster never listed run %s as finished", runID)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run %s: %v", runID, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func publishEventCount(ctx context.Context, t *testing.T, c client.Client, runID string) int {
	t.Helper()
	iter := c.GetWorkflowHistory(ctx, runID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	count := 0
	for iter.HasNext() {
		event, err := iter.Next()
		must.OKf(t, err, "history of %s", runID)
		if attrs := event.GetActivityTaskScheduledEventAttributes(); attrs != nil &&
			attrs.GetActivityType().GetName() == engine.ActivityPublishEvent {
			count++
		}
	}
	return count
}

// sealedStartData is the sealed ciphertext of each payload of runID's start
// event, as the cluster holds it.
func sealedStartData(ctx context.Context, t *testing.T, c client.Client, runID string) [][]byte {
	t.Helper()
	iter := c.GetWorkflowHistory(ctx, runID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	if !iter.HasNext() {
		t.Fatalf("run %s has no history", runID)
	}
	start, err := iter.Next()
	must.OKf(t, err, "start event of %s", runID)
	var out [][]byte
	for _, p := range start.GetWorkflowExecutionStartedEventAttributes().GetInput().GetPayloads() {
		if payloadcrypt.IsSealed(p) {
			out = append(out, append([]byte(nil), p.GetData()...))
		}
	}
	if len(out) == 0 {
		t.Fatalf("the start of sealed run %s carries no sealed payload", runID)
	}
	return out
}

// TestIntegration_PayloadKey_ARunWhoseKeyNoEngineHoldsIsArchivedWithAGapAtItsFinalPass
// (payload-encryption.md section 7): a sealed run left open while the engine is
// restarted with a different engines' payload key file is not archived by a
// sweep before its final pass, keeps the key-unavailable gauge asking for its
// key, and at its final pass is archived from what is plaintext, with its
// newest record, one PAYLOAD_KEY_UNAVAILABLE gap and no sealed start bytes.
func TestIntegration_PayloadKey_ARunWhoseKeyNoEngineHoldsIsArchivedWithAGapAtItsFinalPass(t *testing.T) {
	s := startSealedE2E(t)
	ctx := s.ctx

	// 1. A sealed run with an await task stays open, with no container.
	oldKeyFile := writeSealedEngineKeyFile(t, 7)
	oldKey, err := payloadcrypt.LoadKeyFile(oldKeyFile)
	must.OKf(t, err, "load the old engines' payload key file")
	if oldKey.ID() != s.ek.ID() {
		t.Fatalf("the old key file holds %s, not the engine's key %s", oldKey.ID(), s.ek.ID())
	}
	oldWf := &orkstackv1.Orkflow{Name: "sealed_key_gap", Version: "1", Tasks: []*orkstackv1.Task{
		{Id: "wait", Await: &orkstackv1.AwaitSpec{TimeoutSeconds: 600}},
	}}
	oldID, _, _ := s.startRunAsync(oldWf, s.plan(), true)
	awaitTaskStatus(ctx, t, s.reader(), oldID, "wait", orkstackv1.Status_STATUS_AWAITING, 2*time.Minute)
	if status := s.describe(oldID).GetWorkflowExecutionInfo().GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("the await-only run is %v, want RUNNING", status)
	}
	publishedBefore := publishEventCount(ctx, t, s.plain, oldID)
	sealedStart := sealedStartData(ctx, t, s.plain, oldID)

	// 2. Restart the engine with a different engines' payload key file, and
	// delete the old file. The old run is sealed under a key no engine holds.
	newKeyFile := writeSealedEngineKeyFile(t, 11)
	s.restartSealingEngine(newKeyFile)
	must.OKf(t, os.Remove(oldKeyFile), "delete the old engines' payload key file")
	if _, err := os.Stat(oldKeyFile); !os.IsNotExist(err) {
		t.Fatalf("the old engines' payload key file still exists: %v", err)
	}

	// 3. In the window the positive control runs: a second sealed run under the
	// new key progresses to success, while the first makes no progress.
	controlWf := &orkstackv1.Orkflow{Name: "sealed_key_control", Version: "1", Tasks: []*orkstackv1.Task{
		s.shell("echo", `true`+sealedValues),
	}}
	controlID, err := s.startRun(controlWf, s.plan(), true)
	must.OKf(t, err, "a sealed run under the new engines' key")
	control, err := s.reader().GetRun(ctx, controlID)
	must.OKf(t, err, "read the control run back")
	if control.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED ||
		control.GetInput().GetData().AsMap()["who"] != engine.Canary {
		t.Fatalf("the control run under the new key = %v with input %v, want SUCCEEDED and its input", control.GetStatus(), control.GetInput())
	}
	if status := s.describe(oldID).GetWorkflowExecutionInfo().GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("the old run is %v while the control ran, want RUNNING", status)
	}
	if after := publishEventCount(ctx, t, s.plain, oldID); after != publishedBefore {
		t.Fatalf("the old run published %d more events while the control ran", after-publishedBefore)
	}

	runArchive, err := artifacts.NewRunArchive(s.cfg)
	must.OKf(t, err, "open the run archive")
	archiver := engine.NewRunArchiver(runArchive)
	// Archive the control run under the new key, so the sweep that follows
	// sees only the old run unarchived.
	must.OKf(t, engine.NewHistoryArchiver(s.reader(), archiver).ArchiveFromHistory(ctx, controlID), "archive the control run")

	// 4. Terminate the run with the Temporal client.
	const terminateReason = "sealed key gap test: terminated from outside"
	must.OKf(t, s.plain.TerminateWorkflow(ctx, oldID, "", terminateReason), "terminate the sealed run")
	closedAt := awaitTerminatedRun(ctx, t, s, oldID)

	// 5. A sweep before the final pass archives nothing of it, counts the key
	// unavailable and the run unconfirmed, and reports the gauge at 1.
	retention, err := engine.NewTemporalRunReader(s.plain).NamespaceRetention(ctx, s.namespace)
	must.OKf(t, err, "read the cluster's retention")
	const interval = time.Hour
	finalAt := closedAt.Add(max(retention-2*interval, retention/2))
	beforeFinal := finalAt.Add(-time.Minute)

	metricReader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	engineObserver, err := telemetry.NewEngineObserver(&telemetry.Providers{Meter: mp}, nil)
	must.OKf(t, err, "the engine telemetry observer")
	observer := sealedSweepObserver{o: engineObserver, now: time.Now}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reader := s.reader()
	newSweeper := func(at time.Time) *archivecleanup.Sweeper {
		return archivecleanup.NewSweeper(
			archivecleanup.CleanupConfig{TemporalNamespace: s.namespace, Interval: interval, BatchSize: 10},
			reader, runArchive, engine.NewHistoryArchiver(reader, archiver), reader, observer, logger,
		).WithClock(func() time.Time { return at })
	}

	awaitFinishedRunListed(ctx, t, reader, beforeFinal.Add(-interval), oldID)
	beforeResult, beforeErr := newSweeper(beforeFinal).RunOnce(ctx)
	if beforeErr == nil {
		t.Fatalf("the sweep before the final pass = %+v with no error; want the run reported", beforeResult)
	}
	if beforeResult.Archived != 0 || beforeResult.ArchivedWithoutKey != 0 || beforeResult.Failed != 1 ||
		beforeResult.KeyUnavailable != 1 || beforeResult.Unconfirmed != 1 {
		t.Fatalf("the sweep before the final pass = %+v (%v), want nothing archived, 1 key unavailable, 1 failed and 1 unconfirmed",
			beforeResult, beforeErr)
	}
	if has, err := runArchive.HasRun(ctx, oldID); err != nil || has {
		t.Fatalf("the run archived before its final pass: has = %v (%v)", has, err)
	}
	beforeMetrics := readSealedSweepMetrics(t, metricReader)
	if !beforeMetrics.keySeen || beforeMetrics.keyUnavailable != 1 {
		t.Fatalf("before the final pass key_unavailable = %d (seen %v), want 1", beforeMetrics.keyUnavailable, beforeMetrics.keySeen)
	}

	// 6. At the final pass, computed from finalPass's own formula, the sweep
	// archives the run without its key, with one gap line and its newest record.
	finalResult, finalErr := newSweeper(finalAt).RunOnce(ctx)
	must.OKf(t, finalErr, "the final-pass sweep")
	if finalResult.Archived != 1 || finalResult.ArchivedWithoutKey != 1 || finalResult.KeyUnavailable != 0 ||
		finalResult.Failed != 0 || finalResult.Unconfirmed != 0 {
		t.Fatalf("the final-pass sweep = %+v, want 1 archived without its key and nothing else", finalResult)
	}
	finalMetrics := readSealedSweepMetrics(t, metricReader)
	if finalMetrics.outcomes["archived_without_key"] != 1 || !finalMetrics.outcomeSeen["archived_without_key"] {
		t.Fatalf("archived_without_key outcome = %d (seen %v), want 1",
			finalMetrics.outcomes["archived_without_key"], finalMetrics.outcomeSeen["archived_without_key"])
	}
	if !finalMetrics.keySeen || finalMetrics.keyUnavailable != 0 {
		t.Fatalf("after the final pass key_unavailable = %d (seen %v), want 0", finalMetrics.keyUnavailable, finalMetrics.keySeen)
	}

	body, err := archiver.LoadRunBody(ctx, oldID)
	must.OKf(t, err, "load the archive body")
	archivedRun, archivedEvents, err := engine.UnmarshalRunArchive(body)
	must.OKf(t, err, "decode the archive body")
	if archivedRun.GetId() != oldID || archivedRun.GetNamespace() != "default" ||
		archivedRun.GetOrkflowName() != oldWf.GetName() || archivedRun.GetOrkflowVersion() != oldWf.GetVersion() {
		t.Fatalf("the archived run = %q/%q/%q, want it named from its memo", archivedRun.GetNamespace(),
			archivedRun.GetOrkflowName(), archivedRun.GetOrkflowVersion())
	}
	if archivedRun.GetStatus() != orkstackv1.Status_STATUS_CANCELED ||
		archivedRun.GetError().GetCode() != engine.RunTerminatedCode ||
		archivedRun.GetError().GetMessage() != terminateReason {
		t.Fatalf("the archived run ended %v %v, want CANCELED %s with %q",
			archivedRun.GetStatus(), archivedRun.GetError(), engine.RunTerminatedCode, terminateReason)
	}
	// Its newest record: the await task row and input only a snapshot holds.
	waitRow := taskRunNamed(archivedRun, "wait")
	if waitRow == nil || waitRow.GetStatus() != orkstackv1.Status_STATUS_AWAITING ||
		archivedRun.GetInput().GetData().AsMap()["who"] != engine.Canary {
		t.Fatalf("the archived run did not keep its newest record: task %v, input %v", waitRow, archivedRun.GetInput())
	}
	gaps, err := engine.UnmarshalRunArchiveGaps(body)
	must.OKf(t, err, "read the archive's gaps")
	if len(gaps) != 1 || !strings.HasPrefix(gaps[0].Reason, "PAYLOAD_KEY_UNAVAILABLE") {
		t.Fatalf("the archive's gaps = %+v, want one whose reason begins PAYLOAD_KEY_UNAVAILABLE", gaps)
	}
	if len(archivedEvents) == 0 {
		t.Fatal("the archive holds no events")
	}
	if last := archivedEvents[len(archivedEvents)-1]; last.GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_CANCELED ||
		last.GetStatus() != orkstackv1.Status_STATUS_CANCELED {
		t.Fatalf("the archive's last event = %v %v, want the cluster's close as RUN_CANCELED", last.GetType(), last.GetStatus())
	}
	if strings.Contains(string(body), payloadcrypt.Encoding) {
		t.Fatal("the archive holds sealed payload encoding")
	}
	for i, data := range sealedStart {
		if bytes.Contains(body, data) {
			t.Errorf("the archive holds the raw bytes of sealed start payload %d", i)
		}
		if encoded := base64.StdEncoding.EncodeToString(data); strings.Contains(string(body), encoded) {
			t.Errorf("the archive holds sealed start payload %d as base64", i)
		}
	}

	// 7. GetRun from the archive answers, and the archive's events report the gap.
	svc := api.NewService(api.Config{Archive: archiver})
	got, err := svc.GetRun(ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: oldID}))
	must.OKf(t, err, "GetRun from the archive")
	fromArchive := got.Msg.GetRun()
	if fromArchive.GetId() != oldID || fromArchive.GetStatus() != orkstackv1.Status_STATUS_CANCELED ||
		fromArchive.GetError().GetCode() != engine.RunTerminatedCode ||
		fromArchive.GetOrkflowName() != oldWf.GetName() {
		t.Fatalf("GetRun from the archive = %v, want the archived ending", fromArchive)
	}
	archivedEventsAgain, err := svc.ArchivedEvents(ctx, oldID, 0)
	if connect.CodeOf(err) != connect.CodeDataLoss || !strings.Contains(err.Error(), "PAYLOAD_KEY_UNAVAILABLE") {
		t.Fatalf("the archive's events = %d, %v; want DataLoss naming the PAYLOAD_KEY_UNAVAILABLE gap",
			len(archivedEventsAgain), err)
	}
}
