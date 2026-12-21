package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	historypb "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// A live read whose saved state is lost says so on Run.read_losses, falls
// back to the prior snapshot when it can, and counts each cause by path.

func runWithPlan(t *testing.T, runID string, pausable bool) []*historypb.HistoryEvent {
	t.Helper()
	history := uriRunHistory(t, runID, false)
	plan := RunPlan{Namespace: "default"}
	if pausable {
		plan.Pause = &PausePlan{DefaultTimeoutSeconds: 60, MaxTimeoutSeconds: 120}
	}
	history[0] = startedEventWithPlan(t, runID, &orkstackv1.Orkflow{Name: "uri-ork", Version: "1.0.0"}, plan)
	return history
}

func observedCauses(rec *snapshotRecorder) map[string]int {
	out := map[string]int{}
	for _, o := range rec.snapshot() {
		if o.cause != "" {
			out[o.cause+"|"+o.path]++
		}
	}
	return out
}

// TestRunReader_BothSnapshotsMissingSaysSoOnTheRun covers a live run whose
// saved state cannot be read back: both snapshots missing, the newest missing
// with the prior one readable (tasks shown as of an earlier event), and an
// overlay whose base is missing. It also pins Pausable from the plan on a
// degraded read.
func TestRunReader_BothSnapshotsMissingSaysSoOnTheRun(t *testing.T) {
	ctx := context.Background()
	t.Run("both snapshots missing, pausable plan", func(t *testing.T) {
		const runID = "ork-loss-both"
		rec := &snapshotRecorder{}
		store := &countingSnapshotStore{objects: map[string][]byte{}}
		reader, _ := readerOver(runWithPlan(t, runID, true), runID)
		reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
		run, err := reader.GetRun(ctx, runID)
		must.OKf(t, err, "GetRun")
		if len(run.GetReadLosses()) != 1 || run.GetReadLosses()[0] != liveStateMissingSentence {
			t.Fatalf("read_losses = %v, want [%q]", run.GetReadLosses(), liveStateMissingSentence)
		}
		if !run.GetPausable() {
			t.Fatal("a degraded read whose plan pins pause is not pausable")
		}
		if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("status = %v, want the last event's SUCCEEDED", run.GetStatus())
		}
		if got := observedCauses(rec)["missing|live"]; got != 1 {
			t.Fatalf("degraded observations = %+v, want one missing on path live", rec.snapshot())
		}
	})
	t.Run("newest missing, prior reads", func(t *testing.T) {
		const runID = "ork-loss-prior"
		rec := &snapshotRecorder{}
		prior := &orkstackv1.Run{Id: runID, Status: orkstackv1.Status_STATUS_RUNNING,
			TaskRuns: []*orkstackv1.TaskRun{{TaskId: "done", Status: orkstackv1.Status_STATUS_SUCCEEDED}}}
		store := &countingSnapshotStore{objects: map[string][]byte{
			snapshotURIFor(runID, 1): mustMarshalRun(t, prior),
		}}
		history := runWithPlan(t, runID, false)
		// uriRunHistory's prior object URI is memory://first; move the object
		// there for this test's history shape.
		history[1] = publishEventWithURI(t, 2, &orkstackv1.Event{RunId: runID, Sequence: 1,
			Type: orkstackv1.EventType_EVENT_TYPE_RUN_STARTED, Status: orkstackv1.Status_STATUS_RUNNING}, "memory://first")
		history[2] = publishEventWithURI(t, 3, &orkstackv1.Event{RunId: runID, Sequence: 2,
			Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, Status: orkstackv1.Status_STATUS_SUCCEEDED}, "memory://last")
		store.objects["memory://first"] = mustMarshalRun(t, prior)
		reader, _ := readerOver(history, runID)
		reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
		run, err := reader.GetRun(ctx, runID)
		must.OKf(t, err, "GetRun")
		if len(run.GetTaskRuns()) != 1 || run.GetTaskRuns()[0].GetTaskId() != "done" {
			t.Fatalf("task rows = %v, want the prior snapshot's row", run.GetTaskRuns())
		}
		if len(run.GetReadLosses()) != 1 || run.GetReadLosses()[0] != priorSnapshotSentence {
			t.Fatalf("read_losses = %v, want [%q]", run.GetReadLosses(), priorSnapshotSentence)
		}
		if run.GetPausable() {
			t.Fatal("a run whose plan pins no pause reads as pausable")
		}
		if got := observedCauses(rec)["missing|live"]; got != 1 {
			t.Fatalf("degraded observations = %+v, want one missing on path live", rec.snapshot())
		}
	})
	t.Run("an overlay run whose base is missing", func(t *testing.T) {
		const runID = "ork-loss-overlay-base"
		store := newMemSnapshotStore()
		acts := NewSnapshotActivities(store)
		want := &orkstackv1.Run{Id: runID, Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING}
		for i := 0; i < 300; i++ {
			want.TaskRuns = append(want.TaskRuns, &orkstackv1.TaskRun{TaskId: fmt.Sprintf("t%d", i), Status: orkstackv1.Status_STATUS_PENDING})
		}
		full, err := acts.WriteSnapshotOrOverlay(ctx, want, 1, SnapshotBase{}, DefaultOverlayPolicy(), "")
		must.OK(t, err)
		want.TaskRuns[0].Status = orkstackv1.Status_STATUS_RUNNING
		overlay, err := acts.WriteSnapshotOrOverlay(ctx, want, 2, SnapshotBase{URI: full.URI, SHA256: full.SHA256}, DefaultOverlayPolicy(), "")
		must.OK(t, err)
		if overlay.Full {
			t.Fatal("fixture wrote a full snapshot, want an overlay")
		}
		store.mu.Lock()
		delete(store.objects, full.URI)
		store.mu.Unlock()
		history := []*historypb.HistoryEvent{
			startedEventWithPlan(t, runID, &orkstackv1.Orkflow{Name: "uri-ork", Version: "1.0.0"},
				RunPlan{Namespace: "default", Pause: &PausePlan{DefaultTimeoutSeconds: 60, MaxTimeoutSeconds: 120}}),
			publishEventWithURI(t, 2, &orkstackv1.Event{RunId: runID, Sequence: 1,
				Type: orkstackv1.EventType_EVENT_TYPE_RUN_STARTED, Status: orkstackv1.Status_STATUS_RUNNING}, full.URI),
			publishEventWithURI(t, 3, &orkstackv1.Event{RunId: runID, Sequence: 2,
				Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, Status: orkstackv1.Status_STATUS_SUCCEEDED}, overlay.URI),
		}
		rec := &snapshotRecorder{}
		reader, _ := readerOver(history, runID)
		reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
		run, err := reader.GetRun(ctx, runID)
		must.OKf(t, err, "GetRun")
		if len(run.GetReadLosses()) != 1 || run.GetReadLosses()[0] != liveStateMissingSentence {
			t.Fatalf("read_losses = %v, want [%q]", run.GetReadLosses(), liveStateMissingSentence)
		}
		if !run.GetPausable() {
			t.Fatal("the overlay run's degraded read lost its plan's Pausable")
		}
		causes := observedCauses(rec)
		if causes["base_missing|live"] != 1 || causes["missing|live"] != 1 {
			t.Fatalf("degraded observations = %+v, want base_missing and missing on path live", rec.snapshot())
		}
	})
}

// writeOverlayRunWithReplacedBase writes a 300-row full snapshot and an
// overlay on it, then rewrites the full snapshot's object with another valid
// run: the overlay's base digest no longer matches its recorded SHA-256.
func writeOverlayRunWithReplacedBase(t *testing.T, runID string) (*memSnapshotStore, SnapshotWritten, SnapshotWritten) {
	t.Helper()
	ctx := context.Background()
	store := newMemSnapshotStore()
	acts := NewSnapshotActivities(store)
	want := &orkstackv1.Run{Id: runID, Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING}
	for i := 0; i < 300; i++ {
		want.TaskRuns = append(want.TaskRuns, &orkstackv1.TaskRun{TaskId: fmt.Sprintf("t%d", i), Status: orkstackv1.Status_STATUS_PENDING})
	}
	full, err := acts.WriteSnapshotOrOverlay(ctx, want, 1, SnapshotBase{}, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	want.TaskRuns[0].Status = orkstackv1.Status_STATUS_RUNNING
	overlay, err := acts.WriteSnapshotOrOverlay(ctx, want, 2, SnapshotBase{URI: full.URI, SHA256: full.SHA256}, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if overlay.Full {
		t.Fatal("fixture wrote a full snapshot, want an overlay")
	}
	replacement := &orkstackv1.Run{Id: runID, Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING,
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "replaced", Status: orkstackv1.Status_STATUS_PENDING}}}
	store.mu.Lock()
	store.objects[full.URI] = mustMarshalRun(t, replacement)
	store.mu.Unlock()
	return store, full, overlay
}

// TestRunReader_ABaseChangedOnALiveRunDegradesAndCounts: a live run's overlay
// whose base bytes no longer hash to the digest the overlay names degrades,
// says so in read_losses, falls back to the prior snapshot, and counts
// base_changed on path live (E157-2).
func TestRunReader_ABaseChangedOnALiveRunDegradesAndCounts(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-loss-base-changed"
	store, full, overlay := writeOverlayRunWithReplacedBase(t, runID)
	history := []*historypb.HistoryEvent{
		startedEventWithPlan(t, runID, &orkstackv1.Orkflow{Name: "uri-ork", Version: "1.0.0"}, RunPlan{Namespace: "default"}),
		publishEventWithURI(t, 2, &orkstackv1.Event{RunId: runID, Sequence: 1,
			Type: orkstackv1.EventType_EVENT_TYPE_RUN_STARTED, Status: orkstackv1.Status_STATUS_RUNNING}, full.URI),
		publishEventWithURI(t, 3, &orkstackv1.Event{RunId: runID, Sequence: 2,
			Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, Status: orkstackv1.Status_STATUS_SUCCEEDED}, overlay.URI),
	}
	rec := &snapshotRecorder{}
	reader, _ := readerOver(history, runID)
	reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
	run, err := reader.GetRun(ctx, runID)
	must.OKf(t, err, "GetRun")
	if len(run.GetReadLosses()) != 1 || run.GetReadLosses()[0] != priorSnapshotSentence {
		t.Fatalf("read_losses = %v, want [%q]", run.GetReadLosses(), priorSnapshotSentence)
	}
	if got := observedCauses(rec)["base_changed|live"]; got != 1 {
		t.Fatalf("degraded observations = %+v, want one base_changed on path live", rec.snapshot())
	}
}

// TestRunReader_ABaseChangedOnAClosedOverlayRunKeepsItsCause: a closed run's
// overlay with a rewritten base answers an error SnapshotLossCause names
// base_changed (not NotFound), so the API tries the archive first.
func TestRunReader_ABaseChangedOnAClosedOverlayRunKeepsItsCause(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-closed-loss"
	store, _, overlay := writeOverlayRunWithReplacedBase(t, runID)
	history := uriRunHistory(t, runID, true)
	history[2] = publishEventWithURI(t, 3, &orkstackv1.Event{RunId: runID, Sequence: 2,
		Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, Status: orkstackv1.Status_STATUS_SUCCEEDED}, overlay.URI)
	reader, _ := readerOver(history, runID)
	reader = reader.WithSnapshotStore(store)
	_, err := reader.GetRun(ctx, runID)
	if err == nil {
		t.Fatal("GetRun on a closed run whose overlay base changed answered")
	}
	if cause, ok := SnapshotLossCause(err); !ok || cause != SnapshotCauseBaseChanged {
		t.Fatalf("SnapshotLossCause = %q, %v; want base_changed, true (err %v)", cause, ok, err)
	}
	if !errors.Is(err, ErrSnapshotOverlayInvalid) || errors.Is(err, artifacts.ErrNotFound) || SnapshotStoreFailed(err) {
		t.Fatalf("err = %v, want ErrSnapshotOverlayInvalid, not NotFound and not a store failure", err)
	}
}

// TestReader_AnUndecodableNewestSnapshotFallsBackAndSaysSo: corruption of the
// newest snapshot falls back to the prior one and says the tasks are shown as
// of an earlier event; the cause is undecodable.
func TestReader_AnUndecodableNewestSnapshotFallsBackAndSaysSo(t *testing.T) {
	const runID = "ork-loss-newest-corrupt"
	prior := &orkstackv1.Run{Id: runID, Status: orkstackv1.Status_STATUS_RUNNING,
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "kept", Status: orkstackv1.Status_STATUS_SUCCEEDED}}}
	store := &countingSnapshotStore{objects: map[string][]byte{
		"memory://first": mustMarshalRun(t, prior),
		"memory://last":  []byte{0xff, 0xff, 0xff},
	}}
	history := uriRunHistory(t, runID, false)
	rec := &snapshotRecorder{}
	reader, _ := readerOver(history, runID)
	reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
	run, err := reader.GetRun(context.Background(), runID)
	must.OKf(t, err, "GetRun")
	if len(run.GetTaskRuns()) != 1 || run.GetTaskRuns()[0].GetTaskId() != "kept" {
		t.Fatalf("task rows = %v, want the prior snapshot's kept row", run.GetTaskRuns())
	}
	if len(run.GetReadLosses()) != 1 || run.GetReadLosses()[0] != priorSnapshotSentence {
		t.Fatalf("read_losses = %v, want [%q]", run.GetReadLosses(), priorSnapshotSentence)
	}
	if got := observedCauses(rec)["undecodable|live"]; got != 1 {
		t.Fatalf("degraded observations = %+v, want one undecodable on path live", rec.snapshot())
	}
}

// TestRunReader_ACorruptPriorSnapshotDegradesAndSaysSo: the newest snapshot
// is missing and the prior one was read but is garbage: the read degrades
// with no rows and says so, counting both losses.
func TestRunReader_ACorruptPriorSnapshotDegradesAndSaysSo(t *testing.T) {
	const runID = "ork-loss-prior-corrupt"
	store := &countingSnapshotStore{objects: map[string][]byte{
		"memory://first": []byte{0xff, 0xff, 0xff},
	}}
	rec := &snapshotRecorder{}
	reader, _ := readerOver(uriRunHistory(t, runID, false), runID)
	reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
	run, err := reader.GetRun(context.Background(), runID)
	must.OKf(t, err, "GetRun")
	if len(run.GetTaskRuns()) != 0 {
		t.Fatalf("task rows = %v, want none", run.GetTaskRuns())
	}
	if len(run.GetReadLosses()) != 1 || run.GetReadLosses()[0] != liveStateMissingSentence {
		t.Fatalf("read_losses = %v, want [%q]", run.GetReadLosses(), liveStateMissingSentence)
	}
	causes := observedCauses(rec)
	if causes["missing|live"] != 1 || causes["undecodable|live"] != 1 {
		t.Fatalf("degraded observations = %+v, want missing and undecodable on path live", rec.snapshot())
	}
}

// TestRunReader_APriorSnapshotStoreErrorFailsTheRead: a transient failure
// reading the prior snapshot fails the read and records no loss (E157-D1).
// The API classifies the failing error with outageVerdict.
func TestRunReader_APriorSnapshotStoreErrorFailsTheRead(t *testing.T) {
	const runID = "ork-loss-prior-down"
	store := storeDownAt{
		countingSnapshotStore: &countingSnapshotStore{objects: map[string][]byte{}},
		uri:                   "memory://first",
		err:                   errors.New("object storage is down"),
	}
	rec := &snapshotRecorder{}
	reader, _ := readerOver(uriRunHistory(t, runID, false), runID)
	reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
	run, err := reader.GetRun(context.Background(), runID)
	if err == nil {
		t.Fatal("GetRun answered a degraded run while the prior snapshot's read failed transiently")
	}
	if run != nil {
		t.Fatalf("GetRun returned %v with error %v", run, err)
	}
	if errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("error = %v, must not match ErrNotFound", err)
	}
	if len(rec.snapshot()) != 0 {
		t.Fatalf("a failed read recorded observations: %+v", rec.snapshot())
	}
}

// TestRunReader_AClosedRunsStateUnreadable: a closed run's lost snapshot
// keeps the sentinel the API acts on: a missing object matches both
// ErrClosedRunStateMissing and artifacts.ErrNotFound (archive first); an
// undecodable snapshot matches ErrSnapshotUndecodable; a lost overlay object
// matches ErrSnapshotOverlayInvalid and ErrSnapshotObjectLost, never NotFound.
func TestRunReader_AClosedRunsStateUnreadable(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(t *testing.T, runID string) ([]*historypb.HistoryEvent, SnapshotStore)
		check func(t *testing.T, err error)
	}{
		{
			name: "a missing full snapshot",
			build: func(t *testing.T, runID string) ([]*historypb.HistoryEvent, SnapshotStore) {
				return uriRunHistory(t, runID, true), &countingSnapshotStore{objects: map[string][]byte{}}
			},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, ErrClosedRunStateMissing) || !errors.Is(err, artifacts.ErrNotFound) {
					t.Fatalf("err = %v, want ErrClosedRunStateMissing matching artifacts.ErrNotFound", err)
				}
			},
		},
		{
			name: "an undecodable full snapshot",
			build: func(t *testing.T, runID string) ([]*historypb.HistoryEvent, SnapshotStore) {
				return uriRunHistory(t, runID, true), &countingSnapshotStore{objects: map[string][]byte{
					"memory://last": []byte{0xff, 0xff, 0xff},
				}}
			},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, ErrSnapshotUndecodable) || errors.Is(err, artifacts.ErrNotFound) {
					t.Fatalf("err = %v, want ErrSnapshotUndecodable and never ErrNotFound", err)
				}
			},
		},
		{
			name: "a missing overlay object",
			build: func(t *testing.T, runID string) ([]*historypb.HistoryEvent, SnapshotStore) {
				history := uriRunHistory(t, runID, true)
				overlayKey, err := artifacts.RunSnapshotOverlayKey("default", runID, 2)
				must.OK(t, err)
				history[2] = publishEventWithURI(t, 3, &orkstackv1.Event{RunId: runID, Sequence: 2,
					Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, Status: orkstackv1.Status_STATUS_SUCCEEDED},
					"s3://test/"+overlayKey)
				return history, &countingSnapshotStore{objects: map[string][]byte{}}
			},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, ErrSnapshotOverlayInvalid) || !errors.Is(err, ErrSnapshotObjectLost) ||
					errors.Is(err, artifacts.ErrNotFound) {
					t.Fatalf("err = %v, want ErrSnapshotOverlayInvalid and ErrSnapshotObjectLost, not NotFound", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const runID = "ork-closed-loss"
			history, store := tc.build(t, runID)
			reader, _ := readerOver(history, runID)
			reader = reader.WithSnapshotStore(store)
			_, err := reader.GetRun(context.Background(), runID)
			if err == nil {
				t.Fatal("GetRun on a closed run with a lost snapshot answered")
			}
			tc.check(t, err)
		})
	}
}

// TestPublish_ReadLossesAreNeverStored: a run carrying read_losses is never
// stored, published or archived with them: the snapshot writer strips them
// from a full snapshot, and PublishEvent strips them from the stored run and
// the archive body.
func TestPublish_ReadLossesAreNeverStored(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-read-losses-never-stored"
	run := &orkstackv1.Run{
		Id: runID, Namespace: "default", OrkflowName: "hello_ork", OrkflowVersion: "1",
		Status:     orkstackv1.Status_STATUS_SUCCEEDED,
		ReadLosses: []string{liveStateMissingSentence},
	}
	// The plain snapshot writer never stores the field.
	mem := newMemSnapshotStore()
	out, err := NewSnapshotActivities(mem).WriteSnapshot(ctx, run, 1, "")
	must.OK(t, err)
	data, ok := mem.get(out)
	if !ok {
		t.Fatalf("no snapshot at %s", out)
	}
	stored := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(data, stored))
	if len(stored.GetReadLosses()) != 0 {
		t.Fatalf("WriteSnapshot stored read_losses = %v", stored.GetReadLosses())
	}

	// A snapshot object that somehow holds the field is stripped on publish
	// before the store, the archive, the bus or the observer sees it.
	raw, err := proto.Marshal(run)
	must.OK(t, err)
	store := &countingSnapshotStore{objects: map[string][]byte{"memory://snap": raw}}
	bus := engineBusForTest()
	runs := NewRunStore()
	archiver := newLocalArchiver(t)
	activities := NewArchivingEventActivities(bus, runs, archiver).WithSnapshotStore(store)
	must.OKf(t, activities.PublishEvent(ctx, &orkstackv1.Event{
		RunId: runID, Sequence: 1, Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
		Status: orkstackv1.Status_STATUS_SUCCEEDED, Message: "run succeeded",
	}, "memory://snap", runID+"#1"), "PublishEvent")
	got, ok := runs.Get(runID)
	if !ok {
		t.Fatal("the published run was not stored")
	}
	if len(got.GetReadLosses()) != 0 {
		t.Fatalf("RunStore holds read_losses = %v", got.GetReadLosses())
	}
	archived, err := archiver.LoadRun(ctx, runID)
	must.OKf(t, err, "LoadRun")
	if len(archived.GetReadLosses()) != 0 {
		t.Fatalf("the archive holds read_losses = %v", archived.GetReadLosses())
	}
}

// TestSnapshotLossWarningIsThrottledPerRun: repeated degraded reads of one
// run warn once through the fixed-size limiter; later ones are suppressed
// and counted by site. Another run is still logged.
func TestSnapshotLossWarningIsThrottledPerRun(t *testing.T) {
	var logged strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	ctx := context.Background()
	store := &countingSnapshotStore{objects: map[string][]byte{}}
	rec := &snapshotRecorder{}
	reader, _ := readerOver(uriRunHistory(t, "ork-warn-a", false), "ork-warn-a")
	reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
	must.OKf(t, func() error { _, err := reader.GetRun(ctx, "ork-warn-a"); return err }(), "first read")
	must.OKf(t, func() error { _, err := reader.GetRun(ctx, "ork-warn-a"); return err }(), "second read")
	lines := strings.Count(logged.String(), "saved state could not be read")
	if lines != 1 {
		t.Fatalf("logged %d loss warnings for one run, want 1:\n%s", lines, logged.String())
	}
	suppressed := 0
	for _, o := range rec.snapshot() {
		if o.site == LogSiteSnapshotLoss {
			suppressed++
		}
	}
	if suppressed != 1 {
		t.Fatalf("log_suppressed site %s counted %d, want 1; observations %+v", LogSiteSnapshotLoss, suppressed, rec.snapshot())
	}
}

// engineBusForTest is NewEventBus, named so the publish test reads clearly.
func engineBusForTest() *EventBus { return NewEventBus() }

// TestArchiveFromHistory_ALostSnapshotIsCounted: the archive sweep's record
// load counts a lost snapshot with path archive when it writes the loss into
// the archive (recordStaleSentence or recordLostSentence).
func TestArchiveFromHistory_ALostSnapshotIsCounted(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-archive-loss-count"
	events, store := helloRunEndingWith(t, runID, terminatedClose())
	delete(store.objects, snapshotURIFor(runID, 3))
	reader, _ := readerOver(events, runID)
	rec := &snapshotRecorder{}
	reader = reader.WithSnapshotStore(store).WithSnapshotObserver(rec)
	must.OKf(t, NewHistoryArchiver(reader, newLocalArchiver(t)).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")
	causes := observedCauses(rec)
	if causes["missing|archive"] != 1 {
		t.Fatalf("degraded observations = %+v, want one missing on path archive", rec.snapshot())
	}
}
