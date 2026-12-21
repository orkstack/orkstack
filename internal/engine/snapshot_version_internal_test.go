package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The snapshot writer's base-version check and deterministic marshalling
// (E157-2): a cached base gone or replaced before an overlay is healed with
// a full write; a check that cannot answer keeps today's overlay and is
// counted; a store that answers no version is no_version.

type snapshotObservation struct {
	cause   string
	path    string
	verdict string
	site    string
}

type snapshotRecorder struct {
	mu       sync.Mutex
	degraded []snapshotObservation
	checks   []snapshotObservation
	suppress []snapshotObservation
}

func (r *snapshotRecorder) ObserveSnapshotDegraded(_ context.Context, cause, path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.degraded = append(r.degraded, snapshotObservation{cause: cause, path: path})
}

func (r *snapshotRecorder) ObserveSnapshotBaseCheckFailed(_ context.Context, verdict string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks = append(r.checks, snapshotObservation{verdict: verdict})
}

func (r *snapshotRecorder) ObserveLogSuppressed(_ context.Context, site string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.suppress = append(r.suppress, snapshotObservation{site: site})
}

func (r *snapshotRecorder) snapshot() []snapshotObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := append([]snapshotObservation{}, r.degraded...)
	out = append(out, r.checks...)
	out = append(out, r.suppress...)
	return out
}

func versionedTestStore(t *testing.T, rows int) (*memSnapshotStore, *SnapshotActivities, *snapshotRecorder, SnapshotBase, *orkstackv1.Run) {
	t.Helper()
	store := newMemSnapshotStore()
	rec := &snapshotRecorder{}
	a := NewSnapshotActivities(store).WithSnapshotObserver(rec)
	run := &orkstackv1.Run{Id: "ork-version", Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING}
	for i := 0; i < rows; i++ {
		run.TaskRuns = append(run.TaskRuns, &orkstackv1.TaskRun{
			TaskId: fmt.Sprintf("t%d", i), Status: orkstackv1.Status_STATUS_PENDING})
	}
	full, err := a.WriteSnapshotOrOverlay(context.Background(), run, 1, SnapshotBase{}, DefaultOverlayPolicy(), "")
	must.OKf(t, err, "initial full write")
	if !full.Full {
		t.Fatalf("the first write = %+v, want a full snapshot", full)
	}
	base := SnapshotBase{URI: full.URI, SHA256: full.SHA256}
	run.TaskRuns[1].Status = orkstackv1.Status_STATUS_RUNNING
	return store, a, rec, base, run
}

// TestEncodeSnapshot_IsDeterministic: a Run with a map field (two entries in
// a nested map) encodes byte-identically every time, both as a full snapshot
// and as an overlay, so a late write of the same state keeps its digest and
// version.
func TestEncodeSnapshot_IsDeterministic(t *testing.T) {
	run := &orkstackv1.Run{
		Id:        "ork-deterministic",
		Namespace: "default",
		Status:    orkstackv1.Status_STATUS_RUNNING,
		TaskRuns: []*orkstackv1.TaskRun{{
			TaskId: "t",
			Status: orkstackv1.Status_STATUS_SUCCEEDED,
			Artifacts: []*orkstackv1.ArtifactRef{{
				Name: "report",
				Uri:  "s3://bucket/objects/report.txt",
				Metadata: map[string]string{
					"zeta":  "last",
					"alpha": "first",
				},
			}},
		}},
	}
	first, err := encodeSnapshot(run, nil, SnapshotBase{}, DefaultOverlayPolicy())
	must.OK(t, err)
	for i := 0; i < 20; i++ {
		again, err := encodeSnapshot(run, nil, SnapshotBase{}, DefaultOverlayPolicy())
		must.OK(t, err)
		if string(again.data) != string(first.data) {
			t.Fatalf("encoding %d differs from the first: %x != %x", i, again.data, first.data)
		}
	}
	baseRun := proto.Clone(run).(*orkstackv1.Run)
	baseRun.TaskRuns[0].Artifacts[0].Metadata = map[string]string{"alpha": "first", "zeta": "last"}
	base := SnapshotBase{URI: "s3://test/metadata/snapshots/default/ork-deterministic/1.pb",
		SHA256: "digest"}
	run.TaskRuns[0].Status = orkstackv1.Status_STATUS_FAILED
	overlay, err := encodeSnapshot(run, baseRun, base, DefaultOverlayPolicy())
	must.OK(t, err)
	if !overlay.overlay {
		t.Fatal("an unchanged base with one changed title wrote no overlay")
	}
	for i := 0; i < 20; i++ {
		again, err := encodeSnapshot(run, baseRun, base, DefaultOverlayPolicy())
		must.OK(t, err)
		if string(again.data) != string(overlay.data) {
			t.Fatalf("overlay encoding %d differs from the first", i)
		}
	}
}

// TestWriteSnapshot_APlainSnapshotOfAResetRunIsOverwritten: the plain writer
// still overwrites a {seq}.pb key, which a run reset on the cluster needs.
func TestWriteSnapshot_APlainSnapshotOfAResetRunIsOverwritten(t *testing.T) {
	ctx := context.Background()
	store := newMemSnapshotStore()
	a := NewSnapshotActivities(store)
	first := &orkstackv1.Run{Id: "ork-reset", Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING}
	second := &orkstackv1.Run{Id: "ork-reset", Namespace: "default", Status: orkstackv1.Status_STATUS_FAILED,
		Error: &orkstackv1.Error{Code: "RUN_STATE_UNSUPPORTED", Message: "newer"}}
	uri, err := a.WriteSnapshot(ctx, first, 41, "")
	must.OK(t, err)
	same, err := a.WriteSnapshot(ctx, second, 41, "")
	must.OK(t, err)
	if same != uri {
		t.Fatalf("a rewrite of sequence 41 went to %s, want the same key %s", same, uri)
	}
	data, ok := store.get(uri)
	if !ok {
		t.Fatalf("no object at %s", uri)
	}
	got := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(data, got))
	if got.GetStatus() != orkstackv1.Status_STATUS_FAILED || got.GetError().GetCode() != "RUN_STATE_UNSUPPORTED" {
		t.Fatalf("the object holds %v, want the rewritten state", got)
	}
}

// TestWriteSnapshotOrOverlay_ACachedBaseMissingInTheStoreWritesAFullSnapshot:
// the base's version answers NotFound, so the cached entry is dropped, a full
// snapshot is written and base_missing is counted on predicate path live.
func TestWriteSnapshotOrOverlay_ACachedBaseMissingInTheStoreWritesAFullSnapshot(t *testing.T) {
	ctx := context.Background()
	store, a, rec, base, run := versionedTestStore(t, 300)
	store.mu.Lock()
	delete(store.objects, base.URI)
	store.mu.Unlock()
	written, err := a.WriteSnapshotOrOverlay(ctx, run, 2, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if !written.Full || written.URI == base.URI {
		t.Fatalf("write after the base was deleted = %+v, want a new full snapshot", written)
	}
	found := false
	for _, o := range rec.snapshot() {
		if o.cause == SnapshotCauseBaseMissing && o.path == SnapshotPathLive {
			found = true
		}
	}
	if !found {
		t.Fatalf("observations = %+v, want snapshot degraded cause base_missing path live", rec.snapshot())
	}
}

// TestWriteSnapshotOrOverlay_AVersionAnsweringAnErrorStillOverlaysTheCachedBase:
// a version check that errors keeps today's behaviour: an overlay on the
// cached base, counted base_check_failed{verdict=outage}.
func TestWriteSnapshotOrOverlay_AVersionAnsweringAnErrorStillOverlaysTheCachedBase(t *testing.T) {
	ctx := context.Background()
	store, _, rec, base, run := versionedTestStore(t, 300)
	failing := versionCheckStore{memSnapshotStore: store, err: errors.New("object storage answered 503")}
	a := NewSnapshotActivities(failing).WithSnapshotObserver(rec)
	written, err := a.WriteSnapshotOrOverlay(ctx, run, 2, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if written.Full {
		t.Fatalf("write = %+v, want an overlay on the cached base", written)
	}
	found := false
	for _, o := range rec.snapshot() {
		if o.verdict == "outage" {
			found = true
		}
	}
	if !found {
		t.Fatalf("observations = %+v, want base_check_failed verdict outage", rec.snapshot())
	}
	// A second failing check on the same run is counted but its log line is
	// suppressed through the once-per-run throttle.
	run.TaskRuns[2].Status = orkstackv1.Status_STATUS_RUNNING
	written, err = a.WriteSnapshotOrOverlay(ctx, run, 3, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if written.Full {
		t.Fatalf("second write = %+v, want an overlay on the cached base", written)
	}
	suppressed := false
	for _, o := range rec.snapshot() {
		if o.site == LogSiteSnapshotBaseCheck {
			suppressed = true
		}
	}
	if !suppressed {
		t.Fatalf("observations = %+v, want a suppressed %s log", rec.snapshot(), LogSiteSnapshotBaseCheck)
	}
}

// TestWriteSnapshotOrOverlay_AVersionPastItsBoundStillWritesTheOverlay: a
// base-version check that hangs is bounded to a quarter of the attempt's
// remaining deadline, counted timeout, and the overlay still completes
// within the attempt.
func TestWriteSnapshotOrOverlay_AVersionPastItsBoundStillWritesTheOverlay(t *testing.T) {
	store, _, rec, base, run := versionedTestStore(t, 300)
	hanging := versionCheckStore{memSnapshotStore: store, wait: true}
	a := NewSnapshotActivities(hanging).WithSnapshotObserver(rec)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	written, err := a.WriteSnapshotOrOverlay(ctx, run, 2, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if written.Full {
		t.Fatalf("write = %+v, want an overlay within the attempt", written)
	}
	if ctx.Err() != nil {
		t.Fatal("the attempt's context was exhausted by the base-version bound")
	}
	found := false
	for _, o := range rec.snapshot() {
		if o.verdict == "timeout" {
			found = true
		}
	}
	if !found {
		t.Fatalf("observations = %+v, want base_check_failed verdict timeout", rec.snapshot())
	}
}

// TestWriteSnapshotOrOverlay_AForeignPutBetweenTheWritersPutAndItsNextOverlay:
// the cache records the writer's own put's version; a foreign put changes
// the store's version, is detected before the next overlay, and heals with a
// full snapshot counted base_replaced.
func TestWriteSnapshotOrOverlay_AForeignPutBetweenTheWritersPutAndItsNextOverlay(t *testing.T) {
	ctx := context.Background()
	store, a, rec, base, run := versionedTestStore(t, 300)
	foreign := &orkstackv1.Run{Id: run.GetId(), Namespace: run.GetNamespace(), Status: orkstackv1.Status_STATUS_FAILED}
	store.put(base.URI, mustMarshal(t, foreign))
	written, err := a.WriteSnapshotOrOverlay(ctx, run, 2, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if !written.Full {
		t.Fatalf("write after a foreign put = %+v, want a full snapshot", written)
	}
	found := false
	for _, o := range rec.snapshot() {
		if o.cause == SnapshotCauseBaseReplaced && o.path == SnapshotPathLive {
			found = true
		}
	}
	if !found {
		t.Fatalf("observations = %+v, want base_replaced path live", rec.snapshot())
	}
}

// TestWriteSnapshotOrOverlay_AnEntryFilledByAReadIsVersionChecked: a base
// cache filled by a reader carries the version its read answered; an overlay
// when it still matches, a full write when the store's version changed.
func TestWriteSnapshotOrOverlay_AnEntryFilledByAReadIsVersionChecked(t *testing.T) {
	ctx := context.Background()
	store, _, uri, want, full := overlayFixture(t, 300)
	cache := NewSnapshotBaseCache()
	if _, err := materializeSnapshot(ctx, store, cache, uri); err != nil {
		t.Fatalf("materializeSnapshot: %v", err)
	}
	rec := &snapshotRecorder{}
	a := NewSnapshotActivities(store).WithBaseCache(cache).WithSnapshotObserver(rec)
	want.TaskRuns[0].Status = orkstackv1.Status_STATUS_RUNNING
	base := SnapshotBase{URI: full.URI, SHA256: full.SHA256, Overlays: 1}
	written, err := a.WriteSnapshotOrOverlay(ctx, want, 3, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if written.Full {
		t.Fatalf("a cache filled by a read, unchanged, wrote %+v; want an overlay", written)
	}
	changed := &orkstackv1.Run{Id: want.GetId(), Namespace: want.GetNamespace(), Status: orkstackv1.Status_STATUS_RUNNING}
	store.put(full.URI, mustMarshal(t, changed))
	written, err = a.WriteSnapshotOrOverlay(ctx, want, 4, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if !written.Full {
		t.Fatalf("after the base changed wrote %+v; want a full snapshot", written)
	}
}

// TestWriteSnapshotOrOverlay_APutWithNoVersionCountsNoVersion: a store whose
// full put answers no version still overlays the cached base and is counted
// base_check_failed{verdict=no_version}.
func TestWriteSnapshotOrOverlay_APutWithNoVersionCountsNoVersion(t *testing.T) {
	ctx := context.Background()
	store := newMemSnapshotStore()
	store.noVersion = true
	rec := &snapshotRecorder{}
	a := NewSnapshotActivities(store).WithSnapshotObserver(rec)
	run := &orkstackv1.Run{Id: "ork-no-version", Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING}
	for i := 0; i < 300; i++ {
		run.TaskRuns = append(run.TaskRuns, &orkstackv1.TaskRun{TaskId: fmt.Sprintf("t%d", i), Status: orkstackv1.Status_STATUS_PENDING})
	}
	full, err := a.WriteSnapshotOrOverlay(ctx, run, 1, SnapshotBase{}, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	base := SnapshotBase{URI: full.URI, SHA256: full.SHA256}
	run.TaskRuns[0].Status = orkstackv1.Status_STATUS_RUNNING
	written, err := a.WriteSnapshotOrOverlay(ctx, run, 2, base, DefaultOverlayPolicy(), "")
	must.OK(t, err)
	if written.Full {
		t.Fatalf("write = %+v, want an overlay on the cached base", written)
	}
	found := false
	for _, o := range rec.snapshot() {
		if o.verdict == "no_version" {
			found = true
		}
	}
	if !found {
		t.Fatalf("observations = %+v, want base_check_failed verdict no_version", rec.snapshot())
	}
}

// versionCheckStore overrides a memSnapshotStore's version check for one
// test: an error answer, or a hang until the check's own context ends.
type versionCheckStore struct {
	*memSnapshotStore
	err  error
	wait bool
}

func (s versionCheckStore) SnapshotVersion(ctx context.Context, uri string) (string, error) {
	if s.wait {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if s.err != nil {
		return "", s.err
	}
	return s.memSnapshotStore.SnapshotVersion(ctx, uri)
}
