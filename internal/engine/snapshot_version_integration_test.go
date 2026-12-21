//go:build integration

package engine_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// bigOverlayRun is a run of rows rows whose first task's artifact metadata
// carries blob bytes, so its full snapshot is above a small store chunk size
// and a multi-part PUT/HEAD path is exercised.
func bigOverlayRun(runID string, rows int, blob int) *orkstackv1.Run {
	run := &orkstackv1.Run{Id: runID, Namespace: "default", Status: orkstackv1.Status_STATUS_RUNNING}
	for i := 0; i < rows; i++ {
		run.TaskRuns = append(run.TaskRuns, &orkstackv1.TaskRun{TaskId: fmt.Sprintf("t%d", i), Status: orkstackv1.Status_STATUS_PENDING})
	}
	run.TaskRuns[0].Artifacts = []*orkstackv1.ArtifactRef{{
		Name:     "blob",
		Uri:      "s3://test/objects/blob",
		Metadata: map[string]string{"blob": strings.Repeat("x", blob)},
	}}
	return run
}

// TestIntegration_Snapshots_AnOverlayRunWritesOverlays: a run over 256 rows
// whose base is above SeaweedFS's chunk size writes a `.ovl` object, not only
// full snapshots; the writer's version check passed for it, so PUT's and
// HEAD's versions agree on the base, and both read back with one token.
func TestIntegration_Snapshots_AnOverlayRunWritesOverlays(t *testing.T) {
	cfg := s3Config()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	store, err := artifacts.NewS3RunSnapshotStore(ctx, cfg)
	must.OKf(t, err, "NewS3RunSnapshotStore")
	runID := fmt.Sprintf("ork-1700000000-%d", time.Now().UnixNano())
	run := bigOverlayRun(runID, 300, 8<<20)
	activities := engine.NewSnapshotActivities(store)
	full, err := activities.WriteSnapshotOrOverlay(ctx, run, 1, engine.SnapshotBase{}, engine.DefaultOverlayPolicy(), "")
	must.OKf(t, err, "write full base")
	t.Cleanup(func() {
		_ = store.DeleteSnapshot(context.Background(), full.URI)
	})
	if !full.Full || full.SHA256 == "" {
		t.Fatalf("first write = %+v, want a full snapshot with its digest", full)
	}
	baseVersion, err := store.SnapshotVersion(ctx, full.URI)
	must.OKf(t, err, "base SnapshotVersion")
	_, readVersion, err := store.ReadSnapshotVersion(ctx, full.URI)
	must.OKf(t, err, "base ReadSnapshotVersion")
	if !artifacts.SameVersion(baseVersion, readVersion) {
		t.Fatalf("the base's HEAD version %q and GET version %q differ", baseVersion, readVersion)
	}
	run.TaskRuns[1].Status = orkstackv1.Status_STATUS_RUNNING
	overlay, err := activities.WriteSnapshotOrOverlay(ctx, run, 2,
		engine.SnapshotBase{URI: full.URI, SHA256: full.SHA256}, engine.DefaultOverlayPolicy(), "")
	must.OKf(t, err, "write overlay")
	t.Cleanup(func() {
		_ = store.DeleteSnapshot(context.Background(), overlay.URI)
	})
	if overlay.Full || !artifacts.IsSnapshotOverlayURI(overlay.URI) {
		t.Fatalf("second write = %+v, want a .ovl overlay beside %s", overlay, full.URI)
	}
	got, err := engine.MaterializeSnapshotForTest(ctx, store, overlay.URI)
	must.OKf(t, err, "materialize the overlay")
	if !proto.Equal(got, run) {
		t.Fatal("the overlay does not materialize to the run it was written for")
	}
}

// TestIntegration_Snapshots_AnOverlayRunWhoseBaseIsDeletedHealsOnAnotherReplica:
// two engine replicas with separate base caches share one store and a run of
// more than 256 rows. The base is deleted while the other replica holds it
// cached; that replica's next event finds the base's version gone, drops its
// entry and writes a full snapshot, so the run heals without a human.
func TestIntegration_Snapshots_AnOverlayRunWhoseBaseIsDeletedHealsOnAnotherReplica(t *testing.T) {
	cfg := s3Config()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	store, err := artifacts.NewS3RunSnapshotStore(ctx, cfg)
	must.OKf(t, err, "NewS3RunSnapshotStore")
	runID := fmt.Sprintf("ork-1700000000-%d", time.Now().UnixNano())
	run := bigOverlayRun(runID, 300, 1<<20)
	cacheA, cacheB := engine.NewSnapshotBaseCache(), engine.NewSnapshotBaseCache()
	replicaA := engine.NewSnapshotActivities(store).WithBaseCache(cacheA)
	replicaB := engine.NewSnapshotActivities(store).WithBaseCache(cacheB)
	full, err := replicaA.WriteSnapshotOrOverlay(ctx, run, 1, engine.SnapshotBase{}, engine.DefaultOverlayPolicy(), "")
	must.OKf(t, err, "replica A writes the base")
	t.Cleanup(func() { _ = store.DeleteSnapshot(context.Background(), full.URI) })
	run.TaskRuns[1].Status = orkstackv1.Status_STATUS_RUNNING
	firstOverlay, err := replicaB.WriteSnapshotOrOverlay(ctx, run, 2,
		engine.SnapshotBase{URI: full.URI, SHA256: full.SHA256}, engine.DefaultOverlayPolicy(), "")
	must.OKf(t, err, "replica B writes a first overlay")
	t.Cleanup(func() { _ = store.DeleteSnapshot(context.Background(), firstOverlay.URI) })
	if firstOverlay.Full {
		t.Fatalf("replica B's first overlay was full: %+v", firstOverlay)
	}
	must.OKf(t, store.DeleteSnapshot(ctx, full.URI), "delete the base")
	// The read on this replica now meets a lost state; the next event's write
	// on replica B must find the base gone and heal the chain with a full one.
	if _, err := engine.MaterializeSnapshotForTest(ctx, store, firstOverlay.URI); err == nil {
		t.Fatal("the deleted base's overlay still reads before the heal")
	}
	run.TaskRuns[2].Status = orkstackv1.Status_STATUS_RUNNING
	healed, err := replicaB.WriteSnapshotOrOverlay(ctx, run, 3,
		engine.SnapshotBase{URI: full.URI, SHA256: full.SHA256}, engine.DefaultOverlayPolicy(), "")
	must.OKf(t, err, "replica B heals the chain")
	t.Cleanup(func() { _ = store.DeleteSnapshot(context.Background(), healed.URI) })
	if !healed.Full || artifacts.IsSnapshotOverlayURI(healed.URI) {
		t.Fatalf("replica B's heal = %+v, want a full snapshot", healed)
	}
	got := &orkstackv1.Run{}
	data, _, err := store.ReadSnapshotVersion(ctx, healed.URI)
	must.OKf(t, err, "read the healed snapshot")
	must.OKf(t, proto.Unmarshal(data, got), "decode the healed snapshot")
	if !proto.Equal(got, run) {
		t.Fatal("the healed full snapshot is not the run it was written for")
	}
}
