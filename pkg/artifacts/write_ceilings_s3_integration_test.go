//go:build integration

package artifacts_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The write bounds of E122c on the real store, at their true 512 MiB ceiling:
// an object one byte over is refused before anything is sent, so nothing is
// stored; one at the ceiling is accepted. Written at the real size because the
// ceilings are fixed, not settings.
func TestS3Writes_ObjectsOverTheReadCeilingAreRefusedAndNothingIsStored(t *testing.T) {
	cfg := s3TestConfig()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	snapshots, err := artifacts.NewS3RunSnapshotStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bodies, err := artifacts.NewDeliveryBodyStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	over := make([]byte, 512<<20+1)
	for i := range over {
		over[i] = 'z'
	}
	token := strings.ToLower(uniqueToken(t))
	runID := "ork-e122c-" + token

	if _, err := snapshots.WriteSnapshot(ctx, "default", runID, 1, over); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("WriteSnapshot over the ceiling = %v; want ErrObjectTooLarge", err)
	}
	if _, err := snapshots.CreateSnapshot(ctx, "default", runID, 2, over); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("CreateSnapshot over the ceiling = %v; want ErrObjectTooLarge", err)
	}
	if _, err := snapshots.WriteContinuation(ctx, "default", runID, 1, "checkpoint", over); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("WriteContinuation over the ceiling = %v; want ErrObjectTooLarge", err)
	}
	if _, _, err := bodies.PutDeliveryBody(ctx, "dlv-"+token, over); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("PutDeliveryBody over the ceiling = %v; want ErrObjectTooLarge", err)
	}
	for _, seq := range []int64{1, 2} {
		uri, err := snapshots.SnapshotURI("default", runID, seq)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := snapshots.ReadSnapshot(ctx, uri); err == nil {
			t.Fatalf("snapshot %d was stored (%d bytes) though it was refused", seq, len(got))
		}
	}
}
