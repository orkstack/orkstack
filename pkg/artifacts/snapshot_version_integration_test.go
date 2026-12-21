//go:build integration

package artifacts_test

import (
	"context"
	"errors"
	"testing"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_S3SnapshotVersionMatchesPutAndGet: on the dev SeaweedFS,
// a snapshot's PUT ETag, GET ETag and HEAD ETag name one version, and a
// rewrite changes it; a missing snapshot answers ErrNotFound.
func TestIntegration_S3SnapshotVersionMatchesPutAndGet(t *testing.T) {
	cfg := s3TestConfig()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	store, err := artifacts.NewS3RunSnapshotStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	runID := "ork-1700000000-" + uniqueToken(t)
	uri, putVersion, err := store.WriteSnapshotVersion(ctx, "default", runID, 1, []byte("version body"))
	if err != nil {
		t.Fatal(err)
	}
	body, getVersion, err := store.ReadSnapshotVersion(ctx, uri)
	if err != nil || string(body) != "version body" {
		t.Fatalf("ReadSnapshotVersion = %q, %v", body, err)
	}
	headVersion, err := store.SnapshotVersion(ctx, uri)
	if err != nil {
		t.Fatalf("SnapshotVersion: %v", err)
	}
	if !artifacts.SameVersion(putVersion, getVersion) || !artifacts.SameVersion(putVersion, headVersion) {
		t.Fatalf("versions: put %q, get %q, head %q; want one version", putVersion, getVersion, headVersion)
	}
	if _, _, err := store.WriteSnapshotVersion(ctx, "default", runID, 1, []byte("other body")); err != nil {
		t.Fatal(err)
	}
	changed, err := store.SnapshotVersion(ctx, uri)
	if err != nil {
		t.Fatalf("SnapshotVersion after rewrite: %v", err)
	}
	if artifacts.SameVersion(putVersion, changed) {
		t.Fatalf("version did not change: %q then %q", putVersion, changed)
	}
	key, _ := artifacts.RunSnapshotKey("default", runID, 2)
	if _, err := store.SnapshotVersion(ctx, "s3://"+cfg.S3Bucket+"/"+key); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("SnapshotVersion of a missing snapshot = %v, want ErrNotFound", err)
	}
}
