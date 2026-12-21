package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path"
	"strings"
	"testing"
)

// The ceilings E122b adds, each held at the byte: a record at its ceiling is
// read whole, one over is ErrObjectTooLarge, and none is read as missing or
// cut short.

// withCeiling lowers one of the large ceilings for the length of a test, so a
// test need not write half a gibibyte to cross it.
func withCeiling(t *testing.T, ceiling *int64, to int64) {
	t.Helper()
	old := *ceiling
	*ceiling = to
	t.Cleanup(func() { *ceiling = old })
}

func TestReadCeilings_Values(t *testing.T) {
	for name, tc := range map[string]struct{ got, want int64 }{
		"pointer":        {MaxPointerBytes, 64 << 10},
		"name manifest":  {MaxNameManifestBytes, 64 << 10},
		"cleanup state":  {MaxCleanupStateBytes, 64 << 10},
		"trigger":        {MaxTriggerBytes, 64 << 10},
		"webhook":        {MaxWebhookBytes, 64 << 10},
		"namespace":      {MaxNamespaceBytes, 1 << 20},
		"snapshot":       {maxSnapshotBytes, 512 << 20},
		"archive body":   {maxArchiveBodyBytes, 512 << 20},
		"delivery body":  {maxDeliveryBodyBytes, 512 << 20},
		"object list":    {maxObjectList, 256 << 20},
		"log chunk":      {MaxLogChunkBytes, 1 << 20},
		"log chunk read": {MaxLogChunkReadBytes, 2 << 20},
	} {
		if tc.got != tc.want {
			t.Errorf("%s ceiling = %d, want %d", name, tc.got, tc.want)
		}
	}
}

func TestTriggerStore_GetIsBoundedByMaxTriggerBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalTriggerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const id = "trg-0123456789abcdef"
	key, err := triggerKey(id)
	if err != nil {
		t.Fatalf("trigger key: %v", err)
	}
	if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("t"), MaxTriggerBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.Get(ctx, id); !errors.Is(err, ErrObjectTooLarge) || found {
		t.Fatalf("Get = found %v, %v; want ErrObjectTooLarge, never a missing record", found, err)
	}
}

func TestWebhookStore_GetIsBoundedByMaxWebhookBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const id = "wh-0123456789abcdef"
	key, err := webhookKey(id)
	if err != nil {
		t.Fatalf("webhook key: %v", err)
	}
	if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("w"), MaxWebhookBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.Get(ctx, id); !errors.Is(err, ErrObjectTooLarge) || found {
		t.Fatalf("Get = found %v, %v; want ErrObjectTooLarge, never a missing record", found, err)
	}
}

func TestRunArchive_CleanupStateIsBoundedByMaxCleanupStateBytes(t *testing.T) {
	ctx := context.Background()
	archive, err := NewLocalRunArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const runID = "ork-01m9kpst0key1bh6z01grzzt3d"
	key, err := RunCleanupKey(runID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.b.put(ctx, key, "application/json", bytes.Repeat([]byte("c"), MaxCleanupStateBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.CleanupState(ctx, runID); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("CleanupState = %v, want ErrObjectTooLarge", err)
	}
}

func TestRunArchive_EndingBodyIsBoundedByMaxArchiveBodyBytes(t *testing.T) {
	ctx := context.Background()
	withCeiling(t, &maxArchiveBodyBytes, 32)
	archive, err := NewLocalRunArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const runID = "ork-01m9kpst0key1bh6z01grzzt3d"
	key, err := RunEndingKey(runID, 1)
	if err != nil {
		t.Fatal(err)
	}
	for size, tooBig := range map[int]bool{32: false, 33: true} {
		if _, err := archive.b.put(ctx, key, "application/x-ndjson", bytes.Repeat([]byte("a"), size)); err != nil {
			// A second put of the same key is refused as a replace; remove first.
			_ = archive.b.remove(ctx, key)
			if _, err := archive.b.put(ctx, key, "application/x-ndjson", bytes.Repeat([]byte("a"), size)); err != nil {
				t.Fatal(err)
			}
		}
		body, err := archive.GetEnding(ctx, runID, 1)
		if tooBig && (!errors.Is(err, ErrObjectTooLarge) || body != nil) {
			t.Fatalf("size %d: %d bytes, %v; want ErrObjectTooLarge", size, len(body), err)
		}
		if !tooBig && (err != nil || len(body) != size) {
			t.Fatalf("size %d: %d bytes, %v", size, len(body), err)
		}
	}
}

func TestSnapshotStore_ReadIsBoundedByMaxSnapshotBytes(t *testing.T) {
	ctx := context.Background()
	withCeiling(t, &maxSnapshotBytes, 32)
	store, err := NewLocalRunSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Planted straight into the backend: the writer refuses such a body.
	key, err := RunSnapshotKey("default", "ork-01m9kpst0key1bh6z01grzzt3d", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.b.put(ctx, key, SnapshotContentType, bytes.Repeat([]byte("s"), 33)); err != nil {
		t.Fatal(err)
	}
	uri := store.b.locate(key)
	if body, err := store.ReadSnapshot(ctx, uri); !errors.Is(err, ErrObjectTooLarge) || body != nil {
		t.Fatalf("ReadSnapshot = %d bytes, %v; want ErrObjectTooLarge", len(body), err)
	}
}

func TestDeliveryBodyStore_GetIsBoundedByMaxDeliveryBodyBytes(t *testing.T) {
	ctx := context.Background()
	withCeiling(t, &maxDeliveryBodyBytes, 32)
	store, err := NewLocalDeliveryBodyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Planted straight into the backend: the writer refuses such a body.
	body := bytes.Repeat([]byte("d"), 33)
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	key, err := DeliveryBodyKey("dlv-20261211T000000.000000001Z-0123456789abcdef", digest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.b.put(ctx, key, DeliveryBodyContentType, body); err != nil {
		t.Fatal(err)
	}
	if got, err := store.GetDeliveryBody(ctx, "dlv-20261211T000000.000000001Z-0123456789abcdef", digest); !errors.Is(err, ErrObjectTooLarge) || got != nil {
		t.Fatalf("GetDeliveryBody = %d bytes, %v; want ErrObjectTooLarge", len(got), err)
	}
}

// A log chunk is written under MaxLogChunkBytes and read under twice that: a
// chunk over the read ceiling is a failed read, never cut short.
func TestLogStore_ChunkCeilings(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalLogStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ref := LogRef{RunID: "ork-01m9kpst0key1bh6z01grzzt3d", TaskID: "build", Item: NoItem, Attempt: 1}
	if err := store.PutLogChunk(ctx, LogChunk{LogRef: ref, Seq: 1, Data: bytes.Repeat([]byte("l"), MaxLogChunkBytes)}); err != nil {
		t.Fatalf("a chunk at the writer cap: %v", err)
	}
	err = store.PutLogChunk(ctx, LogChunk{LogRef: ref, Seq: 2, Data: bytes.Repeat([]byte("l"), MaxLogChunkBytes+1)})
	if !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("a chunk over the writer cap: %v, want ErrObjectTooLarge", err)
	}
	// An object another writer put over the read ceiling is refused on read.
	key, err := LogChunkKey(ref, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.b.put(ctx, key, LogChunkContentType, bytes.Repeat([]byte("l"), MaxLogChunkReadBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReadLogChunks(ctx, ref, 0, 0, 0); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("ReadLogChunks over the read ceiling = %v, want ErrObjectTooLarge", err)
	}
}

func TestReadBoundedBody(t *testing.T) {
	got, err := readBoundedBody(strings.NewReader("abcd"), 4, "x")
	if err != nil || string(got) != "abcd" {
		t.Fatalf("at the ceiling: %q, %v", got, err)
	}
	if got, err := readBoundedBody(strings.NewReader("abcde"), 4, "x"); !errors.Is(err, ErrObjectTooLarge) || got != nil {
		t.Fatalf("one over: %q, %v", got, err)
	}
}

// A local backend compares a stored object's version by hashing the whole
// file; it streams the hash, so a file far over its kind's ceiling is never
// held in memory by a replace or a remove.
func TestLocalBlobs_VersionOfFileStreams(t *testing.T) {
	b, err := openLocalBlobs("test", t.TempDir(), "metadata/ceilings")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	body := bytes.Repeat([]byte("v"), 1<<20)
	if _, err := b.put(ctx, "metadata/ceilings/big", "x", body); err != nil {
		t.Fatal(err)
	}
	got, err := b.fileVersion("metadata/ceilings/big")
	if err != nil || got != localVersion(body) {
		t.Fatalf("version = %q, %v; want %q", got, err, localVersion(body))
	}
}

func TestLocalStore_SidecarIsBounded(t *testing.T) {
	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const key = "runs/a/artifact.bin"
	if err := store.root.MkdirAll(path.Dir(metadataKey(key)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := store.root.WriteFile(metadataKey(key), bytes.Repeat([]byte("{"), MaxSidecarBytes+1), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.readSidecar(key); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("readSidecar = %v, want ErrObjectTooLarge", err)
	}
}

func TestRunArchive_ObjectListIsBoundedByMaxObjectList(t *testing.T) {
	ctx := context.Background()
	archive, err := NewLocalRunArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key, err := RunObjectListKey("ork-01m9kpst0key1bh6z01grzzt3d")
	if err != nil {
		t.Fatal(err)
	}
	list := `["a","b","c"]`
	withCeiling(t, &maxObjectList, int64(len(list)))
	if _, err := archive.b.put(ctx, key, "application/json", []byte(list)); err != nil {
		t.Fatal(err)
	}
	if ids, found, err := archive.readObjectList(ctx, key); err != nil || !found || len(ids) != 3 {
		t.Fatalf("at the ceiling: %v, %v, %v", ids, found, err)
	}
	if err := archive.b.remove(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.b.put(ctx, key, "application/json", []byte(list+" ")); err != nil {
		t.Fatal(err)
	}
	if ids, found, err := archive.readObjectList(ctx, key); !errors.Is(err, ErrObjectTooLarge) || found || ids != nil {
		t.Fatalf("one over: %v, %v, %v; want ErrObjectTooLarge", ids, found, err)
	}
}
