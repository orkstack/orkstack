package artifacts

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"
	"time"
)

// A body over a read ceiling can never be read back, so the writers of the
// kinds that are read under a 512 MiB ceiling refuse it at write time with
// ErrObjectTooLarge, before anything of it is stored.

const writeCeilingRun = "ork-01m9kpst0key1bh6z01grzzt3d"

// filesUnder counts the objects a local store holds under dir.
func filesUnder(t *testing.T, dir string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			n++
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSnapshotStore_WritesAreBoundedByMaxSnapshotBytes(t *testing.T) {
	ctx := context.Background()
	withCeiling(t, &maxSnapshotBytes, 32)
	dir := t.TempDir()
	store, err := NewLocalRunSnapshotStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	fit, over := bytes.Repeat([]byte("s"), 32), bytes.Repeat([]byte("s"), 33)
	// A fixed order: each writer is held at its ceiling, then one byte over,
	// and the refused write leaves exactly the objects there were.
	writes := []struct {
		name  string
		write func(seq int64, data []byte) (string, error)
	}{
		{"snapshot", func(seq int64, data []byte) (string, error) {
			return store.WriteSnapshot(ctx, "default", writeCeilingRun, seq, data)
		}},
		{"overlay", func(seq int64, data []byte) (string, error) {
			return store.WriteSnapshotOverlay(ctx, "default", writeCeilingRun, seq, data)
		}},
		{"created snapshot", func(seq int64, data []byte) (string, error) {
			return store.CreateSnapshot(ctx, "default", writeCeilingRun, seq, data)
		}},
		{"continuation", func(seq int64, data []byte) (string, error) {
			return store.WriteContinuation(ctx, "default", writeCeilingRun, seq, ContinuationKindSnapshot, data)
		}},
	}
	for i, w := range writes {
		seq := int64(10 * (i + 1))
		if _, err := w.write(seq, fit); err != nil {
			t.Fatalf("%s at the ceiling: %v", w.name, err)
		}
		before := filesUnder(t, dir)
		uri, err := w.write(seq+1, over)
		if !errors.Is(err, ErrObjectTooLarge) || uri != "" {
			t.Errorf("%s one over the ceiling = %q, %v; want ErrObjectTooLarge", w.name, uri, err)
		}
		if after := filesUnder(t, dir); after != before {
			t.Errorf("%s: a refused write left %d objects, had %d", w.name, after, before)
		}
	}
}

func TestDeliveryBodyStore_PutIsBoundedByMaxDeliveryBodyBytes(t *testing.T) {
	ctx := context.Background()
	withCeiling(t, &maxDeliveryBodyBytes, 32)
	dir := t.TempDir()
	store, err := NewLocalDeliveryBodyStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "dlv-20261211T000000.000000001Z-0123456789abcdef"
	if _, _, err := store.PutDeliveryBody(ctx, id, bytes.Repeat([]byte("d"), 32)); err != nil {
		t.Fatalf("a body at the ceiling: %v", err)
	}
	before := filesUnder(t, dir)
	digest, created, err := store.PutDeliveryBody(ctx, id, bytes.Repeat([]byte("d"), 33))
	if !errors.Is(err, ErrObjectTooLarge) || digest != "" || created {
		t.Fatalf("a body one over = %q, %v, %v; want ErrObjectTooLarge", digest, created, err)
	}
	if after := filesUnder(t, dir); after != before {
		t.Fatalf("a refused body left %d objects, had %d", after, before)
	}
}

// PutRun's refusal is the backstop: the engine stores a body over the
// ceiling as one with its events replaced by a gap (RunArchiver.fitBody), so
// only a run line that is itself over it reaches this.
func TestRunArchive_PutRunRefusesABodyOverMaxArchiveBodyBytes(t *testing.T) {
	ctx := context.Background()
	withCeiling(t, &maxArchiveBodyBytes, 32)
	archive, err := NewLocalRunArchive(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = archive.Close() })
	rec := RunRecord{RunID: writeCeilingRun, Namespace: "default", Orkflow: "flow", Status: "succeeded",
		Time: time.Now().UTC(), ObjectIDs: []string{objectKey("report", string(bytes.Repeat([]byte("a"), 64)))},
		JSONL: bytes.Repeat([]byte("a"), 33)}
	if err := archive.PutRun(ctx, rec); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("PutRun with a body one over = %v, want ErrObjectTooLarge", err)
	}
	// Refused before any write: no list, no rows, no body.
	listKey, _ := RunObjectListKey(rec.RunID)
	if _, found, err := archive.readObjectList(ctx, listKey); err != nil || found {
		t.Fatalf("a refused PutRun left an object list: found %v, %v", found, err)
	}
	if ok, err := archive.HasRun(ctx, rec.RunID); err != nil || ok {
		t.Fatalf("a refused PutRun left a run: %v, %v", ok, err)
	}
	rec.JSONL = bytes.Repeat([]byte("a"), 32)
	if err := archive.PutRun(ctx, rec); err != nil {
		t.Fatalf("PutRun with a body at the ceiling: %v", err)
	}
}
