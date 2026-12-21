package artifacts

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestGetBounded_Ceiling holds both backends to one rule: an object at its
// ceiling is read whole, and one byte over is ErrObjectTooLarge, never a
// truncated body.
func TestGetBounded_Ceiling(t *testing.T) {
	ctx := context.Background()
	const ceiling = 16
	for name, b := range blobBackends(t) {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				size    int
				tooBig  bool
				missing bool
			}{
				{name: "below", size: ceiling - 1},
				{name: "at the ceiling", size: ceiling},
				{name: "one over", size: ceiling + 1, tooBig: true},
				{name: "far over", size: 100 * ceiling, tooBig: true},
			} {
				key := "metadata/ceilings/" + name + "-" + tc.name
				want := bytes.Repeat([]byte("x"), tc.size)
				if _, err := b.put(ctx, key, "application/octet-stream", want); err != nil {
					t.Fatal(err)
				}
				got, _, err := getBounded(ctx, b, key, ceiling)
				if tc.tooBig {
					if !errors.Is(err, ErrObjectTooLarge) || got != nil {
						t.Fatalf("%s: got %d bytes, %v; want ErrObjectTooLarge", tc.name, len(got), err)
					}
					continue
				}
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s: got %d bytes, %v", tc.name, len(got), err)
				}
			}
			if _, _, err := getBounded(ctx, b, "metadata/ceilings/none", ceiling); !errors.Is(err, errBlobNotFound) {
				t.Fatalf("missing = %v, want errBlobNotFound", err)
			}
		})
	}
}

// An oversized stored audit record fails its read; it is never skipped as
// missing and never returned truncated.
func TestAuditStore_FetchIsBoundedByAuditMaxBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalAuditStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, tc := range []struct {
		name   string
		size   int
		tooBig bool
	}{
		{"at the limit", AuditMaxBytes, false},
		{"one over", AuditMaxBytes + 1, true},
		{"far over", 64 * AuditMaxBytes, true},
	} {
		key := "metadata/audit/2026/12/11/" + tc.name + ".json"
		if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("a"), tc.size)); err != nil {
			t.Fatal(err)
		}
		body, found, err := store.fetchAudit(ctx, key)
		if tc.tooBig {
			if !errors.Is(err, ErrObjectTooLarge) || found || body != nil {
				t.Fatalf("%s: = %d bytes, %v, %v; want ErrObjectTooLarge and not found=false-as-missing", tc.name, len(body), found, err)
			}
			continue
		}
		if err != nil || !found || len(body) != tc.size {
			t.Fatalf("%s: = %d bytes, %v, %v", tc.name, len(body), found, err)
		}
	}
}

func TestDeliveryStore_FetchIsBoundedByDeliveryMaxBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalDeliveryStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, tc := range []struct {
		name   string
		size   int
		tooBig bool
	}{
		{"at the limit", DeliveryMaxBytes, false},
		{"one over", DeliveryMaxBytes + 1, true},
	} {
		key := "metadata/deliveries/" + tc.name + ".json"
		if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("d"), tc.size)); err != nil {
			t.Fatal(err)
		}
		body, found, err := store.fetchDelivery(ctx, key)
		if tc.tooBig {
			if !errors.Is(err, ErrObjectTooLarge) || found || body != nil {
				t.Fatalf("%s: = %d bytes, %v, %v; want ErrObjectTooLarge", tc.name, len(body), found, err)
			}
			continue
		}
		if err != nil || !found || len(body) != tc.size {
			t.Fatalf("%s: = %d bytes, %v, %v", tc.name, len(body), found, err)
		}
	}
}

// The local commit read holds the bound its S3 twin holds: a file over
// CommitMaxBytes is ErrCommitUndecodable, and is read no further.
func TestLocalCommitStore_GetIsBoundedByCommitMaxBytes(t *testing.T) {
	root := t.TempDir()
	store, err := NewLocalCommitStore(root)
	if err != nil {
		t.Fatal(err)
	}
	uri := localCommitURI(t, root, "run-oversized")
	filename, err := store.commitPath(uri, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(filename), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{CommitMaxBytes, CommitMaxBytes + 1} {
		if err := os.WriteFile(filename, bytes.Repeat([]byte("c"), size), 0o644); err != nil {
			t.Fatal(err)
		}
		rec, err := store.Get(context.Background(), uri)
		if !errors.Is(err, ErrCommitUndecodable) {
			t.Fatalf("size %d: Get = %v, want ErrCommitUndecodable", size, err)
		}
		if size > CommitMaxBytes && rec.Bytes != int64(CommitMaxBytes+1) {
			t.Fatalf("size %d: read %d bytes, want %d (the bound plus one)", size, rec.Bytes, CommitMaxBytes+1)
		}
	}
}
