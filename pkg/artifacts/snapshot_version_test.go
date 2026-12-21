package artifacts

import (
	"context"
	"errors"
	"testing"
)

// TestLocalRunSnapshotStore_WriteReadAndVersionAgree: on the local backend
// the version is the SHA-256 of the bytes, so a put's version, the version
// its read answers and the version method's answer are the same token; a
// missing snapshot matches ErrNotFound.
func TestLocalRunSnapshotStore_WriteReadAndVersionAgree(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalRunSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalRunSnapshotStore: %v", err)
	}
	uri, putVersion, err := store.WriteSnapshotVersion(ctx, "default", "ork-version-1", 1, []byte("snapshot body"))
	if err != nil {
		t.Fatalf("WriteSnapshotVersion: %v", err)
	}
	if putVersion == "" {
		t.Fatal("a local put answered no version")
	}
	body, readVersion, err := store.ReadSnapshotVersion(ctx, uri)
	if err != nil || string(body) != "snapshot body" {
		t.Fatalf("ReadSnapshotVersion = %q, %v", body, err)
	}
	version, err := store.SnapshotVersion(ctx, uri)
	if err != nil {
		t.Fatalf("SnapshotVersion: %v", err)
	}
	if putVersion != readVersion || putVersion != version {
		t.Fatalf("versions: put %q, read %q, version %q; want one token", putVersion, readVersion, version)
	}
	if _, err := store.SnapshotVersion(ctx, "file:///no/such/snapshot.pb"); !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrInvalidURI) {
		t.Fatalf("SnapshotVersion of a missing snapshot = %v, want ErrNotFound or ErrInvalidURI", err)
	}
}

// TestBlobs_PutGetAndVersionAgreeDirectly: the seam methods themselves — put
// answers the version it wrote, get the version it read, version the store's
// current token — agree on both backends.
func TestBlobs_PutGetAndVersionAgreeDirectly(t *testing.T) {
	ctx := context.Background()
	local, err := openLocalBlobs("version test", t.TempDir())
	if err != nil {
		t.Fatalf("openLocalBlobs: %v", err)
	}
	d := newS3Double(t)
	s3 := &s3Blobs{client: d.fastClient(t), bucket: d.bucket}
	for name, b := range map[string]blobs{"local": local, "s3": s3} {
		t.Run(name, func(t *testing.T) {
			key := "metadata/snapshots/default/ork-ver/1.pb"
			putVersion, err := b.put(ctx, key, SnapshotContentType, []byte("seam body"))
			if err != nil {
				t.Fatalf("put: %v", err)
			}
			body, getVersion, err := b.get(ctx, key, 0)
			if err != nil || string(body) != "seam body" {
				t.Fatalf("get = %q, %v", body, err)
			}
			headVersion, err := b.version(ctx, key)
			if err != nil {
				t.Fatalf("version: %v", err)
			}
			if putVersion == "" || !sameVersion(putVersion, getVersion) || !sameVersion(putVersion, headVersion) {
				t.Fatalf("versions: put %q, get %q, version %q; want one token", putVersion, getVersion, headVersion)
			}
		})
	}
}

// TestS3RunSnapshotStore_WriteReadAndVersionAgree: on the S3 backend put,
// get and HeadObject answer the same ETag for an unchanged object; the version
// changes when the bytes do.
func TestS3RunSnapshotStore_WriteReadAndVersionAgree(t *testing.T) {
	ctx := context.Background()
	d := newS3Double(t)
	store := &S3RunSnapshotStore{blobBase{&s3Blobs{client: d.fastClient(t), bucket: d.bucket}}}
	uri, putVersion, err := store.WriteSnapshotVersion(ctx, "default", "ork-version-2", 2, []byte("s3 snapshot body"))
	if err != nil {
		t.Fatalf("WriteSnapshotVersion: %v", err)
	}
	if putVersion == "" {
		t.Fatal("an S3 put answered no ETag")
	}
	body, readVersion, err := store.ReadSnapshotVersion(ctx, uri)
	if err != nil || string(body) != "s3 snapshot body" {
		t.Fatalf("ReadSnapshotVersion = %q, %v", body, err)
	}
	version, err := store.SnapshotVersion(ctx, uri)
	if err != nil {
		t.Fatalf("SnapshotVersion: %v", err)
	}
	if putVersion != readVersion || putVersion != version {
		t.Fatalf("versions: put %q, read %q, version %q; want one ETag", putVersion, readVersion, version)
	}
	if _, _, err := store.WriteSnapshotVersion(ctx, "default", "ork-version-2", 2, []byte("changed body")); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	changed, err := store.SnapshotVersion(ctx, uri)
	if err != nil {
		t.Fatalf("SnapshotVersion after rewrite: %v", err)
	}
	if sameVersion(version, changed) {
		t.Fatalf("version did not change when the bytes did: %q then %q", version, changed)
	}
	key, _ := RunSnapshotKey("default", "ork-version-2", 99)
	if _, err := store.SnapshotVersion(ctx, "s3://"+d.bucket+"/"+key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("SnapshotVersion of a missing snapshot = %v, want ErrNotFound", err)
	}
}

// TestSameVersion: quotes, a weak prefix, surrounding space and case do not
// distinguish two tokens that name the same bytes; an empty token matches
// nothing.
func TestSameVersion(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{`"abc"`, `"abc"`, true},
		{`"abc"`, `abc`, true},
		{`W/"abc"`, `"abc"`, true},
		{`w/"ABC"`, `"abc"`, true},
		{`  "AbC"  `, `abc`, true},
		{`"abc"`, `"abd"`, false},
		{``, ``, false},
		{``, `"abc"`, false},
		{`"abc"`, ``, false},
	} {
		if got := sameVersion(tc.a, tc.b); got != tc.want {
			t.Errorf("sameVersion(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
		if got := SameVersion(tc.a, tc.b); got != tc.want {
			t.Errorf("SameVersion(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}
