//go:build integration

package artifacts_test

import (
	"bytes"
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The S3-only reads of E122b, each held at its ceiling on the real store: a
// body one byte over is ErrObjectTooLarge; a body at the ceiling is read (and
// then refused as the wrong shape, which is a different error), so each test
// fails when only its own ceiling is reverted.

func putRaw(t *testing.T, raw *s3.Client, bucket, key string, size int) {
	t.Helper()
	if _, err := raw.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(bytes.Repeat([]byte("z"), size)),
	}); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

// atAndOver puts an object of ceiling bytes and then of ceiling+1 at key and
// calls read after each: at the ceiling the read must not be ErrObjectTooLarge,
// one over it must be.
func atAndOver(t *testing.T, raw *s3.Client, bucket, key string, ceiling int, read func() error) {
	t.Helper()
	putRaw(t, raw, bucket, key, ceiling)
	if err := read(); errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("at the ceiling (%d bytes): %v; the ceiling is inclusive", ceiling, err)
	}
	putRaw(t, raw, bucket, key, ceiling+1)
	if err := read(); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("one over the ceiling (%d bytes): %v; want ErrObjectTooLarge", ceiling+1, err)
	}
}

func TestS3Reads_OrkflowPointersAreBoundedByMaxPointerBytes(t *testing.T) {
	cfg := s3TestConfig()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	store, err := artifacts.NewS3OrkflowStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	raw := newRawS3Client(t, cfg)
	ns, name := "default", "e122-"+strings.ToLower(uniqueToken(t))

	currentKey, err := artifacts.OrkflowCurrentKey(ns, name)
	if err != nil {
		t.Fatal(err)
	}
	headKey, err := artifacts.OrkflowHeadKey(ns, name)
	if err != nil {
		t.Fatal(err)
	}
	const hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	derivedKey, err := artifacts.OrkflowDerivedKey(ns, name, hash)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, k := range []string{currentKey, headKey, derivedKey} {
			_, _ = raw.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(k)})
		}
	})

	t.Run("current pointer", func(t *testing.T) {
		atAndOver(t, raw, cfg.S3Bucket, currentKey, artifacts.MaxPointerBytes, func() error {
			_, err := store.CurrentVersion(ctx, ns, name)
			return err
		})
	})
	t.Run("head pointer", func(t *testing.T) {
		atAndOver(t, raw, cfg.S3Bucket, headKey, artifacts.MaxPointerBytes, func() error {
			_, _, err := store.Incarnation(ctx, ns, name)
			return err
		})
	})
	t.Run("derived claim", func(t *testing.T) {
		atAndOver(t, raw, cfg.S3Bucket, derivedKey, artifacts.MaxPointerBytes, func() error {
			_, err := store.FindDerivedVersion(ctx, ns, name, hash)
			return err
		})
	})
}

func TestS3Reads_NameManifestIsBoundedByMaxNameManifestBytes(t *testing.T) {
	st, cfg := newS3Store(t)
	raw := newRawS3Client(t, cfg)
	ctx := context.Background()
	prov := testRun(t, "e122-"+strings.ToLower(uniqueToken(t)), "save")
	// An opaque name keeps a companion manifest the name is read back from.
	ref := putS3(t, st, prov, "nested/report copy.txt", []byte("body"), artifacts.PutOptions{})
	u, err := url.Parse(ref.URI)
	if err != nil {
		t.Fatal(err)
	}
	manifestKey := "manifests/" + strings.TrimPrefix(u.Path, "/")
	t.Cleanup(func() {
		deleteByPrefix(t, context.Background(), raw, cfg.S3Bucket, "orkflows/"+prov.Orkflow+"/")
		deleteByPrefix(t, context.Background(), raw, cfg.S3Bucket, "manifests/orkflows/"+prov.Orkflow+"/")
	})
	atAndOver(t, raw, cfg.S3Bucket, manifestKey, artifacts.MaxNameManifestBytes, func() error {
		_, err := st.Stat(ctx, ref.URI)
		return err
	})
}

func TestS3Reads_NamespaceDocumentIsBoundedByMaxNamespaceBytes(t *testing.T) {
	cfg := s3TestConfig()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	store, err := artifacts.NewS3NamespaceStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	raw := newRawS3Client(t, cfg)
	nsName := "e122-ns-" + strings.ToLower(uniqueToken(t))
	key := artifacts.NamespacePrefix + "/" + nsName + ".json"
	t.Cleanup(func() {
		_, _ = raw.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(key)})
	})
	atAndOver(t, raw, cfg.S3Bucket, key, artifacts.MaxNamespaceBytes, func() error {
		var ns *orkstackv1.Namespace
		ns, err = store.Get(ctx, nsName)
		if err == nil && ns != nil {
			t.Fatalf("a body that is no namespace document was read as %v", ns)
		}
		return err
	})
}

func TestS3Reads_InstanceLogChunksAreBounded(t *testing.T) {
	cfg := s3TestConfig()
	requireObjectStore(t, cfg)
	ctx := context.Background()
	store, err := artifacts.NewS3LogStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	raw := newRawS3Client(t, cfg)
	attempt := artifacts.InstanceAttempt{SourceID: "evs-" + strings.ToLower(uniqueToken(t)), Index: 0, Epoch: 1, Attempt: 1}
	t.Cleanup(func() {
		deleteByPrefix(t, context.Background(), raw, cfg.S3Bucket, artifacts.LogPrefix+"/"+attempt.SourceID)
	})

	// The writer cap: a chunk at the cap is stored, one byte over is refused.
	if err := store.PutInstanceLogChunk(ctx, attempt, 1, bytes.Repeat([]byte("l"), artifacts.MaxLogChunkBytes)); err != nil {
		t.Fatalf("a chunk at the writer cap: %v", err)
	}
	if err := store.PutInstanceLogChunk(ctx, attempt, 2, bytes.Repeat([]byte("l"), artifacts.MaxLogChunkBytes+1)); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("a chunk over the writer cap: %v, want ErrObjectTooLarge", err)
	}
	chunks, _, err := store.ReadInstanceLogChunks(ctx, attempt, 0, 0)
	if err != nil || len(chunks) != 1 || len(chunks[0].Data) != artifacts.MaxLogChunkBytes {
		t.Fatalf("read back: %d chunks, %v", len(chunks), err)
	}

	// The read ceiling: an object another writer put over it fails the read.
	key, err := artifacts.SourceLogKey(attempt, 3)
	if err != nil {
		t.Fatal(err)
	}
	putRaw(t, raw, cfg.S3Bucket, key, artifacts.MaxLogChunkReadBytes)
	if _, _, err := store.ReadInstanceLogChunks(ctx, attempt, 2, 0); errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("a chunk at the read ceiling: %v; the ceiling is inclusive", err)
	}
	putRaw(t, raw, cfg.S3Bucket, key, artifacts.MaxLogChunkReadBytes+1)
	if _, _, err := store.ReadInstanceLogChunks(ctx, attempt, 2, 0); !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("a chunk over the read ceiling: %v, want ErrObjectTooLarge", err)
	}
}
