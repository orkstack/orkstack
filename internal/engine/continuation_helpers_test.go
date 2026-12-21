package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The helpers below build continuation objects the way a switch writes them
// (spec 2.7), so the readers can be tested against chains before any
// writer exists. They are test-only on purpose: the writer is production code.

// gzipForTest compresses data as one gzip member.
func gzipForTest(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	must.OK(t, w.Close())
	return buf.Bytes()
}

// gzipObjectForTest marshals msg, gzips it and returns the stored bytes with
// the reference that names them at their content-addressed key.
func gzipObjectForTest(t testing.TB, msg proto.Message, namespace, runID string, generation int64, kind string) ([]byte, *orkstackv1.ContinuationObject) {
	t.Helper()
	plain, err := proto.Marshal(msg)
	must.OK(t, err)
	data := gzipForTest(t, plain)
	return data, &orkstackv1.ContinuationObject{
		Uri:       continuationURIForTest(t, namespace, runID, generation, kind, data),
		Sha256:    artifacts.ContinuationSHA256(data),
		SizeBytes: int64(len(data)),
		RawBytes:  int64(len(plain)),
	}
}

// checkpointPartsForTest splits run into RunCheckpointParts: part 0 holds the
// header, then rowsPerPart task rows (items cleared) per part, then the item
// rows, rowsPerPart per part.
func checkpointPartsForTest(run *orkstackv1.Run, rowsPerPart int) []*orkstackv1.RunCheckpointPart {
	header := proto.Clone(run).(*orkstackv1.Run)
	header.TaskRuns = nil
	parts := []*orkstackv1.RunCheckpointPart{{Header: header}}
	current := parts[0]
	add := func(row *orkstackv1.TaskRun, item bool) {
		if len(current.GetTaskRuns())+len(current.GetItems()) >= rowsPerPart {
			current = &orkstackv1.RunCheckpointPart{}
			parts = append(parts, current)
		}
		if item {
			current.Items = append(current.Items, row)
		} else {
			current.TaskRuns = append(current.TaskRuns, row)
		}
	}
	for _, row := range run.GetTaskRuns() {
		clone := proto.Clone(row).(*orkstackv1.TaskRun)
		clone.Items = nil
		add(clone, false)
	}
	for _, row := range run.GetTaskRuns() {
		for _, item := range row.GetItems() {
			add(proto.Clone(item).(*orkstackv1.TaskRun), true)
		}
	}
	return parts
}

// checkpointObjectForTest encodes parts as concatenated gzip members and
// returns the stored bytes with the reference that names them at their
// content-addressed key.
func checkpointObjectForTest(t testing.TB, parts []*orkstackv1.RunCheckpointPart, namespace, runID string, generation int64) ([]byte, *orkstackv1.ContinuationObject) {
	t.Helper()
	var data []byte
	obj := &orkstackv1.ContinuationObject{}
	for _, part := range parts {
		plain, err := proto.Marshal(part)
		must.OK(t, err)
		member := gzipForTest(t, plain)
		obj.Parts = append(obj.Parts, &orkstackv1.ContinuationPart{
			Offset:    int64(len(data)),
			SizeBytes: int64(len(member)),
			RawBytes:  int64(len(plain)),
			Sha256:    artifacts.ContinuationSHA256(member),
		})
		obj.RawBytes += int64(len(plain))
		data = append(data, member...)
	}
	obj.SizeBytes = int64(len(data))
	obj.Sha256 = artifacts.ContinuationSHA256(data)
	obj.Uri = continuationURIForTest(t, namespace, runID, generation, artifacts.ContinuationKindCheckpoint, data)
	return data, obj
}

// continuationURIForTest is the s3 URI a store rooted at bucket "test" would
// return for the object.
func continuationURIForTest(t testing.TB, namespace, runID string, generation int64, kind string, data []byte) string {
	t.Helper()
	key, err := artifacts.RunContinuationKey(namespace, runID, generation, kind, artifacts.ContinuationSHA256(data))
	must.OK(t, err)
	return "s3://test/" + key
}

// memSnapshotStore is an in-memory SnapshotStore that records every read, so
// a test can prove a reader read nothing (or exactly what it should).
type memSnapshotStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	reads   []string
	// fail, when set for a URI, is returned by ReadSnapshot instead of the
	// object: a transient store failure.
	fail map[string]error
	// refuseWrite, when set, is asked for every WriteSnapshot and may answer
	// with the store's refusal of that snapshot.
	refuseWrite func(sequence int64) error
	// noVersion makes the versioned store answer no version at all, as a
	// store whose put answers no ETag does.
	noVersion bool
}

func newMemSnapshotStore() *memSnapshotStore {
	return &memSnapshotStore{objects: map[string][]byte{}, fail: map[string]error{}}
}

func (s *memSnapshotStore) WriteSnapshot(_ context.Context, namespace, runID string, sequence int64, data []byte) (string, error) {
	key, err := artifacts.RunSnapshotKey(namespace, runID, sequence)
	if err != nil {
		return "", err
	}
	uri := "s3://test/" + key
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuseWrite != nil {
		if err := s.refuseWrite(sequence); err != nil {
			return "", err
		}
	}
	s.objects[uri] = bytes.Clone(data)
	return uri, nil
}

// WriteSnapshotVersion stores a full snapshot and answers the SHA-256 of the
// bytes as its version, unless noVersion is set.
func (s *memSnapshotStore) WriteSnapshotVersion(ctx context.Context, namespace, runID string, sequence int64, data []byte) (string, string, error) {
	uri, err := s.WriteSnapshot(ctx, namespace, runID, sequence, data)
	if err != nil || s.noVersion {
		return uri, "", err
	}
	return uri, artifacts.ContinuationSHA256(data), nil
}

// ReadSnapshotVersion reads a snapshot and answers its SHA-256 version,
// unless noVersion is set.
func (s *memSnapshotStore) ReadSnapshotVersion(ctx context.Context, uri string) ([]byte, string, error) {
	data, err := s.ReadSnapshot(ctx, uri)
	if err != nil || s.noVersion {
		return data, "", err
	}
	return data, artifacts.ContinuationSHA256(data), nil
}

// SnapshotVersion is the SHA-256 of the stored bytes, a missing object
// matching artifacts.ErrNotFound.
func (s *memSnapshotStore) SnapshotVersion(ctx context.Context, uri string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail[uri]; err != nil {
		return "", err
	}
	data, ok := s.objects[uri]
	if !ok {
		return "", artifacts.ErrNotFound
	}
	if s.noVersion {
		return "", nil
	}
	return artifacts.ContinuationSHA256(data), nil
}

// WriteSnapshotOverlay stores an overlay at its {seq}.ovl key under the
// s3://test/ root, as the real stores name it.
func (s *memSnapshotStore) WriteSnapshotOverlay(_ context.Context, namespace, runID string, sequence int64, data []byte) (string, error) {
	key, err := artifacts.RunSnapshotOverlayKey(namespace, runID, sequence)
	if err != nil {
		return "", err
	}
	uri := "s3://test/" + key
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[uri] = bytes.Clone(data)
	return uri, nil
}

func (s *memSnapshotStore) ReadSnapshot(_ context.Context, uri string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, uri)
	if err := s.fail[uri]; err != nil {
		return nil, err
	}
	data, ok := s.objects[uri]
	if !ok {
		return nil, fmt.Errorf("mem snapshot %q: %w", uri, artifacts.ErrNotFound)
	}
	return bytes.Clone(data), nil
}

// WriteContinuation stores data create-if-absent at its content-addressed
// key, as the real stores do.
func (s *memSnapshotStore) WriteContinuation(_ context.Context, namespace, runID string, generation int64, kind string, data []byte) (string, error) {
	key, err := artifacts.RunContinuationKey(namespace, runID, generation, kind, artifacts.ContinuationSHA256(data))
	if err != nil {
		return "", err
	}
	uri := "s3://test/" + key
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.objects[uri]; ok && !bytes.Equal(existing, data) {
		return "", fmt.Errorf("mem continuation %q exists with other bytes", uri)
	}
	s.objects[uri] = bytes.Clone(data)
	return uri, nil
}

// ContinuationURI is the URI this store gives a continuation key: under the
// s3://test/ root its writes use.
func (s *memSnapshotStore) ContinuationURI(namespace, runID string, generation int64, kind, sha256hex string) (string, error) {
	key, err := artifacts.RunContinuationKey(namespace, runID, generation, kind, sha256hex)
	if err != nil {
		return "", err
	}
	return "s3://test/" + key, nil
}

// ReadContinuationRange reads a range of a stored object, recorded as a read.
func (s *memSnapshotStore) ReadContinuationRange(_ context.Context, uri string, wantSize, offset, length int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, uri)
	if err := s.fail[uri]; err != nil {
		return nil, err
	}
	data, ok := s.objects[uri]
	if !ok {
		return nil, fmt.Errorf("mem continuation %q: %w", uri, artifacts.ErrNotFound)
	}
	if int64(len(data)) != wantSize {
		return nil, fmt.Errorf("mem continuation %q is %d bytes, want %d: %w", uri, len(data), wantSize, artifacts.ErrContinuationSize)
	}
	if offset < 0 || length < 0 || offset+length > int64(len(data)) {
		return nil, fmt.Errorf("mem continuation %q: range %d+%d outside %d bytes", uri, offset, length, len(data))
	}
	return bytes.Clone(data[offset : offset+length]), nil
}

func (s *memSnapshotStore) put(uri string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[uri] = bytes.Clone(data)
}

func (s *memSnapshotStore) get(uri string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[uri]
	return data, ok
}

func (s *memSnapshotStore) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reads)
}
