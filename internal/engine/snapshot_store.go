package engine

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/onceper"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// ActivityWriteSnapshot is the registered name of the local activity that
// moves a complete run snapshot out of Temporal history.
const ActivityWriteSnapshot = "WriteSnapshot"

// SnapshotStore persists immutable run snapshots and retrieves them by URI.
// It is the engine's seam over artifacts.RunSnapshotStore: production wiring
// passes artifacts.NewRunSnapshotStore's store, which files every snapshot as
// a platform record under the metadata/snapshots prefix — beside commits,
// logs and run bodies, and deliberately outside the workload artifact
// namespace — so run-scoped cleanup can reclaim it by prefix.
type SnapshotStore interface {
	WriteSnapshot(ctx context.Context, namespace, runID string, sequence int64, data []byte) (string, error)
	// WriteSnapshotOverlay stores a snapshot overlay at {seq}.ovl
	// (artifacts.RunSnapshotStore), for a run that writes overlays
	// (snapshot_overlay.go).
	WriteSnapshotOverlay(ctx context.Context, namespace, runID string, sequence int64, data []byte) (string, error)
	ReadSnapshot(ctx context.Context, uri string) ([]byte, error)
	// WriteSnapshotVersion is WriteSnapshot answering the version of the
	// object it wrote (PutObject's ETag on S3, the SHA-256 locally): the
	// snapshot store's hand-over to the base cache (E157-2). Every
	// interposing store must implement all three versioned methods so a
	// promoted method cannot bypass its refusal or hook.
	WriteSnapshotVersion(ctx context.Context, namespace, runID string, sequence int64, data []byte) (uri, version string, err error)
	// ReadSnapshotVersion is ReadSnapshot answering the version the store's
	// read gave the bytes, so a cache filled by a read carries it.
	ReadSnapshotVersion(ctx context.Context, uri string) (data []byte, version string, err error)
	// SnapshotVersion answers the version of the snapshot at uri: the
	// writer checks a cached base against it before each overlay.
	SnapshotVersion(ctx context.Context, uri string) (string, error)
	// WriteContinuation and ReadContinuationRange are a run's continuation
	// objects (artifacts.RunSnapshotStore): written create-if-absent under a
	// content-addressed key at a switch, and read in ranges by the next
	// generation's bootstrap.
	WriteContinuation(ctx context.Context, namespace, runID string, generation int64, kind string, data []byte) (string, error)
	ReadContinuationRange(ctx context.Context, uri string, wantSize, offset, length int64) ([]byte, error)
	// ContinuationURI resolves the URI of the continuation object at a key
	// without touching the backend (artifacts.RunSnapshotStore): how a read
	// of a run's definition, known by its run id and digest only, finds it.
	ContinuationURI(namespace, runID string, generation int64, kind, sha256hex string) (string, error)
}

// compile-time checks: the artifacts platform-record stores are what
// production hands to this seam.
var (
	_ SnapshotStore = (*artifacts.LocalRunSnapshotStore)(nil)
	_ SnapshotStore = (*artifacts.S3RunSnapshotStore)(nil)
)

// SnapshotActivities owns the local activities that durably externalize a
// run's snapshots and its continuation objects. Each result is a URI or an
// object reference, so its local-activity marker stays small — except a
// bootstrap read's, whose chunk is the one bounded copy of saved state
// AGENTS.md §2.2 allows into history.
//
// beforeContinuationWrite and beforeContinuationRead are TEST-ONLY hooks of
// this one instance (WithContinuationHooksForTest), so two in-process
// replicas in one test never share them; never set in production.
type SnapshotActivities struct {
	store    SnapshotStore
	observer ContinuationObserver
	// bases is the full snapshots overlays are written against
	// (WriteSnapshotOrOverlay): the process's shared cache once cmd/ork
	// wires one (WithBaseCache), a private one until then.
	bases *SnapshotBaseCache

	// chains completes a root's chain record at a switch
	// (WithChainCompleter); nil completes none.
	chains ChainCompleter

	// endings is the run archive's endings, nil for none.
	endings                 ArchivedEndings
	beforeContinuationWrite func(ctx context.Context, kind string) error
	beforeContinuationRead  func(ctx context.Context, offset int64) error

	// snapshotObserver receives degraded writes and base-check failures;
	// nil records nothing. checkLog is the once-per-run limiter of the
	// base-check warning.
	snapshotObserver SnapshotObserver
	checkLogOnce     sync.Once
	checkLog         *onceper.Limiter
}

// NewSnapshotActivities returns snapshot activities backed by store.
func NewSnapshotActivities(store SnapshotStore) *SnapshotActivities {
	return &SnapshotActivities{store: store, bases: NewSnapshotBaseCache()}
}

// ArchivedEndings reads the archived endings of a run (RunArchiver).
type ArchivedEndings interface {
	RunEndings(ctx context.Context, runID string) (artifacts.RunEndings, error)
	LoadEnding(ctx context.Context, runID string, scope uint64) ([]byte, error)
}

// WithArchivedEndings has a reset run whose base left no terminal snapshot
// end from its base's archived ending (WriteResumeEnding).
func (a *SnapshotActivities) WithArchivedEndings(endings ArchivedEndings) *SnapshotActivities {
	a.endings = endings
	return a
}

// WithBaseCache shares cache, the process's one base cache, with the readers
// that resolve the overlays these activities write (docs/DEPLOY.md §5).
func (a *SnapshotActivities) WithBaseCache(cache *SnapshotBaseCache) *SnapshotActivities {
	a.bases = cache
	return a
}

// WriteSnapshot serializes and stores a complete run snapshot. The rows it
// encodes are the workflow's live ones, lent for the encode only (rows_loan.go);
// the run's namespace and id are the Run's own fields, never written after
// s.snapshot() builds it, and are read outside the loan.
func (a *SnapshotActivities) WriteSnapshot(
	ctx context.Context,
	run *orkstackv1.Run,
	sequence int64,
	chainAdmission string,
) (string, error) {
	if run == nil {
		return "", fmt.Errorf("engine: write snapshot: run is required")
	}
	namespace, runID := run.GetNamespace(), run.GetId()
	data, err := readLent(run, sequence, func() ([]byte, error) {
		deterministic := run
		if len(run.GetReadLosses()) > 0 {
			deterministic = proto.Clone(run).(*orkstackv1.Run)
			deterministic.ReadLosses = nil
		}
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(deterministic)
		if err != nil {
			return nil, fmt.Errorf("engine: marshal snapshot for run %s: %w", runID, err)
		}
		return data, nil
	})
	if err != nil {
		return "", err
	}
	uri, err := a.store.WriteSnapshot(ctx, namespace, runID, sequence, data)
	if refused := savedStateTooLarge("state", err); refused != nil {
		return "", refused
	}
	if err != nil {
		return "", fmt.Errorf("engine: persist snapshot for run %s: %w", runID, err)
	}
	a.completeChain(ctx, run, chainAdmission)
	return uri, nil
}

// ChainCompleter writes a root run's chain record where it is absent
// (identity.CompleteRootChain): an error says why it was not written.
type ChainCompleter func(ctx context.Context, namespace, runID, admissionSHA256 string) error

// WithChainCompleter has a switch's checkpoint write, and the snapshot of a
// root run's first event, complete the run's chain record too, for a root
// run that is admitted.
func (a *SnapshotActivities) WithChainCompleter(c ChainCompleter) *SnapshotActivities {
	a.chains = c
	return a
}
