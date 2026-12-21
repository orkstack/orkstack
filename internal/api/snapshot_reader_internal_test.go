package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// snapshotLossReader is a reader whose GetRun answers one snapshot-loss
// fault; snapshotLossArchive is an archive whose LoadRun answers one.
type snapshotLossReader struct {
	engine.RunReader
	run *orkstackv1.Run
	err error
}

func (r snapshotLossReader) GetRun(context.Context, string) (*orkstackv1.Run, error) {
	return r.run, r.err
}

type snapshotLossArchive struct {
	RunArchive
	run *orkstackv1.Run
	err error
}

func (a snapshotLossArchive) LoadRun(context.Context, string) (*orkstackv1.Run, error) {
	return a.run, a.err
}

type snapshotCounter struct {
	mu      sync.Mutex
	causes  map[string]int
	checks  map[string]int
	suppres map[string]int
}

func newSnapshotCounter() *snapshotCounter {
	return &snapshotCounter{causes: map[string]int{}, checks: map[string]int{}, suppres: map[string]int{}}
}

func (c *snapshotCounter) ObserveSnapshotDegraded(_ context.Context, cause, path string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.causes[cause+"|"+path]++
}

func (c *snapshotCounter) ObserveSnapshotBaseCheckFailed(_ context.Context, verdict string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checks[verdict]++
}

func (c *snapshotCounter) ObserveLogSuppressed(_ context.Context, site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.suppres[site]++
}

func (c *snapshotCounter) degraded() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]int{}
	for k, v := range c.causes {
		out[k] = v
	}
	return out
}

// TestRunReader_AClosedRunsStateUnreadable: a closed run tries the archive
// first for every snapshot loss (missing, undecodable, overlay object lost;
// a changed base is a SnapshotLossCause too); with no archive the missing
// state is Unavailable and the others Internal RUN_STATE_UNREADABLE, each
// counted once path closed. Archived runs whose snapshot was reclaimed count
// nothing; a failed archive read is counted and redacted.
func TestRunReader_AClosedRunsStateUnreadable(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-closed"
	archivedRun := &orkstackv1.Run{Id: runID, Namespace: "default", Status: orkstackv1.Status_STATUS_SUCCEEDED}
	missing := fmt.Errorf("engine: run %s: %w", runID, engine.ErrClosedRunStateMissing)
	undecodable := fmt.Errorf("engine: run %s: read snapshot: %w", runID, engine.ErrSnapshotUndecodable)
	overlayLost := fmt.Errorf("engine: run %s: %w: %w", runID, engine.ErrSnapshotOverlayInvalid, engine.ErrSnapshotObjectLost)

	for _, tc := range []struct {
		name      string
		readerErr error
		archive   *snapshotLossArchive
		wantRun   bool
		wantCode  connect.Code
		wantText  string
		wantCause string
	}{
		{
			name: "archived, snapshot reclaimed", readerErr: missing,
			archive: &snapshotLossArchive{run: archivedRun}, wantRun: true,
		},
		{
			name: "missing with no archive", readerErr: missing,
			archive: &snapshotLossArchive{err: artifacts.ErrNotFound}, wantCode: connect.CodeUnavailable,
			wantText: "this run has ended and its record is not archived yet; try again", wantCause: "missing|closed",
		},
		{
			name: "undecodable, archived", readerErr: undecodable,
			archive: &snapshotLossArchive{run: archivedRun}, wantRun: true,
		},
		{
			name: "undecodable with no archive", readerErr: undecodable,
			archive: &snapshotLossArchive{err: artifacts.ErrNotFound}, wantCode: connect.CodeInternal,
			wantText: "RUN_STATE_UNREADABLE: ", wantCause: "undecodable|closed",
		},
		{
			name: "an overlay object lost, archived", readerErr: overlayLost,
			archive: &snapshotLossArchive{run: archivedRun}, wantRun: true,
		},
		{
			name: "an overlay object lost with no archive", readerErr: overlayLost,
			archive: &snapshotLossArchive{err: artifacts.ErrNotFound}, wantCode: connect.CodeInternal,
			wantText: "RUN_STATE_UNREADABLE: ", wantCause: "overlay_missing|closed",
		},
		{
			name: "archive read fails", readerErr: missing,
			archive:  &snapshotLossArchive{err: fmt.Errorf("read archive of %s: %w", leakStoreURL, s3Status(http.StatusServiceUnavailable))},
			wantCode: connect.CodeInternal, wantText: `run "ork-closed" could not be read from the archive; try again`,
			wantCause: "missing|closed",
		},
		{
			name: "archive read refused", readerErr: missing,
			archive:  &snapshotLossArchive{err: fmt.Errorf("read archive of %s: %w", leakStoreURL, s3Status(http.StatusForbidden))},
			wantCode: connect.CodeInternal, wantText: `run "ork-closed" could not be read from the archive; try again`,
			wantCause: "missing|closed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counter := newSnapshotCounter()
			svc := quietService(Config{
				Reader:           snapshotLossReader{err: tc.readerErr},
				Archive:          tc.archive,
				SnapshotObserver: counter,
			})
			run, err := svc.LookupRun(ctx, runID)
			if tc.wantRun {
				if err != nil {
					t.Fatalf("LookupRun = %v, want the archive's run", err)
				}
				if run.GetId() != archivedRun.GetId() {
					t.Fatalf("run = %v, want %v", run, archivedRun)
				}
				if got := counter.degraded(); len(got) != 0 {
					t.Fatalf("archived run counted losses %v, want none", got)
				}
				return
			}
			if err == nil {
				t.Fatalf("LookupRun = %v, want %v", run, tc.wantCode)
			}
			assertRedacted(t, err, tc.wantCode, tc.wantText)
			got := counter.degraded()
			if got[tc.wantCause] != 1 || len(got) != 1 {
				t.Fatalf("degraded observations = %v, want one %s", got, tc.wantCause)
			}
		})
	}
}

// TestRunReader_APriorSnapshotStoreErrorFailsTheRead: a transient snapshot
// read error fails the read (Unavailable for a wait, Internal with its code
// for a refused store); integrity failures are Internal; none is a degraded
// answer or counted as a loss.
func TestRunReader_APriorSnapshotStoreErrorFailsTheRead(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-prior-error"
	for _, tc := range []struct {
		name     string
		err      error
		wantCode connect.Code
		wantText []string
	}{
		{
			name: "a 503 from the store", err: fmt.Errorf("read snapshot %s: %w", leakStoreURL, s3Status(http.StatusServiceUnavailable)),
			wantCode: connect.CodeUnavailable, wantText: []string{`run "ork-prior-error" could not be read; try again`},
		},
		{
			name: "an AccessDenied from the store", err: fmt.Errorf("read snapshot %s: %w", leakStoreURL, s3Status(http.StatusForbidden)),
			wantCode: connect.CodeInternal, wantText: []string{"STORE_REFUSED: ", `run "ork-prior-error" could not be read; try again`},
		},
		{
			name: "a deadline", err: fmt.Errorf("read snapshot: %w", context.DeadlineExceeded),
			wantCode: connect.CodeUnavailable, wantText: []string{`run "ork-prior-error" could not be read; try again`},
		},
		{
			name: "a continuation object that failed verification", err: fmt.Errorf("read: %w", engine.ErrContinuationObjectInvalid),
			wantCode: connect.CodeInternal, wantText: []string{"RUN_STATE_UNREADABLE: "},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counter := newSnapshotCounter()
			svc := quietService(Config{
				Reader:           snapshotLossReader{err: tc.err},
				SnapshotObserver: counter,
			})
			_, err := svc.LookupRun(ctx, runID)
			assertRedacted(t, err, tc.wantCode, tc.wantText...)
			if got := counter.degraded(); len(got) != 0 {
				t.Fatalf("a failed read counted losses %v, want none", got)
			}
		})
	}
}

// errors.Is still matches the closed-run sentinel and artifacts.ErrNotFound.
func TestErrClosedRunStateMissing_MatchesNotFound(t *testing.T) {
	if !errors.Is(engine.ErrClosedRunStateMissing, artifacts.ErrNotFound) {
		t.Fatal("ErrClosedRunStateMissing does not match artifacts.ErrNotFound")
	}
}
