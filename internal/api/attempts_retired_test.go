package api_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// retirementProbe is the run archive with its retirement-record read counted
// and, where a case says so, failed. The failure is a fault the store cannot
// produce on demand (an unreadable record that is not a missing one); every
// other answer is the real local archive's.
type retirementProbe struct {
	*engine.RunArchiver
	fail  error
	reads atomic.Int32
}

func (p *retirementProbe) CleanupState(ctx context.Context, runID string) (artifacts.RunCleanupState, error) {
	p.reads.Add(1)
	if p.fail != nil {
		return artifacts.RunCleanupState{}, p.fail
	}
	return p.RunArchiver.CleanupState(ctx, runID)
}

// TestListTaskAttempts_ReclaimedOnlyWhereTheRunWasRetired: a timeline with no
// record reads RECLAIMED only when the run was retired: its retirement record
// is in the store, or the cluster no longer holds its execution, which cleanup
// removes before it reclaims the records and writes that record last. A record
// is written when an attempt ends, so a task whose Orker was lost after it
// reported a start has none either, and that is NO_RECORD. Retirement is asked
// only for a finished run whose answer lacks a record, the cluster only when
// the store has no retirement record, and an answer that cannot be read fails
// the read rather than blame an Orker.
func TestListTaskAttempts_ReclaimedOnlyWhereTheRunWasRetired(t *testing.T) {
	const runID, taskID = "ork-retired", "report"
	reported := func(status orkstackv1.Status) *orkstackv1.Run {
		run := retriedRun(runID, taskID, 1)
		run.Status = status
		run.TaskRuns[0].Status = status
		run.TaskRuns[0].ScheduledAt = run.GetStartedAt()
		run.TaskRuns[0].StartedAt = run.GetStartedAt()
		return run
	}
	for _, tc := range []struct {
		name       string
		run        *orkstackv1.Run
		recorded   bool  // the task's record is in the store
		retired    bool  // the run's retirement record is in the store
		gone       bool  // the cluster no longer holds the run's execution
		fail       error // the retirement read fails
		clusterErr error // the cluster cannot be read
		want       orkstackv1.TimingReason
		wantCode   connect.Code
		wantReads  int32
		wantAsks   int // the cluster was asked for the run's start
	}{
		{name: "retired", run: reported(orkstackv1.Status_STATUS_SUCCEEDED), retired: true, gone: true,
			want: orkstackv1.TimingReason_TIMING_REASON_RECLAIMED, wantReads: 1},
		{name: "retired, its retirement record not written yet", run: reported(orkstackv1.Status_STATUS_SUCCEEDED), gone: true,
			want: orkstackv1.TimingReason_TIMING_REASON_RECLAIMED, wantReads: 1, wantAsks: 1},
		{name: "not retired: its Orker was lost", run: reported(orkstackv1.Status_STATUS_FAILED),
			want: orkstackv1.TimingReason_TIMING_REASON_NO_RECORD, wantReads: 1, wantAsks: 1},
		{name: "the retirement record cannot be read", run: reported(orkstackv1.Status_STATUS_SUCCEEDED),
			fail: errors.New("store unavailable"), wantCode: connect.CodeUnavailable, wantReads: 1},
		{name: "the cluster cannot be read", run: reported(orkstackv1.Status_STATUS_SUCCEEDED),
			clusterErr: errors.New("frontend unavailable"), wantCode: connect.CodeUnavailable, wantReads: 1},
		{name: "the cluster holds a start it cannot open: not retired", run: reported(orkstackv1.Status_STATUS_SUCCEEDED),
			clusterErr: fmt.Errorf("decode the start: %w", engine.ErrRunRecordUndecodable),
			want:       orkstackv1.TimingReason_TIMING_REASON_NO_RECORD, wantReads: 1},
		{name: "the cluster holds a start sealed with no key: not retired", run: reported(orkstackv1.Status_STATUS_SUCCEEDED),
			clusterErr: fmt.Errorf("open the start: %w", payloadcrypt.ErrKeyless),
			want:       orkstackv1.TimingReason_TIMING_REASON_NO_RECORD, wantReads: 1},
		{name: "a run still going is never read for it", run: reported(orkstackv1.Status_STATUS_RUNNING),
			wantReads: 0},
		{name: "a run with every record is never read for it", run: reported(orkstackv1.Status_STATUS_SUCCEEDED),
			recorded: true, retired: true, gone: true, wantReads: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := artifacts.NewLocalRunArchive(t.TempDir())
			must.OKf(t, err, "NewLocalRunArchive")
			t.Cleanup(func() { _ = store.Close() })
			if tc.retired {
				must.OK(t, store.MarkArtifactsCleaned(context.Background(), runID, time.Now()))
			}
			probe := &retirementProbe{RunArchiver: engine.NewRunArchiver(store), fail: tc.fail}
			f := newAttemptFixtureWith(t, tc.run, func(cfg *api.Config) { cfg.Archive = probe })
			if tc.recorded {
				f.write(t, attemptRecord(runID, taskID, 1, orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED))
			}
			// The run itself is still answered (from the archive, once the
			// cluster has let it go); only its start event says where it is.
			f.reader.startless = map[string]bool{runID: tc.gone}
			f.reader.startErr = tc.clusterErr
			attempts, err := f.list(t, &orkstackv1.ListTaskAttemptsRequest{RunId: runID, TaskId: taskID})
			if got := probe.reads.Load(); got != tc.wantReads {
				t.Errorf("the retirement record was read %d times, want %d", got, tc.wantReads)
			}
			if tc.clusterErr == nil {
				if got := f.reader.runStartCount; got != tc.wantAsks {
					t.Errorf("the cluster was asked %d times, want %d", got, tc.wantAsks)
				}
			}
			if tc.wantCode != 0 {
				if connect.CodeOf(err) != tc.wantCode {
					t.Fatalf("err = %v, want %v", err, tc.wantCode)
				}
				return
			}
			must.OK(t, err)
			if tc.want == 0 {
				return
			}
			if len(attempts) != 1 {
				t.Fatalf("attempts = %v, want one", attempts)
			}
			if got := attempts[0].GetTiming().GetPhasesReason(); got != tc.want {
				t.Errorf("phases reason = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestListTaskAttempts_NoArchiveIsNotRetired: an engine with no run archive
// (a nil one wired through the seam) has no retirement record to read, and a
// finished run's missing record reads NO_RECORD, never an error.
func TestListTaskAttempts_NoArchiveIsNotRetired(t *testing.T) {
	const runID, taskID = "ork-noarchive", "report"
	run := retriedRun(runID, taskID, 1)
	run.TaskRuns[0].StartedAt = run.GetStartedAt()
	var archive *engine.RunArchiver
	f := newAttemptFixtureWith(t, run, func(cfg *api.Config) { cfg.Archive = archive })
	attempts, err := f.list(t, &orkstackv1.ListTaskAttemptsRequest{RunId: runID, TaskId: taskID})
	must.OK(t, err)
	if len(attempts) != 1 || attempts[0].GetTiming().GetPhasesReason() != orkstackv1.TimingReason_TIMING_REASON_NO_RECORD {
		t.Fatalf("attempts = %v, want one NO_RECORD row", attempts)
	}
}
