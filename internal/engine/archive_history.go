package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/api/workflowservice/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// A run's own terminal publish archives it. A run that was terminated from
// outside runs no code at its end, and one whose ending object storage refused
// publishes no such event or cannot complete it, so nothing has archived
// either when it closes. archive.Sweeper finds them from the cluster's index
// of finished executions, and HistoryArchiver writes their archives: the same
// body from the same record, since a finished execution's history is complete
// and never changes.

// RunRecordIncompleteCode is the run's Error.code when its archive could not
// recover the record of its tasks and the run has no error of its own to say
// so beside.
const RunRecordIncompleteCode = "RUN_RECORD_INCOMPLETE"

// What a run's error says when its archive could not recover the record of its
// tasks. Each reaches a client, in run vocabulary.
const (
	recordLostSentence = "the record of this run's tasks was lost from object storage before the run was " +
		"archived, so its tasks are not shown"
	recordStaleSentence = "the newest record of this run's tasks was lost from object storage before the run " +
		"was archived, so its tasks are shown as of an earlier event"
	recordSetAsideSentence = "the record of this run's tasks was lost from object storage with the archive of its " +
		"earlier ending, so its tasks are not shown"
	recordNeverSentence = "no record of this run's tasks was ever written to object storage, so its tasks are not shown"
)

// EachFinishedRun hands visit every run the cluster holds that finished before
// closedBefore, page by page, until visit fails or the index ends. It lists a
// chain's last execution only: an execution that continued as new did not end
// the run. A listing is never read as proof of anything but that the run may
// need looking at.
func (r *TemporalRunReader) EachFinishedRun(
	ctx context.Context,
	closedBefore time.Time,
	pageSize int,
	visit func(runID string, closedAt time.Time) error,
) error {
	query := fmt.Sprintf("WorkflowType = %q AND ExecutionStatus IN (%s) AND CloseTime < %q",
		RunWorkflowType, quotedExecutionStatuses(terminalExecutionStatuses), statsTime(closedBefore))
	var token []byte
	for {
		response, err := r.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			PageSize:      int32(pageSize),
			NextPageToken: token,
		})
		if err != nil {
			return fmt.Errorf("engine: list finished runs: %w", err)
		}
		for _, execution := range response.GetExecutions() {
			if err := visit(execution.GetExecution().GetWorkflowId(), execution.GetCloseTime().AsTime()); err != nil {
				return err
			}
		}
		if token = response.GetNextPageToken(); len(token) == 0 {
			return nil
		}
	}
}

// errRunNotFinished is a run read for its archive that goes on.
var errRunNotFinished = errors.New("its history holds no close: it has not finished")

// readForArchive reads a finished run the way its archive holds it: the run
// GetRun would answer and the events EventsForArchive would, from one walk,
// with what cannot be recovered stated instead of failing the read. A failure
// that may heal is an error and nothing is decided from it.
// lastResort settles a force cancel nobody can verify now instead.
func (r *TemporalRunReader) readForArchive(ctx context.Context, runID string, lastResort bool) (*orkstackv1.Run, ArchiveRead, error) {
	return r.readForArchiveAt(ctx, runID, lastResort, false)
}

// readForArchiveAt is readForArchive; withoutKey reads a run whose key no
// engine holds from what is plaintext, at its final pass (ArchiveWithoutKey).
func (r *TemporalRunReader) readForArchiveAt(ctx context.Context, runID string, lastResort, withoutKey bool) (*orkstackv1.Run, ArchiveRead, error) {
	st := newScanState(true)
	st.forArchive, st.lastResort, st.withoutKey = true, lastResort, withoutKey
	projection, err := r.scanWith(ctx, runID, false, 0, false, nil, st)
	if err != nil {
		return nil, ArchiveRead{}, err
	}
	if !st.closed {
		return nil, ArchiveRead{}, fmt.Errorf("engine: archive run %s: %w", runID, errRunNotFinished)
	}
	return projection.run, ArchiveRead{Events: projection.events, Gaps: st.gaps, Losses: st.losses, Ending: st.ending, CanceledBy: projection.canceledBy, Scope: st.scope, AsBase: st.readAsBase}, nil
}

// loadRecordForArchive loads the newest record of the run's tasks it can read,
// at the run's close: the one its last publish named, else the one before it,
// the bounded fallback a live read makes. A record that is gone or does not
// decode can never come back, so the archive states the loss; a read that may
// heal fails the walk, because the archive is immutable and an outage's hole
// written into it would stay.
func (r *TemporalRunReader) loadRecordForArchive(ctx context.Context, runID string, st *scanState) error {
	projection := st.projection
	if projection.snapshotURI == "" {
		if st.carryRefused {
			st.lose(recordLostSentence)
			return nil
		}
		st.lose(recordNeverSentence)
		return nil
	}
	var lost []string
	for i, uri := range []string{projection.snapshotURI, projection.priorSnapshotURI} {
		if uri == "" {
			continue
		}
		run, err := r.readSnapshotAt(ctx, runID, uri, projection)
		if err == nil {
			projection.run = mergeRunSnapshot(projection.run, run)
			projection.snapshotLoaded = true
			if i > 0 {
				st.lose(recordStaleSentence)
				for _, cause := range lost {
					r.observeSnapshotDegraded(ctx, cause, SnapshotPathArchive)
				}
			}
			return nil
		}
		if !snapshotLost(err) {
			return err
		}
		if cause, ok := SnapshotLossCause(err); ok {
			seen := false
			for _, had := range lost {
				seen = seen || had == cause
			}
			if !seen {
				lost = append(lost, cause)
			}
		}
		slog.Warn("archiving a run from its history: a record of its tasks cannot be recovered",
			"run_id", runID, "uri", uri, "error", err)
	}
	st.lose(recordLostSentence)
	for _, cause := range lost {
		r.observeSnapshotDegraded(ctx, cause, SnapshotPathArchive)
	}
	return nil
}

// snapshotLost reports a snapshot read whose failure retrying cannot heal: the
// object is gone, or it was read and did not verify or decode.
func snapshotLost(err error) bool {
	if errors.Is(err, errSnapshotStoreFailed) {
		return false
	}
	return errors.Is(err, artifacts.ErrNotFound) || errors.Is(err, ErrSnapshotUndecodable) ||
		errors.Is(err, ErrContinuationObjectInvalid) || errors.Is(err, ErrSnapshotOverlayInvalid)
}

// settleRunForArchive finishes the run's close for its archive, after closeRun.
// closeRun trusts a run that announced its own end to carry its outcome in the
// record it loaded, which here may be an older one or none: the outcome is then
// the terminal event's, or the close's. What was lost goes on the run's error.
func settleRunForArchive(projection *runProjection, st *scanState, status orkstackv1.Status, cause *orkstackv1.Error) {
	run := projection.run
	if !isTerminal(run.GetStatus()) {
		run.Status = status
		if isTerminal(projection.lastRunStatus) {
			run.Status = projection.lastRunStatus
		}
		if run.GetError() == nil {
			run.Error = cause
		}
	}
	if st.carryLoss != "" {
		if st.recordLoss == "" {
			st.recordLoss = st.carryLoss
		} else {
			st.recordLoss += "; " + st.carryLoss
		}
	}
	if st.recordLoss == "" {
		return
	}
	if run.GetError() == nil {
		run.Error = &orkstackv1.Error{
			Code:     RunRecordIncompleteCode,
			Message:  st.recordLoss,
			Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR,
		}
		return
	}
	if run.Error.Details != "" {
		run.Error.Details += "; " + st.recordLoss
		return
	}
	run.Error.Details = st.recordLoss
}

// EndingNotifier queues a run's ending that the run did not publish itself
// to its webhooks, each delivery under an id stable across sweeps
// (webhooks.EndingDeliveryID), so each is sent once however often it is
// queued. The API's webhook notifier is one.
type EndingNotifier interface {
	// QueueEnding queues the ending's deliveries now, and answers those it
	// could not queue, recording none; an error says the subscriptions could
	// not be read.
	QueueEnding(ctx context.Context, event *orkstackv1.Event, run *orkstackv1.Run) (EndingNotQueued, error)
	// CountEndingUnread counts, on the not-queued metric, an ending whose
	// subscriptions could not be read at the archive's last chance.
	CountEndingUnread(ctx context.Context, namespace string)
}

// EndingNotQueued is the deliveries of an ending that could not be queued.
type EndingNotQueued interface {
	// Webhooks names the subscriptions, by id.
	Webhooks() []string
	// Permanent reports that every refusal is one a later pass would meet
	// again (a delivery body too large to store), so waiting for the last
	// chance would only keep the run unarchived.
	Permanent() bool
	// Record writes each one's not-queued record and counts it.
	Record(ctx context.Context)
}

// HistoryArchiver writes a finished run's archive from its Temporal history.
type HistoryArchiver struct {
	reader  *TemporalRunReader
	archive *RunArchiver
	// endings queues the endings of runs that published none, nil for none.
	endings EndingNotifier
	// backfill writes the audit records a force-canceled run's lacks.
	backfill func(ctx context.Context, namespace, runID string) error
}

// WithForceCancelBackfill has the audit records of a force cancel that could not
// write them written as its run is archived: before, so a run whose records
// the store refuses is left to the next pass, unless there will be none.
func (h *HistoryArchiver) WithForceCancelBackfill(backfill func(ctx context.Context, namespace, runID string) error) *HistoryArchiver {
	h.backfill = backfill
	return h
}

// WithEndingNotifier has the ending of a run that closed failed with none of
// its own queued to its webhooks before the run is archived.
func (h *HistoryArchiver) WithEndingNotifier(endings EndingNotifier) *HistoryArchiver {
	h.endings = endings
	return h
}

// NewHistoryArchiver builds a writer over the reader and the deployment's
// archive.
func NewHistoryArchiver(reader *TemporalRunReader, archive *RunArchiver) *HistoryArchiver {
	return &HistoryArchiver{reader: reader, archive: archive}
}

// ArchiveFromHistory archives one finished run. A run the cluster no longer
// holds is an error matching artifacts.ErrNotFound. Like every archive write it
// is safe to repeat and safe beside a second writer (RunArchiver.Archive).
func (h *HistoryArchiver) ArchiveFromHistory(ctx context.Context, runID string) error {
	_, err := h.archiveFromHistory(ctx, runID, false, false)
	return err
}

// ArchiveLastResort archives one finished run whether or not a force cancel's
// record in its close can be verified now: one that cannot is archived
// CANCELED RUN_FORCE_CANCEL_UNVERIFIED, naming nobody, which unverified
// reports. The cluster is about to delete the run, so no later read can.
func (h *HistoryArchiver) ArchiveLastResort(ctx context.Context, runID string) (unverified bool, err error) {
	return h.archiveFromHistory(ctx, runID, true, false)
}

func (h *HistoryArchiver) archiveFromHistory(ctx context.Context, runID string, lastResort, withoutKey bool) (bool, error) {
	run, read, err := h.reader.readForArchiveAt(ctx, runID, lastResort, withoutKey)
	if err != nil {
		return false, err
	}
	applyCanceledBy(run, read.CanceledBy)
	unverified := run.GetError().GetCode() == RunForceCancelUnverifiedCode
	if err := h.backfilled(ctx, run, lastResort); err != nil {
		return false, err
	}
	unread, err := h.queueEnding(ctx, run, &read, lastResort)
	if err != nil {
		return false, err
	}
	if read.AsBase {
		// No scope is known for an ending of its own: its base's body, which
		// the archive holds, stays, and says how the base ended (FR-1).
		slog.ErrorContext(ctx, "archive: a run reset under a plan key the engine cannot read is archived as its base ended; its own ending is in its history alone",
			"run_id", runID, "scope", read.Scope, "code", run.GetError().GetCode())
	}
	if err := h.archive.ArchiveRead(ctx, run, read); err != nil {
		return unverified, err
	}
	// Counted once, with the archive that states it: a pass whose archive
	// could not be written is asked again and would count it again.
	if unread {
		h.endings.CountEndingUnread(ctx, artifacts.ResolveNamespace(run.GetNamespace()))
	}
	return unverified, nil
}

// queueEnding queues to its webhooks the ending of a run that closed failed
// with none of its own, before the run is archived: once archived, the sweep
// never reads it again. A sweep that cannot queue them all archives nothing,
// and the next pass queues them again, each under its one id. At the last
// chance the run is archived all the same, and each delivery that could not
// be queued is recorded, counted and stated in the archive body.
func (h *HistoryArchiver) queueEnding(ctx context.Context, run *orkstackv1.Run, read *ArchiveRead, lastResort bool) (unread bool, err error) {
	if h.endings == nil || read.Ending == nil || read.AsBase {
		return false, nil
	}
	refused, err := h.endings.QueueEnding(ctx, read.Ending, run)
	var hooks []string
	if refused != nil {
		hooks = refused.Webhooks()
	}
	if err == nil && len(hooks) == 0 {
		return false, nil
	}
	// A refusal every pass would meet again is final now: waiting for the
	// last chance would keep the run unarchived for nothing.
	final := err == nil && refused != nil && refused.Permanent()
	if !lastResort && !final {
		if err != nil {
			return false, fmt.Errorf("engine: archive run %s: %w: %w", run.GetId(), ErrEndingNotQueued, err)
		}
		return false, fmt.Errorf("engine: archive run %s: %w: webhooks %s", run.GetId(), ErrEndingNotQueued, strings.Join(hooks, ", "))
	}
	if err != nil {
		slog.ErrorContext(ctx, "archive: a run's ending is archived without its webhooks: their subscriptions could not be read at the last chance",
			"run_id", run.GetId(), "error", err)
		read.Losses = append(read.Losses, endingUnreadSentence)
		return true, nil
	}
	for _, hook := range hooks {
		read.Losses = append(read.Losses, fmt.Sprintf(endingNotQueuedSentence, hook))
	}
	refused.Record(ctx) // create-only: a repeat pass writes and counts nothing
	return false, nil
}

// ErrEndingNotQueued is an archive refused because the ending a run did not
// publish itself could not be queued to its webhooks: their subscriptions
// could not be read, or a delivery could not be started. A later pass
// tries again; the last chance archives the run all the same.
var ErrEndingNotQueued = errors.New("its ending could not be queued to its webhooks")

// What an archive states of an ending it could not queue to its webhooks.
const (
	endingNotQueuedSentence = "this run's ending could not be queued to webhook %s before the run was archived"
	endingUnreadSentence    = "this run's ending could not be queued to its webhooks before the run was archived: " +
		"their subscriptions could not be read"
)

// backfilled writes the audit records a force-canceled run lacks.
func (h *HistoryArchiver) backfilled(ctx context.Context, run *orkstackv1.Run, lastResort bool) error {
	if h.backfill == nil || run.GetError().GetCode() != RunForceCanceledCode {
		return nil
	}
	err := h.backfill(ctx, artifacts.ResolveNamespace(run.GetNamespace()), run.GetId())
	if err != nil && !lastResort {
		return fmt.Errorf("engine: archive run %s: %w", run.GetId(), err)
	}
	if err != nil {
		slog.ErrorContext(ctx, "force cancel: audit records could not be written before the cluster deletes the run", "run_id", run.GetId(), "error", err)
	}
	return nil
}
