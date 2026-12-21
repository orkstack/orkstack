package api

import (
	"context"
	"fmt"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/onceper"
)

// The await doors' rows-unreadable bookkeeping: the per-key throttle of the
// refusal log and of repeat tellings, the metric labels, and the pace keys.
const (
	awaitThrottleEntries = 4096
	awaitThrottleTTL     = 10 * time.Minute

	// The sites ork.engine.log_suppressed carries for the await doors'
	// throttles.
	logSiteAwaitRowsUnreadable = "await_rows_unreadable"
	logSiteAwaitRowsTelling    = "await_rows_telling"

	// The await metric's door and record labels.
	awaitDoorAPI      = "api"
	awaitDoorCallback = "callback"
	recordFound       = "found"
	recordNone        = "none"
	recordUnread      = "unread"
)

// awaitRefusalLimiter is the once-per-(run, task) 10-minute throttle of the
// lost-rows refusal log.
func (s *Service) awaitRefusalLimiter() *onceper.Limiter {
	s.awaitRefusalLogOnce.Do(func() { s.awaitRefusalLog = onceper.New(awaitThrottleEntries, awaitThrottleTTL) })
	return s.awaitRefusalLog
}

// awaitTellLimiter is the once-per-(run, task, record digest) 10-minute
// throttle of repeat tellings under lost rows: it is armed by a successful
// telling (deliverLost's Remember), so a failed tell is retried promptly.
func (s *Service) awaitTellLimiter() *onceper.Limiter {
	s.awaitTellOnce.Do(func() { s.awaitTellLimit = onceper.New(awaitThrottleEntries, awaitThrottleTTL) })
	return s.awaitTellLimit
}

// awaitDoorOf names the door an await resolution came through for metrics.
func awaitDoorOf(r awaitResolution) string {
	if r.via == orkstackv1.AwaitResolvedVia_AWAIT_RESOLVED_VIA_CALLBACK {
		return awaitDoorCallback
	}
	return awaitDoorAPI
}

// recordAwaitRowsUnreadable counts one await door refusal made while the
// run's rows could not be read and logs it at Error, at most once per (run,
// task) per 10 minutes, outside doorFault's process-wide throttle.
func (s *Service) recordAwaitRowsUnreadable(ctx context.Context, door, namespace, runID, taskID, record string) {
	if s.awaitMetrics != nil {
		s.awaitMetrics.RowsUnreadable(ctx, door, record)
	}
	key := runID + "\x00" + taskID
	if !s.awaitRefusalLimiter().Allow(key) {
		if s.snapshotObserver != nil {
			s.snapshotObserver.ObserveLogSuppressed(ctx, logSiteAwaitRowsUnreadable)
		}
		return
	}
	if s.logger != nil {
		s.logger.ErrorContext(ctx, "an answer was refused because the run's state could not be read",
			"namespace", namespace, "run", runID, "task", taskID, "record", record)
	}
}

// lostRecordPaceKey is the telling pace key of a record found under lost
// rows: (run, task, the record's digest), never the record key.
func lostRecordPaceKey(runID, taskID, digest string) string {
	return "record\x00" + runID + "\x00" + taskID + "\x00" + digest
}

// invalidRecordPaceKey is the telling pace key of a record on file that
// cannot be used: (run, task, the record's object key).
func invalidRecordPaceKey(runID, taskID, object string) string {
	return "invalid\x00" + runID + "\x00" + taskID + "\x00" + object
}

// awaitRowsRedactedUnavailable keeps a store error for classification and the
// log, and answers Unavailable with the RUN_TASKS_UNREADABLE prefix.
func awaitRowsRedactedUnavailable(subject, guidance string, err error) error {
	return redacted(connect.CodeUnavailable, RunTasksUnreadableCode+": "+subject, guidance, err)
}

// awaitRowsUnavailable is the plain form of the same refusal.
func awaitRowsUnavailable(format string, args ...any) error {
	return connect.NewError(connect.CodeUnavailable,
		fmt.Errorf(RunTasksUnreadableCode+": "+format, args...))
}
