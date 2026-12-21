package engine

import (
	"context"
	"time"

	"github.com/orkstack/orkstack/internal/onceper"
)

// SnapshotObserver receives the engine's snapshot measurements: a degraded
// snapshot read by cause and path, a failed base-version check by verdict,
// and each log line a once-per-key throttle suppressed, by site. Nil records
// nothing. internal/telemetry implements it through cmd/ork's adapter; no
// workflow code imports OpenTelemetry (AGENTS.md §11). It must not block,
// and a dropped record never fails a read or a write.
type SnapshotObserver interface {
	ObserveSnapshotDegraded(ctx context.Context, cause, path string)
	ObserveSnapshotBaseCheckFailed(ctx context.Context, verdict string)
	ObserveLogSuppressed(ctx context.Context, site string)
}

// The sites ork.engine.log_suppressed carries for the engine's throttles.
const (
	LogSiteSnapshotLoss      = "snapshot_loss"
	LogSiteSnapshotBaseCheck = "snapshot_base_check"
)

// The limits of the reader's and the writer's once-per-run throttle: at
// most 256 runs, once per run per 10 minutes.
const (
	snapshotLogEntries = 256
	snapshotLogTTL     = 10 * time.Minute
)

// WithSnapshotObserver sets the observer the reader reports snapshot
// degradations to, and returns r.
func (r *TemporalRunReader) WithSnapshotObserver(o SnapshotObserver) *TemporalRunReader {
	r.snapshotObserver = o
	return r
}

// WithSnapshotObserver sets the observer the snapshot activities report
// degraded writes and base-check failures to, and returns a.
func (a *SnapshotActivities) WithSnapshotObserver(o SnapshotObserver) *SnapshotActivities {
	a.snapshotObserver = o
	return a
}

func (a *SnapshotActivities) observeSnapshotDegraded(ctx context.Context, cause, path string) {
	if a.snapshotObserver != nil {
		a.snapshotObserver.ObserveSnapshotDegraded(ctx, cause, path)
	}
}

func (a *SnapshotActivities) observeSnapshotBaseCheckFailed(ctx context.Context, verdict string) {
	if a.snapshotObserver != nil {
		a.snapshotObserver.ObserveSnapshotBaseCheckFailed(ctx, verdict)
	}
}

func (a *SnapshotActivities) observeLogSuppressed(ctx context.Context, site string) {
	if a.snapshotObserver != nil {
		a.snapshotObserver.ObserveLogSuppressed(ctx, site)
	}
}

// baseCheckLimiter is the once-per-run limiter of the base-check warning.
func (a *SnapshotActivities) baseCheckLimiter() *onceper.Limiter {
	a.checkLogOnce.Do(func() { a.checkLog = onceper.New(snapshotLogEntries, snapshotLogTTL) })
	return a.checkLog
}

func (r *TemporalRunReader) observeSnapshotDegraded(ctx context.Context, cause, path string) {
	if r.snapshotObserver != nil {
		r.snapshotObserver.ObserveSnapshotDegraded(ctx, cause, path)
	}
}

func (r *TemporalRunReader) observeLogSuppressed(ctx context.Context, site string) {
	if r.snapshotObserver != nil {
		r.snapshotObserver.ObserveLogSuppressed(ctx, site)
	}
}

// snapshotLossLimiter is the once-per-run limiter of the reader's loss
// warning.
func (r *TemporalRunReader) snapshotLossLimiter() *onceper.Limiter {
	r.snapshotLogOnce.Do(func() { r.snapshotLossLog = onceper.New(snapshotLogEntries, snapshotLogTTL) })
	return r.snapshotLossLog
}
