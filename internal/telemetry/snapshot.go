package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// The snapshot state's metrics (docs/DEPLOY.md, "Snapshot overlays"):
// recorded by the reader, the archive sweep and the snapshot writer, routed
// through cmd/ork's adapters since this package does not import
// internal/engine. They are deployment-level series, recorded on the
// default sink's instruments.
const (
	// SnapshotDegradedMetric counts a snapshot read or write that had to
	// degrade, by cause and path (live, closed, archive).
	SnapshotDegradedMetric = "ork.engine.snapshot.degraded"
	// SnapshotBaseCheckFailedMetric counts a failed check of a cached base's
	// version, by verdict (outage, timeout, store_refused, no_version).
	SnapshotBaseCheckFailedMetric = "ork.engine.snapshot.base_check_failed"
	// LogSuppressedMetric counts a log line a once-per-key throttle
	// suppressed, by site.
	LogSuppressedMetric = "ork.engine.log_suppressed"
)

// Labels of the snapshot metrics.
const (
	AttrCause   = "cause"
	AttrPath    = "path"
	AttrVerdict = "verdict"
	AttrSite    = "site"
)

// RecordSnapshotDegraded counts one degraded snapshot read or write.
func (o *EngineObserver) RecordSnapshotDegraded(ctx context.Context, cause, path string) {
	inst := o.defaultInstruments()
	if inst == nil {
		return
	}
	inst.SnapshotDegraded.Add(ctx, 1,
		metric.WithAttributes(attribute.String(AttrCause, cause), attribute.String(AttrPath, path)))
}

// RecordSnapshotBaseCheckFailed counts one failed snapshot base-version
// check by verdict.
func (o *EngineObserver) RecordSnapshotBaseCheckFailed(ctx context.Context, verdict string) {
	inst := o.defaultInstruments()
	if inst == nil {
		return
	}
	inst.SnapshotBaseCheckFailed.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrVerdict, verdict)))
}

// RecordLogSuppressed counts one log line an engine throttle suppressed.
func (o *EngineObserver) RecordLogSuppressed(ctx context.Context, site string) {
	inst := o.defaultInstruments()
	if inst == nil {
		return
	}
	inst.LogSuppressed.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrSite, site)))
}
