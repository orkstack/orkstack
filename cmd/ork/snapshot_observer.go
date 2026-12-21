package main

import (
	"context"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/telemetry"
)

// snapshotObserver adapts the telemetry observer to engine.SnapshotObserver:
// internal/telemetry does not import internal/engine, so cmd/ork translates
// between them.
type snapshotObserver struct{ o *telemetry.EngineObserver }

var _ engine.SnapshotObserver = snapshotObserver{}

func (s snapshotObserver) ObserveSnapshotDegraded(ctx context.Context, cause, path string) {
	s.o.RecordSnapshotDegraded(ctx, cause, path)
}

func (s snapshotObserver) ObserveSnapshotBaseCheckFailed(ctx context.Context, verdict string) {
	s.o.RecordSnapshotBaseCheckFailed(ctx, verdict)
}

func (s snapshotObserver) ObserveLogSuppressed(ctx context.Context, site string) {
	s.o.RecordLogSuppressed(ctx, site)
}
