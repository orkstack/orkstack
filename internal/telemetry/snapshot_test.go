package telemetry

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestEngineObserver_RecordsSnapshotInstruments: the snapshot-degraded,
// base-check and log-suppressed counters carry their labels; a nil observer
// records nothing.
func TestEngineObserver_RecordsSnapshotInstruments(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	var buf bytes.Buffer
	o := newTestEngineObserver(t, reader, &buf, false)
	ctx := context.Background()
	o.RecordSnapshotDegraded(ctx, "missing", "live")
	o.RecordSnapshotDegraded(ctx, "base_replaced", "live")
	o.RecordSnapshotBaseCheckFailed(ctx, "timeout")
	o.RecordSnapshotBaseCheckFailed(ctx, "no_version")
	o.RecordLogSuppressed(ctx, "snapshot_loss")

	got := map[string]int64{}
	for _, sm := range collect(t, reader).ScopeMetrics {
		for _, m := range sm.Metrics {
			if data, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range data.DataPoints {
					var attrs []string
					for _, kv := range dp.Attributes.ToSlice() {
						attrs = append(attrs, string(kv.Key)+"="+kv.Value.String())
					}
					sort.Strings(attrs)
					got[m.Name+"{"+strings.Join(attrs, ",")+"}"] += dp.Value
				}
			}
		}
	}
	want := map[string]int64{
		"ork.engine.snapshot.degraded{cause=missing,path=live}":       1,
		"ork.engine.snapshot.degraded{cause=base_replaced,path=live}": 1,
		"ork.engine.snapshot.base_check_failed{verdict=timeout}":      1,
		"ork.engine.snapshot.base_check_failed{verdict=no_version}":   1,
		"ork.engine.log_suppressed{site=snapshot_loss}":               1,
	}
	for series, n := range want {
		if got[series] != n {
			t.Errorf("%s = %d, want %d", series, got[series], n)
		}
	}
	var none *EngineObserver
	none.RecordSnapshotDegraded(ctx, "missing", "live")
	none.RecordSnapshotBaseCheckFailed(ctx, "timeout")
	none.RecordLogSuppressed(ctx, "snapshot_loss")
}
