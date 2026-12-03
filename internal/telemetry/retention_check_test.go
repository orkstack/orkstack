package telemetry

import (
	"bytes"
	"context"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// The archive sweep's retention check: each pass counts its outcome, and the
// shortfall gauge is re-recorded on every checked pass, 0 unless short.
func TestEngineObserver_RecordArchiveSweepRetentionCheck(t *testing.T) {
	read := func(reader sdkmetric.Reader) (map[string]int64, float64, bool) {
		counts := map[string]int64{}
		var short float64
		var sawShort bool
		for _, sm := range collect(t, reader).ScopeMetrics {
			for _, m := range sm.Metrics {
				switch data := m.Data.(type) {
				case metricdata.Sum[int64]:
					if m.Name == RetentionCheckMetric {
						for _, dp := range data.DataPoints {
							outcome, _ := dp.Attributes.Value(AttrOutcome)
							counts[outcome.AsString()] += dp.Value
						}
					}
				case metricdata.Gauge[float64]:
					if m.Name == RetentionShortMetric {
						short, sawShort = data.DataPoints[0].Value, true
					}
				}
			}
		}
		return counts, short, sawShort
	}
	reader := sdkmetric.NewManualReader()
	var buf bytes.Buffer
	observer := newTestEngineObserver(t, reader, &buf, false)
	ctx := context.Background()
	at := time.Unix(1_800_000_000, 0)

	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{At: at})
	if counts, _, saw := read(reader); len(counts) != 0 || saw {
		t.Fatalf("a pass with no check recorded %v (gauge %v), want nothing", counts, saw)
	}

	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{At: at, RetentionOutcome: "short", RetentionShortSeconds: 86400})
	counts, short, _ := read(reader)
	if counts["short"] != 1 || short != 86400 {
		t.Fatalf("short pass: counts %v, gauge %v; want short=1 and 86400", counts, short)
	}

	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{At: at, RetentionOutcome: "confirmed"})
	counts, short, _ = read(reader)
	if counts["confirmed"] != 1 || short != 0 {
		t.Fatalf("confirmed pass: counts %v, gauge %v; want confirmed=1 and 0", counts, short)
	}
}
