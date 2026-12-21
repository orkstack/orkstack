package telemetry

import (
	"context"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

func TestAwaitMetrics_RecordsDoorAndRecordLabels(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meter.Shutdown(context.Background()) })
	m, err := NewAwaitMetrics(&Providers{Meter: meter})
	must.OKf(t, err, "NewAwaitMetrics")
	ctx := context.Background()
	m.RowsUnreadable(ctx, "api", "none")
	m.RowsUnreadable(ctx, "callback", "found")

	got := 0
	for _, sm := range collect(t, reader).ScopeMetrics {
		for _, metric := range sm.Metrics {
			if metric.Name != AwaitRowsUnreadableMetric {
				continue
			}
			data, ok := metric.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s = %T, want Sum[int64]", metric.Name, metric.Data)
			}
			for _, dp := range data.DataPoints {
				got++
				if dp.Value != 1 {
					t.Errorf("point %v = %d, want 1", dp.Attributes.ToSlice(), dp.Value)
				}
				attrs := dp.Attributes.ToSlice()
				var keys []string
				for _, kv := range attrs {
					if kv.Key == "ork.run_id" || kv.Key == "ork.run" {
						t.Errorf("metric carries a run label: %s", kv.Key)
					}
					keys = append(keys, string(kv.Key))
				}
				if strings.Join(keys, ",") == "" {
					t.Errorf("point %v has no labels", dp)
				}
			}
		}
	}
	if got != 2 {
		t.Fatalf("await rows_unreadable points = %d, want 2", got)
	}
	var nilMetrics *AwaitMetrics
	nilMetrics.RowsUnreadable(ctx, "api", "none")
}
