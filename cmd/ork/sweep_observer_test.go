package main

import (
	"context"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	archivecleanup "github.com/orkstack/orkstack/internal/archive"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// sweepMetrics is what the archive sweep's metrics say at one moment.
type sweepMetrics struct {
	keyUnavailable     int64
	keyUnavailableSeen bool
	outcomes           map[string]int64
	outcomeSeen        map[string]bool
}

func newSweepObserverForTest(t *testing.T, at time.Time) (sweepObserver, sdkmetric.Reader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	observer, err := telemetry.NewEngineObserver(&telemetry.Providers{Meter: mp}, nil)
	must.OKf(t, err, "NewEngineObserver")
	return sweepObserver{o: observer, now: func() time.Time { return at }}, reader
}

func readSweepMetrics(t *testing.T, reader sdkmetric.Reader) sweepMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	must.OKf(t, reader.Collect(context.Background(), &rm), "Collect")
	got := sweepMetrics{outcomes: map[string]int64{}, outcomeSeen: map[string]bool{}}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Gauge[int64]:
				if m.Name == "ork.archive.sweep.key_unavailable" {
					if len(data.DataPoints) != 1 {
						t.Fatalf("%s has %d data points, want 1", m.Name, len(data.DataPoints))
					}
					got.keyUnavailable, got.keyUnavailableSeen = data.DataPoints[0].Value, true
				}
			case metricdata.Sum[int64]:
				if m.Name == "ork.archive.sweep.runs" {
					for _, dp := range data.DataPoints {
						outcome, _ := dp.Attributes.Value(telemetry.AttrOutcome)
						got.outcomes[outcome.AsString()] += dp.Value
						got.outcomeSeen[outcome.AsString()] = true
					}
				}
			}
		}
	}
	return got
}

// TestSweepObserver_ReportsRunsWhoseKeyNoEngineHolds: the sweep's counts of
// runs whose key no engine holds, and of runs archived without it, reach the
// key-unavailable gauge and the archived_without_key outcome.
func TestSweepObserver_ReportsRunsWhoseKeyNoEngineHolds(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	obs, reader := newSweepObserverForTest(t, at)
	ctx := context.Background()

	// A quiet first pass creates the outcome's series at zero and records
	// the gauge at zero.
	obs.ObserveSweep(ctx, archivecleanup.SweepResult{})
	first := readSweepMetrics(t, reader)
	if !first.keyUnavailableSeen || first.keyUnavailable != 0 {
		t.Fatalf("after a quiet pass key_unavailable = %d (seen %v), want 0", first.keyUnavailable, first.keyUnavailableSeen)
	}
	if !first.outcomeSeen["archived_without_key"] || first.outcomes["archived_without_key"] != 0 {
		t.Fatalf("after a quiet pass archived_without_key = %d (seen %v), want present at 0",
			first.outcomes["archived_without_key"], first.outcomeSeen["archived_without_key"])
	}

	obs.ObserveSweep(ctx, archivecleanup.SweepResult{
		Archived: 3, ArchivedWithoutKey: 1, Failed: 2, Unconfirmed: 2, KeyUnavailable: 2,
	})
	got := readSweepMetrics(t, reader)
	if got.keyUnavailable != 2 {
		t.Fatalf("key_unavailable = %d, want 2", got.keyUnavailable)
	}
	if got.outcomes["archived_without_key"] != 1 {
		t.Fatalf("archived_without_key = %d, want 1", got.outcomes["archived_without_key"])
	}
	if got.outcomes["archived"] != 3 || got.outcomes["failed"] != 2 {
		t.Fatalf("outcomes = %v, want 3 archived and 2 failed", got.outcomes)
	}
}

// TestSweepObserver_KeepsKeyUnavailableOnAPassCutShort: a pass that could
// not list the index or lost object storage keeps the gauge's previous
// value, as an unreadable cluster never reads as a healthy zero.
func TestSweepObserver_KeepsKeyUnavailableOnAPassCutShort(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	obs, reader := newSweepObserverForTest(t, at)
	ctx := context.Background()

	obs.ObserveSweep(ctx, archivecleanup.SweepResult{KeyUnavailable: 2, Unconfirmed: 2})
	if got := readSweepMetrics(t, reader); got.keyUnavailable != 2 {
		t.Fatalf("key_unavailable = %d, want 2 before the cut-short passes", got.keyUnavailable)
	}

	obs.ObserveSweep(ctx, archivecleanup.SweepResult{KeyUnavailable: 0, Unconfirmed: 1, ListFailed: true})
	if got := readSweepMetrics(t, reader); got.keyUnavailable != 2 {
		t.Fatalf("after a pass whose index listing failed key_unavailable = %d, want the previous 2", got.keyUnavailable)
	}
	obs.ObserveSweep(ctx, archivecleanup.SweepResult{KeyUnavailable: 1, Unconfirmed: 1, StoreFailed: true})
	if got := readSweepMetrics(t, reader); got.keyUnavailable != 2 {
		t.Fatalf("after a pass whose store failed key_unavailable = %d, want the previous 2", got.keyUnavailable)
	}

	obs.ObserveSweep(ctx, archivecleanup.SweepResult{KeyUnavailable: 0})
	if got := readSweepMetrics(t, reader); got.keyUnavailable != 0 {
		t.Fatalf("after a complete pass with no key unavailable key_unavailable = %d, want 0", got.keyUnavailable)
	}
}
