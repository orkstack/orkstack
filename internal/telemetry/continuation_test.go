package telemetry

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// series is every data point of the continuation instruments, as
// "name{label=value,…}" → count (a counter's value, a histogram's count).
func continuationSeries(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, sm := range collect(t, reader).ScopeMetrics {
		for _, m := range sm.Metrics {
			if !strings.HasPrefix(m.Name, "ork.run.continuation") {
				continue
			}
			label := func(attrs []string) string { sort.Strings(attrs); return m.Name + "{" + strings.Join(attrs, ",") + "}" }
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					var attrs []string
					for _, kv := range dp.Attributes.ToSlice() {
						attrs = append(attrs, string(kv.Key)+"="+kv.Value.String())
					}
					out[label(attrs)] += dp.Value
				}
			case metricdata.Histogram[int64]:
				for _, dp := range data.DataPoints {
					var attrs []string
					for _, kv := range dp.Attributes.ToSlice() {
						attrs = append(attrs, string(kv.Key)+"="+kv.Value.String())
					}
					out[label(attrs)] += int64(dp.Count)
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					var attrs []string
					for _, kv := range dp.Attributes.ToSlice() {
						attrs = append(attrs, string(kv.Key)+"="+kv.Value.String())
					}
					out[label(attrs)] += int64(dp.Count)
				}
			}
		}
	}
	return out
}

// TestEngineObserver_RecordsContinuationInstruments: a manual reader sees
// the five continuation instruments, each with its labels.
func TestEngineObserver_RecordsContinuationInstruments(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	var buf bytes.Buffer
	o := newTestEngineObserver(t, reader, &buf, false)
	ctx := context.Background()
	o.RecordContinuationWrite(ctx, "team_a", "events", "", 1000, 0.1, 0)
	o.RecordContinuationWrite(ctx, "team_a", "snapshot", "", 2000, 0.1, 0)
	o.RecordContinuationWrite(ctx, "team_a", "checkpoint", "written", 3000, 0.2, 12)
	o.RecordContinuationWrite(ctx, "team_a", "checkpoint", "write_failed", 0, 0.2, 0)
	o.RecordContinuationWrite(ctx, "team_a", "checkpoint", "over_cap", 9<<20, 0.2, 0)
	o.RecordContinuationRestore(ctx, "team_a", "", 1, false, 0)
	o.RecordContinuationRestore(ctx, "team_a", "restored", 2, true, 3.5)
	o.RecordContinuationRestore(ctx, "team_a", "RUN_STATE_UNAVAILABLE", 0, false, 0)

	got := continuationSeries(t, reader)
	want := map[string]int64{
		"ork.run.continuations{ork.namespace=team_a,outcome=written}":               1,
		"ork.run.continuations{ork.namespace=team_a,outcome=write_failed}":          1,
		"ork.run.continuations{ork.namespace=team_a,outcome=over_cap}":              1,
		"ork.run.continuations{ork.namespace=team_a,outcome=restored}":              1,
		"ork.run.continuations{ork.namespace=team_a,outcome=RUN_STATE_UNAVAILABLE}": 1,
		"ork.run.continuation.state.bytes{kind=events,ork.namespace=team_a}":        1,
		"ork.run.continuation.state.bytes{kind=snapshot,ork.namespace=team_a}":      1,
		"ork.run.continuation.state.bytes{kind=checkpoint,ork.namespace=team_a}":    2,
		"ork.run.continuation.duration{ork.namespace=team_a,phase=write}":           5,
		"ork.run.continuation.duration{ork.namespace=team_a,phase=restore}":         1,
		"ork.run.continuation.hold.duration{ork.namespace=team_a}":                  1,
		"ork.run.continuation.read.attempts{ork.namespace=team_a}":                  2,
	}
	for series, n := range want {
		if got[series] != n {
			t.Errorf("%s = %d, want %d", series, got[series], n)
		}
	}
	for series := range got {
		if _, ok := want[series]; !ok {
			t.Errorf("unexpected series %s", series)
		}
	}
}

// TestEngineObserver_RecordArchiveSweep: a pass's outcomes are counted, every
// outcome's series exists from the first pass even at zero, and every gauge is
// re-recorded on every pass, so none keeps a stale value: an undated risk reads
// 0 seconds to expiry, and a blind pass sets its gauge and leaves the last
// success where it was. A nil observer records nothing.
func TestEngineObserver_RecordArchiveSweep(t *testing.T) {
	type gauges struct {
		unconfirmed, listFailed, tooLong, lastSuccess int64
		keyUnavailable                                int64
		expiry                                        float64
		seen                                          map[string]bool
	}
	read := func(reader sdkmetric.Reader) (map[string]int64, gauges) {
		counts := map[string]int64{}
		g := gauges{seen: map[string]bool{}}
		for _, sm := range collect(t, reader).ScopeMetrics {
			for _, m := range sm.Metrics {
				switch data := m.Data.(type) {
				case metricdata.Sum[int64]:
					if m.Name == "ork.archive.sweep.runs" {
						for _, dp := range data.DataPoints {
							outcome, _ := dp.Attributes.Value(AttrOutcome)
							counts[outcome.AsString()] += dp.Value
							g.seen[outcome.AsString()] = true
						}
					}
				case metricdata.Gauge[int64]:
					switch m.Name {
					case "ork.archive.sweep.unconfirmed":
						g.unconfirmed = data.DataPoints[0].Value
					case "ork.archive.sweep.list_failed":
						g.listFailed = data.DataPoints[0].Value
					case "ork.archive.sweep.interval_too_long":
						g.tooLong = data.DataPoints[0].Value
					case "ork.archive.sweep.last_success":
						g.lastSuccess = data.DataPoints[0].Value
					case "ork.archive.sweep.key_unavailable":
						g.keyUnavailable = data.DataPoints[0].Value
					}
				case metricdata.Gauge[float64]:
					if m.Name == "ork.archive.sweep.earliest_expiry" {
						g.expiry = data.DataPoints[0].Value
					}
				}
			}
		}
		return counts, g
	}
	reader := sdkmetric.NewManualReader()
	var buf bytes.Buffer
	observer := newTestEngineObserver(t, reader, &buf, false)
	ctx := context.Background()
	first := time.Unix(1_800_000_000, 0)

	// A clean pass with nothing to do: every series exists, at zero.
	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{At: first})
	counts, g := read(reader)
	for _, outcome := range []string{"archived", "failed", "expired", "archived_without_key"} {
		if !g.seen[outcome] || counts[outcome] != 0 {
			t.Fatalf("after a quiet pass the %s series = %v (seen %v), want present at 0", outcome, counts[outcome], g.seen[outcome])
		}
	}
	if g.lastSuccess != first.Unix() || g.listFailed != 0 || g.tooLong != 0 || g.unconfirmed != 0 || g.keyUnavailable != 0 || g.expiry != 0 {
		t.Fatalf("after a quiet pass gauges = %+v, want last success %d and the rest 0", g, first.Unix())
	}

	// A dated risk, with one run archived without its key and two whose key
	// no engine holds.
	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{Archived: 2, Unverified: 1, ArchivedWithoutKey: 1, Failed: 1, Expired: 1,
		KeyUnavailable: 2, Unconfirmed: 7, SecondsToExpiry: 3600, IntervalTooLong: true, At: first.Add(time.Minute)})
	// A blind pass: the index could not be listed, the risk is undated, and
	// the key-unavailable gauge keeps its previous value.
	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{Archived: 1, Unconfirmed: 3, ListFailed: true, At: first.Add(2 * time.Minute)})
	// A pass whose store stopped answering: the gauge keeps its value too.
	observer.RecordArchiveSweep(ctx, ArchiveSweepPass{Unconfirmed: 3, StoreFailed: true, SecondsToExpiry: 60, At: first.Add(3 * time.Minute)})
	var none *EngineObserver
	none.RecordArchiveSweep(ctx, ArchiveSweepPass{Archived: 9, Unconfirmed: 9, SecondsToExpiry: 9, At: first})

	counts, g = read(reader)
	if counts["archived"] != 3 || counts["unverified"] != 1 || counts["archived_without_key"] != 1 ||
		counts["failed"] != 1 || counts["expired"] != 1 {
		t.Fatalf("counted %v, want 3 archived (1 unverified, 1 without its key), 1 failed and 1 expired", counts)
	}
	if g.unconfirmed != 3 || g.expiry != 60 {
		t.Fatalf("gauges = %+v, want 3 unconfirmed and 60 s to expiry from the last pass", g)
	}
	if g.listFailed != 0 || g.tooLong != 0 || g.keyUnavailable != 2 {
		t.Fatalf("gauges = %+v, want the last pass's list_failed and interval_too_long (0), and key_unavailable kept at 2", g)
	}
	if want := first.Add(time.Minute).Unix(); g.lastSuccess != want {
		t.Fatalf("last success = %d, want %d: neither blind pass is a success", g.lastSuccess, want)
	}

	// The undated blind pass on its own re-records the expiry as 0.
	reader2 := sdkmetric.NewManualReader()
	o2 := newTestEngineObserver(t, reader2, &buf, false)
	o2.RecordArchiveSweep(ctx, ArchiveSweepPass{Unconfirmed: 2, SecondsToExpiry: 3600, At: first})
	o2.RecordArchiveSweep(ctx, ArchiveSweepPass{Unconfirmed: 2, ListFailed: true, At: first.Add(time.Minute)})
	if _, g := read(reader2); g.expiry != 0 || g.listFailed != 1 || g.lastSuccess != first.Unix() {
		t.Fatalf("after an undated blind pass gauges = %+v, want 0 s to expiry, list_failed 1, last success unchanged", g)
	}
}

// TestEngineObserver_ContinuationRecordsAreNilSafe: a nil observer records
// nothing, through any reader, and never panics.
func TestEngineObserver_ContinuationRecordsAreNilSafe(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	var buf bytes.Buffer
	_ = newTestEngineObserver(t, reader, &buf, false)

	var o *EngineObserver
	o.RecordContinuationWrite(context.Background(), "ns", "checkpoint", "written", 1, 1, 1)
	o.RecordContinuationRestore(context.Background(), "ns", "restored", 1, true, 1)

	if got := continuationSeries(t, reader); len(got) != 0 {
		t.Fatalf("a nil observer recorded %v", got)
	}
}
