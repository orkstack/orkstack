package telemetry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

func TestIdempotencyInstruments_CountLegacyPending(t *testing.T) {
	providers, _, reader := newObserverProviders(t)
	inst, err := NewIdempotencyInstruments(providers)
	must.OKf(t, err, "NewIdempotencyInstruments")
	inst.CountLegacyPending(context.Background())
	inst.CountLegacyPending(context.Background())

	var got int64
	for _, scope := range collect(t, reader).ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != IdempotencyLegacyPendingMetric {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s is %T, want a counter", m.Name, m.Data)
			}
			for _, point := range sum.DataPoints {
				got += point.Value
			}
		}
	}
	if got != 2 {
		t.Fatalf("%s = %d, want 2", IdempotencyLegacyPendingMetric, got)
	}
	var none *IdempotencyInstruments
	none.CountLegacyPending(context.Background()) // a nil counter is a no-op
}

func TestIdempotencyInstruments_CountPeekReadFailure(t *testing.T) {
	providers, _, reader := newObserverProviders(t)
	inst, err := NewIdempotencyInstruments(providers)
	must.OKf(t, err, "NewIdempotencyInstruments")
	inst.CountPeekReadFailure(context.Background(), "lookup", "outage")
	inst.CountPeekReadFailure(context.Background(), "lookup", "outage")

	var got int64
	var labels map[string]string
	for _, scope := range collect(t, reader).ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != IdempotencyPeekReadFailuresMetric {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s is %T, want a counter", m.Name, m.Data)
			}
			for _, point := range sum.DataPoints {
				got += point.Value
				labels = map[string]string{}
				for _, kv := range point.Attributes.ToSlice() {
					labels[string(kv.Key)] = kv.Value.AsString()
				}
			}
		}
	}
	if got != 2 {
		t.Fatalf("%s = %d, want 2", IdempotencyPeekReadFailuresMetric, got)
	}
	if len(labels) != 2 || labels[AttrPeekStage] != "lookup" || labels[AttrPeekVerdict] != "outage" {
		t.Fatalf("%s labels = %v, want stage=lookup verdict=outage and no key", IdempotencyPeekReadFailuresMetric, labels)
	}
	var none *IdempotencyInstruments
	none.CountPeekReadFailure(context.Background(), "lookup", "outage") // a nil counter is a no-op
}

func TestIdempotencyInstruments_ClaimProtocolMetrics(t *testing.T) {
	providers, _, reader := newObserverProviders(t)
	inst, err := NewIdempotencyInstruments(providers)
	must.OKf(t, err, "NewIdempotencyInstruments")
	ctx := context.Background()
	inst.CountHeadCAS(ctx, "applied")
	inst.CountHeadCAS(ctx, "conflict")
	inst.CountHeadCAS(ctx, "failed")
	inst.CountPoisonedSlot(ctx, "reset")
	inst.CountRetiredHead(ctx, "reset")
	inst.CountStartPending(ctx, "admitted")
	inst.CountStartPending(ctx, "refused")
	inst.RecordStartPendingAge(ctx, 12.5)
	inst.CountHeadCreated(ctx, 321)
	inst.CountHeadCreated(ctx, 100)
	inst.CountHeadUnscoped(ctx)
	inst.RecordStaleSlots(ctx, 4)

	counts := map[string]int64{}
	labels := map[string][]map[string]string{}
	histogramCount := map[string]uint64{}
	histogramSum := map[string]float64{}
	for _, scope := range collect(t, reader).ScopeMetrics {
		for _, m := range scope.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range d.DataPoints {
					counts[m.Name] += dp.Value
					l := map[string]string{}
					for _, kv := range dp.Attributes.ToSlice() {
						l[string(kv.Key)] = kv.Value.AsString()
					}
					labels[m.Name] = append(labels[m.Name], l)
				}
			case metricdata.Gauge[int64]:
				for _, dp := range d.DataPoints {
					counts[m.Name] = dp.Value
				}
			case metricdata.Histogram[float64]:
				for _, dp := range d.DataPoints {
					histogramCount[m.Name] += dp.Count
					histogramSum[m.Name] += dp.Sum
				}
			}
		}
	}
	want := map[string]int64{
		IdempotencyHeadCASMetric:          3,
		IdempotencyPoisonedSlotsMetric:    1,
		IdempotencyRetiredMetric:          1,
		IdempotencyStartPendingMetric:     2,
		IdempotencyHeadsCreatedMetric:     2,
		IdempotencyHeadCreatedBytesMetric: 421,
		IdempotencyHeadUnscopedMetric:     1,
		IdempotencyStaleSlotsMetric:       4,
	}
	for name, n := range want {
		if counts[name] != n {
			t.Errorf("%s = %d, want %d", name, counts[name], n)
		}
	}
	if histogramCount[IdempotencyStartPendingAgeMetric] != 1 || histogramSum[IdempotencyStartPendingAgeMetric] != 12.5 {
		t.Errorf("%s count/sum = %d/%v, want 1/12.5", IdempotencyStartPendingAgeMetric,
			histogramCount[IdempotencyStartPendingAgeMetric], histogramSum[IdempotencyStartPendingAgeMetric])
	}
	hasLabel := func(name, key, value string) bool {
		for _, l := range labels[name] {
			if l[key] == value {
				return true
			}
		}
		return false
	}
	if !hasLabel(IdempotencyHeadCASMetric, AttrClaimResult, "applied") ||
		!hasLabel(IdempotencyHeadCASMetric, AttrClaimResult, "conflict") ||
		!hasLabel(IdempotencyHeadCASMetric, AttrClaimResult, "failed") {
		t.Errorf("%s labels = %v", IdempotencyHeadCASMetric, labels[IdempotencyHeadCASMetric])
	}
	if !hasLabel(IdempotencyPoisonedSlotsMetric, AttrCause, "reset") || !hasLabel(IdempotencyRetiredMetric, AttrCause, "reset") {
		t.Errorf("poison/retire cause labels missing: %v / %v",
			labels[IdempotencyPoisonedSlotsMetric], labels[IdempotencyRetiredMetric])
	}
	if !hasLabel(IdempotencyStartPendingMetric, AttrStartOutcome, "admitted") ||
		!hasLabel(IdempotencyStartPendingMetric, AttrStartOutcome, "refused") {
		t.Errorf("%s labels = %v", IdempotencyStartPendingMetric, labels[IdempotencyStartPendingMetric])
	}
	for name, ls := range labels {
		labelled := name == IdempotencyHeadCASMetric || name == IdempotencyPoisonedSlotsMetric ||
			name == IdempotencyRetiredMetric || name == IdempotencyStartPendingMetric
		for _, l := range ls {
			if labelled && len(l) != 1 {
				t.Errorf("%s carries labels %v; want exactly its one stated label and no key/principal", name, l)
			}
			if !labelled && len(l) != 0 {
				t.Errorf("%s carries labels %v; want none", name, l)
			}
		}
	}
	var none *IdempotencyInstruments
	none.CountHeadCAS(ctx, "applied")
	none.CountPoisonedSlot(ctx, "reset")
	none.CountRetiredHead(ctx, "reset")
	none.CountStartPending(ctx, "admitted")
	none.RecordStartPendingAge(ctx, 1)
	none.CountHeadCreated(ctx, 10)
	none.CountHeadUnscoped(ctx)
	none.RecordStaleSlots(ctx, 1)
}
