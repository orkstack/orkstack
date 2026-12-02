package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
)

// BulkCancelsMetric counts the runs bulk cancel confirms acted on, by
// outcome. Like ork.runs.force_canceled it names no namespace, so it goes to
// the operator's sink alone.
const BulkCancelsMetric = "ork.runs.bulk_canceled"

// BulkCancelInstruments counts them on the process's default providers
// (api.BulkCancelCounter).
type BulkCancelInstruments struct {
	runs metric.Int64Counter
}

// NewBulkCancelInstruments creates the counter from p's meter provider. It
// works, as a no-op, on disabled or nil Providers.
func NewBulkCancelInstruments(p *Providers) (*BulkCancelInstruments, error) {
	var meter metric.Meter
	if p != nil {
		meter = p.Meter.Meter(ScopeName)
	} else {
		meter = metricnoop.NewMeterProvider().Meter(ScopeName)
	}
	runs, err := meter.Int64Counter(BulkCancelsMetric,
		metric.WithDescription("Runs a bulk cancel confirm acted on, by outcome."),
		metric.WithUnit("{run}"))
	if err != nil {
		return nil, err
	}
	return &BulkCancelInstruments{runs: runs}, nil
}

// CountBulkCancel counts one run. It never blocks and never fails.
func (b *BulkCancelInstruments) CountBulkCancel(ctx context.Context, outcome string) {
	if b == nil || b.runs == nil {
		return
	}
	b.runs.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrCancelOutcome, outcome)))
}
