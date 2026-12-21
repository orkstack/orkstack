package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// AwaitRowsUnreadableMetric counts await door refusals made while a run's task
// rows could not be read, by the door (api, callback) and what the record read
// said (found, none, unread). The run is not a label.
const AwaitRowsUnreadableMetric = "ork.api.await.rows_unreadable"

// Labels of the await rows-unreadable metric.
const (
	AttrAwaitDoor   = "door"
	AttrAwaitRecord = "record"
)

// AwaitMetrics records the await doors' rows-unreadable refusals. A nil
// *AwaitMetrics records nothing.
type AwaitMetrics struct {
	rowsUnreadable metric.Int64Counter
}

// NewAwaitMetrics builds the await doors' instruments on p's meter.
func NewAwaitMetrics(p *Providers) (*AwaitMetrics, error) {
	counter, err := meterFor(p).Int64Counter(AwaitRowsUnreadableMetric,
		metric.WithDescription("Await door refusals while a run's task rows could not be read, by door and record."),
		metric.WithUnit("{refusal}"))
	if err != nil {
		return nil, err
	}
	return &AwaitMetrics{rowsUnreadable: counter}, nil
}

// RowsUnreadable counts one await door refusal made while the run's task rows
// could not be read.
func (m *AwaitMetrics) RowsUnreadable(ctx context.Context, door, record string) {
	if m == nil || m.rowsUnreadable == nil {
		return
	}
	m.rowsUnreadable.Add(ctx, 1, metric.WithAttributes(
		attribute.String(AttrAwaitDoor, door),
		attribute.String(AttrAwaitRecord, record)))
}
