package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
)

// IdempotencyLegacyPendingMetric counts keyed submissions answered with a
// pending run that could not be found, under a key claimed by v0.3.0 (or
// answered by a v0.3.0 engine during a rollout): a run that may never start,
// made visible while the rollout is still in hand (docs/DEPLOY.md §5).
const IdempotencyLegacyPendingMetric = "ork.idempotency.legacy_pending"

// IdempotencyPeekReadFailuresMetric counts keyed-submission peek reads that
// could not be read, by the read's stage and the classification of its
// failure. The key is not a label.
const IdempotencyPeekReadFailuresMetric = "ork.api.idempotency.peek_read_failures"

// Claim-head protocol metrics (docs/DEPLOY.md §5, "The claim-head and
// activation metrics"). None carries a key, principal or input label.
const (
	IdempotencyHeadCASMetric          = "ork.idempotency.head_cas_total"
	IdempotencyPoisonedSlotsMetric    = "ork.idempotency.poisoned_slots_total"
	IdempotencyRetiredMetric          = "ork.idempotency.retired_total"
	IdempotencyStartPendingMetric     = "ork.idempotency.start_pending"
	IdempotencyStartPendingAgeMetric  = "ork.idempotency.start_pending_age"
	IdempotencyHeadsCreatedMetric     = "ork.idempotency.heads_created_total"
	IdempotencyHeadCreatedBytesMetric = "ork.idempotency.head_created_bytes_total"
	IdempotencyHeadUnscopedMetric     = "ork.idempotency.head_unscoped"
	IdempotencyStaleSlotsMetric       = "ork.idempotency.stale_slots"
)

// Labels of the idempotency metrics.
const (
	AttrPeekStage    = "stage"
	AttrPeekVerdict  = "verdict"
	AttrClaimResult  = "result"
	AttrStartOutcome = "outcome"
)

// IdempotencyInstruments counts what the submit path's idempotency keys need
// an operator to see. It works, as a no-op, on disabled or nil Providers.
type IdempotencyInstruments struct {
	LegacyPending    metric.Int64Counter
	peekReadFailures metric.Int64Counter
	headCAS          metric.Int64Counter
	poisonedSlots    metric.Int64Counter
	retiredHeads     metric.Int64Counter
	startPending     metric.Int64Counter
	startPendingAge  metric.Float64Histogram
	headsCreated     metric.Int64Counter
	headCreatedBytes metric.Int64Counter
	headUnscoped     metric.Int64Counter
	staleSlots       metric.Int64Gauge
}

// NewIdempotencyInstruments creates the counters from p's meter provider.
func NewIdempotencyInstruments(p *Providers) (*IdempotencyInstruments, error) {
	var meter metric.Meter
	if p != nil {
		meter = p.Meter.Meter(ScopeName)
	} else {
		meter = metricnoop.NewMeterProvider().Meter(ScopeName)
	}
	pending, err := meter.Int64Counter(IdempotencyLegacyPendingMetric,
		metric.WithDescription("Keyed submissions answered with a pending run that was not found, under a key claimed by an earlier release."),
		metric.WithUnit("{submission}"))
	if err != nil {
		return nil, err
	}
	peek, err := meter.Int64Counter(IdempotencyPeekReadFailuresMetric,
		metric.WithDescription("Keyed-submission peek reads that failed, by read stage and failure verdict."),
		metric.WithUnit("{read}"))
	if err != nil {
		return nil, err
	}
	headCAS, err := meter.Int64Counter(IdempotencyHeadCASMetric,
		metric.WithDescription("Claim-head compare-and-swap attempts, by result."),
		metric.WithUnit("{attempt}"))
	if err != nil {
		return nil, err
	}
	poisoned, err := meter.Int64Counter(IdempotencyPoisonedSlotsMetric,
		metric.WithDescription("Claim-head slots poisoned, by cause."),
		metric.WithUnit("{slot}"))
	if err != nil {
		return nil, err
	}
	retired, err := meter.Int64Counter(IdempotencyRetiredMetric,
		metric.WithDescription("Claim heads retired, by cause."),
		metric.WithUnit("{head}"))
	if err != nil {
		return nil, err
	}
	startPending, err := meter.Int64Counter(IdempotencyStartPendingMetric,
		metric.WithDescription("Per-attempt claim start admissions, by outcome."),
		metric.WithUnit("{attempt}"))
	if err != nil {
		return nil, err
	}
	startPendingAge, err := meter.Float64Histogram(IdempotencyStartPendingAgeMetric,
		metric.WithDescription("Age of the claim since attach when an unresolved pending start was observed."),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	headsCreated, err := meter.Int64Counter(IdempotencyHeadsCreatedMetric,
		metric.WithDescription("Permanent claim-head records created."),
		metric.WithUnit("{head}"))
	if err != nil {
		return nil, err
	}
	headBytes, err := meter.Int64Counter(IdempotencyHeadCreatedBytesMetric,
		metric.WithDescription("Serialized bytes of permanent claim-head records created."),
		metric.WithUnit("By"))
	if err != nil {
		return nil, err
	}
	headUnscoped, err := meter.Int64Counter(IdempotencyHeadUnscopedMetric,
		metric.WithDescription("One-time record that the claim head is not a security boundary because task identity is off."),
		metric.WithUnit("{deployment}"))
	if err != nil {
		return nil, err
	}
	staleSlots, err := meter.Int64Gauge(IdempotencyStaleSlotsMetric,
		metric.WithDescription("Active or legacy claim slots whose latest Temporal execution is a mismatch, reset, abnormal or legacy running; a read-only inventory."),
		metric.WithUnit("{slot}"))
	if err != nil {
		return nil, err
	}
	return &IdempotencyInstruments{
		LegacyPending: pending, peekReadFailures: peek,
		headCAS: headCAS, poisonedSlots: poisoned, retiredHeads: retired,
		startPending: startPending, startPendingAge: startPendingAge,
		headsCreated: headsCreated, headCreatedBytes: headBytes,
		headUnscoped: headUnscoped, staleSlots: staleSlots,
	}, nil
}

// CountLegacyPending records one such answer. It never blocks and never
// fails: telemetry cannot fail a submission (AGENTS.md §11).
func (i *IdempotencyInstruments) CountLegacyPending(ctx context.Context) {
	if i == nil || i.LegacyPending == nil {
		return
	}
	i.LegacyPending.Add(ctx, 1)
}

// CountPeekReadFailure records one failed peek read. stage is lookup,
// lookup_decode, first_start, claim_life, retention, snapshot, source or run,
// and verdict is the closed-set classification of the failure.
func (i *IdempotencyInstruments) CountPeekReadFailure(ctx context.Context, stage, verdict string) {
	if i == nil || i.peekReadFailures == nil {
		return
	}
	i.peekReadFailures.Add(ctx, 1, metric.WithAttributes(
		attribute.String(AttrPeekStage, stage),
		attribute.String(AttrPeekVerdict, verdict)))
}

// CountHeadCAS records one claim-head CAS attempt result.
func (i *IdempotencyInstruments) CountHeadCAS(ctx context.Context, result string) {
	if i == nil || i.headCAS == nil {
		return
	}
	i.headCAS.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrClaimResult, result)))
}

// CountPoisonedSlot records one claim-head slot poisoned by cause.
func (i *IdempotencyInstruments) CountPoisonedSlot(ctx context.Context, cause string) {
	if i == nil || i.poisonedSlots == nil {
		return
	}
	i.poisonedSlots.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrCause, cause)))
}

// CountRetiredHead records one claim head retired by cause.
func (i *IdempotencyInstruments) CountRetiredHead(ctx context.Context, cause string) {
	if i == nil || i.retiredHeads == nil {
		return
	}
	i.retiredHeads.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrCause, cause)))
}

// CountStartPending records one per-attempt start admission outcome.
func (i *IdempotencyInstruments) CountStartPending(ctx context.Context, outcome string) {
	if i == nil || i.startPending == nil {
		return
	}
	i.startPending.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrStartOutcome, outcome)))
}

// RecordStartPendingAge records the age, in seconds, of an unresolved pending
// start when it is observed.
func (i *IdempotencyInstruments) RecordStartPendingAge(ctx context.Context, seconds float64) {
	if i == nil || i.startPendingAge == nil || seconds < 0 {
		return
	}
	i.startPendingAge.Record(ctx, seconds)
}

// CountHeadCreated records one permanent claim head created and its serialized
// size in bytes.
func (i *IdempotencyInstruments) CountHeadCreated(ctx context.Context, bytes int) {
	if bytes < 0 {
		bytes = 0
	}
	if i != nil && i.headsCreated != nil {
		i.headsCreated.Add(ctx, 1)
	}
	if i != nil && i.headCreatedBytes != nil {
		i.headCreatedBytes.Add(ctx, int64(bytes))
	}
}

// CountHeadUnscoped records the one-time identity-off notice that the claim
// head is not a security boundary in this deployment.
func (i *IdempotencyInstruments) CountHeadUnscoped(ctx context.Context) {
	if i == nil || i.headUnscoped == nil {
		return
	}
	i.headUnscoped.Add(ctx, 1)
}

// RecordStaleSlots sets the current read-only stale-slot inventory gauge.
func (i *IdempotencyInstruments) RecordStaleSlots(ctx context.Context, count int64) {
	if i == nil || i.staleSlots == nil || count < 0 {
		return
	}
	i.staleSlots.Record(ctx, count)
}
