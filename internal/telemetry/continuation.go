package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// The engine's continuation metrics (docs/DEPLOY.md §7, "Lifecycle
// metrics"): measured by a run's own local activities around a switch and a
// restore — never by workflow code, which imports no OpenTelemetry — and
// handed here through cmd/ork's adapter, since this package does not import
// internal/engine. An observation carries the namespace, never a run's own
// telemetry selection, so its records go to the namespace's sink through the
// policy cache (EngineObserver.namespaceSink), and the continuation count's
// twin to the default sink for every namespace.

// RecordContinuationWrite records one switch write: its stored size by kind
// (unless it failed), its duration, and — for the checkpoint, which decides
// the switch — the outcome and how long the run held new dispatch first.
func (o *EngineObserver) RecordContinuationWrite(ctx context.Context, namespace, kind, outcome string,
	stateBytes int64, seconds, holdSeconds float64,
) {
	if o == nil {
		return
	}
	o.recordContinuationTwin(ctx, outcome)
	inst := o.namespaceInstruments(ctx, namespace)
	if inst == nil {
		return
	}
	ns := attribute.String(AttrNamespace, namespace)
	if outcome != "write_failed" && stateBytes > 0 {
		inst.ContinuationStateBytes.Record(ctx, stateBytes,
			metric.WithAttributes(ns, attribute.String(AttrContinuationKind, kind)))
	}
	inst.ContinuationDuration.Record(ctx, seconds,
		metric.WithAttributes(ns, attribute.String(AttrContinuationPhase, "write")))
	if outcome == "" {
		return
	}
	inst.Continuations.Add(ctx, 1, metric.WithAttributes(ns, attribute.String(AttrOutcome, outcome)))
	if outcome == "written" {
		inst.ContinuationHoldDuration.Record(ctx, holdSeconds, metric.WithAttributes(ns))
	}
}

// RecordContinuationRestore records one bootstrap read: the attempt it
// succeeded on, and — on the read that completed the saved state, or once
// for a restore that failed — the outcome and, when restored, the whole
// restore's duration.
func (o *EngineObserver) RecordContinuationRestore(ctx context.Context, namespace, outcome string,
	attempt int64, final bool, seconds float64,
) {
	if o == nil {
		return
	}
	o.recordContinuationTwin(ctx, outcome)
	inst := o.namespaceInstruments(ctx, namespace)
	if inst == nil {
		return
	}
	ns := attribute.String(AttrNamespace, namespace)
	if attempt > 0 {
		inst.ContinuationReadAttempts.Record(ctx, attempt, metric.WithAttributes(ns))
	}
	if outcome == "" {
		return
	}
	inst.Continuations.Add(ctx, 1, metric.WithAttributes(ns, attribute.String(AttrOutcome, outcome)))
	if final && outcome == "restored" {
		inst.ContinuationDuration.Record(ctx, seconds,
			metric.WithAttributes(ns, attribute.String(AttrContinuationPhase, "restore")))
	}
}

// recordContinuationTwin counts a continuation outcome on its twin; an
// observation with no outcome (a size or a duration alone) counts nothing.
func (o *EngineObserver) recordContinuationTwin(ctx context.Context, outcome string) {
	if outcome != "" && o.twins != nil {
		o.twins.Continuations.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrOutcome, outcome)))
	}
}

// namespaceInstruments is the instruments of namespace's sink, or nil when
// its records are dropped (counted by namespaceSink) or its instruments
// could not be built.
func (o *EngineObserver) namespaceInstruments(ctx context.Context, namespace string) *EngineInstruments {
	p, ok := o.namespaceSink(ctx, namespace, SignalMetrics)
	if !ok {
		return nil
	}
	return o.instrumentsOf(ctx, p)
}

// defaultInstruments is the default sink's instruments, or nil when they
// could not be built (never at run time: NewEngineObserverForSinks built
// them at boot).
func (o *EngineObserver) defaultInstruments() *EngineInstruments {
	if o == nil {
		return nil
	}
	inst, err := o.instFor(o.sinks.Default())
	if err != nil {
		return nil
	}
	return inst
}

// ArchiveSweepPass is one pass of the archive sweep, as the engine reports it.
type ArchiveSweepPass struct {
	// Archived, Failed and Expired are what became of the finished runs with
	// no archive the pass came to.
	Archived, Failed, Expired int64
	// Unverified is how many of those archived have an ending that could not
	// be verified before the cluster deletes them.
	Unverified int64
	// Unconfirmed is how many finished runs it could not confirm have an
	// archive.
	Unconfirmed int64
	// KeyUnavailable is how many finished runs whose key no engine holds it
	// did not archive, including a final pass whose archive without its key
	// could not be written. A run archived without its key counts in
	// ArchivedWithoutKey instead.
	KeyUnavailable int64
	// ArchivedWithoutKey is how many finished runs the pass archived from
	// what is plaintext because no engine held their payload key.
	ArchivedWithoutKey int64
	// SecondsToExpiry is how long until the first of those expires; 0 when
	// there is none or the pass could not date them, so an undated risk reads
	// as imminent.
	SecondsToExpiry float64
	// ListFailed: the cluster's index could not be read to its end.
	ListFailed bool
	// StoreFailed: object storage stopped answering during the pass.
	StoreFailed bool
	// IntervalTooLong: two cleanup intervals reach the cluster's retention.
	IntervalTooLong bool
	// At is when the pass ended.
	At time.Time
	// RetentionOutcome is the pass's check of the cluster's retention
	// (confirmed, short or failed), empty when none is wired.
	RetentionOutcome string
	// RetentionShortSeconds is how much shorter the cluster's retention is
	// than what OrkStack needs, 0 unless the outcome is short.
	RetentionShortSeconds float64
}

// The retention check's instruments: one pass's outcome, and how far short
// the cluster's retention is (docs/DEPLOY.md, "A cluster OrkStack does not
// administer").
const (
	RetentionCheckMetric = "ork.temporal.retention_check"
	RetentionShortMetric = "ork.temporal.retention_short"
)

// RecordArchiveSweep records one pass of the archive sweep. Every gauge is
// recorded on every pass, so none keeps a stale value, and every outcome is
// added even at zero, so each series exists from the first pass. The pass's
// end is its last success only when it saw everything: the cluster's index
// listed to its end and object storage answered.
func (o *EngineObserver) RecordArchiveSweep(ctx context.Context, pass ArchiveSweepPass) {
	inst := o.defaultInstruments()
	if inst == nil {
		return
	}
	for _, c := range [...]struct {
		outcome string
		count   int64
	}{{"archived", pass.Archived}, {"failed", pass.Failed}, {"expired", pass.Expired},
		{"unverified", pass.Unverified}, {"archived_without_key", pass.ArchivedWithoutKey}} {
		inst.ArchiveSweepRuns.Add(ctx, c.count, metric.WithAttributes(attribute.String(AttrOutcome, c.outcome)))
	}
	inst.ArchiveSweepUnconfirmed.Record(ctx, pass.Unconfirmed)
	inst.ArchiveSweepEarliestExpiry.Record(ctx, pass.SecondsToExpiry)
	inst.ArchiveSweepListFailed.Record(ctx, boolGauge(pass.ListFailed))
	inst.ArchiveSweepIntervalTooLong.Record(ctx, boolGauge(pass.IntervalTooLong))
	if !pass.ListFailed && !pass.StoreFailed {
		inst.ArchiveSweepKeyUnavailable.Record(ctx, pass.KeyUnavailable)
		inst.ArchiveSweepLastSuccess.Record(ctx, pass.At.Unix())
	}
	if pass.RetentionOutcome != "" {
		inst.RetentionCheck.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrOutcome, pass.RetentionOutcome)))
		inst.RetentionShort.Record(ctx, pass.RetentionShortSeconds)
	}
}

// boolGauge is a 0/1 gauge value.
func boolGauge(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
