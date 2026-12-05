package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The engine's event-source instruments (docs/DEPLOY.md, "Event-source
// metrics"; events/09 §2 and §2.1): what a replica's host service answered,
// what its reconcile pass did, the pauses OrkStack wrote itself, and what a
// source's workflow found when it loaded. The Orker's are event_source_orker.go's.
//
// A pause belongs to its namespace and goes to that namespace's sink only;
// its operator twin and every other instrument here carry no namespace and go
// to the default sink. Telemetry never blocks or fails what it counts: a
// label outside the contract is logged once and not recorded.
const (
	EventSourcePausesMetric           = "ork.event_source.pauses"
	EventSourceReconcileAgeMetric     = "ork.event_source.reconcile.age"
	EventSourceReconcileActionsMetric = "ork.event_source.reconcile.actions"
	EventSourceRevokeIgnoredMetric    = "ork.event_source.revoke_ignored"

	DeploymentEventSourcePausesMetric          = "ork.deployment.event_source.pauses"
	DeploymentEventSourceDocumentMissingMetric = "ork.deployment.event_source.document_missing"
	DeploymentEventSourceContinuationsMetric   = "ork.deployment.event_source.continuations"
	DeploymentEventSourceInstancesMetric       = "ork.deployment.event_source.instances"
	DeploymentEventSourceInstancesWantedMetric = "ork.deployment.event_source.instances_wanted"
	DeploymentEventSourceRevokePendingMetric   = "ork.deployment.event_source.revoke_pending"
	DeploymentEventSourceUnknownEndsMetric     = "ork.deployment.event_source.unknown_end_reasons"
	DeploymentEventSourceHistoryHighMetric     = "ork.deployment.event_source.sources_history_high"
	DeploymentEventSourceSourceHostsMetric     = "ork.deployment.event_source.source_hosts"
	DeploymentEventSourceDoorRequestsMetric    = "ork.deployment.event_source.door.requests"
	DeploymentEventSourceDoorDurationMetric    = "ork.deployment.event_source.door.duration"
)

// The engine's event-source attributes (events/09 §3), beside the Orker's.
const (
	AttrESPauseCode       = "ork.event_source.pause.code"
	AttrESReconcileWhat   = "ork.event_source.reconcile.what"
	AttrESReconcileCause  = "ork.event_source.reconcile.cause"
	AttrESContinuationHow = "ork.event_source.continuation.how"
	AttrESInstanceState   = "ork.event_source.instance.state"
	AttrOrkerFit          = "ork.orker.fit"
	AttrOrkerMetrics      = "ork.orker.metrics"
	AttrESDoorRPC         = "ork.event_source.door.rpc"
	AttrESDoorDisposition = "ork.event_source.door.disposition"
)

// The closed values of those attributes.
var (
	esPauseCodes = []string{eventsources.PauseRefused, eventsources.PauseAllRejected, eventsources.PauseSettleFailing,
		eventsources.PauseSettleUnanswered, eventsources.PauseInstanceFailed}
	esReconcileWhats = []string{"described", "describe_failed", "started", "start_unanswered", "sync",
		"handover", "handover_withheld", "reroute", "report"}
	esReconcileCauses = []string{"index", "describe", "count"}
	esContinuations   = []string{"idle", "forced", "limit", "handover", "abandoned"}
	esDoorRPCs        = []string{"confirm", "report", "offer", "start", "probe", "pause"}
	esDoorAnswers     = []string{"ok", "proceed", "accepted", "duplicate", "reject", "wait", "uncertain", "stop",
		"refresh", "upload_again", "refused"}
)

// EventSourceEngineMetrics is a replica's event-source telemetry. A nil one
// records nothing.
type EventSourceEngineMetrics struct {
	sinks *areaSinks[*esEngineInstruments]
	// walked is when this replica last completed a reconcile pass, in unix
	// nanoseconds; 0 until it has.
	walked atomic.Int64
	// gauges is what its last completed pass saw; nil until one has.
	gauges atomic.Pointer[EventSourceGauges]
	// hosts is the last inventory read's source hosts, by pool, fit and
	// metrics exported; nil until one, or where the last could not read.
	hosts atomic.Pointer[map[[3]string]int]
	// states is what the last derivation of the sources' states said; nil
	// until one completed.
	states atomic.Pointer[esStateSnapshot]
}

// EventSourceGauges is what one completed reconcile pass saw of the sources,
// by pool (internal/engine's PassGauges).
type EventSourceGauges struct {
	// Instances is by pool and instance state.
	Instances     map[[2]string]int
	Wanted        map[string]int
	RevokePending map[string]int
	// UnknownEnds is by pool and end reason.
	UnknownEnds map[[2]string]int
	HistoryHigh int
}

type esEngineInstruments struct {
	pauses        metric.Int64Counter
	actions       metric.Int64Counter
	missing       metric.Int64Counter
	revokeIgnored metric.Int64Counter
	continuations metric.Int64Counter
	doorRequests  metric.Int64Counter
	doorDuration  metric.Float64Histogram
	// twin is the pause count's operator twin, recorded on the default sink
	// alone.
	twin metric.Int64Counter
}

// NewEventSourceEngineMetrics builds the instruments over the default sink
// p; route says where a namespace's records go.
func NewEventSourceEngineMetrics(p *Providers, route GCRouter, logger *slog.Logger) *EventSourceEngineMetrics {
	m := &EventSourceEngineMetrics{}
	m.sinks = newAreaSinks(p, route, "event source", logger, func(sink *Providers) (*esEngineInstruments, error) {
		meter := meterFor(sink)
		var inst esEngineInstruments
		var errs []error
		counter := func(name, unit, desc string) metric.Int64Counter {
			c, err := meter.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
			errs = append(errs, err)
			return c
		}
		inst.pauses = counter(EventSourcePausesMetric, "{pause}", "Pauses OrkStack wrote itself, by code.")
		inst.twin = counter(DeploymentEventSourcePausesMetric, "{pause}", "Pauses OrkStack wrote itself, by code, for every namespace.")
		inst.actions = counter(EventSourceReconcileActionsMetric, "{action}", "What this replica's reconcile passes did, by rule.")
		inst.continuations = counter(DeploymentEventSourceContinuationsMetric, "{continuation}", "Continuations of a source's workflow, by how each came.")
		inst.revokeIgnored = counter(EventSourceRevokeIgnoredMetric, "{signal}", "Revoked observations this engine did not relay: no slot of the source runs the save they name.")
		inst.missing = counter(DeploymentEventSourceDocumentMissingMetric, "{load}", "Loads of a source's workflow that found its document missing.")
		inst.doorRequests = counter(DeploymentEventSourceDoorRequestsMetric, "{request}", "Calls of the event-source host service answered, by RPC and disposition.")
		var err error
		inst.doorDuration, err = meter.Float64Histogram(DeploymentEventSourceDoorDurationMetric, metric.WithUnit("s"),
			metric.WithDescription("Seconds each call of the event-source host service took."), metric.WithExplicitBucketBoundaries(acceptBuckets...))
		errs = append(errs, err)
		// A source's state goes to its namespace's sink, as its pauses do.
		errs = append(errs, m.buildStateGauge(meter, sink))
		if sink == p {
			errs = append(errs, m.buildGauges(meter), m.buildStateTwins(meter))
			// The age is the replica's own, so it is the default sink's alone.
			_, err = meter.Float64ObservableGauge(EventSourceReconcileAgeMetric, metric.WithUnit("s"),
				metric.WithDescription("Seconds since this replica last completed a reconcile pass."),
				metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
					if at := m.walked.Load(); at != 0 {
						o.Observe(time.Since(time.Unix(0, at)).Seconds())
					}
					return nil
				}))
			errs = append(errs, err)
		}
		if err := errors.Join(errs...); err != nil {
			return nil, err
		}
		return &inst, nil
	})
	return m
}

// buildGauges registers the pass's gauges, read from its last snapshot at
// each collection: none before the first pass completed.
func (m *EventSourceEngineMetrics) buildGauges(meter metric.Meter) error {
	gauge := func(name, unit, desc string, observe func(g *EventSourceGauges, o metric.Int64Observer)) error {
		_, err := meter.Int64ObservableGauge(name, metric.WithUnit(unit), metric.WithDescription(desc),
			metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
				if g := m.gauges.Load(); g != nil {
					observe(g, o)
				}
				return nil
			}))
		return err
	}
	pool := func(p string) attribute.KeyValue { return attribute.String(AttrPool, p) }
	return errors.Join(
		gauge(DeploymentEventSourceInstancesMetric, "{instance}", "Instances of event sources per pool, by state, as the cluster reports them.",
			func(g *EventSourceGauges, o metric.Int64Observer) {
				for k, n := range g.Instances {
					o.Observe(int64(n), metric.WithAttributes(pool(k[0]), attribute.String(AttrESInstanceState, k[1])))
				}
			}),
		gauge(DeploymentEventSourceInstancesWantedMetric, "{instance}", "Instances of event sources that should be running, per pool.",
			func(g *EventSourceGauges, o metric.Int64Observer) {
				for p, n := range g.Wanted {
					o.Observe(int64(n), metric.WithAttributes(pool(p)))
				}
			}),
		gauge(DeploymentEventSourceRevokePendingMetric, "{source}", "Sources whose workflow holds a revoke observation, per pool.",
			func(g *EventSourceGauges, o metric.Int64Observer) {
				for p, n := range g.RevokePending {
					o.Observe(int64(n), metric.WithAttributes(pool(p)))
				}
			}),
		gauge(DeploymentEventSourceUnknownEndsMetric, "{source}", "Sources whose workflow met an end it did not know in the last day, per pool and reason.",
			func(g *EventSourceGauges, o metric.Int64Observer) {
				for k, n := range g.UnknownEnds {
					o.Observe(int64(n), metric.WithAttributes(pool(k[0]), attribute.String(AttrESReason, k[1])))
				}
			}),
		gauge(DeploymentEventSourceHistoryHighMetric, "{source}", "Sources whose workflow's history is past twice its budget.",
			func(g *EventSourceGauges, o metric.Int64Observer) { o.Observe(int64(g.HistoryHigh)) }),
		hostsGauge(meter, func(k [3]string, n int, o metric.Int64Observer) {
			o.Observe(int64(n), metric.WithAttributes(pool(k[0]), attribute.String(AttrOrkerFit, k[1]), attribute.String(AttrOrkerMetrics, k[2])))
		}, m),
	)
}

// SourceHosts keeps the last inventory read's source hosts; nil where it
// could not read, which reports no series until one can.
func (m *EventSourceEngineMetrics) SourceHosts(hosts map[[3]string]int) {
	if m == nil {
		return
	}
	if hosts == nil {
		m.hosts.Store(nil)
	} else {
		m.hosts.Store(&hosts)
	}
	m.sinks.forDefault()
}

// hostsGauge registers the source-host gauge, read from the last inventory
// read at each collection.
func hostsGauge(meter metric.Meter, observe func(k [3]string, n int, o metric.Int64Observer), m *EventSourceEngineMetrics) error {
	_, err := meter.Int64ObservableGauge(DeploymentEventSourceSourceHostsMetric, metric.WithUnit("{orker}"),
		metric.WithDescription("Source hosts in the inventory per pool, by whether each is fit to host and exports metrics."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			if hosts := m.hosts.Load(); hosts != nil {
				for k, n := range *hosts {
					observe(k, n, o)
				}
			}
			return nil
		}))
	return err
}

// Gauges keeps what a completed pass saw, for the gauges' next collection.
func (m *EventSourceEngineMetrics) Gauges(g EventSourceGauges) {
	if m == nil {
		return
	}
	m.gauges.Store(&g)
	// The gauges are registered with the default sink's instruments, which
	// are built on their first use.
	m.sinks.forDefault()
}

// closed reports whether value is one of set, and logs once when it is not.
func (m *EventSourceEngineMetrics) closed(label, value string, set []string) bool {
	if slices.Contains(set, value) {
		return true
	}
	m.sinks.warnOnce(label+":"+value, "an event-source "+label+" outside the metric contract is not recorded", label, value)
	return false
}

// Door counts one answered call of the host service: rpc is the RPC's short
// name, disposition its answer's, refused for a guard's refusal.
func (m *EventSourceEngineMetrics) Door(ctx context.Context, rpc, disposition string, took time.Duration) {
	if m == nil || !m.closed("rpc", rpc, esDoorRPCs) || !m.closed("disposition", disposition, esDoorAnswers) {
		return
	}
	if inst, ok := m.sinks.forDefault(); ok {
		ctx = context.WithoutCancel(ctx)
		inst.doorRequests.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrESDoorRPC, rpc), attribute.String(AttrESDoorDisposition, disposition)))
		inst.doorDuration.Record(ctx, took.Seconds(), metric.WithAttributes(attribute.String(AttrESDoorRPC, rpc)))
	}
}

// Pause counts a pause OrkStack wrote itself on a source running uses.
func (m *EventSourceEngineMetrics) Pause(ctx context.Context, namespace, name, uses, code string) {
	if m == nil || !m.closed("pause code", code, esPauseCodes) {
		return
	}
	image := sourcehost.ImageLabel(uses)
	ctx = context.WithoutCancel(ctx)
	if inst, ok := m.sinks.forNamespace(ctx, namespace); ok {
		inst.pauses.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrNamespace, namespace), attribute.String(AttrESName, name),
			attribute.String(AttrESImage, image), attribute.String(AttrESPauseCode, code)))
	}
	if inst, ok := m.sinks.forDefault(); ok {
		inst.twin.Add(ctx, 1, metric.WithAttributes(attribute.String(AttrESImage, image), attribute.String(AttrESPauseCode, code)))
	}
}

// ReconcileAction counts one thing a walk did; cause is given only where
// what is handover_withheld.
func (m *EventSourceEngineMetrics) ReconcileAction(what, cause string) {
	if m == nil || !m.closed("reconcile action", what, esReconcileWhats) {
		return
	}
	attrs := []attribute.KeyValue{attribute.String(AttrESReconcileWhat, what)}
	switch {
	case what == "handover_withheld":
		if !m.closed("reconcile cause", cause, esReconcileCauses) {
			return
		}
		attrs = append(attrs, attribute.String(AttrESReconcileCause, cause))
	case cause != "":
		m.sinks.warnOnce("cause on "+what, "a reconcile cause is counted only on handover_withheld", "what", what, "cause", cause)
		return
	}
	if inst, ok := m.sinks.forDefault(); ok {
		inst.actions.Add(context.Background(), 1, metric.WithAttributes(attrs...))
	}
}

// Walked keeps that this replica completed a reconcile pass at at. The
// reconcile age is reported from the first one on.
func (m *EventSourceEngineMetrics) Walked(at time.Time) {
	if m == nil {
		return
	}
	m.walked.Store(at.UnixNano())
	// The age's callback is registered with the default sink's instruments,
	// which are built on their first use.
	m.sinks.forDefault()
}

// Continuation counts a continuation of a source's workflow by how it came.
func (m *EventSourceEngineMetrics) Continuation(how string) {
	if m == nil || !m.closed("continuation", how, esContinuations) {
		return
	}
	if inst, ok := m.sinks.forDefault(); ok {
		inst.continuations.Add(context.Background(), 1, metric.WithAttributes(attribute.String(AttrESContinuationHow, how)))
	}
}

// DocumentMissing counts a load that found its source's document missing.
func (m *EventSourceEngineMetrics) DocumentMissing() {
	if m == nil {
		return
	}
	if inst, ok := m.sinks.forDefault(); ok {
		inst.missing.Add(context.Background(), 1)
	}
}

// RevokeIgnored counts a revoked observation this engine did not relay,
// because no slot or replacement of the source runs the digest and save it
// names, by the source's pool.
func (m *EventSourceEngineMetrics) RevokeIgnored(pool string) {
	if m == nil {
		return
	}
	if inst, ok := m.sinks.forDefault(); ok {
		inst.revokeIgnored.Add(context.Background(), 1, metric.WithAttributes(attribute.String(AttrPool, pool)))
	}
}
