package telemetry

import (
	"context"
	"errors"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/orkstack/orkstack/internal/orker/sourcehost"
)

// The state gauges of the event sources (docs/DEPLOY.md, "Event-source
// metrics"; events/09 §2, §2.1): each source's state as this replica last
// derived it, how many sources are in each, and why sources' instances are
// not what their documents ask for.
const (
	EventSourceStateMetric                      = "ork.event_source.state"
	DeploymentEventSourceStateMetric            = "ork.deployment.event_source.state"
	DeploymentEventSourceSourcesUnappliedMetric = "ork.deployment.event_source.sources_unapplied"

	AttrESState        = "ork.event_source.state"
	AttrESUnappliedWhy = "ork.event_source.unapplied.why"
)

// The states a source is reported in. HELD is in the read API and nothing
// derives it yet, so it is not one; DISABLED and DELETING are none
// (events/09 §3).
const (
	ESStateActive      = "active"
	ESStateStarting    = "starting"
	ESStateWaiting     = "waiting"
	ESStatePaused      = "paused"
	ESStateInvalid     = "invalid"
	ESStateUnreachable = "unreachable"
)

// ESStates is the state label's closed set.
var ESStates = []string{ESStateActive, ESStateStarting, ESStateWaiting, ESStatePaused, ESStateInvalid, ESStateUnreachable}

// Why a source's instances are not what its document asks for.
const (
	ESUnappliedRevisionFailed    = "revision_failed"
	ESUnappliedWaitingForRoom    = "waiting_for_room"
	ESUnappliedRetrying          = "retrying"
	ESUnappliedNotConverged      = "not_converged"
	ESUnappliedHandoverPending   = "handover_pending"
	ESUnappliedBlocked           = "blocked"
	ESUnappliedDeleting          = "deleting"
	ESUnappliedDeletedReappeared = "deleted_reappeared"
)

// ESUnappliedWhys is the why label's closed set.
var ESUnappliedWhys = []string{ESUnappliedRevisionFailed, ESUnappliedWaitingForRoom, ESUnappliedRetrying, ESUnappliedNotConverged,
	ESUnappliedHandoverPending, ESUnappliedBlocked, ESUnappliedDeleting, ESUnappliedDeletedReappeared}

// EventSourceStates is one derivation of the sources' states, from one
// reconcile walk.
type EventSourceStates struct {
	Sources []EventSourceStateSample
	// Unapplied counts the sources by why, a source once for each why that
	// is so of it.
	Unapplied map[string]int
}

// EventSourceStateSample is one source's state; "" where it is in none of
// ESStates.
type EventSourceStateSample struct {
	Namespace, Name, Uses, State string
}

// esStateSnapshot is what the state gauges report: the last derivation,
// immutable once stored.
type esStateSnapshot struct {
	// bySink is each sink's sources, as their series' attributes.
	bySink map[*Providers][]esStateSeries
	// twin counts the sources by image and state.
	twin      map[[2]string]int
	unapplied map[string]int
}

type esStateSeries struct {
	namespace, name, image, state string
}

// States keeps one derivation of the sources' states, for the gauges' next
// collection. Each namespace is routed here, which may build its sink's
// instruments; the gauges read only the stored snapshot.
func (m *EventSourceEngineMetrics) States(ctx context.Context, s EventSourceStates) {
	if m == nil {
		return
	}
	snap := &esStateSnapshot{bySink: map[*Providers][]esStateSeries{}, twin: map[[2]string]int{}, unapplied: map[string]int{}}
	for _, why := range ESUnappliedWhys {
		snap.unapplied[why] = s.Unapplied[why]
	}
	images := []string{sourcehost.ImageLabel("")}
	sinks := map[string]*Providers{}
	for _, src := range s.Sources {
		image := sourcehost.ImageLabel(src.Uses)
		if !slices.Contains(images, image) {
			images = append(images, image)
		}
		if src.State == "" || !m.closed("state", src.State, ESStates) {
			continue
		}
		snap.twin[[2]string{image, src.State}]++
		sink, seen := sinks[src.Namespace]
		if !seen {
			sink, _ = m.sinks.sinkFor(ctx, src.Namespace)
			sinks[src.Namespace] = sink
		}
		if sink != nil {
			snap.bySink[sink] = append(snap.bySink[sink], esStateSeries{src.Namespace, src.Name, image, src.State})
		}
	}
	for _, image := range images {
		for _, state := range ESStates {
			snap.twin[[2]string{image, state}] += 0
		}
	}
	m.states.Store(snap)
	m.sinks.forDefault()
}

// buildStateGauge registers one sink's state gauge, which reports the
// sources of the namespaces routed to that sink: 1 for the state each is in,
// 0 for the others.
func (m *EventSourceEngineMetrics) buildStateGauge(meter metric.Meter, sink *Providers) error {
	_, err := meter.Int64ObservableGauge(EventSourceStateMetric, metric.WithUnit("{source}"),
		metric.WithDescription("1 for the state an event source is in, as this replica last derived it, 0 for the others."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			snap := m.states.Load()
			if snap == nil {
				return nil
			}
			for _, s := range snap.bySink[sink] {
				for _, state := range ESStates {
					var v int64
					if state == s.state {
						v = 1
					}
					o.Observe(v, metric.WithAttributes(attribute.String(AttrNamespace, s.namespace), attribute.String(AttrESName, s.name),
						attribute.String(AttrESImage, s.image), attribute.String(AttrESState, state)))
				}
			}
			return nil
		}))
	return err
}

// buildStateTwins registers the default sink's count of sources by state and
// by why they are not applied.
func (m *EventSourceEngineMetrics) buildStateTwins(meter metric.Meter) error {
	_, err1 := meter.Int64ObservableGauge(DeploymentEventSourceStateMetric, metric.WithUnit("{source}"),
		metric.WithDescription("Event sources this replica derives in each state, by image."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			if snap := m.states.Load(); snap != nil {
				for k, n := range snap.twin {
					o.Observe(int64(n), metric.WithAttributes(attribute.String(AttrESImage, k[0]), attribute.String(AttrESState, k[1])))
				}
			}
			return nil
		}))
	_, err2 := meter.Int64ObservableGauge(DeploymentEventSourceSourcesUnappliedMetric, metric.WithUnit("{source}"),
		metric.WithDescription("Event sources whose instances are not what their documents ask for, by why."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			if snap := m.states.Load(); snap != nil {
				for why, n := range snap.unapplied {
					o.Observe(int64(n), metric.WithAttributes(attribute.String(AttrESUnappliedWhy, why)))
				}
			}
			return nil
		}))
	return errors.Join(err1, err2)
}
