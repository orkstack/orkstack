package telemetry

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/metriccatalog"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// esEngineContract is each row of events/09 §2 and §2.1 the engine measures,
// as its kind, unit and Prometheus series.
var esEngineContract = []esInstrument{
	{EventSourcePausesMetric, "Int64Counter", "{pause}", "ork_event_source_pauses_total", nil, false},
	{EventSourceReconcileAgeMetric, "Float64ObservableGauge", "s", "ork_event_source_reconcile_age_seconds", nil, false},
	{EventSourceReconcileActionsMetric, "Int64Counter", "{action}", "ork_event_source_reconcile_actions_total", nil, false},
	{EventSourceRevokeIgnoredMetric, "Int64Counter", "{signal}", "ork_event_source_revoke_ignored_total", nil, false},
	{DeploymentEventSourcePausesMetric, "Int64Counter", "{pause}", "ork_deployment_event_source_pauses_total", nil, true},
	{DeploymentEventSourceDocumentMissingMetric, "Int64Counter", "{load}", "ork_deployment_event_source_document_missing_total", nil, true},
	{DeploymentEventSourceContinuationsMetric, "Int64Counter", "{continuation}", "ork_deployment_event_source_continuations_total", nil, true},
	{DeploymentEventSourceInstancesMetric, "Int64ObservableGauge", "{instance}", "ork_deployment_event_source_instances", nil, true},
	{DeploymentEventSourceInstancesWantedMetric, "Int64ObservableGauge", "{instance}", "ork_deployment_event_source_instances_wanted", nil, true},
	{DeploymentEventSourceRevokePendingMetric, "Int64ObservableGauge", "{source}", "ork_deployment_event_source_revoke_pending", nil, true},
	{DeploymentEventSourceUnknownEndsMetric, "Int64ObservableGauge", "{source}", "ork_deployment_event_source_unknown_end_reasons", nil, true},
	{DeploymentEventSourceHistoryHighMetric, "Int64ObservableGauge", "{source}", "ork_deployment_event_source_sources_history_high", nil, true},
	{DeploymentEventSourceSourceHostsMetric, "Int64ObservableGauge", "{orker}", "ork_deployment_event_source_source_hosts", nil, true},
	{DeploymentEventSourceDoorRequestsMetric, "Int64Counter", "{request}", "ork_deployment_event_source_door_requests_total", nil, true},
	{DeploymentEventSourceDoorDurationMetric, "Float64Histogram", "s", "ork_deployment_event_source_door_duration_seconds_bucket", nil, true},
	{EventSourceStateMetric, "Int64ObservableGauge", "{source}", "ork_event_source_state", nil, false},
	{DeploymentEventSourceStateMetric, "Int64ObservableGauge", "{source}", "ork_deployment_event_source_state", nil, true},
	{DeploymentEventSourceSourcesUnappliedMetric, "Int64ObservableGauge", "{source}", "ork_deployment_event_source_sources_unapplied", nil, true},
}

// TestEventSourceEngineInstruments_AreTheContracts: every event-source
// instrument the engine creates is the contract's, by name, kind and unit,
// and exports under the series name the contract gives (events/09 §2, §2.1,
// §3.1); none other of the event sources is created here, the Orker's being
// TestSourceInstruments_AreTheContracts'.
func TestEventSourceEngineInstruments_AreTheContracts(t *testing.T) {
	rec := metriccatalog.NewRecorder()
	m := NewEventSourceEngineMetrics(&Providers{Meter: rec}, nil, discardLogger())
	if _, ok := m.sinks.forDefault(); !ok {
		t.Fatal("the engine's instruments were not built")
	}
	built := map[string]metriccatalog.Instrument{}
	for _, in := range rec.Instruments() {
		built[in.Name] = in
	}
	prom := metriccatalog.PrometheusNames(t, rec.Instruments())
	for _, want := range esEngineContract {
		got, ok := built[want.name]
		if !ok {
			t.Errorf("%s is not created", want.name)
			continue
		}
		if got.Method != want.method || got.Unit != want.unit {
			t.Errorf("%s is %s in %q; the contract says %s in %q", want.name, got.Method, got.Unit, want.method, want.unit)
		}
		if !prom[want.prom] {
			t.Errorf("%s does not export as %s", want.name, want.prom)
		}
	}
	for name := range built {
		known := false
		for _, r := range esEngineContract {
			known = known || r.name == name
		}
		if !known && (strings.HasPrefix(name, "ork.event_source.") || strings.HasPrefix(name, "ork.deployment.event_source.")) {
			t.Errorf("%s is created and the engine's contract does not name it", name)
		}
	}
}

// TestEventSourceEngineMetrics_CountsWithClosedLabels: each record lands
// under the contract's labels, a value outside a closed set is not recorded,
// a pause reaches its namespace's sink and its twin the default one with no
// namespace, and a nil one records nothing.
func TestEventSourceEngineMetrics_CountsWithClosedLabels(t *testing.T) {
	p, reader := areaProviders(t)
	m := NewEventSourceEngineMetrics(p, nil, discardLogger())
	ctx := context.Background()

	m.Door(ctx, "offer", "accepted", 20*time.Millisecond)
	m.Door(ctx, "offer", "accepted", 30*time.Millisecond)
	m.Door(ctx, "confirm", "refused", time.Millisecond)
	m.Door(ctx, "subscribe", "ok", time.Millisecond)
	m.Door(ctx, "offer", "maybe", time.Millisecond)
	m.Pause(ctx, "acme", "orders", "nats", eventsources.PauseRefused)
	m.Pause(ctx, "acme", "billing", "ghcr.io/acme/source:1", eventsources.PauseRefused)
	m.Pause(ctx, "acme", "orders", "nats", "EVENT_SOURCE_BORED")
	m.ReconcileAction("described", "")
	m.ReconcileAction("handover_withheld", "count")
	m.ReconcileAction("handover_withheld", "weather")
	m.ReconcileAction("described", "count")
	m.ReconcileAction("removed", "")
	m.DocumentMissing()
	m.RevokeIgnored("gpu")
	m.Continuation("idle")
	m.Continuation("purged")

	points := collectGC(t, reader)
	for _, c := range []struct {
		name   string
		labels map[string]string
		want   float64
	}{
		{DeploymentEventSourceDoorRequestsMetric, map[string]string{AttrESDoorRPC: "offer", AttrESDoorDisposition: "accepted"}, 2},
		{DeploymentEventSourceDoorRequestsMetric, map[string]string{AttrESDoorRPC: "confirm", AttrESDoorDisposition: "refused"}, 1},
		{DeploymentEventSourceDoorDurationMetric, map[string]string{AttrESDoorRPC: "offer"}, 2},
		{EventSourcePausesMetric, map[string]string{AttrNamespace: "acme", AttrESName: "orders", AttrESImage: "nats", AttrESPauseCode: eventsources.PauseRefused}, 1},
		{EventSourcePausesMetric, map[string]string{AttrNamespace: "acme", AttrESName: "billing", AttrESImage: "other", AttrESPauseCode: eventsources.PauseRefused}, 1},
		{DeploymentEventSourcePausesMetric, map[string]string{AttrESImage: "nats", AttrESPauseCode: eventsources.PauseRefused}, 1},
		{DeploymentEventSourcePausesMetric, map[string]string{AttrESImage: "other", AttrESPauseCode: eventsources.PauseRefused}, 1},
		{EventSourceReconcileActionsMetric, map[string]string{AttrESReconcileWhat: "described"}, 1},
		{EventSourceReconcileActionsMetric, map[string]string{AttrESReconcileWhat: "handover_withheld", AttrESReconcileCause: "count"}, 1},
		{DeploymentEventSourceDocumentMissingMetric, map[string]string{}, 1},
		{EventSourceRevokeIgnoredMetric, map[string]string{AttrPool: "gpu"}, 1},
		{DeploymentEventSourceContinuationsMetric, map[string]string{AttrESContinuationHow: "idle"}, 1},
	} {
		if got := value(t, points, c.name, c.labels); got != c.want {
			t.Errorf("%s %v = %v, want %v", c.name, c.labels, got, c.want)
		}
	}
	for name, want := range map[string]int{DeploymentEventSourceDoorRequestsMetric: 2, EventSourcePausesMetric: 2,
		EventSourceReconcileActionsMetric: 2, DeploymentEventSourceContinuationsMetric: 1} {
		if n := len(points[name]); n != want {
			t.Errorf("%s has %d series, want %d: a value outside its closed set is never recorded: %v", name, n, want, points[name])
		}
	}
	if _, ok := points[EventSourceReconcileAgeMetric]; ok {
		t.Errorf("the reconcile age is reported before a pass completed: %v", points[EventSourceReconcileAgeMetric])
	}

	var none *EventSourceEngineMetrics
	none.Door(ctx, "offer", "ok", 0)
	none.Pause(ctx, "acme", "orders", "nats", eventsources.PauseRefused)
	none.ReconcileAction("described", "")
	none.Walked(time.Now())
	none.DocumentMissing()
	none.RevokeIgnored("main")
	none.Continuation("idle")
}

// TestEventSourceEngineMetrics_ReconcileAgeFromTheFirstPass: no age before a
// pass completed, then the seconds since the last one.
func TestEventSourceEngineMetrics_ReconcileAgeFromTheFirstPass(t *testing.T) {
	p, reader := areaProviders(t)
	m := NewEventSourceEngineMetrics(p, nil, discardLogger())
	m.Door(context.Background(), "probe", "ok", 0)
	if points := collectGC(t, reader); len(points[EventSourceReconcileAgeMetric]) != 0 {
		t.Fatalf("an age before the first pass: %v", points[EventSourceReconcileAgeMetric])
	}
	m.Walked(time.Now().Add(-90 * time.Second))
	age := value(t, collectGC(t, reader), EventSourceReconcileAgeMetric, map[string]string{})
	if age < 90 || age > 3600 {
		t.Fatalf("age %v, want about 90 s", age)
	}
}

// TestEventSourceEngineMetrics_APauseGoesOnlyWhereItsNamespaceSays: a
// namespace whose records are dropped loses its pause, never to the default
// sink, and the twin, which carries no namespace, is still counted there.
func TestEventSourceEngineMetrics_APauseGoesOnlyWhereItsNamespaceSays(t *testing.T) {
	p, reader := areaProviders(t)
	m := NewEventSourceEngineMetrics(p, dropAll, discardLogger())
	m.Pause(context.Background(), "acme", "orders", "sqs", eventsources.PauseInstanceFailed)
	points := collectGC(t, reader)
	if n := len(points[EventSourcePausesMetric]); n != 0 {
		t.Fatalf("a dropped namespace's pause reached the default sink: %v", points[EventSourcePausesMetric])
	}
	if got := value(t, points, DeploymentEventSourcePausesMetric, map[string]string{AttrESImage: "sqs", AttrESPauseCode: eventsources.PauseInstanceFailed}); got != 1 {
		t.Fatalf("twin = %v, want 1", got)
	}
}

// TestEventSourceEngineMetrics_GaugesReadTheLastPass: before a pass completed
// the gauges have no series; after, each reads the last pass's snapshot, 0
// included, and a later pass replaces it.
func TestEventSourceEngineMetrics_GaugesReadTheLastPass(t *testing.T) {
	p, reader := areaProviders(t)
	m := NewEventSourceEngineMetrics(p, nil, discardLogger())
	m.Door(context.Background(), "probe", "ok", 0)
	if points := collectGC(t, reader); len(points[DeploymentEventSourceInstancesMetric]) != 0 || len(points[DeploymentEventSourceHistoryHighMetric]) != 0 {
		t.Fatalf("gauges before the first pass: %v", points)
	}
	m.Gauges(EventSourceGauges{
		Instances:     map[[2]string]int{{"main", "running"}: 2, {"main", "pending"}: 0},
		Wanted:        map[string]int{"main": 3},
		RevokePending: map[string]int{"gpu": 1},
		UnknownEnds:   map[[2]string]int{{"main", "other"}: 1},
		HistoryHigh:   0,
	})
	m.SourceHosts(map[[3]string]int{{"main", "true", "false"}: 2})
	points := collectGC(t, reader)
	for _, c := range []struct {
		name   string
		labels map[string]string
		want   float64
	}{
		{DeploymentEventSourceInstancesMetric, map[string]string{AttrPool: "main", AttrESInstanceState: "running"}, 2},
		{DeploymentEventSourceInstancesMetric, map[string]string{AttrPool: "main", AttrESInstanceState: "pending"}, 0},
		{DeploymentEventSourceInstancesWantedMetric, map[string]string{AttrPool: "main"}, 3},
		{DeploymentEventSourceRevokePendingMetric, map[string]string{AttrPool: "gpu"}, 1},
		{DeploymentEventSourceUnknownEndsMetric, map[string]string{AttrPool: "main", AttrESReason: "other"}, 1},
		{DeploymentEventSourceHistoryHighMetric, map[string]string{}, 0},
		{DeploymentEventSourceSourceHostsMetric, map[string]string{AttrPool: "main", AttrOrkerFit: "true", AttrOrkerMetrics: "false"}, 2},
	} {
		if got := value(t, points, c.name, c.labels); got != c.want {
			t.Errorf("%s %v = %v, want %v", c.name, c.labels, got, c.want)
		}
	}
	m.Gauges(EventSourceGauges{Wanted: map[string]int{"main": 1}, HistoryHigh: 4})
	points = collectGC(t, reader)
	if got := value(t, points, DeploymentEventSourceInstancesWantedMetric, map[string]string{AttrPool: "main"}); got != 1 {
		t.Errorf("wanted after a later pass = %v, want 1", got)
	}
	if got := value(t, points, DeploymentEventSourceHistoryHighMetric, map[string]string{}); got != 4 {
		t.Errorf("history high after a later pass = %v, want 4", got)
	}
	if n := len(points[DeploymentEventSourceRevokePendingMetric]); n != 0 {
		t.Errorf("a pool the later pass did not see is still reported: %v", points[DeploymentEventSourceRevokePendingMetric])
	}
	if got := value(t, points, DeploymentEventSourceSourceHostsMetric, map[string]string{AttrPool: "main", AttrOrkerFit: "true", AttrOrkerMetrics: "false"}); got != 2 {
		t.Errorf("the source hosts are kept apart from a pass's snapshot: %v, want 2", got)
	}
	m.SourceHosts(nil)
	if points := collectGC(t, reader); len(points[DeploymentEventSourceSourceHostsMetric]) != 0 {
		t.Errorf("an inventory that could not be read is still reported: %v", points[DeploymentEventSourceSourceHostsMetric])
	}
	var none *EventSourceEngineMetrics
	none.Gauges(EventSourceGauges{})
	none.SourceHosts(nil)
}
