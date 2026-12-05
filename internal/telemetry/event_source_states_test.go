package telemetry

import (
	"context"
	"testing"
)

// TestEventSourceStates_ReportTheLastDerivation: nothing is reported before
// a derivation; after one, each source has 1 for its state and 0 for the
// others on its namespace's sink, and none on another; a namespace whose
// records are dropped reports no source series, though its sources are
// counted in the twin; a source in no state, or in one outside the closed
// set, is in no series; the twin counts the sources of each image in every
// state, 0 included, and the unapplied gauge every why.
func TestEventSourceStates_ReportTheLastDerivation(t *testing.T) {
	p, reader := areaProviders(t)
	other, otherReader := areaProviders(t)
	route := func(_ context.Context, namespace string) (*Providers, bool) {
		switch namespace {
		case "acme":
			return p, true
		case "beta":
			return other, true
		}
		return nil, false
	}
	m := NewEventSourceEngineMetrics(p, route, discardLogger())
	m.Gauges(EventSourceGauges{})
	for _, name := range []string{EventSourceStateMetric, DeploymentEventSourceStateMetric, DeploymentEventSourceSourcesUnappliedMetric} {
		if pts := collectGC(t, reader)[name]; len(pts) != 0 {
			t.Fatalf("%s is reported before a derivation: %v", name, pts)
		}
	}

	unapplied := map[string]int{ESUnappliedBlocked: 2}
	m.States(t.Context(), EventSourceStates{Unapplied: unapplied, Sources: []EventSourceStateSample{
		{Namespace: "acme", Name: "orders", Uses: "ghcr.io/acme/s:1", State: ESStateActive},
		{Namespace: "beta", Name: "billing", Uses: "ghcr.io/acme/s:1", State: ESStateWaiting},
		{Namespace: "hidden", Name: "audit", Uses: "ghcr.io/acme/s:1", State: ESStateActive},
		{Namespace: "acme", Name: "going", Uses: "ghcr.io/acme/s:1"},
		{Namespace: "acme", Name: "odd", Uses: "ghcr.io/acme/s:1", State: "held"},
	}})

	points := collectGC(t, reader)
	if n := len(points[EventSourceStateMetric]); n != len(ESStates) {
		t.Errorf("the default sink has %d state series, want %d: orders' alone", n, len(ESStates))
	}
	for _, state := range ESStates {
		want := 0.0
		if state == ESStateActive {
			want = 1
		}
		labels := map[string]string{AttrNamespace: "acme", AttrESName: "orders", AttrESImage: "other", AttrESState: state}
		if got := value(t, points, EventSourceStateMetric, labels); got != want {
			t.Errorf("orders %s = %v, want %v", state, got, want)
		}
	}
	otherPoints := collectGC(t, otherReader)
	if got := value(t, otherPoints, EventSourceStateMetric, map[string]string{AttrNamespace: "beta", AttrESName: "billing", AttrESImage: "other", AttrESState: ESStateWaiting}); got != 1 {
		t.Errorf("billing on beta's sink: waiting = %v, want 1", got)
	}
	if n := len(otherPoints[EventSourceStateMetric]); n != len(ESStates) {
		t.Errorf("beta's sink has %d state series, want %d", n, len(ESStates))
	}
	if pts := otherPoints[DeploymentEventSourceStateMetric]; len(pts) != 0 {
		t.Errorf("a twin reached a namespace's sink: %v", pts)
	}

	if n := len(points[DeploymentEventSourceStateMetric]); n != len(ESStates) {
		t.Errorf("the twin has %d series, want every state of the one image", n)
	}
	for state, want := range map[string]float64{ESStateActive: 2, ESStateWaiting: 1, ESStateStarting: 0, ESStatePaused: 0} {
		if got := value(t, points, DeploymentEventSourceStateMetric, map[string]string{AttrESImage: "other", AttrESState: state}); got != want {
			t.Errorf("twin %s = %v, want %v", state, got, want)
		}
	}
	if n := len(points[DeploymentEventSourceSourcesUnappliedMetric]); n != len(ESUnappliedWhys) {
		t.Errorf("unapplied has %d series, want every why", n)
	}
	if got := value(t, points, DeploymentEventSourceSourcesUnappliedMetric, map[string]string{AttrESUnappliedWhy: ESUnappliedBlocked}); got != 2 {
		t.Errorf("blocked = %v, want 2", got)
	}
	if got := value(t, points, DeploymentEventSourceSourcesUnappliedMetric, map[string]string{AttrESUnappliedWhy: ESUnappliedDeleting}); got != 0 {
		t.Errorf("deleting = %v, want 0", got)
	}

	// A source no longer derived is no longer reported.
	m.States(t.Context(), EventSourceStates{})
	if pts := collectGC(t, reader)[EventSourceStateMetric]; len(pts) != 0 {
		t.Errorf("a source gone from the derivation is still reported: %v", pts)
	}

	var none *EventSourceEngineMetrics
	none.States(t.Context(), EventSourceStates{})
}
