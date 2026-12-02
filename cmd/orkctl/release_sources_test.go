package main

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func sourceRow(name, release, pool string, n int32, atMostOnce bool) *orkstackv1.EventSourceHandoverRow {
	d := orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_LEAST_ONCE
	if atMostOnce {
		d = orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE
	}
	return &orkstackv1.EventSourceHandoverRow{Namespace: "default", Name: name, Release: release, Pool: pool, Instances: n, Delivery: d}
}

// The preview before a routing change: how many sources hand over, how many
// are at-most-once, and per pool the slots they need beside what the target
// release's source hosts have free, "at most" what will move.
func TestSourcePreview(t *testing.T) {
	read := &orkstackv1.ListReleasesResponse{Releases: []*orkstackv1.Release{
		{BuildId: "v1", EventSources: 3},
		{BuildId: "v2", Orkers: []*orkstackv1.Orker{{Pool: "gpu", ServiceHost: &orkstackv1.ServiceHost{Fit: true, MaxInstances: 4, Instances: 3}}}},
	}}
	rows := []*orkstackv1.EventSourceHandoverRow{sourceRow("a", "v1", "gpu", 1, false), sourceRow("b", "v1", "gpu", 2, true),
		sourceRow("c", "v2", "gpu", 1, false), sourceRow("d", "v1", "main", 1, false)}
	got := sourcePreview(read, rows, "v2", true)
	for _, want := range []string{
		"3 event sources on releases the deployment will no longer route to hand over to v2",
		"1 of them is at-most-once",
		`pool "gpu": they need 3 instance slots; v2's source hosts have 1 free, so at most 1 moves now`,
		`pool "main": they need 1 instance slot; v2's source hosts have 0 free`,
		"leaves no slot spare",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("preview lacks %q:\n%s", want, got)
		}
	}
	if got := sourcePreview(&orkstackv1.ListReleasesResponse{}, nil, "v2", true); got != "" {
		t.Fatalf("a deployment with no source previews %q", got)
	}
	if got := sourcePreview(read, nil, "v2", false); !strings.Contains(got, "could not be listed") {
		t.Fatalf("rows that could not be read: %q", got)
	}
	uncounted := &orkstackv1.ListReleasesResponse{Releases: []*orkstackv1.Release{{BuildId: "v1", EventSources: -1}, {BuildId: "v2"}}}
	if got := sourcePreview(uncounted, nil, "v2", true); !strings.Contains(got, "could not be counted") || !sourcesElsewhere(uncounted, "v2") {
		t.Fatalf("a count that could not be made: %q", got)
	}
}

func TestHandoverLine(t *testing.T) {
	waiting := sourceRow("a", "v1", "gpu", 1, false)
	waiting.Handover = &orkstackv1.EventSourceHandover{State: orkstackv1.HandoverState_HANDOVER_STATE_WAITING, SlotsNeeded: 1, PoolSlotsFree: 2}
	missing := &orkstackv1.EventSourceHandoverRow{Namespace: "default", Name: "gone", Id: "evs-00000000000000ff", DocumentMissing: true}
	unknown := &orkstackv1.EventSourceHandoverRow{Id: "evs-00000000000000fe", DocumentNotKnown: true}
	for row, want := range map[*orkstackv1.EventSourceHandoverRow]string{
		waiting: "default/a: waiting for its turn and room (needs 1, its pool has 2 free)",
		missing: "evs-00000000000000ff (was default/gone): EVENT_SOURCE_DOCUMENT_MISSING",
		unknown: "evs-00000000000000fe: not known: ask again",
		{Namespace: "default", Name: "b", Handover: &orkstackv1.EventSourceHandover{Detail: "not known: what runs it could not be read just now; ask again"}}: "default/b: not known: what runs it could not be read",
	} {
		if got := handoverLine(row); !strings.Contains(got, want) {
			t.Errorf("%q; want %q", got, want)
		}
	}
}

// A ramp turned down previews the sources that hand back to the current
// release; a ramp up shows the blocker that would refuse it.
func TestRampPreview(t *testing.T) {
	read := &orkstackv1.ListReleasesResponse{Releases: []*orkstackv1.Release{
		{BuildId: "v1", Role: orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT,
			Orkers: []*orkstackv1.Orker{{Pool: "gpu", ServiceHost: &orkstackv1.ServiceHost{Fit: true, MaxInstances: 4}}}},
		{BuildId: "v2", Role: orkstackv1.ReleaseRole_RELEASE_ROLE_RAMPING, EventSources: 1,
			Blockers: []*orkstackv1.ReleaseBlocker{{Kind: orkstackv1.ReleaseBlockerKind_RELEASE_BLOCKER_KIND_SOURCES_NOT_HOSTED, Pool: "gpu", Message: "pool \"gpu\" hosts event-source instances"}}},
		{BuildId: "v0", Role: orkstackv1.ReleaseRole_RELEASE_ROLE_PREVIOUS, EventSources: 5},
	}}
	rows := []*orkstackv1.EventSourceHandoverRow{sourceRow("a", "v2", "gpu", 1, true), sourceRow("old", "v0", "gpu", 1, false)}
	down := rampPreview(read, "v2", 0, rows, true)
	if !strings.Contains(down, "1 event source on releases the deployment will no longer route to hand over to v1") || strings.Contains(down, "old") ||
		!strings.Contains(down, "1 of them is at-most-once") {
		t.Fatalf("down: %q", down)
	}
	up := rampPreview(read, "v2", 10, nil, false)
	if !strings.Contains(up, `pool "gpu" hosts event-source instances`) {
		t.Fatalf("up: %q", up)
	}
	if got := rampPreview(read, "v1", 0, nil, false); got != "" {
		t.Fatalf("a ramp down of a release with no source: %q", got)
	}
}
