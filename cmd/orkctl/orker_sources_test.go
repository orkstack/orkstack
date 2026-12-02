package main

import (
	"errors"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func hostRow(id, pool string, max, n int32, fit bool) *orkstackv1.Orker {
	return &orkstackv1.Orker{OrkerId: id, Pool: pool, ServiceHost: &orkstackv1.ServiceHost{Fit: fit, MaxInstances: max, Instances: n}}
}

// A cordon or drain of a source host whose instances would have nowhere to
// go is refused, naming the sources that would wait and their delivery
// class; the instances already waiting on the pool count against the room.
func TestEvictionRefusal(t *testing.T) {
	hosted := []hostedSource{{Namespace: "default", Name: "orders", Delivery: orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE, OnHost: 2},
		{Namespace: "default", Name: "audit", Waiting: 1}}
	for _, tc := range []struct {
		name    string
		rows    []*orkstackv1.Orker
		sources []hostedSource
		err     error
		want    string
	}{
		{name: "hosts none", rows: []*orkstackv1.Orker{hostRow("o1", "gpu", 4, 0, true)}},
		{name: "room elsewhere", rows: []*orkstackv1.Orker{hostRow("o1", "gpu", 4, 2, true), hostRow("o2", "gpu", 4, 0, true)}, sources: hosted},
		{name: "the last host of its pool", rows: []*orkstackv1.Orker{hostRow("o1", "gpu", 4, 2, true), hostRow("o3", "main", 4, 0, true)}, sources: hosted,
			want: "default/orders (at-most-once)"},
		{name: "room taken by what already waits", rows: []*orkstackv1.Orker{hostRow("o1", "gpu", 4, 2, true), hostRow("o2", "gpu", 4, 2, true)}, sources: hosted,
			want: "1 instance already waits"},
		{name: "an unfit host is no room", rows: []*orkstackv1.Orker{hostRow("o1", "gpu", 4, 2, true), hostRow("o2", "gpu", 4, 0, false)}, sources: hosted,
			want: "o1 hosts 2 event-source instances"},
		{name: "sources unread", rows: []*orkstackv1.Orker{hostRow("o1", "gpu", 4, 2, true)}, err: errors.New("down"),
			want: "could not be read"},
		{name: "the Orker did not answer", rows: []*orkstackv1.Orker{{OrkerId: "o1", UnavailableReason: "timeout"}},
			want: "did not answer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := evictionRefusal("o1", tc.rows, tc.sources, tc.err)
			if tc.want == "" && got != "" || tc.want != "" && !strings.Contains(got, tc.want) {
				t.Fatalf("%q; want %q", got, tc.want)
			}
			if got != "" && !strings.Contains(got, "--force") {
				t.Fatalf("a refusal does not name --force: %q", got)
			}
		})
	}
}
