package artifacts

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A grant may list the event sources whose instances use it, each a
// source's name and the Orkflow it binds; a grant lists Orkflows, sources or
// both, never neither, and no entry is a wildcard.
func TestCheckPolicy_GrantEventSources(t *testing.T) {
	policy := func(g Grant) NamespacePolicy {
		p := testPolicy()
		p.Grants = map[string]Grant{"orders": g}
		p.Generation, p.ChangedAt = 1, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		return p
	}
	base := Grant{Provider: "aws", Principal: "arn:aws:iam::1:role/r"}
	many := make([]GrantEventSource, 65)
	for i := range many {
		many[i] = GrantEventSource{Source: fmt.Sprintf("s%d", i), Orkflow: "ingest"}
	}
	for _, tc := range []struct {
		name    string
		sources []GrantEventSource
		flows   []string
		refused string
	}{
		{name: "sources only", sources: []GrantEventSource{{Source: "orders", Orkflow: "ingest"}}},
		{name: "a shared Orkflow", sources: []GrantEventSource{{Source: "orders", Orkflow: "platform/ingest"}}},
		{name: "both", sources: []GrantEventSource{{Source: "orders", Orkflow: "ingest"}}, flows: []string{"deploy"}},
		{name: "neither", refused: "Orkflows or event sources"},
		{name: "a wildcard Orkflow", sources: []GrantEventSource{{Source: "orders", Orkflow: "*"}}, refused: "event source"},
		{name: "a wildcard source", sources: []GrantEventSource{{Source: "*", Orkflow: "ingest"}}, refused: "event source"},
		{name: "no Orkflow", sources: []GrantEventSource{{Source: "orders"}}, refused: "event source"},
		{name: "twice", sources: []GrantEventSource{{Source: "orders", Orkflow: "ingest"}, {Source: "orders", Orkflow: "ingest"}}, refused: "twice"},
		{name: "too many", sources: many, refused: "65"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := base
			g.EventSources, g.Orkflows = tc.sources, tc.flows
			why := checkPolicy(policy(g))
			if tc.refused == "" && why != "" {
				t.Fatalf("refused: %s", why)
			}
			if tc.refused != "" && !strings.Contains(why, tc.refused) {
				t.Fatalf("checkPolicy = %q; want it to say %q", why, tc.refused)
			}
			if why == "" {
				raw, err := encodePolicy(policy(g))
				if err != nil {
					t.Fatal(err)
				}
				back, err := decodePolicy(raw)
				if err != nil || len(back.Grants["orders"].EventSources) != len(tc.sources) {
					t.Fatalf("round trip = %+v, %v", back.Grants["orders"], err)
				}
			}
		})
	}
}
