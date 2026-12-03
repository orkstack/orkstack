package api

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// unattestedCounts records CountOrkerUnattested; the rest of AuthCounter is
// not asked here.
type unattestedCounts struct {
	AuthCounter
	got []string
}

func (c *unattestedCounts) CountOrkerUnattested(_ context.Context, pool, perm string) {
	c.got = append(c.got, pool+" "+perm)
}

// TestObserveAttestation_CountsAndLogsOncePerHour: under observe, each
// Orker-only permission granted that enforce would refuse is counted by pool
// and permission, and logged once per principal, pool and hour; an attested
// caller, a pool no attested: entry names, and every rung but observe count
// nothing (e63-design.md §5, the observe rung).
func TestObserveAttestation_CountsAndLogsOncePerHour(t *testing.T) {
	policyAt := func(mode authz.AttestationMode) *authz.Policy {
		configured, err := authz.CompileConfiguration(authz.Configuration{OrkerAttestation: mode, Orkers: []authz.OrkerEntry{
			{Subject: "claims:cluster:sub=system:serviceaccount:gpu:orker", Pool: "gpu", Attested: "kubernetes"},
			{Subject: "serviceaccount:orker-static", Pool: "gpu"}, {Subject: "serviceaccount:orker-static", Pool: "main"}}})
		if err != nil {
			t.Fatal(err)
		}
		p, err := authz.Compile(&orkstackv1.AccessDocument{SchemaVersion: 1}, configured, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	static := &authz.Subject{ID: "serviceaccount:orker-static", Kind: "service", Issuer: "serviceaccount", OrkerID: "edge-1"}
	pod := &authz.Subject{ID: "service:cluster:system:serviceaccount:gpu:orker#u1", Kind: "service", Issuer: "cluster",
		AttestedSub: "system:serviceaccount:gpu:orker", Attestor: "kubernetes", OrkerID: "cluster/gpu/orker-0/u1"}
	now := time.Unix(1_800_000_000, 0)
	var lines bytes.Buffer
	counts := &unattestedCounts{}
	a := &AccessControl{Counter: counts, Logger: slog.New(slog.NewTextHandler(&lines, nil)), Now: func() time.Time { return now }}
	observe := policyAt(authz.AttestationObserve)
	mint := authz.PermIdentityTokenMint
	for range 3 {
		a.observeAttestation(context.Background(), observe, static, mint, authz.Resource{Pool: "gpu"})
	}
	a.observeAttestation(context.Background(), observe, pod, mint, authz.Resource{Pool: "gpu"})
	a.observeAttestation(context.Background(), observe, static, mint, authz.Resource{Pool: "main"})
	a.observeAttestation(context.Background(), policyAt(authz.AttestationOff), static, mint, authz.Resource{Pool: "gpu"})
	if strings.Join(counts.got, ";") != "gpu identity.token.mint;gpu identity.token.mint;gpu identity.token.mint" {
		t.Fatalf("counted %v; want the static Orker's three mints at gpu alone", counts.got)
	}
	if n := strings.Count(lines.String(), "level=WARN"); n != 1 || !strings.Contains(lines.String(), "serviceaccount:orker-static") ||
		!strings.Contains(lines.String(), "pool=gpu") {
		t.Fatalf("%d lines; want one naming the principal and the pool:\n%s", n, &lines)
	}
	now = now.Add(time.Hour)
	a.observeAttestation(context.Background(), observe, static, mint, authz.Resource{Pool: "gpu"})
	if n := strings.Count(lines.String(), "level=WARN"); n != 2 {
		t.Fatalf("an hour later, %d lines; want a second", n)
	}

	// The event-source host's held check counts as the mint does.
	configured, err := authz.CompileConfiguration(authz.Configuration{OrkerAttestation: authz.AttestationObserve, Orkers: []authz.OrkerEntry{
		{Subject: "claims:cluster:sub=system:serviceaccount:gpu:orker", Pool: "gpu", Attested: "kubernetes"},
		{Subject: "serviceaccount:orker-static", Pool: "gpu"}}})
	if err != nil {
		t.Fatal(err)
	}
	counts.got = nil
	held := HeldAccess(NewPolicyCache(artifacts.NewAccessStoreOn(artifacts.NewMemoryCAS()), PolicyCacheOptions{Configured: configured}), a)
	decide, err := held.Read(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !decide(static, authz.PermEventSourceHost, "gpu") || strings.Join(counts.got, ";") != "gpu eventsource.host" {
		t.Fatalf("the held check counted %v; want the static Orker's host call at gpu", counts.got)
	}
}
