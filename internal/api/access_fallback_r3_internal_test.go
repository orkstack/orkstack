package api

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// D22: once the newest head cannot be compiled, nothing of the last good
// copy grants: configuration plus the head's disabled list alone.
func TestAccessFallback_DegradedNeverFallsBackToTheLastGoodCopy(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	good := &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Bindings: []*orkstackv1.Binding{
		{Name: "devs", Role: authz.RoleAdmin, Scope: "deployment", Subjects: []string{"user:corp:dev"}}}}
	if _, err := f.store.Write(ctx, good, nil, artifacts.AccessWrite{At: f.clock()}); err != nil {
		t.Fatal(err)
	}
	a := f.control()
	a.Policies.Refresh(ctx)
	dev := &authz.Subject{ID: "user:corp:dev", Kind: "user", Issuer: "corp"}
	if p, _ := a.policy(ctx); !mayAdminister(p, dev) {
		t.Fatal("control: the last good copy does not grant dev")
	}
	f.putHead(t, badDoc(2, "user:corp:mallory"))
	f.advance(time.Second)
	a.Policies.Refresh(ctx)

	p, unavailable := a.policy(ctx)
	if !unavailable {
		t.Error("a degraded policy is reported available")
	}
	if mayAdminister(p, dev) {
		t.Error("the last good copy's grant to dev still stands after the head turned unusable")
	}
	if !mayAdminister(p, orkerSubject("user:corp:alice", "")) || !mayUseKey(p, orkerSubject("user:corp:orker2", "o2")) {
		t.Error("configuration's grants were lost")
	}
	if mayUseKey(p, orkerSubject("user:corp:mallory", "")) {
		t.Error("the head's disabled principal is allowed")
	}
	if cp, err := a.Policies.Policy(ctx); err != nil || mayAdminister(cp, dev) {
		t.Errorf("Policy() while degraded served the last good copy (err %v)", err)
	}
	if last := a.Policies.Last(); last != nil && mayAdminister(last, dev) {
		t.Error("Last() while degraded is the last good copy")
	}
}

// D21: before a head has been read once, a read error other than not-found
// leaves only configured admins in.
func TestAccessFallback_FreshEngineWithAnUnreadableStoreFailsClosed(t *testing.T) {
	f := newFallbackFixture(t)
	f.cas.SetFailure(errors.New("store down"))
	a := f.control()
	ctx := context.Background()
	a.Policies.Refresh(ctx)
	s := handlerService(t, a)
	admitted := identity.Admitted{Task: artifacts.AdmittedTask{Pool: "main"}}
	checks := map[string]func(*authn.Principal) error{
		"mayMint":   func(p *authn.Principal) error { return s.mayMint(ctx, p, admitted) },
		"mayCommit": func(p *authn.Principal) error { return s.mayCommit(ctx, p, admitted) },
		"mayUseKey": func(p *authn.Principal) error { return s.mayUseKey(ctx, p, []string{"main"}) },
	}
	for name, check := range checks {
		for _, p := range []*authn.Principal{orkerPrincipal("user:corp:orker1", "o1"), orkerPrincipal("user:corp:mallory", ""),
			orkerPrincipal("user:corp:orker2", "o2")} {
			if check(p) == nil {
				t.Errorf("%s allowed %s while the document was never read and the store failed", name, p.ID)
			}
		}
	}
	// The admin role holds none of the Orker-only permissions those checks
	// ask, so a configured admin's way in is the administration it holds.
	if p, _ := a.policy(ctx); !mayAdminister(p, orkerSubject("user:corp:alice", "")) {
		t.Error("a configured admin was refused administration")
	}
	if len(f.counted) == 0 || !strings.HasPrefix(f.counted[0], "unread|") {
		t.Errorf("counted %v; want an unread reading", f.counted)
	}
	if out := f.log.String(); !strings.Contains(out, "level=ERROR") || !strings.Contains(out, f.store.Location()) {
		t.Errorf("the log does not name the document:\n%s", out)
	}

	// The store answers again: the restriction lifts at the first read.
	f.cas.SetFailure(nil)
	f.advance(2 * time.Second)
	a.Policies.Refresh(ctx)
	if err := s.mayUseKey(ctx, orkerPrincipal("user:corp:orker2", "o2"), []string{"main"}); err != nil {
		t.Errorf("after the store answered: %v", err)
	}
}

// Not found is a deployment that never wrote a document: configuration only,
// nobody disabled.
func TestAccessFallback_NoDocumentMeansConfigurationOnly(t *testing.T) {
	f := newFallbackFixture(t)
	a := f.control()
	ctx := context.Background()
	a.Policies.Refresh(ctx)
	s := handlerService(t, a)
	for _, id := range []string{"user:corp:orker2", "user:corp:mallory"} {
		if err := s.mayUseKey(ctx, orkerPrincipal(id, ""), []string{"main"}); err != nil {
			t.Errorf("%s refused with no document stored: %v", id, err)
		}
	}
	if len(f.counted) != 0 {
		t.Errorf("counted %v with no document", f.counted)
	}
}
