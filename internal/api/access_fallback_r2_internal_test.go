package api

import (
	"context"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

func badDoc(rev int64, disabled ...string) *orkstackv1.AccessDocument {
	d := preE158Doc()
	d.Revision = rev
	d.Disabled = disabled
	return d
}

// M1: an open stream is told when a head turns unusable.
func TestAccessFallback_DegradeTellsSubscribers(t *testing.T) {
	for _, tc := range []struct {
		name string
		put  func(*testing.T, *fallbackFixture)
	}{
		{"does not compile", func(t *testing.T, f *fallbackFixture) { f.putHead(t, preE158Doc()) }},
		{"does not decode", func(_ *testing.T, f *fallbackFixture) { f.cas.PutRaw(artifacts.AccessDocumentKey, []byte("{")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFallbackFixture(t)
			ctx := context.Background()
			if _, err := f.store.Write(ctx, &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion}, nil,
				artifacts.AccessWrite{At: f.clock()}); err != nil {
				t.Fatal(err)
			}
			a := f.control()
			a.Policies.Refresh(ctx)
			ch, stop := a.Policies.Subscribe()
			defer stop()
			select {
			case <-ch:
			default:
			}
			tc.put(t, f)
			a.Policies.Refresh(ctx)
			select {
			case <-ch:
			case <-time.After(time.Second):
				t.Fatal("an open stream was not told the document turned unusable")
			}
		})
	}
}

// M2: the checks that ask for an id alone honor a closed policy.
func TestAccessFallback_IDOnlyChecksHonorFailClosed(t *testing.T) {
	cfg, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:alice"}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := authz.Compile(nil, cfg, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if base.Disabled("user:corp:mallory") || base.FailClosed() {
		t.Fatal("control: an open policy disables nobody")
	}
	closed := base.Restricted(nil, true)
	if !closed.FailClosed() {
		t.Error("FailClosed is false on a closed policy")
	}
	if !closed.Disabled("user:corp:mallory") {
		t.Error("Disabled(mallory) is false on a closed policy (sign-in, principals list)")
	}
	if closed.Disabled("user:corp:alice") {
		t.Error("a configured admin is disabled by id on a closed policy")
	}
	rec := authz.BinderBinding{Name: "b", Selector: "user:corp:mallory", Role: authz.RoleAdmin, Scope: "deployment"}
	ok, why := closed.StillGrants(rec, "user:corp:mallory", authz.PermRunSubmit, authz.Resource{})
	if ok || why != "the access document cannot be read" {
		t.Errorf("StillGrants = %v, %q; want false, \"the access document cannot be read\"", ok, why)
	}
}

// L1/M3: a restriction is derived from the pristine last copy and the head
// now, so what an earlier bad head disabled does not pile up.
func TestAccessFallback_RestrictionsDoNotPileUp(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	if _, err := f.store.Write(ctx, &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion}, nil,
		artifacts.AccessWrite{At: f.clock()}); err != nil {
		t.Fatal(err)
	}
	a := f.control()
	a.Policies.Refresh(ctx)
	f.putHead(t, badDoc(2, "user:corp:mallory"))
	a.Policies.Refresh(ctx)
	f.putHead(t, badDoc(3, "user:corp:orker1"))
	a.Policies.Refresh(ctx)
	p, _ := a.policy(ctx)
	if !p.Disabled("user:corp:orker1") {
		t.Error("what the head now says is not disabled")
	}
	if p.Disabled("user:corp:mallory") {
		t.Error("what an earlier bad head disabled is still disabled: restrictions pile up")
	}
	if last := a.Policies.Last(); last.Disabled("user:corp:mallory") || !last.Disabled("user:corp:orker1") {
		t.Error("Last and the decision disagree")
	}
}

// M3: one snapshot. The good document grants dev, the bad one grants
// nothing and disables mallory; while the head flips under -race, no decision
// marked available may come from anything but a copy that grants dev, and
// mallory is never let through.
func TestAccessFallback_DecideIsOneSnapshot(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	good := func(rev int64) *orkstackv1.AccessDocument {
		return &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Revision: rev,
			Disabled: []string{"user:corp:mallory"},
			Bindings: []*orkstackv1.Binding{{Name: "devs", Role: authz.RoleAdmin, Scope: "deployment", Subjects: []string{"user:corp:dev"}}}}
	}
	dev := &authz.Subject{ID: "user:corp:dev", Kind: "user", Issuer: "corp"}
	f.putHead(t, good(1))
	a := f.control()
	a.Policies.Refresh(ctx)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	bad := make(chan string, 8)
	report := func(msg string) {
		select {
		case bad <- msg:
		default:
		}
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				p, unavailable := a.Policies.Decide(ctx)
				if p.Disabled("user:corp:mallory") == false {
					report("a decision let a disabled principal through")
					return
				}
				if !unavailable && !mayAdminister(p, dev) {
					report("a decision marked available came from a copy that does not grant dev")
					return
				}
			}
		}()
	}
	for rev := int64(2); rev < 60; rev++ {
		if rev%2 == 0 {
			f.putHead(t, badDoc(rev, "user:corp:mallory"))
		} else {
			f.putHead(t, good(rev))
		}
		a.Policies.Refresh(ctx)
	}
	close(stop)
	wg.Wait()
	select {
	case msg := <-bad:
		t.Fatal(msg)
	default:
	}
}

func handlerService(t *testing.T, a *AccessControl) *Service {
	t.Helper()
	s := NewService(Config{AuditStore: artifacts.NewMemoryAuditStore()})
	s.access = a
	return s
}

func orkerPrincipal(id, orker string) *authn.Principal {
	return &authn.Principal{Kind: authn.KindUser, ID: id, Issuer: "corp", OrkerID: orker}
}
