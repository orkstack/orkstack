package api

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// M1: the sign-in and principals checks decide by id from one snapshot: a
// configured admin signs in and refreshes under every degraded state, a
// non-admin is paused (an error, never "disabled" and never a 503 for all),
// and a principal the head disables is disabled.
func TestAccessFallback_DisabledIDUnderEachDegradedState(t *testing.T) {
	ctx := context.Background()
	const admin, bob, mallory = "user:corp:alice", "user:corp:bob", "user:corp:mallory"
	type want struct {
		disabled bool
		closed   bool
	}
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *fallbackFixture, *AccessControl)
		bob   want
		mal   want
	}{
		{"unread", func(_ *testing.T, f *fallbackFixture, _ *AccessControl) { f.cas.SetFailure(errors.New("down")) },
			want{closed: true}, want{closed: true}},
		{"unreadable", func(_ *testing.T, f *fallbackFixture, _ *AccessControl) {
			f.cas.PutRaw(artifacts.AccessDocumentKey, []byte("{"))
		}, want{closed: true}, want{closed: true}},
		{"does not compile", func(t *testing.T, f *fallbackFixture, _ *AccessControl) { f.putHead(t, preE158Doc()) },
			want{}, want{disabled: true}},
		{"does not compile, past the stale limit", func(t *testing.T, f *fallbackFixture, a *AccessControl) {
			f.putHead(t, preE158Doc())
			a.Policies.Refresh(ctx)
			f.cas.SetFailure(errors.New("down"))
			f.advance(DefaultPolicyRefresh + DefaultPolicyStaleLimit + time.Minute)
		}, want{}, want{disabled: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFallbackFixture(t)
			a := f.control()
			tc.setup(t, f, a)
			a.Policies.Refresh(ctx)
			if d, err := a.Policies.DisabledID(ctx, admin); d || err != nil {
				t.Errorf("a configured admin: disabled=%v err=%v; want neither", d, err)
			}
			for id, w := range map[string]want{bob: tc.bob, mallory: tc.mal} {
				d, err := a.Policies.DisabledID(ctx, id)
				if w.closed != errors.Is(err, ErrAccessClosed) || (!w.closed && err != nil) || d != w.disabled {
					t.Errorf("%s: disabled=%v err=%v; want disabled=%v closed=%v", id, d, err, w.disabled, w.closed)
				}
			}
		})
	}
}

// L1: a decision whose read found a restricted policy, with a usable head
// adopted before its snapshot, is made from the copy now, not the old
// restricted one marked available.
func TestAccessFallback_DecideDoesNotReturnARestrictionAdoptClearedMeanwhile(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	good := func(rev int64) *orkstackv1.AccessDocument {
		return &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Revision: rev,
			Bindings: []*orkstackv1.Binding{{Name: "devs", Role: authz.RoleAdmin, Scope: "deployment", Subjects: []string{"user:corp:dev"}}}}
	}
	dev := &authz.Subject{ID: "user:corp:dev", Kind: "user", Issuer: "corp"}
	f.putHead(t, good(1))
	a := f.control()
	a.Policies.Refresh(ctx)
	f.putHead(t, badDoc(2))
	a.Policies.Refresh(ctx)
	fired := false
	a.Policies.decideHook = func() {
		if fired {
			return
		}
		fired = true
		f.putHead(t, good(3))
		a.Policies.Refresh(ctx)
	}
	p, unavailable := a.Policies.Decide(ctx)
	if unavailable || !mayAdminister(p, dev) {
		t.Errorf("unavailable=%v, dev administers=%v; want the new copy, available", unavailable, mayAdminister(p, dev))
	}
}

// L4: while degraded a read that must rest on a fresh document does not read
// the store on every call.
func TestAccessFallback_PolicyReadAfterHonorsTheRetryFloor(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	f.putHead(t, &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Revision: 1})
	var reads atomic.Int64
	cache := NewPolicyCache(f.store, PolicyCacheOptions{Configured: f.cfg, Now: f.clock, OnRead: func(string) { reads.Add(1) }})
	cache.Refresh(ctx)
	f.putHead(t, preE158Doc())
	f.advance(time.Second)
	cache.Refresh(ctx)
	before := reads.Load()
	for i := 0; i < 5; i++ {
		_, _ = cache.PolicyReadAfter(ctx, f.clock())
	}
	if n := reads.Load() - before; n > 1 {
		t.Errorf("5 calls read the store %d times; want at most 1 inside the retry floor", n)
	}
}

// An engine that has never read a head stays closed through a transient
// error that follows its first one.
func TestAccessFallback_UnreadStaysClosedThroughAnotherError(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	f.cas.SetFailure(errors.New("down"))
	a := f.control()
	a.Policies.Refresh(ctx)
	f.cas.SetFailure(errors.New("still down"))
	f.advance(2 * time.Second)
	a.Policies.Refresh(ctx)
	if _, err := a.Policies.DisabledID(ctx, "user:corp:bob"); !errors.Is(err, ErrAccessClosed) {
		t.Errorf("after a second error: %v; want closed", err)
	}
	p, unavailable := a.policy(ctx)
	if !unavailable || mayUseKey(p, orkerSubject("user:corp:orker2", "o2")) || !mayAdminister(p, orkerSubject("user:corp:alice", "")) {
		t.Error("a second error opened the policy or closed the admins")
	}
}

// Recovery from a closed state lifts the restrictions and tells streams.
func TestAccessFallback_RecoveryFromClosedLiftsAndNotifies(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	f.cas.PutRaw(artifacts.AccessDocumentKey, []byte("{"))
	a := f.control()
	a.Policies.Refresh(ctx)
	ch, stop := a.Policies.Subscribe()
	defer stop()
	select {
	case <-ch:
	default:
	}
	f.putHead(t, &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Revision: 2})
	f.advance(2 * time.Second)
	a.Policies.Refresh(ctx)
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("streams were not told the restrictions lifted")
	}
	p, unavailable := a.policy(ctx)
	if unavailable || !mayUseKey(p, orkerSubject("user:corp:orker2", "o2")) {
		t.Errorf("after recovery: unavailable=%v, orker2 allowed=%v", unavailable, mayUseKey(p, orkerSubject("user:corp:orker2", "o2")))
	}
}
