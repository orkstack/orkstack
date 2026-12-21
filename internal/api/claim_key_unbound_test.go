package api_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// blockingOrkflowGet pauses one engine's preparation after its key peek, so a
// second engine in another access mode can submit and claim the key while the
// first is still preparing. It fakes a slow Orkflow read, which is how the
// mode-overlap interleaving is made deterministic.
type blockingOrkflowGet struct {
	engine.OrkflowStore
	mu          sync.Mutex
	armed       bool
	entered     chan struct{}
	enterOnce   sync.Once
	release     chan struct{}
	releaseOnce sync.Once
}

func (b *blockingOrkflowGet) arm() {
	b.mu.Lock()
	b.armed = true
	b.mu.Unlock()
}

func (b *blockingOrkflowGet) unblock() {
	b.releaseOnce.Do(func() { close(b.release) })
}

func (b *blockingOrkflowGet) Get(ctx context.Context, namespace, name, version string) (*orkstackv1.Orkflow, error) {
	b.mu.Lock()
	armed := b.armed
	b.mu.Unlock()
	if armed {
		b.enterOnce.Do(func() { close(b.entered) })
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.OrkflowStore.Get(ctx, namespace, name, version)
}

// TestOwnKeys_APeekedUnboundKeyIsLookedUpAgainAcrossAModeChange: during a
// mode change a key has two coordinates. Both engines peek both unbound; one
// prepares and claims the shared coordinate while the other is still in
// preparation. The other must look up both coordinates again before claiming
// its own: an enforcing caller who may not read the shared claim is refused
// PERMISSION_DENIED rather than claiming and starting a second run, and one
// who may read it is answered the shared run. The single-coordinate unbound
// peek reuse stays only for keys with one coordinate.
func TestOwnKeys_APeekedUnboundKeyIsLookedUpAgainAcrossAModeChange(t *testing.T) {
	for _, tc := range []struct {
		name       string
		caller     string
		wantCode   connect.Code
		wantSameID bool
	}{
		{"enforcing caller who may not read is refused", keyNina, connect.CodePermissionDenied, false},
		{"enforcing caller who may read is answered", keyAlice, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claimer := newSharedClaimer()
			starter := &scriptedStarter{foreign: map[string]bool{}}
			reader := &peekReader{
				fakeReader: &fakeReader{runs: map[string]*orkstackv1.Run{}, starts: map[string]*engine.RunStartRecord{}},
				firstStart: starter.FirstStart,
			}
			runs := engine.NewRunStore()
			bus := engine.NewEventBus()
			shared := func(c *api.Config) {
				c.Idempotency = claimer
				c.Starter = starter
				c.Reader = reader
				c.Runs = runs
				c.Bus = bus
			}
			hObs := newKeyedHarness(t, shared)
			var blocker *blockingOrkflowGet
			hEnf := newKeyedHarness(t, func(c *api.Config) {
				shared(c)
				blocker = &blockingOrkflowGet{
					OrkflowStore: c.Orkflows,
					entered:      make(chan struct{}),
					release:      make(chan struct{}),
				}
				c.Orkflows = blocker
			})
			modes := artifacts.NewModeStoreOn(artifacts.NewMemoryCAS())
			now := time.Now()
			setMode := func(svc *api.Service, mode string) {
				t.Helper()
				accessStore := artifacts.NewAccessStoreOn(artifacts.NewMemoryCAS())
				if _, err := accessStore.Write(context.Background(), &orkstackv1.AccessDocument{SchemaVersion: 1,
					Roles: []*orkstackv1.Role{{Name: "submits", Permissions: []string{string(authz.PermRunSubmit)}}},
					Bindings: []*orkstackv1.Binding{
						{Name: "alice", Role: authz.RoleOperator, Scope: "deployment", Subjects: []string{keyAlice}},
						{Name: "nina", Role: "submits", Scope: "deployment", Subjects: []string{keyNina}},
					}}, nil, artifacts.AccessWrite{At: now}); err != nil {
					t.Fatal(err)
				}
				guard := &api.ModeGuard{Store: modes, Mode: mode, ClaimTTL: time.Hour, Now: func() time.Time { return now }}
				must.OKf(t, guard.Boot(context.Background()), "boot in %s", mode)
				svc.SetAccessForTest(&api.AccessControl{Mode: mode, ModeRecord: guard,
					Policies: api.NewPolicyCache(accessStore, api.PolicyCacheOptions{})})
			}
			setMode(hObs.svc, authn.ModeObserve)
			setMode(hEnf.svc, authn.ModeEnforce)
			blocker.arm()
			defer blocker.unblock()

			request := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
				Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"}
			type outcome struct {
				id  string
				err error
			}
			// The enforcing engine peeks (both coordinates unbound), then
			// pauses in preparation on the Orkflow read it needs.
			enfDone := make(chan outcome, 1)
			go func() {
				resp, err := hEnf.svc.SubmitRun(asKeyCaller(authn.ModeEnforce, tc.caller), connect.NewRequest(request))
				if err != nil {
					enfDone <- outcome{err: err}
					return
				}
				enfDone <- outcome{id: resp.Msg.GetRun().GetId()}
			}()
			select {
			case <-blocker.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the enforcing submission did not reach preparation")
			}

			// The observing engine now submits the same key, peeks the still
			// unbound coordinates, prepares, claims the shared coordinate and
			// starts its run while the enforcing submission is paused.
			obsResp, err := hObs.svc.SubmitRun(asKeyCaller(authn.ModeObserve, keyAlice), connect.NewRequest(request))
			must.OKf(t, err, "observing submission")
			obsID := obsResp.Msg.GetRun().GetId()

			blocker.unblock()
			var enf outcome
			select {
			case enf = <-enfDone:
			case <-time.After(5 * time.Second):
				t.Fatal("the enforcing submission did not finish")
			}
			if tc.wantSameID {
				if enf.err != nil || enf.id != obsID {
					t.Fatalf("enforcing submission = %q, %v; want the observing run %s", enf.id, enf.err, obsID)
				}
			} else if connect.CodeOf(enf.err) != tc.wantCode {
				t.Fatalf("enforcing submission = %q, %v; want %v", enf.id, enf.err, tc.wantCode)
			}
			started := starter.startedRuns()
			if len(started) != 1 || started[0] != obsID {
				t.Fatalf("started runs = %v, want only [%s]", started, obsID)
			}
			proposed, _ := claimer.counts()
			if proposed != 1 {
				t.Fatalf("claims proposed = %d, want only the observing claim", proposed)
			}
		})
	}
}
