package api_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

func protocolKeyForDefault(t *testing.T) string {
	t.Helper()
	key, err := artifacts.ClaimProtocolKey(task.DefaultDeploymentName, task.DefaultNamespace)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// protocolStoreWith returns a fresh store with its head prefix failing, so any
// head read before the protocol gate fails STORE_REFUSED rather than passing.
func protocolStoreWith(t *testing.T, p *artifacts.ClaimProtocol) *artifacts.ClaimHeadStore {
	t.Helper()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	if p != nil {
		if _, err := store.PutProtocol(context.Background(), protocolKeyForDefault(t), p, artifacts.PutConditions{IfAbsent: true}); err != nil {
			t.Fatalf("PutProtocol: %v", err)
		}
	}
	cas.SetPrefixFailure(artifacts.IdempotencyPrefix+"/keys/", errors.New("head read before gate"))
	return store
}

func protocolRecord(state string) *artifacts.ClaimProtocol {
	return &artifacts.ClaimProtocol{
		FormatVersion: artifacts.ClaimProtocolFormatVersion,
		MinProtocol:   artifacts.ClaimProtocolMin,
		State:         state,
	}
}

func TestSubmitKeyed_ProtocolGateRefusesBeforeCandidateOrHead(t *testing.T) {
	base := func(t *testing.T) *artifacts.ClaimHeadStore { return protocolStoreWith(t, nil) }
	cases := []struct {
		name    string
		seed    func(t *testing.T) *artifacts.ClaimHeadStore
		wantTxt string
	}{
		{"absent", base, "does not exist"},
		{"pre_protocol", func(t *testing.T) *artifacts.ClaimHeadStore {
			return protocolStoreWith(t, protocolRecord(artifacts.ClaimProtocolStatePreProtocol))
		}, "not active"},
		{"activating", func(t *testing.T) *artifacts.ClaimHeadStore {
			return protocolStoreWith(t, protocolRecord(artifacts.ClaimProtocolStateActivating))
		}, "not active"},
		{"pending routing reservation", func(t *testing.T) *artifacts.ClaimHeadStore {
			p := protocolRecord(artifacts.ClaimProtocolStateActive)
			p.RoutingReservation = &artifacts.ClaimRoutingReservation{
				Token: "tok", Operation: artifacts.ClaimRoutingOpPromote, TargetBuild: "v2",
				PriorRoutingFingerprint: "prior-fp", TargetRoutingFingerprint: "target-fp",
				PriorRoutingRevision: 1, PriorRoutingConflictToken: "tok-1",
				StartedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
			}
			return protocolStoreWith(t, p)
		}, "routing reservation is pending"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.seed(t)
			h := newKeyedHarness(t, func(c *api.Config) { c.ClaimHeads = store })
			_, err := h.submit("order-42", "")
			if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") || !strings.Contains(err.Error(), tc.wantTxt) {
				t.Fatalf("submit under %s protocol = %v, want Unavailable CLAIM_PROTOCOL_UNAVAILABLE %q", tc.name, err, tc.wantTxt)
			}
			if strings.Contains(err.Error(), "STORE_REFUSED") {
				t.Fatalf("gate refusal carried STORE_REFUSED; a head was read before the gate: %v", err)
			}
			if got := h.claimer.proposed; got != 0 {
				t.Fatalf("claim candidate proposed %d times, want 0", got)
			}
			if started := h.starter.startedRuns(); len(started) != 0 {
				t.Fatalf("started %v without an active protocol", started)
			}
		})
	}
}

func TestSubmitKeyed_CapabilityGuardRefusesBeforeStart(t *testing.T) {
	caps := &fakeCapabilities{lackingBy: map[string][]string{engine.CapabilityIdempotencyHead: {"old-engine"}}}
	store := protocolStoreWith(t, protocolRecord(artifacts.ClaimProtocolStateActive))
	h := newKeyedHarness(t, func(c *api.Config) {
		c.ClaimHeads = store
		c.Capabilities = caps
	})
	_, err := h.submit("order-42", "")
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") || !strings.Contains(err.Error(), "live engine") {
		t.Fatalf("submit with an incapable live engine = %v, want CLAIM_PROTOCOL_UNAVAILABLE", err)
	}
	if got := caps.asked; len(got) != 1 || got[0] != engine.CapabilityIdempotencyHead+"/0" {
		t.Fatalf("capability guard asked %v, want one keyed check of %s", got, engine.CapabilityIdempotencyHead)
	}
	if len(h.starter.startedRuns()) != 0 || h.claimer.proposed != 0 {
		t.Fatalf("incapable engine started %v / proposed %d, want nothing", h.starter.startedRuns(), h.claimer.proposed)
	}

	// A capability read failure also fails closed.
	down := &fakeCapabilities{err: errors.New("frontend down")}
	store2 := protocolStoreWith(t, protocolRecord(artifacts.ClaimProtocolStateActive))
	h2 := newKeyedHarness(t, func(c *api.Config) {
		c.ClaimHeads = store2
		c.Capabilities = down
	})
	if _, err := h2.submit("order-42", ""); connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") {
		t.Fatalf("submit with capability read failure = %v, want CLAIM_PROTOCOL_UNAVAILABLE", err)
	}
}

func TestTriggerInvoke_ClaimProtocolRefusalNamesCode(t *testing.T) {
	store := protocolStoreWith(t, nil)
	f := newFixtureWith(t, func(cfg *api.Config) { cfg.ClaimHeads = store })
	f.applyHello(t)
	trigger, secret := f.createTrigger(t, &orkstackv1.CreateTriggerRequest{OrkflowName: "hello_ork"})

	status, body := f.invoke(t, trigger.GetId(), bearer(secret), `{}`, map[string]string{"Idempotency-Key": "nightly-1"})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("keyed trigger invoke without an active claim protocol = %d %s, want 503", status, body)
	}
	if !strings.Contains(string(body), "CLAIM_PROTOCOL_UNAVAILABLE") {
		t.Fatalf("keyed trigger refusal = %d %s, want CLAIM_PROTOCOL_UNAVAILABLE", status, body)
	}
	if started := f.starter.startedRuns(); len(started) != 0 {
		t.Fatalf("keyed trigger invoke started %v, want none", started)
	}

	// Unkeyed trigger invokes are untouched and still start a run.
	status, body = f.invoke(t, trigger.GetId(), bearer(secret), `{}`, nil)
	if status != http.StatusCreated {
		t.Fatalf("unkeyed trigger invoke = %d %s, want 201", status, body)
	}
	if started := f.starter.startedRuns(); len(started) != 1 {
		t.Fatalf("unkeyed trigger started %v, want one run", started)
	}
}

// hookReleases observes the protocol record as SetRouting is called.
type hookReleases struct {
	*stubReleases
	onSet func()
}

func (h *hookReleases) SetRouting(ctx context.Context, obs engine.ReleaseObservation, want engine.Routing) error {
	if h.onSet != nil {
		h.onSet()
	}
	return h.stubReleases.SetRouting(ctx, obs, want)
}

func TestPromoteRelease_ReservationIsAcquiredBeforeSetRoutingAndClearedAfter(t *testing.T) {
	ctx := context.Background()
	key := protocolKeyForDefault(t)
	promoteSvc := func(t *testing.T, releases engine.ReleaseCluster, store *artifacts.ClaimHeadStore) *api.Service {
		t.Helper()
		return api.NewService(api.Config{
			Fleet:      releaseFleet(),
			ClaimHeads: store,
			Now:        func() time.Time { return releaseT0.Add(15 * time.Minute) },
			Releases:   releases,
		})
	}

	t.Run("success clears and advances epoch after SetRouting", func(t *testing.T) {
		store := newPreProtocolClaimHeads()
		stub := rolloutReleases()
		hook := &hookReleases{stubReleases: stub}
		var saw *artifacts.ClaimProtocol
		hook.onSet = func() {
			p, _, err := store.GetProtocol(ctx, key)
			if err != nil {
				t.Errorf("GetProtocol during SetRouting: %v", err)
				return
			}
			saw = p
		}
		svc := promoteSvc(t, hook, store)
		if _, err := svc.PromoteRelease(ctx, connect.NewRequest(&orkstackv1.PromoteReleaseRequest{BuildId: "v2"})); err != nil {
			t.Fatalf("PromoteRelease: %v", err)
		}
		if saw == nil || saw.RoutingReservation == nil || saw.RoutingReservation.Operation != artifacts.ClaimRoutingOpPromote ||
			saw.RoutingReservation.TargetBuild != "v2" {
			t.Fatalf("protocol during SetRouting = %+v, want a pending promote reservation for v2", saw)
		}
		if saw.RoutingReservation.PriorRoutingConflictToken == "" {
			t.Errorf("reservation carries no prior routing conflict-token baseline: %+v", saw.RoutingReservation)
		}
		p, _, err := store.GetProtocol(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if p.RoutingReservation != nil || p.RoutingEpoch != 1 {
			t.Fatalf("protocol after SetRouting completed = %+v, want reservation cleared and epoch 1", p)
		}
	})

	t.Run("definite SetRouting failure clears without advancing epoch", func(t *testing.T) {
		store := newPreProtocolClaimHeads()
		stub := rolloutReleases()
		stub.setErr = errors.New("cluster refused SetRouting")
		hook := &hookReleases{stubReleases: stub}
		var reservedDuringSet bool
		hook.onSet = func() {
			p, _, err := store.GetProtocol(ctx, key)
			reservedDuringSet = err == nil && p.RoutingReservation != nil
		}
		svc := promoteSvc(t, hook, store)
		if _, err := svc.PromoteRelease(ctx, connect.NewRequest(&orkstackv1.PromoteReleaseRequest{BuildId: "v2"})); err == nil {
			t.Fatal("PromoteRelease succeeded despite SetRouting failure")
		}
		if !reservedDuringSet {
			t.Error("SetRouting was not preceded by a pending routing reservation")
		}
		p, _, err := store.GetProtocol(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if p.RoutingReservation != nil || p.RoutingEpoch != 0 {
			t.Fatalf("protocol after failed SetRouting = %+v, want reservation cleared and epoch 0", p)
		}
	})
}

func TestResumeConfirm_RefusedBeforeWritingPlanOrMarkWhileProtocolNotActive(t *testing.T) {
	ctx := context.Background()
	key := protocolKeyForDefault(t)
	newStore := func(t *testing.T, p *artifacts.ClaimProtocol) *artifacts.ClaimHeadStore {
		t.Helper()
		store := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
		if p != nil {
			if _, err := store.PutProtocol(ctx, key, p, artifacts.PutConditions{IfAbsent: true}); err != nil {
				t.Fatal(err)
			}
		}
		return store
	}
	states := []struct {
		name    string
		seed    func(t *testing.T) *artifacts.ClaimHeadStore
		wantTxt string
	}{
		{"absent", func(t *testing.T) *artifacts.ClaimHeadStore { return newStore(t, nil) }, "does not exist"},
		{"pre_protocol", func(t *testing.T) *artifacts.ClaimHeadStore {
			return newStore(t, protocolRecord(artifacts.ClaimProtocolStatePreProtocol))
		}, "not active"},
		{"activating", func(t *testing.T) *artifacts.ClaimHeadStore {
			return newStore(t, protocolRecord(artifacts.ClaimProtocolStateActivating))
		}, "not active"},
		{"reservation pending", func(t *testing.T) *artifacts.ClaimHeadStore {
			p := protocolRecord(artifacts.ClaimProtocolStateActive)
			p.RoutingReservation = &artifacts.ClaimRoutingReservation{
				Token: "t", Operation: artifacts.ClaimRoutingOpPromote, TargetBuild: "v2",
				PriorRoutingFingerprint: "prior-fp", TargetRoutingFingerprint: "target-fp",
				PriorRoutingRevision: 1, PriorRoutingConflictToken: "tok-1",
				StartedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
			}
			return newStore(t, p)
		}, "routing reservation is pending"},
	}
	for _, tc := range states {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.seed(t)
			claimed := 0
			f := newResumeFixture(t, func(f *resumeFixture) {
				f.resets(true)
				f.configure = func(cfg *api.Config) { cfg.ClaimHeads = store }
				f.claims.onClaim = func() { claimed++ }
			})
			_, err := f.confirm(t, nil)
			if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") || !strings.Contains(err.Error(), tc.wantTxt) {
				t.Fatalf("confirm under %s protocol = %v, want Unavailable CLAIM_PROTOCOL_UNAVAILABLE %q", tc.name, err, tc.wantTxt)
			}
			if len(f.cluster.resets) != 0 {
				t.Fatalf("a refused resume sent %d reset(s), want none", len(f.cluster.resets))
			}
			if claimed != 0 {
				t.Fatalf("a refused resume claimed the lease %d times, want none", claimed)
			}
			read, _, rerr := f.records.ReadResumePlan(ctx, "default", "ork-r", 10, 0)
			if rerr != nil || read.Answer == artifacts.RecordFound {
				t.Fatalf("a refused resume recorded a plan: answer=%v err=%v", read.Answer, rerr)
			}
			f.endings.mu.Lock()
			steps := append([]string(nil), f.endings.steps...)
			f.endings.mu.Unlock()
			for _, s := range steps {
				if s == "mark" {
					t.Fatalf("a refused resume marked the run resumed: steps=%v", steps)
				}
			}
		})
	}

	// Once the protocol is active, the same confirm succeeds and resets once.
	t.Run("active succeeds once", func(t *testing.T) {
		store := newStore(t, protocolRecord(artifacts.ClaimProtocolStateActive))
		claimed := 0
		f := newResumeFixture(t, func(f *resumeFixture) {
			f.resets(true)
			f.configure = func(cfg *api.Config) { cfg.ClaimHeads = store }
			f.claims.onClaim = func() { claimed++ }
		})
		resp, err := f.confirm(t, nil)
		if err != nil {
			t.Fatalf("confirm under active protocol: %v", err)
		}
		if resp.GetResume().GetSequence() != 10 || len(f.cluster.resets) != 1 {
			t.Fatalf("resume = %+v with %d resets, want sequence 10 and one reset", resp.GetResume(), len(f.cluster.resets))
		}
		if claimed != 1 {
			t.Fatalf("active resume claimed the lease %d times, want 1", claimed)
		}
	})
}

// TestNamespaceRecreate_FreshClaimHeadSpace is covered by the incarnation
// scope: the same namespace name with a new incarnation id hashes to a
// different claim head, so a retired head of the old incarnation never blocks
// the recreated namespace's keys.
func TestNamespaceRecreate_ClaimHeadDigestIsPerIncarnation(t *testing.T) {
	ctx := context.Background()
	inc, err := artifacts.NewIncarnationStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	firstAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	secondAt := firstAt.Add(time.Hour)
	firstID, err := inc.EnsureNamespaceID(ctx, "labs", firstAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := inc.DeleteNamespaceID(ctx, "labs", firstAt); err != nil {
		t.Fatal(err)
	}
	secondID, err := inc.EnsureNamespaceID(ctx, "labs", secondAt)
	if err != nil {
		t.Fatal(err)
	}
	if firstID == "" || secondID == "" || firstID == secondID {
		t.Fatalf("recreated namespace ids = %q then %q, want two nonempty distinct ids", firstID, secondID)
	}
	coord := "labs/nightly"
	d1, err := artifacts.ClaimHeadDigest(task.DefaultDeploymentName, task.DefaultNamespace, firstID, coord)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := artifacts.ClaimHeadDigest(task.DefaultDeploymentName, task.DefaultNamespace, secondID, coord)
	if err != nil {
		t.Fatal(err)
	}
	if d1 == d2 {
		t.Fatalf("claim head digest is the same across namespace incarnations: %s", d1)
	}
	// A retired head in the old incarnation's space blocks only that space.
	oldStore := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
	oldKey, err := artifacts.ClaimHeadKeyFromDigest(d1)
	if err != nil {
		t.Fatal(err)
	}
	retired := &artifacts.ClaimHead{
		FormatVersion: artifacts.ClaimHeadFormatVersion,
		State:         artifacts.ClaimHeadStateRetired,
		RetiredReason: "terminated",
		Slots:         []artifacts.ClaimSlot{},
	}
	if _, err := oldStore.PutHead(ctx, oldKey, retired, artifacts.PutConditions{IfAbsent: true}); err != nil {
		t.Fatal(err)
	}
	newKey, err := artifacts.ClaimHeadKeyFromDigest(d2)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := oldStore.GetHead(ctx, newKey); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("recreated namespace head space is not fresh: %v", err)
	}
}
