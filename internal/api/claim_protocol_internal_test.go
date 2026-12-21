package api

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// fpFleet is a FleetReader over fixed presence and per-Orker answers.
type fpFleet struct {
	engine.OrkerFleet
	presence  []engine.OrkerPresence
	described map[string]*orkstackv1.DescribeOrkerResult
	errs      map[string]error
	obsErr    error
}

func (f *fpFleet) ObserveOrkers(context.Context) ([]engine.OrkerPresence, error) {
	return f.presence, f.obsErr
}

func (f *fpFleet) DescribeOrkerByID(_ context.Context, id string) (*orkstackv1.DescribeOrkerResult, error) {
	if err := f.errs[id]; err != nil {
		return nil, err
	}
	if d, ok := f.described[id]; ok {
		return d, nil
	}
	return &orkstackv1.DescribeOrkerResult{OrkerId: id, StoreScope: orkstackv1.StoreScope_STORE_SCOPE_SCOPED}, nil
}

type fpCapabilityChecker struct {
	missing []string
	err     error
	calls   int
	asked   []string
}

func (c *fpCapabilityChecker) MissingCapability(_ context.Context, capability string, _ engine.CapabilityScope) ([]string, error) {
	c.calls++
	c.asked = append(c.asked, capability)
	return c.missing, c.err
}

func (c *fpCapabilityChecker) MissingEngineCapability(_ context.Context, capability string) ([]string, error) {
	return c.MissingCapability(context.Background(), capability, engine.ScopeWorkflow)
}

func TestRoutingTargetsRequireCapability_States(t *testing.T) {
	active := &artifacts.ClaimProtocol{FormatVersion: artifacts.ClaimProtocolFormatVersion, State: artifacts.ClaimProtocolStateActive}
	pre := &artifacts.ClaimProtocol{State: artifacts.ClaimProtocolStatePreProtocol}
	activating := &artifacts.ClaimProtocol{State: artifacts.ClaimProtocolStateActivating}
	prePromote := &artifacts.ClaimProtocol{State: artifacts.ClaimProtocolStatePreProtocol,
		RoutingReservation: &artifacts.ClaimRoutingReservation{Operation: artifacts.ClaimRoutingOpPromote}}
	preActivate := &artifacts.ClaimProtocol{State: artifacts.ClaimProtocolStatePreProtocol,
		RoutingReservation: &artifacts.ClaimRoutingReservation{Operation: artifacts.ClaimRoutingOpActivate}}
	activeReserved := &artifacts.ClaimProtocol{State: artifacts.ClaimProtocolStateActive,
		RoutingReservation: &artifacts.ClaimRoutingReservation{Operation: artifacts.ClaimRoutingOpPromote}}
	cases := []struct {
		name string
		p    *artifacts.ClaimProtocol
		want bool
	}{
		{"nil record", nil, false},
		{"pre_protocol", pre, false},
		{"pre_protocol promote reservation", prePromote, false},
		{"pre_protocol activation reservation", preActivate, true},
		{"activating", activating, true},
		{"active", active, true},
		{"active with reservation", activeReserved, true},
		{"unknown state", &artifacts.ClaimProtocol{State: "bogus"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := routingTargetsRequireCapability(tc.p); got != tc.want {
				t.Fatalf("routingTargetsRequireCapability(%+v) = %v, want %v", tc.p, got, tc.want)
			}
		})
	}
}

func TestKeyedEntryGate_HeadScopeThenCapabilityThenProtocol(t *testing.T) {
	ctx := context.Background()
	issuer := &identity.Issuer{}
	unscoped := &fpFleet{
		presence:  []engine.OrkerPresence{{Identity: "orker-1"}, {Identity: "orker-2"}},
		described: map[string]*orkstackv1.DescribeOrkerResult{"orker-1": {OrkerId: "orker-1", StoreScope: orkstackv1.StoreScope_STORE_SCOPE_SCOPED}},
	}
	s := &Service{issuer: issuer, fleet: unscoped, capabilities: &fpCapabilityChecker{err: errors.New("must not be asked")}}
	err := s.checkKeyedEntryGate(ctx)
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), reasonStoreUnscoped) || !strings.Contains(err.Error(), "orker-2") {
		t.Fatalf("gate with an unscoped Orker = %v, want IDENTITY_STORE_UNSCOPED naming it", err)
	}
	if c := s.capabilities.(*fpCapabilityChecker); c.calls != 0 {
		t.Fatalf("capability guard ran %d times before the head-scope check passed, want 0", c.calls)
	}

	// A scoped verdict without the head-probe detail is still unconfirmed.
	notProbed := &fpFleet{
		presence:  []engine.OrkerPresence{{Identity: "orker-1"}},
		described: map[string]*orkstackv1.DescribeOrkerResult{"orker-1": {OrkerId: "orker-1", StoreScope: orkstackv1.StoreScope_STORE_SCOPE_SCOPED}},
	}
	s = &Service{issuer: issuer, fleet: notProbed, capabilities: &fpCapabilityChecker{}}
	if err := s.checkHeadStoreScoped(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), reasonStoreUnscoped) || !strings.Contains(err.Error(), "head probe not confirmed") {
		t.Fatalf("scoped report without head probe = %v, want head probe not confirmed", err)
	}

	// Report mode only concerns task-identity runs: the keyed head boundary
	// still refuses an unscoped Orker.
	s = &Service{issuer: issuer, fleet: unscoped, identityUnscopedOrkers: identity.UnscopedReport}
	if err := s.checkHeadStoreScoped(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), reasonStoreUnscoped) {
		t.Fatalf("report mode keyed head-scope check = %v, want refusal", err)
	}

	// An unanswered Orker refuses and an unreadable inventory is Unavailable.
	unanswered := &fpFleet{
		presence: []engine.OrkerPresence{{Identity: "orker-1"}},
		errs:     map[string]error{"orker-1": errors.New("did not answer")},
	}
	s = &Service{issuer: issuer, fleet: unanswered}
	if err := s.checkHeadStoreScoped(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "not answered") {
		t.Fatalf("unanswered Orker = %v, want refused not answered", err)
	}
	down := &fpFleet{obsErr: errors.New("frontend down")}
	s = &Service{issuer: issuer, fleet: down}
	if err := s.checkHeadStoreScoped(ctx); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("inventory read failure = %v, want Unavailable", err)
	}
	if err := (&Service{issuer: issuer}).checkHeadStoreScoped(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("no inventory wired = %v, want FailedPrecondition", err)
	}

	// Confirmed scoped for the head probe: the gate proceeds to capability,
	// and a capability guard that cannot confirm refuses before the protocol
	// record is read (claimHeads is nil).
	confirmed := &fpFleet{
		presence: []engine.OrkerPresence{{Identity: "orker-1"}},
		described: map[string]*orkstackv1.DescribeOrkerResult{"orker-1": {
			OrkerId: "orker-1", StoreScope: orkstackv1.StoreScope_STORE_SCOPE_SCOPED,
			StoreScopeDetail: artifacts.ScopeHeadProbeVersion,
		}},
	}
	caps := &fpCapabilityChecker{missing: []string{"old-engine"}}
	s = &Service{issuer: issuer, fleet: confirmed, capabilities: caps, claimDeployment: "dep", claimTemporalNamespace: "tn"}
	err = s.checkKeyedEntryGate(ctx)
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) || !strings.Contains(err.Error(), "live engine") {
		t.Fatalf("gate with an incapable live engine = %v, want CLAIM_PROTOCOL_UNAVAILABLE", err)
	}
	if caps.calls != 1 {
		t.Fatalf("capability guard calls = %d, want 1", caps.calls)
	}
	caps.missing = nil
	err = s.checkKeyedEntryGate(ctx)
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) || !strings.Contains(err.Error(), "no claim protocol store") {
		t.Fatalf("gate with nil claim store = %v, want CLAIM_PROTOCOL_UNAVAILABLE naming store", err)
	}

	// Identity off: the head-scope check proceeds (one-time notice) and the
	// protocol store gate is what refuses.
	store := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
	s = &Service{claimHeads: store, claimDeployment: "dep", claimTemporalNamespace: "tn", capabilities: &fpCapabilityChecker{}}
	err = s.checkKeyedEntryGate(ctx)
	if strings.Contains(err.Error(), reasonStoreUnscoped) {
		t.Fatalf("identity-off gate refused head scope: %v", err)
	}
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("identity-off gate with absent protocol = %v, want CLAIM_PROTOCOL_UNAVAILABLE", err)
	}
}

func (s *Service) setProtocolForTest(t *testing.T, store *artifacts.ClaimHeadStore, p *artifacts.ClaimProtocol) {
	t.Helper()
	key, err := artifacts.ClaimProtocolKey(s.claimDeployment, s.claimTemporalNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutProtocol(context.Background(), key, p, artifacts.PutConditions{}); err != nil {
		t.Fatalf("PutProtocol: %v", err)
	}
}

func fpProtocolRecord(state string) *artifacts.ClaimProtocol {
	return &artifacts.ClaimProtocol{
		FormatVersion: artifacts.ClaimProtocolFormatVersion,
		MinProtocol:   artifacts.ClaimProtocolMin,
		State:         state,
	}
}

func fpPresenceEngine(build string, capable bool) engine.EnginePresence {
	identity := engine.EngineIdentity("1@test@")
	if !capable {
		identity = "1@test@ ork-caps=each-items-10k,definition-ref"
	}
	return engine.EnginePresence{Identity: identity, Description: engine.EngineDescription{BuildID: build}}
}

type fpPresenceStub struct {
	engines []engine.EnginePresence
	err     error
}

func (p *fpPresenceStub) ObserveEngines(context.Context) ([]engine.EnginePresence, error) {
	return p.engines, p.err
}

func TestBeginEndRoutingChange_CASAndCapability(t *testing.T) {
	ctx := context.Background()
	newSvc := func(t *testing.T, presence engine.EnginePresenceReader) (*Service, *artifacts.ClaimHeadStore) {
		t.Helper()
		store := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
		return &Service{claimHeads: store, claimDeployment: "dep", claimTemporalNamespace: "tn", enginePresence: presence}, store
	}
	obs := engine.ReleaseObservation{DeploymentName: "orkstack", Routing: engine.Routing{Current: "v1"}, RoutingRevision: 3, RoutingConflictToken: "tok-3"}
	target := engine.Routing{Current: "v2"}

	t.Run("acquire creates pre_protocol reservation and complete advances epoch", func(t *testing.T) {
		svc, store := newSvc(t, &fpPresenceStub{engines: []engine.EnginePresence{fpPresenceEngine("v1", true), fpPresenceEngine("v2", true)}})
		token, err := svc.beginRoutingChange(ctx, obs, target, artifacts.ClaimRoutingOpPromote, "v2")
		if err != nil {
			t.Fatalf("beginRoutingChange: %v", err)
		}
		if token == "" {
			t.Fatal("beginRoutingChange returned an empty token")
		}
		key, _ := artifacts.ClaimProtocolKey("dep", "tn")
		p, _, err := store.GetProtocol(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if p.State != artifacts.ClaimProtocolStatePreProtocol || p.RoutingReservation == nil || p.RoutingReservation.Token != token ||
			p.RoutingReservation.Operation != artifacts.ClaimRoutingOpPromote || p.RoutingReservation.TargetBuild != "v2" {
			t.Fatalf("record after begin = %+v", p)
		}
		if err := svc.endRoutingChange(ctx, token, true); err != nil {
			t.Fatalf("endRoutingChange success: %v", err)
		}
		p, _, _ = store.GetProtocol(ctx, key)
		if p.RoutingReservation != nil || p.RoutingEpoch != 1 {
			t.Fatalf("record after complete = %+v, want cleared and epoch 1", p)
		}
		// A definite failure clears without advancing the epoch.
		tok2, err := svc.beginRoutingChange(ctx, obs, target, artifacts.ClaimRoutingOpRamp, "v2")
		if err != nil {
			t.Fatalf("second begin: %v", err)
		}
		if err := svc.endRoutingChange(ctx, tok2, false); err != nil {
			t.Fatalf("endRoutingChange failure: %v", err)
		}
		p, _, _ = store.GetProtocol(ctx, key)
		if p.RoutingReservation != nil || p.RoutingEpoch != 1 {
			t.Fatalf("record after failure complete = %+v, want cleared and epoch 1", p)
		}
		if err := svc.endRoutingChange(ctx, tok2, true); connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) {
			t.Fatalf("endRoutingChange unknown token = %v, want CLAIM_PROTOCOL_UNAVAILABLE", err)
		}
	})

	t.Run("pending reservation refuses another change", func(t *testing.T) {
		svc, store := newSvc(t, &fpPresenceStub{engines: []engine.EnginePresence{fpPresenceEngine("v2", true)}})
		tok, err := svc.beginRoutingChange(ctx, obs, target, artifacts.ClaimRoutingOpPromote, "v2")
		if err != nil {
			t.Fatal(err)
		}
		_, err = svc.beginRoutingChange(ctx, obs, engine.Routing{Current: "v2", Ramping: "v3", RampPercent: 5}, artifacts.ClaimRoutingOpRamp, "v3")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) || !strings.Contains(err.Error(), "already pending") {
			t.Fatalf("second begin = %v, want CLAIM_PROTOCOL_UNAVAILABLE already pending", err)
		}
		key, _ := artifacts.ClaimProtocolKey("dep", "tn")
		p, _, _ := store.GetProtocol(ctx, key)
		if p.RoutingReservation == nil || p.RoutingReservation.Token != tok {
			t.Fatalf("reservation changed after refused second begin: %+v", p)
		}
	})

	t.Run("missing baseline refuses before write", func(t *testing.T) {
		svc, store := newSvc(t, &fpPresenceStub{})
		_, err := svc.beginRoutingChange(ctx, engine.ReleaseObservation{Routing: engine.Routing{Current: "v1"}}, target, artifacts.ClaimRoutingOpPromote, "v2")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) || !strings.Contains(err.Error(), "revision or conflict token") {
			t.Fatalf("begin without baseline = %v, want CLAIM_PROTOCOL_UNAVAILABLE naming baseline", err)
		}
		key, _ := artifacts.ClaimProtocolKey("dep", "tn")
		if _, _, err := store.GetProtocol(ctx, key); !errors.Is(err, artifacts.ErrNotFound) {
			t.Fatalf("begin without baseline wrote a record: %v", err)
		}
	})

	t.Run("incapable target refused once activating and not written", func(t *testing.T) {
		svc, store := newSvc(t, &fpPresenceStub{engines: []engine.EnginePresence{fpPresenceEngine("v3", false)}})
		svc.setProtocolForTest(t, store, fpProtocolRecord(artifacts.ClaimProtocolStateActivating))
		_, err := svc.beginRoutingChange(ctx, obs, engine.Routing{Current: "v3"}, artifacts.ClaimRoutingOpPromote, "v3")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) || !strings.Contains(err.Error(), "v3") {
			t.Fatalf("begin targeting incapable build = %v, want CLAIM_PROTOCOL_UNAVAILABLE naming it", err)
		}
		key, _ := artifacts.ClaimProtocolKey("dep", "tn")
		p, _, _ := store.GetProtocol(ctx, key)
		if p.State != artifacts.ClaimProtocolStateActivating || p.RoutingReservation != nil || p.RoutingEpoch != 0 {
			t.Fatalf("record after refused target check = %+v, want unchanged activating", p)
		}
	})

	t.Run("old target allowed under pre_protocol without activation reservation", func(t *testing.T) {
		svc, store := newSvc(t, &fpPresenceStub{engines: []engine.EnginePresence{fpPresenceEngine("old", false)}})
		svc.setProtocolForTest(t, store, fpProtocolRecord(artifacts.ClaimProtocolStatePreProtocol))
		if _, err := svc.beginRoutingChange(ctx, obs, engine.Routing{Current: "old"}, artifacts.ClaimRoutingOpPromote, "old"); err != nil {
			t.Fatalf("begin old target under pre_protocol: %v", err)
		}
	})

	t.Run("capability check fails closed when presence unreadable", func(t *testing.T) {
		pres := &fpPresenceStub{err: errors.New("presence down")}
		svc, store := newSvc(t, pres)
		svc.setProtocolForTest(t, store, fpProtocolRecord(artifacts.ClaimProtocolStateActive))
		_, err := svc.beginRoutingChange(ctx, obs, target, artifacts.ClaimRoutingOpPromote, "v2")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), reasonClaimProtocolUnavailable) {
			t.Fatalf("begin with unreadable presence = %v, want CLAIM_PROTOCOL_UNAVAILABLE", err)
		}
	})
}

func TestCheckRoutingTargetsCapability_ActivatingAndActive(t *testing.T) {
	ctx := context.Background()
	obs := engine.ReleaseObservation{DeploymentName: "orkstack", Routing: engine.Routing{Current: "old", Ramping: "new"}, RoutingRevision: 1, RoutingConflictToken: "t"}
	svc := &Service{enginePresence: &fpPresenceStub{engines: []engine.EnginePresence{
		fpPresenceEngine("old", false), fpPresenceEngine("new", true),
	}}}
	err := svc.checkRoutingTargetsCapability(ctx, fpProtocolRecord(artifacts.ClaimProtocolStateActive), obs.Routing)
	if err == nil || !strings.Contains(err.Error(), "old") {
		t.Fatalf("active with an old current target = %v, want refusal naming old", err)
	}
	err = svc.checkRoutingTargetsCapability(ctx, fpProtocolRecord(artifacts.ClaimProtocolStateActive), engine.Routing{Current: "new"})
	if err != nil {
		t.Fatalf("active with capable current target: %v", err)
	}
	// pre_protocol without reservation requires nothing.
	svc2 := &Service{enginePresence: &fpPresenceStub{err: errors.New("must not be asked")}}
	if err := svc2.checkRoutingTargetsCapability(ctx, fpProtocolRecord(artifacts.ClaimProtocolStatePreProtocol), obs.Routing); err != nil {
		t.Fatalf("pre_protocol unreserved capability check: %v", err)
	}
}
