package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

var fromTrigger = &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER, Id: "trg_1"}

// TestClaimCoordsOf: where a key is claimed in each mode, and that no two
// callers, namespaces, keys or kinds of caller share an owner slot or a head
// digest.
func TestClaimCoordsOf(t *testing.T) {
	submit := &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT}
	as := func(id string) context.Context {
		return authn.WithPrincipal(context.Background(), &authn.Principal{ID: id})
	}
	coords := func(mode string, ctx context.Context, ns, key string, origin *orkstackv1.RunOrigin) (claimCoords, error) {
		t.Helper()
		s := &Service{access: &AccessControl{Mode: mode}, claimDeployment: "dep", claimTemporalNamespace: "tn"}
		return s.claimCoordsOf(ctx, ns, key, origin)
	}
	mustCoords := func(mode string, ctx context.Context, ns, key string, origin *orkstackv1.RunOrigin) claimCoords {
		t.Helper()
		c, err := coords(mode, ctx, ns, key, origin)
		if err != nil {
			t.Fatalf("%s %s %q: %v", mode, ns, key, err)
		}
		return c
	}
	ownerSlot := func(owned string) string {
		sum := sha256.Sum256([]byte(owned))
		return artifacts.ClaimSlotOwner(hex.EncodeToString(sum[:]))
	}
	sharedDigest, err := artifacts.ClaimHeadDigest("dep", "tn", artifacts.DefaultNamespaceID, "default/k")
	if err != nil {
		t.Fatal(err)
	}
	sharedKey, err := artifacts.ClaimHeadKeyFromDigest(sharedDigest)
	if err != nil {
		t.Fatal(err)
	}

	alice := as("user:corp:alice")
	const aliceOwned = `{"v":1,"namespace":"default","principal":"user:corp:alice","key":"k"}`
	aliceSlot := ownerSlot(aliceOwned)
	c := mustCoords(authn.ModeAsserted, alice, "default", "k", submit)
	if c.key != "k" || c.shared != "default/k" || c.enforce || c.accessOn {
		t.Errorf("asserted = %+v", c)
	}
	if c.owned != "" || c.ownerSlot != "" {
		t.Errorf("asserted with access off carries an owner coordinate: %+v", c)
	}
	if c.headDigest != sharedDigest || c.headKey != sharedKey {
		t.Errorf("asserted head = %s (%s), want %s (%s)", c.headDigest, c.headKey, sharedDigest, sharedKey)
	}

	c = mustCoords(authn.ModeEnforce, alice, "default", "k", submit)
	if c.owned != aliceOwned || c.ownerSlot != aliceSlot || !c.enforce || !c.accessOn || c.shared != "default/k" {
		t.Errorf("enforce = %+v", c)
	}
	if c.headDigest != sharedDigest || c.headKey != sharedKey {
		t.Errorf("enforce head = %s/%s, want shared digest/key", c.headDigest, c.headKey)
	}

	c = mustCoords(authn.ModeObserve, alice, "default", "k", submit)
	if c.owned != aliceOwned || c.ownerSlot != aliceSlot || c.enforce || !c.accessOn {
		t.Errorf("observe verified = %+v", c)
	}

	c = mustCoords(authn.ModeObserve, context.Background(), "default", "k", submit)
	if c.owned != "" || c.ownerSlot != "" || c.enforce || !c.accessOn {
		t.Errorf("observe verified = %+v", c)
	}

	if c := mustCoords(authn.ModeEnforce, alice, "default", "", submit); c != (claimCoords{}) {
		t.Errorf("no key = %+v", c)
	}
	if _, err := coords(authn.ModeEnforce, context.Background(), "default", "k", submit); err == nil {
		t.Error("enforce with no verified caller resolved coordinates; want refusal")
	}
	if _, err := coords(authn.ModeEnforce, alice, "payments", "k", submit); err == nil {
		t.Error("enforce in a namespace with no incarnation id resolved coordinates; want refusal")
	}

	// A trigger's key is the trigger's, whoever else the request names.
	c = mustCoords(authn.ModeEnforce, alice, "default", "k", fromTrigger)
	const triggerOwned = `{"v":1,"namespace":"default","trigger":"trg_1","key":"k"}`
	if c.owned != triggerOwned || c.ownerSlot != ownerSlot(triggerOwned) {
		t.Errorf("a trigger's = %+v", c)
	}

	seen := map[string]string{}
	for _, at := range []struct {
		ctx    context.Context
		ns     string
		key    string
		origin *orkstackv1.RunOrigin
	}{
		{alice, "default", "k", submit},
		{as("user:corp:nina"), "default", "k", submit},
		{alice, "default", `k","principal":"user:corp:nina`, submit},
		{as(`user:corp:alice","key":"k`), "default", "k", submit},
		{as("trg_1"), "default", "k", submit},
		{alice, "default", "k", fromTrigger},
		{alice, "default", "k", &orkstackv1.RunOrigin{Kind: fromTrigger.GetKind(), Id: "trg_2"}},
	} {
		c := mustCoords(authn.ModeEnforce, at.ctx, at.ns, at.key, at.origin)
		if prev, twice := seen[c.ownerSlot]; twice {
			t.Errorf("%s and %s share %s", prev, at.ns+" "+at.key, c.ownerSlot)
		}
		seen[c.ownerSlot] = at.ns + " " + at.key
		if c.owned == "" || c.owned[0] != '{' || c.ownerSlot == artifacts.ClaimSlotShared {
			t.Errorf("an owned coordinate %q / %q reads as a shared one", c.owned, c.ownerSlot)
		}
	}

	// The head digest scopes by deployment, Temporal namespace, namespace
	// incarnation and shared coordinate: any different component is a
	// different head key.
	for _, tc := range []struct {
		name                 string
		dep, tn, nsID, coord string
	}{
		{"base", "dep", "tn", artifacts.DefaultNamespaceID, "default/k"},
		{"deployment", "dep2", "tn", artifacts.DefaultNamespaceID, "default/k"},
		{"temporal namespace", "dep", "tn2", artifacts.DefaultNamespaceID, "default/k"},
		{"namespace incarnation", "dep", "tn", "ns_other", "default/k"},
		{"namespace", "dep", "tn", artifacts.DefaultNamespaceID, "other/k"},
		{"key", "dep", "tn", artifacts.DefaultNamespaceID, "default/k2"},
	} {
		key, err := artifacts.ClaimHeadKey(tc.dep, tc.tn, tc.nsID, tc.coord)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if tc.name != "base" && key == sharedKey {
			t.Errorf("%s shares the base head key", tc.name)
		}
	}
}

// TestMayTakeSharedSlot_ATriggerTakesItsOwnAlone: a trigger holds no
// permission, so it is answered a shared claim only where the claim's own
// identity says this trigger made it.
func TestMayTakeSharedSlot_ATriggerTakesItsOwnAlone(t *testing.T) {
	s := NewService(Config{Orkflows: engine.NewMemoryOrkflowStore()})
	s.access, _ = accessFor(t, authn.ModeEnforce, nil)
	identity := func(origin *orkstackv1.RunOrigin) artifacts.ClaimIdentity {
		if origin == nil {
			return artifacts.ClaimIdentity{}
		}
		return artifacts.ClaimIdentity{
			OrkflowName: "deploy",
			OriginKind:  artifacts.OriginWord(origin.GetKind()),
			OriginID:    origin.GetId(),
		}
	}
	for name, tc := range map[string]struct {
		origin *orkstackv1.RunOrigin
		ok     bool
	}{
		"its own":           {&orkstackv1.RunOrigin{Kind: fromTrigger.GetKind(), Id: "trg_1"}, true},
		"another trigger's": {&orkstackv1.RunOrigin{Kind: fromTrigger.GetKind(), Id: "trg_2"}, false},
		"a person's":        {&orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT, Id: "trg_1"}, false},
		"nobody's":          {nil, false},
	} {
		slot := &artifacts.ClaimSlot{Slot: artifacts.ClaimSlotShared, Identity: identity(tc.origin)}
		origin := &orkstackv1.RunOrigin{Kind: fromTrigger.GetKind(), Id: "trg_1"}
		if err := s.mayTakeSharedSlot(context.Background(), "default", "k", origin, slot, true); (err == nil) != tc.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
	slot := &artifacts.ClaimSlot{Slot: artifacts.ClaimSlotShared}
	if err := s.mayTakeSharedSlot(context.Background(), "default", "k", fromTrigger, slot, true); err == nil {
		t.Error("a claim that says nothing of who made it was taken")
	}
}

// TestModeGuard_CheckKeepsWhenEnforceWasLeft: an observing engine that writes
// a lost record again keeps the time it read that enforce was left, or says
// now where the record it read was enforcing.
func TestModeGuard_CheckKeepsWhenEnforceWasLeft(t *testing.T) {
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	left := now.Add(-time.Hour)
	for name, tc := range map[string]struct {
		mode string
		read artifacts.ModeRecord
		want time.Time
	}{
		"observe, left an hour ago":         {artifacts.AuthModeObserve, artifacts.ModeRecord{Mode: artifacts.AuthModeObserve, LeftEnforceAt: left}, left},
		"observe, which never enforced":     {artifacts.AuthModeObserve, artifacts.ModeRecord{Mode: artifacts.AuthModeObserve}, time.Time{}},
		"observe, beneath an enforcing one": {artifacts.AuthModeObserve, artifacts.ModeRecord{Mode: artifacts.AuthModeEnforce}, now},
		"enforce":                           {artifacts.AuthModeEnforce, artifacts.ModeRecord{Mode: artifacts.AuthModeEnforce}, time.Time{}},
	} {
		store := artifacts.NewModeStoreOn(artifacts.NewMemoryCAS())
		g := &ModeGuard{Store: store, Mode: tc.mode, Now: func() time.Time { return now }, seen: true, record: tc.read}
		g.Check(context.Background())
		if rec, _, err := store.Get(context.Background()); err != nil || rec.Mode != tc.mode || !rec.LeftEnforceAt.Equal(tc.want) {
			t.Errorf("%s: %+v, %v; want left at %v", name, rec, err, tc.want)
		}
	}
}
