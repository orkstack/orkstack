package api

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// policyService is a service whose namespaces' ids and identity policies
// are kept by one local store, with `payments` registered.
func policyService(t *testing.T) (*Service, *policyRegistry, *artifacts.IncarnationStore) {
	t.Helper()
	return policyServiceAt(t, t.TempDir())
}

// policyServiceAt is policyService keeping its objects under dir.
func policyServiceAt(t *testing.T, dir string) (*Service, *policyRegistry, *artifacts.IncarnationStore) {
	t.Helper()
	ids, err := artifacts.NewIncarnationStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	reg := &policyRegistry{incarnationRegistry: newIncarnationRegistry("payments")}
	s := NewService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		AuditStore: artifacts.NewMemoryAuditStore(), Namespaces: reg, Incarnations: ids, NamespacePolicies: ids, IdentityAttemptsMaxExtra: 4})
	return s, reg, ids
}

// policyRegistry is incarnationRegistry whose Put updates a document in
// place, keeping its created_at and moving its etag, as the durable store
// does for an update; make still makes a namespace anew.
type policyRegistry struct {
	*incarnationRegistry
	writes       int
	refuseDelete bool
}

func (r *policyRegistry) Delete(ctx context.Context, name string) error {
	if r.refuseDelete {
		return artifacts.ErrNamespaceNotEmpty
	}
	return r.incarnationRegistry.Delete(ctx, name)
}

func (r *policyRegistry) Put(ctx context.Context, ns *orkstackv1.Namespace, cond artifacts.PutConditions) (*orkstackv1.Namespace, error) {
	r.mu.Lock()
	stored, ok := r.docs[ns.GetName()]
	switch {
	case !ok:
		r.mu.Unlock()
		return r.incarnationRegistry.Put(ctx, ns, cond)
	case cond.IfAbsent && stored.GetEtag() != "", cond.IfMatch != "" && cond.IfMatch != stored.GetEtag():
		r.mu.Unlock()
		return nil, artifacts.ErrPreconditionFailed
	}
	r.writes++
	next := proto.Clone(ns).(*orkstackv1.Namespace)
	next.CreatedAt = stored.GetCreatedAt()
	next.Etag = fmt.Sprintf("e%d", r.writes)
	r.docs[ns.GetName()] = next
	r.mu.Unlock()
	return r.Get(ctx, ns.GetName())
}

func getNS(t *testing.T, s *Service, name string) *orkstackv1.Namespace {
	t.Helper()
	got, err := s.GetNamespace(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceRequest{Name: name}))
	if err != nil {
		t.Fatal(err)
	}
	return got.Msg.GetNamespace()
}

func withPolicy(ns *orkstackv1.Namespace, edit func(*orkstackv1.NamespaceIdentity)) *orkstackv1.Namespace {
	out := proto.Clone(ns).(*orkstackv1.Namespace)
	if out.Identity == nil {
		out.Identity = &orkstackv1.NamespaceIdentity{}
	}
	edit(out.Identity)
	return out
}

func deployerPolicy(id *orkstackv1.NamespaceIdentity) {
	id.Audiences = []string{"https://vault.example"}
	id.Grants = map[string]*orkstackv1.Grant{"deployer": {Provider: "aws", Principal: "arn:aws:iam::1:role/deploy", Orkflows: []string{"deploy"}, Origins: []string{"submit"}}}
}

// TestUpdateNamespace_IdentityWritesOneObject: an update that changes the
// identity policy writes the policy alone, against its own etag, and leaves
// the namespace document as it was; one that also changes the document is
// refused; a stale policy etag is refused; a read shows the policy.
func TestUpdateNamespace_IdentityWritesOneObject(t *testing.T) {
	ctx := context.Background()
	s, reg, _ := policyService(t)
	before := getNS(t, s, "payments")
	if p := before.GetIdentity(); len(p.GetAudiences())+len(p.GetGrants()) != 0 || p.GetEtag() != "" {
		t.Fatalf("a namespace with no policy shows %v", p)
	}
	docBefore, _ := reg.Get(ctx, "payments")

	got, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: withPolicy(before, deployerPolicy)}))
	if err != nil {
		t.Fatal(err)
	}
	if id := got.Msg.GetNamespace().GetIdentity(); id.GetRevision() != 1 || id.GetEtag() == "" || id.GetGrants()["deployer"].GetPrincipal() != "arn:aws:iam::1:role/deploy" {
		t.Fatalf("the update answered %v", id)
	}
	docAfter, _ := reg.Get(ctx, "payments")
	if !proto.Equal(docBefore, docAfter) {
		t.Fatalf("an identity change rewrote the namespace document: %v then %v", docBefore, docAfter)
	}
	read := getNS(t, s, "payments")
	if read.GetIdentity().GetRevision() != 1 || read.GetIdentity().GetAudiences()[0] != "https://vault.example" || read.GetIdentity().GetNamespaceId() == "" {
		t.Fatalf("a read shows %v", read.GetIdentity())
	}

	// The first read's policy etag is stale now.
	stale := withPolicy(before, func(id *orkstackv1.NamespaceIdentity) { id.Audiences = []string{"https://other.example"} })
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: stale})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("a stale policy etag = %v", err)
	}
	both := withPolicy(read, func(id *orkstackv1.NamespaceIdentity) { id.IdentitiesCurrentOnly = true })
	both.Description = "changed too"
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: both})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a policy and a document change in one update = %v", err)
	}
	// A document-only update carrying the policy as read leaves the policy.
	doc := proto.Clone(read).(*orkstackv1.Namespace)
	doc.Description = "described"
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: doc})); err != nil {
		t.Fatal(err)
	}
	if again := getNS(t, s, "payments"); again.GetDescription() != "described" || again.GetIdentity().GetRevision() != 1 {
		t.Fatalf("after a document update: %v", again)
	}
	stored, _ := reg.Get(ctx, "payments")
	if len(stored.GetIdentity().GetGrants())+len(stored.GetIdentity().GetAudiences()) != 0 {
		t.Fatalf("the policy was stored in the namespace document: %v", stored.GetIdentity())
	}
}

// TestUpdateNamespace_AttemptsExtraAboveMax: a policy whose attempts_extra
// exceeds identity.attempts.max_extra is refused, naming the limit, and an
// invalid grant is refused as invalid.
func TestUpdateNamespace_AttemptsExtraAboveMax(t *testing.T) {
	ctx := context.Background()
	s, _, _ := policyService(t)
	ns := getNS(t, s, "payments")
	five := int32(5)
	over := withPolicy(ns, func(id *orkstackv1.NamespaceIdentity) { id.AttemptsExtra = &five })
	_, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: over}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !contains(err.Error(), "identity.attempts.max_extra") {
		t.Fatalf("attempts_extra over the deployment's max = %v", err)
	}
	bad := withPolicy(ns, func(id *orkstackv1.NamespaceIdentity) {
		id.Grants = map[string]*orkstackv1.Grant{"Bad": {Provider: "aws", Principal: "p", Orkflows: []string{"*"}}}
	})
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: bad})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("an invalid grant name = %v", err)
	}
}

// TestUpdateNamespace_IdentityNeedsPolicyUpdate: under enforce, a caller
// who may update the namespace but not its policy is refused an identity
// change.
func TestUpdateNamespace_IdentityNeedsPolicyUpdate(t *testing.T) {
	s, _, _ := policyService(t)
	a, _ := accessFor(t, authn.ModeEnforce, nil,
		&orkstackv1.Binding{Name: "ns-admins", Role: authz.RoleNamespaceAdmin, Scope: "namespace:payments", Subjects: []string{"user:corp:alice"}})
	s.access = a
	ctx := asAlice(authn.ModeEnforce)
	ns := getNS(t, s, "payments")
	_, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: withPolicy(ns, deployerPolicy)}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("an identity change without namespace.policy.update = %v", err)
	}
}

// TestDeleteNamespace_PolicyBeforeDocIdAfter: a delete removes the policy
// before the namespace document and the id after it, so the name made again
// starts with no policy.
func TestDeleteNamespace_PolicyBeforeDocIdAfter(t *testing.T) {
	ctx := context.Background()
	s, reg, ids := policyService(t)
	ns := getNS(t, s, "payments")
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: withPolicy(ns, deployerPolicy)})); err != nil {
		t.Fatal(err)
	}
	created := ns.GetCreatedAt().AsTime()
	if _, err := s.DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"})); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ids.NamespacePolicy(ctx, "payments", created); err != nil || ok {
		t.Fatalf("the deleted namespace's policy = %v, %v", ok, err)
	}
	if _, ok, _ := ids.NamespaceID(ctx, "payments", created); ok {
		t.Fatal("the deleted namespace's id is still recorded")
	}
	reg.make("payments")
	if again := getNS(t, s, "payments"); len(again.GetIdentity().GetGrants()) != 0 {
		t.Fatalf("the name made again inherits %v", again.GetIdentity())
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// TestCreateNamespace_RefusesAnIdentityPolicy: a namespace is created with
// no identity policy, so a create that carries one is refused and nothing is
// stored, in the document or beside it.
func TestCreateNamespace_RefusesAnIdentityPolicy(t *testing.T) {
	ctx := context.Background()
	s, reg, _ := policyService(t)
	ns := withPolicy(&orkstackv1.Namespace{Name: "billing"}, deployerPolicy)
	if _, err := s.CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{Namespace: ns})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a create with a policy = %v", err)
	}
	if _, err := reg.Get(ctx, "billing"); err == nil {
		t.Fatal("a refused create stored the namespace")
	}
}

// TestDeleteNamespace_ARefusedDeleteKeepsThePolicy: a delete the registry
// refuses after the policy was cleared puts the policy back.
func TestDeleteNamespace_ARefusedDeleteKeepsThePolicy(t *testing.T) {
	ctx := context.Background()
	s, reg, ids := policyService(t)
	ns := getNS(t, s, "payments")
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: withPolicy(ns, deployerPolicy)})); err != nil {
		t.Fatal(err)
	}
	reg.refuseDelete = true
	if _, err := s.DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"})); err == nil {
		t.Fatal("a refused delete succeeded")
	}
	p, ok, err := ids.NamespacePolicy(ctx, "payments", ns.GetCreatedAt().AsTime())
	if err != nil || !ok || len(p.Grants) != 1 || p.Generation != 3 {
		t.Fatalf("the policy after a refused delete = %+v, %v, %v", p, ok, err)
	}
}

// TestNamespaceIdentity_AnswersTheDeploymentsBound: every answer that
// carries a namespace's identity says the deployment's bound on
// attempts_extra beside the namespace's own allowance, one that sets none
// included.
func TestNamespaceIdentity_AnswersTheDeploymentsBound(t *testing.T) {
	ctx := context.Background()
	two := int32(2)
	for _, tc := range []struct {
		name      string
		own       *int32
		wantOwn   *int32
		wantBound int32
	}{
		{"a namespace with no allowance of its own", nil, nil, 4},
		{"a namespace with an allowance of its own", &two, &two, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, _ := policyService(t)
			check := func(where string, id *orkstackv1.NamespaceIdentity, wantOwn *int32) {
				t.Helper()
				if id == nil {
					t.Fatalf("%s: the answer carries no identity", where)
				}
				if id.GetAttemptsExtraMax() != tc.wantBound {
					t.Errorf("%s: attempts_extra_max = %d, want %d", where, id.GetAttemptsExtraMax(), tc.wantBound)
				}
				if (id.AttemptsExtra == nil) != (wantOwn == nil) || (wantOwn != nil && *id.AttemptsExtra != *wantOwn) {
					t.Errorf("%s: attempts_extra = %v, want %v", where, id.AttemptsExtra, wantOwn)
				}
			}
			check("GetNamespace before any write", getNS(t, s, "payments").GetIdentity(), nil)
			if tc.own != nil {
				next := withPolicy(getNS(t, s, "payments"), func(id *orkstackv1.NamespaceIdentity) { id.AttemptsExtra = tc.own })
				got, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: next}))
				if err != nil {
					t.Fatal(err)
				}
				check("UpdateNamespace", got.Msg.GetNamespace().GetIdentity(), tc.wantOwn)
				check("GetNamespace", getNS(t, s, "payments").GetIdentity(), tc.wantOwn)
			}
		})
	}
}

// TestPolicyChange_AnEchoedIdentityIsNoChange: a document read with
// GetNamespace and sent back to UpdateNamespace needs namespace.update only:
// the output-only parts of its identity (attempts_extra_max, revision, etag,
// namespace_id) are no change of policy, whether the namespace holds a policy
// or none; a changed policy still is.
func TestPolicyChange_AnEchoedIdentityIsNoChange(t *testing.T) {
	ctx := context.Background()
	s, _, _ := policyService(t)
	echo := func() *orkstackv1.UpdateNamespaceRequest {
		return &orkstackv1.UpdateNamespaceRequest{Namespace: getNS(t, s, "payments")}
	}
	if s.policyChange(ctx, echo()) {
		t.Fatal("an echoed namespace with no policy reads as a policy change")
	}
	set := withPolicy(getNS(t, s, "payments"), deployerPolicy)
	if !s.policyChange(ctx, &orkstackv1.UpdateNamespaceRequest{Namespace: set}) {
		t.Fatal("a changed policy does not read as one")
	}
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: set})); err != nil {
		t.Fatal(err)
	}
	if s.policyChange(ctx, echo()) {
		t.Fatal("an echoed namespace holding a policy reads as a policy change")
	}
}

// TestNamespaceIdentity_OnlyAnswersThatCarryItSayTheBound: identity is
// answered by GetNamespace and by an update of the policy; a list and an
// update of the document alone carry none, and so no bound.
func TestNamespaceIdentity_OnlyAnswersThatCarryItSayTheBound(t *testing.T) {
	ctx := context.Background()
	s, _, _ := policyService(t)
	next := getNS(t, s, "payments")
	next.Description = "payments team"
	got, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: next}))
	if err != nil {
		t.Fatal(err)
	}
	if id := got.Msg.GetNamespace().GetIdentity(); id.GetAttemptsExtraMax() != 0 {
		t.Errorf("a document-only update answered attempts_extra_max %d; identity is not part of its answer", id.GetAttemptsExtraMax())
	}
	list, err := s.ListNamespaces(ctx, connect.NewRequest(&orkstackv1.ListNamespacesRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, ns := range list.Msg.GetNamespaces() {
		if ns.GetIdentity() != nil {
			t.Errorf("ListNamespaces carries identity for %q", ns.GetName())
		}
	}
}

// failingPolicies is a policy store that cannot be read.
type failingPolicies struct{ NamespacePolicyStore }

func (failingPolicies) NamespacePolicy(context.Context, string, time.Time) (artifacts.NamespacePolicy, bool, error) {
	return artifacts.NamespacePolicy{}, false, errors.New("store down")
}

// TestPolicyChange_FailsClosedWhenThePolicyCannotBeRead: a policy that cannot
// be read reads as a change, so the stricter permission is asked.
func TestPolicyChange_FailsClosedWhenThePolicyCannotBeRead(t *testing.T) {
	s, _, _ := policyService(t)
	req := &orkstackv1.UpdateNamespaceRequest{Namespace: getNS(t, s, "payments")}
	s.namespacePolicies = failingPolicies{s.namespacePolicies}
	if !s.policyChange(context.Background(), req) {
		t.Fatal("an unreadable policy reads as no change")
	}
}

// TestPolicyChange_AnEditedBoundIsNoChange: attempts_extra_max is output
// only, so an echo whose bound was edited is still no change of policy.
func TestPolicyChange_AnEditedBoundIsNoChange(t *testing.T) {
	s, _, _ := policyService(t)
	ns := getNS(t, s, "payments")
	ns.Identity.AttemptsExtraMax = 99
	if s.policyChange(context.Background(), &orkstackv1.UpdateNamespaceRequest{Namespace: ns}) {
		t.Fatal("an edited attempts_extra_max reads as a policy change")
	}
}

// TestUpdateNamespace_ChangingAttemptsExtraNeedsThePolicyPermission: a
// caller with namespace.update alone is refused a change of attempts_extra,
// and one with namespace.policy.update too is not.
func TestUpdateNamespace_ChangingAttemptsExtraNeedsThePolicyPermission(t *testing.T) {
	two := int32(2)
	for _, tc := range []struct {
		name  string
		perms []string
		want  connect.Code
	}{
		{"namespace.update alone", []string{"namespace.update"}, connect.CodePermissionDenied},
		{"with namespace.policy.update", []string{"namespace.update", "namespace.policy.update"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, _ := policyService(t)
			a, _ := accessFor(t, authn.ModeEnforce, []*orkstackv1.Role{{Name: "updater", Permissions: tc.perms}},
				&orkstackv1.Binding{Name: "u", Role: "updater", Scope: "namespace:payments", Subjects: []string{"user:corp:alice"}})
			s.access = a
			next := withPolicy(getNS(t, s, "payments"), func(id *orkstackv1.NamespaceIdentity) { id.AttemptsExtra = &two })
			_, err := s.UpdateNamespace(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: next}))
			if tc.want == 0 {
				if err != nil {
					t.Fatalf("UpdateNamespace: %v", err)
				}
				return
			}
			if connect.CodeOf(err) != tc.want {
				t.Fatalf("UpdateNamespace = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestGrant_EventSourcesRoundTrip: a grant's event_sources are read from
// the request into the stored policy and answered back as they were, and a
// change to them alone is a change of the policy.
func TestGrant_EventSourcesRoundTrip(t *testing.T) {
	in := &orkstackv1.NamespaceIdentity{Grants: map[string]*orkstackv1.Grant{"sqs-read": {Provider: "aws", Principal: "arn:aws:iam::1:role/r",
		EventSources: []*orkstackv1.GrantEventSource{{Source: "orders", Orkflow: "ingest"}}}}}
	p := policyOf(in)
	if got := p.Grants["sqs-read"].EventSources; len(got) != 1 || got[0] != (artifacts.GrantEventSource{Source: "orders", Orkflow: "ingest"}) {
		t.Fatalf("stored = %+v", p.Grants["sqs-read"])
	}
	ns := &orkstackv1.Namespace{}
	fillPolicy(ns, p, 0)
	out := ns.GetIdentity().GetGrants()["sqs-read"].GetEventSources()
	if len(out) != 1 || out[0].GetSource() != "orders" || out[0].GetOrkflow() != "ingest" {
		t.Fatalf("answered = %+v", out)
	}
	other := policyOf(in)
	g := other.Grants["sqs-read"]
	g.EventSources = []artifacts.GrantEventSource{{Source: "orders", Orkflow: "other"}}
	other.Grants["sqs-read"] = g
	if samePolicy(p, other) {
		t.Fatal("a grant whose sources differ is the same policy")
	}
}

// TestUpdateNamespace_DefaultKeepsItsPolicy: `default`, whose document is
// synthesized until an update stores one, keeps its identity policy across
// that store. An update that repeats the policy writes nothing; a document
// update that stores default.json afterwards leaves the policy readable and
// changeable; and so does a store already in that state, a policy written
// while default was synthesized and its document stored since.
func TestUpdateNamespace_DefaultKeepsItsPolicy(t *testing.T) {
	ctx := context.Background()
	audience := func(a string) func(*orkstackv1.NamespaceIdentity) {
		return func(id *orkstackv1.NamespaceIdentity) { id.Audiences = []string{a} }
	}
	update := func(t *testing.T, s *Service, ns *orkstackv1.Namespace) *orkstackv1.Namespace {
		t.Helper()
		got, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: ns}))
		if err != nil {
			t.Fatalf("update of default: %v", err)
		}
		return got.Msg.GetNamespace()
	}
	stored := func(reg *policyRegistry) bool {
		reg.mu.Lock()
		defer reg.mu.Unlock()
		_, ok := reg.docs[artifacts.DefaultNamespace]
		return ok
	}
	wantAudience := func(t *testing.T, s *Service, want string, revision int64) {
		t.Helper()
		id := getNS(t, s, artifacts.DefaultNamespace).GetIdentity()
		if len(id.GetAudiences()) != 1 || id.GetAudiences()[0] != want || id.GetRevision() != revision {
			t.Fatalf("default's policy reads %v; want audience %s at revision %d", id, want, revision)
		}
	}

	t.Run("the same audience three times", func(t *testing.T) {
		s, reg, _ := policyService(t)
		for i := range 3 {
			update(t, s, withPolicy(getNS(t, s, artifacts.DefaultNamespace), audience("X")))
			wantAudience(t, s, "X", 1)
			if stored(reg) {
				t.Fatalf("update %d stored default's document; an identity update that changes nothing writes nothing", i+1)
			}
		}
		update(t, s, withPolicy(getNS(t, s, artifacts.DefaultNamespace), audience("Y")))
		wantAudience(t, s, "Y", 2)
	})

	t.Run("a document stored after the policy", func(t *testing.T) {
		s, reg, _ := policyService(t)
		update(t, s, withPolicy(getNS(t, s, artifacts.DefaultNamespace), audience("X")))
		doc := getNS(t, s, artifacts.DefaultNamespace)
		doc.Description = "described"
		update(t, s, doc)
		if !stored(reg) {
			t.Fatal("the control: a document update stores default's document")
		}
		wantAudience(t, s, "X", 1)
		// A repeat sent from a read another write has since replaced is
		// refused, never answered as a repeat.
		before := getNS(t, s, artifacts.DefaultNamespace)
		update(t, s, withoutIdentity(before)) // a document write, which moves the etag
		if getNS(t, s, artifacts.DefaultNamespace).GetEtag() == before.GetEtag() {
			t.Fatal("the control: the second write moves default's etag")
		}
		stale := withPolicy(before, audience("X"))
		if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: stale})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("a repeat with a stale etag = %v; want FailedPrecondition", err)
		}
		update(t, s, withPolicy(getNS(t, s, artifacts.DefaultNamespace), audience("Y")))
		wantAudience(t, s, "Y", 2)
	})

	t.Run("a store already in that state", func(t *testing.T) {
		s, reg, ids := policyService(t)
		// What the second of three updates left before this was fixed: a
		// policy bound to the synthesized document, and a document stored.
		if _, err := ids.SetNamespacePolicy(ctx, artifacts.DefaultNamespace, time.Unix(0, 0),
			artifacts.NamespacePolicy{Audiences: []string{"X"}}, 0, artifacts.PolicyWriter{}); err != nil {
			t.Fatal(err)
		}
		reg.make(artifacts.DefaultNamespace)
		wantAudience(t, s, "X", 1)
		update(t, s, withPolicy(getNS(t, s, artifacts.DefaultNamespace), audience("Y")))
		wantAudience(t, s, "Y", 2)
	})
}
