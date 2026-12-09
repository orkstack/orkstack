package api

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

var admitT0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

// admitStore is SourceAdmitStore's reads stated, and its writes kept.
type admitStore struct {
	policy  artifacts.NamespacePolicy
	access  *authz.Policy
	records map[string]artifacts.SourceAdmission // by digest/save
	readErr error
	answer  artifacts.RecordAnswer // a read's answer other than found or none
	written []artifacts.SourceAdmission
	specs   map[string][]byte // by digest, for a SourceChecker
}

func (a *admitStore) ReadSpec(_ context.Context, _, digest string) ([]byte, bool, error) {
	raw, ok := a.specs[digest]
	return raw, ok, nil
}

func (a *admitStore) NamespacePolicy(context.Context, string, time.Time) (artifacts.NamespacePolicy, time.Time, error) {
	return a.policy, admitT0, nil
}

func (a *admitStore) AccessPolicy(context.Context, time.Time) (*authz.Policy, time.Time, error) {
	return a.access, admitT0, nil
}

func (a *admitStore) ReadSourceAdmission(_ context.Context, _, _, digest, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error) {
	if a.readErr != nil {
		return artifacts.RecordRead[artifacts.SourceAdmission]{}, a.readErr
	}
	if a.answer != 0 {
		return artifacts.RecordRead[artifacts.SourceAdmission]{Answer: a.answer, Reason: "stated"}, nil
	}
	if r, ok := a.records[digest+"/"+save]; ok {
		return artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordFound, Value: r}, nil
	}
	return artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordNone}, nil
}

func (a *admitStore) WriteSourceAdmission(_ context.Context, r artifacts.SourceAdmission) (artifacts.SourceAdmission, bool, error) {
	a.written = append(a.written, r)
	if a.records == nil {
		a.records = map[string]artifacts.SourceAdmission{}
	}
	a.records[r.ServiceSpecSHA256+"/"+r.Save] = r
	return r, true, nil
}

func admitWorld(t *testing.T) (*Service, *admitStore) {
	t.Helper()
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1,
		Roles: []*orkstackv1.Role{{Name: "writer", Permissions: []string{"eventsource.write"}}},
		Bindings: []*orkstackv1.Binding{{Name: "writers", Role: "writer", Scope: "namespace:payments", Subjects: []string{"group:corp:payments"}},
			{Name: "bobs", Role: "writer", Scope: "namespace:payments", Subjects: []string{"user:corp:bob"}}}}
	access, err := authz.Compile(doc, nil, admitT0)
	if err != nil {
		t.Fatal(err)
	}
	store := &admitStore{policy: artifacts.NamespacePolicy{Audiences: []string{"https://bus.example", "https://reserved.example"}}, access: access}
	s := &Service{logger: slog.Default(), now: func() time.Time { return admitT0 }, issuer: testIssuer(t, ""), engineBuild: "b1",
		reservedAudiences: []string{"https://reserved.example"}}
	s.sourceHostsOf = func(context.Context, string) ([]string, []string, error) { return []string{"orker-a"}, nil, nil }
	s.AdmitEventSources(store)
	return s, store
}

func admitCtx() context.Context {
	ctx := authn.WithMode(context.Background(), authn.ModeEnforce)
	return authn.WithPrincipal(ctx, &authn.Principal{Kind: "user", ID: "user:corp:alice", Issuer: "corp", Groups: []string{"payments"}})
}

func admitSrc() *orkstackv1.EventSource {
	return &orkstackv1.EventSource{Id: "evs-0123456789abcdef", Namespace: "payments", Name: "orders", OrkflowName: "ingest", Pool: "main"}
}

func identitySpec(audience string) eventsources.ServiceSpec {
	return eventsources.ServiceSpec{Identities: []eventsources.SpecIdentity{{Name: "bus", Audience: audience, Refresh: "REFRESH_POLICY_REQUIRED"}}}
}

// TestAdmitSource_ASaveAdmitsUnderANewSave: a save of a spec that declares an
// identity writes its admission record under a new save, which the document
// then names; two saves never share one.
func TestAdmitSource_ASaveAdmitsUnderANewSave(t *testing.T) {
	s, store := admitWorld(t)
	src := admitSrc()
	digest := strings.Repeat("a", 64)
	if _, err := s.admitSource(admitCtx(), src, &orkstackv1.Namespace{Name: "payments"}, identitySpec("https://bus.example"), digest, saveBuild); err != nil {
		t.Fatal(err)
	}
	first := src.GetAdmissionSave()
	if !strings.HasPrefix(first, "sv-") || len(store.written) != 1 {
		t.Fatalf("admission_save = %q, written %d", first, len(store.written))
	}
	rec := store.written[0]
	if rec.Save != first || rec.ServiceSpecSHA256 != digest || rec.BuiltBy != artifacts.SourceBuiltBySave || rec.Writer != "user:corp:alice" ||
		len(rec.Table) != 1 || rec.Table[0].Audience != "https://bus.example" || rec.Pool != "main" || rec.Orkflow != "ingest" {
		t.Fatalf("record = %+v", rec)
	}
	if _, err := s.admitSource(admitCtx(), src, &orkstackv1.Namespace{Name: "payments"}, identitySpec("https://bus.example"), digest, saveBuild); err != nil {
		t.Fatal(err)
	}
	if src.GetAdmissionSave() == first {
		t.Fatal("two saves share one save id")
	}
}

// TestAdmitSource_ARestartDerivesFromItsSave: a restart is admitted under the
// stored save, held to the record that save wrote.
func TestAdmitSource_ARestartDerivesFromItsSave(t *testing.T) {
	s, store := admitWorld(t)
	stored := admitSrc()
	ns := &orkstackv1.Namespace{Name: "payments"}
	stored.ServiceDigest = strings.Repeat("a", 64)
	if _, err := s.admitSource(admitCtx(), stored, ns, identitySpec("https://bus.example"), stored.GetServiceDigest(), saveBuild); err != nil {
		t.Fatal(err)
	}
	next := admitSrc()
	b := sourceBuild{builtBy: artifacts.SourceBuiltByRestart, restarter: "user:corp:alice", stored: stored}
	if _, err := s.admitSource(admitCtx(), next, ns, identitySpec("https://bus.example"), strings.Repeat("b", 64), b); err != nil {
		t.Fatal(err)
	}
	if next.GetAdmissionSave() != stored.GetAdmissionSave() || len(store.written) != 2 || store.written[1].BuiltBy != artifacts.SourceBuiltByRestart ||
		store.written[1].ServiceSpecSHA256 != strings.Repeat("b", 64) {
		t.Fatalf("restart save %q (stored %q), written %+v", next.GetAdmissionSave(), stored.GetAdmissionSave(), store.written)
	}
	// A restart asking more than its save admitted is refused.
	if _, err := s.admitSource(admitCtx(), admitSrc(), ns, eventsources.ServiceSpec{Identities: []eventsources.SpecIdentity{
		{Name: "bus", Audience: "https://bus.example", Refresh: "REFRESH_POLICY_REQUIRED"},
		{Name: "more", Audience: "https://bus.example", Refresh: "REFRESH_POLICY_REQUIRED"}}}, strings.Repeat("c", 64), b); err == nil {
		t.Fatal("a restart widened its save's table")
	}
}

// TestAdmitSource_ARestartWhoseSaveCannotBeUsed: a store that does not answer
// is Unavailable, to try again; a save that is missing, malformed or whose
// record cannot be used is refused for good, naming a re-save. Each writes
// nothing.
func TestAdmitSource_ARestartWhoseSaveCannotBeUsed(t *testing.T) {
	ns := &orkstackv1.Namespace{Name: "payments"}
	for name, tc := range map[string]struct {
		save   string
		edit   func(*admitStore)
		code   connect.Code
		reason string
	}{
		"the store does not answer": {save: "sv-0123456789abcdefghjkmnpqrs", edit: func(a *admitStore) { a.readErr = errors.New("store down") },
			code: connect.CodeUnavailable, reason: "IDENTITY_UNAVAILABLE"},
		"a save whose record is gone": {save: "sv-0123456789abcdefghjkmnpqrs", code: connect.CodeFailedPrecondition, reason: "IDENTITY_NOT_ADMITTED"},
		"no save":                     {code: connect.CodeFailedPrecondition, reason: "re-save"},
		"a save that is no id":        {save: "../x", code: connect.CodeFailedPrecondition, reason: "re-save"},
		"a record not readable":       {save: "sv-0123456789abcdefghjkmnpqrs", edit: func(a *admitStore) { a.answer = artifacts.RecordInvalid }, code: connect.CodeFailedPrecondition, reason: "re-save"},
		"a record too new":            {save: "sv-0123456789abcdefghjkmnpqrs", edit: func(a *admitStore) { a.answer = artifacts.RecordUnsupported }, code: connect.CodeFailedPrecondition, reason: "re-save"},
	} {
		t.Run(name, func(t *testing.T) {
			s, store := admitWorld(t)
			if tc.edit != nil {
				tc.edit(store)
			}
			stored := admitSrc()
			stored.ServiceDigest, stored.AdmissionSave = strings.Repeat("a", 64), tc.save
			b := sourceBuild{builtBy: artifacts.SourceBuiltByRestart, restarter: "user:corp:alice", stored: stored}
			_, err := s.admitSource(admitCtx(), admitSrc(), ns, identitySpec("https://bus.example"), strings.Repeat("b", 64), b)
			if connect.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.reason) || len(store.written) != 0 {
				t.Fatalf("err = %v (%v), written %d; want %v naming %q and nothing written", err, connect.CodeOf(err), len(store.written), tc.code, tc.reason)
			}
		})
	}
}

// TestAdmitSource_ThePoolItsInstancesWaitIn: under a default bound to the gpu
// pool, a source that names no pool is admitted for gpu, and the hosts asked
// are those polling gpu's source channel, as the source workflow resolves it.
func TestAdmitSource_ThePoolItsInstancesWaitIn(t *testing.T) {
	s, store := admitWorld(t)
	s.rawQueue = "ork-pool-gpu"
	var asked string
	s.sourceHostsOf = func(_ context.Context, channel string) ([]string, []string, error) {
		asked = channel
		return []string{"orker-a"}, nil, nil
	}
	src := admitSrc()
	src.Pool = ""
	if _, err := s.admitSource(admitCtx(), src, &orkstackv1.Namespace{Name: "payments"}, identitySpec("https://bus.example"), strings.Repeat("a", 64), saveBuild); err != nil {
		t.Fatal(err)
	}
	want, err := task.QueueForSource("gpu", "ork-pool-gpu")
	if err != nil {
		t.Fatal(err)
	}
	if asked != want || len(store.written) != 1 || store.written[0].Pool != "gpu" {
		t.Fatalf("asked %q (want %q), written %+v; want pool gpu", asked, want, store.written)
	}
}

func TestSourceHostsOn(t *testing.T) {
	host := func(id, pool string, instances int32, identity bool) *orkstackv1.Orker {
		return &orkstackv1.Orker{OrkerId: id, Pool: pool, IdentitySupported: identity, ServiceHost: &orkstackv1.ServiceHost{MaxInstances: instances}}
	}
	rows := []*orkstackv1.Orker{
		host("a", "gpu", 2, true), host("b", "main", 2, false), host("c", "", 2, true),
		host("d", "batch", 2, true), host("e", "gpu", 0, true),
	}
	for name, tc := range map[string]struct {
		pool, raw        string
		support, lacking string
	}{
		"the default pool under either name": {pool: "main", support: "c", lacking: "b"},
		"a named pool":                       {pool: "gpu", support: "a"},
		"a default bound to gpu":             {pool: "main", raw: "ork-pool-gpu", support: "a,c", lacking: "b"},
		"no host":                            {pool: "other"},
	} {
		t.Run(name, func(t *testing.T) {
			channel, err := task.QueueForSource(tc.pool, tc.raw)
			if err != nil {
				t.Fatal(err)
			}
			support, lacking := sourceHostsOn(rows, channel, tc.raw)
			if strings.Join(support, ",") != tc.support || strings.Join(lacking, ",") != tc.lacking {
				t.Fatalf("supporting %v, lacking %v; want %q, %q", support, lacking, tc.support, tc.lacking)
			}
		})
	}
}

func TestAdmitSource_Refusals(t *testing.T) {
	ns := &orkstackv1.Namespace{Name: "payments"}
	for name, tc := range map[string]struct {
		ctx     context.Context
		spec    eventsources.ServiceSpec
		edit    func(*Service)
		restart bool
		reason  string
	}{
		"a reserved audience":              {ctx: admitCtx(), spec: identitySpec("https://reserved.example"), reason: "IDENTITY_AUDIENCE_RESERVED"},
		"an audience not allowed":          {ctx: admitCtx(), spec: identitySpec("https://elsewhere.example"), reason: "IDENTITY_NOT_PERMITTED"},
		"an asserted writer":               {ctx: authn.WithMode(context.Background(), authn.ModeAsserted), spec: identitySpec("https://bus.example"), reason: "IDENTITY_NOT_ADMITTED"},
		"no admission on this engine":      {ctx: admitCtx(), spec: identitySpec("https://bus.example"), edit: func(s *Service) { s.sourceAdmit = nil }, reason: "IDENTITY_NOT_ADMITTED"},
		"tokens too short for the readmit": {ctx: admitCtx(), spec: identitySpec("https://bus.example"), edit: func(s *Service) { s.sourceIdentityUnavailable = "too short" }, reason: eventsources.ReasonSourceIdentityUnavailable},
		"a restart, tokens too short":      {ctx: admitCtx(), spec: identitySpec("https://bus.example"), edit: func(s *Service) { s.sourceIdentityUnavailable = "too short" }, restart: true, reason: eventsources.ReasonSourceIdentityUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			s, store := admitWorld(t)
			if tc.edit != nil {
				tc.edit(s)
			}
			src := admitSrc()
			b := saveBuild
			if tc.restart {
				stored := admitSrc()
				stored.AdmissionSave = "sv-stored"
				b = sourceBuild{builtBy: artifacts.SourceBuiltByRestart, restarter: "user:corp:alice", stored: stored}
			}
			_, err := s.admitSource(tc.ctx, src, ns, tc.spec, strings.Repeat("a", 64), b)
			if err == nil || !strings.Contains(err.Error(), tc.reason) || src.GetAdmissionSave() != "" || len(store.written) != 0 {
				t.Fatalf("err = %v, save %q, written %d; want %s and nothing written", err, src.GetAdmissionSave(), len(store.written), tc.reason)
			}
		})
	}
}

// TestAdmitSource_ASpecThatDeclaresNothing: nothing is read or written, and
// the document names no save.
func TestAdmitSource_ASpecThatDeclaresNothing(t *testing.T) {
	s, store := admitWorld(t)
	s.sourceAdmit = nil
	src := admitSrc()
	src.AdmissionSave = "sv-left-over"
	if _, err := s.admitSource(context.Background(), src, &orkstackv1.Namespace{Name: "payments"}, eventsources.ServiceSpec{}, strings.Repeat("a", 64), saveBuild); err != nil {
		t.Fatal(err)
	}
	if src.GetAdmissionSave() != "" || len(store.written) != 0 {
		t.Fatalf("save %q, written %d", src.GetAdmissionSave(), len(store.written))
	}
}

// TestEventSource_AClientsAdmissionSaveIsIgnored: admission_save is the
// engine's; a create or an update that sends one has it cleared.
func TestEventSource_AClientsAdmissionSaveIsIgnored(t *testing.T) {
	src := admitSrc()
	src.AdmissionSave = "sv-forged"
	src.BinderBinding = &orkstackv1.BindingRef{Name: "forged"}
	eventsources.ClearOutputOnly(src)
	if src.GetAdmissionSave() != "" || src.GetBinderBinding() != nil {
		t.Fatal("a create keeps a client's admission_save or binder_binding")
	}
	stored, next := admitSrc(), admitSrc()
	stored.AdmissionSave, next.AdmissionSave = "sv-real", "sv-forged"
	eventsources.CarryOutputOnly(stored, next)
	if next.GetAdmissionSave() != "sv-real" {
		t.Fatalf("an update took %q", next.GetAdmissionSave())
	}
}

// TestAdmitSource_ABindingByAnotherWriterIsAdmittedAgain: a save that binds a
// writer other than the one its save was admitted under (a --rebind, or a
// change to what the source submits) admits the spec again under a new save
// naming the binder, and the binder's eventsource.write is then what the
// source rests on: with the first writer's binding gone, the new save is
// still allowed and the first one is revoked. A binding by the same writer,
// and a judging-only update by anyone, admit nothing again.
func TestAdmitSource_ABindingByAnotherWriterIsAdmittedAgain(t *testing.T) {
	s, store := admitWorld(t)
	ns := &orkstackv1.Namespace{Name: "payments"}
	built := admitSrc()
	built.Uses, built.Image = "ghcr.io/acme/source@sha256:"+strings.Repeat("b", 64), "ghcr.io/acme/source@sha256:"+strings.Repeat("b", 64)
	built.Identities = []*orkstackv1.IdentityRef{{Name: "bus", Audience: "https://bus.example"}}
	spec, raw, digest, err := eventsources.BuildServiceSpec(built, eventsources.Image{Contracts: []int32{1}, Profiles: []int32{1}}, eventsources.Limits{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	store.specs = map[string][]byte{digest: raw}
	bob := authn.WithPrincipal(authn.WithMode(context.Background(), authn.ModeEnforce),
		&authn.Principal{Kind: "user", ID: "user:corp:bob", Issuer: "corp"})

	stored := admitSrc()
	stored.ServiceDigest = digest
	if _, err := s.admitSource(admitCtx(), stored, ns, spec, digest, saveBuild); err != nil {
		t.Fatal(err)
	}
	first := stored.GetAdmissionSave()
	edited := func(edit func(*orkstackv1.EventSource)) *orkstackv1.EventSource {
		n := proto.Clone(stored).(*orkstackv1.EventSource)
		edit(n)
		return n
	}
	same := edited(func(*orkstackv1.EventSource) {})
	newMap := edited(func(n *orkstackv1.EventSource) {
		n.Map = map[string]*orkstackv1.MapRule{"order_id": {Pointer: "/order"}}
	})
	newInput := edited(func(n *orkstackv1.EventSource) {
		data, _ := structpb.NewStruct(map[string]any{"region": "us"})
		n.Input = &orkstackv1.Payload{Data: data}
	})
	judging := edited(func(n *orkstackv1.EventSource) {
		n.Match = []*orkstackv1.MatchRule{{Pointer: "/kind", Equals: structpb.NewStringValue("order")}}
	})
	gone := edited(func(n *orkstackv1.EventSource) { n.AdmissionSave = "sv-gone" })
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		next   *orkstackv1.EventSource
		rebind bool
		want   bool
	}{
		{"a rebind by the save's own writer", admitCtx(), same, true, false},
		{"a map edit by the save's own writer", admitCtx(), newMap, false, false},
		{"a judging-only update by another writer", bob, judging, false, false},
		{"a map edit by another writer, with no --rebind", bob, newMap, false, true},
		{"a rebind by another writer", bob, same, true, true},
		{"an input edit by another writer", bob, newInput, false, true},
		{"a rebind whose save has no record", bob, gone, true, true},
	} {
		from := stored
		if tc.next == gone {
			from = gone
		}
		again, err := s.bindReadmits(tc.ctx, from, tc.next, tc.rebind)
		if again != tc.want || err != nil {
			t.Fatalf("%s: admitted again %v, %v; want %v", tc.name, again, err, tc.want)
		}
	}
	next := proto.Clone(stored).(*orkstackv1.EventSource)
	if _, err := s.admitSource(bob, next, ns, spec, digest, saveBuild); err != nil {
		t.Fatal(err)
	}
	rec := store.written[len(store.written)-1]
	if next.GetAdmissionSave() == first || rec.Save != next.GetAdmissionSave() || rec.Writer != "user:corp:bob" || rec.WriterBinding.Name != "bobs" {
		t.Fatalf("save %q (first %q), record %+v; want a new save naming bob and binding bobs", next.GetAdmissionSave(), first, rec)
	}

	// The first writer's binding goes.
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1,
		Roles:    []*orkstackv1.Role{{Name: "writer", Permissions: []string{"eventsource.write"}}},
		Bindings: []*orkstackv1.Binding{{Name: "bobs", Role: "writer", Scope: "namespace:payments", Subjects: []string{"user:corp:bob"}}}}
	if store.access, err = authz.Compile(doc, nil, admitT0); err != nil {
		t.Fatal(err)
	}
	checker := identity.NewSourceChecker(store)
	ask := func(save string) identity.SourceAnswer {
		a, err := checker.SourceStillAllowed(context.Background(), identity.SourceAsk{Namespace: "payments", SourceID: stored.GetId(), Source: stored.GetName(),
			Orkflow: stored.GetOrkflowName(), Resource: authz.Resource{Namespace: "payments", Orkflow: stored.GetOrkflowName()},
			Digest: digest, Save: save, Purpose: identity.SourcePurposeHoldDown, Since: admitT0})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	if a := ask(next.GetAdmissionSave()); a.Verdict != identity.SourceAllowed {
		t.Fatalf("the rebound save: %+v; want allowed", a)
	}
	if a := ask(first); a.Verdict != identity.SourceRevoked {
		t.Fatalf("the first writer's save: %+v; want revoked (the control)", a)
	}
}
