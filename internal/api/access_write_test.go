package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

var nina = &authn.Principal{Kind: authn.KindUser, ID: "user:corp:nina", Issuer: "corp", Method: authn.MethodJWT}

func asNina() context.Context {
	return authn.WithPrincipal(authn.WithMode(context.Background(), authn.ModeEnforce), nina)
}

// knownNamespaces is a registry holding exactly the names it lists.
type knownNamespaces []string

func (k knownNamespaces) Get(_ context.Context, name string) (*orkstackv1.Namespace, error) {
	if name == "" || name == artifacts.DefaultNamespace || slices.Contains(k, name) {
		return &orkstackv1.Namespace{Name: artifacts.ResolveNamespace(name)}, nil
	}
	return nil, artifacts.ErrNotFound
}
func (k knownNamespaces) List(context.Context) ([]*orkstackv1.Namespace, error) { return nil, nil }
func (k knownNamespaces) ListNames(context.Context) ([]string, error)           { return k, nil }
func (k knownNamespaces) Put(_ context.Context, ns *orkstackv1.Namespace, _ artifacts.PutConditions) (*orkstackv1.Namespace, error) {
	return ns, nil
}
func (k knownNamespaces) Delete(context.Context, string) error { return nil }

// accessWriter is an enforcing service whose document makes alice admin at
// the deployment and nina namespace-admin of payments.
func accessWriter(t *testing.T) (*Service, accessHandler) {
	t.Helper()
	s, h, _ := accessWriterOn(t)
	return s, h
}

// accessWriterOn is accessWriter with the bucket under its store.
func accessWriterOn(t *testing.T) (*Service, accessHandler, *artifacts.MemoryCAS) {
	t.Helper()
	s := NewService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		AuditStore: artifacts.NewMemoryAuditStore(), Namespaces: knownNamespaces{"payments", "billing"}})
	a, cas := accessFor(t, authn.ModeEnforce, nil,
		&orkstackv1.Binding{Name: "admins", Role: authz.RoleAdmin, Scope: "deployment", Subjects: []string{"user:corp:alice"}},
		&orkstackv1.Binding{Name: "payments-admins", Role: authz.RoleNamespaceAdmin, Scope: "namespace:payments", Subjects: []string{"user:corp:nina"}},
	)
	s.access = a
	return s, accessHandler{svc: s}, cas
}

func etagOf(t *testing.T, h accessHandler) (string, int64) {
	t.Helper()
	resp, err := h.GetAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.GetAccessRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	return resp.Msg.GetDocument().GetEtag(), resp.Msg.GetDocument().GetRevision()
}

func TestAccessWrite_RoleLifecycle(t *testing.T) {
	s, h := accessWriter(t)
	ctx := asAlice(authn.ModeEnforce)
	etag, rev := etagOf(t, h)
	role := &orkstackv1.Role{Name: "release-manager", Permissions: []string{"orkflow.read", "orkflow.promote"}}
	created, err := h.CreateRole(ctx, connect.NewRequest(&orkstackv1.CreateRoleRequest{Role: role, Etag: etag}))
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	next, nextRev := etagOf(t, h)
	if created.Msg.GetEtag() != next || next == etag || nextRev != rev+1 {
		t.Fatalf("after a create: etag %q (answered %q, was %q), revision %d (was %d)", next, created.Msg.GetEtag(), etag, nextRev, rev)
	}
	// The replica that wrote it decides from it at once.
	if got := s.access.Policies.Last(); got == nil || got.Revision != nextRev {
		t.Fatalf("the writing replica decides from revision %v, want %d", got, nextRev)
	}
	if _, ok := s.access.Policies.Last().RolePermissions("release-manager"); !ok {
		t.Fatal("the writing replica does not know the role it wrote")
	}
	// A write against an etag the document has moved past changes nothing.
	if _, err := h.UpdateRole(ctx, connect.NewRequest(&orkstackv1.UpdateRoleRequest{Role: role, Etag: etag})); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("a stale etag = %v; want aborted", err)
	}
	// Creating it twice, or a role of a built-in name, is refused.
	if _, err := h.CreateRole(ctx, connect.NewRequest(&orkstackv1.CreateRoleRequest{Role: role, Etag: next})); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("a second create = %v; want already_exists", err)
	}
	// An unknown permission is refused and writes nothing.
	bad := &orkstackv1.Role{Name: "release-manager", Permissions: []string{"orkflow.teleport"}}
	if _, err := h.UpdateRole(ctx, connect.NewRequest(&orkstackv1.UpdateRoleRequest{Role: bad, Etag: next})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("an unknown permission = %v; want invalid_argument", err)
	}
	if e, _ := etagOf(t, h); e != next {
		t.Fatal("a refused write changed the document")
	}
	// A role a binding names cannot be deleted; unbound, it can.
	if _, err := h.CreateBinding(ctx, connect.NewRequest(&orkstackv1.CreateBindingRequest{Etag: next,
		Binding: &orkstackv1.Binding{Name: "rm", Role: "release-manager", Scope: "namespace:payments", Subjects: []string{"user:corp:bob"}}})); err != nil {
		t.Fatalf("CreateBinding: %v", err)
	}
	cur, _ := etagOf(t, h)
	if _, err := h.DeleteRole(ctx, connect.NewRequest(&orkstackv1.DeleteRoleRequest{Name: "release-manager", Etag: cur})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("deleting a bound role = %v; want invalid_argument", err)
	}
	if _, err := h.DeleteBinding(ctx, connect.NewRequest(&orkstackv1.DeleteBindingRequest{Name: "rm", Etag: cur})); err != nil {
		t.Fatalf("DeleteBinding: %v", err)
	}
	cur, _ = etagOf(t, h)
	if _, err := h.DeleteRole(ctx, connect.NewRequest(&orkstackv1.DeleteRoleRequest{Name: "release-manager", Etag: cur})); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	cur, _ = etagOf(t, h)
	if _, err := h.DeleteRole(ctx, connect.NewRequest(&orkstackv1.DeleteRoleRequest{Name: "release-manager", Etag: cur})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("deleting a role that is gone = %v; want not_found", err)
	}
}

// TestAccessWrite_NobodyIsLockedOut: a change that leaves nobody able to
// change access again, with auth.admins empty, is refused.
func TestAccessWrite_NobodyIsLockedOut(t *testing.T) {
	_, h := accessWriter(t)
	etag, _ := etagOf(t, h)
	if _, err := h.DeleteBinding(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.DeleteBindingRequest{Name: "admins", Etag: etag})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("deleting the last admin binding = %v; want invalid_argument", err)
	}
}

// TestAccessWrite_AttestedIsRefused: a binding written through the API never
// says attested: an attested binding is an auth.orkers entry's, so a write
// that sets it is refused rather than stored without it.
func TestAccessWrite_AttestedIsRefused(t *testing.T) {
	_, h := accessWriter(t)
	b := &orkstackv1.Binding{Name: "gpu-orkers", Role: authz.RoleOrker, Scope: "pool:gpu",
		Subjects: []string{"serviceaccount:orker-gpu"}, Attested: "kubernetes"}
	etag, _ := etagOf(t, h)
	if _, err := h.CreateBinding(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.CreateBindingRequest{Etag: etag, Binding: b})); connect.CodeOf(err) != connect.CodeInvalidArgument ||
		!strings.Contains(err.Error(), "auth.orkers") {
		t.Fatalf("create with attested = %v; want invalid_argument naming auth.orkers", err)
	}
	b.Attested = ""
	if _, err := h.CreateBinding(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.CreateBindingRequest{Etag: etag, Binding: b})); err != nil {
		t.Fatalf("control, the same binding without attested: %v", err)
	}
	etag, _ = etagOf(t, h)
	b.Attested = "spiffe"
	if _, err := h.UpdateBinding(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.UpdateBindingRequest{Etag: etag, Binding: b})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("update with attested = %v; want invalid_argument", err)
	}
}

// TestAccessWrite_Delegation: access.bind at a namespace creates and
// deletes bindings there of a role its holder holds, and nothing else.
func TestAccessWrite_Delegation(t *testing.T) {
	_, h := accessWriter(t)
	ctx := asNina()
	bindingIn := func(name, role, scope string) *orkstackv1.Binding {
		return &orkstackv1.Binding{Name: name, Role: role, Scope: scope, Subjects: []string{"group:corp:payments-eng"}}
	}
	etag, _ := etagOf(t, h)
	if _, err := h.CreateBinding(ctx, connect.NewRequest(&orkstackv1.CreateBindingRequest{Etag: etag,
		Binding: bindingIn("payments-devs", authz.RoleDeveloper, "namespace:payments")})); err != nil {
		t.Fatalf("a namespace admin binding developer in its namespace: %v", err)
	}
	etag, _ = etagOf(t, h)
	for name, b := range map[string]*orkstackv1.Binding{
		"admin":             bindingIn("x", authz.RoleAdmin, "namespace:payments"),
		"another namespace": bindingIn("x", authz.RoleDeveloper, "namespace:billing"),
		"the deployment":    bindingIn("x", authz.RoleViewer, "deployment"),
	} {
		if _, err := h.CreateBinding(ctx, connect.NewRequest(&orkstackv1.CreateBindingRequest{Etag: etag, Binding: b})); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("a namespace admin binding %s = %v; want permission_denied", name, err)
		}
	}
	// Only access.write replaces a binding, and a delegate deletes only what
	// it could have made.
	if _, err := h.UpdateBinding(ctx, connect.NewRequest(&orkstackv1.UpdateBindingRequest{Etag: etag,
		Binding: bindingIn("payments-devs", authz.RoleViewer, "namespace:payments")})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("a delegate updating a binding = %v; want permission_denied", err)
	}
	if _, err := h.DeleteBinding(ctx, connect.NewRequest(&orkstackv1.DeleteBindingRequest{Name: "admins", Etag: etag})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("a delegate deleting the deployment's admins = %v; want permission_denied", err)
	}
	if _, err := h.DeleteBinding(ctx, connect.NewRequest(&orkstackv1.DeleteBindingRequest{Name: "payments-devs", Etag: etag})); err != nil {
		t.Errorf("a delegate deleting the binding it made: %v", err)
	}
	// Nobody else writes the document at all.
	if _, err := h.CreateRole(ctx, connect.NewRequest(&orkstackv1.CreateRoleRequest{Role: &orkstackv1.Role{Name: "r", Permissions: []string{"run.read"}}})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("a delegate creating a role = %v; want permission_denied", err)
	}
}

func TestAccessWrite_ServiceAccountsAndDisabled(t *testing.T) {
	_, h := accessWriter(t)
	ctx := asAlice(authn.ModeEnforce)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	pemKey := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	etag, _ := etagOf(t, h)
	sa := &orkstackv1.ServiceAccount{Name: "backup-bot", Keys: []*orkstackv1.ServiceAccountKey{{PublicKeyPem: pemKey}}}
	created, err := h.CreateServiceAccount(ctx, connect.NewRequest(&orkstackv1.CreateServiceAccountRequest{ServiceAccount: sa, Etag: etag}))
	if err != nil {
		t.Fatalf("CreateServiceAccount: %v", err)
	}
	if kid := created.Msg.GetServiceAccount().GetKeys()[0].GetKid(); kid == "" {
		t.Fatal("a stored key has no kid: the thumbprint is the key's name")
	}
	if created.Msg.GetServiceAccount().GetKeys()[0].GetAddedAt() == nil {
		t.Fatal("a stored key records no added_at")
	}
	if _, err := h.CreateServiceAccount(ctx, connect.NewRequest(&orkstackv1.CreateServiceAccountRequest{
		ServiceAccount: &orkstackv1.ServiceAccount{Name: authz.BreakGlassAccount}, Etag: created.Msg.GetEtag()})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("the break-glass name = %v; want invalid_argument", err)
	}
	etag, _ = etagOf(t, h)
	if _, err := h.DeleteServiceAccount(ctx, connect.NewRequest(&orkstackv1.DeleteServiceAccountRequest{Name: "backup-bot", Etag: etag})); err != nil {
		t.Fatalf("DeleteServiceAccount: %v", err)
	}
	etag, _ = etagOf(t, h)
	if _, err := h.SetPrincipalDisabled(ctx, connect.NewRequest(&orkstackv1.SetPrincipalDisabledRequest{PrincipalId: "user:corp:mallory", Disabled: true, Etag: etag})); err != nil {
		t.Fatalf("disable: %v", err)
	}
	etag, _ = etagOf(t, h)
	// Disabling again is a no-op answered with the same etag; enabling
	// removes it.
	again, err := h.SetPrincipalDisabled(ctx, connect.NewRequest(&orkstackv1.SetPrincipalDisabledRequest{PrincipalId: "user:corp:mallory", Disabled: true, Etag: etag}))
	if err != nil || again.Msg.GetEtag() != etag {
		t.Fatalf("disabling twice = %v, etag %q; want a no-op at %q", err, again.Msg.GetEtag(), etag)
	}
	if _, err := h.SetPrincipalDisabled(ctx, connect.NewRequest(&orkstackv1.SetPrincipalDisabledRequest{PrincipalId: "user:corp:mallory", Etag: etag})); err != nil {
		t.Fatalf("enable: %v", err)
	}
}

// TestAccessWrite_TheInterceptorAdmitsADelegate: access.bind admits a
// binding's create and delete in its own namespace at the interceptor, read
// for a delete from the stored binding, and nothing else.
func TestAccessWrite_TheInterceptorAdmitsADelegate(t *testing.T) {
	s, h := accessWriter(t)
	etag, _ := etagOf(t, h)
	if _, err := h.CreateBinding(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.CreateBindingRequest{Etag: etag,
		Binding: &orkstackv1.Binding{Name: "payments-devs", Role: authz.RoleDeveloper, Scope: "namespace:payments", Subjects: []string{"group:corp:eng"}}})); err != nil {
		t.Fatal(err)
	}
	a := s.access
	admitted := func(procedure string, msg proto.Message) bool {
		_, err := a.decide(asNina(), s, procedure, msg)
		return err == nil
	}
	if !admitted(orkstackv1connect.AccessServiceDeleteBindingProcedure, &orkstackv1.DeleteBindingRequest{Name: "payments-devs"}) {
		t.Error("a delegate deleting a binding of its namespace was refused at the interceptor")
	}
	if admitted(orkstackv1connect.AccessServiceDeleteBindingProcedure, &orkstackv1.DeleteBindingRequest{Name: "admins"}) {
		t.Error("a delegate deleting the deployment's admins was admitted")
	}
	if admitted(orkstackv1connect.AccessServiceDeleteBindingProcedure, &orkstackv1.DeleteBindingRequest{Name: "no-such"}) {
		t.Error("a delegate deleting a binding that does not exist was admitted")
	}
	if admitted(orkstackv1connect.AccessServiceCreateBindingProcedure, &orkstackv1.CreateBindingRequest{
		Binding: &orkstackv1.Binding{Name: "x", Role: authz.RoleViewer, Scope: "namespace:billing"}}) {
		t.Error("a delegate binding in another namespace was admitted")
	}
	if admitted(orkstackv1connect.AccessServiceUpdateBindingProcedure, &orkstackv1.UpdateBindingRequest{
		Binding: &orkstackv1.Binding{Name: "payments-devs", Role: authz.RoleViewer, Scope: "namespace:payments"}}) {
		t.Error("a delegate updating a binding was admitted")
	}
}

// TestAccessWrite_IsAuditedWithItsRevision: every write's record names the
// revision it produced.
func TestAccessWrite_IsAuditedWithItsRevision(t *testing.T) {
	s, h := accessWriter(t)
	ctx := asAlice(authn.ModeEnforce)
	etag, rev := etagOf(t, h)
	req := connect.NewRequest(&orkstackv1.CreateRoleRequest{Etag: etag, Role: &orkstackv1.Role{Name: "r", Permissions: []string{"run.read"}}})
	next := func(ctx context.Context, r connect.AnyRequest) (connect.AnyResponse, error) {
		return h.CreateRole(ctx, r.(*connect.Request[orkstackv1.CreateRoleRequest]))
	}
	if _, err := s.auditUnary(ctx, orkstackv1connect.AccessServiceCreateRoleProcedure, req, next); err != nil {
		t.Fatal(err)
	}
	page, err := s.audit.store.ListAuditRecords(context.Background(), artifacts.AuditQuery{
		Since: time.Now().Add(-time.Hour), Until: time.Now().Add(time.Hour), Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("revision=%d", rev+1)
	if len(page.Records) != 1 || page.Records[0].GetAction() != "access.role.create" || page.Records[0].GetTarget() != "r" ||
		page.Records[0].GetDetail() != want {
		t.Fatalf("records = %v; want one access.role.create of r with detail %q", page.Records, want)
	}
}

// TestAccessWrite_RecoveryCannotBeDisabled: the principals configuration
// makes admin (auth.admins, break-glass) and the caller itself are
// never disabled through the API, so no write ends the way back in
// (security review M1).
func TestAccessWrite_RecoveryCannotBeDisabled(t *testing.T) {
	s, h := accessWriter(t)
	configured, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:root"}, BreakGlass: true,
		Orkers: []authz.OrkerEntry{{Subject: "serviceaccount:orker-*", Pool: "main"}}})
	if err != nil {
		t.Fatal(err)
	}
	s.access.Configured = configured
	s.access.Policies.configured = configured
	ctx := asAlice(authn.ModeEnforce)
	for _, id := range []string{"serviceaccount:" + authz.BreakGlassAccount, "user:corp:root", "user:corp:alice"} {
		etag, _ := etagOf(t, h)
		if _, err := h.SetPrincipalDisabled(ctx, connect.NewRequest(&orkstackv1.SetPrincipalDisabledRequest{PrincipalId: id, Disabled: true, Etag: etag})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("disabling %s = %v; want invalid_argument", id, err)
		}
	}
	// An Orker bound by auth.orkers is disabled: the first step of the
	// stolen-Orker procedure works however the Orker was bound.
	for _, id := range []string{"serviceaccount:orker-1", "user:corp:mallory"} {
		etag, _ := etagOf(t, h)
		if _, err := h.SetPrincipalDisabled(ctx, connect.NewRequest(&orkstackv1.SetPrincipalDisabledRequest{PrincipalId: id, Disabled: true, Etag: etag})); err != nil {
			t.Fatalf("disabling %s: %v", id, err)
		}
	}
}

// TestGetAccess_AConfiguredBindingSaysItsAttestor: an auth.orkers entry
// that says attested: is answered with that attestor, for the Access page's
// mark; every other binding says none (e63-design.md §10, E63c).
func TestGetAccess_AConfiguredBindingSaysItsAttestor(t *testing.T) {
	s, h := accessWriter(t)
	configured, err := authz.CompileConfiguration(authz.Configuration{Orkers: []authz.OrkerEntry{
		{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/main/*", Pool: "main", Attested: "spiffe"},
		{Subject: "serviceaccount:orker-edge", Pool: "edge"}}})
	if err != nil {
		t.Fatal(err)
	}
	s.access.Configured = configured
	resp, err := h.GetAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.GetAccessRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, b := range resp.Msg.GetDocument().GetConfiguredBindings() {
		got[b.GetSubjects()[0]] = b.GetAttested()
	}
	if got["claims:spire:sub=spiffe://orkers.acme.dev/orker/main/*"] != "spiffe" || got["serviceaccount:orker-edge"] != "" {
		t.Fatalf("configured bindings' attested = %v", got)
	}
	for _, b := range resp.Msg.GetDocument().GetBindings() {
		if b.GetAttested() != "" {
			t.Fatalf("a stored binding says attested %q", b.GetAttested())
		}
	}
}

// TestGetAccess_AConfiguredBindingOfASharedCredential: one that configuration
// makes for a credential Orkers share is answered as one, as a stored one is.
func TestGetAccess_AConfiguredBindingOfASharedCredential(t *testing.T) {
	s, h := accessWriter(t)
	configured, err := authz.CompileConfiguration(authz.Configuration{Orkers: []authz.OrkerEntry{
		{Subject: "serviceaccount:orker-shared", Pool: "main", OrkerIDsAny: true}, {Subject: "serviceaccount:orker-own", Pool: "main"}}})
	if err != nil {
		t.Fatal(err)
	}
	s.access.Configured = configured
	resp, err := h.GetAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.GetAccessRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, b := range resp.Msg.GetDocument().GetConfiguredBindings() {
		got[strings.Join(b.GetSubjects(), ",")] = b.GetOrkerIdsAny()
	}
	if len(got) != 2 || !got["serviceaccount:orker-shared"] || got["serviceaccount:orker-own"] {
		t.Fatalf("%v", got)
	}
}

// TestAccessWrite_FirstWritersRace: where no document is stored, the etag a
// reader is answered names that absence, and a write carrying it is a
// create: of two first writers that both read nothing, one writes and the
// other is refused (aborted), never merged into what the first wrote. The
// sequential case (the second reads before the first writes) and two
// writers sent at once are both held to it.
func TestAccessWrite_FirstWritersRace(t *testing.T) {
	empty := func(t *testing.T) accessHandler {
		t.Helper()
		admins, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:alice"}})
		if err != nil {
			t.Fatal(err)
		}
		s := NewService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
			AuditStore: artifacts.NewMemoryAuditStore(), Namespaces: knownNamespaces{"payments"}})
		s.access = &AccessControl{Mode: authn.ModeEnforce, Configured: admins,
			Policies: NewPolicyCache(artifacts.NewAccessStoreOn(artifacts.NewMemoryCAS()), PolicyCacheOptions{Configured: admins})}
		return accessHandler{svc: s}
	}
	ctx := asAlice(authn.ModeEnforce)
	create := func(h accessHandler, name, etag string) error {
		_, err := h.CreateRole(ctx, connect.NewRequest(&orkstackv1.CreateRoleRequest{
			Role: &orkstackv1.Role{Name: name, Permissions: []string{"run.read"}}, Etag: etag}))
		return err
	}

	t.Run("one after the other", func(t *testing.T) {
		h := empty(t)
		absent, _ := etagOf(t, h)
		if absent == "" {
			t.Fatal("an absent document is answered with no etag: a write carrying it would be unconditional")
		}
		if err := create(h, "first", absent); err != nil {
			t.Fatalf("the first writer: %v", err)
		}
		if err := create(h, "second", absent); connect.CodeOf(err) != connect.CodeAborted {
			t.Fatalf("the second writer, which read the document absent = %v; want aborted", err)
		}
		if roles := storedRoleNames(t, h); fmt.Sprint(roles) != "[first]" {
			t.Fatalf("stored roles %v; want only the first writer's", roles)
		}
	})

	t.Run("at once", func(t *testing.T) {
		for range 20 {
			h := empty(t)
			absent, _ := etagOf(t, h)
			var wg sync.WaitGroup
			errs := make([]error, 2)
			start := make(chan struct{})
			for i := range errs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					errs[i] = create(h, fmt.Sprintf("writer-%d", i), absent)
				}()
			}
			close(start)
			wg.Wait()
			ok, aborted := 0, 0
			for _, err := range errs {
				switch {
				case err == nil:
					ok++
				case connect.CodeOf(err) == connect.CodeAborted:
					aborted++
				default:
					t.Fatalf("a writer failed otherwise: %v", err)
				}
			}
			if ok != 1 || aborted != 1 || len(storedRoleNames(t, h)) != 1 {
				t.Fatalf("%d written, %d aborted, stored %v; want one of each and one role", ok, aborted, storedRoleNames(t, h))
			}
		}
	})
}

func storedRoleNames(t *testing.T, h accessHandler) []string {
	t.Helper()
	resp, err := h.GetAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.GetAccessRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, r := range resp.Msg.GetDocument().GetRoles() {
		if !r.GetBuiltIn() {
			names = append(names, r.GetName())
		}
	}
	return names
}

// unreadableNamespaces is a registry that cannot be read: every name fails
// with the store's own error, never not-found.
type unreadableNamespaces struct{ knownNamespaces }

var errNamespacesDown = errors.New("the namespace registry did not answer")

func (unreadableNamespaces) Get(context.Context, string) (*orkstackv1.Namespace, error) {
	return nil, errNamespacesDown
}

// TestAccessWrite_AnUnreadableNamespaceIsUnavailable: a binding at a
// namespace, written or planned while the namespace registry cannot be
// read, is answered unavailable naming that, never invalid_argument saying
// the namespace does not exist.
func TestAccessWrite_AnUnreadableNamespaceIsUnavailable(t *testing.T) {
	base, _ := accessWriter(t)
	s := NewService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		AuditStore: artifacts.NewMemoryAuditStore(), Namespaces: unreadableNamespaces{}})
	s.access = base.access
	h := accessHandler{svc: s}
	ctx := asAlice(authn.ModeEnforce)
	etag, _ := etagOf(t, h)
	b := &orkstackv1.Binding{Name: "readers", Role: authz.RoleViewer, Scope: "namespace:payments", Subjects: []string{"user:corp:bob"}}
	_, err := h.CreateBinding(ctx, connect.NewRequest(&orkstackv1.CreateBindingRequest{Binding: b, Etag: etag}))
	if connect.CodeOf(err) != connect.CodeUnavailable || strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("CreateBinding = %v; want unavailable, naming that the namespace could not be read", err)
	}
	_, err = h.PlanAccess(ctx, connect.NewRequest(&orkstackv1.PlanAccessRequest{Yaml: "apiVersion: orkstack/v1\nkind: Access\n" +
		"bindings:\n  - name: readers\n    role: viewer\n    scope: namespace:payments\n    subjects:\n      - user:corp:bob\n"}))
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("PlanAccess = %v; want unavailable", err)
	}
}

// TestSetPrincipalDisabled_OrkerKey: orker:<id> is written through its own
// branch: a valid Orker id is disabled, whether or not any Orker of the
// inventory has it; an invalid id and the caller's own Orker id are refused,
// and nothing is written (e63-design.md §3.3, §9.2).
func TestSetPrincipalDisabled_OrkerKey(t *testing.T) {
	s, h := accessWriter(t)
	// ops is an admin whose credential also names an Orker, so only the
	// orker: branch can refuse its own key.
	configured, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"serviceaccount:ops"},
		Orkers: []authz.OrkerEntry{{Subject: "serviceaccount:orker-*", Pool: "main"}}})
	if err != nil {
		t.Fatal(err)
	}
	s.access.Configured = configured
	s.access.Policies.configured = configured
	disabled := func() []string {
		t.Helper()
		resp, err := h.GetAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.GetAccessRequest{}))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg.GetDocument().GetDisabled()
	}
	set := func(ctx context.Context, id string) error {
		etag, _ := etagOf(t, h)
		_, err := h.SetPrincipalDisabled(ctx, connect.NewRequest(&orkstackv1.SetPrincipalDisabledRequest{PrincipalId: id, Disabled: true, Etag: etag}))
		return err
	}
	self := authn.WithPrincipal(authn.WithMode(context.Background(), authn.ModeEnforce),
		&authn.Principal{Kind: authn.KindService, ID: "serviceaccount:ops", Issuer: "serviceaccount", OrkerID: "cluster/gpu/orker-0/u1"})
	for _, tc := range []struct {
		name string
		ctx  context.Context
		id   string
	}{
		{"empty", asAlice(authn.ModeEnforce), "orker:"},
		{"whitespace", asAlice(authn.ModeEnforce), "orker:edge 1"},
		{"too long", asAlice(authn.ModeEnforce), "orker:" + strings.Repeat("a", 201)},
		{"the caller's own", self, "orker:cluster/gpu/orker-0/u1"},
	} {
		if err := set(tc.ctx, tc.id); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v; want invalid_argument", tc.name, err)
		}
	}
	if got := disabled(); len(got) != 0 {
		t.Fatalf("a refused id was written: %v", got)
	}
	for _, id := range []string{"orker:edge-1", "orker:cluster/gpu/orker-1/u2"} {
		if err := set(asAlice(authn.ModeEnforce), id); err != nil {
			t.Fatalf("disabling %s: %v", id, err)
		}
	}
	// The caller's own key is refused; another Orker's is not.
	if err := set(self, "orker:edge-2"); err != nil {
		t.Fatalf("an Orker caller disabling another Orker: %v", err)
	}
	if got := disabled(); !slices.Equal(got, []string{"orker:edge-1", "orker:cluster/gpu/orker-1/u2", "orker:edge-2"}) {
		t.Fatalf("disabled = %v", got)
	}
}
