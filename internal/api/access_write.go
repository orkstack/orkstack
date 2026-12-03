package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// accessWriteAttempts bounds how often a write whose caller named no etag
// reads the document again after losing the swap (authn-authz.md §6.2).
const accessWriteAttempts = 3

// accessEdit changes doc, a copy of the stored document, deciding against
// current, the policy compiled from exactly the document it replaces. It
// returns the change's one-line summary for the revision, or "" for a
// change that changes nothing, which is answered without a write.
type accessEdit func(doc *orkstackv1.AccessDocument, current *authz.Policy) (string, error)

// writeAccess is every AccessService write: read the head, check the
// caller's etag, change one thing, validate the whole, write the revision,
// swap. A caller's etag the head has moved past is aborted; a caller that
// named none is retried from a fresh read, three times, then aborted. A
// document not stored yet has the etag artifacts.AccessAbsentETag, and its
// first revision is written create-only: a caller that read it absent and
// meets one written since is aborted, never merged into it.
func (h accessHandler) writeAccess(ctx context.Context, header http.Header, etag string, edit accessEdit) (*artifacts.AccessHead, error) {
	a := h.svc.access
	if a.Policies == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine keeps no access document"))
	}
	store := a.Policies.store
	for attempt := 0; attempt < accessWriteAttempts; attempt++ {
		readCtx, cancel := context.WithTimeout(ctx, a.Policies.readTime)
		head, err := store.Get(readCtx)
		cancel()
		switch {
		case errors.Is(err, artifacts.ErrNotFound):
			head = nil
		case err != nil:
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("read the access document: %w", err))
		}
		var stored *orkstackv1.AccessDocument
		current := artifacts.AccessAbsentETag
		if head != nil {
			stored, current = head.Document, head.ETag
		}
		if etag != "" && etag != current {
			return nil, connect.NewError(connect.CodeAborted, errors.New("the access document changed since it was read; read it again and retry"))
		}
		policy, err := authz.Compile(stored, a.Configured, a.Policies.now())
		if err != nil {
			return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("the stored access document does not compile: %w", err))
		}
		doc := &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion}
		if stored != nil {
			doc = proto.Clone(stored).(*orkstackv1.AccessDocument)
		}
		change, err := edit(doc, policy)
		if err != nil {
			return nil, err
		}
		if change == "" {
			return head, nil
		}
		if _, err := authz.Validate(doc, h.validateOptions(ctx)); err != nil {
			return nil, validateError(err)
		}
		who := authn.Recorded(ctx, header)
		written, err := store.Write(ctx, doc, head, artifacts.AccessWrite{At: a.Policies.now(), By: who.ID, ByVerified: who.Verified, Change: change})
		switch {
		case errors.Is(err, artifacts.ErrPreconditionFailed) && etag == "":
			continue
		case errors.Is(err, artifacts.ErrPreconditionFailed):
			return nil, connect.NewError(connect.CodeAborted, errors.New("the access document changed while it was written; read it again and retry"))
		case err != nil:
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("write the access document: %w", err))
		}
		a.Policies.Wrote(written)
		noteAudit(ctx, fmt.Sprintf("revision=%d", written.Meta.Revision))
		return written, nil
	}
	return nil, connect.NewError(connect.CodeAborted, fmt.Errorf("the access document changed under %d attempts; retry", accessWriteAttempts))
}

// validateOptions are the facts a write is validated against: the trusted
// issuers' kept claims, which namespaces exist, and whether auth.admins
// names anyone.
func (h accessHandler) validateOptions(ctx context.Context) authz.ValidateOptions {
	a := h.svc.access
	opts := authz.ValidateOptions{
		NamespaceExists: func(name string) (bool, error) {
			if name == artifacts.DefaultNamespace {
				return true, nil
			}
			_, err := h.svc.namespace(ctx, name)
			if err == nil {
				return true, nil
			}
			switch connect.CodeOf(err) {
			case connect.CodeNotFound, connect.CodeInvalidArgument, connect.CodeFailedPrecondition:
				// Not found, a name no store holds, or no namespace
				// registry: the namespace does not exist here.
				return false, nil
			}
			return false, err
		},
	}
	for _, b := range a.Configured {
		if b.Rule == authz.ConfigAdminsRule {
			opts.AdminsConfigured = true
		}
	}
	if a.Authenticator != nil {
		issuers := a.Authenticator.Issuers
		opts.Issuer = func(name string) (authz.IssuerFacts, bool) {
			iss, ok := issuers.ByName(name)
			if !ok {
				return authz.IssuerFacts{}, false
			}
			return authz.IssuerFacts{Claims: iss.Claims}, true
		}
	}
	return opts
}

// validateError is a Validate refusal as an RPC error: unavailable when a
// fact it needs could not be read, invalid_argument otherwise.
func validateError(err error) error {
	if errors.Is(err, authz.ErrFactUnreadable) {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	return connect.NewError(connect.CodeInvalidArgument, err)
}

// mayWrite is access.write at the deployment, decided against the document
// a write replaces.
func mayWrite(ctx context.Context, current *authz.Policy) error {
	_, err := authz.Authorize(authz.Request{Action: authz.Action(authz.PermAccessWrite),
		Subject: subjectOf(authn.FromContext(ctx)), Policy: current})
	return deniedAsConnect(err)
}

// mayBind is access.write at the deployment, or the delegation rule for a
// binding of role at scope (authz.MayDelegate).
func mayBind(ctx context.Context, current *authz.Policy, role, scope string) error {
	if mayWrite(ctx, current) == nil {
		return nil
	}
	sc, err := authz.ParseScope(scope)
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	return deniedAsConnect(authz.MayDelegate(current, subjectOf(authn.FromContext(ctx)), role, sc))
}

func deniedAsConnect(err error) error {
	var denied *authz.DeniedError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &denied) && denied.Reason == authz.ReasonUnauthenticated:
		return connect.NewError(connect.CodeUnauthenticated, err)
	case errors.As(err, &denied):
		return connect.NewError(connect.CodePermissionDenied, err)
	}
	return connect.NewError(connect.CodeInternal, err)
}

func notFound(kind, name string) error {
	return connect.NewError(connect.CodeNotFound, fmt.Errorf("%s %q does not exist", kind, name))
}

func exists(kind, name string) error {
	return connect.NewError(connect.CodeAlreadyExists, fmt.Errorf("%s %q already exists", kind, name))
}

func etagOfHead(head *artifacts.AccessHead) string {
	if head == nil {
		return artifacts.AccessAbsentETag
	}
	return head.ETag
}

// --- roles ---------------------------------------------------------------

func (h accessHandler) CreateRole(ctx context.Context, req *connect.Request[orkstackv1.CreateRoleRequest]) (*connect.Response[orkstackv1.CreateRoleResponse], error) {
	role := req.Msg.GetRole()
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		if role == nil {
			return "", connect.NewError(connect.CodeInvalidArgument, errors.New("role is required"))
		}
		if slices.ContainsFunc(doc.GetRoles(), func(r *orkstackv1.Role) bool { return r.GetName() == role.GetName() }) {
			return "", exists("role", role.GetName())
		}
		doc.Roles = append(doc.Roles, proto.Clone(role).(*orkstackv1.Role))
		return "create role " + role.GetName(), nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.CreateRoleResponse{Role: role, Etag: etagOfHead(head)}), nil
}

func (h accessHandler) UpdateRole(ctx context.Context, req *connect.Request[orkstackv1.UpdateRoleRequest]) (*connect.Response[orkstackv1.UpdateRoleResponse], error) {
	role := req.Msg.GetRole()
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		i := slices.IndexFunc(doc.GetRoles(), func(r *orkstackv1.Role) bool { return r.GetName() == role.GetName() })
		if i < 0 {
			return "", notFound("role", role.GetName())
		}
		if proto.Equal(doc.Roles[i], role) {
			return "", nil
		}
		doc.Roles[i] = proto.Clone(role).(*orkstackv1.Role)
		return "update role " + role.GetName(), nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.UpdateRoleResponse{Role: role, Etag: etagOfHead(head)}), nil
}

func (h accessHandler) DeleteRole(ctx context.Context, req *connect.Request[orkstackv1.DeleteRoleRequest]) (*connect.Response[orkstackv1.DeleteRoleResponse], error) {
	name := req.Msg.GetName()
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		i := slices.IndexFunc(doc.GetRoles(), func(r *orkstackv1.Role) bool { return r.GetName() == name })
		if i < 0 {
			return "", notFound("role", name)
		}
		if j := slices.IndexFunc(doc.GetBindings(), func(b *orkstackv1.Binding) bool { return b.GetRole() == name }); j >= 0 {
			return "", connect.NewError(connect.CodeInvalidArgument,
				fmt.Errorf("role %q is bound by binding %q; delete or change that binding first", name, doc.Bindings[j].GetName()))
		}
		doc.Roles = slices.Delete(doc.Roles, i, i+1)
		return "delete role " + name, nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.DeleteRoleResponse{Etag: etagOfHead(head)}), nil
}

// --- bindings ------------------------------------------------------------

// errNothingToPin answers a repin of a binding whose scope names nothing
// that exists now: it matches by name until something does.
func errNothingToPin(scope string) error {
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"nothing exists at %s to pin the binding to; it matches by name until something does, and its next save pins it", scope))
}

// pinsByIncarnation reports whether a binding at scope is pinned to an
// incarnation: only a namespace's or an Orkflow's can be made again.
func pinsByIncarnation(scope string) bool {
	sc, err := authz.ParseScope(scope)
	return err == nil && (sc.Kind == authz.ScopeNamespace || sc.Kind == authz.ScopeOrkflow)
}

// scopeID is the id of what a namespace or Orkflow scope names now: minted
// on first need when ensure is set (a save pins), only read otherwise; ""
// for another kind of scope, for one that names nothing that exists, and
// with no id store wired.
func (s *Service) scopeID(ctx context.Context, scope string, ensure bool) (string, error) {
	sc, err := authz.ParseScope(scope)
	if err != nil {
		return "", nil
	}
	switch sc.Kind {
	case authz.ScopeNamespace:
		return s.namespaceID(ctx, sc.Namespace, ensure)
	case authz.ScopeOrkflow:
		return s.orkflowID(ctx, sc.Namespace, sc.Orkflow, ensure)
	}
	return "", nil
}

// cachedScopeID is scopeID's read, through the ids an access decision
// caches (incarnationCacheTTL).
func (s *Service) cachedScopeID(ctx context.Context, scope string) (string, error) {
	sc, err := authz.ParseScope(scope)
	if err != nil || (sc.Kind != authz.ScopeNamespace && sc.Kind != authz.ScopeOrkflow) {
		return "", nil
	}
	key := incarnationKey(sc.Namespace, "")
	if sc.Kind == authz.ScopeOrkflow {
		key = incarnationKey(sc.Namespace, sc.Orkflow)
	}
	return s.cachedID(key, func() (string, error) { return s.scopeID(ctx, scope, false) })
}

// answerSaved is a saved binding as a response shows it. The write is
// committed, so a pin whose ids cannot be read now is answered as pinned
// and logged, never as a failed save.
func (s *Service) answerSaved(ctx context.Context, b *orkstackv1.Binding) *orkstackv1.Binding {
	out, err := s.answerAccessBinding(ctx, b)
	if err != nil {
		s.logger.Warn("the binding was saved; whether its pin is stale could not be read", "binding", b.GetName(), "error", err)
		return answeredBinding(b)
	}
	return out
}

// answerAccessBinding is a stored binding as a response shows it, with a pin
// that no longer names what its scope names now shown as stale.
func (s *Service) answerAccessBinding(ctx context.Context, b *orkstackv1.Binding) (*orkstackv1.Binding, error) {
	out := answeredBinding(b)
	if out.GetPin() != orkstackv1.BindingPin_BINDING_PIN_PINNED {
		return out, nil
	}
	now, err := s.cachedScopeID(ctx, b.GetScope())
	if err != nil {
		return nil, err
	}
	if s.incarnations != nil && now != b.GetScopeId() {
		out.Pin = orkstackv1.BindingPin_BINDING_PIN_STALE
	}
	return out, nil
}

// pinOnce answers what a save pins a binding at scope to, reading (and on
// first need minting) the id once however often a contended write retries.
func (s *Service) pinOnce(ctx context.Context, scope string) func() (string, error) {
	var (
		done bool
		id   string
		err  error
	)
	return func() (string, error) {
		if !done {
			id, err = s.scopeID(ctx, scope, true)
			done = err == nil
		}
		return id, err
	}
}

// refuseAttested refuses a written binding that says attested: an attested
// binding is an auth.orkers entry's (attested:), never the document's, and a
// write that asked for one must not be stored without it.
func refuseAttested(b *orkstackv1.Binding) error {
	if b.GetAttested() == "" {
		return nil
	}
	return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
		"binding %q: attested is output only: an Orker binding that requires an attestor is an auth.orkers entry that says attested", b.GetName()))
}

// storedBinding is the binding as a write stores it: output-only fields
// cleared, the pin held as it was.
func storedBinding(b *orkstackv1.Binding) *orkstackv1.Binding {
	out := proto.Clone(b).(*orkstackv1.Binding)
	out.Pin = orkstackv1.BindingPin_BINDING_PIN_UNSPECIFIED
	out.PinnedAt = nil
	out.FromConfiguration = false
	out.Attested = "" // refuseAttested has refused a write that sets it; cleared all the same
	return out
}

// answeredBinding is a stored binding as a response shows it.
func answeredBinding(b *orkstackv1.Binding) *orkstackv1.Binding {
	out := proto.Clone(b).(*orkstackv1.Binding)
	out.Pin = orkstackv1.BindingPin_BINDING_PIN_NONE
	if sc, err := authz.ParseScope(b.GetScope()); err == nil && (sc.Kind == authz.ScopeNamespace || sc.Kind == authz.ScopeOrkflow) {
		out.Pin = orkstackv1.BindingPin_BINDING_PIN_BY_NAME
		if b.GetScopeId() != "" {
			out.Pin = orkstackv1.BindingPin_BINDING_PIN_PINNED
		}
	}
	return out
}

func (h accessHandler) CreateBinding(ctx context.Context, req *connect.Request[orkstackv1.CreateBindingRequest]) (*connect.Response[orkstackv1.CreateBindingResponse], error) {
	in := req.Msg.GetBinding()
	if in == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("binding is required"))
	}
	if err := refuseAttested(in); err != nil {
		return nil, err
	}
	b := storedBinding(in)
	b.ScopeId = ""
	pin := h.svc.pinOnce(ctx, b.GetScope())
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayBind(ctx, cur, b.GetRole(), b.GetScope()); err != nil {
			return "", err
		}
		if slices.ContainsFunc(doc.GetBindings(), func(x *orkstackv1.Binding) bool { return x.GetName() == b.GetName() }) {
			if mayWrite(ctx, cur) != nil {
				// A delegate is not told which bindings exist outside its
				// reach: names are the deployment's.
				return "", connect.NewError(connect.CodeAlreadyExists, errors.New("that binding name is taken; choose another"))
			}
			return "", exists("binding", b.GetName())
		}
		// A binding is pinned to what its scope names when it is saved; one
		// that names nothing yet matches by name until its next save.
		id, err := pin()
		if err != nil {
			return "", err
		}
		b.ScopeId = id
		doc.Bindings = append(doc.Bindings, b)
		return fmt.Sprintf("create binding %s (%s at %s)", b.GetName(), b.GetRole(), b.GetScope()), nil
	})
	if err != nil {
		return nil, err
	}
	out := h.svc.answerSaved(ctx, b)
	return connect.NewResponse(&orkstackv1.CreateBindingResponse{Binding: out, Etag: etagOfHead(head)}), nil
}

func (h accessHandler) UpdateBinding(ctx context.Context, req *connect.Request[orkstackv1.UpdateBindingRequest]) (*connect.Response[orkstackv1.UpdateBindingResponse], error) {
	in := req.Msg.GetBinding()
	if in == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("binding is required"))
	}
	repin := req.Msg.GetRepin()
	if repin && !pinsByIncarnation(in.GetScope()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"a binding at %s is not pinned: only one at a namespace or an Orkflow is", in.GetScope()))
	}
	if err := refuseAttested(in); err != nil {
		return nil, err
	}
	b := storedBinding(in)
	pin := h.svc.pinOnce(ctx, b.GetScope())
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		i := slices.IndexFunc(doc.GetBindings(), func(x *orkstackv1.Binding) bool { return x.GetName() == b.GetName() })
		if i < 0 {
			return "", notFound("binding", b.GetName())
		}
		// A save that changes nothing else never moves a pin: only a repin
		// does, or a new scope, which is pinned to what it names now. A
		// binding that matched by name is pinned once its scope names
		// something.
		stored := doc.Bindings[i]
		b.ScopeId = stored.GetScopeId()
		if repin || b.GetScope() != stored.GetScope() || b.GetScopeId() == "" {
			id, err := pin()
			if err != nil {
				return "", err
			}
			if repin && id == "" {
				return "", errNothingToPin(b.GetScope())
			}
			b.ScopeId = id
		}
		if proto.Equal(stored, b) {
			return "", nil
		}
		doc.Bindings[i] = b
		change := fmt.Sprintf("update binding %s (%s at %s)", b.GetName(), b.GetRole(), b.GetScope())
		if b.GetScopeId() != stored.GetScopeId() && b.GetScope() == stored.GetScope() {
			change = fmt.Sprintf("pin binding %s to %s (%s)", b.GetName(), b.GetScope(), b.GetScopeId())
		}
		return change, nil
	})
	if err != nil {
		return nil, err
	}
	out := h.svc.answerSaved(ctx, b)
	return connect.NewResponse(&orkstackv1.UpdateBindingResponse{Binding: out, Etag: etagOfHead(head)}), nil
}

func (h accessHandler) DeleteBinding(ctx context.Context, req *connect.Request[orkstackv1.DeleteBindingRequest]) (*connect.Response[orkstackv1.DeleteBindingResponse], error) {
	name := req.Msg.GetName()
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		i := slices.IndexFunc(doc.GetBindings(), func(x *orkstackv1.Binding) bool { return x.GetName() == name })
		if i < 0 {
			// Said only to a caller who may write the document: a delegate
			// learns nothing of bindings outside what it could make.
			if err := mayWrite(ctx, cur); err != nil {
				return "", err
			}
			return "", notFound("binding", name)
		}
		if err := mayBind(ctx, cur, doc.Bindings[i].GetRole(), doc.Bindings[i].GetScope()); err != nil {
			return "", err
		}
		doc.Bindings = slices.Delete(doc.Bindings, i, i+1)
		return "delete binding " + name, nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.DeleteBindingResponse{Etag: etagOfHead(head)}), nil
}

// --- service accounts ----------------------------------------------------

// keyedAccount is sa with each key named by its RFC 7638 thumbprint and,
// when it is new to the account, the instant it was added; a key the stored
// account already holds keeps its added_at.
func keyedAccount(sa *orkstackv1.ServiceAccount, stored *orkstackv1.ServiceAccount, at *timestamppb.Timestamp) (*orkstackv1.ServiceAccount, error) {
	out := proto.Clone(sa).(*orkstackv1.ServiceAccount)
	added := map[string]*timestamppb.Timestamp{}
	for _, k := range stored.GetKeys() {
		added[k.GetKid()] = k.GetAddedAt()
	}
	for i, k := range out.GetKeys() {
		key, err := jwt.ParsePublicKeyPEM([]byte(k.GetPublicKeyPem()))
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("service account %q key %d: %w", sa.GetName(), i, err))
		}
		thumb, err := key.Thumbprint()
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("service account %q key %d: %w", sa.GetName(), i, err))
		}
		if k.GetKid() != "" && k.GetKid() != thumb {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("service account %q key %d: kid is not the key's RFC 7638 thumbprint", sa.GetName(), i))
		}
		k.Kid = thumb
		if prev, ok := added[thumb]; ok && prev != nil {
			k.AddedAt = prev
		} else {
			k.AddedAt = at
		}
	}
	return out, nil
}

func (h accessHandler) CreateServiceAccount(ctx context.Context, req *connect.Request[orkstackv1.CreateServiceAccountRequest]) (*connect.Response[orkstackv1.CreateServiceAccountResponse], error) {
	var saved *orkstackv1.ServiceAccount
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		sa := req.Msg.GetServiceAccount()
		if sa == nil {
			return "", connect.NewError(connect.CodeInvalidArgument, errors.New("service_account is required"))
		}
		if slices.ContainsFunc(doc.GetServiceAccounts(), func(x *orkstackv1.ServiceAccount) bool { return x.GetName() == sa.GetName() }) {
			return "", exists("service account", sa.GetName())
		}
		keyed, err := keyedAccount(sa, nil, timestamppb.New(h.svc.access.Policies.now()))
		if err != nil {
			return "", err
		}
		doc.ServiceAccounts = append(doc.ServiceAccounts, keyed)
		saved = keyed
		return "create service account " + sa.GetName(), nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.CreateServiceAccountResponse{ServiceAccount: saved, Etag: etagOfHead(head)}), nil
}

func (h accessHandler) UpdateServiceAccount(ctx context.Context, req *connect.Request[orkstackv1.UpdateServiceAccountRequest]) (*connect.Response[orkstackv1.UpdateServiceAccountResponse], error) {
	var saved *orkstackv1.ServiceAccount
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		sa := req.Msg.GetServiceAccount()
		i := slices.IndexFunc(doc.GetServiceAccounts(), func(x *orkstackv1.ServiceAccount) bool { return x.GetName() == sa.GetName() })
		if i < 0 {
			return "", notFound("service account", sa.GetName())
		}
		keyed, err := keyedAccount(sa, doc.ServiceAccounts[i], timestamppb.New(h.svc.access.Policies.now()))
		if err != nil {
			return "", err
		}
		saved = keyed
		if proto.Equal(doc.ServiceAccounts[i], keyed) {
			return "", nil
		}
		doc.ServiceAccounts[i] = keyed
		return "update service account " + sa.GetName(), nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.UpdateServiceAccountResponse{ServiceAccount: saved, Etag: etagOfHead(head)}), nil
}

func (h accessHandler) DeleteServiceAccount(ctx context.Context, req *connect.Request[orkstackv1.DeleteServiceAccountRequest]) (*connect.Response[orkstackv1.DeleteServiceAccountResponse], error) {
	name := req.Msg.GetName()
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		i := slices.IndexFunc(doc.GetServiceAccounts(), func(x *orkstackv1.ServiceAccount) bool { return x.GetName() == name })
		if i < 0 {
			return "", notFound("service account", name)
		}
		doc.ServiceAccounts = slices.Delete(doc.ServiceAccounts, i, i+1)
		return "delete service account " + name, nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.DeleteServiceAccountResponse{Etag: etagOfHead(head)}), nil
}

// --- disabled principals -------------------------------------------------

func (h accessHandler) SetPrincipalDisabled(ctx context.Context, req *connect.Request[orkstackv1.SetPrincipalDisabledRequest]) (*connect.Response[orkstackv1.SetPrincipalDisabledResponse], error) {
	id, disable := req.Msg.GetPrincipalId(), req.Msg.GetDisabled()
	head, err := h.writeAccess(ctx, req.Header(), req.Msg.GetEtag(), func(doc *orkstackv1.AccessDocument, cur *authz.Policy) (string, error) {
		if err := mayWrite(ctx, cur); err != nil {
			return "", err
		}
		if id == "" {
			return "", connect.NewError(connect.CodeInvalidArgument, errors.New("principal_id is required"))
		}
		if disable {
			if err := h.mayDisable(ctx, cur, id); err != nil {
				return "", err
			}
		}
		i := slices.Index(doc.GetDisabled(), id)
		switch {
		case disable && i >= 0, !disable && i < 0:
			return "", nil
		case disable:
			doc.Disabled = append(doc.Disabled, id)
			return "disable " + id, nil
		}
		doc.Disabled = slices.Delete(doc.Disabled, i, i+1)
		return "enable " + id, nil
	})
	if err != nil {
		return nil, err
	}
	// Sign-ins are P9's: no sign-in exists to end yet.
	return connect.NewResponse(&orkstackv1.SetPrincipalDisabledResponse{Etag: etagOfHead(head)}), nil
}

// mayDisable refuses to disable the way back in: break-glass, a principal
// auth.admins makes admin, and the caller itself. A disabled principal holds
// nothing, configuration's grants included, so either would leave the
// deployment to be repaired by editing the bucket (security review M1). An
// Orker auth.orkers binds is disabled like any other: that is the first step
// of the stolen-Orker procedure.
func (h accessHandler) mayDisable(ctx context.Context, cur *authz.Policy, id string) error {
	refuse := func(why string) error {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("principal %q is not disabled through the API: %s", id, why))
	}
	if id == "serviceaccount:"+authz.BreakGlassAccount {
		return refuse("it is break-glass, the way in when everything else is lost")
	}
	if p := authn.FromContext(ctx); p != nil && p.ID == id {
		return refuse("it is the caller; another admin disables it")
	}
	// orker:<id> disables every credential that names that Orker
	// (e63-design.md §3.3). It names no principal, so it never reaches
	// SubjectFromID or auth.admins: an admin is a person, and the key
	// matches only a principal that carries an Orker id.
	if orkerID, ok := strings.CutPrefix(id, authz.DisabledOrkerPrefix); ok {
		if err := task.ValidOrkerID(orkerID); err != nil {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("principal %q names no Orker: %w", id, err))
		}
		if p := authn.FromContext(ctx); p != nil && p.OrkerID == orkerID {
			return refuse("it names the caller's own Orker; another admin disables it")
		}
		return nil
	}
	sub, err := authz.SubjectFromID(id)
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	for _, b := range cur.Bindings() {
		if !b.FromConfiguration || b.Role != authz.RoleAdmin {
			continue
		}
		for _, sel := range b.Subjects {
			if sel.Matches(sub) {
				return refuse("auth.admins makes it admin; remove it from auth.admins first")
			}
		}
	}
	return nil
}

// AcknowledgeAccessRevision records that an admin has read a revision
// written around the API: one create-only record naming who and when
// (docs/ACCESS.md, "Written around the API"). It accepts the revision and
// digest this replica found written around the API, or the head the
// deployment has now. A record decides whether a banner shows on every
// replica, never access; one already recorded is kept and answered as done.
func (h accessHandler) AcknowledgeAccessRevision(ctx context.Context, req *connect.Request[orkstackv1.AcknowledgeAccessRevisionRequest]) (*connect.Response[orkstackv1.AcknowledgeAccessRevisionResponse], error) {
	rev, sha := req.Msg.GetRevision(), req.Msg.GetSha256()
	if _, ok := artifacts.ParseAccessAckKey(artifacts.AccessAckKey(rev, sha)); !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"revision %d with digest %q names no revision: a revision is at least 1 and its digest a lowercase SHA-256", rev, sha))
	}
	head, err := h.head(ctx)
	if err != nil {
		return nil, err
	}
	c := h.svc.access.Policies
	c.mu.Lock()
	found := c.aroundPending && c.aroundRevision == rev && c.aroundSHA == sha
	c.mu.Unlock()
	current := head != nil && head.Meta.Revision == rev && head.Meta.SHA256 == sha
	if !found && !current {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"revision %d with digest %s is neither the access document's head nor the revision this engine found written around the API; read the document again and acknowledge what it holds now",
			rev, sha))
	}
	who := authn.Recorded(ctx, req.Header())
	created, err := c.store.Acknowledge(ctx, artifacts.AccessAck{Revision: rev, SHA256: sha, At: c.now(), By: who.ID, ByVerified: who.Verified})
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("record the acknowledgement: %w", err))
	}
	c.Acknowledge(rev, sha)
	if !created {
		noteAudit(ctx, "already-acknowledged")
	}
	return connect.NewResponse(&orkstackv1.AcknowledgeAccessRevisionResponse{}), nil
}
