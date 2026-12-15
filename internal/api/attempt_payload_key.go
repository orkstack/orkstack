package api

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/names"
)

// payloadKeyKeep is how long an Orker may keep a run's key after its last
// attempt in the run's tree ended (payload_encryption.key_cache_ttl).
const payloadKeyKeep = 3600

// GetPayloadKey gives an Orker the key of an encrypted run whose task it
// holds (docs/PAYLOAD_ENCRYPTION.md, "How an Orker gets a run's key"). The
// handler holds step 1, this replica's guard and the caller, and step 5,
// payload.key.use at a pool the run's admission gives a task the caller
// holds; identity.KeyRelease holds the rest. No provider is asked, nothing
// is written, and the key appears in no log, audit record or error.
func (s *Service) GetPayloadKey(ctx context.Context, req *connect.Request[orkstackv1.GetPayloadKeyRequest]) (*connect.Response[orkstackv1.GetPayloadKeyResponse], error) {
	msg := req.Msg
	caller := authn.FromContext(ctx)
	switch {
	case authn.ModeFrom(ctx) != authn.ModeEnforce, !s.access.enabled(), s.keyRelease == nil:
		return nil, s.keyRefused(ctx, msg.GetNamespace(), msg, caller, &identity.MintError{Reason: identity.ReasonEngineRefused,
			Message: "this engine releases no payload key: it does not enforce authentication, decides no permission, or has payload encryption off"})
	case caller == nil:
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("a run's key needs an Orker's verified credential"))
	case caller.OrkerID == "":
		return nil, s.keyRefused(ctx, msg.GetNamespace(), msg, caller, &identity.MintError{Reason: identity.ReasonEngineRefused, Audit: true,
			Message: fmt.Sprintf("the credential of %q names no Orker", caller.ID)})
	}
	if msg.GetNamespace() != "" {
		if err := names.CheckNamespace(msg.GetNamespace()); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace: %w", err))
		}
	}
	if id := msg.GetRunId(); id == "" || len(id) > maxMintRunID || !printableASCII(id) {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("run_id must be 1 to %d printable characters", maxMintRunID))
	}
	s.access.init()
	// Every request spends, granted or refused: each one reads the cluster
	// and the store. The bucket is the key's own, apart from the mint's.
	if _, ok := s.keyLimits.TakePrincipal(caller.ID); !ok {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New(identity.ReasonPayloadKeyUnavailable+": too many requests; ask again"))
	}
	released, err := s.keyRelease.Release(ctx, identity.KeyAsk{Namespace: msg.GetNamespace(),
		RunID: msg.GetRunId(), OrkerID: caller.OrkerID})
	if err != nil {
		return nil, s.keyRefused(ctx, msg.GetNamespace(), msg, caller, err)
	}
	// Step 5: payload.key.use at a pool the admission gives a task the
	// caller holds; never at the channel the attempt is seen on.
	if err := s.mayUseKey(ctx, caller, released.Pools); err != nil {
		return nil, s.keyRefused(ctx, released.Namespace, msg, caller, err)
	}
	s.logger.Info("payload key released", "namespace", msg.GetNamespace(), "run", msg.GetRunId(), "orker", caller.OrkerID,
		"key_id", released.Key.ID())
	return connect.NewResponse(&orkstackv1.GetPayloadKeyResponse{Key: released.Key.Bytes(),
		Algorithm: artifacts.PayloadKeyAlgorithm, KeepSeconds: payloadKeyKeep}), nil
}

// mayUseKey is step 5: the caller holds payload.key.use at one of pools. A
// document that cannot be read decides from configuration alone, and one
// never read or unusable refuses every principal but configuration's
// admins (PolicyCache.Decide); such a refusal is answered unavailable, and
// an allow stands only for what that policy itself grants.
func (s *Service) mayUseKey(ctx context.Context, caller *authn.Principal, pools []string) error {
	policy, unavailable := s.access.policy(ctx)
	// No pool to ask at is no permission: never an allowance.
	var last error = &identity.MintError{Reason: identity.ReasonPayloadKeyNotAdmitted, Message: "the admission gives the tasks the caller holds no pool"}
	for _, pool := range pools {
		if pool == "" {
			continue
		}
		_, err := s.authorizeWithIDs(ctx, authz.Request{Action: authz.Action(authz.PermPayloadKeyUse), Subject: subjectOf(caller),
			Resource: authz.Resource{Pool: pool}, Policy: policy})
		var denied *authz.DeniedError
		switch {
		case err == nil:
			return nil
		case errors.As(err, &denied) && !unavailable:
			last = &mintDenied{err: deniedAsConnect(err), perm: authz.PermPayloadKeyUse, pool: pool}
		default:
			return &identity.MintError{Reason: identity.ReasonPayloadKeyUnavailable, Unavailable: true,
				Message: fmt.Sprintf("whether %q may use a key at pool %q could not be decided: %v", caller.ID, pool, err)}
		}
	}
	return last
}

// keyRefused answers a refused release: a permission denial, or the
// release's reason with a fixed sentence. A denial at step 5, and a
// credential that names no Orker, write payload.key.refused under
// namespace, the run's where it is known.
func (s *Service) keyRefused(ctx context.Context, namespace string, msg *orkstackv1.GetPayloadKeyRequest, caller *authn.Principal, err error) error {
	// A refusal can precede the request's validation: what the caller sent is
	// recorded only once it is a namespace, and as the default's until then.
	// The claimed text is not lost: it is quoted and clipped into the record's
	// Detail and the log line, never into a field a reader trusts.
	claimed := ""
	if !namespaceOrEmpty(namespace) {
		claimed = fmt.Sprintf(" (claimed namespace %q)", clipClaim(namespace, 200))
		namespace = ""
	}
	var denied *mintDenied
	if errors.As(err, &denied) {
		s.auditKey(ctx, namespace, msg, caller, "permission_denied", fmt.Sprintf("%s at pool %q: %v", denied.perm, denied.pool, denied.err)+claimed)
		return connect.NewError(connect.CodePermissionDenied, errors.New("the caller may not use this run's key"))
	}
	var m *identity.MintError
	if !errors.As(err, &m) {
		s.logger.Error("a run's key was refused for an unexpected error", "run", msg.GetRunId(), "error", err)
		return connect.NewError(connect.CodeInternal, errors.New("the key's release failed"))
	}
	code := connect.CodeFailedPrecondition
	if m.Unavailable {
		code = connect.CodeUnavailable
	}
	if m.Audit {
		s.auditKey(ctx, namespace, msg, caller, m.Reason, m.Message+claimed)
	}
	s.logger.Warn("a run's key was refused", "reason", m.Reason, "namespace", namespace, "run", msg.GetRunId(), "message", m.Message+claimed)
	return connect.NewError(code, errors.New(m.Public()))
}

// clipClaim bounds a caller-claimed value to max bytes, on a rune boundary.
func clipClaim(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

// auditKey writes payload.key.refused, at most one a principal, run and
// reason in the denial limiter's window. It never holds a key.
func (s *Service) auditKey(ctx context.Context, namespace string, msg *orkstackv1.GetPayloadKeyRequest, caller *authn.Principal, reason, detail string) {
	if s.audit == nil || caller == nil || !s.access.enabled() {
		return
	}
	s.access.init()
	if !s.access.denials.allow(caller.ID, "payload.key.refused", msg.GetRunId()+"/"+reason) {
		return
	}
	at := s.audit.now().UTC()
	rec := &orkstackv1.AuditRecord{
		Id: artifacts.NewAuditID(at), At: timestamppb.New(at), Action: "payload.key.refused",
		Procedure: "/orkstack.v1.AttemptService/GetPayloadKey", Namespace: artifacts.ResolveNamespace(namespace),
		Target: msg.GetRunId(), Detail: truncateDetail(reason + ": " + detail), Succeeded: false, ErrorCode: reason,
	}
	stampDecision(ctx, rec, nil)
	s.audit.Record(ctx, rec)
}
