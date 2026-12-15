package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/held"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// heldHeader carries an instance's held value on an IDENTITY_UNAVAILABLE:
// a closed set (identity.Held*) the Orker logs and records, kept out of
// the message. heldWithdrawnHeader names the save that withdrew an entry.
const (
	heldHeader          = "Ork-Held"
	heldWithdrawnHeader = "Ork-Held-Withdrawn"
)

// sourceRevoker relays a revoke the mint answered to the source's workflow.
type sourceRevoker interface {
	Revoked(ctx context.Context, sourceID, digest, save, cause string) error
}

// mintInstance is MintAttemptTokens for an event source's instance
// (workload-identity §3.7), in the spec's order: 0, the instance's ceiling
// ahead of every read; 1, this replica's guard; a credential that names no
// Orker refused before anything is read; 4i, the held check; 2h, a revoke
// of the attempt's save pending; then 2i, 7i and 8, which identity.Minter
// holds. Nothing about the calling Orker and nothing the request chooses
// pauses a source.
func (s *Service) mintInstance(ctx context.Context, msg *orkstackv1.MintAttemptTokensRequest) (*connect.Response[orkstackv1.MintAttemptTokensResponse], error) {
	arrived := time.Now()
	inst := msg.GetInstance()
	caller := authn.FromContext(ctx)
	if caller == nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("a mint needs an Orker's verified credential"))
	}
	// 0: the ceiling, whatever the request turns out to be.
	if s.mintLimits == nil || !s.mintLimits.TakeInstance(caller.ID, caller.OrkerID, inst.GetIndex(), inst.GetEpoch()) {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New(identity.ReasonUnavailable+": too many mints of this instance; ask again"))
	}
	// 1: this replica's own guard.
	switch {
	case authn.ModeFrom(ctx) != authn.ModeEnforce:
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonEngineRefused,
			Message: "this engine does not enforce authentication, so it issues no token"})
	case !s.access.enabled():
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonEngineRefused,
			Message: "this engine decides no permission, so it issues no token"})
	case s.minter == nil || s.heldReader == nil || !s.eventSourceSettings.Enabled:
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonEngineRefused,
			Message: "this engine issues no token to an event source's instance"})
	case s.sourceIdentityUnavailable != "":
		// The engine boots with event sources on whatever its identity
		// settings: a token too short for the readmit is never issued.
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonEngineRefused,
			Message: eventsources.ReasonSourceIdentityUnavailable + ": this engine's identity settings cannot hold an instance's tokens: " + s.sourceIdentityUnavailable})
	case caller.OrkerID == "":
		// A credential shared under orker_ids: any hosts no source (O86):
		// answered before the held check reads anything.
		return nil, connect.NewError(connect.CodePermissionDenied, fmt.Errorf("%s: the credential of %q names no Orker", eventsources.ReasonHostNotPermitted, caller.ID))
	}
	if err := checkInstanceMintRequest(msg); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	s.access.init()
	ref := held.Ref{Namespace: inst.GetNamespace(), Name: inst.GetName(), SourceID: inst.GetEventSourceId(),
		Index: inst.GetIndex(), Epoch: inst.GetEpoch(), Attempt: inst.GetAttempt(), ServiceDigest: inst.GetServiceDigest()}
	log := s.logger.With("namespace", ref.Namespace, "event_source", ref.Name, "event_source_id", ref.SourceID,
		"index", ref.Index, "epoch", ref.Epoch, "attempt", ref.Attempt, "orker_id", caller.OrkerID)

	// 4i: the held check, with both of the mint's permissions at the
	// document's pool.
	result := held.Instance(ctx, s.heldReader, held.PurposeMint, ref, held.Caller{OrkerID: caller.OrkerID, Subject: subjectOf(caller)}, arrived)
	if result.Kind == held.NotPermitted {
		log.ErrorContext(ctx, "an Orker that hosts an event source's instance may not mint at its pool", "permission", result.Permission, "pool", result.Pool)
		return nil, connect.NewError(connect.CodePermissionDenied, fmt.Errorf("%s: Orker %q lacks %s at pool %q",
			eventsources.ReasonHostNotPermitted, caller.OrkerID, result.Permission, result.Pool))
	}
	if result.Kind != held.Held {
		value := heldValue(result)
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonUnavailable, Unavailable: true,
			Held: value, Message: fmt.Sprintf("the held check answered %s (%s %s): %v", value, result.Which, result.Read, result.Err)})
	}
	src, ok := result.Document.Source.(*orkstackv1.EventSource)
	if !ok || src == nil {
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonUnavailable, Unavailable: true,
			Held: identity.HeldUnanswered, Message: "the source's document is not one"})
	}
	// 2h: a revoke of the confirmed save is pending: nothing for that save.
	if result.RevokePending {
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonUnavailable, Unavailable: true,
			Held: identity.HeldRevokePending, Message: fmt.Sprintf("a revoke of save %s is pending", result.Epoch.AdmissionSave)})
	}
	nsID, err := s.namespaceID(ctx, ref.Namespace, false)
	if err != nil {
		return nil, s.instanceRefused(ctx, msg, caller, &identity.MintError{Reason: identity.ReasonUnavailable, Unavailable: true,
			Held: identity.HeldUnanswered, Message: fmt.Sprintf("the id of namespace %q could not be read: %v", ref.Namespace, err)})
	}
	var newest *identity.SourceSave
	if s.newestSave != nil {
		newest = s.newestSave(result)
	}
	req := identity.InstanceMintRequest{Namespace: ref.Namespace, NamespaceID: nsID, EventSource: ref.Name, EventSourceID: ref.SourceID,
		Pool: result.Document.Pool, Orkflow: src.GetOrkflowName(), Resource: authz.Resource{Namespace: ref.Namespace, Orkflow: src.GetOrkflowName()},
		Index: ref.Index, Epoch: ref.Epoch, Attempt: ref.Attempt, Digest: result.Epoch.Digest, Save: result.Epoch.AdmissionSave,
		Newest: newest, Arrived: arrived}
	for _, t := range msg.GetTokens() {
		req.Tokens = append(req.Tokens, identity.TokenAsk{Name: t.GetName(), Audience: t.GetAudience()})
	}
	issued, err := s.minter.IssueInstance(ctx, req, identity.Caller{Principal: caller.ID, OrkerID: caller.OrkerID})
	if err != nil {
		var m *identity.MintError
		if errors.As(err, &m) && m.Reason == identity.ReasonRevoked {
			s.relayRevoke(ctx, log, ref.SourceID, req.Pool, req.Digest, req.Save, m.Message)
		}
		return nil, s.instanceRefused(ctx, msg, caller, err)
	}
	// The Orker holds what it logs in to with these tokens to the engine's
	// own ceiling: it has no setting of its own that could differ.
	out := &orkstackv1.MintAttemptTokensResponse{InstanceMaxTtlSeconds: int64(s.minter.InstanceMaxTTL / time.Second)}
	for _, g := range issued.Grants {
		out.InstanceGrants = append(out.InstanceGrants, &orkstackv1.IdentityGrant{Name: g.Name, Provider: g.Provider, Principal: g.Principal, Audience: g.Audience})
	}
	for _, t := range issued.Tokens {
		out.Tokens = append(out.Tokens, &orkstackv1.IssuedToken{Name: t.Name, Audience: t.Audience, Token: t.Token,
			ExpiresInSeconds: int32(t.ExpiresIn.Seconds()), IssuedAt: timestamppb.New(t.IssuedAt), Jti: t.JTI, Kid: t.KID})
	}
	log.InfoContext(ctx, "identity tokens issued to an event source's instance", "tokens", len(out.Tokens))
	return connect.NewResponse(out), nil
}

// relayRevoke tells the source's workflow of a revoke the mint answered,
// as the door does at a confirmation: the workflow's hold-down decides any
// pause. A relay that fails is logged and counted, and the answer to the
// mint is unchanged: the next mint or confirmation sends it again.
//
// A revoke of a digest and save that no slot or replacement of the open
// workflow runs is not relayed: the engine reads the workflow's memo for
// this check alone, never from a kept describe, and counts what it does not
// relay (ork.event_source.revoke_ignored); it is no relay, so the relay's
// own outcomes do not count it. The save comes from the same memo, read by
// the held check, so the fresh read is never older than it. Where it cannot
// tell (the memo cannot be read, names no slot yet, or the workflow is not
// open) it relays, and the workflow ignores a stale revoke itself. The read
// and the relay share one relayTimeout.
func (s *Service) relayRevoke(ctx context.Context, log *slog.Logger, sourceID, pool, digest, save, cause string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), relayTimeout)
	defer cancel()
	if s.sourceStatusOf != nil {
		read, err := s.sourceStatusOf.StatusRead(ctx, sourceID)
		switch {
		case err != nil:
			log.WarnContext(ctx, "whether a slot runs a revoked save could not be read; the revoke is relayed", "save", save, "error", err)
		case read.Found && read.Open && len(read.Now.Slots) > 0 && !runsSave(read.Now, digest, save):
			log.InfoContext(ctx, "a revoke the mint answered is not relayed: no slot of the source runs that save", "save", save, "digest", digest)
			s.eventSourceMetrics.RevokeIgnored(pool)
			return
		}
	}
	outcome := identity.RelayRelayed
	if r, ok := s.sourceWorkflows.(sourceRevoker); !ok {
		outcome = identity.RelayUnwired
		log.ErrorContext(ctx, "a revoke the mint answered cannot be relayed: this engine tells no source's workflow", "save", save)
	} else if err := r.Revoked(ctx, sourceID, digest, save, cause); err != nil {
		outcome = identity.RelayFailed
		log.ErrorContext(ctx, "a revoke the mint answered was not relayed to the source's workflow", "save", save, "error", err)
	}
	if o, ok := s.mintObserver.(identity.RevokeRelayObserver); ok {
		o.RevokeRelayed(outcome)
	}
}

// newestSaveOf is the source's newest save as the memo the held check read
// names it (its workflow's carry target); nil where it names none.
func newestSaveOf(r held.Result) *identity.SourceSave {
	if r.Newest == nil {
		return nil
	}
	return &identity.SourceSave{Save: r.Newest.AdmissionSave, Digest: r.Newest.Digest}
}

// runsSave reports whether a slot of the memo, or its replacement, runs the
// spec digest and admission save.
func runsSave(now eventsource.Now, digest, save string) bool {
	for _, slot := range now.Slots {
		if slot.Current.Digest == digest && slot.Current.AdmissionSave == save {
			return true
		}
		if r := slot.Replacement; r != nil && r.Digest == digest && r.AdmissionSave == save {
			return true
		}
	}
	return false
}

// relayTimeout bounds a revoke's relay, its memo read included: the mint's answer waits for it, and
// a cluster that does not answer must not hold that answer.
const relayTimeout = 5 * time.Second

// heldValue is the held check's result in the closed set an instance's
// IDENTITY_UNAVAILABLE names.
func heldValue(r held.Result) string {
	switch r.Kind {
	case held.NotHeld:
		return identity.HeldNotHeld
	case held.Tombstoned:
		return identity.HeldTombstoned
	case held.OtherID:
		return identity.HeldOtherID
	case held.NoDocument:
		return identity.HeldNoDocument
	case held.PausedOrMarked:
		return identity.HeldPausedOrMarked
	}
	return identity.HeldUnanswered
}

// instanceRefused answers an instance's mint that issued nothing: the
// reason first in the message, the held value in the metadata and never
// in the message, a Connect code that says whether asking again can help,
// and one audit record for a refusal that says something of the caller.
func (s *Service) instanceRefused(ctx context.Context, msg *orkstackv1.MintAttemptTokensRequest, caller *authn.Principal, err error) error {
	inst := msg.GetInstance()
	var m *identity.MintError
	if !errors.As(err, &m) {
		s.logger.Error("identity tokens refused to an instance for an unexpected error", "event_source_id", inst.GetEventSourceId(), "error", err)
		return connect.NewError(connect.CodeInternal, errors.New("the mint failed"))
	}
	code := connect.CodeFailedPrecondition
	if m.Unavailable {
		code = connect.CodeUnavailable
	}
	if m.Audit {
		s.auditInstanceMint(ctx, inst, caller, m.Reason, m.Message)
	}
	level := slog.LevelWarn
	if m.Held == identity.HeldRequestNotDeclared && m.Withdrawn == "" {
		// An honest Orker never sends one: it is the Orker's, not the
		// source's.
		level = slog.LevelError
	}
	s.logger.Log(ctx, level, "identity tokens refused to an event source's instance", "reason", m.Reason, "held", m.Held, "withdrawn", m.Withdrawn,
		"namespace", inst.GetNamespace(), "event_source_id", inst.GetEventSourceId(), "index", inst.GetIndex(),
		"epoch", inst.GetEpoch(), "attempt", inst.GetAttempt(), "message", m.Message)
	cerr := connect.NewError(code, errors.New(m.Public()))
	if m.Held != "" {
		cerr.Meta().Set(heldHeader, m.Held)
	}
	if m.Withdrawn != "" {
		cerr.Meta().Set(heldWithdrawnHeader, m.Withdrawn)
	}
	return cerr
}

// auditInstanceMint writes identity.token.refused for an instance, at most
// one a principal, source and reason in the denial limiter's window.
func (s *Service) auditInstanceMint(ctx context.Context, inst *orkstackv1.InstanceRef, caller *authn.Principal, reason, detail string) {
	if s.audit == nil || caller == nil || !s.access.enabled() {
		return
	}
	s.access.init()
	if !s.access.denials.allow(caller.ID, "identity.token.refused", inst.GetEventSourceId()+"/"+reason) {
		return
	}
	at := s.audit.now().UTC()
	rec := &orkstackv1.AuditRecord{
		Id: artifacts.NewAuditID(at), At: timestamppb.New(at), Action: "identity.token.refused",
		Procedure: "/orkstack.v1.IdentityService/MintAttemptTokens", Namespace: artifacts.ResolveNamespace(inst.GetNamespace()),
		Target: fmt.Sprintf("event source %s instance %d epoch %d attempt %d", inst.GetEventSourceId(), inst.GetIndex(), inst.GetEpoch(), inst.GetAttempt()),
		Detail: truncateDetail(reason + ": " + detail), Succeeded: false, ErrorCode: reason,
	}
	stampDecision(ctx, rec, nil)
	s.audit.Record(ctx, rec)
}

// checkInstanceMintRequest holds an instance's mint to its shape before
// anything is read: none of a run's fields, an instance that names a
// source, one digest given twice alike, and 1 to 16 short tokens.
func checkInstanceMintRequest(msg *orkstackv1.MintAttemptTokensRequest) error {
	inst := msg.GetInstance()
	switch {
	case msg.GetNamespace() != "" || msg.GetRunId() != "" || msg.GetTaskId() != "" || msg.Item != nil || msg.GetAttempt() != 0 ||
		msg.GetTaskSpecSha256() != "" || msg.GetAdmissionSha256() != "" || len(msg.GetSpecMembers()) > 0 ||
		msg.GetResumeScope() != 0 || msg.GetRootScope() != 0:
		return errors.New("an instance's mint names no run: every field from namespace to root_scope is unset")
	case !eventsources.ValidNamespace(inst.GetNamespace()) || !eventsources.ValidName(inst.GetName()) || !eventsources.ValidID(inst.GetEventSourceId()):
		return errors.New("instance names no event source")
	case inst.GetIndex() < 0 || inst.GetEpoch() < 0 || inst.GetAttempt() < 1:
		return errors.New("instance names no attempt")
	case len(msg.GetServiceSpecSha256()) != 64 || msg.GetServiceSpecSha256() != inst.GetServiceDigest():
		return errors.New("service_spec_sha256 must be 64 hexadecimal digits and equal instance.service_digest")
	case len(msg.GetTokens()) == 0 || len(msg.GetTokens()) > identity.MaxMintTokens:
		return fmt.Errorf("a mint asks for 1 to %d tokens", identity.MaxMintTokens)
	}
	for _, t := range msg.GetTokens() {
		if t.GetName() == "" || len(t.GetName()) > maxMintName || len(t.GetAudience()) > maxMintAudience || !printableASCII(t.GetName()) || !printableASCII(t.GetAudience()) {
			return errors.New("a token's name and audience must be short and printable")
		}
	}
	return nil
}
