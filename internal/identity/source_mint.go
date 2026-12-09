package identity

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The closed set an instance's IDENTITY_UNAVAILABLE names in its details
// (held=; docs/TASK_IDENTITY.md, "An event source's instance"): the held
// check's six, 2h's one and 2i's two. Each is a wait, and none pauses a
// source.
const (
	HeldNotHeld            = "not-held"
	HeldTombstoned         = "tombstoned"
	HeldOtherID            = "other-id"
	HeldNoDocument         = "no-document"
	HeldPausedOrMarked     = "paused-or-marked"
	HeldUnanswered         = "unanswered"
	HeldRevokePending      = "revoke-pending"
	HeldRequestNotDeclared = "request-not-declared"
	HeldRecordMissing      = "record-missing"
)

// SourceMintRecords are the records the mint for an instance reads and
// writes: the save's admission records, and what was issued.
type SourceMintRecords interface {
	ReadSourceAdmission(ctx context.Context, namespace, sourceID, sha256Hex, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error)
	WriteSourceIssued(ctx context.Context, r artifacts.SourceIssuedRecord) (string, error)
}

// SourceSave is a save of a source and the spec it built.
type SourceSave struct{ Save, Digest string }

// InstanceMintRequest is a mint for an event source's instance once the
// held check (4i) answered held and no revoke of its save is pending (2h):
// the source as the held check read its document, and the attempt's
// confirmed digest and save from its confirm record. Nothing here is the
// request's but Tokens.
type InstanceMintRequest struct {
	Namespace, NamespaceID     string
	EventSource, EventSourceID string
	// Pool and Orkflow are the document's: the pool the token names, and
	// the Orkflow the source binds now, as a grant lists it.
	Pool, Orkflow string
	// Resource is the source's, for eventsource.write at 7i.
	Resource     authz.Resource
	Index        int32
	Epoch        int64
	Attempt      int32
	Digest, Save string
	// Newest is the source's newest save, as the memo the held check read
	// gives it; nil when this build cannot tell, which is a wait.
	Newest *SourceSave
	Tokens []TokenAsk
	// Arrived is when the request arrived: a refusal rests on reads sent
	// no earlier.
	Arrived time.Time
}

// InstanceGrant is one grant an instance's grant token is for, as the
// confirmed save's record holds it: what its Orker logs in as.
type InstanceGrant struct{ Name, Provider, Principal, Audience string }

// InstanceIssued is what an instance's mint answers: its tokens, and the
// grants its grant tokens are for.
type InstanceIssued struct {
	Tokens []IssuedToken
	Grants []InstanceGrant
}

// tokenEntry is one token's table entry, as a withdrawal compares it: an
// identity by name and audience, a grant's login by grant, provider and
// principal.
type tokenEntry struct {
	name, audience, grant, provider, principal string
	// ttl is the life the matched entry asks for; 0 is the deployment's.
	ttl time.Duration
}

// IssueInstance is the mint's steps 2i, 7i and 8 for an event source's
// instance (workload-identity §3.7): each token asked must be in the
// confirmed save's record, and in the newest save's when that one
// withdraws at once; the save must still be allowed; then the tokens are
// signed with an instance's claims, each life held to the instance's
// ceiling, and the record of what was issued written before any is
// answered. Every IDENTITY_UNAVAILABLE names its held value.
func (m *Minter) IssueInstance(ctx context.Context, req InstanceMintRequest, caller Caller) (InstanceIssued, error) {
	switch {
	case m.Sources == nil || m.SourceRecords == nil || m.Providers == nil || m.InstanceMaxTTL <= 0:
		return InstanceIssued{}, refuse(ReasonEngineRefused, false, "this engine issues no token to an event source's instance")
	case len(req.Tokens) == 0 || len(req.Tokens) > MaxMintTokens:
		return InstanceIssued{}, heldWait(HeldRequestNotDeclared, true, "a mint asks for 1 to %d tokens, not %d", MaxMintTokens, len(req.Tokens))
	}
	// 2i: the confirmed save's record, by that digest and that save.
	if req.Save == "" {
		return InstanceIssued{}, heldWait(HeldRecordMissing, false, "the attempt's confirm record names no save")
	}
	rec, err := m.sourceRecord(ctx, req, req.Digest, req.Save)
	if err != nil {
		return InstanceIssued{}, err
	}
	if rec.Namespace != req.Namespace || rec.EventSource != req.EventSource || rec.EventSourceID != req.EventSourceID {
		return InstanceIssued{}, refuse(ReasonNotAdmitted, true, "the admission record of event source %s save %s names %s/%s (%s)",
			req.EventSourceID, req.Save, rec.Namespace, rec.EventSource, rec.EventSourceID)
	}
	entries := make([]tokenEntry, 0, len(req.Tokens))
	asked := make(map[string]bool, len(req.Tokens))
	for _, ask := range req.Tokens {
		if asked[ask.Name] {
			return InstanceIssued{}, heldWait(HeldRequestNotDeclared, true, "the instance asks for %q twice", ask.Name)
		}
		asked[ask.Name] = true
		e, ok := m.tableEntry(rec.Table, ask)
		if !ok {
			return InstanceIssued{}, heldWait(HeldRequestNotDeclared, true, "save %s declares no %q for audience %q", req.Save, ask.Name, ask.Audience)
		}
		// The task mint's seam 7: a reserved audience is never issued,
		// whatever the save admitted before it was reserved.
		if AudienceReserved(m.ReservedAudiences, e.audience) {
			return InstanceIssued{}, refuse(ReasonAudienceReserved, true, "audience %q is reserved for this deployment", e.audience)
		}
		entries = append(entries, e)
	}
	// 2i's last rule: a newer save that withdraws now holds this one to its
	// own table. Where the newest save is not known this engine waits: the
	// source's workflow memo names it (its admission_save), and until it
	// does every instance's mint is held=record-missing, fail-closed.
	// Newest is read from a memo described after the request arrived, which
	// is written after the save, so it is never older than the confirmed one.
	if req.Newest == nil {
		return InstanceIssued{}, heldWait(HeldRecordMissing, false, "the source's newest save is not known to this engine")
	}
	if req.Newest.Save != req.Save {
		newest, err := m.sourceRecord(ctx, req, req.Newest.Digest, req.Newest.Save)
		if err != nil {
			return InstanceIssued{}, err
		}
		if newest.WithdrawNow {
			for _, e := range entries {
				if !tableHolds(newest.Table, e) {
					w := heldWait(HeldRequestNotDeclared, false, "save %s withdrew %q at once", req.Newest.Save, e.name)
					w.Withdrawn = req.Newest.Save
					return InstanceIssued{}, w
				}
			}
		}
	}
	// 7i: still allowed now.
	answer, err := m.Sources.SourceStillAllowed(ctx, SourceAsk{Namespace: req.Namespace, SourceID: req.EventSourceID, Source: req.EventSource,
		Orkflow: req.Orkflow, Resource: req.Resource, Digest: req.Digest, Save: req.Save, Purpose: SourcePurposeMint, Since: req.Arrived})
	switch {
	case err != nil:
		w := heldWait(HeldUnanswered, false, "whether event source %s's save %s is still allowed could not be asked: %v", req.EventSourceID, req.Save, err)
		w.cause = err
		return InstanceIssued{}, w
	case answer.Verdict == SourceRevoked:
		return InstanceIssued{}, refuse(ReasonRevoked, true, "event source %s's save %s: %s %q no longer holds: %s", req.EventSourceID, req.Save, answer.Kind, answer.Name, answer.Why)
	case answer.Verdict != SourceAllowed:
		return InstanceIssued{}, heldWait(HeldUnanswered, false, "whether event source %s's save %s is still allowed could not be read (%s): %s", req.EventSourceID, req.Save, answer.Unread, answer.Why)
	}
	// 8: sign, record, answer.
	return m.signInstance(ctx, req, rec, entries, caller)
}

// sourceRecord reads one save's admission record: not found is a wait
// (the slot names it), and so is one this engine cannot read.
func (m *Minter) sourceRecord(ctx context.Context, req InstanceMintRequest, digest, save string) (artifacts.SourceAdmission, error) {
	read, err := m.SourceRecords.ReadSourceAdmission(ctx, req.Namespace, req.EventSourceID, digest, save)
	if err != nil {
		w := heldWait(HeldUnanswered, false, "the admission record of event source %s save %s could not be read: %v", req.EventSourceID, save, err)
		w.cause = err
		return artifacts.SourceAdmission{}, w
	}
	switch read.Answer {
	case artifacts.RecordFound:
		return read.Value, nil
	case artifacts.RecordNone:
		return artifacts.SourceAdmission{}, heldWait(HeldRecordMissing, false, "event source %s has no admission record of save %s", req.EventSourceID, save)
	}
	return artifacts.SourceAdmission{}, heldWait(HeldUnanswered, false, "the admission record of event source %s save %s is %s", req.EventSourceID, save, read.Answer)
}

// tableEntry is the entry of table ask is for: an identity of that name
// and audience, or for a grant's login ("grant:<g>") an entry of that
// grant whose provider's login is for that audience.
func (m *Minter) tableEntry(table []artifacts.SourceAdmitted, ask TokenAsk) (tokenEntry, bool) {
	grant, isGrant := strings.CutPrefix(ask.Name, grantTokenPrefix)
	for _, e := range table {
		switch {
		case !isGrant && e.Grant == "" && e.Name == ask.Name && e.Audience == ask.Audience:
			return tokenEntry{name: e.Name, audience: e.Audience, ttl: time.Duration(e.TTLSeconds) * time.Second}, true
		case isGrant && e.Grant == grant:
			// The Orker knows no provider before its first answer, so a
			// grant's token may name no audience: it is the provider's.
			p, ok := m.Providers(e.Provider)
			if !ok || (ask.Audience != "" && p.Audience() != ask.Audience) {
				continue
			}
			return tokenEntry{name: ask.Name, audience: p.Audience(), grant: e.Grant, provider: e.Provider, principal: e.Principal}, true
		}
	}
	return tokenEntry{}, false
}

// tableHolds is whether table holds e as e was admitted: a name kept and
// pointed at another grant, provider or principal is withdrawn.
func tableHolds(table []artifacts.SourceAdmitted, e tokenEntry) bool {
	for _, t := range table {
		if e.grant == "" {
			if t.Grant == "" && t.Name == e.name && t.Audience == e.audience {
				return true
			}
			continue
		}
		if t.Grant == e.grant && t.Provider == e.provider && t.Principal == e.principal {
			return true
		}
	}
	return false
}

func (m *Minter) signInstance(ctx context.Context, req InstanceMintRequest, rec artifacts.SourceAdmission, entries []tokenEntry, caller Caller) (InstanceIssued, error) {
	signer, err := m.Signer()
	if err != nil {
		return InstanceIssued{}, refuse(ReasonEngineRefused, false, "no signing key is eligible: %v", err)
	}
	now := m.Now().UTC()
	record := artifacts.SourceIssuedRecord{Namespace: req.Namespace, EventSource: req.EventSource, EventSourceID: req.EventSourceID,
		Index: req.Index, Epoch: req.Epoch, Attempt: req.Attempt, Principal: caller.Principal, OrkerID: caller.OrkerID, IssuedAt: now}
	out := make([]IssuedToken, 0, len(entries))
	for _, e := range entries {
		life := min(m.TTL.Clamp(e.ttl), m.InstanceMaxTTL)
		jti := m.NewJTI()
		claims, err := BuildInstanceClaims(InstanceClaimsInput{Issuer: m.Issuer, Deployment: m.Deployment, Namespace: req.Namespace,
			NamespaceID: req.NamespaceID, EventSource: req.EventSource, EventSourceID: req.EventSourceID,
			SubjectFormat: rec.SubjectFormat, TrustDomain: rec.TrustDomain, Index: req.Index, Epoch: req.Epoch, Attempt: req.Attempt,
			ServiceDigest: req.Digest, Identity: e.name, Grant: e.grant, Audience: e.audience, Pool: req.Pool, Orker: caller.OrkerID,
			Now: now, Lifetime: life, JTI: jti})
		if err != nil {
			return InstanceIssued{}, refuse(ReasonEngineRefused, false, "the claims of %q: %v", e.name, err)
		}
		token, err := signer.Sign("JWT", claims)
		if err != nil {
			return InstanceIssued{}, refuse(ReasonEngineRefused, false, "sign %q: %v", e.name, err)
		}
		out = append(out, IssuedToken{Name: e.name, Audience: e.audience, Token: token, JTI: jti, KID: signer.KeyID(), IssuedAt: now, ExpiresIn: life})
		record.Tokens = append(record.Tokens, artifacts.IssuedEntry{Name: e.name, Audience: e.audience, Subject: claims["sub"].(string),
			JTI: jti, KID: signer.KeyID(), IssuedAtUnix: now.Unix(), ExpiresAtUnix: now.Add(life).Unix()})
	}
	// The record of what was issued is written before any token leaves.
	issued := InstanceIssued{Tokens: out}
	for _, e := range entries {
		if e.grant != "" {
			issued.Grants = append(issued.Grants, InstanceGrant{Name: e.grant, Provider: e.provider, Principal: e.principal, Audience: e.audience})
		}
	}
	if !m.RecordIssuance {
		return issued, nil
	}
	if _, err := m.SourceRecords.WriteSourceIssued(ctx, record); err != nil {
		w := heldWait(HeldUnanswered, false, "the record of what was issued could not be written: %v", err)
		w.cause = err
		return InstanceIssued{}, w
	}
	return issued, nil
}

// heldWait is an instance's IDENTITY_UNAVAILABLE naming its held value.
func heldWait(held string, audit bool, format string, args ...any) *MintError {
	return &MintError{Reason: ReasonUnavailable, Unavailable: true, Audit: audit, Held: held, Message: fmt.Sprintf(format, args...)}
}
