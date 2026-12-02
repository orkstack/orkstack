package identity

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// SourcePurpose is who asks SourceStillAllowed: the mint at its step 7i,
// the door at each confirmation of an instance, or the source's workflow
// after its hold-down (docs/TASK_IDENTITY.md, "An event source's
// instance").
type SourcePurpose string

const (
	SourcePurposeMint     SourcePurpose = "mint"
	SourcePurposeConfirm  SourcePurpose = "confirm"
	SourcePurposeHoldDown SourcePurpose = "hold-down"
)

// SourceVerdict is one of SourceStillAllowed's three answers.
type SourceVerdict int

const (
	SourceAllowed SourceVerdict = iota + 1
	SourceRevoked
	SourceUnavailable
)

func (v SourceVerdict) String() string {
	switch v {
	case SourceAllowed:
		return "allowed"
	case SourceRevoked:
		return "revoked"
	case SourceUnavailable:
		return "unavailable"
	}
	return fmt.Sprintf("SourceVerdict(%d)", int(v))
}

// What a revocation names: the kind of fact that no longer holds.
const (
	RevokedAudience = "audience"
	RevokedGrant    = "grant"
	RevokedWriter   = "writer"
)

// Which read an unavailable answer lacks: a closed set.
const (
	UnreadSpec   = "spec"
	UnreadRecord = "record"
	UnreadPolicy = "policy"
	UnreadAccess = "access"
)

// SourceAnswer is SourceStillAllowed's answer. A revocation names its Kind
// and the Name of the audience, grant or binding; an unavailable answer
// names its Unread. Why says it in words for a log or a pause's reason.
type SourceAnswer struct {
	Verdict SourceVerdict
	Kind    string
	Name    string
	Unread  string
	Why     string
}

// SourceAsk is what one check is about: a source, the spec and save an
// attempt runs, and who asks.
type SourceAsk struct {
	Namespace, SourceID, Source string
	// Orkflow is the Orkflow the source binds now, as a grant lists it
	// (<owner>/<name> for a shared one).
	Orkflow string
	// Resource is the source's, for eventsource.write.
	Resource     authz.Resource
	Digest, Save string
	Purpose      SourcePurpose
	// Since is when the request arrived, or for a hold-down when its
	// attempt began: a revocation is confirmed only on a read sent after it.
	Since time.Time
}

// SourceReads are the reads SourceStillAllowed makes. A read that cannot be
// answered returns an error; none is ever answered from a copy served past
// its fresh bound because the store did not answer.
type SourceReads interface {
	// ReadSpec reads the source's spec by its digest, as stored.
	ReadSpec(ctx context.Context, sourceID, digest string) ([]byte, bool, error)
	// ReadSourceAdmission reads the admission record of that spec and save.
	ReadSourceAdmission(ctx context.Context, namespace, sourceID, sha256Hex, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error)
	// NamespacePolicy answers the namespace's identity policy and when the
	// read it rests on was sent: with after zero a copy within its fresh
	// bound will do; otherwise a read sent at or after it.
	NamespacePolicy(ctx context.Context, namespace string, after time.Time) (artifacts.NamespacePolicy, time.Time, error)
	// AccessPolicy answers the access document the same way.
	AccessPolicy(ctx context.Context, after time.Time) (*authz.Policy, time.Time, error)
}

// maxVerifiedSpecs bounds the specs a replica keeps once verified.
const maxVerifiedSpecs = 4096

// SourceChecker answers SourceStillAllowed for one replica, keeping each
// spec it verified, since a spec is immutable and named by its digest.
type SourceChecker struct {
	reads SourceReads

	mu       sync.Mutex
	declares map[string]bool // by source id and digest
}

// NewSourceChecker builds a checker over reads.
func NewSourceChecker(reads SourceReads) *SourceChecker {
	return &SourceChecker{reads: reads, declares: map[string]bool{}}
}

// SourceStillAllowed answers whether the save an instance runs is still
// allowed what its admission record admitted: allowed, revoked naming the
// fact, or unavailable naming the read it lacks. It is never allowed for
// anything it could not read. It reads the spec, then the record, then the
// policy and the access document, and stops at the first answer. An error
// is its caller's fault (no reads, an unknown purpose), which every caller
// takes as unavailable.
func (c *SourceChecker) SourceStillAllowed(ctx context.Context, ask SourceAsk) (SourceAnswer, error) {
	if c == nil || c.reads == nil {
		return SourceAnswer{}, errors.New("identity: no reads to check an event source with")
	}
	switch ask.Purpose {
	case SourcePurposeMint, SourcePurposeConfirm, SourcePurposeHoldDown:
	default:
		return SourceAnswer{}, fmt.Errorf("identity: %q is not a purpose a source is checked for", ask.Purpose)
	}
	if ask.Since.IsZero() {
		// Without it a revocation could be confirmed, or a hold-down
		// cleared, on the very copy that was to be read again.
		return SourceAnswer{}, errors.New("identity: a source is checked as of a time, and none was given")
	}
	declares, answer := c.specDeclares(ctx, ask)
	if answer != nil {
		return *answer, nil
	}
	if !declares && ask.Save == "" {
		return SourceAnswer{Verdict: SourceAllowed, Why: "its spec declares nothing an identity covers"}, nil
	}
	if ask.Save == "" {
		return sourceUnavailable(UnreadRecord, "a spec that declares an identity names no save"), nil
	}
	read, err := c.reads.ReadSourceAdmission(ctx, ask.Namespace, ask.SourceID, ask.Digest, ask.Save)
	switch {
	case err != nil:
		return sourceUnavailable(UnreadRecord, "its admission record could not be read"), nil
	case read.Answer == artifacts.RecordNone && !declares:
		// A spec whose own fields declare nothing, and no record: nothing
		// was admitted, so nothing can have been withdrawn.
		return SourceAnswer{Verdict: SourceAllowed, Why: "its spec declares nothing an identity covers"}, nil
	case read.Answer == artifacts.RecordNone:
		return sourceUnavailable(UnreadRecord, "its admission record is not there"), nil
	case read.Answer != artifacts.RecordFound:
		return sourceUnavailable(UnreadRecord, "its admission record cannot be read by this engine"), nil
	case read.Value.EventSource != ask.Source:
		return sourceUnavailable(UnreadRecord, "its admission record is another source's"), nil
	}
	// A record found is judged whatever the spec's own fields say: the
	// record is what its save admitted.
	record := read.Value

	if ask.Purpose == SourcePurposeHoldDown {
		// A hold-down clears an observation a fresh read made: it rests on
		// nothing kept.
		return c.judge(ctx, ask, record, ask.Since), nil
	}
	first := c.judge(ctx, ask, record, time.Time{})
	if first.Verdict != SourceRevoked {
		return first, nil
	}
	// A revocation is confirmed only on a read sent after the request.
	return c.judge(ctx, ask, record, ask.Since), nil
}

// specDeclares reads and verifies the spec, or answers from the one kept.
func (c *SourceChecker) specDeclares(ctx context.Context, ask SourceAsk) (bool, *SourceAnswer) {
	key := ask.SourceID + "/" + ask.Digest
	c.mu.Lock()
	declares, kept := c.declares[key]
	c.mu.Unlock()
	if kept {
		return declares, nil
	}
	raw, found, err := c.reads.ReadSpec(ctx, ask.SourceID, ask.Digest)
	if err != nil || !found {
		a := sourceUnavailable(UnreadSpec, "its spec could not be read")
		return false, &a
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != ask.Digest {
		a := sourceUnavailable(UnreadSpec, "its spec does not match its digest")
		return false, &a
	}
	spec, err := eventsources.ReadServiceSpec(raw)
	if err != nil {
		a := sourceUnavailable(UnreadSpec, "its spec cannot be read by this engine")
		return false, &a
	}
	declares = spec.DeclaresIdentity()
	c.mu.Lock()
	if len(c.declares) >= maxVerifiedSpecs {
		clear(c.declares)
	}
	c.declares[key] = declares
	c.mu.Unlock()
	return declares, nil
}

// judge reads the policy and the access document, at or after after, and
// judges the record against them.
func (c *SourceChecker) judge(ctx context.Context, ask SourceAsk, record artifacts.SourceAdmission, after time.Time) SourceAnswer {
	policy, policyAt, err := c.reads.NamespacePolicy(ctx, ask.Namespace, after)
	if err != nil || (!after.IsZero() && policyAt.Before(after)) {
		return sourceUnavailable(UnreadPolicy, "the namespace's identity policy could not be read")
	}
	access, accessAt, err := c.reads.AccessPolicy(ctx, after)
	if err != nil || access == nil || (!after.IsZero() && accessAt.Before(after)) {
		return sourceUnavailable(UnreadAccess, "the access document could not be read")
	}
	for _, e := range record.Table {
		if e.Audience != "" && !AudienceAllowed(policy.Audiences, e.Audience) {
			return sourceRevoked(RevokedAudience, e.Audience, fmt.Sprintf("audience %s is no longer listed by namespace %s", e.Audience, ask.Namespace))
		}
	}
	for _, e := range record.Table {
		if e.Grant == "" {
			continue
		}
		if why := sourceGrantWithdrawn(policy, e, ask); why != "" {
			return sourceRevoked(RevokedGrant, e.Grant, fmt.Sprintf("grant %s %s", e.Grant, why))
		}
	}
	b := record.WriterBinding
	if ok, why := access.StillGrants(authz.BinderBinding{Name: b.Name, Selector: b.Selector, Role: b.Role, Scope: b.Scope},
		record.Writer, authz.PermEventSourceWrite, ask.Resource); !ok {
		return sourceRevoked(RevokedWriter, b.Name, fmt.Sprintf("writer %s no longer holds eventsource.write through binding %s: %s", record.Writer, b.Name, why))
	}
	return SourceAnswer{Verdict: SourceAllowed}
}

// sourceGrantWithdrawn is why a grant an instance's record pinned may no
// longer be used by it, or "": the grant still exists with the provider and
// principal the record pinned, and still lists this source bound to the
// Orkflow it binds now.
func sourceGrantWithdrawn(policy artifacts.NamespacePolicy, e artifacts.SourceAdmitted, ask SourceAsk) string {
	now, ok := policy.Grants[e.Grant]
	switch {
	case !ok:
		return "is gone"
	case now.Provider != e.Provider || now.Principal != e.Principal:
		return "is for another provider or principal than the source was admitted for"
	case !slices.Contains(now.EventSources, artifacts.GrantEventSource{Source: ask.Source, Orkflow: ask.Orkflow}):
		return fmt.Sprintf("no longer lists event source %s bound to %s", ask.Source, ask.Orkflow)
	}
	return ""
}

func sourceUnavailable(unread, why string) SourceAnswer {
	return SourceAnswer{Verdict: SourceUnavailable, Unread: unread, Why: why}
}

func sourceRevoked(kind, name, why string) SourceAnswer {
	return SourceAnswer{Verdict: SourceRevoked, Kind: kind, Name: name, Why: why}
}
