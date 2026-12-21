package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"unicode/utf8"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// Whose an idempotency key is (docs/AUTHENTICATION.md, "Idempotency keys").
// In enforce mode a key is its caller's: the claim-head record has one owner
// slot per caller (or trigger), so nobody reads, takes or acts for another's
// key by using it. Elsewhere the key is shared by its namespace, held by the
// head's shared slot; a verified caller in observe mode still checks its own
// owner slot first. Shared and owner slots live in one CAS record, so the two
// coordinates serialize atomically.

// claimCoords is one submission's resolved key identity: the shared
// coordinate, the caller's owned coordinate (when access is enabled), the
// owner slot name and the claim-head object key/digest.
type claimCoords struct {
	// key is the caller's idempotency key, for messages.
	key string
	// shared is the namespace's shared coordinate, namespace+"/"+key.
	shared string
	// owned is the caller's own coordinate (canonical JSON), "" when access
	// is off or the request has no verified caller.
	owned string
	// ownerSlot is owner:<sha256(owned)> or "" when owned is "".
	ownerSlot string
	// enforce is true when auth.mode is enforce: the key must use its owner
	// slot, never create a shared one.
	enforce bool
	// accessOn is true when authentication is on (observe or enforce).
	accessOn bool
	// headKey is the claim head object key; headDigest its 64-hex digest.
	headKey    string
	headDigest string
}

// sharedClaimKey is the coordinate of a key its namespace shares: the
// caller's key, scoped by the namespace it was submitted into.
//
// The scope is load-bearing. The claim head digest hashes this string and
// slots are scoped by deployment, Temporal namespace and namespace
// incarnation, so one unscoped key would make "nightly" in payments and
// "nightly" in staging the same key.
//
// A namespace is names joined by "." (pkg/names), so it can never contain
// "/": the first separator splits the pair back apart, and no two
// (namespace, key) pairs can compose to one coordinate.
func sharedClaimKey(namespace, key string) string { return namespace + "/" + key }

// ownedClaim is the coordinate of a key that is its caller's, as canonical
// JSON, so no two compose alike; none is a shared coordinate either, which
// begins with a letter. The caller is a verified principal, or the trigger
// whose token was presented: a trigger's door verifies nobody else.
type ownedClaim struct {
	V         int    `json:"v"`
	Namespace string `json:"namespace"`
	Principal string `json:"principal,omitempty"`
	Trigger   string `json:"trigger,omitempty"`
	Key       string `json:"key"`
}

// ownedClaimKey is the coordinate key has as the caller's own in namespace,
// or "" when the request has no caller anyone verified.
func ownedClaimKey(ctx context.Context, namespace, key string, origin *orkstackv1.RunOrigin) (string, error) {
	c := ownedClaim{V: 1, Namespace: namespace, Key: key}
	if origin.GetKind() == orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER {
		c.Trigger = origin.GetId()
	} else if p := authn.FromContext(ctx); p != nil {
		c.Principal = p.ID
	}
	if c.Principal == "" && c.Trigger == "" {
		return "", nil
	}
	raw, err := stablejson.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("compose the idempotency key's coordinate: %w", err)
	}
	return string(raw), nil
}

// claimCoordsOf are the coordinates of key, submitted into namespace by the
// request's caller, or through the trigger its origin names. It validates the
// key's UTF-8 and resolves the claim-head scope identities (deployment,
// Temporal namespace and namespace incarnation with ensure=true); it never
// reads or writes the head.
func (s *Service) claimCoordsOf(ctx context.Context, namespace, key string, origin *orkstackv1.RunOrigin) (claimCoords, error) {
	if key == "" {
		return claimCoords{}, nil
	}
	// JSON has one spelling for every invalid byte, so two such keys would be
	// one coordinate.
	if !utf8.ValidString(key) {
		return claimCoords{}, connect.NewError(connect.CodeInvalidArgument, errors.New("idempotency_key is not valid UTF-8"))
	}
	return s.resolveClaimCoords(ctx, namespace, key, origin)
}

// resolveClaimCoords resolves key's shared and owned coordinates and the
// claim head path. Any identity component that cannot be resolved or minted
// fails closed CLAIM_PROTOCOL_UNAVAILABLE before any head read or candidate
// (design.md §2.1).
func (s *Service) resolveClaimCoords(ctx context.Context, namespace, key string, origin *orkstackv1.RunOrigin) (claimCoords, error) {
	namespace = artifacts.ResolveNamespace(namespace)
	nsID, err := s.namespaceID(ctx, namespace, true)
	if err != nil {
		return claimCoords{}, s.claimProtocolUnavailable("the namespace incarnation id could not be resolved", err)
	}
	if nsID == "" {
		return claimCoords{}, s.claimProtocolUnavailable("the namespace incarnation id could not be resolved", errors.New("no namespace incarnation id"))
	}
	digest, err := artifacts.ClaimHeadDigest(s.claimDeployment, s.claimTemporalNamespace, nsID, sharedClaimKey(namespace, key))
	if err != nil {
		return claimCoords{}, s.claimProtocolUnavailable("the claim head digest could not be composed", err)
	}
	headKey, err := artifacts.ClaimHeadKeyFromDigest(digest)
	if err != nil {
		return claimCoords{}, s.claimProtocolUnavailable("the claim head key could not be composed", err)
	}
	c := claimCoords{
		key:        key,
		shared:     sharedClaimKey(namespace, key),
		headKey:    headKey,
		headDigest: digest,
		accessOn:   s.access.enabled(),
		enforce:    s.access.enforcing(),
	}
	if !c.accessOn {
		return c, nil
	}
	owned, err := ownedClaimKey(ctx, namespace, key, origin)
	if err != nil {
		return claimCoords{}, connect.NewError(connect.CodeInternal, err)
	}
	if c.enforce && owned == "" {
		return claimCoords{}, connect.NewError(connect.CodeInternal, errors.New("an idempotency key is its caller's, and this request has no verified caller"))
	}
	c.owned = owned
	if owned != "" {
		sum := sha256.Sum256([]byte(owned))
		slot := artifacts.ClaimSlotOwner(hex.EncodeToString(sum[:]))
		if slot == "" {
			return claimCoords{}, connect.NewError(connect.CodeInternal, errors.New("an idempotency key's owner slot could not be composed"))
		}
		c.ownerSlot = slot
	}
	return c, nil
}

// errOtherClaimUnread answers a submission that could not learn whether its
// key's claim was authorized.
func errOtherClaimUnread(key string, err error) error {
	return redacted(connect.CodeUnavailable,
		fmt.Sprintf("whether idempotency key %q was used before the authentication mode changed could not be read", key),
		"submit again under the same key", err)
}

// mayTakeSharedSlot refuses a caller whose key names a shared slot's run it
// may not read. A trigger holds no permission: it takes the claims it made
// itself, which the slot's identity says. An enforcing caller takes a shared
// slot only with run.read on the Orkflow the slot names. In observe/asserted
// mode a shared slot is the namespace's, as before. The authorization is
// checked before any comparison or disclosure of the slot's metadata.
func (s *Service) mayTakeSharedSlot(ctx context.Context, namespace, key string, origin *orkstackv1.RunOrigin, slot *artifacts.ClaimSlot, enforce bool) error {
	refusedFor := func(why string) error {
		s.claimLog().Warn("a submission was refused an idempotency key claimed as shared",
			"namespace", namespace, "origin", origin.GetKind().String(), "because", why)
		return connect.NewError(connect.CodePermissionDenied, fmt.Errorf(
			"idempotency key %q belongs to a shared claim, %s; use another key", key, why))
	}
	if origin.GetKind() == orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER {
		if slot.Identity.OriginKind == artifacts.OriginWord(orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER) &&
			slot.Identity.OriginID == origin.GetId() {
			return nil
		}
		return refusedFor("for a run this trigger did not start")
	}
	if !s.access.enabled() || !enforce {
		return nil
	}
	if slot.Identity.OrkflowName == "" {
		return refusedFor("and whose run it names cannot be told")
	}
	policy, unavailable := s.access.policy(ctx)
	_, err := s.authorizeWithIDs(ctx, authz.Request{Action: authz.Action(authz.PermRunRead), Subject: subjectOf(authn.FromContext(ctx)),
		Resource: authz.Resource{Namespace: namespace, Orkflow: slot.Identity.OrkflowName}, Policy: policy})
	var denied *authz.DeniedError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &denied) && !unavailable:
		return refusedFor("for a run this caller may not read (" + string(authz.PermRunRead) + ")")
	default:
		return errOtherClaimUnread(key, fmt.Errorf("whether the caller may read its run could not be decided: %w", err))
	}
}

// claimSlotFor selects the slot a request acts on and whether it may create
// one. It returns:
//   - slot != nil: inspect/use that slot (own owner first for a verified
//     observe caller, then shared; enforce own owner first then shared);
//   - createSlot != "": no slot exists that the request may use and creation
//     is permitted (owner:<digest> for enforce, "shared" otherwise);
//   - neither: blocked by other owner slots (err set) or retired head.
//
// It enforces the poisoned-before-active precedence for shared requests
// blocked by other owners' slots and never discloses another owner's slot
// metadata.
func claimSlotFor(head *artifacts.ClaimHead, c claimCoords) (slot *artifacts.ClaimSlot, createSlot string, err error) {
	// A retired head permits no new slot.
	if head == nil || len(head.Slots) == 0 {
		if head != nil && head.State == artifacts.ClaimHeadStateRetired {
			return nil, "", nil
		}
		if c.enforce {
			if c.ownerSlot == "" {
				return nil, "", connect.NewError(connect.CodeInternal, errors.New("an idempotency key is its caller's, and this request has no verified caller"))
			}
			return nil, c.ownerSlot, nil
		}
		return nil, artifacts.ClaimSlotShared, nil
	}
	// Enforce: the caller's own owner slot, else the shared slot, else create
	// the caller's own owner slot (allowed beside distinct owners while no
	// shared slot exists).
	if c.enforce {
		if own := head.Slot(c.ownerSlot); own != nil {
			return own, "", nil
		}
		if shared := head.Slot(artifacts.ClaimSlotShared); shared != nil {
			return shared, "", nil
		}
		if head.State == artifacts.ClaimHeadStateRetired {
			return nil, "", nil
		}
		return nil, c.ownerSlot, nil
	}
	// Observe/asserted with a verified caller: its own owner slot first.
	if c.ownerSlot != "" {
		if own := head.Slot(c.ownerSlot); own != nil {
			return own, "", nil
		}
	}
	if shared := head.Slot(artifacts.ClaimSlotShared); shared != nil {
		return shared, "", nil
	}
	// Only other owners' slots exist (or the head was retired for another
	// coordinate). A verified observe caller with no own slot sees them
	// blocked; an unverified/asserted caller sees any owner slot blocked.
	hasPoisoned, hasActive := false, false
	for i := range head.Slots {
		if head.Slots[i].SlotState == artifacts.ClaimSlotStatePoisoned {
			hasPoisoned = true
		} else {
			hasActive = true
		}
	}
	switch {
	case head.State == artifacts.ClaimHeadStateRetired || hasPoisoned:
		// No slot selected for this request and the raw key is retired.
		return nil, "", nil
	case hasActive:
		return nil, "", errKeyHeldByOwner()
	default:
		if c.enforce {
			return nil, c.ownerSlot, nil
		}
		return nil, artifacts.ClaimSlotShared, nil
	}
}
