package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// The idempotency claim head (docs/STORAGE.md, "Idempotency claim heads";
// AGENTS.md §2.2, §7): one small, permanent compare-and-swap object per
// idempotency key, scoped by deployment, Temporal namespace and namespace
// incarnation, that decides which claim execution holds a key and whether
// the key is retired.
//
// The head is an exception to Temporal owning all execution state: it is a
// key-lifecycle record only. Temporal owns run existence, execution status
// and start admission; no OrkStack process caches the head, no lock is held
// over a run, and no decision is made from an object's age.
//
// It is permanent: OrkStack never deletes a head or a protocol record, and no
// bucket lifecycle rule expires one. Deleting a head would break the
// compare-and-swap guarantee (a stale writer could recreate it over another
// writer's decision), so the accepted cost is one small object per key per
// namespace incarnation forever, inspected by operators under
// metadata/idempotency/keys/.
//
// Only an engine's credential may reach the prefix. The record carries no raw
// idempotency key, principal, input bytes or snapshot: slot names are
// "shared" or "owner:<full sha256 of ownedClaimKey>", and the metadata it
// does carry is the small identity/fingerprint set answers need.
const (
	// IdempotencyPrefix is the object-store prefix of the claim-head and
	// protocol records. Only an engine writes it (ScopeCheckedPrefixes).
	IdempotencyPrefix = "metadata/idempotency"

	// ClaimHeadFormatVersion is the only head format this build reads or
	// writes.
	ClaimHeadFormatVersion = 1
	// ClaimHeadMaxBytes bounds one serialized head. A larger body is
	// refused at decode and encode.
	ClaimHeadMaxBytes = 256 << 10
	// ClaimHeadMaxSlots bounds the whole-key slot table: shared plus every
	// owner slot. Creating a slot at the cap is refused explicitly.
	ClaimHeadMaxSlots = 128
	// ClaimHeadMaxPendingStarts is the most unresolved per-attempt start
	// tokens one claim binding may hold. The pending set itself is workflow
	// state, not a head field; this constant fixes the shared bound.
	ClaimHeadMaxPendingStarts = 32

	// ClaimHeadStateActive and ClaimHeadStateRetired are the head states.
	ClaimHeadStateActive  = "active"
	ClaimHeadStateRetired = "retired"

	// ClaimSlotStateActive and ClaimSlotStatePoisoned are the slot states.
	ClaimSlotStateActive   = "active"
	ClaimSlotStatePoisoned = "poisoned"

	// ClaimBindingSynced and ClaimBindingRebindPending are the binding states.
	ClaimBindingSynced        = "synced"
	ClaimBindingRebindPending = "rebind_pending"

	// ClaimSlotShared is the shared-coordinate slot name and
	// ClaimSlotOwnerPrefix prefixes an owner slot's full digest.
	ClaimSlotShared      = "shared"
	ClaimSlotOwnerPrefix = "owner:"

	// ClaimProtocolFormatVersion is the only protocol record format this
	// build reads or writes.
	ClaimProtocolFormatVersion = 1
	// ClaimProtocolMaxBytes bounds one serialized protocol record. It is
	// small (one per deployment and Temporal namespace) and fixed here
	// because the design names no value.
	ClaimProtocolMaxBytes = 64 << 10
	// ClaimProtocolMin is the protocol token a build must advertise to be a
	// routing target once activation begins.
	ClaimProtocolMin = "claim-head-1"
	// The protocol record states.
	ClaimProtocolStatePreProtocol = "pre_protocol"
	ClaimProtocolStateActivating  = "activating"
	ClaimProtocolStateActive      = "active"

	// Routing reservation operations. Validation accepts any nonempty
	// operation string; these name the operations the release tools record.
	ClaimRoutingOpActivate      = "activation"
	ClaimRoutingOpPromote       = "promote"
	ClaimRoutingOpRamp          = "ramp"
	ClaimRoutingOpRollback      = "rollback"
	ClaimRoutingOpTargetRelease = "target_release"
)

const (
	// claimIdentitySeparator separates the identity components of a head
	// digest and the two components of a protocol digest.
	claimIdentitySeparator = "\x1f"
	// claimJSONMaxDepth bounds nesting before a decoder runs; a valid head
	// is four levels deep and a valid protocol two.
	claimJSONMaxDepth = 8

	// Per-field bounds. Every text field is plain JSON text whose encoded
	// form is the same length as its bytes (see plainClaimText), so the sum
	// of these bounds fixes the worst-case encoded head and keeps
	// ClaimHeadMaxSlots slots under ClaimHeadMaxBytes (proven in
	// TestClaimHead_MaxSlotsFitAndBounds).
	maxClaimTokenBytes          = 64
	maxClaimWorkflowIDBytes     = 128
	maxClaimExecutionBytes      = 64
	maxClaimRunIDBytes          = 64
	maxClaimPreviousRunIDBytes  = 64
	maxClaimFingerprintBytes    = 64
	maxClaimOrkflowNameBytes    = 200
	maxClaimOrkflowVersionBytes = 200
	maxClaimOriginKindBytes     = 64
	maxClaimOriginIDBytes       = 128
	maxClaimReasonBytes         = 64
	// maxClaimProtocolFieldBytes bounds each reservation and protocol string.
	// Seven such fields even fully escaped (6x) stay under
	// ClaimProtocolMaxBytes.
	maxClaimProtocolFieldBytes = 1024

	// claimHeadKeysSegment is the fixed segment under which heads live.
	claimHeadKeysSegment = "keys"
	// claimProtocolName is the fixed object name of the protocol record.
	claimProtocolName = "protocol.json"
)

var (
	// ErrClaimHeadInvalid is a head this build refuses to write, or a store
	// key that does not name a claim head.
	ErrClaimHeadInvalid = errors.New("invalid claim head")
	// ErrClaimHeadUnreadable is a head that does not decode, is over its
	// bound, or breaks the schema. It is never read as "no head".
	ErrClaimHeadUnreadable = errors.New("claim head unreadable")
	// ErrClaimProtocolInvalid is a protocol record this build refuses to
	// write, or a store key that does not name a protocol record.
	ErrClaimProtocolInvalid = errors.New("invalid claim protocol")
	// ErrClaimProtocolUnreadable is a protocol record that does not decode,
	// is over its bound, or breaks the schema. It is never read as "no
	// protocol record".
	ErrClaimProtocolUnreadable = errors.New("claim protocol unreadable")
)

// ClaimHead is the permanent idempotency claim head. Its JSON is canonical:
// slots sorted by Slot, timestamps in UTC, no map ordering, no unknown
// fields. All fields are always present except previous_run_id, which is
// omitted when empty; nullable timestamps and routing_reservation encode as
// null. legacy is always written (false included).
type ClaimHead struct {
	FormatVersion int         `json:"format_version"`
	State         string      `json:"state"`
	RetiredReason string      `json:"retired_reason"`
	Slots         []ClaimSlot `json:"slots"`
}

// ClaimIdentity is the small submission identity a head keeps so a retry can
// be answered and the run-again rules applied. It carries no input bytes,
// key or principal.
type ClaimIdentity struct {
	OrkflowName    string     `json:"orkflow_name"`
	OrkflowVersion string     `json:"orkflow_version"`
	OriginKind     string     `json:"origin_kind"`
	OriginID       string     `json:"origin_id"`
	CreatedAt      *time.Time `json:"created_at"`
}

// ClaimSlot is one coordinate's active or poisoned slot. Slot is "shared" or
// "owner:<64 lowercase hex>". Token is unique per claim attempt;
// ClaimWorkflowID and ClaimExecution name the claim execution that holds it.
type ClaimSlot struct {
	Slot            string        `json:"slot"`
	Token           string        `json:"token"`
	ClaimWorkflowID string        `json:"claim_workflow_id"`
	ClaimExecution  string        `json:"claim_execution"`
	RunID           string        `json:"run_id"`
	PreviousRunID   string        `json:"previous_run_id,omitempty"`
	BindingState    string        `json:"binding_state"`
	Legacy          bool          `json:"legacy"`
	Fingerprint     string        `json:"fingerprint"`
	Identity        ClaimIdentity `json:"identity"`
	SlotState       string        `json:"slot_state"`
	PoisonReason    string        `json:"poison_reason"`
	PoisonedAt      *time.Time    `json:"poisoned_at"`
}

// ClaimProtocol is the permanent per-deployment-and-Temporal-namespace
// activation and routing-transition record. Keyed submissions are permitted
// only while State is active and RoutingReservation is nil.
type ClaimProtocol struct {
	FormatVersion      int                      `json:"format_version"`
	MinProtocol        string                   `json:"min_protocol"`
	State              string                   `json:"state"`
	RoutingEpoch       int64                    `json:"routing_epoch"`
	RoutingReservation *ClaimRoutingReservation `json:"routing_reservation"`
	LegacyCensusAt     *time.Time               `json:"legacy_census_at"`
	ActivatedAt        *time.Time               `json:"activated_at"`
}

// ClaimRoutingReservation is a routing change reserved before Temporal's
// SetRouting so a crash is recoverable by a Temporal-side fence. The prior
// routing baseline is captured from the same Describe as
// PriorRoutingFingerprint; PriorRoutingRevision is 0 when the cluster exposes
// no numeric revision, in which case PriorRoutingConflictToken is required.
type ClaimRoutingReservation struct {
	Token                     string    `json:"token"`
	Operation                 string    `json:"operation"`
	TargetBuild               string    `json:"target_build"`
	PriorRoutingFingerprint   string    `json:"prior_routing_fingerprint"`
	TargetRoutingFingerprint  string    `json:"target_routing_fingerprint"`
	PriorRoutingRevision      int64     `json:"prior_routing_revision"`
	PriorRoutingConflictToken string    `json:"prior_routing_conflict_token"`
	StartedAt                 time.Time `json:"started_at"`
}

// ClaimHeadPathPrefix is the prefix under which every claim head lives.
func ClaimHeadPathPrefix() string { return IdempotencyPrefix + "/" + claimHeadKeysSegment }

// ClaimSlotOwner names an owner slot from the full digest of the owned
// claim key. It returns "" when ownerDigestHex is not 64 lowercase hex
// digits, so a malformed slot name is never constructed by accident.
func ClaimSlotOwner(ownerDigestHex string) string {
	if !lowerHex64(ownerDigestHex) {
		return ""
	}
	return ClaimSlotOwnerPrefix + ownerDigestHex
}

// Slot returns the slot named name, or nil when the head is nil or has no
// such slot. The pointer aliases the head's slice.
func (h *ClaimHead) Slot(name string) *ClaimSlot {
	if h == nil {
		return nil
	}
	for i := range h.Slots {
		if h.Slots[i].Slot == name {
			return &h.Slots[i]
		}
	}
	return nil
}

// NormalizeClaimHead returns a deep copy with its slots sorted by Slot and
// its timestamps in UTC, and with a nil slot list made an empty non-nil one.
// It returns nil for a nil head. Use it to compare heads; EncodeClaimHead and
// DecodeClaimHead both normalize.
func NormalizeClaimHead(h *ClaimHead) *ClaimHead {
	if h == nil {
		return nil
	}
	out := &ClaimHead{
		FormatVersion: h.FormatVersion,
		State:         h.State,
		RetiredReason: h.RetiredReason,
		Slots:         make([]ClaimSlot, len(h.Slots)),
	}
	copy(out.Slots, h.Slots)
	for i := range out.Slots {
		s := &out.Slots[i]
		s.Identity.CreatedAt = claimTimePtrUTC(s.Identity.CreatedAt)
		s.PoisonedAt = claimTimePtrUTC(s.PoisonedAt)
	}
	sort.Slice(out.Slots, func(i, j int) bool { return out.Slots[i].Slot < out.Slots[j].Slot })
	return out
}

// NormalizeClaimProtocol returns a copy with its timestamps in UTC. It
// returns nil for a nil protocol. Both EncodeClaimProtocol and
// DecodeClaimProtocol normalize.
func NormalizeClaimProtocol(p *ClaimProtocol) *ClaimProtocol {
	if p == nil {
		return nil
	}
	out := *p
	out.LegacyCensusAt = claimTimePtrUTC(p.LegacyCensusAt)
	out.ActivatedAt = claimTimePtrUTC(p.ActivatedAt)
	if p.RoutingReservation != nil {
		r := *p.RoutingReservation
		r.StartedAt = claimTimeUTC(r.StartedAt)
		out.RoutingReservation = &r
	}
	return &out
}

// ValidateClaimHead checks every schema rule: format, state, retired-reason
// consistency, the slot-table bound, unique slot names with the shared or
// owner:<64 hex> shape, the enum values, nonempty token/workflow/execution
// (for non-legacy or active slots), run_id (except a legacy poisoned slot),
// metadata bounds and timestamp consistency. Errors wrap
// ErrClaimHeadInvalid. It does not require sorted slots and never mutates h.
func ValidateClaimHead(h *ClaimHead) error {
	if h == nil {
		return fmt.Errorf("%w: nil head", ErrClaimHeadInvalid)
	}
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrClaimHeadInvalid, fmt.Sprintf(format, args...))
	}
	if h.FormatVersion != ClaimHeadFormatVersion {
		return bad("format_version %d is not one this release reads (%d)", h.FormatVersion, ClaimHeadFormatVersion)
	}
	switch h.State {
	case ClaimHeadStateActive:
		if h.RetiredReason != "" {
			return bad("an active head has a retired_reason")
		}
	case ClaimHeadStateRetired:
		if h.RetiredReason == "" {
			return bad("a retired head needs a retired_reason")
		}
	default:
		return bad("state is not active or retired")
	}
	if err := validateField("head", "retired_reason", h.RetiredReason, maxClaimReasonBytes, false, plainClaimText); err != nil {
		return bad("%v", err)
	}
	if len(h.Slots) > ClaimHeadMaxSlots {
		return bad("%d slots is over the %d-slot bound", len(h.Slots), ClaimHeadMaxSlots)
	}
	names := make([]string, len(h.Slots))
	for i := range h.Slots {
		names[i] = h.Slots[i].Slot
	}
	sort.Strings(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			return bad("duplicate slot name")
		}
	}
	for i := range h.Slots {
		s := &h.Slots[i]
		if !validClaimSlotName(s.Slot) {
			return bad("slot %d: slot name is not %q or %q followed by 64 lowercase hex digits", i, ClaimSlotShared, ClaimSlotOwnerPrefix)
		}
		where := fmt.Sprintf("slot %q", s.Slot)
		switch s.BindingState {
		case ClaimBindingSynced:
		case ClaimBindingRebindPending:
			if s.PreviousRunID == "" {
				return bad("%s: rebind_pending needs previous_run_id", where)
			}
		default:
			return bad("%s: binding_state is not synced or rebind_pending", where)
		}
		switch s.SlotState {
		case ClaimSlotStateActive:
			if s.PoisonReason != "" {
				return bad("%s: an active slot has a poison_reason", where)
			}
			if s.PoisonedAt != nil {
				return bad("%s: an active slot has poisoned_at", where)
			}
		case ClaimSlotStatePoisoned:
			if s.PoisonReason == "" {
				return bad("%s: a poisoned slot needs a poison_reason", where)
			}
			if s.PoisonedAt == nil || s.PoisonedAt.IsZero() {
				return bad("%s: a poisoned slot needs a nonzero poisoned_at", where)
			}
		default:
			return bad("%s: slot_state is not active or poisoned", where)
		}
		requiredToken := !s.Legacy || s.SlotState == ClaimSlotStateActive
		requiredRun := !(s.Legacy && s.SlotState == ClaimSlotStatePoisoned)
		fields := []struct {
			name     string
			value    string
			max      int
			required bool
		}{
			{"token", s.Token, maxClaimTokenBytes, requiredToken},
			{"claim_workflow_id", s.ClaimWorkflowID, maxClaimWorkflowIDBytes, requiredToken},
			{"claim_execution", s.ClaimExecution, maxClaimExecutionBytes, requiredToken},
			{"run_id", s.RunID, maxClaimRunIDBytes, requiredRun},
			{"previous_run_id", s.PreviousRunID, maxClaimPreviousRunIDBytes, false},
			{"fingerprint", s.Fingerprint, maxClaimFingerprintBytes, false},
			{"poison_reason", s.PoisonReason, maxClaimReasonBytes, s.SlotState == ClaimSlotStatePoisoned},
			{"identity.orkflow_name", s.Identity.OrkflowName, maxClaimOrkflowNameBytes, false},
			{"identity.orkflow_version", s.Identity.OrkflowVersion, maxClaimOrkflowVersionBytes, false},
			{"identity.origin_kind", s.Identity.OriginKind, maxClaimOriginKindBytes, false},
			{"identity.origin_id", s.Identity.OriginID, maxClaimOriginIDBytes, false},
		}
		for _, field := range fields {
			if err := validateField(where, field.name, field.value, field.max, field.required, plainClaimText); err != nil {
				return bad("%v", err)
			}
		}
		if s.Identity.CreatedAt != nil && s.Identity.CreatedAt.IsZero() {
			return bad("%s: identity.created_at is zero", where)
		}
	}
	return nil
}

// EncodeClaimHead validates h, normalizes it to UTC timestamps and
// slot-sorted order without mutating h, and returns its compact canonical
// JSON bytes. A head over ClaimHeadMaxBytes or a schema violation wraps
// ErrClaimHeadInvalid.
func EncodeClaimHead(h *ClaimHead) ([]byte, error) {
	if h == nil {
		return nil, fmt.Errorf("artifacts: encode claim head: %w: nil head", ErrClaimHeadInvalid)
	}
	normalized := NormalizeClaimHead(h)
	if err := ValidateClaimHead(normalized); err != nil {
		return nil, fmt.Errorf("artifacts: encode claim head: %w", err)
	}
	body, err := stablejson.Marshal(normalized)
	if err != nil {
		return nil, fmt.Errorf("artifacts: encode claim head: %w: %v", ErrClaimHeadInvalid, err)
	}
	if len(body) > ClaimHeadMaxBytes {
		return nil, fmt.Errorf("artifacts: encode claim head: %w: %d bytes is over the %d-byte bound",
			ErrClaimHeadInvalid, len(body), ClaimHeadMaxBytes)
	}
	return body, nil
}

// DecodeClaimHead reads stored head bytes strictly: over-bound bodies,
// malformed or over-deep JSON, duplicate keys, unknown fields and schema
// violations all wrap ErrClaimHeadUnreadable, never "no head". An accepted
// head comes back normalized (slots sorted, timestamps UTC). Unsorted slots
// are accepted and re-sorted in memory; duplicate slot names are refused.
func DecodeClaimHead(body []byte) (*ClaimHead, error) {
	if len(body) > ClaimHeadMaxBytes {
		return nil, fmt.Errorf("artifacts: decode claim head: %w: %d bytes is over the %d-byte bound",
			ErrClaimHeadUnreadable, len(body), ClaimHeadMaxBytes)
	}
	if err := checkClaimJSONDepth(body, claimJSONMaxDepth); err != nil {
		return nil, fmt.Errorf("artifacts: decode claim head: %w: %v", ErrClaimHeadUnreadable, err)
	}
	var h ClaimHead
	if err := json.Unmarshal(body, &h, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("artifacts: decode claim head: %w: %v", ErrClaimHeadUnreadable, err)
	}
	if err := ValidateClaimHead(&h); err != nil {
		return nil, fmt.Errorf("artifacts: decode claim head: %w: %w", ErrClaimHeadUnreadable, err)
	}
	return NormalizeClaimHead(&h), nil
}

// ValidateClaimProtocol checks the protocol format, minimum protocol token,
// state, nonnegative routing epoch, reservation fields (with the conflict
// token required when the prior revision is 0) and nonzero timestamps.
// Errors wrap ErrClaimProtocolInvalid.
func ValidateClaimProtocol(p *ClaimProtocol) error {
	if p == nil {
		return fmt.Errorf("%w: nil protocol", ErrClaimProtocolInvalid)
	}
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrClaimProtocolInvalid, fmt.Sprintf(format, args...))
	}
	if p.FormatVersion != ClaimProtocolFormatVersion {
		return bad("format_version %d is not one this release reads (%d)", p.FormatVersion, ClaimProtocolFormatVersion)
	}
	if p.MinProtocol != ClaimProtocolMin {
		return bad("min_protocol is not %q", ClaimProtocolMin)
	}
	switch p.State {
	case ClaimProtocolStatePreProtocol, ClaimProtocolStateActivating, ClaimProtocolStateActive:
	default:
		return bad("state is not pre_protocol, activating or active")
	}
	if p.RoutingEpoch < 0 {
		return bad("routing_epoch %d is negative", p.RoutingEpoch)
	}
	if p.LegacyCensusAt != nil && p.LegacyCensusAt.IsZero() {
		return bad("legacy_census_at is zero")
	}
	if p.ActivatedAt != nil && p.ActivatedAt.IsZero() {
		return bad("activated_at is zero")
	}
	if r := p.RoutingReservation; r != nil {
		fields := []struct {
			name     string
			value    string
			required bool
		}{
			{"token", r.Token, true},
			{"operation", r.Operation, true},
			{"target_build", r.TargetBuild, true},
			{"prior_routing_fingerprint", r.PriorRoutingFingerprint, true},
			{"target_routing_fingerprint", r.TargetRoutingFingerprint, true},
			{"prior_routing_conflict_token", r.PriorRoutingConflictToken, false},
		}
		for _, field := range fields {
			if err := validateField("routing_reservation", field.name, field.value, maxClaimProtocolFieldBytes, field.required, utf8.ValidString); err != nil {
				return bad("%v", err)
			}
		}
		if r.PriorRoutingRevision < 0 {
			return bad("routing_reservation: prior_routing_revision %d is negative", r.PriorRoutingRevision)
		}
		if r.PriorRoutingRevision == 0 && r.PriorRoutingConflictToken == "" {
			return bad("routing_reservation: prior_routing_conflict_token is required when prior_routing_revision is 0")
		}
		if r.StartedAt.IsZero() {
			return bad("routing_reservation: started_at is zero")
		}
	}
	return nil
}

// EncodeClaimProtocol validates p, normalizes timestamps to UTC without
// mutating p, and returns its compact canonical JSON bytes. Failures wrap
// ErrClaimProtocolInvalid.
func EncodeClaimProtocol(p *ClaimProtocol) ([]byte, error) {
	if p == nil {
		return nil, fmt.Errorf("artifacts: encode claim protocol: %w: nil protocol", ErrClaimProtocolInvalid)
	}
	normalized := NormalizeClaimProtocol(p)
	if err := ValidateClaimProtocol(normalized); err != nil {
		return nil, fmt.Errorf("artifacts: encode claim protocol: %w", err)
	}
	body, err := stablejson.Marshal(normalized)
	if err != nil {
		return nil, fmt.Errorf("artifacts: encode claim protocol: %w: %v", ErrClaimProtocolInvalid, err)
	}
	if len(body) > ClaimProtocolMaxBytes {
		return nil, fmt.Errorf("artifacts: encode claim protocol: %w: %d bytes is over the %d-byte bound",
			ErrClaimProtocolInvalid, len(body), ClaimProtocolMaxBytes)
	}
	return body, nil
}

// DecodeClaimProtocol reads stored protocol bytes strictly: over-bound
// bodies, malformed or over-deep JSON, duplicate keys, unknown fields and
// schema violations all wrap ErrClaimProtocolUnreadable.
func DecodeClaimProtocol(body []byte) (*ClaimProtocol, error) {
	if len(body) > ClaimProtocolMaxBytes {
		return nil, fmt.Errorf("artifacts: decode claim protocol: %w: %d bytes is over the %d-byte bound",
			ErrClaimProtocolUnreadable, len(body), ClaimProtocolMaxBytes)
	}
	if err := checkClaimJSONDepth(body, claimJSONMaxDepth); err != nil {
		return nil, fmt.Errorf("artifacts: decode claim protocol: %w: %v", ErrClaimProtocolUnreadable, err)
	}
	var p ClaimProtocol
	if err := json.Unmarshal(body, &p, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("artifacts: decode claim protocol: %w: %v", ErrClaimProtocolUnreadable, err)
	}
	if err := ValidateClaimProtocol(&p); err != nil {
		return nil, fmt.Errorf("artifacts: decode claim protocol: %w: %w", ErrClaimProtocolUnreadable, err)
	}
	return NormalizeClaimProtocol(&p), nil
}

// ClaimHeadDigest is the SHA-256 of the head's four identity components
// separated by 0x1F: deploymentID, temporalNamespace, namespaceID (the
// namespace incarnation) and sharedCoordinate (api's sharedClaimKey, that is
// namespace + "/" + key). It is 64 lowercase hex digits; empty components and
// components containing 0x1F are refused without echoing a value.
func ClaimHeadDigest(deploymentID, temporalNamespace, namespaceID, sharedCoordinate string) (string, error) {
	if err := checkIdentityComponents("claim head digest",
		namedIdentity{"deployment identity", deploymentID},
		namedIdentity{"Temporal namespace", temporalNamespace},
		namedIdentity{"namespace incarnation id", namespaceID},
		namedIdentity{"shared key coordinate", sharedCoordinate},
	); err != nil {
		return "", err
	}
	return hashClaimIdentity(deploymentID, temporalNamespace, namespaceID, sharedCoordinate), nil
}

// ClaimHeadKey is the head object key for the given identity and shared
// coordinate: metadata/idempotency/keys/<ClaimHeadDigest>.json. No raw key
// or name appears in the path.
func ClaimHeadKey(deploymentID, temporalNamespace, namespaceID, sharedCoordinate string) (string, error) {
	digest, err := ClaimHeadDigest(deploymentID, temporalNamespace, namespaceID, sharedCoordinate)
	if err != nil {
		return "", err
	}
	return ClaimHeadKeyFromDigest(digest)
}

// ClaimHeadKeyFromDigest renders a head key from a full 64-digit lowercase
// hex digest, for example when a release activity carries only the digest.
func ClaimHeadKeyFromDigest(digest string) (string, error) {
	if !lowerHex64(digest) {
		return "", errors.New("artifacts: claim head key: digest is not 64 lowercase hex digits")
	}
	return ClaimHeadPathPrefix() + "/" + digest + ".json", nil
}

// ClaimProtocolDigest is the SHA-256 of deploymentID, 0x1F and
// temporalNamespace, as 64 lowercase hex digits. Empty or separator-bearing
// components are refused.
func ClaimProtocolDigest(deploymentID, temporalNamespace string) (string, error) {
	if err := checkIdentityComponents("claim protocol digest",
		namedIdentity{"deployment identity", deploymentID},
		namedIdentity{"Temporal namespace", temporalNamespace},
	); err != nil {
		return "", err
	}
	return hashClaimIdentity(deploymentID, temporalNamespace), nil
}

// ClaimProtocolKey is the protocol record key for one deployment and
// Temporal namespace:
// metadata/idempotency/<ClaimProtocolDigest>/protocol.json.
func ClaimProtocolKey(deploymentID, temporalNamespace string) (string, error) {
	digest, err := ClaimProtocolDigest(deploymentID, temporalNamespace)
	if err != nil {
		return "", err
	}
	return IdempotencyPrefix + "/" + digest + "/" + claimProtocolName, nil
}

// ClaimHeadStore reads and writes claim heads and protocol records by
// compare-and-swap on the deployment's shared object store. It holds no cache
// and offers no delete: heads and protocol records are permanent.
type ClaimHeadStore struct {
	blobs blobCAS
}

// NewS3ClaimHeadStore opens the claim-head store in the deployment's bucket.
func NewS3ClaimHeadStore(ctx context.Context, cfg Config) (*ClaimHeadStore, error) {
	client, bucket, err := newS3Client(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &ClaimHeadStore{blobs: &s3CAS{client: client, bucket: bucket}}, nil
}

// NewClaimHeadStoreOn is a claim-head store over a MemoryCAS a test shares
// with another store or writes around.
func NewClaimHeadStoreOn(m *MemoryCAS) *ClaimHeadStore { return &ClaimHeadStore{blobs: m} }

// Location renders key as the store names it in errors: s3://bucket/key or
// memory:key. key is expected to come from ClaimHeadKey,
// ClaimHeadKeyFromDigest or ClaimProtocolKey.
func (s *ClaimHeadStore) Location(key string) string { return s.blobs.location(key) }

// GetHead reads a head and its compare-and-swap etag. A missing head wraps
// ErrNotFound; a corrupt, over-bound or invalid one wraps
// ErrClaimHeadUnreadable (with the etag of the bytes read); other store
// failures are wrapped with the location. A malformed key is refused before
// the store is reached and wraps ErrClaimHeadInvalid.
func (s *ClaimHeadStore) GetHead(ctx context.Context, key string) (*ClaimHead, string, error) {
	if !validClaimHeadKey(key) {
		return nil, "", fmt.Errorf("artifacts: get claim head: %w: key does not name a claim head", ErrClaimHeadInvalid)
	}
	body, etag, _, err := s.blobs.get(ctx, key, "")
	if err != nil {
		return nil, "", wrapClaimGetError("claim head", s.Location(key), err, ErrClaimHeadUnreadable)
	}
	head, err := DecodeClaimHead(body)
	if err != nil {
		return nil, etag, fmt.Errorf("artifacts: get claim head %q: %w", s.Location(key), err)
	}
	return head, etag, nil
}

// PutHead encodes h and writes it under cond (IfAbsent to create, IfMatch
// the etag a read returned to swap). A refused condition wraps
// ErrPreconditionFailed; an invalid or over-bound head wraps
// ErrClaimHeadInvalid; store failures are wrapped with the location. It
// returns the new etag.
func (s *ClaimHeadStore) PutHead(ctx context.Context, key string, h *ClaimHead, cond PutConditions) (string, error) {
	if !validClaimHeadKey(key) {
		return "", fmt.Errorf("artifacts: put claim head: %w: key does not name a claim head", ErrClaimHeadInvalid)
	}
	body, err := EncodeClaimHead(h)
	if err != nil {
		return "", fmt.Errorf("artifacts: put claim head %q: %w", s.Location(key), err)
	}
	etag, err := s.blobs.put(ctx, key, body, cond)
	if err != nil {
		return "", fmt.Errorf("artifacts: put claim head %q: %w", s.Location(key), err)
	}
	return etag, nil
}

// ListHeads returns every claim-head key under ClaimHeadPathPrefix, in key
// order, with no cache. It is a read-only listing for the stale-slot
// inventory; a key under the prefix that does not name a claim head is
// refused, never skipped.
func (s *ClaimHeadStore) ListHeads(ctx context.Context) ([]string, error) {
	prefix := ClaimHeadPathPrefix() + "/"
	const page = 1000
	var keys []string
	startAfter := ""
	for {
		pageKeys, err := s.blobs.list(ctx, prefix, startAfter, page)
		if err != nil {
			return nil, fmt.Errorf("artifacts: list claim heads: %w", err)
		}
		for _, key := range pageKeys {
			if !validClaimHeadKey(key) {
				return nil, fmt.Errorf("artifacts: list claim heads: %w: key %q under the prefix does not name a claim head", ErrClaimHeadUnreadable, key)
			}
			keys = append(keys, key)
		}
		if len(pageKeys) < page {
			return keys, nil
		}
		startAfter = pageKeys[len(pageKeys)-1]
	}
}

// GetProtocol reads a protocol record and its etag. A missing record wraps
// ErrNotFound; a corrupt, over-bound or invalid one wraps
// ErrClaimProtocolUnreadable; other store failures are wrapped.
func (s *ClaimHeadStore) GetProtocol(ctx context.Context, key string) (*ClaimProtocol, string, error) {
	if !validClaimProtocolKey(key) {
		return nil, "", fmt.Errorf("artifacts: get claim protocol: %w: key does not name a protocol record", ErrClaimProtocolInvalid)
	}
	body, etag, _, err := s.blobs.get(ctx, key, "")
	if err != nil {
		return nil, "", wrapClaimGetError("claim protocol", s.Location(key), err, ErrClaimProtocolUnreadable)
	}
	protocol, err := DecodeClaimProtocol(body)
	if err != nil {
		return nil, etag, fmt.Errorf("artifacts: get claim protocol %q: %w", s.Location(key), err)
	}
	return protocol, etag, nil
}

// PutProtocol encodes p and writes it under cond. A refused condition wraps
// ErrPreconditionFailed; an invalid or over-bound record wraps
// ErrClaimProtocolInvalid; store failures are wrapped.
func (s *ClaimHeadStore) PutProtocol(ctx context.Context, key string, p *ClaimProtocol, cond PutConditions) (string, error) {
	if !validClaimProtocolKey(key) {
		return "", fmt.Errorf("artifacts: put claim protocol: %w: key does not name a protocol record", ErrClaimProtocolInvalid)
	}
	body, err := EncodeClaimProtocol(p)
	if err != nil {
		return "", fmt.Errorf("artifacts: put claim protocol %q: %w", s.Location(key), err)
	}
	etag, err := s.blobs.put(ctx, key, body, cond)
	if err != nil {
		return "", fmt.Errorf("artifacts: put claim protocol %q: %w", s.Location(key), err)
	}
	return etag, nil
}

// namedIdentity is one digest component's label and value.
type namedIdentity struct {
	label string
	value string
}

func checkIdentityComponents(what string, components ...namedIdentity) error {
	for _, c := range components {
		if c.value == "" {
			return fmt.Errorf("artifacts: %s: %s is empty", what, c.label)
		}
	}
	return nil
}

func hashClaimIdentity(parts ...string) string {
	h := sha256.New()
	for i, part := range parts {
		if i > 0 {
			h.Write([]byte(claimIdentitySeparator))
		}
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func validClaimHeadKey(key string) bool {
	rest, ok := strings.CutPrefix(key, ClaimHeadPathPrefix()+"/")
	if !ok {
		return false
	}
	digest, ok := strings.CutSuffix(rest, ".json")
	return ok && lowerHex64(digest)
}

func validClaimProtocolKey(key string) bool {
	rest, ok := strings.CutPrefix(key, IdempotencyPrefix+"/")
	if !ok {
		return false
	}
	parts := strings.Split(rest, "/")
	return len(parts) == 2 && lowerHex64(parts[0]) && parts[1] == claimProtocolName
}

func wrapClaimGetError(kind, location string, err, unreadable error) error {
	if errors.Is(err, ErrAccessUnreadable) {
		return fmt.Errorf("artifacts: get %s %q: %w: %w", kind, location, unreadable, err)
	}
	return fmt.Errorf("artifacts: get %s %q: %w", kind, location, err)
}

func validClaimSlotName(slot string) bool {
	if slot == ClaimSlotShared {
		return true
	}
	rest, ok := strings.CutPrefix(slot, ClaimSlotOwnerPrefix)
	return ok && lowerHex64(rest)
}

// validateField checks one bounded text field. valid reports whether the
// field's text is acceptable; required refuses the empty string.
func validateField(where, field, value string, maxBytes int, required bool, valid func(string) bool) error {
	if value == "" {
		if required {
			return fmt.Errorf("%s: %s is required", where, field)
		}
		return nil
	}
	if len(value) > maxBytes {
		return fmt.Errorf("%s: %s is %d bytes, over its %d-byte bound", where, field, len(value), maxBytes)
	}
	if !valid(value) {
		return fmt.Errorf("%s: %s is not text this schema accepts", where, field)
	}
	return nil
}

// plainClaimText reports whether s is valid UTF-8 in the subset JSON encodes
// byte-for-byte: no control characters, quote, backslash, HTML-escaped
// characters, or line/paragraph separators. Bounding its byte length
// therefore bounds its encoded length exactly.
func plainClaimText(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		switch {
		case r < 0x20, r == 0x7f, r == '"', r == '\\', r == '<', r == '>', r == '&', r == '\u2028', r == '\u2029':
			return false
		}
	}
	return true
}

// checkClaimJSONDepth rejects JSON nested deeper than maxDepth before the
// decoder recurses. It counts braces and brackets outside strings.
func checkClaimJSONDepth(body []byte, maxDepth int) error {
	depth := 0
	inString := false
	escaped := false
	for _, b := range body {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch b {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > maxDepth {
				return fmt.Errorf("JSON nesting is deeper than %d levels", maxDepth)
			}
		case '}', ']':
			depth--
		}
	}
	return nil
}

func claimTimeUTC(t time.Time) time.Time { return t.Round(0).UTC() }

func claimTimePtrUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := claimTimeUTC(*t)
	return &u
}
