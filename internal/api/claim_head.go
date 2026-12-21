package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	enumspb "go.temporal.io/api/enums/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// Machine-readable refusal codes of the claim-head protocol
// (docs/REASONS.md). They are the strings a client sees; no refusal names a
// cluster or store address, and held/retired answers carry no free-by instant.
const (
	reasonClaimProtocolUnavailable  = "CLAIM_PROTOCOL_UNAVAILABLE"
	reasonIdempotencyKeyRetired     = "IDEMPOTENCY_KEY_RETIRED"
	reasonIdempotencyKeyHeld        = "IDEMPOTENCY_KEY_HELD"
	reasonIdempotencyStartPending   = "IDEMPOTENCY_START_PENDING"
	reasonIdempotencyHeadUnreadable = "IDEMPOTENCY_HEAD_UNREADABLE"
)

// errClaimHeadRetry is an internal signal that a claim-head CAS lost or the
// head changed while a decision was being prepared: the caller re-reads and
// re-evaluates. It never escapes to a client.
var errClaimHeadRetry = errors.New("claim head changed; re-evaluate")

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (s *Service) claimNow() time.Time {
	if s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) claimLog() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

func (s *Service) noteHeadCAS(ctx context.Context, result string) {
	if s.claimMetrics.HeadCAS != nil {
		s.claimMetrics.HeadCAS(ctx, result)
	}
}

func (s *Service) notePoisonedSlot(ctx context.Context, cause string) {
	if s.claimMetrics.PoisonedSlot != nil {
		s.claimMetrics.PoisonedSlot(ctx, cause)
	}
}

func (s *Service) noteRetiredHead(ctx context.Context, cause string) {
	if s.claimMetrics.RetiredHead != nil {
		s.claimMetrics.RetiredHead(ctx, cause)
	}
}

func (s *Service) noteStartPending(ctx context.Context, outcome string) {
	if outcome == "" {
		outcome = "unknown"
	}
	if s.claimMetrics.StartPending != nil {
		s.claimMetrics.StartPending(ctx, outcome)
	}
}

func (s *Service) noteHeadCreated(ctx context.Context, head *artifacts.ClaimHead) {
	if s.claimMetrics.HeadCreated == nil {
		return
	}
	size := 0
	if body, err := artifacts.EncodeClaimHead(head); err == nil {
		size = len(body)
	}
	s.claimMetrics.HeadCreated(ctx, size)
}

// claimProtocolUnavailable refuses a keyed entry before any candidate,
// head read or run id: the deployment/Temporal-namespace/namespace-incarnation
// identity could not be resolved or minted, the capability guard cannot
// confirm every engine advertises the protocol, or the protocol record is not
// active with no routing reservation.
func (s *Service) claimProtocolUnavailable(subject string, cause error) error {
	if cause == nil {
		cause = errors.New("not available")
	}
	text := reasonClaimProtocolUnavailable + ": keyed submissions are not available: " + subject
	return redacted(connect.CodeUnavailable, text,
		"wait until every engine advertises "+engine.CapabilityIdempotencyHead+
			", the claim-head-1 claim protocol record is active with no routing reservation, and the identity can be read",
		cause)
}

// checkKeyedEntryGate runs every pre-head keyed check, in order: the dedicated
// head-scope check when task identity is on, the fleet capability guard, and
// the protocol activation record. It must run before any head read, peek,
// candidate preparation, run id or admission. The identity-off one-time
// notice is emitted by checkHeadStoreScoped.
func (s *Service) checkKeyedEntryGate(ctx context.Context) error {
	if err := s.checkHeadStoreScoped(ctx); err != nil {
		return err
	}
	if err := s.checkHeadCapability(ctx); err != nil {
		return err
	}
	return s.checkClaimProtocolActive(ctx)
}

// checkHeadStoreScoped is the dedicated keyed claim-head scope check
// (design.md §2.1, §7; D4). When task identity is on, every live Orker's
// storage credential must be reported scoped for the idempotency-head probe
// version; an Orker that did not answer, has no/unknown/unscoped report, or
// has a scoped report without the head probe version is unconfirmed and
// refuses keyed submissions with IDENTITY_STORE_UNSCOPED, regardless of
// identity.unscoped_orkers: report (which affects only task-identity run
// checks). When task identity is off, keyed submissions proceed and one
// notice logs ork.idempotency.head_unscoped.
func (s *Service) checkHeadStoreScoped(ctx context.Context) error {
	if s.issuer == nil {
		s.headUnscopedOnce.Do(func() {
			s.claimLog().Warn("ork.idempotency.head_unscoped: the idempotency claim head is not a security boundary in this single-trust-domain deployment")
			if s.claimMetrics.HeadUnscoped != nil {
				s.claimMetrics.HeadUnscoped(ctx)
			}
		})
		return nil
	}
	if s.fleet == nil {
		return connect.NewError(connect.CodeFailedPrecondition, refused(refusalWait, waitPool, fmt.Errorf(
			"%s: keyed submissions are refused because this engine reads no Orker inventory and cannot confirm every Orker's storage credential is scoped for the idempotency claim head", reasonStoreUnscoped)))
	}
	fleet, err := engine.ReadFleet(ctx, s.fleet)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
			"%s: the Orker inventory could not be read to confirm the idempotency claim head is scoped: %w", reasonStoreUnscoped, err)))
	}
	unconfirmed := engine.UnconfirmedHeadScoped(fleet)
	if len(unconfirmed) == 0 {
		return nil
	}
	names := make([]string, 0, len(unconfirmed))
	for _, u := range unconfirmed {
		names = append(names, u.OrkerID+" ("+u.Verdict+")")
	}
	return connect.NewError(connect.CodeFailedPrecondition, refused(refusalWait, waitPool, fmt.Errorf(
		"%s: keyed submissions are refused while an Orker's storage credential is not confirmed scoped for the idempotency claim head: %s "+
			"(docs/DEPLOY.md, \"An Orker's own storage credential\"; identity.unscoped_orkers: report does not waive this check)",
		reasonStoreUnscoped, joinComma(names))))
}

func joinComma(values []string) string {
	out := ""
	for i, v := range values {
		if i > 0 {
			out += ", "
		}
		out += v
	}
	return out
}

// engineHeadCapabilityChecker is the keyed capability guard's seam: the
// production engine.TemporalReleaseCluster implements MissingEngineCapability
// (internal/engine/capabilities.go). It is checked for every live engine on
// both the workflow channel and the engines' presence channel, fail-closed.
type engineHeadCapabilityChecker interface {
	MissingEngineCapability(ctx context.Context, capability string) ([]string, error)
}

func (s *Service) checkHeadCapability(ctx context.Context) error {
	checker, ok := s.capabilities.(engineHeadCapabilityChecker)
	if !ok || checker == nil {
		return s.claimProtocolUnavailable("this engine cannot confirm every live engine advertises "+engine.CapabilityIdempotencyHead,
			errors.New("no engine capability guard is wired"))
	}
	missing, err := checker.MissingEngineCapability(ctx, engine.CapabilityIdempotencyHead)
	if err != nil {
		s.claimLog().Warn("the keyed claim-head capability guard could not read the engine pollers", "error", err)
		return s.claimProtocolUnavailable("the engine poller list could not be read to confirm every engine advertises "+engine.CapabilityIdempotencyHead, err)
	}
	if len(missing) > 0 {
		s.claimLog().Warn("keyed submissions are refused while a live engine lacks the claim-head capability",
			"capability", engine.CapabilityIdempotencyHead, "missing", len(missing))
		return s.claimProtocolUnavailable(
			fmt.Sprintf("%d live engine process(es) do not advertise %s; wait until every engine is upgraded", len(missing), engine.CapabilityIdempotencyHead),
			errors.New("a live engine lacks the capability"))
	}
	return nil
}

// checkClaimProtocolActive reads the deployment's claim protocol record fresh
// (it is never cached) and permits keyed work only when the record exists,
// uses format_version 1 and the claim-head-1 protocol, is active and carries
// no routing reservation. Any absence, other state, pending reservation,
// unreadable record or store error refuses CLAIM_PROTOCOL_UNAVAILABLE before
// any head read, peek or candidate.
func (s *Service) checkClaimProtocolActive(ctx context.Context) error {
	key, err := artifacts.ClaimProtocolKey(s.claimDeployment, s.claimTemporalNamespace)
	if err != nil {
		return s.claimProtocolUnavailable("the deployment or Temporal namespace identity could not be resolved", err)
	}
	if s.claimHeads == nil {
		return s.claimProtocolUnavailable("no claim protocol store is configured", errors.New("nil claim head store"))
	}
	p, _, err := s.claimHeads.GetProtocol(ctx, key)
	switch {
	case errors.Is(err, artifacts.ErrNotFound):
		return s.claimProtocolUnavailable("the claim protocol record does not exist yet", err)
	case errors.Is(err, artifacts.ErrClaimProtocolUnreadable), errors.Is(err, artifacts.ErrClaimProtocolInvalid):
		return s.claimProtocolUnavailable("the claim protocol record is unreadable", err)
	case err != nil:
		return s.claimProtocolUnavailable("the claim protocol record could not be read", err)
	}
	if p == nil || p.FormatVersion != artifacts.ClaimProtocolFormatVersion ||
		p.MinProtocol != artifacts.ClaimProtocolMin || p.State != artifacts.ClaimProtocolStateActive {
		return s.claimProtocolUnavailable("the claim protocol record is not active", errors.New("protocol not active"))
	}
	if p.RoutingReservation != nil {
		return s.claimProtocolUnavailable("a routing reservation is pending", errors.New("routing reservation pending"))
	}
	return nil
}

// Head read/write errors. A corrupt, oversized or invalid head is never
// overwritten or read as "no head" (IDEMPOTENCY_HEAD_UNREADABLE); other store
// errors fail closed STORE_REFUSED (design.md §8). The raw error is logged by
// redacted and never placed in the reply.

func (s *Service) claimHeadUnreadable(key string, err error) error {
	return redacted(connect.CodeInternal,
		fmt.Sprintf("%s: idempotency key %q could not be read", reasonIdempotencyHeadUnreadable, key),
		"do not edit the claim head record; use another key and check object storage", err)
}

func (s *Service) storeRefused(key, what string, err error) error {
	return redacted(connect.CodeInternal,
		fmt.Sprintf("%s: idempotency key %q could not be %s", codeStoreRefused, key, what),
		"submit again under the same key after object storage recovers", err)
}

func (s *Service) clusterRefused(key, what string, err error) error {
	return redacted(connect.CodeInternal,
		fmt.Sprintf("%s: idempotency key %q: the claim %s was refused", codeClusterRefused, key, what),
		"submit again under the same key after the cluster is readable", err)
}

func (s *Service) claimLifeUnreadable(key string, err error) error {
	return redacted(connect.CodeInternal,
		fmt.Sprintf("%s: idempotency key %q could not be read", engine.ClaimLifeUnreadableCode, key),
		"submit again under the same key", err)
}

// readClaimHeadRaw reads the head and etag; a missing head returns
// (nil, "", false, nil). Artifacts sentinels are preserved for the caller to
// classify (claim path: STORE_REFUSED/HEAD_UNREADABLE; peek: wait for
// outages).
func (s *Service) readClaimHeadRaw(ctx context.Context, key string) (*artifacts.ClaimHead, string, bool, error) {
	if s.claimHeads == nil {
		return nil, "", false, errors.New("no claim head store configured")
	}
	head, etag, err := s.claimHeads.GetHead(ctx, key)
	switch {
	case err == nil:
		return head, etag, true, nil
	case errors.Is(err, artifacts.ErrNotFound):
		return nil, "", false, nil
	default:
		return nil, "", false, err
	}
}

// claimHeadReadError maps a head read failure for the claim path: a corrupt
// or invalid head is IDEMPOTENCY_HEAD_UNREADABLE, every other failure
// STORE_REFUSED, both Internal and redacted.
func (s *Service) claimHeadReadError(key string, err error) error {
	if errors.Is(err, artifacts.ErrClaimHeadUnreadable) || errors.Is(err, artifacts.ErrClaimHeadInvalid) {
		return s.claimHeadUnreadable(key, err)
	}
	return s.storeRefused(key, "read", err)
}

func (s *Service) writeClaimHeadCAS(ctx context.Context, c claimCoords, head *artifacts.ClaimHead, exists bool, etag string) (string, bool, error) {
	if s.claimHeads == nil {
		return "", false, s.storeRefused(c.key, "written", errors.New("no claim head store configured"))
	}
	cond := artifacts.PutConditions{}
	if exists {
		cond.IfMatch = etag
	} else {
		cond.IfAbsent = true
	}
	newETag, err := s.claimHeads.PutHead(ctx, c.headKey, head, cond)
	switch {
	case err == nil:
		s.noteHeadCAS(ctx, "applied")
		if !exists {
			s.noteHeadCreated(ctx, head)
		}
		return newETag, true, nil
	case errors.Is(err, artifacts.ErrPreconditionFailed):
		s.noteHeadCAS(ctx, "conflict")
		return "", false, nil
	case errors.Is(err, artifacts.ErrClaimHeadUnreadable):
		s.noteHeadCAS(ctx, "failed")
		return "", false, s.claimHeadUnreadable(c.key, err)
	default:
		s.noteHeadCAS(ctx, "failed")
		return "", false, s.storeRefused(c.key, "written", err)
	}
}

// ownedKey returns the raw coordinate string used in the claim workflow's
// start input Key (operators read it in history): the owned coordinate for an
// owner slot, the shared coordinate otherwise.
func (c claimCoords) ownedKey() string {
	if c.owned != "" && c.enforce {
		return c.owned
	}
	if c.owned != "" && c.ownerSlot != "" {
		return c.owned
	}
	return c.shared
}

func validateClaimKey(key string) error {
	if key == "" {
		return nil
	}
	if !utf8.ValidString(key) {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("idempotency_key is not valid UTF-8"))
	}
	return nil
}

// Claim refusal helpers. Held/retired answers carry no timestamp or free-by
// instant (docs/REASONS.md, design.md §8).

func errKeyHeldByOwner() error {
	return connect.NewError(connect.CodeUnavailable, refused(refusalWait, waitOutage, errors.New(
		reasonIdempotencyKeyHeld+": this idempotency key is held by another caller's active claim; use another key or retry later")))
}

func errKeyHeldClaiming(key, phase string) error {
	return connect.NewError(connect.CodeUnavailable, refused(refusalWait, waitOutage, fmt.Errorf(
		"%s: idempotency key %q's claim is %s; submit again under the same key", reasonIdempotencyKeyHeld, key, phase)))
}

func errKeyStartPending(key, runID string) error {
	return connect.NewError(connect.CodeUnavailable, refused(refusalWait, waitOutage, fmt.Errorf(
		"%s: idempotency key %q names run %q, which has not started yet and has an unresolved start; submit again under the same key for the same run ID",
		reasonIdempotencyStartPending, key, runID)))
}

func errSlotTableFull(key string) error {
	return connect.NewError(connect.CodeUnavailable, refused(refusalWait, waitOutage, fmt.Errorf(
		"%s: idempotency key %q's slot table holds the maximum of %d slots; use another key or wait for owners to release one",
		reasonIdempotencyKeyHeld, key, artifacts.ClaimHeadMaxSlots)))
}

// retiredRefusal answers a retired head or poisoned slot with no matching
// existing run. A reset answer uses CLAIM_RESET (Internal) and never promises
// free-by; any other reason is IDEMPOTENCY_KEY_RETIRED (FailedPrecondition).
// Both tell the caller to use another key.
func retiredRefusal(key, reason string) error {
	if reason == "reset" {
		return connect.NewError(connect.CodeInternal, refused(refusalPause, engine.ClaimResetCode, fmt.Errorf(
			"%s: idempotency key %q's claim was reset by hand and the key is retired; use another key", engine.ClaimResetCode, key)))
	}
	return connect.NewError(connect.CodeFailedPrecondition, refused(refusalReject, reasonIdempotencyKeyRetired, fmt.Errorf(
		"%s: idempotency key %q is retired; use another key", reasonIdempotencyKeyRetired, key)))
}

func retiredReasonOf(slot *artifacts.ClaimSlot, headReason string) string {
	if slot != nil && slot.SlotState == artifacts.ClaimSlotStatePoisoned && slot.PoisonReason == "reset" {
		return "reset"
	}
	if headReason == "reset" {
		return "reset"
	}
	if slot != nil && slot.SlotState == artifacts.ClaimSlotStatePoisoned && slot.PoisonReason != "" {
		return slot.PoisonReason
	}
	if headReason != "" {
		return headReason
	}
	return "retired"
}

func newClaimToken() (string, error) {
	var raw [24]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("mint a claim attempt token: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func claimIdentityOf(run *orkstackv1.Run, origin *orkstackv1.RunOrigin) artifacts.ClaimIdentity {
	id := artifacts.ClaimIdentity{
		OrkflowName:    run.GetOrkflowName(),
		OrkflowVersion: run.GetOrkflowVersion(),
		OriginKind:     artifacts.OriginWord(origin.GetKind()),
		OriginID:       origin.GetId(),
	}
	if ts := run.GetCreatedAt(); ts != nil && ts.IsValid() {
		at := ts.AsTime().UTC()
		id.CreatedAt = &at
	}
	return id
}

func claimSlotNameFor(c claimCoords, createSlot string) string {
	if createSlot != "" {
		return createSlot
	}
	if c.enforce {
		return c.ownerSlot
	}
	return artifacts.ClaimSlotShared
}

// claimSlotFor and this helper live in claim_key.go / claim_head.go: the
// selected slot's Temporal execution is inspected with the exact workflow id
// and execution stored in the head slot.

type slotObsKind int

const (
	obsActive slotObsKind = iota
	obsUnattached
	obsSealing
	obsLegacyRunning
	obsRebindPending
	obsAbnormal
	obsCompletedLingering
)

type slotObservation struct {
	kind   slotObsKind
	desc   engine.ClaimDescription
	life   engine.ClaimLife
	reason string
	reset  bool
}

func claimStatusReason(status enumspb.WorkflowExecutionStatus) string {
	switch status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		return "terminated"
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		return "canceled"
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return "timeout"
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		return "failed"
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return "completed"
	case enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		return "continued_as_new"
	default:
		return "missing"
	}
}

func claimLifePastTTL(life engine.ClaimLife, now time.Time) bool {
	if life.TTL <= 0 || life.AttachedAt == nil || life.AttachedAt.IsZero() {
		return false
	}
	return !now.Before(life.AttachedAt.Add(life.TTL))
}

// observeClaimSlot inspects a head slot's recorded claim execution: first its
// latest execution (reset / latest-RunID guard), then the exact execution's
// status and life. allowAttach enables the unattached retry's Attach handshake
// before the attachment deadline; the peek is read-only and passes false.
//
// It never mutates the head. An abnormal execution is reported as obsAbnormal
// with the poison reason (and reset flag); the caller CASes poison/retire
// before refusing or answering.
func (s *Service) observeClaimSlot(ctx context.Context, c claimCoords, slot *artifacts.ClaimSlot, allowAttach bool) (slotObservation, error) {
	if slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" {
		return slotObservation{kind: obsAbnormal, reason: "missing"}, nil
	}
	latest, err := s.idempotency.DescribeClaimHead(ctx, slot.ClaimWorkflowID, "")
	switch {
	case errors.Is(err, engine.ErrClaimNotFound):
		return slotObservation{kind: obsAbnormal, reason: "missing"}, nil
	case errors.Is(err, engine.ErrClaimReset):
		return slotObservation{kind: obsAbnormal, reason: "reset", reset: true}, nil
	case err != nil:
		return slotObservation{}, s.clusterRefused(c.key, "latest execution describe", err)
	}
	if latest.Execution == "" {
		return slotObservation{kind: obsAbnormal, reason: "missing"}, nil
	}
	if latest.Reset {
		return slotObservation{kind: obsAbnormal, reason: "reset", reset: true}, nil
	}
	if latest.Execution != slot.ClaimExecution {
		return slotObservation{kind: obsAbnormal, reason: "latest_mismatch"}, nil
	}
	desc, err := s.idempotency.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	switch {
	case errors.Is(err, engine.ErrClaimNotFound):
		return slotObservation{kind: obsAbnormal, reason: "missing"}, nil
	case errors.Is(err, engine.ErrClaimReset):
		return slotObservation{kind: obsAbnormal, reason: "reset", reset: true}, nil
	case err != nil:
		return slotObservation{}, s.clusterRefused(c.key, "execution describe", err)
	}
	if desc.Execution == "" || desc.Execution != slot.ClaimExecution {
		return slotObservation{kind: obsAbnormal, reason: "latest_mismatch"}, nil
	}
	if desc.Reset {
		return slotObservation{kind: obsAbnormal, reason: "reset", reset: true}, nil
	}
	if slot.Legacy {
		if desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return slotObservation{kind: obsLegacyRunning, desc: desc}, nil
		}
		reason := claimStatusReason(desc.Status)
		return slotObservation{kind: obsAbnormal, desc: desc, reason: reason}, nil
	}
	switch desc.Status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return slotObservation{kind: obsCompletedLingering, desc: desc, reason: "completed_slot_lingering"}, nil
	default:
		return slotObservation{kind: obsAbnormal, desc: desc, reason: claimStatusReason(desc.Status)}, nil
	}
	life, err := s.idempotency.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	switch {
	case err == nil:
	case errors.Is(err, engine.ErrClaimReset):
		return slotObservation{kind: obsAbnormal, desc: desc, reason: "reset", reset: true}, nil
	case errors.Is(err, engine.ErrClaimLifeUnreadable):
		return slotObservation{}, s.claimLifeUnreadable(c.key, err)
	case errors.Is(err, engine.ErrClaimEnded), errors.Is(err, engine.ErrClaimNotFound):
		return slotObservation{kind: obsAbnormal, desc: desc, reason: "missing"}, nil
	default:
		return slotObservation{}, s.claimLifeUnreadable(c.key, err)
	}
	if life.Reset {
		return slotObservation{kind: obsAbnormal, desc: desc, life: life, reason: "reset", reset: true}, nil
	}
	if !life.Attached {
		deadline := desc.StartTime.Add(engine.ClaimAttachDeadline)
		inTime := desc.StartTime.IsZero() || s.claimNow().Before(deadline)
		if !inTime {
			return slotObservation{kind: obsAbnormal, desc: desc, life: life, reason: "unattached"}, nil
		}
		if !allowAttach {
			return slotObservation{kind: obsUnattached, desc: desc, life: life}, nil
		}
		attachErr := s.idempotency.AttachClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution, slot.Token)
		if attachErr != nil {
			// Re-inspect once: the execution may have attached concurrently or
			// exited; a still-running unattached execution fails closed.
			desc2, derr := s.idempotency.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
			switch {
			case errors.Is(derr, engine.ErrClaimNotFound):
				return slotObservation{kind: obsAbnormal, reason: "missing"}, nil
			case errors.Is(derr, engine.ErrClaimReset):
				return slotObservation{kind: obsAbnormal, reason: "reset", reset: true}, nil
			case derr != nil:
				return slotObservation{}, s.clusterRefused(c.key, "attach re-inspection", derr)
			}
			if desc2.Reset || (desc2.Execution != "" && desc2.Execution != slot.ClaimExecution) {
				return slotObservation{kind: obsAbnormal, reason: "reset", reset: true}, nil
			}
			if desc2.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return slotObservation{kind: obsAbnormal, desc: desc2, reason: claimStatusReason(desc2.Status)}, nil
			}
			life2, lerr := s.idempotency.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
			if lerr != nil {
				return slotObservation{}, s.claimLifeUnreadable(c.key, lerr)
			}
			if !life2.Attached {
				if desc.StartTime.IsZero() || !s.claimNow().Before(deadline) {
					return slotObservation{kind: obsAbnormal, desc: desc2, life: life2, reason: "unattached"}, nil
				}
				return slotObservation{}, s.clusterRefused(c.key, "attach", attachErr)
			}
			desc, life = desc2, life2
		} else {
			life2, lerr := s.idempotency.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
			if lerr != nil {
				return slotObservation{}, s.claimLifeUnreadable(c.key, lerr)
			}
			if !life2.Attached {
				return slotObservation{}, s.clusterRefused(c.key, "attach", errors.New("attach did not take"))
			}
			life = life2
		}
	}
	now := s.claimNow()
	if life.Sealing || claimLifePastTTL(life, now) {
		return slotObservation{kind: obsSealing, desc: desc, life: life}, nil
	}
	if slot.BindingState == artifacts.ClaimBindingRebindPending {
		return slotObservation{kind: obsRebindPending, desc: desc, life: life}, nil
	}
	return slotObservation{kind: obsActive, desc: desc, life: life}, nil
}

// prepareHeadWrite returns a normalized mutable copy of the head for a CAS
// write; a nil head (absent) becomes the empty active document.
func prepareHeadWrite(head *artifacts.ClaimHead) *artifacts.ClaimHead {
	if head == nil {
		return &artifacts.ClaimHead{
			FormatVersion: artifacts.ClaimHeadFormatVersion,
			State:         artifacts.ClaimHeadStateActive,
			Slots:         []artifacts.ClaimSlot{},
		}
	}
	return artifacts.NormalizeClaimHead(head)
}

// poisonSlotCAS poisons slotName preserving all metadata. A poisoned shared
// slot retires the whole raw key (state=retired with the poison reason); an
// owner slot retires only its coordinate. On a lost CAS applied is false and
// the caller re-reads and re-evaluates. A slot already poisoned is returned
// unchanged without a write.
func (s *Service) poisonSlotCAS(ctx context.Context, c claimCoords, head *artifacts.ClaimHead, etag string, exists bool,
	slotName, reason string) (*artifacts.ClaimHead, bool, error) {
	next := prepareHeadWrite(head)
	slot := next.Slot(slotName)
	if slot == nil {
		return nil, false, nil
	}
	if slot.SlotState == artifacts.ClaimSlotStatePoisoned {
		if slot.Slot == artifacts.ClaimSlotShared && next.State != artifacts.ClaimHeadStateRetired {
			if err := s.retireHeadCAS(ctx, c, next, etag, exists, slot.PoisonReason); err != nil {
				return nil, false, err
			}
			return next, true, nil
		}
		return next, true, nil
	}
	now := s.claimNow()
	slot.SlotState = artifacts.ClaimSlotStatePoisoned
	slot.PoisonReason = reason
	slot.PoisonedAt = &now
	if slot.Slot == artifacts.ClaimSlotShared {
		next.State = artifacts.ClaimHeadStateRetired
		if next.RetiredReason == "" {
			next.RetiredReason = reason
		}
	}
	_, applied, err := s.writeClaimHeadCAS(ctx, c, next, exists, etag)
	if err != nil || !applied {
		return nil, applied, err
	}
	s.notePoisonedSlot(ctx, reason)
	if slot.Slot == artifacts.ClaimSlotShared && next.State == artifacts.ClaimHeadStateRetired {
		s.noteRetiredHead(ctx, next.RetiredReason)
	}
	return next, true, nil
}

// retireHeadCAS sets a head retired for a poisoned shared slot or raw
// retirement without changing any slot metadata.
func (s *Service) retireHeadCAS(ctx context.Context, c claimCoords, head *artifacts.ClaimHead, etag string, exists bool, reason string) error {
	next := prepareHeadWrite(head)
	if next.State == artifacts.ClaimHeadStateRetired {
		return nil
	}
	next.State = artifacts.ClaimHeadStateRetired
	if next.RetiredReason == "" {
		next.RetiredReason = reason
	}
	_, applied, err := s.writeClaimHeadCAS(ctx, c, next, exists, etag)
	if err != nil {
		return err
	}
	if !applied {
		return errClaimHeadRetry
	}
	s.noteRetiredHead(ctx, next.RetiredReason)
	return nil
}

// claimAnswerCtx carries what answering a claimed key needs.
type claimAnswerCtx struct {
	key         string
	namespace   string
	msg         *orkstackv1.SubmitRunRequest
	origin      *orkstackv1.RunOrigin
	binding     engine.Binding
	fingerprint string
}

func answerCtxOf(sub submission) claimAnswerCtx {
	return claimAnswerCtx{
		key:         sub.key,
		namespace:   sub.namespace,
		msg:         sub.msg,
		origin:      sub.origin,
		binding:     sub.binding,
		fingerprint: sub.plan.IdempotencyFingerprint,
	}
}

type slotMatchKind int

const (
	slotMatchNone slotMatchKind = iota
	slotMatchExact
	slotMatchRunAgain
)

type slotMatchInfo struct {
	kind            slotMatchKind
	versionMismatch bool
}

// matchSlot compares a submission with a head slot's fingerprint and, for a
// key-only run-again request, with the slot's small identity metadata (D4
// rules). A shared slot's authorization is checked separately before any
// comparison. When the request names no Orkflow for a run-again retry, the
// caller must be allowed to read the slot's Orkflow.
func (s *Service) matchSlot(ctx context.Context, a claimAnswerCtx, slot *artifacts.ClaimSlot) (slotMatchInfo, error) {
	if slot.Fingerprint != "" && slot.Fingerprint == a.fingerprint {
		return slotMatchInfo{kind: slotMatchExact}, nil
	}
	// A legacy slot migrated with a v0.3.0 binding carries no fingerprint:
	// its exact-shape retry is answered as v0.3.0 answered it, never started.
	if slot.Fingerprint == "" && slot.Legacy && !runAgainShape(a.msg) {
		return slotMatchInfo{kind: slotMatchExact}, nil
	}
	if a.msg == nil || slot.Fingerprint == "" || !runAgainShape(a.msg) {
		return slotMatchInfo{kind: slotMatchNone}, nil
	}
	reqSource := a.msg.GetSourceRunId()
	if slot.Identity.OriginKind != artifacts.OriginWord(orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_RUN_AGAIN) ||
		slot.Identity.OriginID != reqSource {
		return slotMatchInfo{kind: slotMatchNone}, nil
	}
	reqName := a.msg.GetOrkflowName()
	if reqName != "" && reqName != slot.Identity.OrkflowName {
		return slotMatchInfo{kind: slotMatchNone}, nil
	}
	if reqName == "" {
		if err := s.requireRunReadOnOrkflow(ctx, a.namespace, slot.Identity.OrkflowName, a.key); err != nil {
			return slotMatchInfo{}, err
		}
	}
	// A key-only run-again (no input) is the same submission as the run the
	// key names only after its source run no longer holds its input (or is
	// gone); while the source still holds its input, the no-input request is
	// another submission and must not be answered with the key's run.
	if runAgainShape(a.msg) {
		allowed, err := s.keyOnlyRunAgainSourceAllows(ctx, a)
		if err != nil {
			return slotMatchInfo{}, err
		}
		if !allowed {
			return slotMatchInfo{kind: slotMatchNone}, nil
		}
	}
	info := slotMatchInfo{kind: slotMatchRunAgain}
	if reqVersion := a.msg.GetOrkflowVersion(); reqVersion != "" && reqVersion != slot.Identity.OrkflowVersion {
		info.versionMismatch = true
	}
	return info, nil
}

// keyOnlyRunAgainSourceAllows reports whether a key-only run-again request
// may match a slot: its source run is gone or its input was dropped. A source
// that still holds its input makes it a different submission; an unreadable
// source fails closed.
func (s *Service) keyOnlyRunAgainSourceAllows(ctx context.Context, a claimAnswerCtx) (bool, error) {
	facts, err := s.runFactsIn(ctx, a.msg.GetSourceRunId(), a.namespace)
	if err != nil {
		if errors.Is(err, ErrRunNotInNamespace) {
			return true, nil
		}
		answer, transient := s.keyReadFailure(ctx, "source", a.key, err)
		if answer != nil {
			return false, answer
		}
		return false, transient
	}
	return facts.InputDropped, nil
}

func slotVersionMismatch(key string, slot *artifacts.ClaimSlot) error {
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"idempotency key %q names run %q of version %q; repeat that version under the same key",
		key, slot.RunID, slot.Identity.OrkflowVersion))
}

// readSlotRun reads a slot's run id from the cluster first and then the
// archive under the slot's own fingerprint, so a run something else started
// under that id reads idForeign and is never answered.
func (s *Service) readSlotRun(ctx context.Context, binding engine.Binding, slot *artifacts.ClaimSlot, allowStarts bool) (idRead, string, error) {
	return s.readRunIDStaged(ctx, binding, slot.RunID, slot.Fingerprint, allowStarts)
}

// claimSnapshotFallback queries the active claim execution's binding for the
// pending snapshot a not-yet-readable started run can be answered with. A
// retired/poisoned slot has no snapshot (nil); a failed query or decode only
// loses the fallback (the live run read still answers).
func (s *Service) claimSnapshotFallback(ctx context.Context, c claimCoords, key string, slot *artifacts.ClaimSlot) *orkstackv1.Run {
	if slot == nil || slot.SlotState != artifacts.ClaimSlotStateActive || slot.Legacy {
		return nil
	}
	binding, err := s.idempotency.QueryClaimBinding(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	if err != nil {
		s.claimLog().Debug("claim binding snapshot was not readable for a pending answer", "key", key, "error", err)
		return nil
	}
	run, err := claimedSnapshot(binding)
	if err != nil {
		s.claimLog().Debug("claim binding snapshot did not decode for a pending answer", "key", key, "error", err)
		return nil
	}
	return run
}

// answerSlotRead answers a matching slot's existing run when one exists: live
// (with the active claim's snapshot fallback when allowed) or archived. It
// returns answered=false when the cluster and archive hold no run under the
// slot's id or the id is foreign. A D4 version mismatch on an existing run is
// refused with guidance. Callers apply slot authorization before calling.
func (s *Service) answerSlotRead(ctx context.Context, a claimAnswerCtx, coords claimCoords, slot *artifacts.ClaimSlot, match slotMatchInfo,
	allowStarts bool, fallbackActive bool) (*connect.Response[orkstackv1.SubmitRunResponse], bool, error) {
	read, _, err := s.readSlotRun(ctx, a.binding, slot, allowStarts)
	if err != nil {
		return nil, false, err
	}
	if read.state != idOwn && read.state != idArchived {
		return nil, false, nil
	}
	if match.kind == slotMatchRunAgain && match.versionMismatch {
		return nil, true, slotVersionMismatch(a.key, slot)
	}
	if read.state == idArchived {
		return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), true, nil
	}
	var fallback *orkstackv1.Run
	if fallbackActive {
		fallback = s.claimSnapshotFallback(ctx, coords, a.key, slot)
	}
	resp, err := s.answerKeyedRun(ctx, a.key, slot.RunID, fallback)
	return resp, true, err
}

// answerRetiredOrRefuse answers a matching retired/poisoned slot with its
// existing run when the cluster or archive holds one; otherwise it refuses
// IDEMPOTENCY_KEY_RETIRED (or CLAIM_RESET). Shared slot authorization must
// already have been checked by the caller.
func (s *Service) answerRetiredOrRefuse(ctx context.Context, a claimAnswerCtx, slot *artifacts.ClaimSlot, reason string) (*connect.Response[orkstackv1.SubmitRunResponse], error) {
	match, err := s.matchSlot(ctx, a, slot)
	if err != nil {
		return nil, err
	}
	if match.kind == slotMatchNone {
		return nil, retiredRefusal(a.key, retiredReasonOf(slot, reason))
	}
	read, _, err := s.readSlotRun(ctx, a.binding, slot, false)
	if err != nil {
		return nil, unavailableRead(a.key, slot.RunID, err)
	}
	if read.state != idOwn && read.state != idArchived {
		return nil, retiredRefusal(a.key, retiredReasonOf(slot, reason))
	}
	if match.kind == slotMatchRunAgain && match.versionMismatch {
		return nil, slotVersionMismatch(a.key, slot)
	}
	if read.state == idArchived {
		return connect.NewResponse(&orkstackv1.SubmitRunResponse{Run: read.archived}), nil
	}
	resp, err := s.answerKeyedRun(ctx, a.key, slot.RunID, nil)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// confirmSlotStarted records a started run on an active attached claim
// execution, best-effort: a failed confirmation never fails the answer, and
// the claim will expire normally or be confirmed by a later retry.
func (s *Service) confirmSlotStarted(ctx context.Context, slot *artifacts.ClaimSlot, key string) {
	if slot == nil || slot.Legacy || slot.SlotState != artifacts.ClaimSlotStateActive {
		return
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.idempotency.ConfirmClaimStarted(work, slot.ClaimWorkflowID, slot.ClaimExecution, slot.RunID); err != nil {
		s.claimLog().Debug("idempotency claim started confirmation did not answer; the claim will be confirmed later",
			"key", key, "error", err)
	}
}

// refuseSlotStart removes one definite refused attempt token, best-effort.
func (s *Service) refuseSlotStart(ctx context.Context, slot *artifacts.ClaimSlot, attemptToken, key string) {
	if slot == nil || attemptToken == "" {
		return
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.idempotency.RefuseClaimStart(work, slot.ClaimWorkflowID, slot.ClaimExecution, slot.RunID, attemptToken); err != nil {
		s.claimLog().Debug("a refused start token could not be withdrawn; it will expire with its claim",
			"key", key, "error", err)
	}
}

// abandonClaimHead best-effort abandons an unattached claim execution whose
// head slot was never written (CAS loss, caller error). Ignoring an error is
// safe: the orphan exits at its bounded attachment deadline and holds no
// slot.
func (s *Service) abandonClaimHead(workflowID, execution string) {
	if workflowID == "" || execution == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.idempotency.AbandonClaimHead(ctx, workflowID, execution); err != nil {
		s.claimLog().Debug("an unattached claim execution could not be abandoned; it exits at its attachment deadline",
			"workflow_id", workflowID, "execution", execution, "error", err)
	}
}

// RefreshStaleClaimSlots performs one read-only sweep of every claim head and
// records the count of active or legacy slots whose latest Temporal execution
// is a latest-RunID mismatch, reset, missing, abnormal or a running legacy
// slot. It never writes, CASes, poisons, attaches or deletes a head. A store
// or cluster read failure returns without changing the gauge.
func (s *Service) RefreshStaleClaimSlots(ctx context.Context) (int, error) {
	if s.claimHeads == nil {
		return 0, errors.New("claim head store is not configured")
	}
	if s.idempotency == nil {
		return 0, errors.New("claim idempotency seam is not configured")
	}
	keys, err := s.claimHeads.ListHeads(ctx)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		head, _, err := s.claimHeads.GetHead(ctx, key)
		if err != nil {
			return 0, err
		}
		for i := range head.Slots {
			slot := &head.Slots[i]
			if slot.SlotState != artifacts.ClaimSlotStateActive {
				continue
			}
			stale, err := s.claimSlotStale(ctx, slot)
			if err != nil {
				return 0, err
			}
			if stale {
				count++
			}
		}
	}
	if s.claimMetrics.StaleSlots != nil {
		s.claimMetrics.StaleSlots(ctx, int64(count))
	}
	return count, nil
}

// claimSlotStale reports whether an active slot's Temporal claim execution is
// stale without mutating anything.
func (s *Service) claimSlotStale(ctx context.Context, slot *artifacts.ClaimSlot) (bool, error) {
	if slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" {
		return true, nil
	}
	latest, err := s.idempotency.DescribeClaimHead(ctx, slot.ClaimWorkflowID, "")
	switch {
	case errors.Is(err, engine.ErrClaimNotFound), errors.Is(err, engine.ErrClaimReset):
		return true, nil
	case err != nil:
		return false, err
	}
	if latest.Execution == "" || latest.Reset || latest.Execution != slot.ClaimExecution {
		return true, nil
	}
	desc, err := s.idempotency.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	switch {
	case errors.Is(err, engine.ErrClaimNotFound), errors.Is(err, engine.ErrClaimReset):
		return true, nil
	case err != nil:
		return false, err
	}
	if desc.Execution != slot.ClaimExecution || desc.Reset {
		return true, nil
	}
	if slot.Legacy {
		// A legacy active slot is never joined or advanced by new claims:
		// running or abnormal, it is in the stale inventory.
		return true, nil
	}
	return desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil
}
