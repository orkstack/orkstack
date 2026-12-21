package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"

	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// Claim-head protocol activation and routing-reservation helpers
// (design.md §7; AGENTS.md §7.2). The protocol record is the permanent
// per-deployment/Temporal-namespace create/CAS record that gates keyed
// submissions and serializes routing changes with activation.

const (
	// ClaimProtocolCreateAttempts bounds one protocol-record CAS loop's
	// retries. Contention is with operators and other replicas changing the
	// same tiny record; a store outage or exhausted contention fails closed.
	ClaimProtocolCreateAttempts = 16

	// ClaimProtocolReservationOperationActivate is the reservation operation
	// activation records when it changes routing itself.
	ClaimProtocolReservationOperationActivate = artifacts.ClaimRoutingOpActivate
)

var (
	// ErrClaimProtocolNotReady reports a protocol record that is absent,
	// activating, or not active.
	ErrClaimProtocolNotReady = errors.New("engine: the claim protocol record is not active")
	// ErrClaimProtocolReservationPending reports a pending routing
	// reservation that blocks activation and keyed submissions.
	ErrClaimProtocolReservationPending = errors.New("engine: a routing reservation is pending")
	// ErrClaimProtocolUnreadable reports a protocol record that could not be
	// read or decoded.
	ErrClaimProtocolUnreadable = errors.New("engine: the claim protocol record is unreadable")
	// ErrClaimProtocolConflict reports a protocol CAS that lost to another
	// writer, or a token that no longer names the reservation.
	ErrClaimProtocolConflict = errors.New("engine: the claim protocol record changed")
	// ErrClaimProtocolPollersPending reports that no live engine poller is
	// visible yet, so fresh boot can retry briefly while workers register.
	ErrClaimProtocolPollersPending = errors.New("engine: no live engine poller is visible yet")
	// ErrClaimProtocolBaselineUnavailable reports a routing baseline the
	// cluster did not supply (neither a positive revision nor a conflict
	// token).
	ErrClaimProtocolBaselineUnavailable = errors.New("engine: the routing baseline is unavailable")
)

// ClaimProtocolStore reads and CASes one deployment+Temporal-namespace
// protocol record. It keeps no cache.
type ClaimProtocolStore struct {
	Heads             *artifacts.ClaimHeadStore
	DeploymentID      string
	TemporalNamespace string
	Now               func() time.Time
}

func (s *ClaimProtocolStore) clock() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// Key is metadata/idempotency/<sha256(deploymentID||0x1F||temporalNamespace)>/protocol.json.
func (s *ClaimProtocolStore) Key() (string, error) {
	return artifacts.ClaimProtocolKey(s.DeploymentID, s.TemporalNamespace)
}

// Get reads the protocol record fresh. A missing record returns
// (nil, "", false, nil); an unreadable or corrupt record wraps
// ErrClaimProtocolUnreadable; other store errors are returned wrapped.
func (s *ClaimProtocolStore) Get(ctx context.Context) (*artifacts.ClaimProtocol, string, bool, error) {
	if s.Heads == nil {
		return nil, "", false, fmt.Errorf("%w: no claim head store is configured", ErrClaimProtocolUnreadable)
	}
	key, err := s.Key()
	if err != nil {
		return nil, "", false, err
	}
	p, etag, err := s.Heads.GetProtocol(ctx, key)
	switch {
	case err == nil:
		return p, etag, true, nil
	case errors.Is(err, artifacts.ErrNotFound):
		return nil, "", false, nil
	case errors.Is(err, artifacts.ErrClaimProtocolUnreadable), errors.Is(err, artifacts.ErrClaimProtocolInvalid):
		return nil, "", false, fmt.Errorf("%w: %v", ErrClaimProtocolUnreadable, err)
	default:
		return nil, "", false, fmt.Errorf("read claim protocol record: %w", err)
	}
}

// Put writes p with the condition the caller read. It returns the new etag.
// A lost condition wraps ErrClaimProtocolConflict; an unreadable or invalid
// record wraps ErrClaimProtocolUnreadable.
func (s *ClaimProtocolStore) Put(ctx context.Context, p *artifacts.ClaimProtocol, exists bool, etag string) (string, error) {
	if s.Heads == nil {
		return "", fmt.Errorf("%w: no claim head store is configured", ErrClaimProtocolUnreadable)
	}
	key, err := s.Key()
	if err != nil {
		return "", err
	}
	cond := artifacts.PutConditions{}
	if exists {
		cond.IfMatch = etag
	} else {
		cond.IfAbsent = true
	}
	newETag, err := s.Heads.PutProtocol(ctx, key, p, cond)
	switch {
	case err == nil:
		return newETag, nil
	case errors.Is(err, artifacts.ErrPreconditionFailed):
		return "", ErrClaimProtocolConflict
	case errors.Is(err, artifacts.ErrClaimProtocolUnreadable), errors.Is(err, artifacts.ErrClaimProtocolInvalid):
		return "", fmt.Errorf("%w: %v", ErrClaimProtocolUnreadable, err)
	default:
		return "", fmt.Errorf("write claim protocol record: %w", err)
	}
}

// CheckActive checks that the record exists, is format_version 1 and
// min_protocol claim-head-1, is active and carries no routing reservation.
// Absent, pre_protocol, activating, pending reservation and read errors wrap
// ErrClaimProtocolNotReady (or the underlying read error).
func (s *ClaimProtocolStore) CheckActive(ctx context.Context) error {
	p, _, exists, err := s.Get(ctx)
	if err != nil {
		return err
	}
	if !exists || p == nil {
		return fmt.Errorf("%w: the claim protocol record does not exist", ErrClaimProtocolNotReady)
	}
	if p.FormatVersion != artifacts.ClaimProtocolFormatVersion || p.MinProtocol != artifacts.ClaimProtocolMin {
		return fmt.Errorf("%w: unsupported protocol record", ErrClaimProtocolNotReady)
	}
	if p.State != artifacts.ClaimProtocolStateActive {
		return fmt.Errorf("%w: state is %s", ErrClaimProtocolNotReady, p.State)
	}
	if p.RoutingReservation != nil {
		return fmt.Errorf("%w: %v", ErrClaimProtocolReservationPending, ErrClaimProtocolNotReady)
	}
	return nil
}

// RoutingFingerprint is the stable digest of one Routing's target shape (the
// current build, ramping build and ramp percent). It carries no raw key,
// principal or input.
func RoutingFingerprint(r Routing) string {
	h := sha256.New()
	h.Write([]byte(r.Current))
	h.Write([]byte{0x1f})
	h.Write([]byte(r.Ramping))
	h.Write([]byte{0x1f})
	h.Write([]byte(strconv.FormatFloat(float64(r.RampPercent), 'g', -1, 32)))
	return hex.EncodeToString(h.Sum(nil))
}

func newRoutingReservationToken() (string, error) {
	var raw [24]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("mint a routing reservation token: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

// AcquireRoutingReservation CASes a routing reservation into the protocol
// record, creating a pre_protocol record if absent. It captures the prior
// routing fingerprint/revision/conflict-token baseline from obs and the
// target fingerprint from target; the baseline must be Valid (a missing
// adapter baseline fails closed). check, when non-nil, is invoked against
// each freshly read record before the CAS and may refuse the operation (for
// example the old-target capability predicate). A pending reservation, a
// lost condition after the bounded attempts, or a store error fails closed.
func (s *ClaimProtocolStore) AcquireRoutingReservation(
	ctx context.Context,
	obs ReleaseObservation,
	target Routing,
	operation, targetBuild string,
	check func(*artifacts.ClaimProtocol) error,
) (string, error) {
	baseline := obs.RoutingBaseline()
	if !baseline.Valid() {
		return "", ErrClaimProtocolBaselineUnavailable
	}
	token, err := newRoutingReservationToken()
	if err != nil {
		return "", err
	}
	for attempt := 0; attempt < ClaimProtocolCreateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		p, etag, exists, err := s.Get(ctx)
		if err != nil {
			return "", err
		}
		if p == nil {
			p = &artifacts.ClaimProtocol{
				FormatVersion: artifacts.ClaimProtocolFormatVersion,
				MinProtocol:   artifacts.ClaimProtocolMin,
				State:         artifacts.ClaimProtocolStatePreProtocol,
			}
		}
		if check != nil {
			if err := check(p); err != nil {
				return "", err
			}
		}
		if p.RoutingReservation != nil {
			return "", fmt.Errorf("%w: operation %s reserved by %s", ErrClaimProtocolReservationPending,
				p.RoutingReservation.Operation, p.RoutingReservation.TargetBuild)
		}
		next := artifacts.NormalizeClaimProtocol(p)
		next.RoutingReservation = &artifacts.ClaimRoutingReservation{
			Token:                     token,
			Operation:                 operation,
			TargetBuild:               targetBuild,
			PriorRoutingFingerprint:   RoutingFingerprint(obs.Routing),
			TargetRoutingFingerprint:  RoutingFingerprint(target),
			PriorRoutingRevision:      baseline.Revision,
			PriorRoutingConflictToken: baseline.ConflictToken,
			StartedAt:                 s.clock(),
		}
		if _, err := s.Put(ctx, next, exists, etag); err != nil {
			if errors.Is(err, ErrClaimProtocolConflict) {
				continue
			}
			return "", err
		}
		return token, nil
	}
	return "", fmt.Errorf("%w: routing reservation CAS contended past %d attempts", ErrClaimProtocolConflict, ClaimProtocolCreateAttempts)
}

// CompleteRoutingReservation clears the reservation named by token. On
// success (success=true) it increments routing_epoch; a definite failure
// (success=false) clears it without advancing the epoch. A missing or
// mismatched reservation fails closed ErrClaimProtocolConflict.
func (s *ClaimProtocolStore) CompleteRoutingReservation(ctx context.Context, token string, success bool) error {
	for attempt := 0; attempt < ClaimProtocolCreateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		p, etag, exists, err := s.Get(ctx)
		if err != nil {
			return err
		}
		if !exists || p == nil {
			return fmt.Errorf("%w: protocol record is absent", ErrClaimProtocolConflict)
		}
		if p.RoutingReservation == nil {
			return fmt.Errorf("%w: no routing reservation is held", ErrClaimProtocolConflict)
		}
		if p.RoutingReservation.Token != token {
			return fmt.Errorf("%w: routing reservation belongs to another operation", ErrClaimProtocolConflict)
		}
		next := artifacts.NormalizeClaimProtocol(p)
		next.RoutingReservation = nil
		if success {
			next.RoutingEpoch++
		}
		if _, err := s.Put(ctx, next, true, etag); err != nil {
			if errors.Is(err, ErrClaimProtocolConflict) {
				continue
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("%w: routing reservation completion contended past %d attempts", ErrClaimProtocolConflict, ClaimProtocolCreateAttempts)
}

// BuildAdvertisesCapability reports whether every fresh engine process of
// build listed on the engines' presence channel advertises capability, and at
// least one process of the build is listed. Unreadable presence is an error;
// unknown/absent build processes are not capable (fail closed).
func BuildAdvertisesCapability(ctx context.Context, presence EnginePresenceReader, build, capability string) (bool, string, error) {
	if presence == nil {
		return false, "this engine cannot list the engine processes to check", nil
	}
	engines, err := presence.ObserveEngines(ctx)
	if err != nil {
		return false, "", fmt.Errorf("list the engine processes: %w", err)
	}
	listed, lacking := 0, 0
	for _, e := range engines {
		if e.Description.BuildID != build {
			continue
		}
		listed++
		ok := false
		for _, c := range IdentityCapabilities(e.Identity) {
			if c == capability {
				ok = true
				break
			}
		}
		if !ok {
			lacking++
		}
	}
	switch {
	case listed == 0:
		return false, "no engine process of it is listed to check", nil
	case lacking > 0:
		return false, fmt.Sprintf("%d of its %d engine process(es) lack %s", lacking, listed, capability), nil
	default:
		return true, "", nil
	}
}

// ClaimProtocolActivationPath is which of the three accepted activation paths
// the tool is proving.
type ClaimProtocolActivationPath string

const (
	// ClaimProtocolPathFresh is bootstrap with no old-type executions in the
	// Temporal namespace (fresh deployments, make up, CI and tests).
	ClaimProtocolPathFresh ClaimProtocolActivationPath = "fresh"
	// ClaimProtocolPathLegacyCensus is a complete legacy census under
	// retention coverage, migrating old claims into head slots.
	ClaimProtocolPathLegacyCensus ClaimProtocolActivationPath = "legacy-census"
	// ClaimProtocolPathNaturalDrain is an existing namespace after every old
	// process/listener/worker was drained and no legacy RUNNING execution
	// remains.
	ClaimProtocolPathNaturalDrain ClaimProtocolActivationPath = "natural-drain"
)

// ErrUnknownActivationPath reports an activation path token no release
// accepts.
var ErrUnknownActivationPath = errors.New("engine: unknown claim protocol activation path")

// ClaimProtocolActivationCluster is the routing/capability seam activation
// needs from the cluster. *TemporalReleaseCluster implements it.
type ClaimProtocolActivationCluster interface {
	ObserveReleases(ctx context.Context) (ReleaseObservation, error)
	MissingEngineCapability(ctx context.Context, capability string) ([]string, error)
	FenceRouting(ctx context.Context, prior RoutingBaseline, choose func(Routing) (Routing, bool)) (RoutingBaseline, error)
}

// ClaimProtocolActivation performs the activation tool's work for one
// deployment and Temporal namespace: it verifies old pollers are gone and one
// activation path holds, moves the record pre_protocol -> activating -> active,
// migrates legacy claims for the census path, and completes a Temporal-side
// routing fence when a crash left a reservation pending. It never edits a head
// by hand, never deletes one and never clears a reservation without the fence
// confirming the cluster's routing baseline advanced.
type ClaimProtocolActivation struct {
	Store           ClaimProtocolStore
	Client          client.Client
	Cluster         ClaimProtocolActivationCluster
	Presence        EnginePresenceReader
	Path            ClaimProtocolActivationPath
	OperatorDrained bool
	// NamespaceID resolves (and ensures) the namespace incarnation id of a
	// legacy claim's namespace for census migration. Required for the census
	// path when legacy claims exist.
	NamespaceID func(ctx context.Context, namespace string) (string, error)
	// Coverage proves the namespace's retention covered every legacy claim
	// for the census path; startedAt is the claim execution's start time.
	// Required for the census path when legacy claims exist.
	Coverage func(ctx context.Context, namespace string, startedAt time.Time) error
	Logger   *slog.Logger
	// Optional claim-head metrics hooks for heads the census writes. None
	// receives a raw key, principal or input.
	OnHeadCAS      func(ctx context.Context, result string)
	OnHeadCreated  func(ctx context.Context, bytes int)
	OnPoisonedSlot func(ctx context.Context, cause string)
	OnRetiredHead  func(ctx context.Context, cause string)
}

func (a *ClaimProtocolActivation) noteHeadCAS(ctx context.Context, result string) {
	if a.OnHeadCAS != nil {
		a.OnHeadCAS(ctx, result)
	}
}

func (a *ClaimProtocolActivation) noteMigratedHead(ctx context.Context, orig *artifacts.ClaimHead, next *artifacts.ClaimHead, created bool, slots []artifacts.ClaimSlot) {
	if created && a.OnHeadCreated != nil {
		size := 0
		if body, err := artifacts.EncodeClaimHead(next); err == nil {
			size = len(body)
		}
		a.OnHeadCreated(ctx, size)
	}
	if next.State == artifacts.ClaimHeadStateRetired && (orig == nil || orig.State != artifacts.ClaimHeadStateRetired) && a.OnRetiredHead != nil {
		a.OnRetiredHead(ctx, next.RetiredReason)
	}
	if a.OnPoisonedSlot == nil {
		return
	}
	for i := range slots {
		slot := &slots[i]
		if slot.SlotState != artifacts.ClaimSlotStatePoisoned {
			continue
		}
		old := orig.Slot(slot.Slot)
		if old != nil && old.SlotState == artifacts.ClaimSlotStatePoisoned {
			continue
		}
		a.OnPoisonedSlot(ctx, slot.PoisonReason)
	}
}

func (a *ClaimProtocolActivation) log() *slog.Logger {
	if a.Logger != nil {
		return a.Logger
	}
	return slog.Default()
}

func (a *ClaimProtocolActivation) now() time.Time { return a.Store.clock() }

// Activate runs the selected activation path and returns the active protocol
// record. Calling it on an already active record with no pending reservation
// is an idempotent success. Any unreadable legacy claim, unproven coverage,
// missing drain attestation, old poller, missing fresh poller, missing target
// capability, pending/unconfirmed routing fence or store failure fails closed.
func (a *ClaimProtocolActivation) Activate(ctx context.Context) (*artifacts.ClaimProtocol, error) {
	if a.Store.Heads == nil {
		return nil, fmt.Errorf("%w: no claim head store is configured", ErrClaimProtocolUnreadable)
	}
	if a.Client == nil || a.Cluster == nil {
		return nil, fmt.Errorf("%w: activation needs the Temporal cluster", ErrClaimProtocolNotReady)
	}
	switch a.Path {
	case ClaimProtocolPathFresh, ClaimProtocolPathLegacyCensus, ClaimProtocolPathNaturalDrain:
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownActivationPath, string(a.Path))
	}
	if !a.OperatorDrained {
		return nil, fmt.Errorf("%w: activation requires the operator to confirm old endpoints, listeners and workers are drained", ErrClaimProtocolNotReady)
	}
	if err := a.fencePendingReservation(ctx); err != nil {
		return nil, err
	}
	p, etag, exists, err := a.Store.Get(ctx)
	if err != nil {
		return nil, err
	}
	if exists && p != nil && p.RoutingReservation != nil {
		// Another writer acquired a reservation between the fence and read;
		// fence it once more or fail closed.
		if err := a.fencePendingReservation(ctx); err != nil {
			return nil, err
		}
		p, etag, exists, err = a.Store.Get(ctx)
		if err != nil {
			return nil, err
		}
	}
	if exists && p != nil && p.State == artifacts.ClaimProtocolStateActive {
		return p, nil
	}
	if !exists {
		fresh := &artifacts.ClaimProtocol{
			FormatVersion: artifacts.ClaimProtocolFormatVersion,
			MinProtocol:   artifacts.ClaimProtocolMin,
			State:         artifacts.ClaimProtocolStatePreProtocol,
		}
		if _, err := a.Store.Put(ctx, fresh, false, ""); err != nil {
			if !errors.Is(err, ErrClaimProtocolConflict) {
				return nil, err
			}
		}
		p, etag, exists, err = a.Store.Get(ctx)
		if err != nil {
			return nil, err
		}
		if !exists || p == nil {
			return nil, fmt.Errorf("%w: protocol record could not be created", ErrClaimProtocolConflict)
		}
	}
	if p.State == artifacts.ClaimProtocolStatePreProtocol {
		if err := a.checkPreActivation(ctx, p); err != nil {
			return nil, err
		}
	}
	if p.State == artifacts.ClaimProtocolStatePreProtocol {
		next := artifacts.NormalizeClaimProtocol(p)
		next.RoutingReservation = nil
		next.State = artifacts.ClaimProtocolStateActivating
		if _, err := a.Store.Put(ctx, next, true, etag); err != nil {
			if errors.Is(err, ErrClaimProtocolConflict) {
				// Another activation replica moved it; continue from the
				// fresh record and re-run the active loop.
				p, _, exists, err = a.Store.Get(ctx)
				if err != nil {
					return nil, err
				}
				if !exists || p == nil {
					return nil, fmt.Errorf("%w: protocol record disappeared", ErrClaimProtocolConflict)
				}
			} else {
				return nil, err
			}
		}
	}
	// The census migration runs under `activating` so keyed submissions stay
	// refused throughout; rerunning after a crash is idempotent.
	migrated := 0
	if a.Path == ClaimProtocolPathLegacyCensus {
		n, err := a.runLegacyCensus(ctx)
		if err != nil {
			return nil, err
		}
		migrated = n
	}
	return a.activateCAS(ctx, migrated)
}

// checkPreActivation checks the routing targets and pollers before moving a
// pre_protocol record to activating. Once activating, current and ramping
// routing targets must advertise idempotency-head-1; checking before the
// transition refuses early and leaves pre_protocol intact.
func (a *ClaimProtocolActivation) checkPreActivation(ctx context.Context, p *artifacts.ClaimProtocol) error {
	if err := a.checkPollers(ctx); err != nil {
		return err
	}
	if err := a.checkRoutingState(ctx, p); err != nil {
		return err
	}
	switch a.Path {
	case ClaimProtocolPathFresh:
		if err := a.checkNoLegacyExecutions(ctx); err != nil {
			return err
		}
	case ClaimProtocolPathNaturalDrain:
		if err := a.checkNoLegacyRunning(ctx); err != nil {
			return err
		}
	}
	return nil
}

// activateCAS transitions activating to active. It rechecks the old-poller
// census, target capability, routing unchanged between fresh observations,
// no reservation and the path's proof at each CAS read, and retries on a lost
// condition.
func (a *ClaimProtocolActivation) activateCAS(ctx context.Context, migrated int) (*artifacts.ClaimProtocol, error) {
	for attempt := 0; attempt < ClaimProtocolCreateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p, etag, exists, err := a.Store.Get(ctx)
		if err != nil {
			return nil, err
		}
		if !exists || p == nil {
			return nil, fmt.Errorf("%w: protocol record is absent", ErrClaimProtocolNotReady)
		}
		if p.State == artifacts.ClaimProtocolStateActive {
			if p.RoutingReservation != nil {
				return nil, fmt.Errorf("%w: an active protocol record has a routing reservation", ErrClaimProtocolReservationPending)
			}
			return p, nil
		}
		if p.RoutingReservation != nil {
			if err := a.fencePendingReservation(ctx); err != nil {
				return nil, err
			}
			continue
		}
		if p.State != artifacts.ClaimProtocolStateActivating {
			if p.State == artifacts.ClaimProtocolStatePreProtocol {
				next := artifacts.NormalizeClaimProtocol(p)
				next.State = artifacts.ClaimProtocolStateActivating
				if _, err := a.Store.Put(ctx, next, true, etag); err != nil {
					if errors.Is(err, ErrClaimProtocolConflict) {
						continue
					}
					return nil, err
				}
				continue
			}
			return nil, fmt.Errorf("%w: unexpected state %q", ErrClaimProtocolNotReady, p.State)
		}
		if err := a.checkPollers(ctx); err != nil {
			return nil, err
		}
		obsBefore, versioned, err := a.observeRouting(ctx)
		if err != nil {
			return nil, err
		}
		if err := a.checkRoutingStateObserved(ctx, p, obsBefore, versioned); err != nil {
			return nil, err
		}
		switch a.Path {
		case ClaimProtocolPathFresh:
			if err := a.checkNoLegacyExecutions(ctx); err != nil {
				return nil, err
			}
		case ClaimProtocolPathNaturalDrain:
			if err := a.checkNoLegacyRunning(ctx); err != nil {
				return nil, err
			}
		case ClaimProtocolPathLegacyCensus:
			if err := a.checkCensusCoverage(ctx); err != nil {
				return nil, err
			}
		}
		// Re-read the record and re-observe routing around the CAS: a routing
		// operation reserves before SetRouting and increments routing_epoch
		// when it clears, so any intervening change fails this CAS or changes
		// the observation below.
		p2, etag2, exists2, err := a.Store.Get(ctx)
		if err != nil {
			return nil, err
		}
		if !exists2 || p2 == nil || p2.State != artifacts.ClaimProtocolStateActivating ||
			p2.RoutingReservation != nil || p2.RoutingEpoch != p.RoutingEpoch || etag2 != etag {
			continue
		}
		obsAfter, versioned2, err := a.observeRouting(ctx)
		if err != nil {
			return nil, err
		}
		if versioned != versioned2 || !sameRoutingObservation(obsBefore, obsAfter, versioned) {
			return nil, fmt.Errorf("%w: routing changed while activation was being confirmed", ErrClaimProtocolNotReady)
		}
		if err := a.checkRoutingStateObserved(ctx, p2, obsAfter, versioned2); err != nil {
			return nil, err
		}
		next := artifacts.NormalizeClaimProtocol(p2)
		now := a.now()
		next.State = artifacts.ClaimProtocolStateActive
		next.ActivatedAt = &now
		if a.Path == ClaimProtocolPathLegacyCensus || a.Path == ClaimProtocolPathNaturalDrain {
			next.LegacyCensusAt = &now
		}
		next.RoutingReservation = nil
		if _, err := a.Store.Put(ctx, next, true, etag2); err != nil {
			if errors.Is(err, ErrClaimProtocolConflict) {
				continue
			}
			return nil, err
		}
		next, _, _, _ = a.Store.Get(ctx)
		if next != nil {
			a.log().Info("idempotency claim protocol activated",
				"state", next.State, "routing_epoch", next.RoutingEpoch,
				"path", string(a.Path), "legacy_census_migrated", migrated)
		}
		return next, nil
	}
	return nil, fmt.Errorf("%w: activation CAS contended past %d attempts", ErrClaimProtocolConflict, ClaimProtocolCreateAttempts)
}

func sameRoutingObservation(a, b ReleaseObservation, versioned bool) bool {
	if !versioned {
		return a.Routing == b.Routing && RoutingFingerprint(a.Routing) == RoutingFingerprint(b.Routing)
	}
	return a.Routing == b.Routing &&
		RoutingFingerprint(a.Routing) == RoutingFingerprint(b.Routing) &&
		a.RoutingBaseline() == b.RoutingBaseline()
}

// observeRouting reads the deployment's routing and baseline; ErrNotVersioned
// is the unversioned deployment (versioning off) with an empty routing and no
// baseline.
func (a *ClaimProtocolActivation) observeRouting(ctx context.Context) (ReleaseObservation, bool, error) {
	obs, err := a.Cluster.ObserveReleases(ctx)
	if errors.Is(err, ErrNotVersioned) {
		return ReleaseObservation{}, false, nil
	}
	if err != nil {
		return ReleaseObservation{}, false, fmt.Errorf("%w: read the deployment's routing: %v", ErrClaimProtocolNotReady, err)
	}
	if !obs.RoutingBaseline().Valid() {
		return ReleaseObservation{}, false, fmt.Errorf("%w: %v", ErrClaimProtocolNotReady, ErrClaimProtocolBaselineUnavailable)
	}
	return obs, true, nil
}

func (a *ClaimProtocolActivation) checkRoutingState(ctx context.Context, p *artifacts.ClaimProtocol) error {
	obs, versioned, err := a.observeRouting(ctx)
	if err != nil {
		return err
	}
	return a.checkRoutingStateObserved(ctx, p, obs, versioned)
}

// checkRoutingStateObserved requires every non-empty current and ramping
// routing target to advertise idempotency-head-1. Under pre_protocol with no
// activation reservation an old build is still an allowed target; activation
// is entering activating, so its targets are held to the capability.
func (a *ClaimProtocolActivation) checkRoutingStateObserved(ctx context.Context, p *artifacts.ClaimProtocol, obs ReleaseObservation, versioned bool) error {
	if !versioned {
		return nil
	}
	for _, build := range []string{obs.Routing.Current, obs.Routing.Ramping} {
		if build == "" {
			continue
		}
		ok, why, err := BuildAdvertisesCapability(ctx, a.Presence, build, CapabilityIdempotencyHead)
		if err != nil {
			return fmt.Errorf("%w: list engine processes for routing target %s: %v", ErrClaimProtocolNotReady, build, err)
		}
		if !ok {
			return fmt.Errorf("%w: routing target release %s does not advertise %s (%s)",
				ErrClaimProtocolNotReady, build, CapabilityIdempotencyHead, why)
		}
	}
	return nil
}

func (a *ClaimProtocolActivation) checkPollers(ctx context.Context) error {
	missing, err := a.Cluster.MissingEngineCapability(ctx, CapabilityIdempotencyHead)
	if err != nil {
		return fmt.Errorf("%w: read the engine poller census: %v", ErrClaimProtocolNotReady, err)
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %d old or incapable engine poller(s) remain; drain them first",
			ErrClaimProtocolNotReady, len(missing))
	}
	if a.Presence == nil {
		return fmt.Errorf("%w: no engine presence reader is configured", ErrClaimProtocolNotReady)
	}
	engines, err := a.Presence.ObserveEngines(ctx)
	if err != nil {
		return fmt.Errorf("%w: read the engines' presence: %v", ErrClaimProtocolNotReady, err)
	}
	if len(engines) == 0 {
		return fmt.Errorf("%w: %w: no live engine poller exists to carry the claim protocol", ErrClaimProtocolNotReady, ErrClaimProtocolPollersPending)
	}
	return nil
}

// fencePendingReservation performs the Temporal-side fence for a reservation
// left pending by a crash. It chooses a safe routing target allowed by the
// current protocol state, writes it with a fresh conflict token, requires the
// routing baseline to advance beyond the reservation's recorded baseline, and
// only then clears the reservation (incrementing routing_epoch).
func (a *ClaimProtocolActivation) fencePendingReservation(ctx context.Context) error {
	p, _, exists, err := a.Store.Get(ctx)
	if err != nil {
		return err
	}
	if !exists || p == nil || p.RoutingReservation == nil {
		return nil
	}
	res := p.RoutingReservation
	prior := RoutingBaseline{Revision: res.PriorRoutingRevision, ConflictToken: res.PriorRoutingConflictToken}
	if !prior.Valid() {
		return fmt.Errorf("%w: pending routing reservation carries no usable baseline", ErrClaimProtocolBaselineUnavailable)
	}
	requireCapability := p.State == artifacts.ClaimProtocolStateActive ||
		p.State == artifacts.ClaimProtocolStateActivating ||
		res.Operation == ClaimProtocolReservationOperationActivate
	choose := func(current Routing) (Routing, bool) {
		allowed := func(build string) bool {
			if build == "" {
				return true
			}
			if !requireCapability {
				return true
			}
			ok, _, err := BuildAdvertisesCapability(ctx, a.Presence, build, CapabilityIdempotencyHead)
			return err == nil && ok
		}
		if allowed(current.Current) && allowed(current.Ramping) {
			return current, true
		}
		if res.TargetBuild != "" && allowed(res.TargetBuild) {
			return Routing{Current: res.TargetBuild}, true
		}
		return Routing{}, false
	}
	if _, err := a.Cluster.FenceRouting(ctx, prior, choose); err != nil {
		return fmt.Errorf("%w: the Temporal-side routing fence could not confirm a safe routing state: %v; the reservation stays pending and activation can be re-run to retry the fence",
			ErrClaimProtocolNotReady, err)
	}
	if err := a.Store.CompleteRoutingReservation(ctx, res.Token, true); err != nil {
		return fmt.Errorf("%w: the routing fence confirmed but clearing the reservation failed: %v; re-run activation to retry",
			ErrClaimProtocolNotReady, err)
	}
	a.log().Warn("completed a pending claim-protocol routing reservation with a Temporal-side fence",
		"operation", res.Operation, "target_build", res.TargetBuild, "prior_revision", res.PriorRoutingRevision)
	return nil
}

// legacyExecution is one IdempotencyClaimWorkflow execution read for the
// census. binding is zero when the history carried no decoded binding.
type legacyExecution struct {
	workflowID string
	execution  string
	status     enumspb.WorkflowExecutionStatus
	reset      bool
	startTime  time.Time
	inputKey   string
	namespace  string
	key        string
	owned      string
	shared     string
	slot       string
	binding    Claim
}

type legacyOwnedClaim struct {
	V         int    `json:"v"`
	Namespace string `json:"namespace"`
	Principal string `json:"principal,omitempty"`
	Trigger   string `json:"trigger,omitempty"`
	Key       string `json:"key"`
}

// listLegacyExecutions lists every IdempotencyClaimWorkflow execution in the
// namespace. Visibility errors fail closed.
func (a *ClaimProtocolActivation) listLegacyExecutions(ctx context.Context) ([]*workflowservice.ListWorkflowExecutionsResponse, error) {
	req := &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: a.Store.TemporalNamespace,
		PageSize:  1000,
		Query:     fmt.Sprintf("WorkflowType = %q", LegacyClaimWorkflowType),
	}
	var out []*workflowservice.ListWorkflowExecutionsResponse
	for {
		resp, err := a.Client.WorkflowService().ListWorkflowExecutions(ctx, req)
		if err != nil {
			return nil, fmt.Errorf("%w: list legacy claim executions: %v", ErrClaimProtocolNotReady, err)
		}
		out = append(out, resp)
		next := resp.GetNextPageToken()
		if len(next) == 0 {
			break
		}
		req.NextPageToken = next
	}
	return out, nil
}

func (a *ClaimProtocolActivation) listLegacyInfos(ctx context.Context) ([]*workflowservice.ListWorkflowExecutionsResponse, error) {
	return a.listLegacyExecutions(ctx)
}

// readLegacyInputKey reads the start input's key from the execution's first
// history event.
func (a *ClaimProtocolActivation) readLegacyInputKey(ctx context.Context, workflowID, runID string) (string, error) {
	resp, err := a.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace:       a.Store.TemporalNamespace,
		Execution:       &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		MaximumPageSize: 1,
	})
	if err != nil {
		return "", fmt.Errorf("read legacy claim %s start: %w", workflowID, err)
	}
	events := resp.GetHistory().GetEvents()
	if len(events) == 0 {
		return "", fmt.Errorf("legacy claim %s has no start event", workflowID)
	}
	started := events[0].GetWorkflowExecutionStartedEventAttributes()
	if started == nil || len(started.GetInput().GetPayloads()) == 0 {
		return "", fmt.Errorf("legacy claim %s has no start input", workflowID)
	}
	var in ClaimWorkflowInput
	if err := DataConverter().FromPayload(started.GetInput().GetPayloads()[0], &in); err != nil {
		return "", fmt.Errorf("decode legacy claim %s input: %w", workflowID, err)
	}
	return in.Key, nil
}

// readLegacyExecution reads one execution's status, reset evidence, input key
// and binding. Any unreadable history/binding fails the census.
func (a *ClaimProtocolActivation) readLegacyExecution(ctx context.Context, workflowID, runID string) (*legacyExecution, error) {
	described, err := a.Client.DescribeWorkflow(ctx, workflowID, runID)
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, fmt.Errorf("legacy claim %s/%s is missing", workflowID, runID)
		}
		return nil, fmt.Errorf("describe legacy claim %s/%s: %w", workflowID, runID, err)
	}
	var desc *workflowservice.DescribeWorkflowExecutionResponse
	if described != nil {
		desc = described.RawResponse
	}
	info := desc.GetWorkflowExecutionInfo()
	le := &legacyExecution{
		workflowID: workflowID,
		execution:  runID,
		status:     info.GetStatus(),
		reset: desc.GetWorkflowExtendedInfo().GetLastResetTime() != nil ||
			(info.GetFirstRunId() != "" && info.GetFirstRunId() != runID),
	}
	if st := info.GetStartTime(); st != nil {
		le.startTime = st.AsTime()
	}
	inputKey, err := a.readLegacyInputKey(ctx, workflowID, runID)
	if err != nil {
		return nil, err
	}
	le.inputKey = inputKey
	if strings.HasPrefix(inputKey, "resume-reset:") {
		return le, nil
	}
	if err := decodeLegacyKey(le); err != nil {
		return nil, err
	}
	binding, err := a.readLegacyBinding(ctx, workflowID, runID)
	if err != nil {
		return nil, err
	}
	le.binding = binding
	return le, nil
}

func decodeLegacyKey(le *legacyExecution) error {
	if le.inputKey == "" {
		return fmt.Errorf("legacy claim %s has an empty key", le.workflowID)
	}
	if strings.HasPrefix(le.inputKey, "{") {
		var oc legacyOwnedClaim
		if err := json.Unmarshal([]byte(le.inputKey), &oc); err != nil || oc.Namespace == "" || oc.Key == "" {
			return fmt.Errorf("legacy claim %s carries an undecodable owned key", le.workflowID)
		}
		le.namespace, le.key = oc.Namespace, oc.Key
		le.owned = le.inputKey
		le.shared = oc.Namespace + "/" + oc.Key
		le.slot = artifacts.ClaimSlotOwner(sha256Hex64(le.owned))
		if le.slot == "" {
			return fmt.Errorf("legacy claim %s carries an invalid owned key", le.workflowID)
		}
		return nil
	}
	ns, key, ok := strings.Cut(le.inputKey, "/")
	if !ok || ns == "" || key == "" {
		return fmt.Errorf("legacy claim %s carries an undecodable shared key", le.workflowID)
	}
	le.namespace, le.key, le.shared = ns, key, le.inputKey
	le.slot = artifacts.ClaimSlotShared
	return nil
}

func sha256Hex64(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// readLegacyBinding walks the execution history for the claim update's
// completed response, which holds the binding. No poller is needed.
func (a *ClaimProtocolActivation) readLegacyBinding(ctx context.Context, workflowID, runID string) (Claim, error) {
	var token []byte
	for {
		resp, err := a.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace:       a.Store.TemporalNamespace,
			Execution:       &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
			MaximumPageSize: 1000,
			NextPageToken:   token,
		})
		if err != nil {
			return Claim{}, fmt.Errorf("read legacy claim %s history: %w", workflowID, err)
		}
		for _, ev := range resp.GetHistory().GetEvents() {
			var claim Claim
			if err := decodeLegacyUpdateBinding(ev, &claim); err != nil {
				return Claim{}, fmt.Errorf("decode legacy claim %s binding: %w", workflowID, err)
			}
			if claim.RunID != "" {
				return claim, nil
			}
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			return Claim{}, nil
		}
	}
}

func decodeLegacyUpdateBinding(ev *historypb.HistoryEvent, out *Claim) error {
	attrs := ev.GetWorkflowExecutionUpdateCompletedEventAttributes()
	if attrs == nil {
		return nil
	}
	payloads := attrs.GetOutcome().GetSuccess()
	if payloads == nil || len(payloads.GetPayloads()) == 0 {
		return nil
	}
	for _, payload := range payloads.GetPayloads() {
		var c Claim
		if err := DataConverter().FromPayload(payload, &c); err == nil && c.RunID != "" {
			*out = c
			return nil
		}
	}
	return nil
}

// checkNoLegacyExecutions verifies the fresh-namespace path: no
// IdempotencyClaimWorkflow execution (other than ignored resume-reset leases)
// exists in the namespace.
func (a *ClaimProtocolActivation) checkNoLegacyExecutions(ctx context.Context) error {
	infos, err := a.listLegacyInfos(ctx)
	if err != nil {
		return err
	}
	for _, page := range infos {
		for _, info := range page.GetExecutions() {
			exec, runID := info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId()
			key, err := a.readLegacyInputKey(ctx, exec, runID)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrClaimProtocolNotReady, err)
			}
			if strings.HasPrefix(key, "resume-reset:") {
				continue
			}
			return fmt.Errorf("%w: Temporal namespace %q contains a legacy claim execution; the fresh path requires an empty namespace (use legacy-census or natural-drain)",
				ErrClaimProtocolNotReady, a.Store.TemporalNamespace)
		}
	}
	return nil
}

// checkNoLegacyRunning verifies the natural-drain path: no non-lease legacy
// claim execution is RUNNING.
func (a *ClaimProtocolActivation) checkNoLegacyRunning(ctx context.Context) error {
	infos, err := a.listLegacyInfos(ctx)
	if err != nil {
		return err
	}
	for _, page := range infos {
		for _, info := range page.GetExecutions() {
			if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				continue
			}
			exec, runID := info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId()
			key, err := a.readLegacyInputKey(ctx, exec, runID)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrClaimProtocolNotReady, err)
			}
			if strings.HasPrefix(key, "resume-reset:") {
				continue
			}
			return fmt.Errorf("%w: legacy claim execution %s/%s is still running; drain old workers and let the server close it (or use legacy-census)",
				ErrClaimProtocolNotReady, exec, runID)
		}
	}
	return nil
}

// checkCensusCoverage rechecks the census path's retention coverage for every
// legacy execution (other than resume-reset leases) before the active CAS.
func (a *ClaimProtocolActivation) checkCensusCoverage(ctx context.Context) error {
	infos, err := a.listLegacyInfos(ctx)
	if err != nil {
		return err
	}
	for _, page := range infos {
		for _, info := range page.GetExecutions() {
			exec, runID := info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId()
			key, err := a.readLegacyInputKey(ctx, exec, runID)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrClaimProtocolNotReady, err)
			}
			if strings.HasPrefix(key, "resume-reset:") {
				continue
			}
			var le legacyExecution
			le.workflowID, le.execution, le.inputKey = exec, runID, key
			if err := decodeLegacyKey(&le); err != nil {
				return fmt.Errorf("%w: %v", ErrClaimProtocolNotReady, err)
			}
			started := time.Time{}
			if st := info.GetStartTime(); st != nil {
				started = st.AsTime()
			}
			if a.Coverage == nil {
				return fmt.Errorf("%w: the census path has no retention coverage proof", ErrClaimProtocolNotReady)
			}
			if err := a.Coverage(ctx, le.namespace, started); err != nil {
				return fmt.Errorf("%w: retention coverage for namespace %q could not be proven: %v",
					ErrClaimProtocolNotReady, le.namespace, err)
			}
		}
	}
	return nil
}

// runLegacyCensus migrates every legacy claim into its claim head for the
// census path. It branches on each execution's status:
//
//   - RUNNING: an active legacy=true slot preserving metadata; never joinable.
//   - abnormal (terminated, canceled, timed out, failed, reset): a poisoned
//     slot preserving metadata; a poisoned shared slot retires the raw key.
//   - COMPLETED normally: no head is written; the key is reusable normally.
//   - resume-reset: skipped entirely (lease, never migrated or poisoned).
//
// Two legacy executions for one raw key (shared and owner) that are both
// running/abnormal migrate both captured slots and set the head retired with
// retired_reason legacy_overlap. Writes are idempotent CAS merges so a
// rerun after a crash completes the census without overwriting a winner.
func (a *ClaimProtocolActivation) runLegacyCensus(ctx context.Context) (int, error) {
	infos, err := a.listLegacyInfos(ctx)
	if err != nil {
		return 0, err
	}
	if a.NamespaceID == nil || a.Coverage == nil {
		for _, page := range infos {
			for _, info := range page.GetExecutions() {
				key, err := a.readLegacyInputKey(ctx, info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId())
				if err != nil {
					return 0, fmt.Errorf("%w: %v", ErrClaimProtocolNotReady, err)
				}
				if strings.HasPrefix(key, "resume-reset:") {
					continue
				}
				if a.NamespaceID == nil {
					return 0, fmt.Errorf("%w: the census path has no namespace incarnation resolver", ErrClaimProtocolNotReady)
				}
				return 0, fmt.Errorf("%w: the census path has no retention coverage proof", ErrClaimProtocolNotReady)
			}
		}
	}
	type headDelta struct {
		headKey string
		slots   []artifacts.ClaimSlot
		shared  bool
		poison  string
		overlap bool
	}
	byHead := map[string]*headDelta{}
	var order []string
	seen := 0
	for _, page := range infos {
		for _, info := range page.GetExecutions() {
			exec, runID := info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId()
			le, err := a.readLegacyExecution(ctx, exec, runID)
			if err != nil {
				return 0, fmt.Errorf("%w: legacy claim %s/%s is unreadable: %v",
					ErrClaimProtocolNotReady, exec, runID, err)
			}
			if strings.HasPrefix(le.inputKey, "resume-reset:") {
				continue
			}
			seen++
			if err := a.Coverage(ctx, le.namespace, le.startTime); err != nil {
				return 0, fmt.Errorf("%w: retention coverage for namespace %q could not be proven: %v",
					ErrClaimProtocolNotReady, le.namespace, err)
			}
			nsID, err := a.NamespaceID(ctx, le.namespace)
			if err != nil || nsID == "" {
				return 0, fmt.Errorf("%w: namespace %q incarnation id could not be resolved: %v",
					ErrClaimProtocolNotReady, le.namespace, err)
			}
			headDigest, err := artifacts.ClaimHeadDigest(a.Store.DeploymentID, a.Store.TemporalNamespace, nsID, le.shared)
			if err != nil {
				return 0, fmt.Errorf("%w: claim head digest for legacy claim %s: %v", ErrClaimProtocolNotReady, exec, err)
			}
			headKey, err := artifacts.ClaimHeadKeyFromDigest(headDigest)
			if err != nil {
				return 0, fmt.Errorf("%w: claim head key for legacy claim %s: %v", ErrClaimProtocolNotReady, exec, err)
			}
			d := byHead[headKey]
			if d == nil {
				d = &headDelta{headKey: headKey}
				byHead[headKey] = d
				order = append(order, headKey)
			}
			normalCompleted := le.status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED && !le.reset
			if normalCompleted {
				continue
			}
			abnormal := le.reset || le.status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
			slot, err := a.legacySlot(le, abnormal)
			if err != nil {
				return 0, fmt.Errorf("%w: legacy claim %s/%s could not be migrated: %v",
					ErrClaimProtocolNotReady, exec, runID, err)
			}
			d.slots = append(d.slots, slot)
			if abnormal {
				if slot.Slot == artifacts.ClaimSlotShared {
					d.shared = true
					if d.poison == "" {
						d.poison = slot.PoisonReason
					}
				}
			}
			if len(d.slots) > 1 {
				d.overlap = true
			}
		}
	}
	migrated := 0
	sort.Strings(order)
	for _, headKey := range order {
		d := byHead[headKey]
		if len(d.slots) == 0 {
			continue
		}
		if err := a.mergeLegacyHead(ctx, headKey, d.slots, d.shared, d.poison, d.overlap); err != nil {
			return migrated, err
		}
		migrated++
	}
	return migrated, nil
}

func (a *ClaimProtocolActivation) legacySlot(le *legacyExecution, abnormal bool) (artifacts.ClaimSlot, error) {
	slot := artifacts.ClaimSlot{
		Slot:            le.slot,
		ClaimWorkflowID: le.workflowID,
		ClaimExecution:  le.execution,
		RunID:           le.binding.RunID,
		BindingState:    artifacts.ClaimBindingSynced,
		Legacy:          true,
		Fingerprint:     le.binding.Fingerprint,
		Identity:        claimIdentityFromSnapshot(le.binding.Snapshot),
	}
	if abnormal {
		now := a.now()
		reason := legacyAbnormalReason(le)
		slot.SlotState = artifacts.ClaimSlotStatePoisoned
		slot.PoisonReason = reason
		slot.PoisonedAt = &now
		return slot, nil
	}
	if le.binding.RunID == "" {
		return artifacts.ClaimSlot{}, errors.New("a running legacy claim carried no binding")
	}
	// A legacy running slot is never joined or advanced; its token is only
	// the legacy workflow id so validation has metadata and no new claim can
	// match it.
	slot.Token = le.workflowID
	slot.SlotState = artifacts.ClaimSlotStateActive
	return slot, nil
}

func legacyAbnormalReason(le *legacyExecution) string {
	if le.reset {
		return "reset"
	}
	switch le.status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED:
		return "terminated"
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		return "canceled"
	case enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return "timeout"
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		return "failed"
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return "completed_slot_lingering"
	default:
		return "missing"
	}
}

func claimIdentityFromSnapshot(snapshot []byte) artifacts.ClaimIdentity {
	if len(snapshot) == 0 {
		return artifacts.ClaimIdentity{}
	}
	var run orkstackv1.Run
	if err := protoUnmarshal(snapshot, &run); err != nil {
		return artifacts.ClaimIdentity{}
	}
	origin := run.GetOrigin()
	id := artifacts.ClaimIdentity{
		OrkflowName:    run.GetOrkflowName(),
		OrkflowVersion: run.GetOrkflowVersion(),
	}
	if origin != nil {
		id.OriginKind = artifacts.OriginWord(origin.GetKind())
		id.OriginID = origin.GetId()
	}
	if ts := run.GetCreatedAt(); ts != nil && ts.IsValid() {
		at := ts.AsTime().UTC()
		id.CreatedAt = &at
	}
	return id
}

// mergeLegacyHead CAS-merges the census's slots into headKey's head. Existing
// slots win when present (a rerun sees the same slot); existing head state is
// preserved unless the census retires it (shared abnormal or overlap).
func (a *ClaimProtocolActivation) mergeLegacyHead(ctx context.Context, headKey string, slots []artifacts.ClaimSlot, sharedAbnormal bool, poison string, overlap bool) error {
	for attempt := 0; attempt < ClaimProtocolCreateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		head, etag, err := a.Store.Heads.GetHead(ctx, headKey)
		exists := true
		if err != nil {
			if !errors.Is(err, artifacts.ErrNotFound) {
				if errors.Is(err, artifacts.ErrClaimHeadUnreadable) || errors.Is(err, artifacts.ErrClaimHeadInvalid) {
					return fmt.Errorf("%w: existing claim head is unreadable: %v", ErrClaimProtocolNotReady, err)
				}
				return fmt.Errorf("read claim head for census migration: %w", err)
			}
			exists = false
			head = &artifacts.ClaimHead{
				FormatVersion: artifacts.ClaimHeadFormatVersion,
				State:         artifacts.ClaimHeadStateActive,
				Slots:         []artifacts.ClaimSlot{},
			}
		}
		next := artifacts.NormalizeClaimHead(head)
		for _, slot := range slots {
			if existing := next.Slot(slot.Slot); existing != nil {
				// A rerun: keep the already-written slot metadata.
				if existing.Legacy {
					continue
				}
			}
			existingIdx := -1
			for i := range next.Slots {
				if next.Slots[i].Slot == slot.Slot {
					existingIdx = i
					break
				}
			}
			if existingIdx >= 0 {
				next.Slots[existingIdx] = slot
			} else {
				next.Slots = append(next.Slots, slot)
			}
		}
		if len(next.Slots) > artifacts.ClaimHeadMaxSlots {
			return fmt.Errorf("%w: census migration would exceed the %d-slot bound", ErrClaimProtocolNotReady, artifacts.ClaimHeadMaxSlots)
		}
		switch {
		case overlap:
			next.State = artifacts.ClaimHeadStateRetired
			next.RetiredReason = "legacy_overlap"
		case sharedAbnormal:
			next.State = artifacts.ClaimHeadStateRetired
			if next.RetiredReason == "" {
				if poison == "" {
					poison = "legacy_abnormal"
				}
				next.RetiredReason = poison
			}
		}
		cond := artifacts.PutConditions{}
		if exists {
			cond.IfMatch = etag
		} else {
			cond.IfAbsent = true
		}
		_, err = a.Store.Heads.PutHead(ctx, headKey, next, cond)
		switch {
		case err == nil:
			a.noteHeadCAS(ctx, "applied")
			a.noteMigratedHead(ctx, head, next, !exists, slots)
			return nil
		case errors.Is(err, artifacts.ErrPreconditionFailed):
			a.noteHeadCAS(ctx, "conflict")
			continue
		case errors.Is(err, artifacts.ErrClaimHeadUnreadable), errors.Is(err, artifacts.ErrClaimHeadInvalid):
			a.noteHeadCAS(ctx, "failed")
			return fmt.Errorf("%w: census could not write a claim head: %v", ErrClaimProtocolNotReady, err)
		default:
			a.noteHeadCAS(ctx, "failed")
			return fmt.Errorf("write migrated claim head: %w", err)
		}
	}
	return fmt.Errorf("%w: census claim head CAS contended", ErrClaimProtocolConflict)
}

// protoUnmarshal decodes a protobuf message.
func protoUnmarshal(b []byte, m proto.Message) error { return proto.Unmarshal(b, m) }
