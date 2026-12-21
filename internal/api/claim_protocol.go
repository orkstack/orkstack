package api

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// Release routing changes and the claim protocol record (design.md §7;
// AGENTS.md §7.2). Every routing operation that changes Temporal's worker
// deployment routing acquires a crash-safe reservation in the per-deployment,
// per-Temporal-namespace protocol record before SetRouting and clears it
// after; activation and keyed submissions fail closed while a reservation is
// pending. The unified old-target predicate admits a build without
// idempotency-head-1 only while the protocol record does not exist or is
// pre_protocol with no activation reservation; once activating or active,
// current and ramping routing targets must advertise idempotency-head-1.

func (s *Service) claimProtocolStore() engine.ClaimProtocolStore {
	return engine.ClaimProtocolStore{
		Heads:             s.claimHeads,
		DeploymentID:      s.claimDeployment,
		TemporalNamespace: s.claimTemporalNamespace,
		Now:               s.claimNow,
	}
}

// routingTargetsRequireCapability reports whether the protocol state demands
// every current and ramping routing target advertise idempotency-head-1. A
// pre_protocol record with no activation reservation still admits old builds;
// activating, active and a pending activation reservation do not.
func routingTargetsRequireCapability(p *artifacts.ClaimProtocol) bool {
	if p == nil {
		return false
	}
	switch p.State {
	case artifacts.ClaimProtocolStateActive, artifacts.ClaimProtocolStateActivating:
		return true
	case artifacts.ClaimProtocolStatePreProtocol:
		return p.RoutingReservation != nil && p.RoutingReservation.Operation == artifacts.ClaimRoutingOpActivate
	default:
		return true
	}
}

// checkRoutingTargetsCapability holds every nonempty build in want's current
// and ramping routing to idempotency-head-1 when the protocol state requires
// it. Unknown target capability refuses; an unreadable presence read fails
// closed.
func (s *Service) checkRoutingTargetsCapability(ctx context.Context, p *artifacts.ClaimProtocol, want engine.Routing) error {
	if !routingTargetsRequireCapability(p) {
		return nil
	}
	for _, build := range []string{want.Current, want.Ramping} {
		if build == "" {
			continue
		}
		ok, why, err := engine.BuildAdvertisesCapability(ctx, s.enginePresence, build, engine.CapabilityIdempotencyHead)
		if err != nil {
			return s.claimProtocolUnavailable(
				fmt.Sprintf("release %s's ability to carry the idempotency claim protocol could not be checked", build), err)
		}
		if !ok {
			return s.claimProtocolUnavailable(
				fmt.Sprintf("release %s cannot be a routing target while the claim protocol is activating or active: %s (%s)",
					build, why, engine.CapabilityIdempotencyHead),
				errors.New("routing target does not advertise "+engine.CapabilityIdempotencyHead))
		}
	}
	return nil
}

// beginRoutingChange CAS-acquires a routing reservation in the protocol
// record before Temporal's SetRouting. The check runs against each freshly
// read protocol record inside the CAS loop, so an activation racing this
// operation either fails the CAS or refuses the target; a pending reservation
// or unavailable baseline fails closed before any routing write.
func (s *Service) beginRoutingChange(
	ctx context.Context,
	obs engine.ReleaseObservation,
	want engine.Routing,
	operation, targetBuild string,
) (string, error) {
	if s.claimHeads == nil {
		return "", s.claimProtocolUnavailable("routing changes need the claim protocol record's store", errors.New("no claim head store is configured"))
	}
	store := s.claimProtocolStore()
	check := func(p *artifacts.ClaimProtocol) error {
		return s.checkRoutingTargetsCapability(ctx, p, want)
	}
	token, err := store.AcquireRoutingReservation(ctx, obs, want, operation, targetBuild, check)
	if err != nil {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return "", err
		}
		switch {
		case errors.Is(err, engine.ErrClaimProtocolReservationPending):
			return "", s.claimProtocolUnavailable(
				"a routing change is already pending; finish or fence it by re-running the idempotency protocol activation tool", err)
		case errors.Is(err, engine.ErrClaimProtocolBaselineUnavailable):
			return "", s.claimProtocolUnavailable(
				"the cluster supplied no routing revision or conflict token to fence this routing change", err)
		default:
			return "", s.claimProtocolUnavailable("the claim protocol routing reservation could not be acquired", err)
		}
	}
	return token, nil
}

// endRoutingChange clears the reservation named by token, advancing
// routing_epoch on success. A definite SetRouting failure clears without
// advancing the epoch; a clear failure leaves the reservation pending for the
// operator's activation-tool recovery and is reported.
func (s *Service) endRoutingChange(ctx context.Context, token string, success bool) error {
	store := s.claimProtocolStore()
	if err := store.CompleteRoutingReservation(ctx, token, success); err != nil {
		return s.claimProtocolUnavailable(
			"the claim protocol routing reservation could not be cleared; re-run the idempotency protocol activation tool to complete the Temporal-side fence", err)
	}
	return nil
}
