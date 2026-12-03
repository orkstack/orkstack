package api

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// AttestationFleet is what a raise of the Orker attestation reads of the
// fleet: every fresh engine on the presence channel, of any deployment, and
// the workflow channel's pollers that lack a capability.
type AttestationFleet interface {
	ObserveEnginesOfEveryDeployment(ctx context.Context) ([]engine.EnginePresence, error)
	MissingCapability(ctx context.Context, capability string, scope engine.CapabilityScope) ([]string, error)
}

// RaiseOrkerAttestation writes this engine's Orker attestation member into
// the mode record, the one way it is raised (e63-design.md §5). It never
// lowers: the rung only rises, every recorded pool stays, and a recorded
// pool's subjects change only when replace_pools names it. It checks the
// fleet inline, writes, reads the fleet again at once and once more an
// interval later, and puts the record back when either read finds an engine
// that does not hold this configuration.
func (h accessHandler) RaiseOrkerAttestation(ctx context.Context, req *connect.Request[orkstackv1.RaiseOrkerAttestationRequest]) (*connect.Response[orkstackv1.RaiseOrkerAttestationResponse], error) {
	a := h.svc.access
	if a == nil || a.ModeRecord == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine keeps no mode record"))
	}
	g := a.ModeRecord
	digest := ""
	if g.AttestMember != nil {
		digest = g.AttestMember.Digest
	}
	who := authn.Recorded(ctx, req.Header())
	prev, next, err := g.raiseAttestation(ctx, req.Msg.GetRecordEtag(), req.Msg.GetReplacePools(), who.ID, a.attestFleetCheck(digest), a.attestWait)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.RaiseOrkerAttestationResponse{PreviousRung: rungOf(prev), Rung: rungOf(next),
		Pools: slices.Sorted(maps.Keys(next.Pools))}), nil
}

func rungOf(m *artifacts.OrkerAttestationMember) string {
	if m == nil {
		return "off"
	}
	return m.Rung
}

func (a *AccessControl) attestWait(ctx context.Context, d time.Duration) error {
	if a.AttestWait != nil {
		return a.AttestWait(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// attestFleetCheck is the raise's fleet check: every fresh engine of the
// presence channel must be of this deployment, say attest=digest and hold
// the orker-attestation capability. Absent, empty or another digest is never
// equal. A failed read is unavailable, a disagreeing engine
// failed_precondition naming it.
func (a *AccessControl) attestFleetCheck(digest string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if a.AttestFleet == nil {
			return connect.NewError(connect.CodeUnavailable, errors.New("this engine cannot read the fleet, so it cannot tell that every engine holds its Orker attestation"))
		}
		engines, err := a.AttestFleet.ObserveEnginesOfEveryDeployment(ctx)
		if err != nil {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("read the engines' presence: %w", err))
		}
		if len(engines) == 0 {
			return connect.NewError(connect.CodeUnavailable, errors.New("the presence channel lists no engine, not even this one; try again in a minute"))
		}
		var bad []string
		for _, e := range engines {
			d := e.Description
			switch {
			case d.Deployment != "" && d.Deployment != a.Deployment:
				bad = append(bad, fmt.Sprintf("%s is of deployment %q, which shares the mode record", e.Identity, d.Deployment))
			case d.AttestDigest == "":
				bad = append(bad, fmt.Sprintf("%s says no attest= (a release before Orker attestation)", e.Identity))
			case d.AttestDigest != digest:
				bad = append(bad, fmt.Sprintf("%s says attest=%s, not this engine's %s", e.Identity, d.AttestDigest, digest))
			}
		}
		missing, err := a.AttestFleet.MissingCapability(ctx, engine.CapabilityOrkerAttestation, engine.ScopeWorkflow)
		if err != nil {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("read the engine's workflow channel: %w", err))
		}
		for _, id := range missing {
			bad = append(bad, fmt.Sprintf("%s lacks the %s capability", id, engine.CapabilityOrkerAttestation))
		}
		if len(bad) > 0 {
			return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
				"not every engine holds this engine's Orker attestation: %s; restart each on this configuration and raise again", strings.Join(bad, "; ")))
		}
		return nil
	}
}

// raiseAttestation is RaiseOrkerAttestation's write: the record's member
// before and after.
func (g *ModeGuard) raiseAttestation(ctx context.Context, etag string, replace []string, by string,
	check func(context.Context) error, wait func(context.Context, time.Duration) error) (prev, next *artifacts.OrkerAttestationMember, err error) {
	refuse := func(format string, args ...any) error {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(format, args...))
	}
	rec, current, err := g.Store.Get(ctx)
	switch {
	case errors.Is(err, artifacts.ErrNotFound):
		return nil, nil, refuse("there is no mode record: start the engines with authentication on first")
	case err != nil:
		return nil, nil, connect.NewError(connect.CodeUnavailable, err)
	case etag != current:
		return nil, nil, refuse("the mode record changed since it was read; read it again")
	}
	own := g.AttestMember
	if own == nil {
		return nil, nil, refuse("this engine's auth.orker_attestation is off: set observe or enforce in its configuration, restart, and raise again")
	}
	prev = rec.OrkerAttestation
	for _, pool := range replace {
		if prev == nil || prev.Pools[pool] == nil {
			return nil, nil, refuse("--replace-pool %q names a pool the mode record does not attest", pool)
		}
	}
	if prev != nil {
		if artifacts.OrkerAttestationRank(own.Rung) < artifacts.OrkerAttestationRank(prev.Rung) {
			return nil, nil, refuse("the record attests at %q and this engine at %q: a raise never lowers; lower with `orkctl admin auth lower --orker-attestation`", prev.Rung, own.Rung)
		}
		for _, pool := range slices.Sorted(maps.Keys(prev.Pools)) {
			switch {
			case own.Pools[pool] == nil:
				return nil, nil, refuse("the record attests pool %q and this engine's configuration does not: a raise never drops a pool; use `orkctl admin auth lower --orker-attestation %s --drop-pool %s`", pool, prev.Rung, pool)
			case !reflect.DeepEqual(own.Pools[pool], prev.Pools[pool]) && !slices.Contains(replace, pool):
				return nil, nil, refuse("this engine's subjects for pool %q differ from the record's; to record them, raise with --replace-pool %s", pool, pool)
			}
		}
	}
	if err := check(ctx); err != nil {
		return nil, nil, err
	}
	now := g.now()
	member := *own
	member.RaisedAt = now
	if prev != nil && prev.Rung == own.Rung {
		member.RaisedAt = prev.RaisedAt
	}
	written := rec
	written.OrkerAttestation, written.UpdatedAt, written.UpdatedBy, written.Reason = &member, now, by, "RaiseOrkerAttestation"
	writtenETag, err := g.Store.Put(ctx, written, artifacts.PutConditions{IfMatch: current})
	switch {
	case errors.Is(err, artifacts.ErrPreconditionFailed):
		return nil, nil, refuse("the mode record changed while it was raised; read it again")
	case err != nil:
		return nil, nil, connect.NewError(connect.CodeUnavailable, err)
	}
	g.adopt(written, writtenETag)
	for read := 2; read <= 3; read++ {
		if read == 3 {
			if err := wait(ctx, ModeRecordWatchInterval); err != nil {
				return nil, nil, g.putBack(ctx, rec, writtenETag, err)
			}
		}
		if err := check(ctx); err != nil {
			return nil, nil, g.putBack(ctx, rec, writtenETag, err)
		}
	}
	g.logger().Info("the mode record's Orker attestation was raised", "record", g.Store.Location(),
		"from", rungOf(prev), "to", member.Rung, "digest", member.Digest, "by", by)
	return prev, &member, nil
}

// putBack writes rec over the raise's own write, after a later read found
// cause; why is that cause. When the record changed meanwhile the raise
// cannot be undone here, and the answer says which engine to stop.
func (g *ModeGuard) putBack(ctx context.Context, rec artifacts.ModeRecord, writtenETag string, why error) error {
	// The put-back is the raise's own undo, so it is tried even when the
	// caller's context has ended.
	ctx = context.WithoutCancel(ctx)
	rec.UpdatedAt, rec.UpdatedBy, rec.Reason = g.now(), g.by(), raiseUndoneReason
	etag, err := g.Store.Put(ctx, rec, artifacts.PutConditions{IfMatch: writtenETag})
	if err != nil {
		g.logger().Error("a raise of the Orker attestation could not be put back; stop the engines it names",
			"record", g.Store.Location(), "cause", why, "error", err)
		return connect.NewError(connect.CodeAborted, fmt.Errorf(
			"the raise was written and could not be put back (%v): %v; stop each engine named, then read the record and decide again", err, why))
	}
	g.adopt(rec, etag)
	g.logger().Error("a raise of the Orker attestation was put back", "record", g.Store.Location(), "cause", why)
	var ce *connect.Error
	if errors.As(why, &ce) {
		return connect.NewError(ce.Code(), fmt.Errorf("the raise was put back: %w", ce.Unwrap()))
	}
	return connect.NewError(connect.CodeUnavailable, fmt.Errorf("the raise was put back: %w", why))
}

// The cluster is the fleet a raise reads.
var _ AttestationFleet = (*engine.TemporalReleaseCluster)(nil)
