package api

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// LowerOrkerAttestation lowers the mode record's Orker attestation, or drops
// pools from it (e63-design.md §5): enforce lowers only to observe, so every
// running engine reads observe before the member is gone, and observe to off
// removes it, leaving the bytes of a record from before Orker attestation. A
// pool is dropped at the recorded rung or below; dropping every pool is off.
// The engines' configuration is edited first, and a restart on an old one
// only warns, since no boot raises the member.
func (h accessHandler) LowerOrkerAttestation(ctx context.Context, req *connect.Request[orkstackv1.LowerOrkerAttestationRequest]) (*connect.Response[orkstackv1.LowerOrkerAttestationResponse], error) {
	a := h.svc.access
	if a == nil || a.ModeRecord == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine keeps no mode record"))
	}
	who := authn.Recorded(ctx, req.Header())
	prev, next, err := a.ModeRecord.lowerAttestation(ctx, req.Msg.GetRecordEtag(), req.Msg.GetRung(), req.Msg.GetDropPools(), who.ID)
	if err != nil {
		return nil, err
	}
	out := &orkstackv1.LowerOrkerAttestationResponse{PreviousRung: rungOf(prev), Rung: rungOf(next)}
	if next != nil {
		out.Pools = slices.Sorted(maps.Keys(next.Pools))
	}
	return connect.NewResponse(out), nil
}

func (g *ModeGuard) lowerAttestation(ctx context.Context, etag, rung string, drop []string, by string) (prev, next *artifacts.OrkerAttestationMember, err error) {
	refuse := func(code connect.Code, format string, args ...any) error {
		return connect.NewError(code, fmt.Errorf(format, args...))
	}
	if artifacts.OrkerAttestationRank(rung) == 0 {
		return nil, nil, refuse(connect.CodeInvalidArgument, "rung %q is not off, observe or enforce", rung)
	}
	rec, current, err := g.Store.Get(ctx)
	switch {
	case errors.Is(err, artifacts.ErrNotFound):
		return nil, nil, refuse(connect.CodeFailedPrecondition, "there is no mode record, so no Orker attestation to lower")
	case err != nil:
		return nil, nil, refuse(connect.CodeFailedPrecondition, "the mode record cannot be read, so it is not lowered: %v", err)
	case etag == "" || etag != current:
		return nil, nil, refuse(connect.CodeFailedPrecondition, "the mode record changed since it was read; read it again (record_etag)")
	}
	prev = rec.OrkerAttestation
	if prev == nil {
		return nil, nil, refuse(connect.CodeFailedPrecondition, "the mode record holds no Orker attestation to lower")
	}
	from, to := artifacts.OrkerAttestationRank(prev.Rung), artifacts.OrkerAttestationRank(rung)
	switch {
	case to > from || to == from && len(drop) == 0:
		return nil, nil, refuse(connect.CodeFailedPrecondition, "the record attests at %q; lower only goes below it, or drops a pool with --drop-pool", prev.Rung)
	}
	if rung == "off" && prev.Rung == artifacts.OrkerAttestationObserve {
		// Every running engine reads the record each minute: one that still
		// holds enforce would read no member as a loss and write it back.
		if since := g.now().Sub(prev.RaisedAt); since < ModeRecordWatchInterval {
			return nil, nil, refuse(connect.CodeFailedPrecondition,
				"the record attests at observe since %s ago; lower to off once every engine has read it, a minute after the step to observe (in %s)",
				since.Round(time.Second), (ModeRecordWatchInterval - since).Round(time.Second))
		}
	}
	member := *prev
	member.Rung = rung
	member.Pools = maps.Clone(prev.Pools)
	if rung != prev.Rung {
		member.RaisedAt = g.now() // when this rung began: what the step to off waits from
	}
	for _, pool := range drop {
		if member.Pools[pool] == nil {
			return nil, nil, refuse(connect.CodeFailedPrecondition, "--drop-pool %q names a pool the mode record does not attest", pool)
		}
		delete(member.Pools, pool)
	}
	if rung == "off" || len(member.Pools) == 0 {
		if prev.Rung == artifacts.OrkerAttestationEnforce {
			return nil, nil, refuse(connect.CodeFailedPrecondition,
				"the record attests at enforce, which lowers to observe first, so every running engine reads observe before the attestation is gone; lower to observe, wait a minute, then lower to off")
		}
		next = nil
	} else {
		next = &member
	}
	now := g.now()
	written := rec
	written.OrkerAttestation, written.UpdatedAt, written.UpdatedBy, written.Reason = next, now, by, lowerAttestationReason
	newETag, err := g.Store.Put(ctx, written, artifacts.PutConditions{IfMatch: current})
	switch {
	case errors.Is(err, artifacts.ErrPreconditionFailed):
		return nil, nil, refuse(connect.CodeFailedPrecondition, "the mode record changed while it was lowered; read it again")
	case err != nil:
		return nil, nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("write the mode record: %w", err))
	}
	g.adopt(written, newETag)
	g.logger().Info("the mode record's Orker attestation was lowered", "record", g.Store.Location(),
		"from", prev.Rung, "to", rungOf(next), "dropped", drop, "by", by)
	return prev, next, nil
}

// lowerAttestationReason is the reason a lowering writes, and
// raiseUndoneReason the reason a raise that was put back writes: a record read
// without the member an engine last read is a loss unless it says one of
// them, and the lowering one excuses only a member last read at observe.
const (
	lowerAttestationReason = "LowerOrkerAttestation"
	raiseUndoneReason      = "RaiseOrkerAttestation put back"
)
