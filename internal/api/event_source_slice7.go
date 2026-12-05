package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// RestartEventSource raises a source's service revision without changing
// its document, so its instances are replaced one at a time, each beside the
// one it replaces, or stopped first in place. With refresh_image a registry
// reference in uses is resolved to its digest again; without it the digest
// the source was written with stays.
func (s *Service) RestartEventSource(ctx context.Context, req *connect.Request[orkstackv1.RestartEventSourceRequest]) (*connect.Response[orkstackv1.RestartEventSourceResponse], error) {
	store, err := s.sourceWriteGuard()
	if err != nil {
		return nil, err
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if err := sourceName(req.Msg.GetName()); err != nil {
		return nil, err
	}
	stored, err := store.Get(ctx, ns, req.Msg.GetName())
	if err != nil {
		return nil, sourceStoreError(err, ns, req.Msg.GetName())
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceOperate, stored); err != nil {
		return nil, err
	}
	if req.Msg.GetRefreshImage() {
		// A new digest changes the code the source runs and the runs it
		// starts, as an update of uses does: the update's rights.
		for _, perm := range []authz.Permission{authz.PermEventSourceWrite, authz.PermRunSubmit} {
			if err := s.recheckSource(ctx, perm, stored); err != nil {
				return nil, err
			}
		}
	}
	if err := sourceMarked(stored); err != nil {
		return nil, err
	}
	next := proto.Clone(stored).(*orkstackv1.EventSource)
	prev := stored
	if req.Msg.GetRefreshImage() {
		// No previous image: the reference is resolved anew.
		prev = nil
	}
	checked, err := s.checkSource(ctx, next, prev)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetInPlace() {
		if err := s.inPlaceRefusal(ctx, store, stored); err != nil {
			return nil, err
		}
	}
	who, _ := recordedWriter(ctx, req.Header())
	next.Image = checked.image
	next.ServiceRevision++
	next.RestartRevision = next.ServiceRevision
	if req.Msg.GetInPlace() {
		next.InPlaceRevision = next.ServiceRevision
	}
	next.UpdatedAt, next.UpdatedBy = timestamppb.New(s.now().UTC()), who
	admitWarning, err := s.writeServiceSpec(ctx, store, next, checked.ns, checked.labels, true,
		sourceBuild{builtBy: artifacts.SourceBuiltByRestart, restarter: who, stored: stored})
	if err != nil {
		return nil, err
	}
	saved, err := store.Replace(ctx, next, stored.GetEtag())
	if err != nil {
		return nil, sourceStoreError(err, ns, req.Msg.GetName())
	}
	noteAudit(ctx, "id="+saved.GetId()+" sha256="+documentDigest(saved))
	warnings := withWarning(admitWarning, s.startSource(ctx, saved))
	if req.Msg.GetInPlace() && eventsources.Effective(saved, s.eventSourceSettings.Limits).GetDelivery() == orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE {
		warnings = append(warnings, "this source is at-most-once: messages published while an instance is stopped in place are lost")
	}
	return connect.NewResponse(&orkstackv1.RestartEventSourceResponse{EventSource: s.sourceView(ctx, nil, saved), Warnings: warnings}), nil
}

// inPlaceRefusal refuses an in-place change of src while another source's
// instance, or a replacement, waits for a host on the same channel: the
// slot src would free is not src's to take. It reads every source's
// workflow once; a read that fails refuses, since whether one waits is not
// known. A source that has never run has no channel yet, and nothing to
// stop.
func (s *Service) inPlaceRefusal(ctx context.Context, store eventsources.Store, src *orkstackv1.EventSource) error {
	unknown := func(err error) error {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf(
			"whether another source waits for a host on this source's pool could not be read, so nothing was written; try again: %w", err))
	}
	if s.sourceStatusOf == nil {
		return unknown(errors.New("this engine cannot read what runs event sources"))
	}
	own, err := s.sourceStatusOf.StatusRead(ctx, src.GetId())
	if err != nil {
		return unknown(err)
	}
	if own.CarryUnknown {
		return unknown(errors.New("what runs it is in a format this engine does not read"))
	}
	queue := queueOf(own.Carry)
	if queue == "" {
		return nil
	}
	keys, err := store.Names(ctx)
	if err != nil {
		return unknown(err)
	}
	var waiting []string
	elsewhere := 0
	for _, k := range keys {
		if k.Namespace == src.GetNamespace() && k.Name == src.GetName() {
			continue
		}
		other, err := store.Get(ctx, k.Namespace, k.Name)
		if errors.Is(err, eventsources.ErrNotFound) {
			continue
		}
		if err != nil {
			return unknown(err)
		}
		read, err := s.sourceStatusOf.StatusRead(ctx, other.GetId())
		if err == nil && read.CarryUnknown {
			err = fmt.Errorf("what runs %s/%s is in a format this engine does not read", k.Namespace, k.Name)
		}
		if err != nil {
			return unknown(err)
		}
		if queueOf(read.Carry) != queue {
			continue
		}
		if !slices.ContainsFunc(read.Activities, func(a engine.SourceActivityRead) bool { return !a.Started }) {
			continue
		}
		// Only a source of the caller's own namespace is named: the others
		// are counted, and say nothing of themselves.
		if k.Namespace == src.GetNamespace() {
			waiting = append(waiting, k.Name)
		} else {
			elsewhere++
		}
	}
	if len(waiting) == 0 && elsewhere == 0 {
		return nil
	}
	who := strings.Join(waiting, ", ")
	if elsewhere > 0 {
		if who != "" {
			who += " and "
		}
		who += "sources of other namespaces"
	}
	return sourceRefusal(connect.CodeFailedPrecondition, eventsources.ReasonInPlaceRefused, fmt.Sprintf(
		"%s wait for a host on this source's pool, and the slot this source would free is not its to take; nothing was written. "+
			"The check reads and then acts: a source that starts to wait meanwhile is not seen", who))
}
