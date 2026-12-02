package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// HandoverScope is what a hand-over listing asks for.
type HandoverScope struct {
	// Namespace scopes the rows; with All it is empty and every namespace's
	// sources are listed, and on the first page each pool's room.
	Namespace string
	All       bool
	// Release keeps only the rows of sources on that release.
	Release string
	// After is the last row a page returned (namespace/name, or an id for a
	// workflow no document names); "" is the first page.
	After string
	Size  int
}

// HandoverReport is one page of a hand-over listing.
type HandoverReport struct {
	Rows  []*orkstackv1.EventSourceHandoverRow
	Next  string
	Pools []*orkstackv1.EventSourcePoolRoom
}

// Report is which release each source runs on and, where it is no longer
// routed to or nothing can be applied to it, what it waits for. It is the
// pass's own walk, made to read only: the first page of a request for every
// namespace describes every source once and counts each pool's room by the
// count a hand-over makes; a later page describes only its own rows. It
// tells nobody anything.
func (p *SourcePass) Report(ctx context.Context, scope HandoverScope) (HandoverReport, error) {
	// A pass of its own, sharing nothing that changes: reports run at once,
	// beside the pass's walks.
	p = &SourcePass{Starter: p.Starter, Documents: p.Documents, Confirmed: p.Confirmed, Logger: p.Logger, Handover: p.Handover,
		copies: map[string]time.Time{}}
	w := &passWalk{SourcePass: p, namespaces: map[string]*orkstackv1.Namespace{}, reporting: true}
	keys, err := p.Documents.Names(ctx)
	if err != nil {
		return HandoverReport{}, fmt.Errorf("the sources: %w", err)
	}
	slices.SortFunc(keys, func(a, b eventsources.Key) int { return strings.Compare(rowKey(a), rowKey(b)) })
	room := scope.All && scope.After == ""
	var obs ReleaseObservation
	versioned := p.Handover != nil
	if versioned {
		if obs, err = p.Handover.Releases.ObserveReleases(ctx); errors.Is(err, ErrNotVersioned) {
			versioned = false
		} else if err != nil {
			return HandoverReport{}, fmt.Errorf("the releases: %w", err)
		}
	}
	out := HandoverReport{}
	full := func() bool { return len(out.Rows) >= scope.Size }
	afterDocs := eventsources.ValidID(scope.After)

	// The Orkers first: a row's hand-over and the pools' room need them.
	var view eventsource.HandoverView
	var usable []FleetOrker
	known := false
	if versioned {
		if fleet, err := ReadFleet(ctx, p.Handover.Fleet); err == nil {
			known = true
			for _, o := range fleet {
				host, ok := w.sourceHost(o)
				if !ok {
					continue
				}
				view.Hosts = append(view.Hosts, host)
				if host.Usable && host.Release == obs.Routing.Current {
					usable = append(usable, o)
				}
			}
		}
	}
	// Whether the current release can carry a source is judged only by an
	// engine of it that could read the Orkers: with none read, nothing can.
	judged := versioned && known && p.Handover.BuildID != "" && p.Handover.BuildID == obs.Routing.Current
	free := map[string]int32{}
	for _, h := range view.Hosts {
		if h.Usable && h.Release == obs.Routing.Current {
			free[h.Pool] += int32(max(h.Free, 0))
		}
	}

	// The documents, in key order. The first page of a request for every
	// namespace describes every source, for the room; any other page only
	// its own rows. A request for every namespace knows every document's id,
	// which a workflow no document names is told from.
	w.knownIDs = map[string]bool{}
	for _, k := range keys {
		mine := scope.All || k.Namespace == scope.Namespace
		ours := mine && !afterDocs && rowKey(k) > scope.After && !full()
		if !room && !ours && !scope.All {
			continue
		}
		src, err := p.Documents.Get(ctx, k.Namespace, k.Name)
		if errors.Is(err, eventsources.ErrNotFound) {
			continue
		}
		if err != nil {
			w.blindOf(err, k)
			if ours && scope.Release == "" {
				out.Rows = append(out.Rows, notKnownRow(k.Namespace, k.Name, "", "its document could not be read just now"))
				out.Next = rowKey(k)
			}
			continue
		}
		w.knownIDs[src.GetId()] = true
		if !room && !ours {
			continue
		}
		e, err := p.Starter.describe(ctx, src.GetId())
		seen := len(w.seen)
		w.see(ctx, src, e, err)
		if len(w.seen) == seen && p.Handover == nil {
			// An engine that is not a release keeps no hand-over: the row is
			// the document's alone.
			if ours && scope.Release == "" {
				e := eventsources.Effective(src, eventsources.Limits{})
				out.Rows = append(out.Rows, &orkstackv1.EventSourceHandoverRow{Namespace: src.GetNamespace(), Name: src.GetName(), Id: src.GetId(),
					Pool: src.GetPool(), Instances: e.GetInstances(), Delivery: e.GetDelivery(), Deleting: src.GetDeletingSince() != nil})
				out.Next = rowKey(k)
			}
			continue
		}
		if len(w.seen) == seen {
			if ours && scope.Release == "" {
				out.Rows = append(out.Rows, notKnownRow(k.Namespace, k.Name, src.GetId(), "its namespace or pool could not be read just now"))
				out.Next = rowKey(k)
			}
			continue
		}
		s := &w.seen[seen]
		if s.Open && versioned && s.Release != obs.Routing.Current {
			s.Blocked = s.Blocked || obs.EngineReplicas[s.Release] == 0
			if judged {
				why, err := w.cannotCarry(ctx, *s, usable)
				s.CannotCarry, s.Unseen = why != "", s.Unseen || err != nil
			}
		}
		view.Sources = append(view.Sources, s.HandoverSource)
		if !ours || scope.Release != "" && s.Release != scope.Release {
			continue
		}
		row := &orkstackv1.EventSourceHandoverRow{Namespace: src.GetNamespace(), Name: src.GetName(), Id: src.GetId(), Pool: s.Pool,
			Instances: eventsources.Effective(src, eventsources.Limits{}).GetInstances(), Delivery: eventsources.Effective(src, eventsources.Limits{}).GetDelivery(),
			Release: s.Release, Deleting: src.GetDeletingSince() != nil}
		switch {
		case s.Unseen:
			row.Handover = notKnownHandover("what runs it could not be read just now")
		case versioned && s.Open:
			if row.Handover = handoverOf(*s, obs, judged); row.Handover != nil && known {
				row.Handover.PoolSlotsFree = free[s.Pool]
			}
		}
		out.Rows = append(out.Rows, row)
		out.Next = rowKey(k)
	}

	// Workflows no document names: counted for the room on the first page,
	// and listed, by id, wherever a page reaches them.
	var orphans *[]eventsource.HandoverOrphan
	var orphanErr error
	if room || scope.All && !full() {
		orphans, orphanErr = w.orphans(ctx)
	}
	if room {
		view.Current, view.Routed = obs.Routing.Current, map[string]bool{obs.Routing.Current: true}
		if orphanErr == nil && orphans != nil {
			view.Orphans = *orphans
		}
		plan := eventsource.PlanHandover(view, 0)
		for _, pool := range slices.Sorted(maps.Keys(plan.Pools)) {
			c := plan.Pools[pool]
			r := &orkstackv1.EventSourcePoolRoom{Pool: pool, Slots: int32(c.Slots), SpokenFor: int32(c.SpokenFor), WaitingNeeds: int32(c.Waiting),
				BlockedNeeds: int32(c.Blocked), Known: known && orphans != nil && orphanErr == nil && !c.Unknown}
			if !r.Known {
				r.SpokenFor, r.WaitingNeeds, r.BlockedNeeds = -1, -1, -1
				if !known {
					r.Slots = -1
				}
			}
			out.Pools = append(out.Pools, r)
		}
	}
	if scope.All && !full() {
		slices.SortFunc(w.orphanSeen, func(a, b orphanSeen) int { return strings.Compare(a.id, b.id) })
		for _, o := range w.orphanSeen {
			if full() {
				break
			}
			if afterDocs && o.id <= scope.After || scope.Release != "" && o.e.release != scope.Release {
				continue
			}
			out.Rows = append(out.Rows, p.orphanRow(ctx, o))
			out.Next = o.id
		}
	}
	if !full() {
		out.Next = ""
	}
	return out, nil
}

// notKnownHandover is a row's hand-over where what it is could not be read:
// no state, and OrkStack's sentence saying so. Nothing may be decided by it.
func notKnownHandover(why string) *orkstackv1.EventSourceHandover {
	return &orkstackv1.EventSourceHandover{Detail: "not known: " + why + "; ask again", PoolSlotsFree: -1}
}

// notKnownRow is a source this engine could not read for the listing.
func notKnownRow(namespace, name, id, why string) *orkstackv1.EventSourceHandoverRow {
	return &orkstackv1.EventSourceHandoverRow{Namespace: namespace, Name: name, Id: id, Handover: notKnownHandover(why)}
}

// rowKey orders the rows of documents: namespace, then name.
func rowKey(k eventsources.Key) string { return k.Namespace + "/" + k.Name }

// handoverOf is what a source on a release the deployment no longer routes
// to, or one that is blocked, waits for; nil for one on a routed release that
// runs.
func handoverOf(s seenSource, obs ReleaseObservation, judged bool) *orkstackv1.EventSourceHandover {
	routedTo := s.Release == obs.Routing.Current || s.Release == obs.Routing.Ramping && obs.Routing.RampPercent > 0
	h := &orkstackv1.EventSourceHandover{CarryJudged: judged, SlotsNeeded: int32(s.Wants), PoolSlotsFree: -1}
	if s.src.GetDeletingSince() != nil {
		h.SlotsNeeded = 0
	}
	if f := s.carry.Failed; f != nil && f.Refused {
		h.AdmissionRefusal = f.Reason
	}
	switch {
	case s.Blocked && routedTo:
		h.State, h.Block, h.OnRoutedRelease = orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED, orkstackv1.HandoverBlock_HANDOVER_BLOCK_TASK_FAILING, true
		h.Detail = "it keeps failing on the release it runs on; roll that release back or deploy one that fixes it (docs/DEPLOY.md, \"A blocked event source\")"
	case routedTo:
		return nil
	case s.Blocked:
		h.State, h.Block = orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED, orkstackv1.HandoverBlock_HANDOVER_BLOCK_TASK_FAILING
		if obs.EngineReplicas[s.Release] == 0 {
			h.Block = orkstackv1.HandoverBlock_HANDOVER_BLOCK_NO_ENGINE
		}
		h.CannotCarry = judged && s.CannotCarry
		h.Detail = "nothing can be applied to it on the release it runs on (docs/DEPLOY.md, \"A blocked event source\")"
	case obs.Routing.Ramping != "" && obs.Routing.RampPercent > 0:
		h.State, h.Block = orkstackv1.HandoverState_HANDOVER_STATE_HELD, orkstackv1.HandoverBlock_HANDOVER_BLOCK_RAMP
		h.Detail = "a ramp stands; it is handed over once the ramp ends"
	case judged && s.CannotCarry:
		h.State, h.Block = orkstackv1.HandoverState_HANDOVER_STATE_HELD, orkstackv1.HandoverBlock_HANDOVER_BLOCK_CANNOT_CARRY
		h.Detail = "the current release cannot carry it"
	default:
		h.State = orkstackv1.HandoverState_HANDOVER_STATE_WAITING
	}
	return h
}

// orphanRow is a workflow no document of its id accounts for. It is marked
// missing only where this engine reads the source's own store (a spec of
// that id is there), it was not deleted (no tombstone), and no document of
// that id is there at two reads, the last of the key its memo names.
func (p *SourcePass) orphanRow(ctx context.Context, o orphanSeen) *orkstackv1.EventSourceHandoverRow {
	src := o.e.now.Source
	row := &orkstackv1.EventSourceHandoverRow{Namespace: src.Namespace, Name: src.Name, Id: o.id, Pool: src.Pool,
		Instances: max(src.Instances, 0), Release: o.e.release, DocumentNotKnown: true}
	missing := func() bool {
		gone, err := p.Starter.Tombstoned(ctx, o.id)
		if err != nil || gone {
			return false
		}
		for range 2 {
			doc, err := p.Documents.Get(ctx, src.Namespace, src.Name)
			switch {
			case errors.Is(err, eventsources.ErrNotFound):
			case err != nil || doc.GetId() == o.id:
				return false
			}
		}
		return true
	}
	if p.Handover != nil && p.Handover.Spec != nil {
		var digest string
		if carry, err := eventsource.DecodeCarry(o.e.carry); err == nil && carry.Good != nil {
			digest = carry.Good.Digest
		}
		if _, found, err := p.Handover.Spec(ctx, o.id, digest); err == nil && found && missing() {
			row.DocumentMissing, row.DocumentNotKnown = true, false
		}
	}
	return row
}
