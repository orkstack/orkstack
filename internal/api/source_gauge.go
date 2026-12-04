package api

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// deletingFor is how long a delete's mark stands, with the source's workflow
// still open, before sources_unapplied counts it (events/09 §2.1).
const deletingFor = 10 * time.Minute

// gaugeConfirmedMost bounds how many confirmed attempts GaugeStates
// remembers; past it the memory starts again.
const gaugeConfirmedMost = 4096

// gaugeStates are the event-source state gauge's values, by the read API's
// state; HELD, DISABLED and DELETING have none (events/09 §3).
var gaugeStates = map[orkstackv1.EventSourceState]string{
	orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE:      telemetry.ESStateActive,
	orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING:    telemetry.ESStateStarting,
	orkstackv1.EventSourceState_EVENT_SOURCE_STATE_WAITING:     telemetry.ESStateWaiting,
	orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED:      telemetry.ESStatePaused,
	orkstackv1.EventSourceState_EVENT_SOURCE_STATE_INVALID:     telemetry.ESStateInvalid,
	orkstackv1.EventSourceState_EVENT_SOURCE_STATE_UNREACHABLE: telemetry.ESStateUnreachable,
}

// gaugeConfirmed remembers the attempts seen confirmed: a confirm record is
// never removed while its attempt runs, so one seen need not be read again.
type gaugeConfirmed struct {
	mu   sync.Mutex
	seen map[artifacts.InstanceAttempt]bool
}

func (g *gaugeConfirmed) has(a artifacts.InstanceAttempt) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.seen[a]
}

func (g *gaugeConfirmed) add(a artifacts.InstanceAttempt) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.seen == nil || len(g.seen) >= gaugeConfirmedMost {
		g.seen = map[artifacts.InstanceAttempt]bool{}
	}
	g.seen[a] = true
}

// GaugeStates derives, from what one reconcile walk saw, each source's state
// and why each is not what its document asks for, by the derivation a
// person's status read makes (statusFrom), for the engine's gauges
// (events/09 §2, §2.1). It makes no describe: the walk made one. Beside it,
// it reads each started attempt's confirm record it has not seen confirmed,
// whether a source host polls each namespace's pool once, and the releases
// once. It does not read the receipts, so a source whose accepts fail is
// active here where a person's read says WAITING (ACCEPT_FAILING). An error
// is ctx's: what it derived after ctx ended is not reported.
func (s *Service) GaugeStates(ctx context.Context, sources []engine.PassSource) (telemetry.EventSourceStates, error) {
	out := telemetry.EventSourceStates{Unapplied: map[string]int{}}
	for _, why := range telemetry.ESUnappliedWhys {
		out.Unapplied[why] = 0
	}
	in := s.gaugeInputs()
	now := s.now()
	for _, ps := range sources {
		src := ps.Document
		st, read := s.gaugeStatus(ctx, ps, in)
		out.Sources = append(out.Sources, telemetry.EventSourceStateSample{Namespace: src.GetNamespace(), Name: src.GetName(),
			Uses: src.GetUses(), State: gaugeStates[st.GetState()]})
		for _, why := range unappliedWhys(now, ps, st, read) {
			out.Unapplied[why]++
		}
	}
	if err := ctx.Err(); err != nil {
		return telemetry.EventSourceStates{}, err
	}
	return out, nil
}

// gaugeStatus is one source's status as a person's read derives it, less
// its receipts, and whether its describe could be read.
func (s *Service) gaugeStatus(ctx context.Context, ps engine.PassSource, in statusInputs) (*orkstackv1.EventSourceStatus, bool) {
	if st := s.documentStatus(ps.Document); st != nil {
		return st, false
	}
	switch {
	case s.sourceConfirms == nil:
		return startingStatus(cannotReadRunner), false
	case ps.ReadFailed:
		return startingStatus(runnerUnread), false
	}
	return s.statusFrom(ctx, ps.Document, ps.Read, in), true
}

// gaugeInputs are the reads of one GaugeStates: each confirmed attempt is
// read until it is seen confirmed, each namespace's pool and the releases
// once.
func (s *Service) gaugeInputs() statusInputs {
	hosts := map[[2]string]hostFacts{}
	var obs engine.ReleaseObservation
	var obsRead, obsOK bool
	return statusInputs{
		confirmed: func(ctx context.Context, a artifacts.InstanceAttempt) confirmFact {
			if s.gaugeConfirms.has(a) {
				return confirmPresent
			}
			f := s.confirmFactOf(ctx, a)
			if f == confirmPresent {
				s.gaugeConfirms.add(a)
			}
			return f
		},
		hosts: func(ctx context.Context, namespace, queue string) hostFacts {
			k := [2]string{namespace, queue}
			if h, ok := hosts[k]; ok {
				return h
			}
			h := s.sourceHostsPolled(ctx, namespace, queue)
			hosts[k] = h
			return h
		},
		releases: func(ctx context.Context) (engine.ReleaseObservation, bool) {
			if !obsRead {
				var err error
				obs, err = s.releases.ObserveReleases(ctx)
				obsRead, obsOK = true, err == nil
				if err != nil && !errors.Is(err, engine.ErrNotVersioned) && ctx.Err() == nil {
					s.logger.Warn("whether the event sources' releases are still routed to could not be read; the gauges count no hand-over this walk",
						slog.String("error", err.Error()))
				}
			}
			return obs, obsOK
		},
	}
}

// unappliedWhys are the reasons a source's instances are not what its
// document asks for (sources_unapplied's why), from its derived status; ran
// says the status was derived from its describe.
func unappliedWhys(now time.Time, ps engine.PassSource, st *orkstackv1.EventSourceStatus, ran bool) []string {
	var whys []string
	if ps.DeletedCopy {
		whys = append(whys, telemetry.ESUnappliedDeletedReappeared)
	}
	if since := ps.Document.GetDeletingSince(); since != nil && ps.Read.Open && now.Sub(since.AsTime()) > deletingFor {
		whys = append(whys, telemetry.ESUnappliedDeleting)
	}
	if !ran {
		return whys
	}
	if st.GetFailedRevision() != nil {
		whys = append(whys, telemetry.ESUnappliedRevisionFailed)
	}
	switch st.GetWaitingRevision().GetReason() {
	case eventsources.ReasonSourceHostFull, eventsources.ReasonSourceHostUnavailable:
		whys = append(whys, telemetry.ESUnappliedWaitingForRoom)
	case eventsources.ReasonSourceRestarting:
		whys = append(whys, telemetry.ESUnappliedRetrying)
	}
	switch h := st.GetHandover(); {
	case h.GetState() == orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED:
		whys = append(whys, telemetry.ESUnappliedBlocked)
	case h != nil:
		whys = append(whys, telemetry.ESUnappliedHandoverPending)
	case st.GetReason() == eventsources.ReasonNotConverged:
		whys = append(whys, telemetry.ESUnappliedNotConverged)
	}
	return whys
}
