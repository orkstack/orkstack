package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// SourceStatusReader reads a source's workflow for its status.
// engine.SourceStarter is one.
type SourceStatusReader interface {
	StatusRead(ctx context.Context, sourceID string) (engine.SourceStatusRead, error)
}

// runningStatus is the status of a source that may run: one describe of its
// workflow, its started attempts' confirm records, and whether a source host
// asked for work on its channel lately. A read that failed is said, never
// read as a fact.
func (s *Service) runningStatus(ctx context.Context, src *orkstackv1.EventSource) *orkstackv1.EventSourceStatus {
	if s.sourceStatusOf == nil || s.sourceConfirms == nil {
		return startingStatus(cannotReadRunner)
	}
	read, err := s.sourceStatusOf.StatusRead(ctx, src.GetId())
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("an event source's status could not be read", slog.String("namespace", src.GetNamespace()),
				slog.String("event_source", src.GetName()), slog.String("error", err.Error()))
		}
		return startingStatus(runnerUnread)
	}
	st := s.statusFrom(ctx, src, read, statusInputs{
		confirmed: s.confirmFactOf,
		hosts:     s.sourceHostsPolled,
		releases: func(ctx context.Context) (engine.ReleaseObservation, bool) {
			obs, err := s.releases.ObserveReleases(ctx)
			if err != nil && !errors.Is(err, engine.ErrNotVersioned) {
				s.logger.Warn("whether an event source's release is still routed to could not be read", slog.String("event_source", src.GetName()), slog.String("error", err.Error()))
			}
			return obs, err == nil
		},
	})
	// The one part of a status the reconcile pass's gauge does not derive:
	// it reads the source's receipts (GaugeStates).
	s.markAcceptFailing(ctx, src, st)
	return st
}

// The messages of a running source whose status cannot be derived.
const (
	cannotReadRunner = "this engine cannot read what runs it"
	runnerUnread     = "what runs it could not be read just now"
)

// startingStatus is the status of a source whose runner could not be read.
func startingStatus(message string) *orkstackv1.EventSourceStatus {
	return &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING, Reason: eventsources.ReasonNotConverged,
		Message: message, Pending: -1, Unacknowledged: -1, Redelivered: -1, WaitingConsumers: -1, DeadLetterDepth: -1}
}

// statusInputs are the reads a running source's status takes beside its
// describe: a person's read makes each when asked; the reconcile pass's
// gauge remembers what it may (GaugeStates).
type statusInputs struct {
	confirmed func(ctx context.Context, a artifacts.InstanceAttempt) confirmFact
	hosts     func(ctx context.Context, namespace, queue string) hostFacts
	// releases is one read of the releases; false where it could not be
	// read, or the deployment runs no releases.
	releases func(ctx context.Context) (engine.ReleaseObservation, bool)
}

// statusFrom is a running source's status from one describe of its
// workflow and the reads in: the one derivation a person's read and the
// gauge share. It decides nothing.
func (s *Service) statusFrom(ctx context.Context, src *orkstackv1.EventSource, read engine.SourceStatusRead, in statusInputs) *orkstackv1.EventSourceStatus {
	confirmed := func(index int32, epoch int64, attempt int32) confirmFact {
		return in.confirmed(ctx, artifacts.InstanceAttempt{SourceID: src.GetId(), Index: int(index), Epoch: epoch, Attempt: int(attempt)})
	}
	hosts := map[string]hostFacts{}
	if q := queueOf(read.Carry); q != "" {
		hosts[q] = in.hosts(ctx, src.GetNamespace(), q)
	}
	st := assembleStatus(s.now(), read, confirmed, hosts)
	if s.releases != nil && read.Open && read.Release != "" {
		if obs, ok := in.releases(ctx); ok {
			if st.Handover = statusHandover(read, obs, s.system.BuildID); st.Handover != nil &&
				st.Handover.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED {
				st.Warnings = append(st.Warnings, eventsources.ReasonHandoverPending)
			}
		}
	}
	return st
}

// confirmFactOf is what the store holds of one attempt's confirm record.
func (s *Service) confirmFactOf(ctx context.Context, a artifacts.InstanceAttempt) confirmFact {
	_, found, err := s.sourceConfirms(ctx, a)
	switch {
	case err != nil:
		return confirmUnread
	case found:
		return confirmPresent
	default:
		return confirmAbsent
	}
}

// sourceHostsPolled is whether a source host asked for work on queue in the
// last minute, as the cluster that runs namespace's sources answers it; not
// known where that cannot be read. The service's own resolver holds no probe:
// each cluster's is its binding's (resolverFor).
func (s *Service) sourceHostsPolled(ctx context.Context, namespace, queue string) hostFacts {
	if s.router == nil {
		return hostFacts{}
	}
	binding, err := s.binding(namespace)
	if err != nil {
		return hostFacts{}
	}
	pollers, ok := binding.Pools.(engine.PoolPollers)
	if !ok {
		return hostFacts{}
	}
	polling, err := pollers.PollingOrkers(ctx, queue)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.logger.Warn("whether a source host asks for work could not be read", slog.String("error", err.Error()))
		}
		return hostFacts{}
	}
	return hostFacts{PolledKnown: true, Polled: len(polling) > 0}
}

// acceptFailingWindow is how far back a source's receipts are read for
// ACCEPT_FAILING, and acceptFailingReads how many are read at most.
const (
	acceptFailingWindow = time.Hour
	acceptFailingReads  = 20
	// acceptFailingListed bounds the keys one status reads to find them: a
	// busier hour reads as too busy to tell, and changes nothing.
	acceptFailingListed = 2000
)

// markAcceptFailing reads one state no instance can see from the source's
// receipts of the last hour: a consuming source whose newest delivery that
// was not accepted was given back because accepting it failed, with no
// ACCEPTED after it, reads WAITING with ACCEPT_FAILING and the cause. It is
// for display, never for a decision; a read that fails changes nothing.
func (s *Service) markAcceptFailing(ctx context.Context, src *orkstackv1.EventSource, st *orkstackv1.EventSourceStatus) {
	if s.sourceReceipts == nil || st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE {
		return
	}
	keys, _, err := s.sourceReceipts.ReceiptKeys(ctx, src.GetNamespace(), src.GetId(), artifacts.ReceiptScan{
		NotBefore: s.now().Add(-acceptFailingWindow), Budget: acceptFailingReads, Listed: acceptFailingListed,
		Keep: func(f artifacts.ReceiptKeyFacts) bool {
			return f.Outcome == artifacts.ReceiptAccepted || f.Outcome == artifacts.ReceiptReleased || f.Outcome == artifacts.ReceiptDeadLettered
		}})
	if err != nil {
		s.logger.Warn("an event source's recent receipts could not be read; whether its accepts fail is not shown", slog.String("event_source", src.GetName()), slog.String("error", err.Error()))
		return
	}
	for _, k := range keys {
		if k.Outcome == artifacts.ReceiptAccepted {
			return
		}
		r, err := s.sourceReceipts.ReadReceipt(ctx, k.Key)
		if err != nil {
			s.logger.Warn("an event source's recent receipt could not be read; whether its accepts fail is not shown", slog.String("event_source", src.GetName()), slog.String("error", err.Error()))
			return
		}
		if r.GetReason() == eventsources.ReasonMessageReleasedAcceptFailing || k.Outcome == artifacts.ReceiptDeadLettered && acceptWaits[r.GetCause()] {
			st.State, st.Reason = orkstackv1.EventSourceState_EVENT_SOURCE_STATE_WAITING, eventsources.ReasonAcceptFailing
			st.Message = "every probe passes and accepting a message still fails: " + eventsources.SafeText(r.GetCause(), 256)
			return
		}
	}
}

// acceptWaits are the causes of a wait at the door: a dead letter with one
// was not accepted because accepting failed, not because it was rejected.
var acceptWaits = map[string]bool{"admission": true, "pool": true, "rollout": true, "outage": true, "timeout": true, "engine": true}
