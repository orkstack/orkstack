package engine

import (
	"context"
	"strconv"
	"time"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// PassGauges is what one completed walk saw of the sources it described, by
// pool: what an operator's gauges read (events/09 §2.1). A source the walk
// could not see is in none of it.
type PassGauges struct {
	// Instances counts the sources' activities by pool and state:
	// running, pending (scheduled, no source host took it), retrying
	// (scheduled again after a failed attempt) and stopping (a stop asked
	// and not finished). Every state of a pool the walk saw is present,
	// 0 included.
	Instances map[[2]string]int
	// Wanted is how many instances should run, by pool: the sources that
	// are not paused, held or being deleted.
	Wanted map[string]int
	// RevokePending counts the sources whose workflow holds a revoke
	// observation, by pool.
	RevokePending map[string]int
	// UnknownEnds counts the sources whose workflow met an end it did not
	// know in the last day, by pool and reason: the reason where it is one
	// of this engine's own end reasons, else "other".
	UnknownEnds map[[2]string]int
	// HistoryHigh counts the sources whose workflow's history is past twice
	// its budget.
	HistoryHigh int
}

// Instance states, as the gauge names them.
const (
	gaugeRunning  = "running"
	gaugePending  = "pending"
	gaugeRetrying = "retrying"
	gaugeStopping = "stopping"
)

// unknownEndFor is how long an unknown end is reported after it was met.
const unknownEndFor = 24 * time.Hour

// gauges is what the walk saw, at now.
func (w *passWalk) gauges(now time.Time) PassGauges {
	g := PassGauges{Instances: map[[2]string]int{}, Wanted: map[string]int{}, RevokePending: map[string]int{}, UnknownEnds: map[[2]string]int{}}
	for _, s := range w.seen {
		if s.Unseen {
			continue
		}
		g.Wanted[s.Pool] += s.Wants
		for _, state := range []string{gaugeRunning, gaugePending, gaugeRetrying, gaugeStopping} {
			g.Instances[[2]string{s.Pool, state}] += 0
		}
		if s.carry.Revoke != nil {
			g.RevokePending[s.Pool]++
		}
		if !s.Open || s.e == nil {
			continue
		}
		for _, a := range s.e.pending {
			state := gaugeRunning
			switch {
			case a.GetState() == enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED:
				state = gaugeStopping
			case a.GetState() == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED && a.GetAttempt() > 1:
				state = gaugeRetrying
			case a.GetState() == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED:
				state = gaugePending
			}
			g.Instances[[2]string{s.Pool, state}]++
		}
		if u := s.e.now.UnknownEnd; u != nil && now.Sub(u.At) < unknownEndFor {
			reason := "other"
			if _, known := eventsources.LookupInstanceEnd(u.Reason); known {
				reason = u.Reason
			}
			g.UnknownEnds[[2]string{s.Pool, reason}]++
		}
		pin := s.carry.Pinned
		if pin.BudgetEvents > 0 && s.e.now.Events > 2*pin.BudgetEvents || pin.BudgetBytes > 0 && s.e.now.Bytes > 2*pin.BudgetBytes {
			g.HistoryHigh++
		}
	}
	return g
}

// countHosts reads the inventory for the source-host gauge beside the walk,
// never in it: the walk goes on while it reads, a read is begun only while
// none is, and what it counts is handed to Hosts when it ends (nil where the
// inventory could not be read). Run waits for it before it returns.
func (w *passWalk) countHosts(ctx context.Context) {
	if w.Hosts == nil || !w.hostsReading.CompareAndSwap(false, true) {
		return
	}
	w.watchers.Go(func() {
		defer w.hostsReading.Store(false)
		w.Hosts(w.sourceHosts(ctx))
	})
}

// sourceHosts counts the inventory's source hosts by pool, fitness and
// whether they export metrics, as SourceHosts says.
func (w *passWalk) sourceHosts(ctx context.Context) map[[3]string]int {
	if w.Handover == nil || w.Handover.Fleet == nil {
		return nil
	}
	fleet, err := ReadFleet(ctx, w.Handover.Fleet)
	if err != nil {
		if ctx.Err() == nil {
			w.Logger.WarnContext(ctx, "the source hosts could not be counted; their gauge is not reported until a walk can", "error", err)
		}
		return nil
	}
	hosts := map[[3]string]int{}
	for _, o := range fleet {
		host, ok := w.sourceHost(o)
		if !ok {
			continue
		}
		s := o.Described.GetServiceHost()
		hosts[[3]string{host.Pool, strconv.FormatBool(s.GetFit()), strconv.FormatBool(s.GetMetricsExported())}]++
	}
	return hosts
}
