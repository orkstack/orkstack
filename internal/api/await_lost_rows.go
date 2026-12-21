package api

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// resolveRecordedLostRows answers a resolution of a run whose results the
// engine records while its task rows cannot be read (stale rows count as
// none). It writes no record: it reads the run's admission, its resume chain
// once for the scope, and the record by its key, and if a record is on file it
// tells the run of that record. With nothing on file it refuses Unavailable
// and tells nothing.
func (s *Service) resolveRecordedLostRows(ctx context.Context, r awaitResolution, valuesSHA string, resp *orkstackv1.ResolveAwaitResponse) (*orkstackv1.ResolveAwaitResponse, error) {
	if s.awaitRecords == nil || s.awaitChecks == nil {
		return nil, awaitUnavailable("this engine records no resolution; another replica may")
	}
	if r.binding.Starter == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("no run starter configured"))
	}
	spend, ok := s.awaitLimits.TakePrincipal(r.limitKey())
	if !ok {
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("too many requests that resolved nothing; ask again in a minute"))
	}
	resp, recorded, err := s.lostRowsDoor(ctx, r, valuesSHA, resp)
	if recorded || connect.CodeOf(err) == connect.CodeUnavailable {
		spend.Refund()
	}
	return resp, err
}

// lostRowsDoor is E157-D2's rows-free door. It never writes a record.
func (s *Service) lostRowsDoor(ctx context.Context, r awaitResolution, valuesSHA string, resp *orkstackv1.ResolveAwaitResponse) (*orkstackv1.ResolveAwaitResponse, bool, error) {
	d := &awaitDoor{s: s, r: r, valuesSHA: valuesSHA, resp: resp}
	door := awaitDoorOf(r)
	runID := r.run.GetId()
	ns := artifacts.ResolveNamespace(r.run.GetNamespace())
	d.sha = r.start.Plan.Identity.AdmissionSHA256

	// 1. The run's admission, with no deadline to take from a row.
	read, err := s.awaitRecords.ReadAdmission(ctx, ns, runID, d.sha)
	switch {
	case err != nil:
		s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
		return nil, false, awaitRowsRedactedUnavailable(
			fmt.Sprintf("run %q's admission could not be read", runID), "try again", err)
	case read.Answer != artifacts.RecordFound || read.Value.RunID != runID || read.Value.Namespace != ns:
		if s.logger != nil {
			s.logger.Error("a run's admission cannot be used", "namespace", ns, "run", runID, "task", r.taskID,
				"answer", read.Answer)
		}
		s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
		return nil, false, awaitRowsUnavailable("run %q's admission cannot be used (%s); its resolution cannot be recorded",
			runID, read.Answer)
	case read.Value.ValueRecords == 0:
		return nil, false, connect.NewError(connect.CodeFailedPrecondition,
			fmt.Errorf("run %q's admission pins no record format, so no resolution of it can be recorded", runID))
	case !artifacts.WritesRecordFormat(read.Value.ValueRecords):
		return nil, false, awaitUnavailable("run %q expects a record format this replica does not write; a newer replica answers it", runID)
	}
	d.adm = read.Value

	// 2. The scope from the stored resume chain, read once for a root run;
	// a run below a root decides at scope 0 with no chain read.
	d.scopes = identity.Scopes{Resume: 0, Root: r.start.Plan.Identity.RootScope}
	scope := uint64(0)
	if d.adm.RootRunID == "" {
		if s.recordedResults == nil {
			s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
			return nil, false, awaitRowsUnavailable("run %q's resumes could not be read; try again", runID)
		}
		chain, err := s.recordedResults.ResumeChain(ctx, d.adm.Namespace, d.adm.RunID)
		switch {
		case err != nil:
			s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
			return nil, false, awaitRowsRedactedUnavailable(
				fmt.Sprintf("run %q's resumes could not be read", runID), "try again", err)
		case chain.Answer != artifacts.RecordFound:
			s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
			return nil, false, awaitRowsUnavailable("run %q's resumes could not be read; try again", runID)
		}
		if len(chain.Value) > 0 {
			d.scopes.Resume = chain.Value[0].Scope
		}
		scope = identity.DecidingScope(chain.Value, r.taskID)
	}

	// 3. The await's key, and its record by that key.
	d.want = artifacts.RecordWant{
		Kind: orkstackv1.RecordedValuesKind_RECORDED_VALUES_KIND_RESOLUTION, Namespace: d.adm.Namespace,
		RunID: d.adm.RunID, TaskID: r.taskID, Scope: scope, AdmissionSHA256: d.sha,
	}
	key, err := artifacts.RecordKey(artifacts.RecordResolution, d.adm.Namespace, d.adm.RunID, r.taskID, scope)
	if err != nil {
		return nil, false, connect.NewError(connect.CodeInternal, fmt.Errorf("the key of await %q's record: %w", r.taskID, err))
	}
	d.key = key

	recRead, err := d.read(ctx)
	if err != nil {
		s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
		return nil, false, err
	}
	switch recRead.Answer {
	case artifacts.RecordFound:
	case artifacts.RecordNone:
		s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordNone)
		if r.redeliver {
			return nil, false, connect.NewError(connect.CodeFailedPrecondition,
				fmt.Errorf("nothing is on record for await %q of run %q", r.taskID, runID))
		}
		// The run sees nothing, spends no NonesPerAwait, and emits no
		// RESOLUTION_NOT_RECORDED.
		return nil, false, awaitRowsUnavailable("the run's state could not be read, so this answer was not recorded; repeat the same answer later")
	default:
		s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordUnread)
		return nil, false, awaitUnavailable("the record of await %q could not be read; try again", r.taskID)
	}
	found := recRead.Value

	// A record is on file. First ask whether a resume reopened the await;
	// a resume accepted since refuses AWAIT_REOPENED and tells nothing.
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*awaitSettleBound+awaitTellBound)
	defer cancel()
	asking, asked := context.WithTimeout(settleCtx, awaitSettleBound)
	err = d.reopened(asking)
	asked()
	if err != nil {
		s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordFound)
		return nil, false, err
	}

	// The same mayLearn gate as standing: the run is told whatever the
	// caller may learn, and a caller who may not learn it gets the hedged
	// AWAIT_ALREADY_RESOLVED.
	same := r.redeliver
	if !same && d.sameAs(found) {
		learning, learned := context.WithTimeout(settleCtx, awaitSettleBound)
		may, mayErr := d.mayLearn(learning, found.Detail())
		learned()
		if mayErr != nil {
			d.deliverLost(ctx, settleCtx, found)
			s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordFound)
			return nil, false, mayErr
		}
		same = may
	}

	toldAt, told, ended, keyRefused := d.deliverLost(ctx, settleCtx, found)
	s.recordAwaitRowsUnreadable(ctx, door, ns, runID, r.taskID, recordFound)
	if !same {
		msg := fmt.Sprintf("another answer is on record for await %q; whether it came in time is decided by the run", r.taskID)
		if may, err := d.mayRead(settleCtx); err == nil && may {
			msg += fmt.Sprintf(" (by %s at %s)", resolverOf(found.Detail()), found.StoredAt().Format(time.RFC3339))
		}
		return nil, false, awaitRefused(reasonAwaitAlreadyResolved, "%s", msg)
	}
	switch {
	case ended:
		return nil, false, awaitRefused(reasonAwaitRunEnded, "the run ended while this answer was being recorded, and did not take it; "+
			"if the run is resumed, an answer recorded before it ended is taken when what it approved has not changed")
	case keyRefused:
		return nil, false, awaitRowsUnavailable("this replica cannot reach run %q; another replica may; repeat the same answer", runID)
	case !told:
		return nil, false, awaitRowsUnavailable("the run's state could not be read and the run could not be told of the answer on record for await %q; repeat the same answer", r.taskID)
	default:
		return nil, false, awaitRowsUnavailable("the run's state could not be read, so whether the answer on record for await %q came in time could not be checked here; the run was told of it at %s and decides; repeat the same answer for its outcome",
			r.taskID, toldAt.Format(time.RFC3339))
	}
}

// awaitTellFlight is one in-flight lost-rows telling other callers for the
// same pace key wait on.
type awaitTellFlight struct {
	done                    chan struct{}
	toldAt                  time.Time
	told, ended, keyRefused bool
}

// awaitTellCoalescer serializes in-flight tellings by pace key: one caller
// tells the run, other concurrent callers with the same key wait for that
// outcome instead of sending a second Signal.
type awaitTellCoalescer struct {
	mu      sync.Mutex
	flights map[string]*awaitTellFlight
	// onWait, when set by a test, is called when a caller is about to wait
	// for an in-flight telling.
	onWait func()
}

func (s *Service) awaitTellCoalescer() *awaitTellCoalescer {
	s.awaitTellFlightsOnce.Do(func() { s.awaitTellFlights = &awaitTellCoalescer{} })
	return s.awaitTellFlights
}

// deliverLost sends the bare telling of a found record under lost rows,
// paced by successful telling of (run, task, the record's digest): one
// telling per record, replica and ten minutes. A failed attempt does not
// start that interval, so a caller's retry after an outage tells promptly.
// Concurrent callers with the same key coalesce on one flight and send one
// Signal; a waiter whose context ends returns promptly rather than hanging.
func (d *awaitDoor) deliverLost(ctx context.Context, settleCtx context.Context, found *artifacts.RecordedFound) (toldAt time.Time, told, ended, keyRefused bool) {
	paceKey := lostRecordPaceKey(d.r.run.GetId(), d.r.taskID, found.RecordSHA256())
	s := d.s
	limiter := s.awaitTellLimiter()
	group := s.awaitTellCoalescer()
	group.mu.Lock()
	if limiter.Has(paceKey) {
		group.mu.Unlock()
		if s.snapshotObserver != nil {
			s.snapshotObserver.ObserveLogSuppressed(ctx, logSiteAwaitRowsTelling)
		}
		if at, ok := s.awaitTold.last(paceKey); ok {
			return at, true, false, false
		}
		return time.Time{}, false, false, false
	}
	if call, ok := group.flights[paceKey]; ok {
		group.mu.Unlock()
		if group.onWait != nil {
			group.onWait()
		}
		select {
		case <-call.done:
			return call.toldAt, call.told, call.ended, call.keyRefused
		case <-ctx.Done():
			return time.Time{}, false, false, false
		case <-settleCtx.Done():
			return time.Time{}, false, false, false
		}
	}
	call := &awaitTellFlight{done: make(chan struct{})}
	if group.flights == nil {
		group.flights = map[string]*awaitTellFlight{}
	}
	group.flights[paceKey] = call
	group.mu.Unlock()

	tellCtx, cancel := context.WithTimeout(context.WithoutCancel(settleCtx), awaitTellBound)
	defer cancel()
	// Publish the outcome, remove the flight and wake waiters on every path,
	// including a panic in d.deliver: map removal happens under group.mu
	// before done closes, and done closes exactly once here.
	defer func() {
		group.mu.Lock()
		call.toldAt, call.told, call.ended, call.keyRefused = toldAt, told, ended, keyRefused
		delete(group.flights, paceKey)
		close(call.done)
		group.mu.Unlock()
	}()
	toldAt, told, ended, keyRefused = d.deliver(tellCtx, d.bare(), paceKey)
	if told {
		limiter.Remember(paceKey)
	}
	return
}
