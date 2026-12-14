package engine

import (
	"fmt"
	"sync/atomic"

	"go.temporal.io/sdk/workflow"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// Holds: the two reasons a run does not start a ready task, fan-out item,
// child run or pin — never running work, never a wall clock, never a spin.
//
//   - A quiesce holds everything except an open pin's needs-closure, so a
//     generation that has grown past its budget and found no natural idle
//     point reaches one near its hold line (continuation.go).
//   - The in-flight cap holds while something is in flight that will wake
//     the loop (len(inFlight) > 0), so a run never keeps more than its plan's
//     InFlight.Max pending, and never more than the hard stop at all. An open
//     pin's needs-closure is exempt below the hard stop.
//
// A held task stays PENDING with nothing emitted; a held fan-out item stays
// below its fan-out's next. Holding issues no command, so it costs no
// history: it lasts until what is running finishes, bounded by that work's
// own limits. Both are interpreter control flow inside RunWorkflow, never a
// scheduler (AGENTS.md §13).

// InFlightCapChange is the workflow.GetVersion change id of the in-flight
// cap. It is asked LAZILY, the first time the cap would hold: a run that
// never reaches its cap records no marker, and a history recorded before the
// cap replays with DefaultVersion and never holds.
const InFlightCapChange = "run-in-flight-cap"

// holdDispatch reports whether dispatch point id must wait, and records the
// answer on id's row as dispatch_held: set while the in-flight cap or a
// quiesce keeps a ready task, or a fan-out's next items, back, and cleared
// the moment it would dispatch. A pause holds too, and is said by the run's
// pause state instead, so it clears the flag. The flag lives in the run's
// state and snapshot only (settleDispatchHeld): it issues no command, and a
// history recorded before it replays the same commands.
func (s *runState) holdDispatch(ctx workflow.Context, id string, inFlight map[string]workflow.Future) bool {
	held := s.holdsDispatch(ctx, id, inFlight)
	if row := s.taskRuns[id]; row != nil {
		row.DispatchHeld = held && !s.pauseHolds(id)
	}
	return held
}

// holdsBeforeClassify reports whether the hold at the dispatch point of an
// unclassified task id would keep it back whatever its condition says, with
// the same test as the dispatch point's own: a task that holds its
// concurrency slot is in flight already and is not held (workflow.go).
func (s *runState) holdsBeforeClassify(ctx workflow.Context, id string, inFlight map[string]workflow.Future) bool {
	if t := s.taskSlot(id); t != nil && t.held && !s.concWaiting() {
		return false
	}
	return s.holdsDispatch(ctx, id, inFlight)
}

// holdsDispatch is holdDispatch's decision. O(declared pins): livePins is
// counted once per call, and pinClosureAllows is a set lookup, built at most
// once per pass.
func (s *runState) holdsDispatch(ctx workflow.Context, id string, inFlight map[string]workflow.Future) bool {
	if s.pauseHolds(id) {
		return true
	}
	// A run waiting for its concurrency slot again after an unpause starts
	// nothing new until it is granted (waitingForSlot).
	if s.concWaiting() {
		return true
	}
	if s.quiescing && !s.pinClosureAllows(id) {
		s.noteHold(orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_CARRYING_ON)
		return true
	}
	lim := s.plan.InFlight
	if lim == nil || lim.Max <= 0 || len(inFlight) == 0 {
		// N1: a cap hold with nothing in flight could never be released.
		return false
	}
	work := s.inFlightWork(inFlight)
	atCap := work >= int(lim.Max)
	hardStop := lim.HardStop > 0 && s.pendingActivitiesOver(work) >= int(lim.HardStop)
	if !hardStop && (!atCap || s.pinClosureAllows(id)) {
		return false
	}
	if s.version(ctx, InFlightCapChange, 1) < 1 {
		return false
	}
	if !s.capLogged {
		s.capLogged = true
		s.logInfo(ctx, inFlight, "run reached its in-flight cap", "cap", lim.Max)
	}
	s.noteHold(orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_IN_FLIGHT_CAP)
	return true
}

// noteHold records that this pass held work back for hold, for the run's
// snapshot (Run.dispatch_hold). Carrying on outranks the cap: a quiescing
// run holds everything, whatever its cap would allow. It issues no command.
func (s *runState) noteHold(hold orkstackv1.RunDispatchHold) {
	if !s.holdSeen || s.dispatchHold != orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_CARRYING_ON {
		s.dispatchHold = hold
	}
	s.holdSeen = true
}

// dispatchHoldProto is the hold the snapshot publishes. None while the run
// is paused (its pause says why work waits), while its failure handlers run
// (the cap never holds them), once it has finished, and when nothing waits:
// no task or item PENDING and no fan-out with an item due and a slot free.
// Carrying on is published only while the run still quiesces, so a quiesce
// given up or switched past is not published past its own pass. A held cap
// is published as of the last pass; the next pass decides it again.
func (s *runState) dispatchHoldProto() orkstackv1.RunDispatchHold {
	hold := s.dispatchHold
	if hold == orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_CARRYING_ON && !s.quiescing {
		hold = orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_UNSPECIFIED
	}
	if hold == orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_UNSPECIFIED || s.paused() || s.failingPhase || isTerminal(s.status) {
		return orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_UNSPECIFIED
	}
	for _, id := range s.order {
		row := s.taskRuns[id]
		if row.GetStatus() == orkstackv1.Status_STATUS_PENDING || s.fanOutCanDispatch(id) {
			return hold
		}
		for _, item := range row.GetItems() {
			if item.GetStatus() == orkstackv1.Status_STATUS_PENDING {
				return hold
			}
		}
	}
	return orkstackv1.RunDispatchHold_RUN_DISPATCH_HOLD_UNSPECIFIED
}

// inFlightWork is what the cap counts: every activity, item and child run
// the loop waits on, and every pin from its open request to its close (its
// session-creation activity stays pending for the pin's whole life). A run
// with nothing in flight counts 0.
func (s *runState) inFlightWork(inFlight map[string]workflow.Future) int {
	return len(inFlight) + s.livePins() + s.taskSlotsPending()
}

// pendingActivitiesOver is what the cluster counts, given work, the run's
// inFlightWork: that work, the detached item publishes, and the one
// blocking publish an emit may have outstanding. Used only for the hard
// stop.
func (s *runState) pendingActivitiesOver(work int) int {
	return work + len(s.pendingItemPublishes) + 1
}

// livePins counts the pins opening, open, or closing: opened and not yet
// closed.
func (s *runState) livePins() int {
	live := 0
	for _, name := range s.pinOrder {
		if p := s.pins[name]; p.opened && (p.closed == nil || !p.closed.IsReady()) {
			live++
		}
	}
	return live
}

// closingPins counts the pins signalled done whose coroutine has not yet
// released and completed the session.
func (s *runState) closingPins() int {
	closing := 0
	for _, name := range s.pinOrder {
		if p := s.pins[name]; p.doneSent && p.closed != nil && !p.closed.IsReady() {
			closing++
		}
	}
	return closing
}

// openedUnclosedPins counts the pins opened and not yet signalled done.
func (s *runState) openedUnclosedPins() int {
	open := 0
	for _, name := range s.pinOrder {
		if p := s.pins[name]; p.opened && !p.doneSent {
			open++
		}
	}
	return open
}

// pinClosureAllows reports whether id is an unfinished member of an opened
// pin not yet signalled done, or lies in the transitive needs closure of
// such a member. A pin's members may need unpinned tasks, a fan-out (its
// items included) or a composed task between them, so a hold that did not
// let these through would deadlock the pin. The set is rebuilt at most once
// per pass, while any pin is opened and not done; empty otherwise.
func (s *runState) pinClosureAllows(id string) bool {
	if len(s.pinOrder) == 0 {
		return false // a run with no pin has no closure to exempt
	}
	if !s.pinClosureFresh {
		s.rebuildPinClosure()
	}
	return s.pinClosure[id]
}

// rebuildPinClosure builds pinClosureAllows' set: O(the size of the open
// pins' closures). It also lets go of the memoised closure of every member
// that no longer needs one: a member of a pin that closed (or was signalled
// done), and a member that is terminal.
func (s *runState) rebuildPinClosure() {
	if readyLoopProbeForTest != nil {
		readyLoopProbeForTest.closureRebuilds.Add(1)
	}
	s.pinClosureFresh = true
	s.pinClosure = nil
	for _, name := range s.pinOrder {
		p := s.pins[name]
		if !p.opened || p.doneSent {
			for _, member := range p.tasks {
				delete(s.pinMemberClosures, member)
			}
			continue
		}
		for _, member := range p.tasks {
			if isTerminal(s.taskRuns[member].GetStatus()) {
				delete(s.pinMemberClosures, member)
				continue
			}
			if s.pinClosure == nil {
				s.pinClosure = map[string]bool{}
			}
			s.pinClosure[member] = true
			for _, need := range s.pinMemberClosure(member) {
				s.pinClosure[need] = true
			}
		}
	}
}

// pinMemberClosure is an opened pin's member's needs closure, memoised in
// pinMemberClosures until rebuildPinClosure sees the member terminal or its
// pin closed: the one closure a run retains (closureOf).
func (s *runState) pinMemberClosure(member string) []string {
	if closure, ok := s.pinMemberClosures[member]; ok {
		return closure
	}
	if s.pinMemberClosures == nil {
		s.pinMemberClosures = map[string][]string{}
	}
	closure := s.closureOf(member)
	s.pinMemberClosures[member] = closure
	return closure
}

// retainedClosureEntries is the closure entries the run holds between
// passes: its pins' members' memo (closureOf keeps nothing else).
func (s *runState) retainedClosureEntries() int {
	n := 0
	for _, closure := range s.pinMemberClosures {
		n += len(closure)
	}
	return n
}

// fanOutCanDispatch reports whether the fan-out id is expanded, RUNNING, and
// has an item due and a slot free: the state a hold leaves it in.
func (s *runState) fanOutCanDispatch(id string) bool {
	e := s.eaches[id]
	return e != nil && e.expanded && s.taskRuns[id].GetStatus() == orkstackv1.Status_STATUS_RUNNING &&
		(e.next < e.count || len(e.again) > 0) && e.inFlight < e.limit
}

// anyFanOutHeld is heldFanOuts' definition: some expanded RUNNING fan-out
// has an item due and a slot free.
func (s *runState) anyFanOutHeld() bool {
	for _, id := range s.order {
		if s.fanOutCanDispatch(id) {
			return true
		}
	}
	return false
}

// resumeHeldFanOuts dispatches every held fan-out whose next item no hold
// keeps back, then recomputes heldFanOuts. An error returns the fan-out id
// to fail.
func (s *runState) resumeHeldFanOuts(ctx, runCtx workflow.Context, inFlight map[string]workflow.Future) (string, error) {
	for _, id := range s.order {
		if !s.fanOutCanDispatch(id) || s.holdDispatch(ctx, id, inFlight) {
			continue
		}
		if err := s.dispatchItems(ctx, runCtx, id, inFlight); err != nil {
			return id, err
		}
	}
	s.heldFanOuts = s.anyFanOutHeld()
	return "", nil
}

// closureHasReadyWork reports whether an open pin still has work this run
// can start: a ready task, or a fan-out with an item due and a slot free,
// inside an open pin's needs-closure. A ready task outside every closure
// cannot make a member ready — a member's needs are, by definition, in its
// closure — so when this is false every ready task the pin needs was
// dispatched or skipped, and its remaining work is blocked on an open await
// in its closure. The set is rebuilt first: the pass may have changed it.
func (s *runState) closureHasReadyWork() bool {
	s.rebuildPinClosure()
	for _, id := range s.readyTasks() {
		if s.pinClosure[id] {
			return true
		}
	}
	for _, id := range s.order {
		if s.pinClosure[id] && s.fanOutCanDispatch(id) {
			return true
		}
	}
	return false
}

// pinBlockedReason names the open pin that keeps a quiescing run from going
// idle and the await its remaining work waits on, in run vocabulary.
func (s *runState) pinBlockedReason() string {
	for _, name := range s.pinOrder {
		p := s.pins[name]
		if !p.opened || p.doneSent {
			continue
		}
		for _, member := range p.tasks {
			if isTerminal(s.taskRuns[member].GetStatus()) {
				continue
			}
			candidates := append([]string{member}, s.pinMemberClosure(member)...)
			for _, id := range candidates {
				if a := s.awaits[id]; a != nil && a.open {
					return fmt.Sprintf("pin %s waits on await %s", name, id)
				}
			}
		}
		return fmt.Sprintf("pin %s is still open", name)
	}
	return "a pin is still open"
}

// abandonQuiesce is the one structural give-up: an open pin whose remaining
// work waits on an await cannot reach idle until a person resolves it. The
// hold is given up, and not tried again until the run has grown by its
// retry spacing; switchDue stays, so a natural idle point still switches at
// once (right after the pin closes, say). Held work dispatches on the next
// pass.
func (s *runState) abandonQuiesce(ctx workflow.Context, inFlight map[string]workflow.Future, reason string) {
	budget := s.continuationBudget() // the one read of the budget, as every other path
	e, b := s.historyNow(ctx)
	s.quiescing = false
	s.quiesceRetryAt = [2]int64{e + budget.RetryEvents, b + budget.RetryBytes}
	s.gaveUp = reason
	workflow.GetLogger(ctx).Warn("run resumed new tasks: it cannot reach a moment with nothing running",
		s.logFields(ctx, inFlight, "reason", reason)...)
}

// admit remembers that classify said id runs (see the ready loop).
func (s *runState) admit(id string) {
	if s.admitted == nil {
		s.admitted = map[string]bool{}
	}
	s.admitted[id] = true
}

// noteRetained raises maxRetained to n when n is larger.
func (p *readyLoopProbe) noteRetained(n int64) {
	for {
		current := p.maxRetained.Load()
		if n <= current || p.maxRetained.CompareAndSwap(current, n) {
			return
		}
	}
}

// readyLoopProbeForTest is a TEST-ONLY probe, the precedent of
// eachDispatchDescending: when set, it counts classify calls, condition
// evaluations and pin-closure rebuilds, and sees the top of every main-loop
// pass, so TestReadyLoop_HeldTasksCostConstantPerPass can prove a held task
// costs O(1) per pass. Never set in production code.
var readyLoopProbeForTest *readyLoopProbe

// readyLoopProbe is what readyLoopProbeForTest counts and sees. The counters
// are atomic: a test that runs many workflows beside one another under one
// probe (TestHistoryGuard_CompletionsLandingDuringThePassNeverTripTheGuard)
// has each of them count into it.
type readyLoopProbe struct {
	classify, conditions, closureRebuilds atomic.Int64
	// closureEntries is every entry closureOf computed over the run, and
	// maxRetained the most closure entries the run held at the top of a
	// pass (retainedClosureEntries).
	closureEntries, maxRetained atomic.Int64
	pass, selector              func()
	// selectorRun, when set, is called with the run's id as the loop
	// reaches its Selector: its pass is over.
	selectorRun func(runID string)
	// emit, when set, is called with true as an event write starts and
	// false when it returns, so a test can time a pass's workflow code
	// apart from its event writes.
	emit func(start bool)
	// event, when set, is called with the run's id and every event as the
	// workflow numbers it, in workflow code: a test can move its history
	// counters at an exact point of the command stream, whether the event's
	// publish is awaited or detached.
	event func(runID string, event *orkstackv1.Event)
	// outstanding, when set, is called at the top of every main-loop pass
	// with the run's id and the detached publishes the pass counts.
	outstanding func(runID string, publishes int)
}
