package orker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/task"
)

// A cordon stops one Orker taking new work while leaving everything in flight
// alone (docs/DEPLOY.md "Removing an Orker safely: cordon and drain"). It has
// three effects on three different SDK seams, because the three kinds of
// intake are three different pollers:
//
//   - ordinary tasks on the pool channel: the task worker's activity slot
//     supplier (cordonSlotSupplier) refuses to reserve, so its pollers stop
//     polling;
//   - new pins: an activity interceptor refuses the SDK's session creation
//     activity with a RETRYABLE error, so the SDK re-queues the creation for
//     another host;
//   - members of an already-open pin: nothing — the session activity worker
//     has its own, plain slot supplier and the interceptor passes ExecuteTask
//     through.
//
// An operator's cordon and a store outage's (store_watch.go) are two causes of
// one state, and use these same seams. The state lives in this process and
// nowhere else. A restarted Orker is ready.

// CordonCause is one reason an Orker holds its cordon, and since when.
type CordonCause struct {
	Reason string
	Since  time.Time
}

// StoppingCause is the cordon an Orker sets itself on its first stop signal:
// since when, and when its stop grace ends.
type StoppingCause struct {
	Since       time.Time
	GraceEndsAt time.Time
}

// stoppingReason is how a refusal names the stopping cause.
const stoppingReason = "the orker is stopping"

// Cordon is one Orker's process-local cordon. It is the only place the flag
// exists: not on disk, not in the bucket, not in the engine.
//
// Three causes hold it independently: an operator's (Set, Clear), a store
// outage the Orker found itself (SetStoreOutage, ClearStoreOutage,
// store_watch.go), and the Orker's own stop (SetStopping), which only the
// process's exit ends. The Orker is cordoned while any holds, and no cause's
// clearing touches another.
type Cordon struct {
	mu       sync.Mutex
	operator *CordonCause
	outage   *CordonCause
	stopping *StoppingCause
	// profiles holds while any profile cause does (profile_state.go): a
	// drift until the process exits, an unavailable profile until its
	// checks pass again.
	profiles *CordonCause
	// stuck is the stuck-service cause (docs/ORKER_SERVICE_CONTRACT.md): a
	// service container not gone a minute after its SIGKILL. It holds until
	// the container is gone, and the next boot sets it again when its reap
	// cannot remove one.
	stuck *CordonCause
	// credential is the credential-refused cause (e63-design.md §4.3): the
	// engine refused this Orker's credential at its pool at three periodic
	// checks in a row. It holds until three good checks in a row.
	credential *CordonCause
	// changed is closed and replaced whenever the last cause clears, so a
	// blocked slot reservation wakes without polling.
	changed chan struct{}
}

// NewCordon returns a clear cordon: the state every Orker boots into.
func NewCordon() *Cordon {
	return &Cordon{changed: make(chan struct{})}
}

// Set sets the operator's cordon. Setting an already-set one replaces its
// reason and since.
func (c *Cordon) Set(reason string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.operator = &CordonCause{Reason: reason, Since: now}
}

// Clear clears the operator's cordon and, when no store outage holds, wakes
// every blocked reservation. Clearing a clear one is a no-op.
func (c *Cordon) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.operator == nil {
		return
	}
	c.operator = nil
	c.wakeIfClear()
}

// SetStoreOutage holds the cordon for a store outage. Only the watch calls it,
// once per outage, so its since is the moment the outage was declared.
func (c *Cordon) SetStoreOutage(reason string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.outage = &CordonCause{Reason: reason, Since: now}
}

// ClearStoreOutage ends a store outage and, when no operator's cordon holds,
// wakes every blocked reservation. Ending none is a no-op.
func (c *Cordon) ClearStoreOutage() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.outage == nil {
		return
	}
	c.outage = nil
	c.wakeIfClear()
}

// SetStopping holds the cordon for the Orker's own stop, from since until the
// process exits; graceEndsAt is when its stop grace ends. Only the first call
// counts: the stop has one first signal.
func (c *Cordon) SetStopping(since, graceEndsAt time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping == nil {
		c.stopping = &StoppingCause{Since: since, GraceEndsAt: graceEndsAt}
	}
}

// SetProfiles holds the cordon for this Orker's profile causes; only its
// profile state calls it, with the earliest cause's instant. Setting it again
// replaces the reason and keeps the first since.
func (c *Cordon) SetProfiles(reason string, since time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.profiles != nil {
		c.profiles.Reason = reason
		return
	}
	c.profiles = &CordonCause{Reason: reason, Since: since}
}

// ClearProfiles ends the profile cause once no profile holds one and, when no
// other cause holds, wakes every blocked reservation.
func (c *Cordon) ClearProfiles() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.profiles == nil {
		return
	}
	c.profiles = nil
	c.wakeIfClear()
}

// Stopping is the stopping cause, and whether it holds.
func (c *Cordon) Stopping() (StoppingCause, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping == nil {
		return StoppingCause{}, false
	}
	return *c.stopping, true
}

// held reports whether any cause holds. The caller holds the lock.
func (c *Cordon) held() bool {
	return c.operator != nil || c.outage != nil || c.stopping != nil || c.profiles != nil || c.stuck != nil || c.credential != nil
}

// SetCredentialRefused holds the cordon because the engine refuses this
// Orker's credential at its pool; setting it again replaces the reason and
// keeps the first since.
func (c *Cordon) SetCredentialRefused(reason string, since time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.credential != nil {
		c.credential.Reason = reason
		return
	}
	c.credential = &CordonCause{Reason: reason, Since: since}
}

// ClearCredentialRefused ends the credential-refused cause; no other cause
// is touched.
func (c *Cordon) ClearCredentialRefused() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.credential == nil {
		return
	}
	c.credential = nil
	c.wakeIfClear()
}

// CredentialRefused is the credential-refused cause, nil when it does not
// hold.
func (c *Cordon) CredentialRefused() *CordonCause {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.credential == nil {
		return nil
	}
	cause := *c.credential
	return &cause
}

// SetServiceStuck sets the stuck-service cause; setting it again keeps its
// first since.
func (c *Cordon) SetServiceStuck(reason string, since time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stuck == nil {
		c.stuck = &CordonCause{Reason: reason, Since: since}
	}
}

// ClearServiceStuck ends the stuck-service cause once no stuck container
// is left; no other cause is touched.
func (c *Cordon) ClearServiceStuck() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stuck == nil {
		return
	}
	c.stuck = nil
	c.wakeIfClear()
}

// ServiceStuck is the stuck-service cause, nil when it does not hold.
func (c *Cordon) ServiceStuck() *CordonCause {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stuck == nil {
		return nil
	}
	cause := *c.stuck
	return &cause
}

// wakeIfClear wakes the blocked reservations once no cause holds. The caller
// holds the lock.
func (c *Cordon) wakeIfClear() {
	if c.held() {
		return
	}
	close(c.changed)
	c.changed = make(chan struct{})
}

// State is (cordoned, reason, since) as one read under the lock: whether any
// cause holds, and the one a refusal should name, the operator's first.
func (c *Cordon) State() (bool, string, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.operator != nil:
		return true, c.operator.Reason, c.operator.Since
	case c.outage != nil:
		return true, c.outage.Reason, c.outage.Since
	case c.profiles != nil:
		return true, c.profiles.Reason, c.profiles.Since
	case c.stuck != nil:
		return true, c.stuck.Reason, c.stuck.Since
	case c.credential != nil:
		return true, c.credential.Reason, c.credential.Since
	case c.stopping != nil:
		return true, stoppingReason, c.stopping.Since
	}
	return false, "", time.Time{}
}

// Causes is each cause as one read under the lock, nil where it does not hold.
func (c *Cordon) Causes() (operator, storeOutage *CordonCause) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.operator != nil {
		cause := *c.operator
		operator = &cause
	}
	if c.outage != nil {
		cause := *c.outage
		storeOutage = &cause
	}
	return operator, storeOutage
}

// Wait blocks until no cause holds the cordon or ctx is done, returning
// ctx.Err() in the second case. The SDK passes the worker's own context to ReserveSlot
// and treats context.Canceled as a quiet stop, so worker.Stop never hangs on a
// cordoned Orker.
func (c *Cordon) Wait(ctx context.Context) error {
	for {
		c.mu.Lock()
		cordoned, changed := c.held(), c.changed
		c.mu.Unlock()
		if !cordoned {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ------------------------------------------------------------- slot supplier

// DefaultMaxConcurrent is orker.max_concurrent's default: how many tasks one
// Orker runs at once (docs/DEPLOY.md §1, "Sizing an Orker's task ceiling").
//
// It is a sizing decision, not the Temporal SDK's 1000: a task that requests
// nothing gets orker.resources.default_cpu (1) and default_memory (1Gi), so 16
// is what a modest 16-CPU, 64 GiB host can actually run at once. The SDK's
// 1000 capped nothing a real host could run — an unbounded fan-out took every
// item onto whichever Orker polled first and failed them OOMKilled rather
// than leaving them queued for the pool. Larger hosts raise it explicitly.
const DefaultMaxConcurrent = 16

// DefaultMaxPins is orker.pins.max_concurrent unset: one pin at a time, so a
// pool of Orkers that set nothing can run a document that pins
// (docs/DEPLOY.md §1). 0 hosts none and starts no session worker.
const DefaultMaxPins = 1

// MaxConcurrentVar is orker.max_concurrent's environment variable.
const MaxConcurrentVar = "ORK_ORKER_MAX_CONCURRENT"

// TaskPollers is how many polls the task worker keeps outstanding on its
// pool's channel: the SDK's own default, set explicitly because a count left
// at the default is the SDK's signal to auto-enrol the worker in poller
// autoscaling when the Temporal namespace advertises it (go.temporal.io/sdk
// internal_worker.go, v1.50.0). An autoscaled worker decides for itself how
// many polls to hold, and every poll reserves a slot before it is sent, so an
// Orker's reservations would follow a server setting nobody chose for them. A
// pin host's session activity worker takes the same poller behaviour.
const TaskPollers = 2

// sdkDefaultSlots is the SDK's own default for every other supplier the tuner
// must name (go.temporal.io/sdk/internal/internal_worker.go, v1.50.0).
const sdkDefaultSlots = 1000

// cordonSlotSupplier wraps the ordinary fixed-size supplier and refuses to
// reserve while cordoned. Only the task worker's ACTIVITY supplier is wrapped;
// the session activity supplier is a plain fixed-size supplier, so an open
// pin's members are never blocked.
type cordonSlotSupplier struct {
	inner  worker.SlotSupplier
	cordon *Cordon
}

var _ worker.SlotSupplier = (*cordonSlotSupplier)(nil)

// ReserveSlot is called before every poll. A poller that cannot reserve does
// not poll, and a poller that does not poll is handed no task.
//
// A reservation can wait on the inner supplier for a free slot while the
// cordon lands. A slot granted then is given back and the reservation waits on
// the cordon again, so a cordoned Orker polls for nothing past the polls it
// already had open.
func (s *cordonSlotSupplier) ReserveSlot(ctx context.Context, info worker.SlotReservationInfo) (*worker.SlotPermit, error) {
	for {
		if err := s.cordon.Wait(ctx); err != nil {
			return nil, err
		}
		permit, err := s.inner.ReserveSlot(ctx, info)
		if err != nil {
			return nil, err
		}
		// A declared capacity's ledger refuses a grant once cordoned by
		// itself (capacity.go), and reads the permit it is given back; the
		// fixed-size supplier's release ignores what it is given.
		if _, ledger := s.inner.(*capacitySlotSupplier); ledger {
			return permit, nil
		}
		if cordoned, _, _ := s.cordon.State(); !cordoned {
			return permit, nil
		}
		s.inner.ReleaseSlot(nil)
	}
}

// TryReserveSlot is the eager-dispatch path; a cordoned Orker takes nothing
// eagerly either.
func (s *cordonSlotSupplier) TryReserveSlot(info worker.SlotReservationInfo) *worker.SlotPermit {
	if cordoned, _, _ := s.cordon.State(); cordoned {
		return nil
	}
	return s.inner.TryReserveSlot(info)
}

func (s *cordonSlotSupplier) MarkSlotUsed(info worker.SlotMarkUsedInfo) { s.inner.MarkSlotUsed(info) }
func (s *cordonSlotSupplier) ReleaseSlot(info worker.SlotReleaseInfo)   { s.inner.ReleaseSlot(info) }
func (s *cordonSlotSupplier) MaxSlots() int                             { return s.inner.MaxSlots() }

// WorkerTuner is the task worker's Tuner: the SDK's default fixed sizes
// everywhere except the activity supplier, which is this Orker's configured
// ceiling (Options.MaxConcurrent — the same number DescribeOrker reports) and
// is wrapped by the cordon.
func (a *Activities) WorkerTuner() (worker.WorkerTuner, error) {
	if a.capacity != nil {
		return a.tuner(int(a.maxConc), &a.capacity.channelLedger)
	}
	return a.tuner(int(a.maxConc), nil)
}

// SourceWorkerTuner is WorkerTuner of the worker that polls the source channel:
// its activity slots are the instances this Orker hosts at once.
func (a *Activities) SourceWorkerTuner() (worker.WorkerTuner, error) {
	if a.capacity != nil {
		return a.tuner(a.sourceHost.MaxInstances, a.capacity.source)
	}
	return a.tuner(a.sourceHost.MaxInstances, nil)
}

// SourceWorkerOptions is base made the source worker's: it runs no workflow, keeps
// one poll, and has the cordon's slots and interceptor, as the task worker has.
func (a *Activities) SourceWorkerOptions(base worker.Options) (worker.Options, error) {
	tuner, err := a.SourceWorkerTuner()
	if err != nil {
		return worker.Options{}, err
	}
	base.DisableRegistrationAliasing, base.DisableWorkflowWorker = true, true
	base.MaxConcurrentActivityTaskPollers = 1
	base.Identity, base.Tuner = a.dispatcher.OrkerID, tuner
	base.Interceptors = []interceptor.WorkerInterceptor{a.WorkerInterceptor()}
	return base, nil
}

// tuner is a worker's Tuner with slots for activities, over the ledger of the
// channel it polls where this Orker declares a capacity. A declared capacity
// replaces the fixed count with the ledger, which holds both the count and the
// capacity (capacity.go).
func (a *Activities) tuner(slots int, ch *channelLedger) (worker.WorkerTuner, error) {
	fixed := func(n int) (worker.SlotSupplier, error) { return worker.NewFixedSizeSlotSupplier(n) }
	workflowSlots, err := fixed(sdkDefaultSlots)
	if err != nil {
		return nil, err
	}
	activitySlots, err := fixed(slots)
	if err != nil {
		return nil, err
	}
	if ch != nil {
		activitySlots = &capacitySlotSupplier{c: a.capacity, ch: ch, cordon: a.cordon}
	}
	localSlots, err := fixed(sdkDefaultSlots)
	if err != nil {
		return nil, err
	}
	nexusSlots, err := fixed(sdkDefaultSlots)
	if err != nil {
		return nil, err
	}
	sessionSlots, err := fixed(sdkDefaultSlots)
	if err != nil {
		return nil, err
	}
	return worker.NewCompositeTuner(worker.CompositeTunerOptions{
		WorkflowSlotSupplier:        workflowSlots,
		ActivitySlotSupplier:        &cordonSlotSupplier{inner: activitySlots, cordon: a.cordon},
		LocalActivitySlotSupplier:   localSlots,
		NexusSlotSupplier:           nexusSlots,
		SessionActivitySlotSupplier: sessionSlots,
	})
}

// ---------------------------------------------------------------- interceptor

// sessionCreationActivityName is the SDK's internal name for the activity that
// opens a session (go.temporal.io/sdk/internal/session.go:113, v1.50.0). It is
// unexported there, so it is spelled here and pinned by
// TestIntegration_ACordonedPinHostOpensNoNewPinAndKeepsItsOpenOne, which fails
// the day the SDK renames it — the same footing docs/DEPLOY.md gives the
// `__internal_session_creation` queue suffix.
const sessionCreationActivityName = "internalSessionCreationActivity"

// ReasonOrkerCordoned is the reason a cordoned host refuses to open a pin
// with. Retryable: the SDK re-queues the creation for another host.
const ReasonOrkerCordoned = task.ReasonOrkerCordoned

// ReasonOrkerCordonInvalid refuses a CordonOrker input that could not have
// passed the API boundary: a cordon without a reason, or a reason that is too
// long or carries a control character. ContractViolation: never retried.
const ReasonOrkerCordonInvalid = "ORKER_CORDON_INVALID"

// cordonPinRefusalAttempts bounds the ping-pong when EVERY host that polls the
// creation channel refuses: past this many attempts the refusal is
// non-retryable and the pin fails PIN_UNAVAILABLE. 45 attempts at the SDK's
// backoff (1s × 1.1ⁿ⁻¹, capped at 10s: ≈98 s over the first 25, then 20 × 10 s)
// is ≈ 5 minutes — the default of engine.pin_creation_timeout — so, at that
// default, an all-cordoned pool fails a pin in the same time a saturated one
// does. The bound is the Orker's own: a cordoned host takes each creation
// attempt at once and refuses it, so the engine's creation wait never runs
// out, and the pin fails after about five minutes whatever the deployment
// sets engine.pin_creation_timeout to (docs/DEPLOY.md, "Removing an Orker
// safely: cordon and drain").
// TestCordonRefusalBound_MatchesThePinCreationTimeout sums the backoff and
// pins the number.
const cordonPinRefusalAttempts = 45

// refusePinCreation decides one creation attempt: whether a host refuses it,
// and if so whether the SDK may retry it elsewhere.
func refusePinCreation(cordoned bool, attempt int32) (refuse, retryable bool) {
	if !cordoned {
		return false, false
	}
	return true, attempt <= cordonPinRefusalAttempts
}

// WorkerInterceptor is installed on the task worker. It sees every activity of
// the process by name — the pool channel's and the session's — so it both
// counts (running_tasks, open_pins) and refuses new pins while cordoned.
func (a *Activities) WorkerInterceptor() interceptor.WorkerInterceptor {
	return &cordonWorkerInterceptor{a: a}
}

type cordonWorkerInterceptor struct {
	interceptor.WorkerInterceptorBase
	a *Activities
}

func (w *cordonWorkerInterceptor) InterceptActivity(
	_ context.Context,
	next interceptor.ActivityInboundInterceptor,
) interceptor.ActivityInboundInterceptor {
	i := &cordonActivityInterceptor{a: w.a}
	i.Next = next
	return i
}

type cordonActivityInterceptor struct {
	interceptor.ActivityInboundInterceptorBase
	a *Activities
}

func (i *cordonActivityInterceptor) ExecuteActivity(
	ctx context.Context,
	in *interceptor.ExecuteActivityInput,
) (result interface{}, err error) {
	info := activity.GetInfo(ctx)
	switch info.ActivityType.Name {
	case task.ActivityExecuteTask:
		// A task an open poll still delivers to a stopping Orker runs here in
		// flight, as any cordon's does: at most one per poller, within the
		// grace. Once the grace has ended, the stop's
		// registry hands it back before it starts (stop.go).
		// The running_tasks measurement, taken at the SDK seam so a test
		// Orker's own ExecuteTask is counted exactly as the shipped one is.
		i.a.running.add()
		defer i.a.running.done()
		// The attempt's stage, entered first, so this Orker's stop sees
		// every attempt it admitted (stop.go).
		stage := i.a.stops.admit()
		defer i.a.stops.leave(stage)
		// Deferred last, so it runs first: the result is owed before
		// running_tasks falls, so a stop that sees this Orker idle already
		// sees the result the SDK has yet to send (owed_reports.go). It runs
		// for a refused admission and a panic too, which the SDK reports.
		// succeeded is set only by a return without error: a panic unwinds
		// with err still nil, and is a failure.
		succeeded := false
		defer func() { i.a.oweReport(ctx, info, err, succeeded) }()
		admission, err := i.a.admitTask(info.TaskQueue, in)
		if err != nil {
			return nil, err
		}
		defer admission.Done()
		result, err = i.Next.ExecuteActivity(withStage(withAdmission(ctx, admission), stage), in)
		succeeded = err == nil
		return result, err
	case task.ActivityIndexEachLines:
		// The line indexer of a fan-out over an artifact's lines runs no
		// container but holds an activity slot like a task (AGENTS.md §5):
		// counted as running, so a stopping Orker and a drain wait for it,
		// and admitted with its fixed reservation, so an Orker at capacity
		// does not take it.
		i.a.running.add()
		defer i.a.running.done()
		admission, err := i.a.admit(info.TaskQueue, indexEachLinesRequest(i.a.dispatcher.Policy))
		if err != nil {
			return nil, err
		}
		defer admission.Done()
		return i.Next.ExecuteActivity(ctx, in)
	case task.ActivityHostEventSource:
		// Its result is owed as a task's is, so a stopping Orker does not exit
		// with it unsent; it writes no commit, so it is never remembered as a
		// success.
		i.a.instances.add()
		defer i.a.instances.done()
		defer func() { i.a.oweReport(ctx, info, err, false) }()
		admission, err := i.a.admitInstance(info.TaskQueue, in)
		if err != nil {
			return nil, err
		}
		defer admission.Done()
		return i.Next.ExecuteActivity(withAdmission(ctx, admission), in)
	case sessionCreationActivityName:
	default:
		// Anything else: admitUnsized.
		admission, err := i.a.admitUnsized(info.TaskQueue)
		if err != nil {
			return nil, err
		}
		defer admission.Done()
		return i.Next.ExecuteActivity(ctx, in)
	}

	// A pin's creation activity returns when its pin closes, and the SDK then
	// reports it like any attempt's result: owed until the cluster answers,
	// so a pin host that stops idle does not exit with it unsent. It writes
	// no commit, so it is never remembered as a success (owed_reports.go).
	defer func() { i.a.oweReport(ctx, info, err, false) }()
	if stopping, ok := i.a.cordon.Stopping(); ok {
		return nil, i.a.refuseStoppingPinCreation(stopping, info)
	}
	cordoned, reason, _ := i.a.cordon.State()
	if refuse, retryable := refusePinCreation(cordoned, info.Attempt); refuse {
		id := i.a.dispatcher.OrkerID
		i.a.dispatcher.logger().Info("pin creation refused: orker is cordoned",
			"run_id", info.WorkflowExecution.ID, "attempt", info.Attempt, "reason", reason)
		if retryable {
			return nil, temporal.NewApplicationError(fmt.Sprintf(
				"orker %s is cordoned (%s) and opens no new pin; the pin's creation is retried on another host",
				id, reason), ReasonOrkerCordoned)
		}
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"orker %s is cordoned (%s) and opens no new pin; %d creation attempts were refused, "+
				"so no Orker of this pool could open the pin",
			id, reason, info.Attempt-1), ReasonOrkerCordoned, nil)
	}

	// Accepted. The creation activity blocks for the whole life of the
	// session (it heartbeats until the session completes), so the entry is
	// held exactly as long as the pin is open.
	key := info.ActivityID + "\x00" + info.WorkflowExecution.RunID
	i.a.pins.add(key, info.WorkflowExecution.ID, time.Now())
	defer i.a.pins.remove(key)
	return i.Next.ExecuteActivity(ctx, in)
}

// The bounds of a stopping pin host's refusal of a pin's creation. The SDK's
// creation poller cannot be stopped alone, so it keeps polling until the
// worker stops, and every creation that reaches a stopping pin host is
// refused: retryably, 5 s apart, within 45 refusals (cordonPinRefusalAttempts,
// about 4 minutes at that spacing), while the creation is younger than 5
// minutes and the grace has not ended, the grace counting at least 15 s so a creation that reaches a host
// stopping with no grace is retried on another pin host rather than failing at
// once; then finally.
const (
	stoppingPinRetryDelay = 5 * time.Second
	stoppingPinWindow     = 5 * time.Minute
	stoppingPinFloor      = 15 * time.Second
)

// stoppingPinRefusal decides whether a stopping pin host's refusal of a pin's
// creation lets the SDK retry it, and when it does not, which bound ended the
// retries. scheduled is the creation's original schedule
// (activity.Info.ScheduledTime, unchanged across its retries); zero counts
// from the first signal.
func stoppingPinRefusal(stopping StoppingCause, now, scheduled time.Time, attempt int32) (retryable bool, why string) {
	if attempt > cordonPinRefusalAttempts {
		return false, fmt.Sprintf("its creation was refused %d times", cordonPinRefusalAttempts)
	}
	if scheduled.IsZero() {
		scheduled = stopping.Since
	}
	if !now.Before(scheduled.Add(stoppingPinWindow)) {
		return false, "five minutes have passed since its creation was scheduled"
	}
	graceEnds := stopping.GraceEndsAt
	if floor := stopping.Since.Add(stoppingPinFloor); graceEnds.Before(floor) {
		graceEnds = floor
	}
	if !now.Before(graceEnds) {
		return false, "its stop grace has ended"
	}
	return true, ""
}

// refuseStoppingPinCreation is a stopping pin host's refusal of a pin's
// creation, which never opens a pin.
func (a *Activities) refuseStoppingPinCreation(stopping StoppingCause, info activity.Info) error {
	id := a.dispatcher.OrkerID
	retryable, why := stoppingPinRefusal(stopping, time.Now(), info.ScheduledTime, info.Attempt)
	a.dispatcher.logger().Info("pin creation refused: orker is stopping",
		"run_id", info.WorkflowExecution.ID, "attempt", info.Attempt, "retryable", retryable, "final_because", why)
	if retryable {
		return temporal.NewApplicationErrorWithOptions(fmt.Sprintf(
			"orker %s is stopping and opens no new pin; the pin's creation is retried on another host", id),
			ReasonOrkerCordoned, temporal.ApplicationErrorOptions{NextRetryDelay: stoppingPinRetryDelay})
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(
		"orker %s is stopping and opens no new pin, and no other pin host of this pool opened it: %s",
		id, why), ReasonOrkerCordoned, nil)
}

// admit admits one activity against the declared capacity, if there is one.
// A refusal is the attempt's failure, already in the shape the engine reads.
func (a *Activities) admit(queue string, request amount) (*Admission, error) {
	if a.capacity == nil {
		return nil, nil
	}
	admission, err := a.capacity.admit(a.polledOn(queue), request)
	return admission, a.refusedBeforeRead(err)
}

// polledOn is the ledger of the channel an activity was polled on; nil for one
// whose polls reserve nothing, a pin's.
func (a *Activities) polledOn(queue string) *channelLedger {
	switch {
	case queue == a.taskQueue:
		return &a.capacity.channelLedger
	case queue == a.sourceQueue:
		return a.capacity.source
	}
	return nil
}

// admitUnsized admits an activity of no request this Orker can read. On the
// pool's channel that is DescribeOrker, which runs no container: its permit's
// reservation is trimmed to nothing. One of the source channel keeps its
// permit's, because what it runs is not known. A pin's holds no permit.
func (a *Activities) admitUnsized(queue string) (*Admission, error) {
	if a.capacity == nil {
		return nil, nil
	}
	switch ch := a.polledOn(queue); ch {
	case nil:
		return nil, nil
	case a.capacity.source:
		return a.admit(queue, ch.ceiling)
	default:
		return a.admit(queue, amount{})
	}
}

// admitInstance is admit for an attempt of an event source's instance: the
// request its input names, or its whole poll where that does not read or is more,
// which its own check then says.
func (a *Activities) admitInstance(queue string, in *interceptor.ExecuteActivityInput) (*Admission, error) {
	if a.capacity == nil || len(in.Args) != 1 {
		return a.admitUnsized(queue)
	}
	input, ok := in.Args[0].(*orkstackv1.HostEventSourceInput)
	if !ok {
		return a.admitUnsized(queue)
	}
	request, err := instanceRequest(input.GetResources().GetCpu(), input.GetResources().GetMemory())
	if ch := a.polledOn(queue); err != nil || request == (amount{}) || ch == nil || request.exceeds(ch.ceiling) {
		return a.admitUnsized(queue)
	}
	return a.admit(queue, request)
}

// admitTask is admit for an ExecuteTask attempt: its resolved request, where
// the interceptor can read it. An input it cannot read (a sealed run's, which
// only ExecuteTaskRaw opens, or one that will not decode) is admitted unknown.
func (a *Activities) admitTask(queue string, in *interceptor.ExecuteActivityInput) (*Admission, error) {
	if a.capacity == nil {
		return nil, nil
	}
	if input := readTaskInput(in); input != nil {
		return a.admit(queue, executeTaskRequest(a.dispatcher.Policy, input))
	}
	if len(in.Args) != 1 || !isRawValue(in.Args[0]) {
		// Nothing in this release: the registration and this reader disagree,
		// and every task would hold its whole poll until it is resolved.
		a.dispatcher.logger().Error("a task's input reached the interceptor in a form it does not read; its whole poll is reserved",
			"arguments", len(in.Args), "type", fmt.Sprintf("%T", slices.Concat(in.Args, []any{nil})[0]))
	}
	admission, err := a.capacity.admitUnknown(a.polledOn(queue))
	return admission, a.refusedBeforeRead(err)
}

// refusedBeforeRead is a refusal of the interceptor's own, which holds
// nothing of the run: an Orker that seals marks it as such, so its converter
// writes it as it is (payloadFailure).
func (a *Activities) refusedBeforeRead(err error) error {
	err = admissionError(err)
	if err == nil || a.taskKeys == nil {
		return err
	}
	return payloadcrypt.Keyless(err)
}

// admissionError is the ledger's refusal as the engine reads an attempt's
// failure.
func admissionError(err error) error {
	var failure *Failure
	if errors.As(err, &failure) {
		return failure.TemporalError()
	}
	return err
}

func isRawValue(arg any) bool {
	_, ok := arg.(converter.RawValue)
	return ok
}

// readTaskInput is the attempt's input where it needs no key to read, nil
// otherwise. The activity is registered with its argument raw
// (RegisterTaskActivities), so the SDK decodes nothing.
func readTaskInput(in *interceptor.ExecuteActivityInput) *orkstackv1.ExecuteTaskInput {
	if len(in.Args) == 0 {
		return nil
	}
	switch arg := in.Args[0].(type) {
	case *orkstackv1.ExecuteTaskInput:
		return arg
	case converter.RawValue:
		if arg.Payload() == nil || payloadcrypt.IsSealed(arg.Payload()) {
			return nil
		}
		input, err := decodeTaskInput(arg.Payload())
		if err != nil {
			return nil
		}
		return input
	}
	return nil
}

// indexEachLinesReservation is the line indexer's fixed request: one core and
// 64 MiB, its read buffer and one line many times over (docs/DEPLOY.md, "The
// line indexer").
var indexEachLinesReservation = amountOf(1, 64<<20)

// indexEachLinesRequest is the indexer's reservation, capped by the pool's
// per-task cap so the ledger can always admit what it reserved before the
// poll (the admission mismatch branch never applies to it).
func indexEachLinesRequest(policy SecurityPolicy) amount {
	request := indexEachLinesReservation
	if ceiling, err := policy.ceiling(); err == nil {
		if ceiling.milli > 0 {
			request.milli = min(request.milli, ceiling.milli)
		}
		if ceiling.bytes > 0 {
			request.bytes = min(request.bytes, ceiling.bytes)
		}
	}
	return request
}

// executeTaskRequest is what an ExecuteTask attempt reserves: its resolved
// request, or nothing for a request the policy refuses, because such an
// attempt starts no container here: it adopts a committed result, reuses a
// memo hit, or fails RESOURCE_REQUEST_REFUSED before any container exists.
func executeTaskRequest(policy SecurityPolicy, input *orkstackv1.ExecuteTaskInput) amount {
	return amountFromProto(policy.ReservedResources(input.GetResources()))
}

// ---------------------------------------------------------------- open pins

// openPins is the set of sessions this Orker has accepted and not completed,
// keyed by the creation activity (one entry per session, even when one run
// opens two pins here) and carrying the run that asked.
type openPins struct {
	mu      sync.Mutex
	entries map[string]openPin
	// zero is closed when the set empties, and replaced when it leaves empty.
	zero chan struct{}
}

type openPin struct {
	runID string
	since time.Time
}

func newOpenPins() *openPins { return &openPins{entries: map[string]openPin{}} }

func (p *openPins) add(key, runID string, since time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.entries) == 0 {
		p.zero = make(chan struct{})
	}
	p.entries[key] = openPin{runID: runID, since: since}
}

func (p *openPins) remove(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.entries[key]; !ok {
		return
	}
	delete(p.entries, key)
	if len(p.entries) == 0 {
		close(p.zero)
	}
}

// count is how many pins are open.
func (p *openPins) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}

// idle is closed once no pin is open: already, or when the last one closes.
func (p *openPins) idle() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.entries) == 0 {
		return closedChan
	}
	return p.zero
}

// snapshot is every open pin, ordered by run id then since.
func (p *openPins) snapshot() []openPin {
	p.mu.Lock()
	out := make([]openPin, 0, len(p.entries))
	for _, entry := range p.entries {
		out = append(out, entry)
	}
	p.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].runID != out[j].runID {
			return out[i].runID < out[j].runID
		}
		return out[i].since.Before(out[j].since)
	})
	return out
}

// describePins renders the open pins, decorating each with its directory's
// lease when one exists. The count is the interceptor's; the directory only
// decorates it, so a session no member has reached yet is still counted.
//
// A run that opened two pins on this Orker has two sessions and two leases
// under one run id; they are paired in order (sessions by since, leases by
// expiry), which is exact for the count and best-effort for which name goes
// with which since.
func (a *Activities) describePins() []*orkstackv1.OpenPin {
	open := a.pins.snapshot()
	if len(open) == 0 {
		return nil
	}
	leases, err := ListOpenPinLeases(a.dispatcher.WorkRoot)
	if err != nil {
		a.dispatcher.logger().Warn("describe orker: list pin leases", "error", err)
	}
	byRun := map[string][]PinLeaseInfo{}
	for _, lease := range leases {
		byRun[lease.RunID] = append(byRun[lease.RunID], lease)
	}
	for runID := range byRun {
		sort.Slice(byRun[runID], func(i, j int) bool {
			return byRun[runID][i].ExpiresAt.Before(byRun[runID][j].ExpiresAt)
		})
	}
	pins := make([]*orkstackv1.OpenPin, 0, len(open))
	for _, entry := range open {
		pin := &orkstackv1.OpenPin{RunId: entry.runID, Since: timestamppb.New(entry.since)}
		if queue := byRun[entry.runID]; len(queue) > 0 {
			pin.Pin = queue[0].Pin
			pin.ExpiresAt = timestamppb.New(queue[0].ExpiresAt)
			byRun[entry.runID] = queue[1:]
		}
		pins = append(pins, pin)
	}
	return pins
}

// ---------------------------------------------------------------- activity

// validateCordonInput is the Orker's defence in depth: the API boundary
// refuses the same input first.
func validateCordonInput(in *orkstackv1.CordonOrkerInput) error {
	if !in.GetCordoned() {
		return nil
	}
	return task.ValidCordonReason(in.GetReason())
}

// CordonOrker sets or clears the operator's cordon on this Orker and answers
// with its state afterwards, which still says cordoned while a store outage
// holds. Registered on the control channel only, so it can never land on a
// different process. Idempotent: setting an already-set cordon replaces the
// reason, clearing a clear one still answers.
func (a *Activities) CordonOrker(ctx context.Context, in *orkstackv1.CordonOrkerInput) (*orkstackv1.DescribeOrkerResult, error) {
	if err := validateCordonInput(in); err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s: %v", ReasonOrkerCordonInvalid, err), ReasonOrkerCordonInvalid, nil)
	}
	logger := a.dispatcher.logger()
	if in.GetCordoned() {
		a.cordon.Set(in.GetReason(), time.Now())
		// An instance takes new work for as long as it runs: it moves.
		evicted := a.evictInstances(ReasonOrkerCordoned, "this Orker is cordoned: "+in.GetReason())
		logger.Info("orker cordoned",
			"reason", in.GetReason(),
			"instances_evicted", evicted,
			"running_tasks", a.running.load(),
			"open_pins", len(a.pins.snapshot()))
	} else {
		operator, outage := a.cordon.Causes()
		a.cordon.Clear()
		if operator != nil {
			_, stopping := a.cordon.Stopping()
			logger.Info("orker uncordoned",
				"was_cordoned_for", time.Since(operator.Since).Round(time.Second),
				"store_outage_holds", outage != nil, "stopping", stopping)
		}
	}
	return a.DescribeOrker(ctx)
}

// Cordon is this Orker's process-local cordon, for cmd/orker and in-process
// test Orkers.
func (a *Activities) Cordon() *Cordon { return a.cordon }
