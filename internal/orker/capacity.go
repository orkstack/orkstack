package orker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/quantity"
)

// Capacity admission (docs/DEPLOY.md "Declaring an Orker's capacity").
//
// An Orker that declares a capacity admits no task that would take its
// reservations above it. The mechanism is forced by the Temporal SDK: a
// worker reserves a slot BEFORE it polls, and cannot see a task until it has
// taken it, so the only bound it can hold a poll to is one it knows before
// polling — the per-task cap (orker.resources.max_cpu and max_memory), the
// largest request this Orker runs. So:
//
//   - every poll on the pool's channel reserves the cap, and is granted only
//     while that fits beside everything already reserved;
//   - once the task is in hand, its reservation is trimmed to the task's own
//     resolved request (SecurityPolicy.ReservedResources), and an activity
//     that runs no container (DescribeOrker) to nothing;
//   - what remains is freed when the attempt's container is REMOVED, not when
//     the activity returns: a container whose removal failed still holds its
//     host, and keeps its reservation until a later removal succeeds.
//
// A pinned member is counted but never made to wait. It is taken from its
// pin's own channel, which no capacity can gate without breaking the pin's
// heartbeats or deadlocking two pins (docs/DEPLOY.md), so its request joins
// the ledger on arrival and may push it over capacity; while it stands at or
// over capacity the pool's channel grants no poll, so ordinary work yields
// and the overshoot drains.
//
// The ledger is process-local, exactly as a cordon is: never stored, never
// shared, gone with the process. It is admission, not placement: Temporal
// decides which polling Orker receives a task, and OrkStack never chooses a
// host.

// ReasonResourceAdmissionMismatch fails an attempt whose resolved request is
// larger than the reservation it was polled under, when free capacity cannot
// cover the difference. It cannot happen while every poll reserves the
// per-task cap, which bounds every request this Orker runs; it exists so a
// future change that broke that would fail loudly rather than over-commit.
const ReasonResourceAdmissionMismatch = "RESOURCE_ADMISSION_MISMATCH"

// CapacityCPUVar and CapacityMemoryVar are orker.capacity.cpu and
// orker.capacity.memory: what this Orker admits tasks within. Unset, the
// default, admits by max_concurrent alone.
const (
	CapacityCPUVar    = "ORK_ORKER_CAPACITY_CPU"
	CapacityMemoryVar = "ORK_ORKER_CAPACITY_MEMORY"
)

// CapacityObserver is told what the admission ledger does, for the Orker's
// capacity metrics (internal/telemetry, CapacityMetrics). internal/orker never
// imports OpenTelemetry (AGENTS.md §11), so the seam is a plain interface, as
// PhaseObserver is. The ledger calls it outside its own lock, and every
// method must return at once: telemetry never holds up admission.
type CapacityObserver interface {
	// Watch is called once, when an Orker declaring a capacity builds its
	// ledger, with this Orker's id and a read of the ledger the observer may
	// call whenever it is collected.
	Watch(orkerID string, read func() CapacityReading)
	// PollWaited reports a poll that could not be granted at once and was
	// granted after waiting; bound is what held it when it began to wait,
	// AdmissionBoundCapacity or AdmissionBoundSlots.
	PollWaited(waited time.Duration, bound string)
	// AdmissionRefused reports an attempt refused
	// RESOURCE_ADMISSION_MISMATCH.
	AdmissionRefused()
}

// CapacityReading is one read of the ledger: what this Orker admits within
// (a dimension at 0 is unbounded) and what stands reserved against it, cpu in
// cores and memory in bytes.
type CapacityReading struct {
	CapacityCPU    float64
	CapacityMemory int64
	ReservedCPU    float64
	ReservedMemory int64
}

// What held a poll that waited: its capacity, or every task slot
// (max_concurrent) taken.
const (
	AdmissionBoundCapacity = "capacity"
	AdmissionBoundSlots    = "slots"
)

// amount is a reservation: cpu in millicores, memory in bytes and units of
// the gpu profile, so the ledger adds and subtracts exactly. In a limit, a cpu
// or memory dimension at 0 is unbounded; the gpu dimension is always bounded,
// and 0 admits none (capacity_units.go).
type amount struct {
	milli int64
	bytes int64
	gpu   int64
}

func amountOf(cores float64, bytes int64) amount {
	return amount{milli: int64(math.Ceil(cores*1000 - 1e-9)), bytes: bytes}
}

func amountFromProto(r *orkstackv1.ReservedResources) amount {
	if r == nil {
		return amount{}
	}
	a := amountOf(r.GetCpu(), r.GetMemoryBytes())
	a.gpu = r.GetGpu()
	return a
}

func (a amount) add(b amount) amount {
	return amount{a.milli + b.milli, a.bytes + b.bytes, a.gpu + b.gpu}
}
func (a amount) sub(b amount) amount {
	return amount{a.milli - b.milli, a.bytes - b.bytes, a.gpu - b.gpu}
}

// cpuMemory is a without its gpu dimension.
func (a amount) cpuMemory() amount { return amount{milli: a.milli, bytes: a.bytes} }

// within reports whether a fits under limit, where a cpu or memory limit
// dimension at 0 is unbounded and the gpu dimension always bounds.
func (a amount) within(limit amount) bool {
	return (limit.milli == 0 || a.milli <= limit.milli) && (limit.bytes == 0 || a.bytes <= limit.bytes) &&
		a.gpu <= limit.gpu
}

// exceeds reports whether a is larger than b in any dimension.
func (a amount) exceeds(b amount) bool {
	return a.milli > b.milli || a.bytes > b.bytes || a.gpu > b.gpu
}

// proto sets gpu only when it is not 0, so an Orker with no gpu profile
// reports exactly what it reported before units existed.
func (a amount) proto() *orkstackv1.ResourceQuantity {
	q := &orkstackv1.ResourceQuantity{Cpu: float64(a.milli) / 1000, MemoryBytes: a.bytes}
	if a.gpu != 0 {
		q.Gpu = &a.gpu
	}
	return q
}

func (a amount) String() string {
	if a.gpu != 0 {
		return fmt.Sprintf("%g cpu, %d bytes, %d gpu", float64(a.milli)/1000, a.bytes, a.gpu)
	}
	return fmt.Sprintf("%g cpu, %d bytes", float64(a.milli)/1000, a.bytes)
}

// parseCapacity reads orker.capacity: either dimension may be unset, which
// leaves it unbounded; both unset declares no capacity at all (ok false).
func parseCapacity(cpu, memory string) (limit amount, ok bool, err error) {
	if cpu != "" {
		cores, err := quantity.CPU(cpu)
		if err != nil {
			return amount{}, false, fmt.Errorf("%s=%q is not a number of cpus (%v); write it as \"16\" or \"15500m\"",
				CapacityCPUVar, cpu, err)
		}
		limit.milli = amountOf(cores, 0).milli
	}
	if memory != "" {
		bytes, err := quantity.Memory(memory)
		if err != nil {
			return amount{}, false, fmt.Errorf("%s=%q is not a quantity of memory (%v); write it as \"64Gi\" (Gi, not GB)",
				CapacityMemoryVar, memory, err)
		}
		limit.bytes = int64(bytes)
	}
	return limit, cpu != "" || memory != "", nil
}

// channelLedger is one channel's part of the ledger: what its polls reserve and
// how many there are. Every channel reserves against the one total.
type channelLedger struct {
	ceiling amount // what each poll on the channel reserves: the largest request it can carry
	slots   int    // how many polls and tasks of the channel at once
	polls   int    // how many of those may be polls nothing was delivered on; 0 is any

	issued int // permits outstanding: polling, or holding a task of the channel
	// unclaimed counts permits a task was delivered on whose activity has not
	// yet been admitted, and claimed those admitted whose permit the SDK has
	// not yet released. Every permit of a channel carries the same ceiling, so
	// a release need not know WHICH permit it is, only how many of each state
	// remain.
	unclaimed int
	claimed   int
}

// Capacity is this Orker's declared capacity and what stands reserved
// against it. Every field but limit's cpu and memory is guarded by mu once the
// workers poll.
type Capacity struct {
	limit amount // what this Orker admits within; a 0 dimension is unbounded

	mu sync.Mutex
	// The pool's channel: its ceiling is the per-task cap and its slots
	// max_concurrent.
	channelLedger
	// source is the source channel of an Orker that hosts event sources: its
	// ceiling is max_request and its slots max_instances. Nil hosts none.
	source *channelLedger

	reserved  amount                        // every poll, task and unremoved container, summed
	unremoved map[ContainerID]unremovedHold // containers whose removal has not yet succeeded
	units     *gpuUnits                     // nil: this Orker offers no gpu profile
	changed   chan struct{}
	observer  CapacityObserver // nil observes nothing
	waiting   int              // polls parked in reserve, for a test to know one waits
}

func newCapacity(limit, ceiling amount, slots int) *Capacity {
	return &Capacity{
		limit: limit, channelLedger: channelLedger{ceiling: ceiling, slots: slots},
		unremoved: map[ContainerID]unremovedHold{}, changed: make(chan struct{}),
	}
}

// broadcast wakes every waiting poll. Locked.
func (c *Capacity) broadcast() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// polling is how many polls of the channel nothing was delivered on yet. Locked.
func (ch *channelLedger) polling() int { return ch.issued - ch.unclaimed - ch.claimed }

// grantable reports whether one more poll of ch may be granted now. A due unit
// probe holds back the pool's, which reserve units. Locked.
func (c *Capacity) grantable(ch *channelLedger) bool {
	return ch.issued < ch.slots && (ch.polls == 0 || ch.polling() < ch.polls) && c.reserved.add(ch.ceiling).within(c.limit) && !(ch == &c.channelLedger && c.units.probePending())
}

// holding is what keeps a poll from being granted now: every slot taken, or
// else the capacity. Locked.
func (ch *channelLedger) holding() string {
	if ch.issued >= ch.slots {
		return AdmissionBoundSlots
	}
	return AdmissionBoundCapacity
}

// capacityPermit is a permit's own state: the channel it polls, and whether the
// SDK delivered a task on it.
type capacityPermit struct {
	ch   *channelLedger
	used bool
}

// grant issues a permit of ch and reserves its ceiling. Locked.
func (c *Capacity) grant(ch *channelLedger) *worker.SlotPermit {
	ch.issued++
	c.reserved = c.reserved.add(ch.ceiling)
	return &worker.SlotPermit{UserData: &capacityPermit{ch: ch}}
}

// errRefusedWhileWaiting is reserve's answer when a poll became grantable
// while refuse said no: the caller waits on what refused it, then asks again.
var errRefusedWhileWaiting = errors.New("the poll was refused while it waited for capacity")

// reserve blocks until a poll of ch fits, then reserves the ceiling for it. refuse,
// when set, is asked at the moment a poll would be granted: a poll that waited
// for capacity must not be granted past a cordon set while it waited.
//
// Lock order: refuse runs with c.mu held, and the one refuse there is
// (capacitySlotSupplier.cordoned) takes the Cordon's own lock, so the order is
// Capacity.mu, then Cordon.mu. The Cordon never calls into the ledger while
// holding its lock, and nothing may: a Cordon method that did would deadlock
// against a poll being granted. refuse must therefore be quick and must never
// wait; c.mu is released before anything that blocks (the Cordon's Wait).
//
// A poll that had to wait is reported to the observer once it is granted,
// with what held it when it began to wait.
func (c *Capacity) reserve(ctx context.Context, ch *channelLedger, refuse func() bool) (*worker.SlotPermit, error) {
	var waitedSince time.Time
	var bound string
	for {
		c.mu.Lock()
		if c.grantable(ch) {
			if refuse != nil && refuse() {
				c.mu.Unlock()
				return nil, errRefusedWhileWaiting
			}
			permit := c.grant(ch)
			c.mu.Unlock()
			if c.observer != nil && bound != "" {
				c.observer.PollWaited(time.Since(waitedSince), bound)
			}
			return permit, nil
		}
		if bound == "" {
			waitedSince, bound = time.Now(), ch.holding()
		}
		changed := c.changed
		c.waiting++
		c.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		c.mu.Lock()
		c.waiting--
		c.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

func (c *Capacity) tryReserveOn(ch *channelLedger) *worker.SlotPermit {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.grantable(ch) {
		return nil
	}
	return c.grant(ch)
}

func (c *Capacity) markUsed(permit *worker.SlotPermit) {
	p, ok := permit.UserData.(*capacityPermit)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p.used = true
	p.ch.unclaimed++
}

// release ends a permit. A poll that came back empty, and a task the SDK
// delivered but never handed to an activity (an unregistered type, a decode
// failure), still hold the ceiling, which is freed now; an admitted task's
// reservation belongs to its Admission and is freed when its container is.
func (c *Capacity) release(permit *worker.SlotPermit) {
	p, ok := permit.UserData.(*capacityPermit)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := p.ch
	ch.issued--
	switch {
	case !p.used:
		c.reserved = c.reserved.sub(ch.ceiling)
	case ch.claimed > 0:
		ch.claimed--
	default:
		ch.unclaimed--
		c.reserved = c.reserved.sub(ch.ceiling)
	}
	c.broadcast()
}

// admit trims a delivered task's reservation to what it really holds.
//
// polled is the channel the activity came from, so it holds a permit's ceiling
// to trim; nil (a pinned member, taken from its pin's channel) holds no permit,
// and its request is added ungated. A trim
// that would grow the reservation past what is free fails
// RESOURCE_ADMISSION_MISMATCH, and the attempt never runs; the observer is
// told, outside the lock.
func (c *Capacity) admit(polled *channelLedger, request amount) (*Admission, error) {
	admission, err := c.trim(polled, request)
	if err != nil && c.observer != nil {
		c.observer.AdmissionRefused()
	}
	return admission, err
}

// trim is admit's decision, under the lock.
func (c *Capacity) trim(polled *channelLedger, request amount) (*Admission, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if polled == nil || polled.unclaimed == 0 {
		// Unclaimed is zero only for an activity that holds no permit of
		// this ledger; counting it is the conservative reading.
		c.reserved = c.reserved.add(request)
		c.broadcast()
		return &Admission{c: c, held: request}, nil
	}
	polled.unclaimed--
	polled.claimed++
	next := c.reserved.sub(polled.ceiling).add(request)
	if request.exceeds(polled.ceiling) && !next.within(c.limit) {
		c.reserved = c.reserved.sub(polled.ceiling)
		c.broadcast()
		return nil, admissionMismatch(request, polled.ceiling, c.limit.sub(c.reserved))
	}
	c.reserved = next
	c.broadcast()
	return &Admission{c: c, held: request, polled: polled}, nil
}

func admissionMismatch(request, ceiling, free amount) *Failure {
	return Fail(ReasonResourceAdmissionMismatch,
		"the task's resolved request (%s) is larger than the %s it was polled under, and this Orker "+
			"has %s free beside its other reservations; it is refused rather than run over capacity",
		request, ceiling, free)
}

// admitUnknown admits an activity whose request cannot be read yet: a polled
// one keeps all its poll reserved, gpu units included, because unknown is
// never nothing; a pinned member, which holds no unit, the per-task cap's cpu
// and memory. Admission.Resolve trims it.
func (c *Capacity) admitUnknown(polled *channelLedger) (*Admission, error) {
	c.mu.Lock()
	request := c.ceiling.cpuMemory()
	if polled != nil {
		request = polled.ceiling
	}
	c.mu.Unlock()
	admission, err := c.admit(polled, request)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	admission.unknown = true
	return admission, nil
}

// seed reserves held for a container this Orker could not remove at boot: it
// was admitted within the cap by this Orker's previous life, and it still
// holds the host until a later removal succeeds. It reserves the ceiling's cpu
// and memory only: the lock-scoped reap, which runs after it, adds the
// container's exact units (seedUnits), so the two passes never count one unit
// twice.
func (c *Capacity) seed(id ContainerID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seedLocked(id, c.ceiling.cpuMemory())
}

// seedLocked is seed's step. Locked.
func (c *Capacity) seedLocked(id ContainerID, held amount) {
	if _, seen := c.unremoved[id]; seen {
		return
	}
	c.unremoved[id] = unremovedHold{held: held}
	c.reserved = c.reserved.add(held)
}

// reap tries again to remove every container whose removal has not yet
// succeeded, releasing each one's reservation once it is gone, and returns
// each removal that failed again, so the caller can say which container still
// holds what.
func (c *Capacity) reap(ctx context.Context, remove func(context.Context, ContainerID) error) (failed []error) {
	c.mu.Lock()
	pending := make([]ContainerID, 0, len(c.unremoved))
	for id := range c.unremoved {
		pending = append(pending, id)
	}
	c.mu.Unlock()
	for _, id := range pending {
		if err := remove(ctx, id); err != nil {
			failed = append(failed, fmt.Errorf("container %s: %w", id, err))
			continue
		}
		c.mu.Lock()
		if hold, ok := c.unremoved[id]; ok {
			delete(c.unremoved, id)
			c.reserved = c.reserved.sub(hold.held)
			c.units.unbind(hold.units, id)
			c.broadcast()
		}
		c.mu.Unlock()
	}
	return failed
}

// pendingRemovals is how many containers still hold a reservation without an
// attempt.
func (c *Capacity) pendingRemovals() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.unremoved)
}

// snapshot is what DescribeOrker reports.
func (c *Capacity) snapshot() (limit, reserved amount) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.limit, c.reserved
}

// reading is the snapshot as the capacity metrics observe it
// (CapacityObserver.Watch).
func (c *Capacity) reading() CapacityReading {
	limit, reserved := c.snapshot()
	return CapacityReading{
		CapacityCPU:    float64(limit.milli) / 1000,
		CapacityMemory: limit.bytes,
		ReservedCPU:    float64(reserved.milli) / 1000,
		ReservedMemory: reserved.bytes,
	}
}

// Admission is one admitted activity's reservation. Its methods are safe on a
// nil Admission, which is what an activity run outside a capacity-declaring
// Orker (orkctl activity test, orkctl task run) has.
type Admission struct {
	c         *Capacity
	held      amount
	units     []int // the unit indices bind gave it, ascending; nil before bind
	container ContainerID
	done      bool // the reservation has left the attempt: freed, or handed to unremoved
	unknown   bool // its request is not known yet (admitUnknown)
	// polled is the channel it came off, under a permit's ceiling; nil for a
	// pinned member.
	polled *channelLedger
}

// Resolve trims an admission whose request was not known to request, once the
// attempt's input has been read, before anything else of it runs. One that
// was known already, and one that is done, is left as it is. A polled
// attempt's request is held to what it was polled under, as trim holds it.
func (a *Admission) Resolve(request amount) error {
	if a == nil {
		return nil
	}
	err := a.resolve(request)
	if err != nil && a.c.observer != nil {
		a.c.observer.AdmissionRefused()
	}
	return err
}

// resolve is Resolve's decision, under the lock.
func (a *Admission) resolve(request amount) error {
	c := a.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if !a.unknown || a.done {
		return nil
	}
	next := c.reserved.sub(a.held).add(request)
	if a.polled != nil && request.exceeds(a.polled.ceiling) && !next.within(c.limit) {
		// Its reservation is freed when the attempt, which never runs, is done.
		return admissionMismatch(request, a.polled.ceiling, c.limit.sub(c.reserved.sub(a.held)))
	}
	c.reserved, a.held, a.unknown = next, request, false
	c.broadcast()
	return nil
}

// ContainerCreated records the container whose removal frees the reservation.
func (a *Admission) ContainerCreated(id ContainerID) {
	if a == nil {
		return
	}
	a.c.mu.Lock()
	defer a.c.mu.Unlock()
	a.container = id
}

// ContainerRemoved frees the reservation once its container is gone; a
// removal that failed keeps it, under the container, until a later reap
// removes it.
func (a *Admission) ContainerRemoved(err error) {
	if a == nil {
		return
	}
	a.c.mu.Lock()
	defer a.c.mu.Unlock()
	if a.done {
		return
	}
	if err != nil && a.container != "" {
		a.keep()
		return
	}
	a.free()
}

// Done ends the activity. An attempt that never created a container (a
// refusal, a cache hit, an adopted commit, DescribeOrker) frees its
// reservation now; one whose container was never reported removed keeps it
// until a reap removes the container.
func (a *Admission) Done() {
	if a == nil {
		return
	}
	a.c.mu.Lock()
	defer a.c.mu.Unlock()
	if a.done {
		return
	}
	if a.container != "" {
		a.keep()
		return
	}
	a.free()
}

// keep hands the reservation to the container's pending removal. Locked.
func (a *Admission) keep() {
	a.done = true
	a.c.unremoved[a.container] = unremovedHold{held: a.held, units: a.units}
	a.c.units.rebind(a.units, a, a.container)
}

// free returns the reservation and its units. Locked.
func (a *Admission) free() {
	a.done = true
	a.c.reserved = a.c.reserved.sub(a.held)
	a.c.units.unbind(a.units, a)
	a.c.broadcast()
}

type admissionKey struct{}

func withAdmission(ctx context.Context, a *Admission) context.Context {
	return context.WithValue(ctx, admissionKey{}, a)
}

// admissionFrom is the activity's Admission, or nil.
func admissionFrom(ctx context.Context) *Admission {
	a, _ := ctx.Value(admissionKey{}).(*Admission)
	return a
}

// capacitySlotSupplier is a worker's activity supplier when this Orker declares
// a capacity: its channel's slots, each granted only while the channel's ceiling
// fits beside what is reserved (Capacity). It replaces the fixed
// supplier, inside the cordon's wrapper, so a cordon still refuses first; and
// because a poll can wait here for capacity long after it passed that wrapper,
// the cordon is asked again at the moment a poll would be granted, and a
// cordoned Orker's poll goes back to waiting on the cordon.
type capacitySlotSupplier struct {
	c      *Capacity
	ch     *channelLedger
	cordon *Cordon
}

var _ worker.SlotSupplier = (*capacitySlotSupplier)(nil)

func (s *capacitySlotSupplier) cordoned() bool {
	if s.cordon == nil {
		return false
	}
	cordoned, _, _ := s.cordon.State()
	return cordoned
}

func (s *capacitySlotSupplier) ReserveSlot(ctx context.Context, _ worker.SlotReservationInfo) (*worker.SlotPermit, error) {
	for {
		if s.cordon != nil {
			if err := s.cordon.Wait(ctx); err != nil {
				return nil, err
			}
		}
		permit, err := s.c.reserve(ctx, s.ch, s.cordoned)
		if errors.Is(err, errRefusedWhileWaiting) {
			continue
		}
		return permit, err
	}
}

func (s *capacitySlotSupplier) TryReserveSlot(worker.SlotReservationInfo) *worker.SlotPermit {
	if s.cordoned() {
		return nil
	}
	return s.c.tryReserveOn(s.ch)
}

func (s *capacitySlotSupplier) MarkSlotUsed(info worker.SlotMarkUsedInfo) {
	s.c.markUsed(info.Permit())
}
func (s *capacitySlotSupplier) ReleaseSlot(info worker.SlotReleaseInfo) { s.c.release(info.Permit()) }
func (s *capacitySlotSupplier) MaxSlots() int                           { return s.ch.slots }
