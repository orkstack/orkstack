package sourcehost

import (
	"strings"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// Metrics is what an instance tells its Orker's telemetry about messages, waits
// and the container (the Orker's rows of events/09 §2). internal/orker never
// imports OpenTelemetry (AGENTS.md §11), so this is a plain interface that
// internal/telemetry satisfies. Every method is best-effort: it never blocks
// and never fails a delivery. A nil Metrics records nothing. Some methods are
// called with the instance's own lock held, so an implementation never calls
// back into the Instance, and nothing that holds an implementation's lock
// calls the Instance either.
type Metrics interface {
	// Settled counts one delivery settled and, with it, how long it took.
	Settled(MessageSettled)
	// Size records the body size of a message handed over.
	Size(bytes int64)
	// InFlight moves the count of messages this process holds, by phase.
	InFlight(phase string, delta int64)
	// WaitBegan and WaitEnded are one wait, by its cause.
	WaitBegan(cause string)
	WaitEnded(cause string, lasted time.Duration)
	// Recurrence counts a message tried after every probe passed that still
	// could not be accepted.
	Recurrence(cause string)
	// Probe counts one round of probes, or one retry of a parked message.
	Probe(result string)
	// Throttled counts a poll that had to wait for the source's rate.
	Throttled()
	// LeaseLost counts a message the container gave back with no acknowledgement
	// taking effect.
	LeaseLost(how string)
	// Error counts a failure that is not an outcome.
	Error(kind string)
	// LogsDropped counts bytes of an instance's output its log budget dropped.
	LogsDropped(bytes int64)
	// BufferDropped counts messages an at-most-once image received and never
	// handed over.
	BufferDropped(when string, n int64)
	// Receipt counts one receipt record attempted.
	Receipt(result string)
}

// MessageSettled is one delivery's outcome.
type MessageSettled struct {
	// Outcome is the receipt's; Reason and Cause are the closed words
	// MessageReason and MessageCause give.
	Outcome, Reason, Cause string
	// Accept is from the message being handed over to its verdict.
	Accept time.Duration
	// Age is, for an accepted message with a publish time, from that time to
	// now; zero where there is none to say.
	Age time.Duration
}

// The words of the metrics' closed label sets (events/09 §3).
const (
	PhaseAccepting = "accepting"
	PhaseParked    = "parked"

	ProbeAdmitted = "admitted"
	ProbeRefused  = "refused"

	LeaseLost   = "lease_lost"
	HoldExpired = "hold_expired"

	BufferRunning = "running"
	BufferStopped = "stopped"

	ReceiptWritten = "written"
	ReceiptLost    = "dropped"

	ErrPoll     = "poll"
	ErrSettle   = "settle"
	ErrCheck    = "check"
	ErrConfirm  = "confirm"
	ErrOffer    = "offer"
	ErrStart    = "start"
	ErrUpload   = "upload"
	ErrReceipt  = "receipt"
	ErrLog      = "log"
	ErrRecord   = "record"
	ErrLate     = "late"
	ErrLocal    = "local"
	ErrPanic    = "panic"
	ErrInternal = "internal"
	// ErrAfterEnd is a contract violation found after the instance's ending
	// was recorded or as the lanes ended: logged and counted, never changing
	// the ending.
	ErrAfterEnd = "after_end"
)

// Readings is what an instance's gauges read when the meter collects. They are
// read, never stored: a value is as old as the collection.
type Readings struct {
	// Ready: the instance is ready, polling or waiting. Polling: it is not
	// waiting (the receive stalest-age leaves the others out).
	Ready, Polling bool
	// Started is when the instance began; LastPollOK when a poll of it was last
	// answered without error, zero for none yet.
	Started, LastPollOK time.Time
	// Wedged is the lanes waiting on a step past its deadline.
	Wedged int
	// OldestInFlight is the age of the oldest message held, 0 for none.
	OldestInFlight time.Duration
	// ConfirmAge is how long since the engine last confirmed the instance;
	// ConfirmKnown is false until it first has.
	ConfirmAge   time.Duration
	ConfirmKnown bool
	// Backlog is what the broker last said, nil when the image reported none
	// or its report is older than three status intervals.
	Backlog *Backlog
}

// Backlog is the broker's own counts, as the image last reported them. A count
// the image does not give is nil, never zero.
type Backlog struct {
	Pending, Unacknowledged int64
	Redelivered, DeadLetter *int64
}

// Binding is what an Observer needs to bind one instance's measurements.
type Binding struct {
	Namespace, Name string
	// Pool is the Orker's pool.
	Pool string
}

// InstanceMetrics is the measurements of one attempt of one instance.
type InstanceMetrics interface {
	Metrics
	// Route pins where the instance's namespaced records go: the namespace's
	// telemetry selection at its first accepted confirmation, and the source's
	// `uses:`. Until it is called a namespaced record has nowhere to go and is
	// dropped, counted; an operator twin never waits for it.
	Route(sel *orkstackv1.TelemetrySelection, uses string)
	// Watch registers what the gauges read.
	Watch(read func() Readings)
	// End counts the attempt's end, by the word of events/09 §3.
	End(word string)
	// Close takes the instance's gauges away.
	Close()
}

// Observer is the Orker's telemetry for event sources, built once per process.
type Observer interface {
	Instance(Binding) InstanceMetrics
}

type noMetrics struct{}

func (noMetrics) Settled(MessageSettled)          {}
func (noMetrics) Size(int64)                      {}
func (noMetrics) InFlight(string, int64)          {}
func (noMetrics) WaitBegan(string)                {}
func (noMetrics) WaitEnded(string, time.Duration) {}
func (noMetrics) Recurrence(string)               {}
func (noMetrics) Probe(string)                    {}
func (noMetrics) Throttled()                      {}
func (noMetrics) LeaseLost(string)                {}
func (noMetrics) Error(string)                    {}
func (noMetrics) LogsDropped(int64)               {}
func (noMetrics) BufferDropped(string, int64)     {}
func (noMetrics) Receipt(string)                  {}

// orNone is m, or a Metrics that records nothing.
func orNone(m Metrics) Metrics {
	if m == nil {
		return noMetrics{}
	}
	return m
}

// The causes a delivery's settlement is given beyond a wait's.
const (
	CauseAcceptFailing = "accept_failing"
	CauseStopped       = "stopped"
	CauseRejected      = "rejected"
)

// waitCauses are the causes a wait is counted under (events/09 §3).
var waitCauses = map[string]bool{
	"admission": true, "pool": true, "rollout": true, "outage": true, "timeout": true, "engine": true, "broker": true, "uncertain": true,
}

// waitCauseOf places the words this Orker's own waits are made with, which
// are finer than the closed set: a call to the engine that got no answer is
// the engine, what a part's upload needs is the store, and an answer or a
// part this release does not know is a rollout.
var waitCauseOf = map[string]string{
	"engine_unreachable": "engine", "confirm": "engine",
	"upload": "outage", "upload_again": "outage",
	"parse_share": "timeout",
	"refresh":     "rollout", "unknown_answer": "rollout", "unknown_part": "rollout", "start_answer_unexpected": "rollout",
}

// WaitCause is a wait's cause as a metric label: one of admission, pool,
// rollout, outage, timeout, engine, broker or uncertain (events/09 §3). A
// word that is none of them, which an engine of another release or an image
// can make up, is the engine's: nothing is accepted for want of an answer.
func WaitCause(cause string) string {
	if waitCauses[cause] {
		return cause
	}
	if c, ok := waitCauseOf[cause]; ok {
		return c
	}
	return "engine"
}

// messageReasons are the reasons a metric carries: the receipt reasons
// OrkStack gives a message that is not accepted (events/09 §3, under twenty).
var messageReasons = map[string]bool{
	eventsources.ReasonMessageTooLarge:              true,
	eventsources.ReasonMessageDeliveriesExhausted:   true,
	eventsources.ReasonMessageReleasedHoldExpired:   true,
	eventsources.ReasonMessageReleasedAcceptFailing: true,
	eventsources.ReasonMessageAttributesTooLarge:    true,
	eventsources.ReasonMessageIdentityInvalid:       true,
	eventsources.ReasonMessageTextInvalid:           true,
	eventsources.ReasonMessageNotJSON:               true,
	eventsources.ReasonMessageJSONTooDeep:           true,
	eventsources.ReasonMessageJSONTooLarge:          true,
	eventsources.ReasonMessageFieldMissing:          true,
	eventsources.ReasonMessageFieldType:             true,
	eventsources.ReasonMessageInputTooLarge:         true,
	eventsources.ReasonMessageConcurrencyKeyInvalid: true,
	eventsources.ReasonMessageRunIDConflict:         true,
	eventsources.ReasonMessageUnprocessable:         true,
	eventsources.ReasonPaused:                       true,
}

// MessageReason is a receipt's reason as a metric label: one of OrkStack's own,
// "other" for a word that is not (the engine's answer may carry an image's or a
// later release's), and empty for none.
func MessageReason(reason string) string {
	switch {
	case reason == "":
		return ""
	case messageReasons[reason]:
		return reason
	}
	return "other"
}

// isRejection reports a MESSAGE_* code that says what is wrong with the message
// itself, as against what happened to its delivery.
func isRejection(code string) bool {
	switch code {
	case eventsources.ReasonMessageReleasedHoldExpired, eventsources.ReasonMessageReleasedAcceptFailing, eventsources.ReasonMessageDeliveriesExhausted:
		return false
	}
	return strings.HasPrefix(code, "MESSAGE_")
}

// MessageCause is why a delivery that ended without a run was not accepted, as
// a metric label (events/09 §3): the message itself (rejected), a wait by its
// cause, the instance stopping or moving (stopped), or accepting failing again
// and again (accept_failing). Only a released, dead-lettered or dropped
// delivery has one.
func MessageCause(r Receipt) string {
	switch r.Outcome {
	case artifacts.ReceiptReleased, artifacts.ReceiptDeadLettered, artifacts.ReceiptDropped:
	default:
		return ""
	}
	switch {
	case r.MetricCause != "":
		return r.MetricCause
	case r.Reason == eventsources.ReasonPaused || r.Cause == eventsources.ReasonPaused:
		return CauseStopped
	case r.Reason == eventsources.ReasonMessageReleasedHoldExpired || r.Cause == eventsources.ReasonMessageReleasedHoldExpired:
		return "timeout"
	case isRejection(r.Reason) || isRejection(r.Cause):
		return CauseRejected
	case r.Cause == "" || r.Cause == eventsources.ReasonMessageReleasedAcceptFailing:
		return CauseAcceptFailing
	}
	if c := WaitCause(r.Cause); c != "uncertain" {
		return c
	}
	// "uncertain" is a wait's cause, and a probe's and a recurrence's, and the
	// delivery's closed set has no such word: an answer that could not be placed
	// is the engine's.
	return "engine"
}

// ImageLabel is a source's `uses:` as a metric label: a first-party name, else
// "other", so that a third party's image never mints a label value.
func ImageLabel(uses string) string {
	if eventsources.IsFirstPartyName(uses) {
		return uses
	}
	return "other"
}

// settledOf is what one delivery's settlement counts, decided by r at now.
func settledOf(msg HandedMessage, r Receipt, now time.Time) MessageSettled {
	out := MessageSettled{Outcome: string(r.Outcome), Cause: MessageCause(r)}
	switch r.Outcome {
	case artifacts.ReceiptRejected, artifacts.ReceiptReleased, artifacts.ReceiptDeadLettered, artifacts.ReceiptDropped:
		out.Reason = MessageReason(r.Reason)
	}
	if !msg.Taken.IsZero() {
		out.Accept = max(now.Sub(msg.Taken), 0)
	}
	if r.Outcome == artifacts.ReceiptAccepted && !msg.PublishedAt.IsZero() && now.After(msg.PublishedAt) {
		out.Age = now.Sub(msg.PublishedAt)
	}
	return out
}

// noteWait counts a wait as it begins and ends, by what the waiter says now.
// Locked.
func (in *Instance) noteWait(now time.Time) {
	waiting := in.waiter != nil && in.waiter.Waiting()
	switch {
	case waiting && !in.waitOn:
		in.waitOn, in.waitSince, in.waitOf = true, now, WaitCause(in.waitCause)
		in.metrics().WaitBegan(in.waitOf)
	case !waiting && in.waitOn:
		in.waitOn = false
		in.metrics().WaitEnded(in.waitOf, max(now.Sub(in.waitSince), 0))
	}
}

// noteDropped counts what the image says it dropped since it last said: its
// broker.dropped is a running total. A total that falls is a restarted
// container's own count, and says nothing of what was lost. Locked.
func (in *Instance) noteDropped(total int64) {
	seen := in.droppedSeen
	in.droppedSeen = total
	if total <= seen {
		return
	}
	when := BufferRunning
	if in.stopping != nil && in.isStopping() {
		when = BufferStopped
	}
	in.metrics().BufferDropped(when, total-seen)
}

func (in *Instance) metrics() Metrics { return orNone(in.Metrics) }

func (d *LaneDriver) m() Metrics { return orNone(d.Metrics) }

// flying moves the message the lane holds to phase, "" for none: it is counted
// in flight from being handed over until its exchange closes, accepting while
// it is judged and parked while it waits. since is when it was handed over.
func (d *LaneDriver) flying(phase string, since time.Time) {
	d.fmu.Lock()
	defer d.fmu.Unlock()
	d.flyingLocked(phase, since)
}

// flyingEnded closes the lane's count and takes any later one away, in one
// step, so that no count slips in between.
func (d *LaneDriver) flyingEnded() {
	d.fmu.Lock()
	defer d.fmu.Unlock()
	d.flyingLocked("", time.Time{})
	d.ended = true
}

func (d *LaneDriver) flyingLocked(phase string, since time.Time) {
	if d.ended {
		// A lane that outlived its instance's wait for it: whatever it counts
		// now has no end to balance it.
		return
	}
	old := d.phase
	if old == phase {
		if phase != "" && !since.IsZero() {
			// An exchange that ended in error closed nothing: this is the next
			// message, and it is aged from its own hand-over.
			d.heldSince = since
		}
		return
	}
	d.phase = phase
	switch {
	case phase == "":
		d.heldSince = time.Time{}
	case old == "":
		d.heldSince = since
	}
	if old != "" {
		d.m().InFlight(old, -1)
	}
	if phase != "" {
		d.m().InFlight(phase, 1)
	}
}

// oldest is how long the message the lane holds has been held, 0 for none.
func (d *LaneDriver) oldest(now time.Time) time.Duration {
	d.fmu.Lock()
	defer d.fmu.Unlock()
	if d.phase == "" || d.heldSince.IsZero() {
		return 0
	}
	return max(now.Sub(d.heldSince), 0)
}

// measuresEnd closes what the instance counts as it ends: a wait still on, and
// every message still counted in flight, so that nothing it counted outlives it.
func (in *Instance) measuresEnd() {
	for _, d := range in.Drivers {
		d.flyingEnded()
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.waitOn {
		in.waitOn = false
		in.metrics().WaitEnded(in.waitOf, max(in.Now().Sub(in.waitSince), 0))
	}
}

func probeResult(admitted bool) string {
	if admitted {
		return ProbeAdmitted
	}
	return ProbeRefused
}

// NoMetrics is a Metrics that records nothing.
func NoMetrics() Metrics { return noMetrics{} }

type noInstanceMetrics struct{ noMetrics }

func (noInstanceMetrics) Route(*orkstackv1.TelemetrySelection, string) {}
func (noInstanceMetrics) Watch(func() Readings)                        {}
func (noInstanceMetrics) End(string)                                   {}
func (noInstanceMetrics) Close()                                       {}

// NoInstanceMetrics is an InstanceMetrics that records nothing.
func NoInstanceMetrics() InstanceMetrics { return noInstanceMetrics{} }
