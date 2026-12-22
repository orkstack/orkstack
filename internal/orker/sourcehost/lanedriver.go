package sourcehost

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// lookEvery is how often a lane looks for the container's step when no
// notification arrives (14 §4.3): at most once in 50 ms.
const lookEvery = 50 * time.Millisecond

// secondAnswerEvery is how often a lane waiting on a held message or a
// settlement reads the other answer file for a second answer: at most once a
// second per lane.
const secondAnswerEvery = time.Second

// Steps reads the container's files: the answer mount's handle.
type Steps interface {
	ReadStep(name string, bound int64) ([]byte, error)
}

// Asks writes the Orker's files under ask/.
type Asks interface {
	WriteJSON(name string, v any) error
}

// Recorder writes one delivery's receipt before its verdict. A required
// receipt that cannot be written holds the verdict (within the bounds the
// instance keeps); any other is best-effort.
type Recorder interface {
	Record(ctx context.Context, msg HandedMessage, seq int64, r Receipt) error
}

// LaneLimits are the deadlines a lane keeps, from the service spec.
type LaneLimits struct {
	PollWait time.Duration
	Answer   time.Duration
	Settle   time.Duration
	Hold     time.Duration
	// Try bounds one try of a message; 0 is five minutes.
	Try          time.Duration
	LeaseSeconds int
	MaxBodyBytes int64
}

// LaneDriver runs one lane's exchanges (06 §4) over the files of one
// service. One goroutine owns one driver.
type LaneDriver struct {
	Index    int
	Lane     servicehost.Lane
	Steps    Steps
	Asks     Asks
	Judge    *Judge
	Recorder Recorder
	Limits   LaneLimits
	Now      func() time.Time
	// Limit is the broker's delivery limit as last reported and when; 0, or
	// nil, is none known.
	Limit func() (int, time.Time)
	// Failed is told of every failure the driver does not return: a
	// receipt that is not required and could not be written. It counts and
	// logs them; nil drops them.
	Failed func(kind string, err error)
	// Metrics is told what the lane measures (metrics.go); nil measures nothing.
	Metrics Metrics

	// Hold is what the Orker holds its instance back for, "" for nothing: no
	// message is judged meanwhile. Nil holds it back for nothing.
	Hold func() string
	// Parse bounds the bodies this Orker reads and judges at once; nil bounds
	// none.
	Parse *ParseShare

	// polled is when the current exchange's poll was written.
	polled time.Time
	// answeredSeq is the last poll an answer closed, 0 before any;
	// closedEmpty and closedMessage are the last seq each answer file itself
	// closed, or was consumed as a second answer. A file of a seq above its
	// own and at or below answeredSeq answered a poll the other file already
	// closed: a second answer (14 §4.4).
	answeredSeq   int64
	closedEmpty   int64
	closedMessage int64
	// refused is the exchange whose required receipt the store refused, and 0
	// when it refused none: such a receipt holds its verdict once.
	refused int64
	// moved is when this lane last made a step of its own, for the instance's
	// watch over it.
	moved atomic.Pointer[time.Time]
	// secondLooked is when secondAnswerHeld last read empty.json (one lane
	// goroutine owns it), and stopping reports whether the instance is
	// winding down: the held check applies only while the attempt runs.
	secondLooked time.Time
	stopping     func() bool
	// done is set by the lane's goroutine when it has ended, so the stop's
	// sweep never reads a live driver.
	done atomic.Bool

	// phase is where the message the lane holds is counted in flight, "" for
	// none, and heldSince when it was handed over (metrics.go).
	fmu       sync.Mutex
	phase     string
	heldSince time.Time
	// ended: the instance counted its end, and nothing is counted after it.
	ended bool
}

// step says the lane moves.
func (d *LaneDriver) step() {
	now := d.Now()
	d.moved.Store(&now)
}

// lastMoved is when it last did.
func (d *LaneDriver) lastMoved() time.Time {
	if at := d.moved.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

func (d *LaneDriver) failed(kind string, err error) {
	switch kind {
	case "stalled", "stop":
		// The Orker's own: a lane of it that did not end, a stop it could not write.
		d.m().Error(ErrInternal)
	case "panic":
		d.m().Error(ErrPanic)
	}
	if d.Failed != nil {
		d.Failed(kind, err)
	}
}

// ExchangeKind is how an exchange ended.
type ExchangeKind int

const (
	// ExchangeQuiet: empty.json without an error.
	ExchangeQuiet ExchangeKind = iota + 1
	// ExchangeReceiveFailed: empty.json with an error.
	ExchangeReceiveFailed
	// ExchangeSettled: a verdict was given and settled.json came back.
	ExchangeSettled
	// ExchangeHeld: the message's disposition is a wait; it stays in hand,
	// leased, until the instance gives it a verdict (Release).
	ExchangeHeld
	// ExchangeHoldExpired: the container released the message itself at its
	// hold bound, so whatever verdict was decided for it was not applied.
	ExchangeHoldExpired
)

// Exchange is one exchange's end.
type Exchange struct {
	Kind     ExchangeKind
	Message  HandedMessage
	Body     []byte
	Decision Decision
	Error    *StepError
	Settled  Settled
}

// ErrUnresponsive is a lane whose three exchanges in a row had a late step,
// or whose wait for a step outlived the attempt's patience.
var ErrUnresponsive = errors.New(eventsources.ReasonServiceUnresponsive)

// Poll runs one exchange from its poll: the poll, the container's answer,
// and, for a message, its judgement, receipt, verdict and settlement. A
// held message (a wait) returns ExchangeHeld with the exchange still open;
// the instance later calls Release or Verdict on it. An error ends the
// attempt: a contract violation, ErrUnresponsive, or ctx's end.
func (d *LaneDriver) Poll(ctx context.Context, waitSeconds int) (Exchange, error) {
	return d.pollUntil(ctx, ctx, waitSeconds)
}

// pollUntil is Poll that waits for the container's answer until waiting ends,
// and handles a message it was handed until ctx does.
func (d *LaneDriver) pollUntil(ctx, waiting context.Context, waitSeconds int) (Exchange, error) {
	d.step()
	// A second answer may land just after the read that closed the last poll.
	if err := d.secondAnswer(); err != nil {
		return Exchange{}, err
	}
	seq, ok := d.Lane.Begin()
	if !ok {
		return Exchange{}, fmt.Errorf("lane %d: an exchange is open", d.Index)
	}
	d.polled = d.Now()
	if err := d.Asks.WriteJSON(LanePath(d.Index, StepPoll), Poll{SchemaVersion: 1, Seq: seq, WaitSeconds: waitSeconds,
		LeaseSeconds: d.Limits.LeaseSeconds}); err != nil {
		d.Lane.Close()
		return Exchange{}, fmt.Errorf("%w: %v", ErrAskUnwritable, err)
	}
	d.Lane.Await(d.Now(), time.Duration(waitSeconds)*time.Second+d.Limits.Answer-d.Limits.PollWait)
	for {
		if raw, err := d.read(StepEmpty, MaxSmallStepBytes); err != nil {
			return Exchange{}, err
		} else if raw != nil {
			e, err := ReadEmpty(raw)
			if err != nil {
				return Exchange{}, err
			}
			done, err := d.arrived(StepEmpty, e.Seq)
			if err != nil {
				return Exchange{}, err
			}
			if done {
				d.Lane.Close()
				d.answeredSeq, d.closedEmpty = e.Seq, e.Seq
				if err := d.secondAnswer(); err != nil {
					return Exchange{}, err
				}
				if e.Error != nil {
					return Exchange{Kind: ExchangeReceiveFailed, Error: e.Error}, nil
				}
				return Exchange{Kind: ExchangeQuiet}, nil
			}
		}
		if raw, err := d.read(StepMessage, MaxMessageStepBytes); err != nil {
			return Exchange{}, err
		} else if raw != nil {
			msg, err := ReadMessage(raw)
			if err != nil {
				return Exchange{}, err
			}
			done, err := d.arrived(StepMessage, msg.Seq)
			if err != nil {
				return Exchange{}, err
			}
			if done {
				d.answeredSeq, d.closedMessage = msg.Seq, msg.Seq
				if err := d.secondAnswer(); err != nil {
					return Exchange{}, err
				}
				msg.Taken = d.Now()
				d.m().Size(msg.size())
				d.flying(PhaseAccepting, msg.Taken)
				return d.judge(ctx, msg)
			}
		}
		if err := d.tick(waiting); err != nil {
			return Exchange{}, err
		}
	}
}

// arrived takes the answer file step of seq: true for the current exchange's,
// false for a leftover, an error for one nobody asked for. A leftover that
// is a second answer to a poll the other file closed, landing late, a
// violation as at the close.
func (d *LaneDriver) arrived(step string, seq int64) (bool, error) {
	switch d.Lane.Arrived(seq) {
	case servicehost.ArrivalCurrent:
		return true, nil
	case servicehost.ArrivalLeftover:
		return false, d.secondAnswerIn(step, seq)
	}
	return false, &servicehost.ViolationError{Name: LanePath(d.Index, "*"), Reason: "a step nobody asked for"}
}

// secondAnswerIn is a violation when the answer file step carries a seq that
// the other answer file closed: above this file's own last closed seq and at
// or below the last poll closed. A file of an older seq in the file that closed
// it, and a repeat of the file already taken, are leftovers and are ignored.
// Only what the Orker reads can be seen: a second answer the next legitimate
// answer overwrote before the Orker looked is not. The offending file's seq is
// marked consumed so the stop sweep does not report the same finding again
// after this one has ended the attempt.
func (d *LaneDriver) secondAnswerIn(step string, seq int64) error {
	closed := d.closedEmpty
	if step == StepMessage {
		closed = d.closedMessage
	}
	if seq > closed && seq <= d.answeredSeq {
		if step == StepMessage {
			d.closedMessage = seq
		} else {
			d.closedEmpty = seq
		}
		return &servicehost.ViolationError{Name: LanePath(d.Index, step), Reason: "a second answer to one poll"}
	}
	return nil
}

// secondAnswerHeld looks for a second answer while a message is held or its
// verdict is settling: only empty.json can carry one then, since message.json
// closed the poll. It reads at most once a second per lane.
func (d *LaneDriver) secondAnswerHeld() error {
	if d.answeredSeq == 0 {
		return nil
	}
	now := d.Now()
	if !d.secondLooked.IsZero() {
		if elapsed := now.Sub(d.secondLooked); elapsed >= 0 && elapsed < secondAnswerEvery {
			return nil
		}
	}
	d.secondLooked = now
	raw, err := d.read(StepEmpty, MaxSmallStepBytes)
	if err != nil {
		return err
	}
	if raw == nil {
		return nil
	}
	e, err := ReadEmpty(raw)
	if err != nil {
		return err
	}
	return d.secondAnswerIn(StepEmpty, e.Seq)
}

// secondAnswer looks at both answer files for a second answer (14 §4.4): the
// one the last answer did not come from may carry the seq of a poll the first
// one closed.
func (d *LaneDriver) secondAnswer() error {
	if d.answeredSeq == 0 {
		return nil
	}
	for _, step := range []string{StepEmpty, StepMessage} {
		bound := int64(MaxSmallStepBytes)
		if step == StepMessage {
			bound = int64(MaxMessageStepBytes)
		}
		raw, err := d.read(step, bound)
		if err != nil {
			return err
		}
		if raw == nil {
			continue
		}
		var seq int64
		if step == StepMessage {
			m, err := ReadMessage(raw)
			if err != nil {
				return err
			}
			seq = m.Seq
		} else {
			e, err := ReadEmpty(raw)
			if err != nil {
				return err
			}
			seq = e.Seq
		}
		if err := d.secondAnswerIn(step, seq); err != nil {
			return err
		}
	}
	return nil
}

// judge reads a message's body, decides it, and gives its verdict unless
// it is held.
func (d *LaneDriver) judge(ctx context.Context, msg HandedMessage) (Exchange, error) {
	var body []byte
	decision, err := d.decide(ctx, &msg, &body)
	if err != nil {
		return Exchange{}, err
	}
	if decision.Err != nil {
		d.failed("wait:"+decision.Cause, decision.Err)
	}
	if decision.Disposition == Wait {
		return Exchange{Kind: ExchangeHeld, Message: msg, Body: body, Decision: decision}, nil
	}
	ex, err := d.Verdict(ctx, msg, decision)
	if ex.Kind == ExchangeHeld {
		// A verdict that could not be given yet (its confirmation aged, or
		// its required receipt was refused): the message is held with its
		// body, to be judged again.
		ex.Body = body
	}
	return ex, err
}

// aTry bounds one try of a message (06 §6), of which its lane's wait for a share of
// the bodies being read is part. It is less than any hold an engine gives
// (eventsources.HoldSeconds), so a lane makes a step within its hold.
const aTry = 5 * time.Minute

// decide reads a message's body, unless it was read before, and judges it, within
// the Orker's share of the bodies being read. One that gets no share within a try,
// or is handed over while its instance is held back, is a wait, its body not read;
// one whose judgment outlasts the try is a wait too.
func (d *LaneDriver) decide(ctx context.Context, msg *HandedMessage, body *[]byte) (Decision, error) {
	if d.Hold != nil {
		if cause := d.Hold(); cause != "" {
			return d.Judge.wait(cause), nil
		}
	}
	try, cancel := context.WithTimeout(ctx, cmp.Or(d.Limits.Try, aTry))
	defer cancel()
	if !msg.Oversize {
		size := min(msg.BodyBytes, d.Limits.MaxBodyBytes)
		release, err := d.Parse.Acquire(try, d.Judge, size)
		if err != nil {
			if ctx.Err() != nil {
				return Decision{}, ctx.Err()
			}
			// No call of the Orker's failed: its own share of the bodies being
			// read ran out, which is its own.
			d.m().Error(ErrInternal)
			return d.Judge.waitErr("parse_share", err), nil
		}
		defer release()
		if *body == nil {
			b, err := d.Steps.ReadStep(LanePath(d.Index, StepBody), size)
			if err != nil {
				if errors.Is(err, servicehost.ErrNotYet) {
					return Decision{}, &servicehost.ViolationError{Name: LanePath(d.Index, StepBody), Reason: "message.json without its body"}
				}
				return Decision{}, err
			}
			if b == nil {
				b = []byte{}
			}
			*body, msg.BodySHA256 = b, bodyDigest(b)
		}
	}
	decision, err := d.Judge.Decide(try, *msg, *body)
	d.step()
	if err != nil && ctx.Err() == nil && try.Err() != nil {
		// Where it got to, its next try finds. The call that was in flight when
		// the try ran out is the one that failed.
		kind := decision.ErrKind
		decision = d.Judge.waitErr("timeout", err)
		decision.ErrKind = kind
		err = nil
	}
	if err == nil && decision.Err != nil {
		// Every failure a decision carries is counted here, once, after the
		// conversions above; a timeout that no call was in flight under is the
		// Orker's own.
		d.m().Error(cmp.Or(decision.ErrKind, ErrInternal))
	}
	if errors.Is(err, ErrBodyMismatch) {
		return Decision{}, &servicehost.ViolationError{Name: LanePath(d.Index, StepBody), Reason: err.Error()}
	}
	return decision, err
}

// Verdict writes the receipt, then the verdict, and waits for settled.json.
// A required receipt that cannot be written is returned as an error and no
// verdict is given: the instance holds the message for one more park, and the
// next time the verdict is given without it, and the failure told.
func (d *LaneDriver) Verdict(ctx context.Context, msg HandedMessage, decision Decision) (Exchange, error) {
	if decision.Receipt.Outcome == artifacts.ReceiptFiltered && !d.Judge.StillConfirmed(ctx, decision) {
		// The confirmation aged while the decision waited: a FILTERED
		// acknowledgement, which cannot be taken back, is never written on
		// it. The message is held and judged again.
		return Exchange{Kind: ExchangeHeld, Message: msg, Decision: Decision{Disposition: Wait, Cause: "confirm"}}, nil
	}
	if closed, err := d.closed(); err != nil {
		return Exchange{}, err
	} else if closed {
		// The container's own close at the hold bound came first: no verdict
		// is written, and the receipt says the message was given back.
		d.recordClose(ctx, msg, decision.Receipt, false)
		d.Lane.Close()
		d.flying("", time.Time{})
		return Exchange{Kind: ExchangeHoldExpired, Message: msg, Decision: decision}, nil
	}
	receipt := decision.Receipt
	if decision.Disposition != Wait {
		receipt = d.lastDelivery(msg, decision)
	}
	if receipt.Outcome != "" {
		if err := d.Recorder.Record(ctx, msg, d.Lane.Seq(), receipt); err != nil {
			d.receiptFailed(msg, err)
			if receipt.Required && (d.refused != d.Lane.Seq() || ctx.Err() != nil) {
				d.refused = d.Lane.Seq()
				return Exchange{Kind: ExchangeHeld, Message: msg, Decision: decision}, fmt.Errorf("%w: %v", ErrReceiptRequired, err)
			}
		}
	}
	id := newVerdictID(d.Lane.Seq())
	if err := d.Asks.WriteJSON(LanePath(d.Index, StepVerdict), Verdict{SchemaVersion: 1, Seq: d.Lane.Seq(), VerdictID: id,
		Action: decision.Action, DelaySeconds: decision.Delay}); err != nil {
		return Exchange{}, fmt.Errorf("%w: %v", ErrAskUnwritable, err)
	}
	d.Lane.Await(d.Now(), d.Limits.Settle)
	for {
		if ctx.Err() == nil && (d.stopping == nil || !d.stopping()) {
			if err := d.secondAnswerHeld(); err != nil {
				return Exchange{}, err
			}
		}
		s, err := d.readSettled()
		if err != nil {
			return Exchange{}, err
		}
		if s != nil {
			closed, err := d.settles(*s, id)
			if err != nil {
				return Exchange{}, err
			}
			d.Lane.Arrived(s.Seq)
			d.Lane.Close()
			if closed {
				// The container closed at its hold bound as the verdict was
				// written, and both sides ignore that verdict.
				d.recordClose(ctx, msg, receipt, true)
				d.flying("", time.Time{})
				return Exchange{Kind: ExchangeHoldExpired, Message: msg, Decision: decision}, nil
			}
			d.settledCounted(msg, receipt, *s)
			d.flying("", time.Time{})
			return Exchange{Kind: ExchangeSettled, Message: msg, Decision: decision, Settled: *s}, nil
		}
		if err := d.tick(ctx); err != nil {
			return Exchange{}, err
		}
	}
}

// newVerdictID names a verdict: its lane's exchange and 128 random bits, so
// a settle carrying it back answers exactly this one, and no image can make
// one up without reading the verdict.
func newVerdictID(seq int64) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%d-%s", seq, hex.EncodeToString(b[:]))
}

// readSettled reads this exchange's settle: nil while there is none (no
// file, or a leftover of an earlier exchange), a violation for one of an
// exchange nobody began.
func (d *LaneDriver) readSettled() (*Settled, error) {
	raw, err := d.read(StepSettled, MaxSmallStepBytes)
	if err != nil || raw == nil {
		return nil, err
	}
	s, err := ReadSettled(raw)
	if err != nil {
		return nil, err
	}
	switch {
	case s.Seq < d.Lane.Seq():
		return nil, nil
	case s.Seq > d.Lane.Seq():
		return nil, d.settleViolation("a step nobody asked for")
	}
	return &s, nil
}

// settles judges this exchange's settle against the verdict given, "" while
// none was: it names that verdict, or it is the container's own close at its
// hold bound (closed), which names none. Anything else is a settle nobody
// asked for, whenever it lands, and nothing is recorded as its outcome.
//
// A close answers no verdict, so its time is what is checked: one before the
// hold bound is a settle without a verdict under another name.
func (d *LaneDriver) settles(s Settled, id string) (closed bool, err error) {
	expired := s.Error != nil && s.Error.Kind == KindHoldExpired
	switch {
	case expired && s.VerdictID != "":
		return false, d.settleViolation("closed at the hold bound (" + KindHoldExpired + "), yet it names a verdict")
	case expired && d.age() < d.Limits.Hold-holdSlack:
		return false, d.settleViolation("closed (" + KindHoldExpired + ") before its hold bound")
	case expired:
		return true, nil
	case id == "":
		return false, d.settleViolation("settled without a verdict")
	case s.VerdictID != id:
		return false, d.settleViolation("settled, but not answering this lane's verdict (verdictId)")
	}
	return false, nil
}

func (d *LaneDriver) settleViolation(reason string) error {
	return &servicehost.ViolationError{Name: LanePath(d.Index, StepSettled), Reason: reason}
}

// holdSlack is how early a container's clock may put its hold bound: one
// that counts in whole seconds (date +%s) reaches it up to a second early.
const holdSlack = 2 * time.Second

// age is how long ago this exchange's poll was written, by whichever clock
// says longer: a container may count on the wall clock or on the monotonic
// one, and a suspended host moves only the first. The container counts from
// its hand-over, which comes after the poll, so an exchange younger than the
// hold bound is one no container could have held that long.
func (d *LaneDriver) age() time.Duration {
	now := d.Now()
	return max(now.Sub(d.polled), now.Round(0).Sub(d.polled.Round(0)))
}

// closed looks for a settle of this exchange while no verdict of it has been
// written: true for the container's own close at its hold bound, a
// violation for any other, an image that acknowledged on its own.
func (d *LaneDriver) closed() (bool, error) {
	s, err := d.readSettled()
	if err != nil || s == nil {
		return false, err
	}
	return d.settles(*s, "")
}

// lastDelivery is the receipt of a decision on a message: what it says, unless
// the message goes back to its broker for the last time.
func (d *LaneDriver) lastDelivery(msg HandedMessage, decision Decision) Receipt {
	if d.Limit == nil {
		return decision.Receipt
	}
	limit, _ := d.Limit()
	r, _ := DeadLettered(decision, msg.DeliveryCount, limit, d.Judge.AtMostOnce)
	return r
}

// recordClose writes the receipt of a message its container gave back at the
// hold bound. An accepted message (or its duplicate) keeps its own: its run
// exists, whatever became of the delivery. written says the decided receipt
// is already there. The exchange is over, so a receipt that cannot be
// written is told and holds nothing.
func (d *LaneDriver) recordClose(ctx context.Context, msg HandedMessage, decided Receipt, written bool) {
	r := Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedHoldExpired}
	if d.Judge.AtMostOnce {
		// Given back, at most once, is forgotten.
		r.Outcome = artifacts.ReceiptDropped
	}
	if decided.Outcome == artifacts.ReceiptAccepted || decided.Outcome == artifacts.ReceiptDuplicate {
		r = decided
	}
	if r.Outcome == artifacts.ReceiptReleased {
		r = d.lastDelivery(msg, Decision{Disposition: Wait, Receipt: r})
	}
	// The container gave the message back at the hold bound: a lease the Orker
	// let run out, whatever came of the receipt.
	d.m().LeaseLost(HoldExpired)
	d.m().Settled(settledOf(msg, r, d.Now()))
	if written && r.Outcome == decided.Outcome {
		return
	}
	if err := d.Recorder.Record(ctx, msg, d.Lane.Seq(), r); err != nil {
		d.receiptFailed(msg, err)
	}
}

// receiptFailed tells of a receipt that could not be written, naming the
// message whose it is.
func (d *LaneDriver) receiptFailed(msg HandedMessage, err error) {
	d.m().Error(ErrReceipt)
	d.failed("receipt", fmt.Errorf("message %q: %w", msg.ID, err))
}

// settledCounted counts a delivery whose verdict was settled. A settle that did
// not take effect settled nothing: the broker ended the lease (the message will
// be delivered again), or could not take the settle, so it is told as what it
// is and the delivery is not counted, to be counted when it is delivered again.
func (d *LaneDriver) settledCounted(msg HandedMessage, r Receipt, s Settled) {
	if s.Error == nil {
		d.m().Settled(settledOf(msg, r, d.Now()))
		return
	}
	switch s.Error.Kind {
	case KindLeaseLost:
		d.m().LeaseLost(LeaseLost)
	case KindTransient, KindRefused:
		d.m().Error(ErrSettle)
	}
}

// ErrAskUnwritable is a step the Orker could not write under ask/: its own
// filesystem failed, and the attempt ends.
var ErrAskUnwritable = errors.New("a step could not be written under ask/")

// ErrReceiptRequired is a required receipt that could not be written: the
// verdict waits.
var ErrReceiptRequired = errors.New("a required receipt could not be written")

// HoldExpired reports whether the container closed the held exchange
// itself at its hold bound, and writes the release's receipt.
func (d *LaneDriver) HoldExpired(ctx context.Context, msg HandedMessage) (bool, error) {
	d.step()
	closed, err := d.closed()
	if err != nil || !closed {
		return false, err
	}
	d.recordClose(ctx, msg, Receipt{}, false)
	d.Lane.Close()
	d.flying("", time.Time{})
	return true, nil
}

// read reads a step of this lane: nil when it is not there yet.
func (d *LaneDriver) read(step string, bound int64) ([]byte, error) {
	raw, err := d.Steps.ReadStep(LanePath(d.Index, step), bound)
	if errors.Is(err, servicehost.ErrNotYet) {
		return nil, nil
	}
	return raw, err
}

// tick waits one look and counts a missed deadline. A lane wedged for
// longer than the profile's longest hold ends the attempt by itself; the
// instance's watchdog judges the lanes together (servicehost.Unresponsive).
func (d *LaneDriver) tick(ctx context.Context) error {
	d.step()
	ends, late := d.Lane.TickLate(d.Now())
	if late {
		// Counted when the deadline passes, not when the step arrives.
		d.m().Error(ErrLate)
	}
	if ends {
		return fmt.Errorf("%w: lane %d had three late exchanges in a row", ErrUnresponsive, d.Index)
	}
	if wedged, since := d.Lane.Wedged(); wedged && d.Limits.Hold > 0 && d.Now().Sub(since) > d.Limits.Hold {
		return fmt.Errorf("%w: %s", ErrUnresponsive, servicehost.PastTheHold(d.Index))
	}
	t := time.NewTimer(lookEvery)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
