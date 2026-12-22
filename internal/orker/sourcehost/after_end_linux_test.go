//go:build linux

package sourcehost

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestLane_SecondAnswerWhileHeldEndsTheAttempt: once a message is held, an
// empty.json carrying the seq of the poll the message answered is found within
// a second and ends the attempt SERVICE_CONTRACT_VIOLATION.
func TestLane_SecondAnswerWhileHeldEndsTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		door := &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}
		in, src, _ := newInstanceFixture(t, door, 1, readyStatus, `{"status":"PAID","id":"1"}`)
		r := runInstance(in)
		waitFor(t, "a message held", func() bool {
			in.mu.Lock()
			defer in.mu.Unlock()
			return len(in.held) == 1
		})
		seq := in.Drivers[0].Lane.Seq()
		src.rename(LanePath(0, StepEmpty), []byte(`{"schemaVersion":1,"seq":`+itoa(seq)+`}`))
		select {
		case e := <-r.done:
			if e.Reason != eventsources.ReasonServiceContractViolation || !strings.Contains(e.Detail, "a second answer to one poll") {
				t.Fatalf("ended %+v, want %s naming a second answer to one poll", e, eventsources.ReasonServiceContractViolation)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a second answer while a message was held did not end the attempt")
		}
	})
}

// TestLane_SecondAnswerDuringSettleEndsTheAttempt: an empty.json carrying the
// seq of the poll a verdict is settling is found by the settle loop and ends
// the attempt SERVICE_CONTRACT_VIOLATION.
func TestLane_SecondAnswerDuringSettleEndsTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var clock laterClock
		door := &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}
		d, src, _ := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
		d.Now = clock.now
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		held, err := d.Poll(ctx, 0)
		if err != nil || held.Kind != ExchangeHeld {
			t.Fatalf("the held exchange: %+v, %v", held, err)
		}
		src.mute.Store(true)
		done := make(chan error, 1)
		go func() {
			_, err := d.Verdict(ctx, held.Message, Decision{Disposition: Wait, Action: ActionRelease,
				Receipt: Receipt{Outcome: artifacts.ReceiptReleased}})
			done <- err
		}()
		time.Sleep(3 * lookEvery)
		seq := d.Lane.Seq()
		src.rename(LanePath(0, StepEmpty), []byte(`{"schemaVersion":1,"seq":`+itoa(seq)+`}`))
		clock.by.Store(int64(2 * time.Second))
		select {
		case err := <-done:
			var v *servicehost.ViolationError
			if !errors.As(err, &v) || !strings.Contains(v.Reason, "a second answer to one poll") {
				t.Fatalf("the settle wait ended %v, want a violation", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a second answer while a verdict was settling did not end the attempt")
		}
	})
}

// TestInstance_StopSweepSkipsAStalledLane: a lane still inside its goroutine
// when lanesEnd fires is skipped by the stop sweep and counted as stalled, and
// the sweep never reads its live driver (run under -race).
func TestInstance_StopSweepSkipsAStalledLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		door := &blockedOfferDoor{fakeDoor: &fakeDoor{}, entered: make(chan struct{}, 1), release: make(chan struct{})}
		in, src, _ := newInstanceFixture(t, door, 1, readyStatus, `{"status":"PAID","id":"1"}`)
		var rec recMetrics
		in.Metrics = &rec
		in.Drivers[0].Metrics = &rec
		r := runInstance(in)
		select {
		case <-door.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("the lane never entered its offer")
		}
		seq := in.Drivers[0].Lane.Seq()
		src.rename(LanePath(0, StepEmpty), []byte(`{"schemaVersion":1,"seq":`+itoa(seq)+`}`))
		e, _ := r.stopped()
		close(door.release)
		deadline := time.Now().Add(5 * time.Second)
		for !in.Drivers[0].done.Load() {
			if time.Now().After(deadline) {
				t.Fatal("the stalled lane did not end after its offer was released")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if e != (Ending{}) {
			t.Fatalf("ending %+v, want a clean stop", e)
		}
		if got := rec.count(ErrAfterEnd); got != 0 {
			t.Fatalf("the stop sweep read a stalled lane: after_end counted %d", got)
		}
		if rec.count(ErrInternal) == 0 {
			t.Fatal("the stalled lane was not counted as today's stalled")
		}
	})
}

// blockedOfferDoor blocks the lane's Offer until release, so its goroutine is
// still running when lanesEnd fires.
type blockedOfferDoor struct {
	*fakeDoor
	entered chan struct{}
	release chan struct{}
}

func (d *blockedOfferDoor) Offer(context.Context, Offer) (Answer, error) {
	select {
	case d.entered <- struct{}{}:
	default:
	}
	<-d.release
	return Answer{Kind: AnswerWait, Cause: "pool"}, nil
}

// TestInstance_ViolationBehindAnotherEndingIsLoggedAndCounted: finish keeps
// the first ending; a later non-empty ending, and a violation in particular,
// is logged at Warn with its bounded detail and counted as after_end.
func TestInstance_ViolationBehindAnotherEndingIsLoggedAndCounted(t *testing.T) {
	var rec recMetrics
	var logs []string
	in := &Instance{Metrics: &rec, Warn: func(msg string, args ...any) {
		logs = append(logs, fmt.Sprintf("%s %v", msg, args))
	}}
	in.finish(Ending{Reason: eventsources.ReasonServiceExited, Retried: true})
	first := <-in.end
	if first.Reason != eventsources.ReasonServiceExited {
		t.Fatalf("first ending = %+v, want SERVICE_EXITED", first)
	}
	reason := strings.Repeat("x", 300) + "\n\xff"
	v := &servicehost.ViolationError{Name: "lanes/0/empty.json", Reason: reason}
	in.finish(violationEnding(v))
	if got := rec.count(ErrAfterEnd); got != 1 {
		t.Fatalf("after_end counted %d, want 1", got)
	}
	if len(logs) != 1 {
		t.Fatalf("logged %d lines, want 1", len(logs))
	}
	wantDetail := "lanes/0/empty.json: " + SafeWord(reason, 128)
	if !strings.Contains(logs[0], wantDetail) || strings.ContainsRune(logs[0], '\n') || !utf8.ValidString(logs[0]) {
		t.Fatalf("log = %q, want the bounded detail %q", logs[0], wantDetail)
	}
	if got := strings.Count(logs[0], "x"); got != 128 {
		t.Fatalf("log carries %d x's, want the reason bounded to 128", got)
	}
	// A later ending that is not a violation is also bounded and counted.
	in.finish(Ending{Reason: eventsources.ReasonServiceUnresponsive, Retried: true, Detail: strings.Repeat("y", 300)})
	if got := rec.count(ErrAfterEnd); got != 2 || len(logs) != 2 {
		t.Fatalf("after_end %d, logs %d; want 2", rec.count(ErrAfterEnd), len(logs))
	}
	if got := strings.Count(logs[1], "y"); got != 128 {
		t.Fatalf("the later ending's detail carries %d y's, want 128", got)
	}
}

// TestInstance_SecondAnswerViolationIsNotCountedAfterEnd: a second answer
// that ended the attempt is consumed as its ending; the stop sweep does not
// count or warn about the same answer again. Another answer the sweep finds
// behind a different ending is still counted and warned once.
func TestInstance_SecondAnswerViolationIsNotCountedAfterEnd(t *testing.T) {
	t.Run("the violation that ended the attempt is not counted again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			door := &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}
			in, src, _ := newInstanceFixture(t, door, 1, readyStatus, `{"status":"PAID","id":"1"}`)
			var rec recMetrics
			in.Metrics = &rec
			in.Drivers[0].Metrics = &rec
			warns := 0
			in.Warn = func(string, ...any) { warns++ }
			r := runInstance(in)
			waitFor(t, "a message held", func() bool {
				in.mu.Lock()
				defer in.mu.Unlock()
				return len(in.held) == 1
			})
			seq := in.Drivers[0].Lane.Seq()
			src.rename(LanePath(0, StepEmpty), []byte(`{"schemaVersion":1,"seq":`+itoa(seq)+`}`))
			select {
			case e := <-r.done:
				if e.Reason != eventsources.ReasonServiceContractViolation || !strings.Contains(e.Detail, "a second answer to one poll") {
					t.Fatalf("ended %+v, want %s naming a second answer to one poll", e, eventsources.ReasonServiceContractViolation)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("a second answer while a message was held did not end the attempt")
			}
			if got := rec.count(ErrAfterEnd); got != 0 {
				t.Fatalf("after_end counted %d for the violation that was the ending, want 0", got)
			}
			if warns != 0 {
				t.Fatalf("Warn logged %d after-end lines for the violation that was the ending, want 0", warns)
			}
			if err := in.Drivers[0].secondAnswer(); err != nil {
				t.Fatalf("the consumed second answer was read again: %v", err)
			}
		})
	})

	t.Run("a different finding behind another ending is counted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			in, src, _ := newInstanceFixture(t, &fakeDoor{}, 1, readyStatus)
			var rec recMetrics
			in.Metrics = &rec
			var warns []string
			in.Warn = func(msg string, args ...any) {
				warns = append(warns, fmt.Sprintf("%s %v", msg, args))
			}
			in.finish(Ending{Reason: eventsources.ReasonServiceExited, Retried: true})
			<-in.end
			d := in.Drivers[0]
			d.answeredSeq, d.closedMessage = 1, 1
			src.rename(LanePath(0, StepEmpty), []byte(`{"schemaVersion":1,"seq":1}`))
			d.done.Store(true)
			in.sweepLanes(false)
			if got := rec.count(ErrAfterEnd); got != 1 {
				t.Fatalf("after_end counted %d for a late answer behind another ending, want 1", got)
			}
			if len(warns) != 1 || !strings.Contains(warns[0], "a second answer to one poll") {
				t.Fatalf("Warn logged %v, want one after-end line naming the second answer", warns)
			}
		})
	})
}
