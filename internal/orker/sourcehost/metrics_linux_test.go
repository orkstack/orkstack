//go:build linux

package sourcehost

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestRecords_CountEachReceiptAttempted: a receipt counts as written when the
// store has it and as dropped when it could not be written; a filtered one the
// instance samples away is no attempt and counts nothing.
func TestRecords_CountEachReceiptAttempted(t *testing.T) {
	r, store, _ := newRecords(t)
	var rec recMetrics
	r.Metrics = &rec
	lane := r.Lane(0)
	_ = lane.Record(t.Context(), delivered("m-1"), 1, Receipt{Outcome: artifacts.ReceiptAccepted, RunID: "ork-1"})
	store.fail = 1
	_ = lane.Record(t.Context(), delivered("m-2"), 2, Receipt{Outcome: artifacts.ReceiptAccepted, RunID: "ork-2"})
	_ = lane.Record(t.Context(), delivered("m-3"), 3, Receipt{Outcome: artifacts.ReceiptFiltered, Sampled: true})
	_ = lane.Record(t.Context(), delivered("m-4"), 4, Receipt{Outcome: artifacts.ReceiptFiltered, Sampled: true})
	if want := []string{"written", "dropped", "written"}; !slices.Equal(rec.receipts, want) {
		t.Fatalf("receipts %v, want %v", rec.receipts, want)
	}
}

// TestLane_CountsADeliveryThroughItsSettlement: a delivery is counted once, when
// it settles, with the message's size, how long it took and how old it was; and
// it is in flight, accepting, from being handed over until then.
func TestLane_CountsADeliveryThroughItsSettlement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		door := &fakeDoor{offers: []func(Offer) (Answer, error){answer(AnswerProceed)}, starts: []func(Start) (Answer, error){startAnswer(AnswerAccepted)}}
		d, src, _ := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
		var rec recMetrics
		d.Metrics = &rec
		src.publishedAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		ex, err := d.Poll(ctx, 0)
		if err != nil || ex.Kind != ExchangeSettled {
			t.Fatalf("%+v, %v", ex, err)
		}
		if len(rec.settled) != 1 {
			t.Fatalf("settled %+v; want one delivery", rec.settled)
		}
		got := rec.settled[0]
		if got.Outcome != "accepted" || got.Reason != "" || got.Cause != "" || got.Accept <= 0 || got.Age < time.Minute {
			t.Fatalf("settled %+v; want accepted, no reason or cause, a duration and an age of a minute at least", got)
		}
		if !slices.Equal(rec.sizes, []int64{int64(len(`{"status":"PAID","id":"o-1"}`))}) {
			t.Fatalf("sizes %v", rec.sizes)
		}
		if rec.flightMax[PhaseAccepting] != 1 || rec.flight[PhaseAccepting] != 0 {
			t.Fatalf("in flight: most %d, now %d; want 1 and 0", rec.flightMax[PhaseAccepting], rec.flight[PhaseAccepting])
		}
	})
}

// TestLane_ARejectionIsCountedWithItsReason: the outcome and the reason of a
// message that can never be accepted.
func TestLane_ARejectionIsCountedWithItsReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		door := &fakeDoor{offers: []func(Offer) (Answer, error){answer(AnswerReject)}}
		d, _, _ := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
		var rec recMetrics
		d.Metrics = &rec
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if ex, err := d.Poll(ctx, 0); err != nil || ex.Kind != ExchangeSettled {
			t.Fatalf("%+v, %v", ex, err)
		}
		if len(rec.settled) != 1 || rec.settled[0].Outcome != "rejected" || rec.settled[0].Reason != "MESSAGE_FIELD_TYPE" || rec.settled[0].Cause != "" {
			t.Fatalf("settled %+v", rec.settled)
		}
	})
}

// TestLane_ASettleThatDidNotTakeEffect: a lease the broker ended is counted as
// lease_lost, a settle the broker could not take as an error of kind settle,
// and neither is a delivery settled: it is counted only when it is settled.
func TestLane_ASettleThatDidNotTakeEffect(t *testing.T) {
	tests := []struct {
		name, verdictAs string
		wantLeases      []string
		wantErrors      []string
		wantSettled     int
	}{
		{"lease lost", `"ok":false,"error":{"kind":"lease_lost","code":"x"}`, []string{"lease_lost"}, nil, 0},
		{"transient", `"ok":false,"error":{"kind":"transient","code":"x"}`, nil, []string{"settle"}, 0},
		{"refused", `"ok":false,"error":{"kind":"refused","code":"x"}`, nil, []string{"settle"}, 0},
		{"taken", `"ok":true`, nil, nil, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				door := &fakeDoor{offers: []func(Offer) (Answer, error){answer(AnswerProceed)}, starts: []func(Start) (Answer, error){startAnswer(AnswerAccepted)}}
				d, src, _ := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
				var rec recMetrics
				d.Metrics = &rec
				src.verdictAs = tt.verdictAs
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if ex, err := d.Poll(ctx, 0); err != nil || ex.Kind != ExchangeSettled {
					t.Fatalf("%+v, %v", ex, err)
				}
				if !slices.Equal(rec.leases, tt.wantLeases) || !slices.Equal(rec.errors(), tt.wantErrors) || len(rec.settled) != tt.wantSettled {
					t.Fatalf("leases %v errors %v settled %d; want %v %v %d", rec.leases, rec.errors(), len(rec.settled), tt.wantLeases, tt.wantErrors, tt.wantSettled)
				}
			})
		})
	}
}

// TestLane_AHoldBoundCloseIsALeaseTheOrkerLost: a message its container gave
// back at the hold bound is counted as hold_expired, released for a timeout,
// and one whose run exists keeps the outcome that run gave it.
func TestLane_AHoldBoundCloseIsALeaseTheOrkerLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var clock laterClock
		d, src, _ := newDriverFixture(t, &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}, `{"status":"PAID","id":"o-1"}`)
		d.Now = clock.now
		var rec recMetrics
		d.Metrics = &rec
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		held, err := d.Poll(ctx, 0)
		if err != nil || held.Kind != ExchangeHeld {
			t.Fatalf("%+v, %v; want it held", held, err)
		}
		if rec.flight[PhaseAccepting] != 1 {
			t.Fatalf("a message in hand is in flight, accepting, until it is parked or settled: %v", rec.flight)
		}
		clock.by.Store(int64(d.Limits.Hold))
		src.rename(LanePath(0, StepSettled), []byte(`{"schemaVersion":1,"seq":1,"ok":false,"error":{"kind":"hold_expired","code":"x"}}`))
		if expired, err := d.HoldExpired(ctx, held.Message); err != nil || !expired {
			t.Fatalf("%v, %v", expired, err)
		}
		if !slices.Equal(rec.leases, []string{"hold_expired"}) || len(rec.settled) != 1 || rec.settled[0].Outcome != "released" ||
			rec.settled[0].Reason != eventsources.ReasonMessageReleasedHoldExpired || rec.settled[0].Cause != "timeout" {
			t.Fatalf("leases %v settled %+v", rec.leases, rec.settled)
		}
		if rec.flight[PhaseAccepting] != 0 {
			t.Fatalf("in flight %v after the exchange closed", rec.flight)
		}
	})
}

// TestLane_ACallThatGotNoAnswerIsAnErrorOfItsKind: what a decision waited for,
// told by which call failed.
func TestLane_ACallThatGotNoAnswerIsAnErrorOfItsKind(t *testing.T) {
	t.Run("offer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d, _, _ := newDriverFixture(t, &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}, `{"status":"PAID","id":"o-1"}`)
			var rec recMetrics
			d.Metrics = &rec
			pollOnce(t, d)
			if !slices.Equal(rec.errors(), []string{"offer"}) {
				t.Fatalf("errors %v", rec.errors())
			}
		})
	})
	t.Run("start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			door := &fakeDoor{offers: []func(Offer) (Answer, error){answer(AnswerProceed)}, starts: []func(Start) (Answer, error){unreachable[Start]()}}
			d, _, _ := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
			var rec recMetrics
			d.Metrics = &rec
			pollOnce(t, d)
			if !slices.Equal(rec.errors(), []string{"start"}) {
				t.Fatalf("errors %v", rec.errors())
			}
		})
	})
	t.Run("upload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			door := &fakeDoor{offers: []func(Offer) (Answer, error){answer(AnswerProceed)}, starts: []func(Start) (Answer, error){startAnswer(AnswerAccepted)}}
			d, _, _ := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
			d.Judge.Stager = &fakeStager{err: errors.New("store down")}
			door.offers = []func(Offer) (Answer, error){func(Offer) (Answer, error) {
				return Answer{Kind: AnswerProceed, Parts: []Part{{Input: "body", Kind: PartBody}}}, nil
			}}
			var rec recMetrics
			d.Metrics = &rec
			pollOnce(t, d)
			if !slices.Equal(rec.errors(), []string{"upload"}) {
				t.Fatalf("errors %v", rec.errors())
			}
		})
	})
	t.Run("confirm", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			door := &fakeDoor{confirm: []func() (Confirmation, error){func() (Confirmation, error) { return Confirmation{}, errors.New("connection refused") }}}
			d, _, _ := newDriverFixture(t, door, `{"status":"UNPAID","id":"o-1"}`)
			var rec recMetrics
			d.Metrics = &rec
			pollOnce(t, d)
			if !slices.Equal(rec.errors(), []string{"confirm"}) {
				t.Fatalf("errors %v", rec.errors())
			}
		})
	})
	t.Run("receipt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			door := &fakeDoor{offers: []func(Offer) (Answer, error){answer(AnswerProceed)}, starts: []func(Start) (Answer, error){startAnswer(AnswerAccepted)}}
			d, _, mem := newDriverFixture(t, door, `{"status":"PAID","id":"o-1"}`)
			mem.fail = true
			var rec recMetrics
			d.Metrics = &rec
			pollOnce(t, d)
			if !slices.Equal(rec.errors(), []string{"receipt"}) {
				t.Fatalf("errors %v", rec.errors())
			}
		})
	})
}

func pollOnce(t *testing.T, d *LaneDriver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := d.Poll(ctx, 0); err != nil && !errors.Is(err, ErrReceiptRequired) {
		t.Fatal(err)
	}
}

// TestLane_ALateStepIsCountedWhenItsDeadlinePasses: once per late step, at the
// deadline, and not again for each look that finds it still late.
func TestLane_ALateStepIsCountedWhenItsDeadlinePasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _, _ := newDriverFixture(t, &fakeDoor{})
		var rec recMetrics
		d.Metrics = &rec
		now := time.Now()
		d.Now = func() time.Time { return now }
		d.Limits.Hold = time.Hour
		d.Lane.Begin()
		d.Lane.Await(now, time.Millisecond)
		if err := d.tick(context.Background()); err != nil || rec.count("late") != 0 {
			t.Fatalf("before the deadline: %v, late %d", err, rec.count("late"))
		}
		for range 3 {
			now = now.Add(10 * time.Millisecond)
			if err := d.tick(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if rec.count("late") != 1 {
			t.Fatalf("late %d; want 1 for one late step looked at three times", rec.count("late"))
		}
	})
}

// TestInstance_ARecurrenceIsCountedAndEverythingHeldIsGivenBack: with the
// engine unreachable on every offer, an instance waits, parks, probes and tries
// one message, which fails again (a recurrence); every count it made is
// balanced when it stops: nothing is left in flight.
func TestInstance_ARecurrenceIsCountedAndEverythingHeldIsGivenBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		door := &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}
		in, _, _ := newInstanceFixture(t, door, 1, readyStatus,
			`{"status":"PAID","id":"1"}`, `{"status":"PAID","id":"2"}`, `{"status":"PAID","id":"3"}`, `{"status":"PAID","id":"4"}`)
		var rec recMetrics
		in.Metrics = &rec
		for _, d := range in.Drivers {
			d.Metrics = &rec
		}
		in.Config.Park = 300 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan Ending, 1)
		go func() { done <- in.Run(ctx) }()
		var parked bool
		waitFor(t, "a recurrence", func() bool {
			// The snapshot is taken before the recorder is locked: the
			// instance calls its metrics with its own lock held, so holding
			// the recorder's lock into Snapshot would invert that order and
			// deadlock the bubble, whose clock a mutex wait does not move.
			parked = parked || in.Snapshot().OldestInFlight > 0
			rec.mu.Lock()
			defer rec.mu.Unlock()
			return len(rec.recurrences) > 0
		})
		cancel()
		<-done
		// The instance has ended, and with it everything that counts.
		if len(rec.began) == 0 || rec.began[0] != "engine" || len(rec.probes) == 0 || rec.probes[0] != "admitted" || rec.recurrences[0] != "engine" {
			t.Fatalf("waits %v probes %v recurrences %v", rec.began, rec.probes, rec.recurrences)
		}
		if !parked {
			t.Fatal("a message held was never the oldest in flight")
		}
		if rec.flightMax[PhaseParked] == 0 || rec.flight[PhaseAccepting] != 0 || rec.flight[PhaseParked] != 0 {
			t.Fatalf("in flight now %v, most %v; want it parked at some point and nothing left", rec.flight, rec.flightMax)
		}
		var released int
		for _, s := range rec.settled {
			if s.Outcome == "released" {
				released++
				if s.Cause != "accept_failing" && s.Cause != "engine" && s.Cause != "stopped" {
					t.Errorf("released for cause %q", s.Cause)
				}
			}
		}
		if released == 0 || rec.count("offer") == 0 {
			t.Fatalf("released %d, offer errors %d", released, rec.count("offer"))
		}
	})
}

// TestInstance_ACheckThatFailsIsCountedOnceUntilItPasses: a container whose
// check does not pass is one error, not one per status it writes.
func TestInstance_ACheckThatFailsIsCountedOnceUntilItPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, src, _ := newInstanceFixture(t, acceptingDoor(), 1, `{"schemaVersion":1,"ready":true,"check":{"ok":false,"reason":"UNREACHABLE"}}`)
		var rec recMetrics
		in.Metrics = &rec
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan Ending, 1)
		go func() { done <- in.Run(ctx) }()
		waitFor(t, "three statuses", func() bool { return src.statuses.Load() >= 3 })
		src.mu.Lock()
		src.status = readyStatus
		src.mu.Unlock()
		waitFor(t, "a status that passes", func() bool { return in.Snapshot().State == StateActive })
		src.mu.Lock()
		src.status = `{"schemaVersion":1,"ready":true,"check":{"ok":false,"reason":"UNREACHABLE"}}`
		src.mu.Unlock()
		waitFor(t, "a second failing check", func() bool { return rec.count("check") == 2 })
		cancel()
		<-done
		if n := rec.count("check"); n != 2 {
			t.Fatalf("check errors %d; want 2 (one for each time it began to fail)", n)
		}
	})
}

// TestLaneTick_TellsWhenALateStepIsNew: Lane.TickLate says a step became late
// at this look, once.
func TestLaneTick_TellsWhenALateStepIsNew(t *testing.T) {
	var l servicehost.Lane
	now := time.Now()
	l.Begin()
	l.Await(now, time.Second)
	if _, late := l.TickLate(now); late {
		t.Fatal("late before its deadline")
	}
	if _, late := l.TickLate(now.Add(2 * time.Second)); !late {
		t.Fatal("not late after its deadline")
	}
	if _, late := l.TickLate(now.Add(3 * time.Second)); late {
		t.Fatal("the same late step reported again")
	}
}

// hangs is a door whose named call never answers until its context ends, as an
// engine that holds a connection open does.
type hangs struct {
	*fakeDoor
	call string
}

func (h hangs) Offer(ctx context.Context, o Offer) (Answer, error) {
	if h.call == ErrOffer {
		<-ctx.Done()
		return Answer{}, ctx.Err()
	}
	return h.fakeDoor.Offer(ctx, o)
}

func (h hangs) Start(ctx context.Context, s Start) (Answer, error) {
	if h.call == ErrStart {
		<-ctx.Done()
		return Answer{}, ctx.Err()
	}
	return h.fakeDoor.Start(ctx, s)
}

func (h hangs) Confirm(ctx context.Context, r int64) (Confirmation, error) {
	if h.call == ErrConfirm {
		<-ctx.Done()
		return Confirmation{}, ctx.Err()
	}
	return h.fakeDoor.Confirm(ctx, r)
}

type hangingStager struct{}

func (hangingStager) Stage(ctx context.Context, _ HandedMessage, _ Part, _ []byte) (StagedPart, error) {
	<-ctx.Done()
	return StagedPart{}, ctx.Err()
}

// TestLane_ACallThatHungPastTheTryIsAnErrorOfItsKind: a try that runs out while
// a call to the engine or the store is in flight is that call's error, counted
// once, and the message waits (timeout).
func TestLane_ACallThatHungPastTheTryIsAnErrorOfItsKind(t *testing.T) {
	for _, call := range []string{ErrOffer, ErrStart, ErrUpload, ErrConfirm} {
		t.Run(call, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				door := &fakeDoor{offers: []func(Offer) (Answer, error){func(Offer) (Answer, error) {
					return Answer{Kind: AnswerProceed, Parts: []Part{{Input: "body", Kind: PartBody}}}, nil
				}}, starts: []func(Start) (Answer, error){startAnswer(AnswerAccepted)}}
				body := `{"status":"PAID","id":"o-1"}`
				if call == ErrConfirm {
					body = `{"status":"UNPAID","id":"o-1"}`
				}
				d, _, _ := newDriverFixture(t, hangs{door, call}, body)
				if call == ErrUpload {
					d.Judge.Stager = hangingStager{}
				}
				d.Limits.Try = 50 * time.Millisecond
				var rec recMetrics
				d.Metrics = &rec
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				ex, err := d.Poll(ctx, 0)
				if err != nil || ex.Kind != ExchangeHeld {
					t.Fatalf("%+v, %v; want the message held", ex, err)
				}
				if !slices.Equal(rec.errors(), []string{call}) {
					t.Fatalf("errors %v; want one %q", rec.errors(), call)
				}
			})
		})
	}
}

// probePanics is a Metrics whose first Probe panics, as a bug in the instance's
// own loop would.
type probePanics struct {
	*recMetrics
	once sync.Once
}

func (p *probePanics) Probe(result string) {
	p.recMetrics.Probe(result)
	p.once.Do(func() { panic("a probe that is a bug") })
}

// TestInstance_APanicInItsLoopStillEndsWhatItCounts: the loop is recovered
// inside Run, which then ends its lanes and its counts as it always does: no
// message is left in flight, no wait left open, and a lane that is late counts
// nothing after it. The attempt ends as the Orker's own failure.
func TestInstance_APanicInItsLoopStillEndsWhatItCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		door := &fakeDoor{offers: []func(Offer) (Answer, error){unreachable[Offer]()}}
		in, _, _ := newInstanceFixture(t, door, 1, readyStatus,
			`{"status":"PAID","id":"1"}`, `{"status":"PAID","id":"2"}`, `{"status":"PAID","id":"3"}`)
		p := &probePanics{recMetrics: &recMetrics{}}
		in.Metrics = p
		for _, d := range in.Drivers {
			d.Metrics = p
		}
		in.Config.Park = 300 * time.Millisecond
		e := in.Run(context.Background())
		if e.Reason != eventsources.ReasonServiceHostStalled || !e.Retried {
			t.Fatalf("ended %+v; want the Orker's own failure, retried", e)
		}
		rec := p.recMetrics
		if rec.count(ErrPanic) != 1 {
			t.Fatalf("errors %v; want one panic", rec.errors())
		}
		if len(rec.began) != len(rec.ended) {
			t.Fatalf("waits began %v, ended %v: one is left open", rec.began, rec.ended)
		}
		if rec.flight[PhaseAccepting] != 0 || rec.flight[PhaseParked] != 0 {
			t.Fatalf("in flight %v after the instance ended", rec.flight)
		}
		in.Drivers[0].flying(PhaseAccepting, time.Now())
		if rec.flight[PhaseAccepting] != 0 {
			t.Fatalf("a late lane counted in flight after the end: %v", rec.flight)
		}
	})
}
