package sourcehost

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// recMetrics records every call an instance makes of its Metrics, to be read
// back by a test.
type recMetrics struct {
	mu          sync.Mutex
	settled     []MessageSettled
	sizes       []int64
	flight      map[string]int64
	flightMax   map[string]int64
	began       []string
	ended       []string
	lasted      []time.Duration
	recurrences []string
	probes      []string
	throttled   int
	leases      []string
	errs        []string
	logs        int64
	buffer      map[string]int64
	receipts    []string
}

func (r *recMetrics) Settled(m MessageSettled) { r.lock(func() { r.settled = append(r.settled, m) }) }
func (r *recMetrics) Size(n int64)             { r.lock(func() { r.sizes = append(r.sizes, n) }) }
func (r *recMetrics) InFlight(phase string, delta int64) {
	r.lock(func() {
		if r.flight == nil {
			r.flight, r.flightMax = map[string]int64{}, map[string]int64{}
		}
		r.flight[phase] += delta
		r.flightMax[phase] = max(r.flightMax[phase], r.flight[phase])
	})
}
func (r *recMetrics) WaitBegan(c string) { r.lock(func() { r.began = append(r.began, c) }) }
func (r *recMetrics) WaitEnded(c string, d time.Duration) {
	r.lock(func() { r.ended, r.lasted = append(r.ended, c), append(r.lasted, d) })
}
func (r *recMetrics) Recurrence(c string) {
	r.lock(func() { r.recurrences = append(r.recurrences, c) })
}
func (r *recMetrics) Probe(res string) { r.lock(func() { r.probes = append(r.probes, res) }) }
func (r *recMetrics) Throttled()       { r.lock(func() { r.throttled++ }) }
func (r *recMetrics) LeaseLost(how string) {
	r.lock(func() { r.leases = append(r.leases, how) })
}
func (r *recMetrics) Error(kind string)   { r.lock(func() { r.errs = append(r.errs, kind) }) }
func (r *recMetrics) LogsDropped(n int64) { r.lock(func() { r.logs += n }) }
func (r *recMetrics) Receipt(result string) {
	r.lock(func() { r.receipts = append(r.receipts, result) })
}
func (r *recMetrics) BufferDropped(when string, n int64) {
	r.lock(func() {
		if r.buffer == nil {
			r.buffer = map[string]int64{}
		}
		r.buffer[when] += n
	})
}

func (r *recMetrics) lock(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f()
}

// errors is the kinds counted, in order.
func (r *recMetrics) errors() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.errs)
}

func (r *recMetrics) count(kind string) int {
	n := 0
	for _, k := range r.errors() {
		if k == kind {
			n++
		}
	}
	return n
}

// TestMetricWords: a wait's cause, a message's cause and reason, and a source's
// image are labels of closed sets (events/09 §3): a word an image, the engine
// or a future release makes up never becomes one.
func TestMetricWords(t *testing.T) {
	t.Run("a wait's cause", func(t *testing.T) {
		for in, want := range map[string]string{
			"admission": "admission", "pool": "pool", "rollout": "rollout", "outage": "outage", "timeout": "timeout",
			"engine": "engine", "broker": "broker", "uncertain": "uncertain",
			"engine_unreachable": "engine", "confirm": "engine", "upload": "outage", "upload_again": "outage",
			"parse_share": "timeout", "refresh": "rollout", "unknown_answer": "rollout", "unknown_part": "rollout",
			"start_answer_unexpected": "rollout", "": "engine", "some image's own word": "engine",
		} {
			if got := WaitCause(in); got != want {
				t.Errorf("WaitCause(%q) = %q, want %q", in, got, want)
			}
		}
	})
	t.Run("a message's reason", func(t *testing.T) {
		for in, want := range map[string]string{
			eventsources.ReasonMessageFieldMissing:          eventsources.ReasonMessageFieldMissing,
			eventsources.ReasonMessageUnprocessable:         eventsources.ReasonMessageUnprocessable,
			eventsources.ReasonMessageDeliveriesExhausted:   eventsources.ReasonMessageDeliveriesExhausted,
			eventsources.ReasonMessageReleasedAcceptFailing: eventsources.ReasonMessageReleasedAcceptFailing,
			eventsources.ReasonPaused:                       eventsources.ReasonPaused,
			"":                                              "", "MESSAGE_MADE_UP_BY_AN_IMAGE": "other", "free text": "other",
		} {
			if got := MessageReason(in); got != want {
				t.Errorf("MessageReason(%q) = %q, want %q", in, got, want)
			}
		}
		if n := len(messageReasons); n >= 20 {
			t.Errorf("%d reasons; the contract's set is closed, under twenty", n)
		}
	})
	t.Run("a source's image", func(t *testing.T) {
		for in, want := range map[string]string{
			"nats-jetstream": "nats-jetstream", "nats": "nats", "sqs": "sqs",
			"": "other", "NATS": "other", "registry.example/team/source:1": "other", "sqs ": "other",
		} {
			if got := ImageLabel(in); got != want {
				t.Errorf("ImageLabel(%q) = %q, want %q", in, got, want)
			}
		}
	})
	t.Run("a message's cause", func(t *testing.T) {
		tests := []struct {
			name string
			r    Receipt
			want string
		}{
			{"accepted has none", Receipt{Outcome: artifacts.ReceiptAccepted}, ""},
			{"filtered has none", Receipt{Outcome: artifacts.ReceiptFiltered, Reason: eventsources.ReasonMessageNotMatched}, ""},
			{"rejected has none", Receipt{Outcome: artifacts.ReceiptRejected, Reason: eventsources.ReasonMessageFieldMissing}, ""},
			{"released after a wait names it", Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "outage"}, "outage"},
			{"released by a recurrence", Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "outage", MetricCause: CauseAcceptFailing}, "accept_failing"},
			{"released as the instance stops", Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "engine_unreachable", MetricCause: CauseStopped}, "stopped"},
			{"released on a pause", Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonPaused}, "stopped"},
			{"released at the hold bound", Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedHoldExpired}, "timeout"},
			{"dead-lettered after a rejection", Receipt{Outcome: artifacts.ReceiptDeadLettered, Reason: eventsources.ReasonMessageDeliveriesExhausted, Cause: eventsources.ReasonMessageFieldMissing}, "rejected"},
			{"dead-lettered after a wait", Receipt{Outcome: artifacts.ReceiptDeadLettered, Reason: eventsources.ReasonMessageDeliveriesExhausted, Cause: "broker"}, "broker"},
			{"dead-lettered after an unreachable engine", Receipt{Outcome: artifacts.ReceiptDeadLettered, Reason: eventsources.ReasonMessageDeliveriesExhausted, Cause: "engine_unreachable"}, "engine"},
			{"dead-lettered with no cause given", Receipt{Outcome: artifacts.ReceiptDeadLettered, Reason: eventsources.ReasonMessageDeliveriesExhausted}, "accept_failing"},
			{"dropped after a rejection", Receipt{Outcome: artifacts.ReceiptDropped, Reason: eventsources.ReasonMessageFieldMissing}, "rejected"},
			{"dropped on a pause", Receipt{Outcome: artifacts.ReceiptDropped, Reason: eventsources.ReasonPaused}, "stopped"},
			{"dead-lettered after an uncertain wait", Receipt{Outcome: artifacts.ReceiptDeadLettered, Reason: eventsources.ReasonMessageDeliveriesExhausted, Cause: "uncertain"}, "engine"},
			{"released after an uncertain wait", Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "uncertain"}, "engine"},
			{"dropped after a wait", Receipt{Outcome: artifacts.ReceiptDropped, Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "pool"}, "pool"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				if got := MessageCause(tt.r); got != tt.want {
					t.Errorf("MessageCause = %q, want %q", got, tt.want)
				}
			})
		}
	})
}

// TestSettledOf: what one delivery's settlement counts: its outcome, a reason
// and a cause only where the outcome has one, how long it took, and a message
// age for an accepted delivery whose message says when it was published.
func TestSettledOf(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	taken, published := now.Add(-3*time.Second), now.Add(-90*time.Second)
	tests := []struct {
		name string
		msg  HandedMessage
		r    Receipt
		want MessageSettled
	}{
		{"accepted", HandedMessage{Taken: taken, PublishedAt: published}, Receipt{Outcome: artifacts.ReceiptAccepted},
			MessageSettled{Outcome: "accepted", Accept: 3 * time.Second, Age: 90 * time.Second}},
		{"accepted with no publish time has no age", HandedMessage{Taken: taken}, Receipt{Outcome: artifacts.ReceiptAccepted},
			MessageSettled{Outcome: "accepted", Accept: 3 * time.Second}},
		{"a duplicate has no age", HandedMessage{Taken: taken, PublishedAt: published}, Receipt{Outcome: artifacts.ReceiptDuplicate},
			MessageSettled{Outcome: "duplicate", Accept: 3 * time.Second}},
		{"filtered carries no reason", HandedMessage{Taken: taken}, Receipt{Outcome: artifacts.ReceiptFiltered, Reason: eventsources.ReasonMessageNotMatched},
			MessageSettled{Outcome: "filtered", Accept: 3 * time.Second}},
		{"rejected has its reason and no cause", HandedMessage{Taken: taken}, Receipt{Outcome: artifacts.ReceiptRejected, Reason: eventsources.ReasonMessageFieldType},
			MessageSettled{Outcome: "rejected", Reason: eventsources.ReasonMessageFieldType, Accept: 3 * time.Second}},
		{"released has both", HandedMessage{Taken: taken}, Receipt{Outcome: artifacts.ReceiptReleased, Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "pool"},
			MessageSettled{Outcome: "released", Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "pool", Accept: 3 * time.Second}},
		{"a made-up reason is other", HandedMessage{Taken: taken}, Receipt{Outcome: artifacts.ReceiptRejected, Reason: "MESSAGE_FROM_AN_IMAGE"},
			MessageSettled{Outcome: "rejected", Reason: "other", Accept: 3 * time.Second}},
		{"a publish time in the future is no age", HandedMessage{Taken: taken, PublishedAt: now.Add(time.Hour)}, Receipt{Outcome: artifacts.ReceiptAccepted},
			MessageSettled{Outcome: "accepted", Accept: 3 * time.Second}},
		{"a message never taken has no duration", HandedMessage{}, Receipt{Outcome: artifacts.ReceiptAccepted},
			MessageSettled{Outcome: "accepted"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := settledOf(tt.msg, tt.r, now); got != tt.want {
				t.Errorf("settledOf = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestLogWindow_CountsWhatItDrops: every byte the budget drops is counted as it
// is dropped, and nothing that is kept.
func TestLogWindow_CountsWhatItDrops(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	var dropped int64
	var kept int
	w := &LogWindow{PerHour: 100, Setting: "ORK_X", Write: func(string) { kept++ }, Now: func() time.Time { return now },
		Dropped: func(n int64) { dropped += n }}
	head := strings.Repeat("h", 1023)
	for range 1024 {
		w.Line(head)
	}
	if dropped != 0 {
		t.Fatalf("%d bytes counted dropped within the first megabyte", dropped)
	}
	w.Line(strings.Repeat("o", 49))
	w.Line(strings.Repeat("o", 49))
	if dropped != 0 {
		t.Fatalf("%d bytes counted dropped within the hour's budget", dropped)
	}
	w.Line("x")
	w.Line("yy")
	if dropped != 2+3 {
		t.Fatalf("dropped %d bytes, want 5 (each line and its newline)", dropped)
	}
	w.Orker("an Orker's own line is kept")
	if dropped != 5 {
		t.Fatalf("an Orker's own line counted as dropped: %d", dropped)
	}
}

func newMeteredInstance(m Metrics) *Instance {
	in := &Instance{Now: time.Now, Metrics: m, Judge: NewJudge(judgingSource("PAID"), 1, nil, nil, time.Now)}
	in.breakers, in.waiter = NewBreakers(20, ""), NewWaiter(time.Minute, 1)
	return in
}

// TestInstance_AWaitIsCountedWhenItBeginsAndWhenItEnds: a wait counts once as
// it begins, by its cause, and its duration once as it ends, however many
// probes and lanes come between.
func TestInstance_AWaitIsCountedWhenItBeginsAndWhenItEnds(t *testing.T) {
	var rec recMetrics
	in := newMeteredInstance(&rec)
	start := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	in.noteWait(start)
	if len(rec.began) != 0 {
		t.Fatalf("a wait counted before one began: %v", rec.began)
	}
	in.waitCause = "upload"
	in.waiter.Begin(start)
	in.noteWait(start)
	in.noteWait(start.Add(time.Second))
	in.waiter.Released(start.Add(time.Minute))
	in.noteWait(start.Add(time.Minute))
	if !slices.Equal(rec.began, []string{"outage"}) || len(rec.ended) != 0 {
		t.Fatalf("began %v, ended %v; want one wait begun by its closed cause, none ended while parked and probing", rec.began, rec.ended)
	}
	in.waiter.Tried(&Decision{Disposition: Settle, Receipt: Receipt{Outcome: artifacts.ReceiptAccepted}}, start.Add(3*time.Minute))
	in.noteWait(start.Add(3 * time.Minute))
	in.noteWait(start.Add(4 * time.Minute))
	if !slices.Equal(rec.ended, []string{"outage"}) || !slices.Equal(rec.lasted, []time.Duration{3 * time.Minute}) {
		t.Fatalf("ended %v lasted %v; want the wait's own cause and 3m, once", rec.ended, rec.lasted)
	}
}

// TestInstance_CountsWhatTheImageDropped: the image's broker.dropped is a
// running total; each increase is counted once, as it was running or as the
// instance was stopping, and a total that does not rise counts nothing.
func TestInstance_CountsWhatTheImageDropped(t *testing.T) {
	var rec recMetrics
	in := newMeteredInstance(&rec)
	in.stopping = make(chan struct{})
	in.noteDropped(0)
	in.noteDropped(3)
	in.noteDropped(3)
	in.noteDropped(5)
	close(in.stopping)
	in.noteDropped(9)
	in.noteDropped(2) // a restarted container's counter: nothing was lost that this says
	if rec.buffer[BufferRunning] != 5 || rec.buffer[BufferStopped] != 4 {
		t.Fatalf("buffer.dropped %v; want running 5 (3 then 2) and stopped 4", rec.buffer)
	}
}

// TestInstance_AThrottledPollIsCountedOncePerWait: a poll the source's rate
// held back is counted once however many looks it waited, and again only for
// the next one.
func TestInstance_AThrottledPollIsCountedOncePerWait(t *testing.T) {
	var rec recMetrics
	in := newMeteredInstance(&rec)
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	in.Now = func() time.Time { return now }
	in.healthy = true
	in.waiter = NewWaiter(time.Minute, 1)
	in.Judge.Swap(rateSource(1), 1, now)
	if !in.mayPoll(0) {
		t.Fatal("the first poll was held back")
	}
	for range 5 {
		if in.mayPoll(0) {
			t.Fatal("a poll inside the rate went")
		}
		now = now.Add(100 * time.Millisecond)
	}
	if rec.throttled != 1 {
		t.Fatalf("throttled %d; want 1 for five looks that waited", rec.throttled)
	}
	now = now.Add(time.Second)
	if !in.mayPoll(0) || in.mayPoll(0) || rec.throttled != 2 {
		t.Fatalf("throttled %d; want a second count for a second held-back poll", rec.throttled)
	}
}

// TestInstance_APollThatFailedIsAnErrorOfItsKind: a receive that failed counts
// as poll, or as local where the container says it could not hand the message
// over.
func TestInstance_APollThatFailedIsAnErrorOfItsKind(t *testing.T) {
	tests := []struct {
		kind string
		want string
	}{{KindTransient, ErrPoll}, {KindRefused, ErrPoll}, {KindLocal, ErrLocal}}
	for _, tt := range tests {
		t.Run(tt.kind, func(t *testing.T) {
			var rec recMetrics
			in := newMeteredInstance(&rec)
			in.locals, in.fails = map[int]int{}, map[int]int{}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			in.took(ctx, 0, nil, Exchange{Kind: ExchangeReceiveFailed, Error: &StepError{Kind: tt.kind}})
			if got := rec.errors(); !slices.Equal(got, []string{tt.want}) {
				t.Fatalf("errors %v, want [%s]", got, tt.want)
			}
		})
	}
}

func rateSource(n int32) *orkstackv1.EventSource {
	src := judgingSource("PAID")
	src.Rate = n
	return src
}

// TestLaneDriver_ALateLaneCountsNothingAfterTheInstanceEnded: a lane that
// outlives the instance's wait for its lanes can still hand a message over, and
// its in-flight count has no end to balance it, so after the instance counted
// its end the lane moves no count.
func TestLaneDriver_ALateLaneCountsNothingAfterTheInstanceEnded(t *testing.T) {
	var rec recMetrics
	d := &LaneDriver{Metrics: &rec}
	in := newMeteredInstance(&rec)
	in.Drivers = []*LaneDriver{d}
	now := time.Now()
	d.flying(PhaseAccepting, now)
	in.measuresEnd()
	d.flying(PhaseAccepting, now.Add(time.Second))
	d.flying(PhaseParked, now.Add(time.Second))
	if got := rec.flight[PhaseAccepting] + rec.flight[PhaseParked]; got != 0 {
		t.Fatalf("in flight %v after the instance ended; want nothing", rec.flight)
	}
	if d.oldest(now.Add(time.Hour)) != 0 {
		t.Fatalf("a lane of an ended instance reports an oldest message")
	}
}

// TestLaneDriver_ANewMessageAfterAnErrorIsAgedFromItsOwnHandOver: an exchange
// that ended in error never closed its count, so the next message finds the
// phase unchanged; the oldest in flight is its age and not the lost one's.
func TestLaneDriver_ANewMessageAfterAnErrorIsAgedFromItsOwnHandOver(t *testing.T) {
	var rec recMetrics
	d := &LaneDriver{Metrics: &rec}
	t0 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	d.flying(PhaseAccepting, t0)
	d.flying(PhaseAccepting, t0.Add(time.Hour))
	if got := d.oldest(t0.Add(time.Hour + time.Minute)); got != time.Minute {
		t.Fatalf("oldest %v; want the new message's minute", got)
	}
	if rec.flight[PhaseAccepting] != 1 {
		t.Fatalf("in flight %v; want one", rec.flight)
	}
}
