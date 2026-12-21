package api

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

func TestTaskRows_AccessorRules(t *testing.T) {
	t.Run("no read loss", func(t *testing.T) {
		rows, stale, err := taskRowsOf(&orkstackv1.Run{Id: "ork-r"})
		if err != nil || stale || len(rows) != 0 {
			t.Fatalf("no loss: rows %v stale %v err %v", rows, stale, err)
		}
	})
	t.Run("loss and rows is stale", func(t *testing.T) {
		run := &orkstackv1.Run{Id: "ork-r", ReadLosses: []string{"stale sentence"},
			TaskRuns: []*orkstackv1.TaskRun{{TaskId: "build"}}}
		rows, stale, err := taskRowsOf(run)
		if err != nil || !stale || len(rows) != 1 {
			t.Fatalf("stale rows: rows %v stale %v err %v", rows, stale, err)
		}
	})
	t.Run("loss and no rows refuses", func(t *testing.T) {
		run := &orkstackv1.Run{Id: "ork-r", ReadLosses: []string{"lost sentence"}}
		_, _, err := taskRowsOf(run)
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "RUN_TASKS_UNREADABLE: lost sentence") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestRecordsPredicates_UnreadableRowsMayHoldRecords(t *testing.T) {
	run := &orkstackv1.Run{Id: "ork-r", ReadLosses: []string{"lost sentence"}}
	if attestedRun(run) {
		t.Fatal("unreadable rows were read as an attested commit")
	}
	if !mayHoldRecords(run) {
		t.Fatal("unreadable rows were read as holding no records")
	}
	stale := &orkstackv1.Run{Id: "ork-r", ReadLosses: []string{"stale sentence"},
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "gate", Await: &orkstackv1.TaskAwait{}}}}
	if !mayHoldRecords(stale) {
		t.Fatal("stale rows with an await were read as holding no records")
	}
}

func TestChildWaitsOn_DegradedSaysTasksCannotBeShown(t *testing.T) {
	run := &orkstackv1.Run{Id: "ork-child", Status: orkstackv1.Status_STATUS_RUNNING,
		ReadLosses: []string{"lost sentence"}}
	if got := childWaitsOn(run); got != "is still running; its tasks cannot be shown" {
		t.Fatalf("childWaitsOn = %q", got)
	}
}

func TestPauseDegraded_FailingRunIsDeliveredWithBothWarnings(t *testing.T) {
	run := &orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_RUNNING, Pausable: true,
		Error: &orkstackv1.Error{Code: "X"}, ReadLosses: []string{"lost sentence"}}
	if err := pauseRequestRefusal(run, true, time.Now()); err != nil {
		t.Fatalf("a degraded failing run's pause was refused: %v", err)
	}
	got := strings.Join(pauseWarnings(run, time.Hour, time.Now().Add(time.Hour), false), "\n")
	for _, want := range []string{
		"this run's task deadlines could not be checked, because its saved state could not be read",
		"a failing run's pause that expires stops its failure handlers; unpause it at once",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("pauseWarnings %q lacks %q", got, want)
		}
	}
}

func TestAwaitDeliver_APaceIsByRecordDigest(t *testing.T) {
	starter := &toldStarter{}
	d := &awaitDoor{
		s: &Service{logger: slog.New(slog.DiscardHandler), now: time.Now},
		r: awaitResolution{binding: engine.Binding{Starter: starter}, run: &orkstackv1.Run{Id: "ork-1"}, taskID: "gate"},
	}
	keyA := lostRecordPaceKey("ork-1", "gate", "digest-a")
	keyB := lostRecordPaceKey("ork-1", "gate", "digest-b")
	if _, told, _, _ := d.deliver(context.Background(), d.bare(), keyA); !told {
		t.Fatal("first telling of record A was not told")
	}
	if _, told, _, _ := d.deliver(context.Background(), d.bare(), keyA); !told {
		t.Fatal("repeat of record A inside the pace was not told")
	}
	if len(starter.told) != 1 {
		t.Fatalf("record A told %d times inside the pace, want 1", len(starter.told))
	}
	if _, told, _, _ := d.deliver(context.Background(), d.bare(), keyB); !told {
		t.Fatal("record B was not told")
	}
	if len(starter.told) != 2 {
		t.Fatalf("records A then B told %d times, want 2", len(starter.told))
	}
}

func TestAwaitRowsUnreadable_RefusalLogIsPerRunAndTask(t *testing.T) {
	var logs bytes.Buffer
	counter := newSnapshotCounter()
	s := &Service{
		logger:           slog.New(slog.NewTextHandler(&logs, nil)),
		snapshotObserver: counter,
	}
	ctx := context.Background()
	s.recordAwaitRowsUnreadable(ctx, awaitDoorAPI, "default", "ork-1", "gate", recordNone)
	s.recordAwaitRowsUnreadable(ctx, awaitDoorAPI, "default", "ork-1", "gate", recordNone)
	s.recordAwaitRowsUnreadable(ctx, awaitDoorAPI, "default", "ork-2", "gate", recordNone)
	if lines := strings.Count(logs.String(), "an answer was refused because the run's state could not be read"); lines != 2 {
		t.Fatalf("refusal lines = %d, want two runs in one second to both log (%s)", lines, logs.String())
	}
	counter.mu.Lock()
	defer counter.mu.Unlock()
	if got := counter.suppres[logSiteAwaitRowsUnreadable]; got != 1 {
		t.Fatalf("log_suppressed[%s] = %d, want 1", logSiteAwaitRowsUnreadable, got)
	}
}

// recordedResolutionFound is a real found resolution record the lost-rows
// telling tests can pace without a full cluster.
func recordedResolutionFound(t *testing.T) *artifacts.RecordedFound {
	t.Helper()
	ctx := context.Background()
	store, err := artifacts.NewRecordStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	detail := &orkstackv1.ResolutionDetail{
		SchemaVersion: 1, Namespace: "default", RunId: "ork-1", TaskId: "gate",
		Via: orkstackv1.AwaitResolvedVia_AWAIT_RESOLVED_VIA_API, Reason: "too risky",
	}
	detailSha, err := store.WriteResolutionDetail(ctx, detail)
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("a", 64)
	if _, err := store.WriteRecordedValues(ctx, &orkstackv1.RecordedValues{
		SchemaVersion: 1, Kind: orkstackv1.RecordedValuesKind_RECORDED_VALUES_KIND_RESOLUTION,
		Namespace: "default", RunId: "ork-1", TaskId: "gate", AdmissionSha256: sha,
		InputBinding: make([]byte, 32), Rejected: true, DetailSha256: detailSha,
	}); err != nil {
		t.Fatal(err)
	}
	key, err := artifacts.RecordKey(artifacts.RecordResolution, "default", "ork-1", "gate", 0)
	if err != nil {
		t.Fatal(err)
	}
	read, err := store.ReadRecordedValues(ctx, artifacts.SlotDoor, nil, key, artifacts.RecordWant{
		Kind:      orkstackv1.RecordedValuesKind_RECORDED_VALUES_KIND_RESOLUTION,
		Namespace: "default", RunID: "ork-1", TaskID: "gate", AdmissionSHA256: sha,
	})
	if err != nil || read.Answer != artifacts.RecordFound || read.Value == nil {
		t.Fatalf("read found record: %+v, %v", read, err)
	}
	return read.Value
}

// gatedTellStarter is a concurrency-safe RunStarter whose first SignalAwait
// can hold the told leader on release; entered notifies that the first call
// began.
type gatedTellStarter struct {
	engine.RunStarter
	mu            sync.Mutex
	calls         int
	delivered     []*orkstackv1.AwaitSignal
	err           error
	panicOnSignal bool
	entered       chan struct{}
	release       chan struct{}
	enterOnce     sync.Once
}

func (s *gatedTellStarter) SignalAwait(ctx context.Context, _ string, sig *orkstackv1.AwaitSignal) error {
	s.mu.Lock()
	s.calls++
	first := s.calls == 1
	err := s.err
	panicNow := s.panicOnSignal
	if panicNow {
		s.panicOnSignal = false
	}
	entered, release := s.entered, s.release
	s.mu.Unlock()
	if first && entered != nil {
		s.enterOnce.Do(func() { close(entered) })
	}
	if first && release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if panicNow {
		panic("injected SignalAwait panic")
	}
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.delivered = append(s.delivered, sig)
	s.mu.Unlock()
	return nil
}

func (s *gatedTellStarter) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *gatedTellStarter) counts() (calls, delivered int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, len(s.delivered)
}

type lostTellOutcome struct {
	toldAt                  time.Time
	told, ended, keyRefused bool
}

func newLostTellDoor(t *testing.T, starter engine.RunStarter) (*Service, *awaitDoor) {
	t.Helper()
	s := &Service{logger: slog.New(slog.DiscardHandler), now: time.Now}
	d := &awaitDoor{s: s, r: awaitResolution{
		binding: engine.Binding{Starter: starter}, run: &orkstackv1.Run{Id: "ork-1"}, taskID: "gate",
	}}
	return s, d
}

// TestResolveAwait_ARecordedLostTellingsCoalesceConcurrentRetries:
// concurrent retries for one record coalesce on one in-flight telling,
// successful telling arms the ten-minute pace, a failed telling leaves it
// unarmed, and a cancelled waiter returns promptly without hanging.
func TestResolveAwait_ARecordedLostTellingsCoalesceConcurrentRetries(t *testing.T) {
	found := recordedResolutionFound(t)
	settle := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 30*time.Second)
	}

	t.Run("concurrent retries tell once and arm the pace", func(t *testing.T) {
		starter := &gatedTellStarter{entered: make(chan struct{}), release: make(chan struct{})}
		s, d := newLostTellDoor(t, starter)
		joined := make(chan struct{}, 8)
		s.awaitTellCoalescer().onWait = func() { joined <- struct{}{} }
		const n = 8
		outcomes := make([]lostTellOutcome, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				settleCtx, cancel := settle()
				defer cancel()
				toldAt, told, ended, keyRefused := d.deliverLost(context.Background(), settleCtx, found)
				outcomes[i] = lostTellOutcome{toldAt, told, ended, keyRefused}
			}(i)
		}
		select {
		case <-starter.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("no tell started")
		}
		for range n - 1 {
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Fatal("a concurrent retry did not join the in-flight telling")
			}
		}
		close(starter.release)
		wg.Wait()
		calls, delivered := starter.counts()
		if calls != 1 || delivered != 1 {
			t.Fatalf("concurrent retries: calls %d, delivered %d; want one Signal", calls, delivered)
		}
		for i, out := range outcomes {
			if !out.told || out.toldAt.IsZero() {
				t.Fatalf("caller %d outcome = %+v, want told with its instant", i, out)
			}
		}
		settleCtx, cancel := settle()
		defer cancel()
		at, told, _, _ := d.deliverLost(context.Background(), settleCtx, found)
		if !told || at.IsZero() {
			t.Fatalf("later retry inside the pace = %+v, want told from the pace", at)
		}
		if calls, delivered = starter.counts(); calls != 1 || delivered != 1 {
			t.Fatalf("retry inside the ten-minute pace signaled again: calls %d, delivered %d", calls, delivered)
		}
	})

	t.Run("failed telling leaves the pace unarmed for a retry", func(t *testing.T) {
		starter := &gatedTellStarter{err: errors.New("frontend down")}
		s, d := newLostTellDoor(t, starter)
		settleCtx, cancel := settle()
		defer cancel()
		if _, told, _, _ := d.deliverLost(context.Background(), settleCtx, found); told {
			t.Fatal("a failed telling reported told")
		}
		key := lostRecordPaceKey("ork-1", "gate", found.RecordSHA256())
		if s.awaitTellLimiter().Has(key) {
			t.Fatal("a failed telling armed the ten-minute pace")
		}
		starter.setErr(nil)
		settleCtx2, cancel2 := settle()
		defer cancel2()
		if _, told, _, _ := d.deliverLost(context.Background(), settleCtx2, found); !told {
			t.Fatal("retry after a failed telling was not told")
		}
		calls, delivered := starter.counts()
		if calls != int(awaitTellTries)+1 || delivered != 1 {
			t.Fatalf("retry after failure: calls %d, delivered %d; want %d tries then one success", calls, delivered, awaitTellTries)
		}
		if !s.awaitTellLimiter().Has(key) {
			t.Fatal("a successful telling did not arm the ten-minute pace")
		}
		settleCtx3, cancel3 := settle()
		defer cancel3()
		if _, told, _, _ := d.deliverLost(context.Background(), settleCtx3, found); !told {
			t.Fatal("retry inside the pace was not answered from the pace")
		}
		if scalls, sdelivered := starter.counts(); scalls != calls || sdelivered != delivered {
			t.Fatalf("retry inside the pace signaled again: calls %d, delivered %d", scalls, sdelivered)
		}
	})

	t.Run("a panicking leader still removes the flight and wakes waiters", func(t *testing.T) {
		starter := &gatedTellStarter{entered: make(chan struct{}), release: make(chan struct{}), panicOnSignal: true}
		s, d := newLostTellDoor(t, starter)
		joined := make(chan struct{}, 1)
		s.awaitTellCoalescer().onWait = func() { joined <- struct{}{} }
		leaderPanic := make(chan any, 1)
		go func() {
			defer func() { leaderPanic <- recover() }()
			settleCtx, cancel := settle()
			defer cancel()
			d.deliverLost(context.Background(), settleCtx, found)
		}()
		select {
		case <-starter.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("leader did not enter SignalAwait")
		}
		waiterDone := make(chan lostTellOutcome, 1)
		go func() {
			settleCtx, cancel := settle()
			defer cancel()
			toldAt, told, ended, keyRefused := d.deliverLost(context.Background(), settleCtx, found)
			waiterDone <- lostTellOutcome{toldAt, told, ended, keyRefused}
		}()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Fatal("waiter did not join the flight")
		}
		close(starter.release)
		select {
		case recovered := <-leaderPanic:
			if recovered == nil {
				t.Fatal("leader did not panic")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("panicking leader did not recover")
		}
		select {
		case out := <-waiterDone:
			if out.told {
				t.Fatalf("waiter after leader panic = %+v, want not told", out)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("waiter hung after its leader panicked")
		}
		key := lostRecordPaceKey("ork-1", "gate", found.RecordSHA256())
		group := s.awaitTellCoalescer()
		group.mu.Lock()
		_, still := group.flights[key]
		group.mu.Unlock()
		if still {
			t.Fatal("the panicked leader's flight stayed registered")
		}
		if s.awaitTellLimiter().Has(key) {
			t.Fatal("a panicking telling armed the pace")
		}
		settleCtx, cancel := settle()
		defer cancel()
		if _, told, _, _ := d.deliverLost(context.Background(), settleCtx, found); !told {
			t.Fatal("retry after a panicking leader was not told")
		}
		if calls, delivered := starter.counts(); calls != 2 || delivered != 1 {
			t.Fatalf("retry after panic: calls %d, delivered %d; want one panic and one successful Signal", calls, delivered)
		}
	})

	t.Run("a cancelled waiter returns promptly while the leader tells", func(t *testing.T) {
		starter := &gatedTellStarter{entered: make(chan struct{}), release: make(chan struct{})}
		s, d := newLostTellDoor(t, starter)
		joined := make(chan struct{}, 1)
		s.awaitTellCoalescer().onWait = func() { joined <- struct{}{} }
		leaderDone := make(chan lostTellOutcome, 1)
		go func() {
			settleCtx, cancel := settle()
			defer cancel()
			toldAt, told, ended, keyRefused := d.deliverLost(context.Background(), settleCtx, found)
			leaderDone <- lostTellOutcome{toldAt, told, ended, keyRefused}
		}()
		select {
		case <-starter.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("leader did not enter SignalAwait")
		}
		waiterCtx, cancelWaiter := context.WithCancel(context.Background())
		waiterDone := make(chan lostTellOutcome, 1)
		go func() {
			settleCtx, cancel := settle()
			defer cancel()
			toldAt, told, ended, keyRefused := d.deliverLost(waiterCtx, settleCtx, found)
			waiterDone <- lostTellOutcome{toldAt, told, ended, keyRefused}
		}()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Fatal("waiter did not join the flight")
		}
		cancelWaiter()
		select {
		case out := <-waiterDone:
			if out.told {
				t.Fatalf("cancelled waiter outcome = %+v, want not told", out)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a cancelled waiter hung")
		}
		close(starter.release)
		select {
		case out := <-leaderDone:
			if !out.told || out.toldAt.IsZero() {
				t.Fatalf("leader outcome = %+v, want told", out)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("leader did not finish")
		}
		if calls, delivered := starter.counts(); calls != 1 || delivered != 1 {
			t.Fatalf("leader and cancelled waiter: calls %d, delivered %d; want one Signal", calls, delivered)
		}
	})
}
