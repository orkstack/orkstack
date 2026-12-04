package engine

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestSourcePass_GaugesWhatAWalkSaw: a walk's gauges count, by pool, each
// source's activities by state (every state of a seen pool present, 0
// included), the instances its sources want, its revoke observations, its
// unknown ends of the last day by a reason of the engine's own or "other",
// and the histories past twice their budget; a source the walk could not
// see is in none of it.
func TestSourcePass_GaugesWhatAWalkSaw(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	act := func(state enumspb.PendingActivityState, attempt int32) *workflowpb.PendingActivityInfo {
		return &workflowpb.PendingActivityInfo{State: state, Attempt: attempt}
	}
	pin := eventsource.Pinned{BudgetEvents: 2000, BudgetBytes: 1 << 20}
	seen := func(pool string, wants int, open bool, carry eventsource.Carry, e *sourceExecution) seenSource {
		return seenSource{HandoverSource: eventsource.HandoverSource{Pool: pool, Wants: wants, Open: open}, carry: carry, e: e}
	}
	w := &passWalk{seen: []seenSource{
		seen("main", 3, true, eventsource.Carry{Pinned: pin, Revoke: &eventsource.Revoke{Cause: "grant"}}, &sourceExecution{
			pending: []*workflowpb.PendingActivityInfo{
				act(enumspb.PENDING_ACTIVITY_STATE_STARTED, 1), act(enumspb.PENDING_ACTIVITY_STATE_STARTED, 3),
				act(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, 1), act(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, 2),
				act(enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED, 1),
			},
			now: eventsource.Now{Events: 4001, UnknownEnd: &eventsource.UnknownEnd{Reason: eventsources.ReasonOrkerStopped, At: now.Add(-time.Hour)}},
		}),
		seen("main", 0, true, eventsource.Carry{Pinned: pin}, &sourceExecution{
			now: eventsource.Now{Events: 3999, Bytes: 2<<20 + 1, UnknownEnd: &eventsource.UnknownEnd{Reason: "SOMETHING_NEW", At: now.Add(-time.Hour)}},
		}),
		seen("gpu", 1, true, eventsource.Carry{Pinned: pin}, &sourceExecution{
			now: eventsource.Now{UnknownEnd: &eventsource.UnknownEnd{Reason: eventsources.ReasonOrkerStopped, At: now.Add(-25 * time.Hour)}},
		}),
		seen("gpu", 2, false, eventsource.Carry{}, nil),
		{HandoverSource: eventsource.HandoverSource{Pool: "dark", Wants: 9, Unseen: true}},
	}}
	g := w.gauges(now)

	wantInstances := map[[2]string]int{
		{"main", "running"}: 2, {"main", "pending"}: 1, {"main", "retrying"}: 1, {"main", "stopping"}: 1,
		{"gpu", "running"}: 0, {"gpu", "pending"}: 0, {"gpu", "retrying"}: 0, {"gpu", "stopping"}: 0,
	}
	if !maps.Equal(g.Instances, wantInstances) {
		t.Errorf("instances %v, want %v", g.Instances, wantInstances)
	}
	if want := map[string]int{"main": 3, "gpu": 3}; !maps.Equal(g.Wanted, want) {
		t.Errorf("wanted %v, want %v", g.Wanted, want)
	}
	if want := map[string]int{"main": 1}; !maps.Equal(g.RevokePending, want) {
		t.Errorf("revoke pending %v, want %v", g.RevokePending, want)
	}
	if want := map[[2]string]int{{"main", eventsources.ReasonOrkerStopped}: 1, {"main", "other"}: 1}; !maps.Equal(g.UnknownEnds, want) {
		t.Errorf("unknown ends %v, want %v: one older than a day is not reported", g.UnknownEnds, want)
	}
	if g.HistoryHigh != 2 {
		t.Errorf("history high %d, want 2: one past twice its events, one past twice its bytes", g.HistoryHigh)
	}
}

// TestSourcePass_GaugesCountTheSourceHosts: after a completed walk the
// inventory's source hosts are counted by pool, fitness and whether each
// exports metrics, beside the walk and never in it: a walk whose read is held
// up by an Orker that does not answer ends at once, no second read begins
// while one has not ended, and the count is told when the read ends. An
// Orker that did not answer and one that hosts no sources are not counted;
// an inventory that cannot be read is told as nil.
func TestSourcePass_GaugesCountTheSourceHosts(t *testing.T) {
	w := newHandWorld(t, 0, 3)
	unfit, exporting, silent, plain := handHost("unfit", "v2", 2, 0), handHost("exporting", "v2", 2, 0), handHost("silent", "v2", 2, 0), handHost("plain", "v2", 0, 0)
	unfit.Described.ServiceHost.Fit = false
	exporting.Described.ServiceHost.MetricsExported = true
	silent.Err, silent.Described = errors.New("no answer"), nil
	w.fleet = append(w.fleet, unfit, exporting, silent, plain)
	held := &heldFleet{fleet: w.fleet, release: make(chan struct{})}
	w.h.Fleet = held
	told := make(chan map[[3]string]int, 4)
	var gauges int
	w.Gauges = func(PassGauges) { gauges++ }
	w.Hosts = func(h map[[3]string]int) { told <- h }

	// Two walks while the read is held: both end, and only one read began.
	for range 2 {
		if err := w.walk(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if gauges != 2 || held.reads.Load() != 1 || len(told) != 0 {
		t.Fatalf("while a read is held: %d gauges told, %d reads begun, %d counts told; want 2, 1, 0", gauges, held.reads.Load(), len(told))
	}
	close(held.release)
	w.watchers.Wait()
	want := map[[3]string]int{{"gpu", "true", "false"}: 2, {"gpu", "false", "false"}: 1, {"gpu", "true", "true"}: 1}
	if got := <-told; !maps.Equal(got, want) {
		t.Errorf("source hosts %v, want %v", got, want)
	}

	// A read begins again once the last has ended; one that fails is told
	// as nil.
	held.fail(errors.New("the cluster is down"))
	if err := w.walk(t.Context()); err != nil {
		t.Fatal(err)
	}
	w.watchers.Wait()
	if got := <-told; got != nil {
		t.Errorf("an inventory that cannot be read counted %v", got)
	}
}

// heldFleet is an inventory read beside the walk, as a cluster answers it:
// safe for its concurrent readers, holding every describe until release is
// closed, and counting the reads begun.
type heldFleet struct {
	fleet   []FleetOrker
	release chan struct{}
	reads   atomic.Int32
	mu      sync.Mutex
	err     error
}

func (f *heldFleet) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *heldFleet) ObserveOrkers(context.Context) ([]OrkerPresence, error) {
	f.reads.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := make([]OrkerPresence, 0, len(f.fleet))
	for _, o := range f.fleet {
		out = append(out, o.Presence)
	}
	return out, nil
}

func (f *heldFleet) DescribeOrkerByID(ctx context.Context, id string) (*orkstackv1.DescribeOrkerResult, error) {
	select {
	case <-f.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for _, o := range f.fleet {
		if o.Presence.Identity == id {
			return o.Described, o.Err
		}
	}
	return nil, errors.New("no such Orker")
}
