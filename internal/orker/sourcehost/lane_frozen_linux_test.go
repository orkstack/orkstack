//go:build linux

package sourcehost

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestInstance_ALaneThatStopsAmongLanesThatWork: one of four lanes whose loop is
// frozen while the status stays fresh (what a signal to that one process does
// to the Go fixture, SOURCE_FIXTURE_BEHAVIOUR=stall-lane:<n>) is counted wedged at
// its answer deadline and nothing else is: the other three go on accepting,
// no exchange they begin is left without its verdict, and past the profile's
// longest hold, the 16 minutes of the spec's hold bound, the attempt ends
// SERVICE_UNRESPONSIVE, retried. The injected fault is the frozen lane, played
// in-process by the lane source on the test bubble's clock, so the production
// hold bound runs and no constant moved; the container half, a real process
// frozen by a signal, is the fixture's. It covers 11-proof-plan.md §5's "a lane
// that stops, among lanes that work".
func TestInstance_ALaneThatStopsAmongLanesThatWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lanes, frozen, messages = 4, 2, 40
		queue := make([]string, messages)
		for i := range queue {
			queue[i] = fmt.Sprintf(`{"status":"PAID","id":"%d"}`, i)
		}
		in, src, _ := newInstanceFixture(t, acceptingDoor(), lanes, readyStatus, queue...)
		// The fake container already runs: the map is handed over under its lock.
		src.mu.Lock()
		src.frozen = map[int]bool{frozen: true}
		src.mu.Unlock()
		in.Config.Limits.StatusSeconds = 30
		began := time.Now()
		r := runInstance(in)
		waitFor(t, "the working lanes to settle messages", func() bool { return src.settled.Load() >= messages })
		time.Sleep(15 * time.Second)
		if l := in.Snapshot().Lanes; l.Wedged != 1 {
			t.Fatalf("the lane that stopped is counted at its deadline: %+v", l)
		}
		// Progress, in the window the lane is stopped: the lanes that work poll on
		// and the status is fresh, so a lane is not wedged for want of a clock.
		polled := func(k int) int64 { return in.Drivers[k].Lane.Seq() }
		before := polled(0)
		time.Sleep(10 * time.Minute)
		if polled(0) <= before || polled(1) == 0 || polled(3) == 0 {
			t.Fatalf("the lanes that work did not go on: lane 0 at %d then %d", before, polled(0))
		}
		if polled(frozen) != 1 {
			t.Errorf("the frozen lane's poll is %d; it has one, unanswered", polled(frozen))
		}
		select {
		case e := <-r.done:
			t.Fatalf("ended inside the hold bound, after %s: %+v", time.Since(began), e)
		default:
		}
		if got := src.statuses.Load(); got < 100 {
			t.Fatalf("the status was refreshed %d times; it must stay fresh", got)
		}
		if l := in.Snapshot().Lanes; l.Wedged != 1 {
			t.Fatalf("%+v", l)
		}
		e := <-r.done
		took := time.Since(began)
		if e.Reason != eventsources.ReasonServiceUnresponsive || !e.Retried {
			t.Fatalf("ended %+v", e)
		}
		if hold := time.Duration(in.Config.Limits.HoldSeconds) * time.Second; took < hold || took > hold+time.Minute {
			t.Errorf("ended after %s; want the hold bound, %s, and soon after", took, hold)
		}
		// No message was left without its verdict: each one a lane took was settled.
		src.mu.Lock()
		left := len(src.queue)
		src.mu.Unlock()
		if taken := int64(messages - left); src.settled.Load() != taken {
			t.Errorf("%d messages taken, %d settled", taken, src.settled.Load())
		}
	})
}
