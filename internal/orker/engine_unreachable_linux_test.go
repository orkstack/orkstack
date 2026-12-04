package orker

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
)

// downFor is a door that answers its first confirmation and then, for the
// outage that follows, none: the engine unreachable from this Orker. It is
// the fault a real engine cannot be made to give on demand and to the second.
func downFor(r *hostRig, outage time.Duration) {
	var from time.Time
	r.engine.confirm = func(n int) (*orkstackv1.DoorAnswer, error) {
		if n == 1 {
			from = time.Now()
			return nil, nil
		}
		if time.Since(from) < outage {
			return nil, errors.New("dial: the engine does not answer")
		}
		return nil, nil
	}
}

// TestHostEventSource_EngineUnreachablePastThreeIntervals: an engine that answers
// no confirmation for less than three confirmation intervals costs a running
// instance nothing, and one that answers none for longer ends it
// ENGINE_UNAVAILABLE, no sooner than the third interval and soon after, its
// container stopped and its files removed. It replaces the 20-minute stack case:
// the clock is the test bubble's, so the interval is the production one
// (sourcehost.ConfirmEvery) and no constant moved. Its control is the outage
// that ends before the third interval, which the same instance outlives. The
// injected fault is an engine that answers no confirmation. It covers
// 11-proof-plan.md §5's "engine unreachable ... for longer than three
// confirmation intervals", the Orker's half.
func TestHostEventSource_EngineUnreachablePastThreeIntervals(t *testing.T) {
	const three = 3 * sourcehost.ConfirmEvery
	t.Run("back before the third interval", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newHostRig(t)
			downFor(r, three-time.Minute)
			g := r.start()
			time.Sleep(three + 5*sourcehost.ConfirmEvery)
			synctest.Wait()
			select {
			case e := <-g.done:
				t.Fatalf("an outage shorter than three intervals ended the instance: %+v", e)
			default:
			}
			confirms, _, _ := r.engine.asked()
			if confirms < 4 {
				t.Errorf("%d confirmations in %s: the engine was not asked again", confirms, three+5*sourcehost.ConfirmEvery)
			}
			if n := r.a.services.hostedNow(); n != 1 {
				t.Errorf("%d hosted", n)
			}
			if e := g.stopped(); !e.Cancelled {
				t.Errorf("%+v", e)
			}
		})
	})
	t.Run("past it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newHostRig(t)
			downFor(r, time.Hour)
			began := time.Now()
			g := r.start()
			e := g.wantEnd("ENGINE_UNAVAILABLE")
			if took := time.Since(began); took < three || took > three+time.Minute {
				t.Errorf("ended after %s: %+v; want the third interval, %s, and soon after", took, e, three)
			}
			if rec := r.record(); rec.Reason != "ENGINE_UNAVAILABLE" {
				t.Errorf("record %+v", rec)
			}
		})
	})
}
