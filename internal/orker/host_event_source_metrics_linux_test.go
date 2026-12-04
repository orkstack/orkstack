//go:build linux

package orker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// meterRig is an Observer that keeps what an instance tells it, to be read back.
type meterRig struct {
	mu       sync.Mutex
	bound    []sourcehost.Binding
	selected []*orkstackv1.TelemetrySelection
	uses     []string
	settled  []sourcehost.MessageSettled
	errs     []string
	ends     []string
	closed   int
	read     func() sourcehost.Readings
	logs     int64
	order    []string
	// panicRoute and panicSettled make that call panic, as a bug in the Orker's
	// own code would.
	panicRoute, panicSettled, panicCheck bool
	// settling is called as a lane counts a settled message, before it does.
	settling func()
	// host is the attempt's host, which Watch looks at; lockHeld says it found
	// its lock taken for the whole of a Watch.
	host     atomic.Pointer[instanceHost]
	lockHeld bool
}

func (m *meterRig) Instance(b sourcehost.Binding) sourcehost.InstanceMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bound = append(m.bound, b)
	return &meterOne{Metrics: sourcehost.NoMetrics(), rig: m}
}

type meterOne struct {
	sourcehost.Metrics
	rig *meterRig
}

func (o *meterOne) Route(sel *orkstackv1.TelemetrySelection, uses string) {
	o.rig.mu.Lock()
	defer o.rig.mu.Unlock()
	o.rig.selected, o.rig.uses = append(o.rig.selected, sel), append(o.rig.uses, uses)
	o.rig.order = append(o.rig.order, "route")
	if o.rig.panicRoute {
		panic("a route that is a bug")
	}
}
func (o *meterOne) Watch(read func() sourcehost.Readings) {
	o.rig.mu.Lock()
	o.rig.read = read
	o.rig.order = append(o.rig.order, "watch")
	o.rig.mu.Unlock()
	h := o.rig.host.Load()
	if h == nil {
		return
	}
	// A collection reads through h.mu while it holds the SDK's lock, so whoever
	// makes an instance live must not hold it: it is free within a moment, or it
	// is held by this very call.
	for range 50 {
		if h.mu.TryLock() {
			h.mu.Unlock()
			return
		}
		time.Sleep(time.Millisecond)
	}
	o.rig.mu.Lock()
	o.rig.lockHeld = true
	o.rig.mu.Unlock()
}
func (o *meterOne) End(word string) {
	o.rig.mu.Lock()
	defer o.rig.mu.Unlock()
	o.rig.ends = append(o.rig.ends, word)
}
func (o *meterOne) Close() {
	o.rig.mu.Lock()
	defer o.rig.mu.Unlock()
	o.rig.closed++
}
func (o *meterOne) Settled(s sourcehost.MessageSettled) {
	if o.rig.settling != nil {
		o.rig.settling()
	}
	o.rig.mu.Lock()
	defer o.rig.mu.Unlock()
	if o.rig.panicSettled {
		panic("a settled that is a bug")
	}
	o.rig.settled = append(o.rig.settled, s)
	o.rig.order = append(o.rig.order, "settled")
}
func (o *meterOne) Error(kind string) {
	o.rig.mu.Lock()
	defer o.rig.mu.Unlock()
	o.rig.errs = append(o.rig.errs, kind)
	if kind == "check" && o.rig.panicCheck {
		panic("a check that is a bug")
	}
}
func (o *meterOne) LogsDropped(n int64) {
	o.rig.mu.Lock()
	defer o.rig.mu.Unlock()
	o.rig.logs += n
}

// TestHostEventSource_ItsMetricsFollowTheInstance: an attempt's measurements are
// bound to it when it is taken and routed by what its first accepted
// confirmation carries, before anything of it is counted; its gauges read the
// instance as it runs; it counts its end once, and takes its gauges away.
func TestHostEventSource_ItsMetricsFollowTheInstance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.engine.telemetry = &orkstackv1.TelemetrySelection{Sink: "team"}
		r.rt.queue = []string{"one", "two"}
		g := r.start()
		time.Sleep(12 * time.Second)
		meter.mu.Lock()
		if len(meter.bound) != 1 || meter.bound[0] != (sourcehost.Binding{Namespace: "payments", Name: "orders", Pool: "main"}) {
			t.Errorf("bound %+v", meter.bound)
		}
		// The judging spec an Orker is given holds no `uses:` (it judges, and the
		// image it runs is the service spec's), so the image label is "other".
		if len(meter.selected) != 1 || meter.selected[0].GetSink() != "team" || meter.uses[0] != "" {
			t.Errorf("routed by %v, uses %v; want the confirmation's selection, once, and no uses", meter.selected, meter.uses)
		}
		if len(meter.order) < 3 || meter.order[0] != "route" || meter.order[1] != "watch" {
			t.Errorf("order %v: the route comes before anything is counted and the gauges are watched next", meter.order)
		}
		if len(meter.settled) != 2 || meter.settled[0].Outcome != "accepted" {
			t.Errorf("settled %+v", meter.settled)
		}
		read := meter.read
		meter.mu.Unlock()
		if read == nil {
			t.Fatal("no gauges were registered")
		}
		got := read()
		if !got.Ready || !got.Polling || !got.ConfirmKnown || got.ConfirmAge <= 0 || got.Started.IsZero() {
			t.Errorf("readings %+v", got)
		}
		g.stopped()
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Equal(meter.ends, []string{"stopped"}) || meter.closed != 1 {
			t.Errorf("ends %v, closed %d; want one end and its gauges taken away", meter.ends, meter.closed)
		}
	})
}

// TestHostEventSource_AnAttemptThatNeverRanStillCountsItsEnd: a host that hands
// an instance back before it starts counts that end by the word of its reason,
// and it has no sink to route to, so it never routes.
func TestHostEventSource_AnAttemptThatNeverRanStillCountsItsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.a.cordon.Set("work on the rack", time.Now())
		r.start().wantEnd("ORKER_CORDONED")
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Equal(meter.ends, []string{"evicted"}) || len(meter.selected) != 0 || meter.closed != 1 {
			t.Errorf("ends %v, routed %v, closed %d", meter.ends, meter.selected, meter.closed)
		}
	})
}

type failingAttempts struct{}

func (failingAttempts) PutInstanceAttempt(context.Context, artifacts.InstanceAttempt, eventsources.AttemptRecord) error {
	return errors.New("store down")
}

// TestHostEventSource_ARecordThatCouldNotBeWrittenIsCounted: the attempt's
// record is best-effort, and its failure is an error of kind record.
func TestHostEventSource_ARecordThatCouldNotBeWrittenIsCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.a.hosting.Attempts = failingAttempts{}
		g := r.start()
		time.Sleep(3 * time.Second)
		g.stopped()
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "record") {
			t.Errorf("errors %v", meter.errs)
		}
	})
}

type failingLogs struct{}

func (failingLogs) PutInstanceLogChunk(context.Context, artifacts.InstanceAttempt, int64, []byte) error {
	return errors.New("store down")
}

// TestHostEventSource_ALogThatCouldNotBeStoredIsCounted: an error of kind log.
func TestHostEventSource_ALogThatCouldNotBeStoredIsCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.a.hosting.Logs = failingLogs{}
		r.rt.printed = "hello\n"
		g := r.start()
		time.Sleep(3 * time.Second)
		g.stopped()
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "log") {
			t.Errorf("errors %v", meter.errs)
		}
	})
}

// TestHostEventSource_ItsGaugesAreWatchedWithItsLockFree: Watch is called with
// no lock of the host held (finding: a collection reads through that lock while
// it holds the SDK's).
func TestHostEventSource_ItsGaugesAreWatchedWithItsLockFree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.onHost = meter.host.Store
		g := r.start()
		time.Sleep(3 * time.Second)
		g.stopped()
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.order, "watch") {
			t.Fatalf("order %v: the gauges were never watched", meter.order)
		}
		if meter.lockHeld {
			t.Error("the host's lock was held for the whole of Watch")
		}
	})
}

// TestHostEventSource_APanicEndsTheAttemptAsAFailureAndIsNeverSwallowed: it is
// counted as an error of kind panic, and the attempt ends as the Orker's own
// failure; its end is counted and its gauges taken away all the same.
func TestHostEventSource_APanicEndsTheAttemptAsAFailureAndIsNeverSwallowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{panicRoute: true}
		r.a.hosting.Observer = meter
		r.start().wantEnd("SERVICE_HOST_STALLED")
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "panic") || !slices.Equal(meter.ends, []string{"failed"}) || meter.closed != 1 {
			t.Errorf("errors %v, ends %v, closed %d; want a panic counted, one end counted as a failure and its gauges taken away", meter.errs, meter.ends, meter.closed)
		}
	})
}

// TestHostEventSource_APanicInALaneEndsTheAttempt: a lane that panics is
// counted and told, and the attempt it belongs to ends as the Orker's own
// failure; it does not carry on, and it does not take the process down.
func TestHostEventSource_APanicInALaneEndsTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{panicSettled: true}
		r.a.hosting.Observer = meter
		r.rt.queue = []string{"one"}
		r.start().wantEnd("SERVICE_HOST_STALLED")
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "panic") || !slices.Equal(meter.ends, []string{"failed"}) || meter.closed != 1 {
			t.Errorf("errors %v, ends %v, closed %d", meter.errs, meter.ends, meter.closed)
		}
	})
}

// TestHostEventSource_APanicInTheInstanceLoopEndsTheAttempt: the loop that runs
// beside the lanes is recovered as they are: counted, told with its stack, and
// the attempt ends as the Orker's own failure instead of the process dying.
func TestHostEventSource_APanicInTheInstanceLoopEndsTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{panicCheck: true}
		r.a.hosting.Observer = meter
		g := r.start()
		time.Sleep(time.Minute)
		r.rt.say(`{"schemaVersion":1,"ready":false,"check":{"ok":false,"reason":"OBJECT_MISSING"}}`)
		time.Sleep(time.Minute)
		g.wantEnd("SERVICE_HOST_STALLED")
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "panic") || !slices.Equal(meter.ends, []string{"failed"}) || meter.closed != 1 {
			t.Errorf("errors %v, ends %v, closed %d", meter.errs, meter.ends, meter.closed)
		}
	})
}

// TestHostEventSource_APanicInItsConfirmationsEndsTheAttempt: the goroutine that
// confirms the instance beside its loop is recovered like the loop: counted, and
// the attempt ends as the Orker's own failure instead of the process dying.
func TestHostEventSource_APanicInItsConfirmationsEndsTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.engine.confirm = func(n int) (*orkstackv1.DoorAnswer, error) {
			if n >= 2 {
				panic("a confirmation that is a bug")
			}
			return nil, nil
		}
		g := r.start()
		time.Sleep(10 * time.Minute)
		g.wantEnd("SERVICE_HOST_STALLED")
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "panic") || !slices.Equal(meter.ends, []string{"failed"}) || meter.closed != 1 {
			t.Errorf("errors %v, ends %v, closed %d", meter.errs, meter.ends, meter.closed)
		}
	})
}

// TestHostEventSource_AnEndingBesideTheLoopWaitsForTheLoop: an attempt that ends
// from a goroutine beside the instance's loop (here a confirmation that panics)
// used to return at once, so its container and workspace were removed while a
// lane of the instance still wrote into the workspace; the removal failed with
// ENOTEMPTY and the workspace stayed on the host until the Orker's next boot.
// Nothing of the service is removed before the instance has finished. The lane
// is held in a settlement for five seconds, which the ending finds it in.
func TestHostEventSource_AnEndingBesideTheLoopWaitsForTheLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		var mu sync.Mutex
		var order []string
		note := func(s string) {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, s)
		}
		var settling atomic.Bool
		gate := make(chan struct{})
		meter := &meterRig{}
		meter.settling = func() {
			settling.Store(true)
			<-gate
			note("instance ended")
		}
		r.a.hosting.Observer = meter
		r.rt.removing = func() { note("container removed") }
		r.engine.confirm = func(n int) (*orkstackv1.DoorAnswer, error) {
			if n < 2 {
				return nil, nil
			}
			if !settling.Load() {
				// Hand the lane a message to settle, and ask again.
				r.rt.mu2.Lock()
				r.rt.queue = []string{"one"}
				r.rt.mu2.Unlock()
				return nil, errors.New("not yet")
			}
			time.AfterFunc(5*time.Second, func() { close(gate) })
			panic("a confirmation that is a bug")
		}
		g := r.start()
		time.Sleep(10 * time.Minute)
		g.wantEnd("SERVICE_HOST_STALLED")
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(order, []string{"instance ended", "container removed"}) {
			t.Errorf("order %v: the container was removed before the instance ended", order)
		}
	})
}

// TestHostEventSource_AStopWaitsForTheLoopWhenAnEndingBesideItComesFirst: a
// stop (here the cluster's cancel) waits for the instance's loop before the
// container and its workspace are removed, even when, during the stop, an
// ending from beside the loop (a confirmation that panics) arrives first. The
// fault is the stop taking that first ending for the loop's end: the
// workspace was then removed while the loop still wrote into it, and was left
// on the host until the Orker's next boot.
func TestHostEventSource_AStopWaitsForTheLoopWhenAnEndingBesideItComesFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		var mu sync.Mutex
		var order []string
		note := func(s string) {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, s)
		}
		var settling atomic.Bool
		gate := make(chan struct{})
		meter := &meterRig{}
		meter.settling = func() {
			settling.Store(true)
			<-gate
			note("instance ended")
		}
		r.a.hosting.Observer = meter
		r.rt.removing = func() { note("container removed") }
		var started atomic.Pointer[hosting]
		r.engine.confirm = func(n int) (*orkstackv1.DoorAnswer, error) {
			if n < 2 {
				return nil, nil
			}
			if !settling.Load() {
				r.rt.mu2.Lock()
				r.rt.queue = []string{"one"}
				r.rt.mu2.Unlock()
				return nil, errors.New("not yet")
			}
			// The stop begins, and only then does an ending from beside the
			// loop arrive, while the loop is still held in a settlement.
			started.Load().cancel(context.Canceled)
			time.Sleep(time.Second)
			time.AfterFunc(5*time.Second, func() { close(gate) })
			panic("a confirmation that is a bug")
		}
		g := r.start()
		started.Store(g)
		time.Sleep(10 * time.Minute)
		g.ends()
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(order, []string{"instance ended", "container removed"}) {
			t.Errorf("order %v: the container was removed before the instance ended", order)
		}
	})
}
