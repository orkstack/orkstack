package orker

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/orker/servicehost/reachprobe"
)

// reachRuntime is a runtime for the reach probe's own tests: it hands out an
// id to each container and network it makes and keeps what is left of them. It
// is a hand-written fake for a fault no host produces on demand, a probe
// stopped by its context in the middle of its run; what the probe's
// containers do is proved on a real runtime by
// TestIntegration_ReachProbe_RunsAndJudges. Docker's own tools could not
// stand in: none stops an Orker at a chosen step.
type reachRuntime struct {
	phaseCapturingRuntime
	mu         sync.Mutex
	next       int
	networks   map[string]bool
	containers map[ContainerID]bool
	// atAddress is called when the probe asks for a container's address; a
	// test blocks the probe there.
	atAddress func(context.Context) error
	// atMake is called as a network or container is made, before it is.
	atMake func(context.Context)
	// failNetwork makes the network of a role ("p", "c") refuse, by its name's
	// last letter.
	failNetwork map[string]bool
	// hangWait makes a container that never exits.
	hangWait bool
}

func newReachRuntime() *reachRuntime {
	return &reachRuntime{networks: map[string]bool{}, containers: map[ContainerID]bool{}}
}

func (r *reachRuntime) id(prefix string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	return fmt.Sprintf("%s-%d", prefix, r.next)
}

func (r *reachRuntime) CreateServiceNetwork(ctx context.Context, name string, _ map[string]string) (string, error) {
	if r.atMake != nil {
		r.atMake(ctx)
	}
	if r.failNetwork[name[len(name)-1:]] {
		return "", fmt.Errorf("the address pool is exhausted (%s)", name)
	}
	id := r.id("net")
	r.mu.Lock()
	defer r.mu.Unlock()
	r.networks[id] = true
	return id, nil
}

func (r *reachRuntime) RemoveServiceNetwork(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.networks, id)
	return nil
}

func (r *reachRuntime) ContainerAddress(ctx context.Context, _ ContainerID, _ string) (string, error) {
	if r.atAddress != nil {
		if err := r.atAddress(ctx); err != nil {
			return "", err
		}
	}
	return "10.0.0.2", nil
}

func (r *reachRuntime) NetworkGateway(context.Context, string) (string, error) {
	return "10.0.0.1", nil
}
func (r *reachRuntime) ContainerPid(context.Context, ContainerID) (int, error) { return 4242, nil }

func (r *reachRuntime) Create(ctx context.Context, _ ContainerSpec) (ContainerID, error) {
	if r.atMake != nil {
		r.atMake(ctx)
	}
	id := ContainerID(r.id("c"))
	r.mu.Lock()
	defer r.mu.Unlock()
	r.containers[id] = true
	return id, nil
}

func (r *reachRuntime) Start(context.Context, ContainerID, io.Writer, io.Writer) error { return nil }

func (r *reachRuntime) Wait(ctx context.Context, id ContainerID) (ExitStatus, error) {
	if r.hangWait {
		<-ctx.Done()
		return ExitStatus{}, ctx.Err()
	}
	return r.phaseCapturingRuntime.Wait(ctx, id)
}

func (r *reachRuntime) Remove(_ context.Context, id ContainerID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.containers, id)
	return nil
}

func (r *reachRuntime) left() (networks, containers int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.networks), len(r.containers)
}

// stoppedReachRuntime is a probe runtime whose wait reports the container was
// stopped from outside, with exit 0: its output must not be read as an answer.
type stoppedReachRuntime struct{ *reachRuntime }

func (stoppedReachRuntime) Wait(context.Context, ContainerID) (ExitStatus, error) {
	return ExitStatus{Code: 0, StoppedFromOutside: true}, nil
}

func TestReachProbe_StoppedFromOutsideIsNotAnAnswer(t *testing.T) {
	base := newReachRuntime()
	rt := stoppedReachRuntime{base}
	r := &reachRun{d: &OCIDispatcher{Runtime: rt}, sn: rt, token: "t", dialSlack: time.Second}
	_, err := r.dial(context.Background(), "dial", NetworkDefault, "", []string{"4,address,tcp,127.0.0.1:1"})
	if err == nil || !strings.Contains(err.Error(), "stopped from outside") {
		t.Fatalf("dial = %v; want a probe stopped from outside not to be an answer", err)
	}
}

// TestReachProbe_StoppedMidRunRemovesWhatItMade: an Orker stopped while its
// probe is running leaves no listener, canary, dial container or network
// behind, however far the probe had got; the canaries listen forever, so each
// one left is a container running on the host until something reaps it.
func TestReachProbe_StoppedMidRunRemovesWhatItMade(t *testing.T) {
	rt := newReachRuntime()
	reached := make(chan struct{})
	var once sync.Once
	rt.atAddress = func(ctx context.Context) error {
		once.Do(func() { close(reached) })
		<-ctx.Done()
		return ctx.Err()
	}
	d := &OCIDispatcher{Runtime: rt, OrkerID: "orker-a"}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan ReachProbeRun)
	go func() { done <- d.RunReachProbe(ctx, ReachProbeConfig{Image: "orker@sha256:" + hex64}) }()
	<-reached
	if networks, containers := rt.left(); networks != 2 || containers != 3 {
		t.Fatalf("at the stop the probe holds %d networks and %d containers; want 2 and 3: the stop is not in the middle of it", networks, containers)
	}
	cancel()
	run := <-done
	if run.Result.Ran || run.Result.Err == "" {
		t.Fatalf("a stopped probe answered: %+v", run.Result)
	}
	if networks, containers := rt.left(); networks != 0 || containers != 0 {
		t.Errorf("a stopped probe left %d networks and %d containers", networks, containers)
	}
}

const hex64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// TestStartReachProbes_WaitJoinsTheProbe: what an Orker's shutdown waits for is
// the probe loop, including what it does after its context ends (removing its
// containers), so the process does not exit under it; and the wait is bounded,
// so a probe that cannot end does not hold the Orker's exit.
func TestStartReachProbes_WaitJoinsTheProbe(t *testing.T) {
	newOrker := func(probe func(context.Context, ReachProbeConfig) ReachProbeRun) *Activities {
		a := NewActivitiesWithOptions(nil, Options{WorkRoot: t.TempDir(), OrkerID: "orker-a", SourceHost: SourceHostSettings{MaxInstances: 1}})
		a.reachProbe = probe
		return a
	}
	t.Run("waits for the cleanup after the context ends", func(t *testing.T) {
		var cleaned atomic.Bool
		started := make(chan struct{})
		a := newOrker(func(ctx context.Context, _ ReachProbeConfig) ReachProbeRun {
			close(started)
			<-ctx.Done()
			time.Sleep(100 * time.Millisecond) // cleanup, on a context of its own
			cleaned.Store(true)
			return ReachProbeRun{Result: servicehost.ProbeResult{Err: "stopped"}}
		})
		ctx, cancel := context.WithCancel(t.Context())
		wait := a.StartReachProbes(ctx, "", "cluster:7233")
		<-started
		cancel()
		if !wait(10 * time.Second) {
			t.Fatal("the wait gave up on a probe that ended")
		}
		if !cleaned.Load() {
			t.Error("the wait returned before the probe had cleaned up")
		}
	})
	t.Run("gives up on a probe that cannot end", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		started := make(chan struct{})
		a := newOrker(func(context.Context, ReachProbeConfig) ReachProbeRun {
			close(started)
			<-release
			return ReachProbeRun{}
		})
		ctx, cancel := context.WithCancel(t.Context())
		wait := a.StartReachProbes(ctx, "", "cluster:7233")
		<-started
		cancel()
		begin := time.Now()
		if wait(50 * time.Millisecond) {
			t.Fatal("the wait said a probe that is still running had ended")
		}
		if took := time.Since(begin); took > 5*time.Second {
			t.Errorf("the wait took %s against a bound of 50ms", took)
		}
	})
	t.Run("an Orker that hosts no service has nothing to wait for", func(t *testing.T) {
		a := NewActivitiesWithOptions(nil, Options{WorkRoot: t.TempDir(), OrkerID: "orker-b"})
		if !a.StartReachProbes(t.Context(), "", "cluster:7233")(time.Second) {
			t.Error("the wait for no probe gave up")
		}
	})
}

// TestReachProbe_ADialWaitHasItsOwnBound: a dialling container that never
// exits ends its own run after the time its targets take and a margin, and
// not the whole probe; the probe's own context is left alone, and the
// failure says what waited. The clock is the test bubble's.
func TestReachProbe_ADialWaitHasItsOwnBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newReachRuntime()
		rt.hangWait = true
		r := &reachRun{d: &OCIDispatcher{Runtime: rt}, sn: rt, token: "t", dialSlack: reachDialSlack}
		targets := []string{"4,address,tcp,10.0.0.9:80"}
		begin := time.Now()
		ctx := t.Context()
		_, err := r.dial(ctx, "dial-x", NetworkService, "net-1", targets)
		if err == nil || !strings.Contains(err.Error(), "did not exit within") {
			t.Fatalf("err = %v; want the wait's own bound said", err)
		}
		if want := reachprobe.DialBudget(1) + reachDialSlack; time.Since(begin) != want {
			t.Errorf("the wait ended after %s; want %s", time.Since(begin), want)
		}
		if ctx.Err() != nil {
			t.Error("the probe's own context ended with one wait")
		}
		if longest := reachprobe.DialBudget(reachprobe.MaxTargets) + reachDialSlack; longest >= reachProbeTimeout {
			t.Errorf("the longest dial wait %s leaves the rest of the probe's %s nothing", longest, reachProbeTimeout)
		}
	})
}

// TestReachProbe_SaysWhereItWas: a probe logs its start and its end, a stage
// at a time at DEBUG, and the stage a probe that did not run to an answer
// was in.
func TestReachProbe_SaysWhereItWas(t *testing.T) {
	rt := newReachRuntime()
	reached := make(chan struct{})
	var once sync.Once
	rt.atAddress = func(ctx context.Context) error {
		once.Do(func() { close(reached) })
		<-ctx.Done()
		return ctx.Err()
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	d := &OCIDispatcher{Runtime: rt, OrkerID: "orker-a", Logger: logger}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); d.RunReachProbe(ctx, ReachProbeConfig{Image: "orker@sha256:" + hex64}) }()
	<-reached
	cancel()
	<-done
	out := logs.String()
	for _, want := range []string{
		"reach probe started", "stage=pull", `stage="networks, listener and canaries"`,
		"reach probe did not run to an answer", "last_stage=addresses", "took=",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the log lacks %q:\n%s", want, out)
		}
	}
}

// TestReachProbe_TheFirstSaysItsStagesAtInfo: the first probe after a boot
// holds back every event-source instance until it answers, so how long each of
// its stages took is said at INFO, where a slow first probe can be explained
// from an Orker's log; a later probe's stages stay at DEBUG.
func TestReachProbe_TheFirstSaysItsStagesAtInfo(t *testing.T) {
	for _, first := range []bool{true, false} {
		rt := newReachRuntime()
		reached := make(chan struct{})
		var once sync.Once
		rt.atAddress = func(ctx context.Context) error {
			once.Do(func() { close(reached) })
			<-ctx.Done()
			return ctx.Err()
		}
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
		d := &OCIDispatcher{Runtime: rt, OrkerID: "orker-a", Logger: logger}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			d.RunReachProbe(ctx, ReachProbeConfig{Image: "orker@sha256:" + hex64, First: first})
		}()
		<-reached
		cancel()
		<-done
		out := logs.String()
		// The control: the probe's end is at INFO either way.
		if !strings.Contains(out, "reach probe did not run to an answer") {
			t.Fatalf("first=%v: the probe's end is not in the INFO log:\n%s", first, out)
		}
		if got := strings.Contains(out, "stage=pull"); got != first {
			t.Errorf("first=%v: the pull stage's timing at INFO is %v, want %v:\n%s", first, got, first, out)
		}
	}
}

// TestReachProbe_MakesWhatIsIndependentAtOnce: the probe's two networks and its
// default-network canary depend on nothing, so they are made together; each
// waits here until all three have arrived, which a probe that makes them one
// after another never reaches. Run under -race, it also holds that the
// probe's list of what it made is safe to add to from several goroutines.
func TestReachProbe_MakesWhatIsIndependentAtOnce(t *testing.T) {
	rt := newReachRuntime()
	var arrived atomic.Int32
	var waitedAlone atomic.Bool
	var meet sync.Once
	together := make(chan struct{})
	rt.atMake = func(ctx context.Context) {
		if arrived.Add(1) > 3 {
			return
		}
		if arrived.Load() == 3 {
			meet.Do(func() { close(together) })
		}
		select {
		case <-together:
		case <-time.After(2 * time.Second):
			waitedAlone.Store(true)
		case <-ctx.Done():
		}
	}
	reached := make(chan struct{})
	var once sync.Once
	rt.atAddress = func(ctx context.Context) error {
		once.Do(func() { close(reached) })
		<-ctx.Done()
		return ctx.Err()
	}
	d := &OCIDispatcher{Runtime: rt, OrkerID: "orker-a"}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); d.RunReachProbe(ctx, ReachProbeConfig{Image: "orker@sha256:" + hex64}) }()
	<-reached
	if waitedAlone.Load() {
		t.Error("a network or container waited for the others and they never came: they were not made at the same time")
	}
	if networks, containers := rt.left(); networks != 2 || containers != 3 {
		t.Errorf("the probe holds %d networks and %d containers; want 2 and 3", networks, containers)
	}
	cancel()
	<-done
	if networks, containers := rt.left(); networks != 0 || containers != 0 {
		t.Errorf("left %d networks and %d containers", networks, containers)
	}
}

// TestReachProbe_AFailedNetworkIsReportedInOrder: of the independent steps that
// fail together, the one the probe would have reached first is the one it
// says, and everything the others made is removed.
func TestReachProbe_AFailedStepIsReportedInOrder(t *testing.T) {
	rt := newReachRuntime()
	rt.failNetwork = map[string]bool{"p": true, "c": true}
	d := &OCIDispatcher{Runtime: rt, OrkerID: "orker-a"}
	run := d.RunReachProbe(t.Context(), ReachProbeConfig{Image: "orker@sha256:" + hex64})
	if !strings.HasPrefix(run.Result.Err, "its network:") {
		t.Errorf("err = %q; want the probe's own network said first", run.Result.Err)
	}
	if networks, containers := rt.left(); networks != 0 || containers != 0 {
		t.Errorf("left %d networks and %d containers", networks, containers)
	}
}
