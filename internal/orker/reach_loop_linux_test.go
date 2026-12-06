package orker

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// reachScript plays the reach probe for RunReachProbes: it answers the n-th run
// with answers[min(n, len)-1], and records when each run began. The probe's own
// findings are the fault no host produces on demand and in order (a host that
// is clean, then open, then open again); what they are made of is proved on a
// real runtime by TestIntegration_ReachProbe_RunsAndJudges. The clock is the
// test bubble's, so the loop runs at its production pacing (servicehost.ReachEvery,
// ReachRetry and the minimum gap) with no constant changed.
type reachScript struct {
	mu      sync.Mutex
	answers []servicehost.ProbeResult
	at      []time.Time
	ran     chan int
}

func (s *reachScript) probe(context.Context, ReachProbeConfig) ReachProbeRun {
	s.mu.Lock()
	s.at = append(s.at, time.Now())
	n := len(s.at)
	r := s.answers[min(n, len(s.answers))-1]
	s.mu.Unlock()
	select {
	case s.ran <- n:
	default:
	}
	return ReachProbeRun{Result: r, AnswerFS: true}
}

func (s *reachScript) times() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.at...)
}

var (
	reachClean = servicehost.ProbeResult{Ran: true, Fitness: servicehost.Fitness{Fit: true}}
	reachOpen  = servicehost.ProbeResult{Ran: true, Fitness: servicehost.Fitness{Failures: []string{"question 1: tcp reached 10.0.0.1:22"}}}
	reachNone  = servicehost.ProbeResult{Err: "the runtime did not answer"}
)

// reachLoop runs RunReachProbes on r's Orker with the script and returns once the
// first probe has been taken, so that an instance started after it is hosted on
// that answer.
func reachLoop(t *testing.T, r *hostRig, answers ...servicehost.ProbeResult) (*reachScript, func()) {
	t.Helper()
	s := &reachScript{answers: answers, ran: make(chan int, 1)}
	r.a.reachProbe = s.probe
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); r.a.RunReachProbes(ctx, "", "cluster:7233") }()
	<-s.ran
	synctest.Wait()
	return s, func() { cancel(); <-done }
}

// TestReachLoop_UnfitHostEvictsItsInstances: a host that is clean, then open at
// the hourly probe, is asked again two minutes later and, open twice, evicts
// the instances it hosts, SERVICE_HOST_UNFIT. The first open answer is the control:
// it evicts nothing, and nothing happens in the two minutes before the next
// probe. The injected fault is the host's reach answers, in order; the pacing is
// the production one, run on the test bubble's clock. It covers 11-proof-plan.md
// §4's UnfitHostEvictsItsInstances.
func TestReachLoop_UnfitHostEvictsItsInstances(t *testing.T) {
	if testing.Short() {
		t.Skip("hours of fake time, about a minute of real time: every proof's unit gate runs it; make check skips it")
	}
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		s, stop := reachLoop(t, r, reachClean, reachOpen, reachOpen)
		defer stop()
		g := r.start()
		// Progress: the instance runs on the clean answer.
		time.Sleep(time.Minute)
		if n := r.a.services.hostedNow(); n != 1 {
			t.Fatalf("%d hosted on a clean answer", n)
		}
		for len(s.times()) < 2 {
			time.Sleep(time.Second)
		}
		synctest.Wait()
		at := s.times()
		if gap := at[1].Sub(at[0]); gap < 30*time.Minute || gap >= 90*time.Minute {
			t.Errorf("the second probe came %s after the first; want at least 30 minutes and under an hour and a half", gap)
		}
		if n := r.a.services.hostedNow(); n != 1 {
			t.Fatalf("%d hosted after one open answer; it evicts nothing", n)
		}
		time.Sleep(servicehost.ReachRetry - time.Second)
		synctest.Wait()
		if got := len(s.times()); got != 2 {
			t.Fatalf("%d probes a second before the retry is due", got)
		}
		if n := r.a.services.hostedNow(); n != 1 {
			t.Fatalf("%d hosted before the retry", n)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		at = s.times()
		if len(at) != 3 || at[2].Sub(at[1]) != servicehost.ReachRetry {
			t.Fatalf("probes at %v; want the third exactly %s after the second", at, servicehost.ReachRetry)
		}
		e := g.wantEnd("SERVICE_HOST_UNFIT")
		if e.Detail == "" {
			t.Error("an eviction that says nothing")
		}
		if f := r.a.mayHost(); f == nil || f.Reason != "SERVICE_HOST_UNFIT" {
			t.Errorf("an unfit Orker takes a service: %v", f)
		}
	})
}

// TestReachLoop_ProbeThatCannotRunEvictsNothing: a host that was clean, whose
// probe then cannot be run (the runtime does not answer) every two minutes, keeps
// the instances it hosts, and takes no new one once its last clean answer is over
// two hours old. The injected fault is a probe that never runs. Its control is
// that the probe is asked every two minutes throughout, so nothing is kept for want
// of a probe's being tried. It covers 11-proof-plan.md §4's
// ProbeThatCannotRunEvictsNothing.
func TestReachLoop_ProbeThatCannotRunEvictsNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("hours of fake time, about a minute of real time: every proof's unit gate runs it; make check skips it")
	}
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		s, stop := reachLoop(t, r, reachClean, reachNone)
		defer stop()
		g := r.start()
		began := time.Now()
		time.Sleep(time.Hour + 50*time.Minute)
		synctest.Wait()
		at := s.times()
		// The hourly probe is the second; from then every probe that could not
		// be run is asked again after two minutes, exactly.
		if len(at) < 2 {
			t.Fatalf("%d probes in %s", len(at), time.Since(began))
		}
		if want := int(time.Since(at[1])/servicehost.ReachRetry) + 1; len(at)-1 != want {
			t.Fatalf("%d probes since the hourly one, %s ago; want one every %s, %d", len(at)-1, time.Since(at[1]), servicehost.ReachRetry, want)
		}
		for i := 2; i < len(at); i++ {
			if gap := at[i].Sub(at[i-1]); gap != servicehost.ReachRetry {
				t.Fatalf("probe %d came %s after the one before; want %s", i, gap, servicehost.ReachRetry)
			}
		}
		if f := r.a.mayHost(); f != nil {
			t.Errorf("within two hours of a clean answer the Orker takes services; refused: %v", f)
		}
		time.Sleep(40 * time.Minute)
		synctest.Wait()
		if n := r.a.services.hostedNow(); n != 1 {
			t.Fatalf("%d hosted: a probe that could not be run evicted it", n)
		}
		if f := r.a.mayHost(); f == nil || f.Reason != "SERVICE_HOST_UNFIT" {
			t.Errorf("past two hours the Orker takes a new service: %v", f)
		}
		if e := g.stopped(); !e.Cancelled {
			t.Errorf("%+v", e)
		}
	})
}

// TestNewActivities_NoReachProbeHook: an Orker built by its constructor has no
// reach probe hook, so every Orker that runs probes with its own image; only a
// test of this package sets Activities.reachProbe, which is unexported
// (decisions-batch2.md, condition 3).
func TestNewActivities_NoReachProbeHook(t *testing.T) {
	store, err := artifacts.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if a := NewActivitiesWithOptions(store, Options{WorkRoot: t.TempDir(), OrkerID: "orker-a"}); a.reachProbe != nil || a.reachImageResolve != nil {
		t.Fatal("the constructor set a reach probe hook")
	}
}

// TestReachLoop_AnImageFaultIsSaidAndAskedAgain: resolving the probe's image
// fails for a reason that is not the loop's own end. The loop does not end
// quietly: it says so at ERROR, the Orker takes no service, and the image is
// asked for again after the retry a probe that could not run gets, exactly.
// The injected fault is the resolver's error, which no registry gives on
// demand; its control is the second ask, without which the loop has ended.
func TestReachLoop_AnImageFaultIsSaidAndAskedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		logs := &lockedLog{}
		r.a.dispatcher.Logger = slog.New(slog.NewTextHandler(logs, nil))
		var mu sync.Mutex
		var asked []time.Time
		r.a.reachImageResolve = func(context.Context) (string, string, error) {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, time.Now())
			return "", "", errors.New("the image source broke")
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); r.a.RunReachProbes(ctx, "", "cluster:7233") }()
		defer func() { cancel(); <-done }()
		synctest.Wait()
		if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "the image source broke") {
			t.Errorf("the image fault is not said at ERROR:\n%s", logs.String())
		}
		if f := r.a.mayHost(); f == nil || f.Reason != "SERVICE_HOST_UNFIT" {
			t.Errorf("an Orker whose probe image could not be resolved takes a service: %v", f)
		}
		time.Sleep(servicehost.ReachRetry)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if len(asked) != 2 || asked[1].Sub(asked[0]) != servicehost.ReachRetry {
			t.Fatalf("the image was asked for at %v; want twice, %s apart", asked, servicehost.ReachRetry)
		}
	})
}
