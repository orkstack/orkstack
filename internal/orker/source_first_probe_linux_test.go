package orker

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
)

// heldProbe plays the reach probe for RunReachProbes one answer at a time: each
// run waits for the answer the test gives it, so a test can look at the Orker
// while its first probe is still running, as a slow first probe on a real host
// leaves it (a make up whose first probe took 76 s). The answers are the fault
// no host produces on demand; what a probe is made of is
// TestIntegration_ReachProbe_RunsAndJudges's.
type heldProbe struct {
	answers chan ReachProbeRun
	began   chan struct{}
}

func newHeldProbe() *heldProbe {
	return &heldProbe{answers: make(chan ReachProbeRun), began: make(chan struct{}, 8)}
}

func (p *heldProbe) probe(ctx context.Context, _ ReachProbeConfig) ReachProbeRun {
	p.began <- struct{}{}
	select {
	case r := <-p.answers:
		return r
	case <-ctx.Done():
		return ReachProbeRun{Result: servicehost.ProbeResult{Err: ctx.Err().Error()}}
	}
}

// lockedLog is a log the probe loop's goroutine writes and the test reads.
type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func sourcesReady(a *Activities) bool {
	select {
	case <-a.SourcesReady():
		return true
	default:
		return false
	}
}

// heldLoop runs RunReachProbes on r's Orker with p as its probe.
func heldLoop(t *testing.T, r *hostRig, p *heldProbe) (stop func()) {
	t.Helper()
	r.a.reachProbe = p.probe
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); r.a.RunReachProbes(ctx, "", "cluster:7233") }()
	return func() { cancel(); <-done }
}

// TestSourcesReady_WaitsForTheFirstProbeThatLetsItHost: an Orker asks for no
// event-source instance until a reach probe has let it host, so an instance
// waits for a fit host instead of being handed back once a second while the
// first probe runs (STARTS 77 and LAST FAILURE SERVICE_HOST_UNFIT on a healthy
// source). Each case gives the probe's answers in order; ready is whether the
// Orker may ask for instances after each.
func TestSourcesReady_WaitsForTheFirstProbeThatLetsItHost(t *testing.T) {
	clean := ReachProbeRun{Result: reachClean, AnswerFS: true}
	cases := []struct {
		name    string
		answers []ReachProbeRun
		ready   []bool
		// warned: the log says an Orker that is not ready why, after a probe
		// whose verdict alone would let it host.
		warned bool
	}{
		{"a clean first probe", []ReachProbeRun{clean}, []bool{true}, false},
		{"an open first probe, then a clean one", []ReachProbeRun{{Result: reachOpen, AnswerFS: true}, clean}, []bool{false, true}, false},
		{"a first probe that could not run, then a clean one", []ReachProbeRun{{Result: reachNone}, clean}, []bool{false, true}, false},
		{"a clean probe on a runtime with no answer filesystem", []ReachProbeRun{{Result: reachClean}}, []bool{false}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newHostRig(t)
				logs := &lockedLog{}
				r.a.dispatcher.Logger = slog.New(slog.NewTextHandler(logs, nil))
				p := newHeldProbe()
				defer heldLoop(t, r, p)()
				for i, answer := range c.answers {
					<-p.began
					synctest.Wait()
					// While a probe runs, the answer before it stands.
					if got, want := sourcesReady(r.a), i > 0 && c.ready[i-1]; got != want {
						t.Fatalf("probe %d running: ready %v, want %v", i+1, got, want)
					}
					p.answers <- answer
					synctest.Wait()
					if got := sourcesReady(r.a); got != c.ready[i] {
						t.Fatalf("after probe %d: ready %v, want %v", i+1, got, c.ready[i])
					}
				}
				if got := strings.Contains(logs.String(), "takes no event-source instance"); got != c.warned {
					t.Errorf("the log says the Orker takes no instance: %v, want %v:\n%s", got, c.warned, logs.String())
				}
			})
		})
	}
}

// TestSourcesReady_StaysOpenWhenALaterProbeIsUnfit: readiness is decided once.
// A later unfit answer keeps the hand-back path, evicting and refusing
// (TestReachLoop_UnfitHostEvictsItsInstances), and never takes it back.
func TestSourcesReady_StaysOpenWhenALaterProbeIsUnfit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		p := newHeldProbe()
		defer heldLoop(t, r, p)()
		<-p.began
		p.answers <- ReachProbeRun{Result: reachClean, AnswerFS: true}
		synctest.Wait()
		if !sourcesReady(r.a) {
			t.Fatal("a clean first probe left the Orker not ready")
		}
		for range 2 {
			<-p.began
			p.answers <- ReachProbeRun{Result: reachOpen, AnswerFS: true}
		}
		synctest.Wait()
		if f := r.a.mayHost(); f == nil || f.Reason != "SERVICE_HOST_UNFIT" {
			t.Fatalf("open twice, the Orker still takes services: %v", f)
		}
		if !sourcesReady(r.a) {
			t.Error("a later unfit probe took readiness back")
		}
	})
}
