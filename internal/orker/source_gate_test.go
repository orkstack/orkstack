package orker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
)

// recordingWorker is the source channel's worker as the gate sees it: what was
// asked of it, in order.
type recordingWorker struct {
	mu    sync.Mutex
	calls []string
	err   error
}

func (w *recordingWorker) Start() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, "start")
	return w.err
}

func (w *recordingWorker) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, "stop")
}

func (w *recordingWorker) asked() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.calls...)
}

func equalCalls(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestSourceWorkerGate: the source channel's worker starts once readiness
// comes, never before it, never after the Orker began to stop, and is stopped
// only if it started. A start that fails is returned, so the Orker does not
// run on without polling its source channel.
func TestSourceWorkerGate(t *testing.T) {
	boom := errors.New("the worker could not start")
	cases := []struct {
		name string
		// steps: "ready", "stop" or "cancel", in order.
		steps   []string
		failing bool
		want    []string
		wantErr error
	}{
		{"ready, then stop", []string{"ready", "stop"}, false, []string{"start", "stop"}, nil},
		{"stopped before ready", []string{"stop", "ready"}, false, nil, nil},
		{"the Orker's context ends before ready", []string{"cancel", "ready", "stop"}, false, nil, nil},
		{"a start that fails", []string{"ready", "stop"}, true, []string{"start"}, boom},
		{"stopped twice", []string{"ready", "stop", "stop"}, false, []string{"start", "stop"}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := &recordingWorker{}
				if c.failing {
					w.err = boom
				}
				g := NewSourceWorkerGate(w)
				ready := make(chan struct{})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var runErr error
				done := make(chan struct{})
				go func() { defer close(done); runErr = g.Run(ctx, ready) }()
				synctest.Wait()
				// The control: nothing is asked of the worker before readiness.
				if got := w.asked(); len(got) != 0 {
					t.Fatalf("before readiness the worker was asked %v", got)
				}
				for _, s := range c.steps {
					switch s {
					case "ready":
						select {
						case <-ready:
						default:
							close(ready)
						}
					case "stop":
						g.Stop()
					case "cancel":
						cancel()
					}
					synctest.Wait()
				}
				<-done
				if got := w.asked(); !equalCalls(got, c.want) {
					t.Errorf("the worker was asked %v, want %v", got, c.want)
				}
				if !errors.Is(runErr, c.wantErr) {
					t.Errorf("Run returned %v, want %v", runErr, c.wantErr)
				}
			})
		})
	}
}

// blockingWorker's Start waits until the test lets it return.
type blockingWorker struct {
	recordingWorker
	entered, release chan struct{}
}

func (w *blockingWorker) Start() error {
	close(w.entered)
	<-w.release
	return w.recordingWorker.Start()
}

// TestSourceWorkerGate_AStopDuringStart: a stop that comes while the worker is
// starting does not wait for the start, and the worker, once started, is
// stopped, so nothing polls the source channel after the Orker began to stop.
// Wait returns once Run has.
func TestSourceWorkerGate_AStopDuringStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &blockingWorker{entered: make(chan struct{}), release: make(chan struct{})}
		g := NewSourceWorkerGate(w)
		ready := make(chan struct{})
		close(ready)
		go func() { _ = g.Run(t.Context(), ready) }()
		<-w.entered
		stopped := make(chan struct{})
		go func() { defer close(stopped); g.Stop() }()
		synctest.Wait()
		select {
		case <-stopped:
		default:
			t.Fatal("Stop waited for the worker's start")
		}
		close(w.release)
		if err := g.Wait(); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if got, want := w.asked(), []string{"start", "stop"}; !equalCalls(got, want) {
			t.Errorf("the worker was asked %v, want %v", got, want)
		}
	})
}

// TestSourceWorkerGate_WaitReturnsTheStartsError: Wait gives what Run returned,
// so a start that failed while the Orker was stopping is still the Orker's
// error.
func TestSourceWorkerGate_WaitReturnsTheStartsError(t *testing.T) {
	boom := errors.New("the worker could not start")
	g := NewSourceWorkerGate(&recordingWorker{err: boom})
	ready := make(chan struct{})
	close(ready)
	go func() { _ = g.Run(context.Background(), ready) }()
	if err := g.Wait(); !errors.Is(err, boom) {
		t.Fatalf("Wait: %v, want %v", err, boom)
	}
}

// TestSourceWorkerGate_ACancelledContextStartsNothing: ready and a context
// already ended both at hand; the ended context wins.
func TestSourceWorkerGate_ACancelledContextStartsNothing(t *testing.T) {
	w := &recordingWorker{}
	g := NewSourceWorkerGate(w)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ready := make(chan struct{})
	close(ready)
	if err := g.Run(ctx, ready); err != nil {
		t.Fatal(err)
	}
	if got := w.asked(); len(got) != 0 {
		t.Errorf("the worker was asked %v", got)
	}
}
