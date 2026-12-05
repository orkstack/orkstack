package orker

import (
	"context"
	"sync"
)

// sourceWorker is the source channel's worker as SourceWorkerGate drives it.
type sourceWorker interface {
	Start() error
	Stop()
}

// SourceWorkerGate starts the source channel's worker only once this Orker may
// host services: until its first reach probe has let it, it asks for no
// instance, so one waits for a fit host rather than being handed back to it
// once a second (docs/DEPLOY.md, "Source hosts"). Later unfitness does not
// stop the worker: an instance offered then is handed back, SERVICE_HOST_UNFIT.
type SourceWorkerGate struct {
	w        sourceWorker
	mu       sync.Mutex
	started  bool
	stopped  bool
	stopping chan struct{}
	// done is closed when Run returns, err what it returned.
	done chan struct{}
	err  error
}

// NewSourceWorkerGate gates w.
func NewSourceWorkerGate(w sourceWorker) *SourceWorkerGate {
	return &SourceWorkerGate{w: w, stopping: make(chan struct{}), done: make(chan struct{})}
}

// Run waits for ready, then starts the worker, unless ctx ended or Stop was
// called first. It returns the start's error, nil when it did not start. It
// is called once.
func (g *SourceWorkerGate) Run(ctx context.Context, ready <-chan struct{}) (err error) {
	defer func() {
		g.mu.Lock()
		g.err = err
		g.mu.Unlock()
		close(g.done)
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		return nil
	case <-g.stopping:
		return nil
	}
	g.mu.Lock()
	if g.stopped || ctx.Err() != nil {
		g.mu.Unlock()
		return nil
	}
	g.mu.Unlock()
	// Started outside the lock, so a stop does not wait for a slow start.
	if err := g.w.Start(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.started = true
	if g.stopped {
		// Stopped while it started: nothing may poll after the stop.
		g.w.Stop()
	}
	return nil
}

// Wait returns once Run has, with what it returned.
func (g *SourceWorkerGate) Wait() error {
	<-g.done
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}

// Started says whether the worker started.
func (g *SourceWorkerGate) Started() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.started
}

// Stop stops the worker if it started, and keeps it from starting later; a
// worker still starting is stopped by Run once it has. A second call does
// nothing.
func (g *SourceWorkerGate) Stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return
	}
	g.stopped = true
	close(g.stopping)
	if g.started {
		g.w.Stop()
	}
}
