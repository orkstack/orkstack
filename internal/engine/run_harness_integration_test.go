//go:build integration

package engine_test

import (
	"context"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	"github.com/orkstack/orkstack/internal/engine"
)

// recordingWorker is a worker.Worker that records the activities registered
// on it, and nothing else.
type recordingWorker struct {
	worker.Worker
	fns map[string][]any
}

func (r *recordingWorker) RegisterActivityWithOptions(a any, o activity.RegisterOptions) {
	if r.fns == nil {
		r.fns = map[string][]any{}
	}
	r.fns[o.Name] = append(r.fns[o.Name], a)
}

// The stack registers every local activity of a run, each once, through
// engine.RegisterRunActivities; a run activity an extra registers takes the
// stack's place, and anything else an extra registers is registered as well.
func TestRegisterRunActivities_AnExtraReplacesTheStacksPart(t *testing.T) {
	w := &recordingWorker{}
	mine := func(context.Context) error { return nil }
	other := func(context.Context) error { return nil }
	registerRunActivities(w, engine.NewSnapshotActivities(nil), &memValues{objects: map[string][]byte{}}, func(w worker.Worker) {
		w.RegisterActivityWithOptions(mine, activity.RegisterOptions{Name: engine.ActivityReadResetFacts})
		w.RegisterActivityWithOptions(other, activity.RegisterOptions{Name: "SomethingElse"})
	})
	for _, name := range []string{engine.ActivityWriteEventSegment, engine.ActivityWriteResumeEnding, engine.ActivityReadResetFacts, "SomethingElse"} {
		if got := len(w.fns[name]); got != 1 {
			t.Fatalf("%s registered %d times, want once", name, got)
		}
	}
	if fn, ok := w.fns[engine.ActivityReadResetFacts][0].(func(context.Context) error); !ok || fn == nil {
		t.Fatalf("ReadResetFacts is the stack's, not the extra's: %T", w.fns[engine.ActivityReadResetFacts][0])
	}
}
