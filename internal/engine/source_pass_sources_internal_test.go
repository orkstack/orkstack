package engine

import (
	"context"
	"testing"
	"time"
)

// TestSourcePass_TellsWhatAWalkSawOfItsSources: after a completed walk each
// source it described is told with its document and the walk's own describe,
// as StatusRead reads it, and whether its start found a deleted source's
// document come back. The call is made beside the walk under a bound of its
// own: a walk that ends while one has not returned tells nothing, and the
// next walk tells again once it has.
func TestSourcePass_TellsWhatAWalkSawOfItsSources(t *testing.T) {
	w := newPassWorld(t, nil)
	w.c.tombs[workSource] = true
	release := make(chan struct{})
	var released bool
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})
	told := make(chan []PassSource, 4)
	var bounded bool
	w.Sources = func(ctx context.Context, sources []PassSource) {
		dl, ok := ctx.Deadline()
		bounded = ok && time.Until(dl) <= passSourcesWithin
		<-release
		told <- sources
	}

	// Two walks while the call is held: both end, and one call was made.
	for range 2 {
		if err := w.walk(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	released = true
	w.watchers.Wait()
	if len(told) != 1 {
		t.Fatalf("%d calls while one was held, want 1", len(told))
	}
	got := <-told
	if !bounded {
		t.Error("the call's context has no deadline within passSourcesWithin")
	}
	if len(got) != 1 || got[0].Document.GetId() != workSource || !got[0].DeletedCopy || got[0].Read.Found {
		t.Fatalf("told %+v; want the one source, with no workflow, its document a deleted one's", got)
	}

	// Open, its describe is told as StatusRead reads it.
	delete(w.c.tombs, workSource)
	w.open(t, nil, nil)
	if err := w.walk(t.Context()); err != nil {
		t.Fatal(err)
	}
	w.watchers.Wait()
	got = <-told
	if len(got) != 1 || got[0].DeletedCopy || got[0].ReadFailed {
		t.Fatalf("told %+v; want the one source, read", got)
	}
	want, err := w.Starter.StatusRead(t.Context(), workSource)
	if err != nil {
		t.Fatal(err)
	}
	if r := got[0].Read; !r.Found || !r.Open || r.Release != want.Release || !r.CarryRead || len(r.Activities) != 2 || len(want.Activities) != 2 {
		t.Errorf("told the read %+v; StatusRead reads %+v", r, want)
	}
}
