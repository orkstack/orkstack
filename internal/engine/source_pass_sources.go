package engine

import (
	"context"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// passSourcesWithin bounds one call of SourcePass.Sources: whatever it reads
// for the walk's sources it reads within this, and a call that outlasts it
// tells nothing for that walk.
const passSourcesWithin = time.Minute

// PassSource is one source as a completed walk saw it: its document and the
// one describe the walk made of its workflow, for a status derived from them
// as a person's read derives it. A source the walk could not read or
// describe is not one.
type PassSource struct {
	Document *orkstackv1.EventSource
	// Read is the describe, as StatusRead says it; zero, with Found false,
	// where the source has no workflow.
	Read SourceStatusRead
	// ReadFailed: the describe's carry could not be read, which a person's
	// read reports as a status that could not be read.
	ReadFailed bool
	// DeletedCopy: the walk's start of it found that a delete removed this
	// source and its document came back; nothing is run for it. A walk that
	// had made its starts before it reached the source does not know.
	DeletedCopy bool
}

// keepSource keeps what the walk saw of a source it described, for Sources.
func (w *passWalk) keepSource(src *orkstackv1.EventSource, e *sourceExecution) {
	if w.Sources == nil {
		return
	}
	ps := PassSource{Document: src, DeletedCopy: w.deletedCopies[src.GetId()]}
	if e != nil {
		read, err := statusReadOf(e, w.Starter.Converter)
		ps.Read, ps.ReadFailed = read, err != nil
	}
	w.sources = append(w.sources, ps)
}

// deletedCopy keeps that the walk's start of id found a deleted source's
// document come back.
func (w *passWalk) deletedCopy(id string) {
	if w.Sources == nil {
		return
	}
	if w.deletedCopies == nil {
		w.deletedCopies = map[string]bool{}
	}
	w.deletedCopies[id] = true
}

// tellSources hands what the walk saw of its sources to Sources beside the
// walk, never in it: the walk goes on while it is told, a call is begun only
// while none is, and each call is bounded by passSourcesWithin. Run waits for
// it before it returns.
func (w *passWalk) tellSources(ctx context.Context) {
	if w.Sources == nil || !w.sourcesTelling.CompareAndSwap(false, true) {
		return
	}
	sources := w.sources
	w.watchers.Go(func() {
		defer w.sourcesTelling.Store(false)
		ctx, cancel := context.WithTimeout(ctx, passSourcesWithin)
		defer cancel()
		w.Sources(ctx, sources)
	})
}
