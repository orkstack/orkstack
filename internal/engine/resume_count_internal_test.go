package engine

import (
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// TestResumeEntry_CountIsTheEventsCount: the run's resume entry says which
// resume it is with the count its RUN_RESUMED reports, for a first and a
// second resume.
func TestResumeEntry_CountIsTheEventsCount(t *testing.T) {
	for before, want := range map[int32]int32{0: 1, 1: 2} {
		h := &resumeHolder{record: &orkstackv1.ResumePlanRecord{Block: &orkstackv1.ResumeBlock{ResumesBefore: before, Scope: 7, SeqBase: 7}}}
		entry, event := h.entry(), (&runState{}).runResumedOf(h, nil)
		if entry.GetResumeCount() != want || event.GetResumeCount() != want {
			t.Errorf("resumes before %d: entry %d, event %d, want %d", before, entry.GetResumeCount(), event.GetResumeCount(), want)
		}
	}
}
