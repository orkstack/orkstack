package api

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/engine"
)

// The live stream's notices name events too large to keep as that, never as
// lost from object storage, beside the other causes.
func TestStreamGapError_NamesEventsTooLargeToKeep(t *testing.T) {
	big := engine.EventGap{First: 1, Last: 40, Reason: engine.EventsTooLargeReason}
	unpublished := engine.EventGap{First: 41, Last: 41, Reason: engine.UnpublishedEventsReason}
	stream := &streamGapError{runID: "r", gaps: []engine.EventGap{big, unpublished}}
	for name, got := range map[string]string{"counted": stream.countedReason(), "first ranges": stream.firstRangesReason(), "close": stream.closeReason()} {
		if strings.Contains(got, "lost from object storage") || !strings.Contains(got, "too large to keep") {
			t.Errorf("%s reason = %q; want it to say too large, never lost from object storage", name, got)
		}
	}
}

// All three causes, each with one range, still fit a close frame.
func TestStreamGapError_ThreeCausesFitTheCloseFrame(t *testing.T) {
	requireCloseReasonProperties(t, []engine.EventGap{
		{First: 1, Last: 2, Reason: "segment object missing"},
		{First: 3, Last: 3, Reason: engine.UnpublishedEventsReason},
		{First: 4, Last: 9, Reason: engine.EventsTooLargeReason},
	})
	requireCloseReasonProperties(t, []engine.EventGap{
		{First: 1, Last: 2, Reason: "segment object missing"}, {First: 5, Last: 6, Reason: "segment object missing"},
		{First: 3, Last: 3, Reason: engine.UnpublishedEventsReason}, {First: 7, Last: 7, Reason: engine.UnpublishedEventsReason},
		{First: 8, Last: 9, Reason: engine.EventsTooLargeReason}, {First: 10, Last: 19, Reason: engine.EventsTooLargeReason},
	})
}
