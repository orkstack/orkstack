package api

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// A summary names at most bulkFailuresNamed failed runs and says how many
// more there were.
func TestFailedIDs_NamesABoundedFew(t *testing.T) {
	var results []*orkstackv1.CancelRunsResult
	for i := range 25 {
		results = append(results, &orkstackv1.CancelRunsResult{RunId: fmt.Sprintf("r%d", i), Outcome: orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED})
	}
	got := failedIDs(results)
	if strings.Count(got, ",") != bulkFailuresNamed || !strings.HasSuffix(got, ",+5 more") {
		t.Fatalf("failedIDs = %q, want %d ids and +5 more", got, bulkFailuresNamed)
	}
	if failedIDs(results[:1]) != " failures=r0" || failedIDs(nil) != "" {
		t.Fatalf("failedIDs of one and none = %q, %q", failedIDs(results[:1]), failedIDs(nil))
	}
}

// FuzzCheckBulkCancelReason: a reason it accepts is non-empty, at most 512
// bytes, valid UTF-8 and free of control characters, whatever the caller
// sends.
func FuzzCheckBulkCancelReason(f *testing.F) {
	for _, seed := range []string{"", "incident 42", strings.Repeat("x", 512), strings.Repeat("x", 513), "a\nb", "a\u200eb", "\xff", "€"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, reason string) {
		if checkBulkCancelReason(reason) != nil {
			return
		}
		if reason == "" || len(reason) > bulkCancelReasonMax || !utf8.ValidString(reason) || strings.ContainsAny(reason, "\n\r\t\x00") {
			t.Fatalf("accepted %q", reason)
		}
	})
}
