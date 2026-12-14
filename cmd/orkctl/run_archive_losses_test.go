package main

import (
	"bytes"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// A run read from a reduced archive says what the archive does not hold, so a
// run with no task rows is never read as one that had none.
func TestRenderRun_SaysWhatItsArchiveDoesNotHold(t *testing.T) {
	run := &orkstackv1.Run{Id: "ork-r", OrkflowName: "flow", Status: orkstackv1.Status_STATUS_SUCCEEDED,
		ArchiveLosses: []string{engine.RunRowsTooLargeSentence}}
	var out bytes.Buffer
	if err := renderRun(&out, run); err != nil {
		t.Fatalf("renderRun: %v", err)
	}
	if !strings.Contains(out.String(), "Archive does not hold:") || !strings.Contains(out.String(), "task rows are larger than its archive can hold") {
		t.Fatalf("the run page does not say its archive is reduced:\n%s", out.String())
	}
	if strings.Contains(out.String(), "No task runs yet") {
		t.Fatalf("a reduced run says it has no task runs yet:\n%s", out.String())
	}
	var whole bytes.Buffer
	if err := renderRun(&whole, &orkstackv1.Run{Id: "ork-r", OrkflowName: "flow"}); err != nil {
		t.Fatalf("renderRun: %v", err)
	}
	if strings.Contains(whole.String(), "Archive does not hold") {
		t.Fatalf("a run archived whole says it is reduced:\n%s", whole.String())
	}
}
