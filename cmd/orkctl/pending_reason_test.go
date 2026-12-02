package main

import (
	"bytes"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestRunGet_SaysWhyATaskWaits: `run get` prints one line per task, and per
// fan-out item, whose pending_reason the engine set, after the task table; a
// run with none prints nothing new, and a reason is printed terminal-safe
// (it can quote an object store's error).
func TestRunGet_SaysWhyATaskWaits(t *testing.T) {
	item := int32(3)
	run := &orkstackv1.Run{Id: "r", Status: orkstackv1.Status_STATUS_RUNNING, TaskRuns: []*orkstackv1.TaskRun{
		{TaskId: "fetch", Status: orkstackv1.Status_STATUS_RUNNING,
			PendingReason: "waiting for an Orker of release b1 on pool build; none takes work (1 stopping)"},
		{TaskId: "spread", Status: orkstackv1.Status_STATUS_RUNNING, Items: []*orkstackv1.TaskRun{
			{TaskId: "spread", Item: &item, Status: orkstackv1.Status_STATUS_PENDING,
				PendingReason: "waiting until 10:42:00 UTC to run again (\x1b]0;owned\x07)"},
		}},
		{TaskId: "done", Status: orkstackv1.Status_STATUS_SUCCEEDED},
	}}
	var out bytes.Buffer
	must.OKf(t, renderRun(&out, run), "renderRun")
	text := out.String()
	for _, want := range []string{
		"fetch waits: waiting for an Orker of release b1 on pool build; none takes work (1 stopping)",
		"spread[3] waits: waiting until 10:42:00 UTC to run again (",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("run get is missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "\x1b") {
		t.Errorf("a reason reached the terminal unescaped:\n%q", text)
	}
	if strings.Contains(text, "done waits") {
		t.Errorf("a task with no reason got a line:\n%s", text)
	}

	out.Reset()
	quiet := &orkstackv1.Run{Id: "r", Status: orkstackv1.Status_STATUS_RUNNING, TaskRuns: []*orkstackv1.TaskRun{
		{TaskId: "fetch", Status: orkstackv1.Status_STATUS_RUNNING},
	}}
	must.OKf(t, renderRun(&out, quiet), "renderRun")
	if strings.Contains(out.String(), "waits:") {
		t.Errorf("a run with no reason printed one:\n%s", out.String())
	}
}

// TestRunGet_SaysARowOfAnEndedRunStopped: a run that ended with no ending of
// its own keeps each unfinished row as it last recorded it, with the engine's
// sentence that it stopped; `run get` prints that sentence for the row, and
// never says an ended run's task waits.
func TestRunGet_SaysARowOfAnEndedRunStopped(t *testing.T) {
	stopped := "stopped when the run ended, as of an earlier event"
	run := &orkstackv1.Run{Id: "r", Status: orkstackv1.Status_STATUS_FAILED, TaskRuns: []*orkstackv1.TaskRun{
		{TaskId: "build", Status: orkstackv1.Status_STATUS_RUNNING, PendingReason: stopped},
		{TaskId: "done", Status: orkstackv1.Status_STATUS_SUCCEEDED},
	}}
	var out bytes.Buffer
	must.OKf(t, renderRun(&out, run), "renderRun")
	text := out.String()
	if !strings.Contains(text, "build: "+stopped) {
		t.Errorf("run get is missing the stopped row:\n%s", text)
	}
	if strings.Contains(text, "waits:") {
		t.Errorf("an ended run's task is said to wait:\n%s", text)
	}
}

// TestRunGet_SaysWhatTheCloseSaid: for a run that ended with no ending of its
// own, `run get` prints beside its error what the close itself said and the
// last failure the run recorded; a run with neither prints neither line.
func TestRunGet_SaysWhatTheCloseSaid(t *testing.T) {
	run := &orkstackv1.Run{Id: "r", Status: orkstackv1.Status_STATUS_FAILED,
		Error: &orkstackv1.Error{Code: "RUN_FAILED", Message: "task broke failed",
			Cause: &orkstackv1.Error{Code: "RUN_STATE_UNWRITABLE", Message: "write snapshot for event 7: down"}},
		LastFailure: &orkstackv1.Error{Code: "ACTIVITY_FAILED", Message: "exit 1"}}
	var out bytes.Buffer
	must.OKf(t, renderRun(&out, run), "renderRun")
	for _, want := range []string{"Cause:", "RUN_STATE_UNWRITABLE", "Last failure:", "ACTIVITY_FAILED"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("run get is missing %q:\n%s", want, out.String())
		}
	}
	out.Reset()
	must.OKf(t, renderRun(&out, &orkstackv1.Run{Id: "r", Status: orkstackv1.Status_STATUS_FAILED,
		Error: &orkstackv1.Error{Code: "RUN_FAILED", Message: "m"}}), "renderRun")
	if strings.Contains(out.String(), "Cause:") || strings.Contains(out.String(), "Last failure:") {
		t.Errorf("a run with neither printed one:\n%s", out.String())
	}
}
