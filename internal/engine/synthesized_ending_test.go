package engine

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// legacyEnding is a frozen copy of how the reader ended a run that closed
// with no terminal event of its own before the ending was shared
// (closeRun's tail at the release before E85 PR 10a). The golden test holds
// SynthesizedTerminalEvent to it, field for field, but for what PR 10a adds.
func legacyEnding(last *orkstackv1.Run, runID string, status orkstackv1.Status, cause *orkstackv1.Error, seq int64, closedAt time.Time) (*orkstackv1.Event, *orkstackv1.Run) {
	run := &orkstackv1.Run{Id: runID}
	if last != nil {
		run = proto.Clone(last).(*orkstackv1.Run)
	}
	run.Status = status
	run.FinishedAt = timestamppb.New(closedAt)
	if run.GetError() == nil {
		run.Error = cause
	}
	message := "run ended without a lifecycle event"
	if cause.GetMessage() != "" {
		message = cause.GetMessage()
	}
	return &orkstackv1.Event{RunId: runID, Sequence: seq, Type: terminalEventFor(status), Status: status,
		Message: message, Timestamp: timestamppb.New(closedAt)}, run
}

// withoutAdditions is run without what PR 10a adds to the legacy ending: the
// stopped-row sentence on a row the run ended under.
func withoutAdditions(run, before *orkstackv1.Run) *orkstackv1.Run {
	run = proto.Clone(run).(*orkstackv1.Run)
	prior := map[string]string{}
	for _, row := range before.GetTaskRuns() {
		prior[row.GetTaskId()] = row.GetPendingReason()
	}
	for _, row := range run.GetTaskRuns() {
		if !isTerminal(row.GetStatus()) {
			row.PendingReason = prior[row.GetTaskId()]
		}
	}
	return run
}

// TestSynthesizedTerminalEvent_KeepsTheLegacyEnding: a run that closed with
// no terminal event of its own (its last state could not be stored) reads
// exactly as every reader showed it before the ending was shared, with only
// the stopped-row sentence added: on each row the run ended under, and on no
// row that had ended.
func TestSynthesizedTerminalEvent_KeepsTheLegacyEnding(t *testing.T) {
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	rows := func() []*orkstackv1.TaskRun {
		return []*orkstackv1.TaskRun{
			{TaskId: "built", Status: orkstackv1.Status_STATUS_SUCCEEDED},
			{TaskId: "broke", Status: orkstackv1.Status_STATUS_FAILED, Error: &orkstackv1.Error{Code: "ACTIVITY_FAILED", Message: "exit 1"}},
			{TaskId: "running", Status: orkstackv1.Status_STATUS_RUNNING},
			{TaskId: "waiting", Status: orkstackv1.Status_STATUS_PENDING, PendingReason: "no Orker of pool main has taken it yet"},
			{TaskId: "approve", Status: orkstackv1.Status_STATUS_AWAITING},
		}
	}
	unwritable := &orkstackv1.Error{Code: "RUN_FAILED", Message: "write snapshot for event 7: store unavailable"}
	for name, tc := range map[string]struct {
		last  *orkstackv1.Run
		cause *orkstackv1.Error
	}{
		"a running run whose snapshot could not be written": {
			last:  &orkstackv1.Run{Id: "ork-r", Namespace: "payments", Status: orkstackv1.Status_STATUS_RUNNING, TaskRuns: rows()},
			cause: unwritable,
		},
		"a run already failing keeps its own reason": {
			last: &orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_RUNNING, TaskRuns: rows(),
				Error: &orkstackv1.Error{Code: "RUN_FAILED", Message: "task broke failed", Details: `task "broke"`}},
			cause: unwritable,
		},
		"a paused, queued run": {
			last: &orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_PAUSED, TaskRuns: rows(),
				Pause: &orkstackv1.RunPause{}, Queued: &orkstackv1.ConcurrencyQueued{}},
			cause: unwritable,
		},
		"a close with no message":      {last: &orkstackv1.Run{Id: "ork-r", TaskRuns: rows()}, cause: &orkstackv1.Error{Code: "RUN_FAILED"}},
		"a close with no cause":        {last: &orkstackv1.Run{Id: "ork-r", TaskRuns: rows()}},
		"a run with no recorded state": {cause: unwritable},
	} {
		t.Run(name, func(t *testing.T) {
			var before *orkstackv1.Run
			if tc.last != nil {
				before = proto.Clone(tc.last).(*orkstackv1.Run)
			}
			wantEvent, wantRun := legacyEnding(tc.last, "ork-r", orkstackv1.Status_STATUS_FAILED, tc.cause, 8, closedAt)
			event, run := SynthesizedTerminalEvent(tc.last, "ork-r",
				RunClose{Status: orkstackv1.Status_STATUS_FAILED, Cause: tc.cause, At: closedAt}, 8)
			if !proto.Equal(event, wantEvent) {
				t.Errorf("event = %v, want %v", event, wantEvent)
			}
			if got := withoutAdditions(run, wantRun); !proto.Equal(got, wantRun) {
				t.Errorf("run = %v, want %v", got, wantRun)
			}
			if before != nil && !proto.Equal(tc.last, before) {
				t.Errorf("the last recorded state was changed: %v", tc.last)
			}
			for _, row := range run.GetTaskRuns() {
				stopped := row.GetPendingReason() == StoppedAtRunEnd
				if stopped == isTerminal(row.GetStatus()) {
					t.Errorf("row %s (%s) reads %q", row.GetTaskId(), row.GetStatus(), row.GetPendingReason())
				}
			}
		})
	}
}

// TestSynthesizedTerminalEvent_ForceCancel: a force-canceled close is built
// by the force cancel's own function, unchanged.
func TestSynthesizedTerminalEvent_ForceCancel(t *testing.T) {
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	last := &orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_RUNNING,
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "running", Status: orkstackv1.Status_STATUS_RUNNING}}}
	wantEvent, wantRun := ForceCanceledTerminalEvent(last, forceCanceledClose(), 8, closedAt)
	event, run := SynthesizedTerminalEvent(last, "ork-r", RunClose{Forced: forceCanceledClose(), At: closedAt}, 8)
	if !proto.Equal(event, wantEvent) || !proto.Equal(run, wantRun) {
		t.Fatalf("got %v / %v, want %v / %v", event, run, wantEvent, wantRun)
	}
}

// TestSynthesizedTerminalEvent_IsPure: the same inputs give the same bytes,
// which is what lets every reader show one ending.
func TestSynthesizedTerminalEvent_IsPure(t *testing.T) {
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	last := &orkstackv1.Run{Id: "ork-r", TaskRuns: []*orkstackv1.TaskRun{{TaskId: "a", Status: orkstackv1.Status_STATUS_RUNNING}}}
	closed := RunClose{Status: orkstackv1.Status_STATUS_FAILED, Cause: &orkstackv1.Error{Code: "RUN_FAILED", Message: "m"}, At: closedAt}
	e1, r1 := SynthesizedTerminalEvent(last, "ork-r", closed, 3)
	e2, r2 := SynthesizedTerminalEvent(last, "ork-r", closed, 3)
	for _, pair := range [][2]proto.Message{{e1, e2}, {r1, r2}} {
		a, _ := proto.MarshalOptions{Deterministic: true}.Marshal(pair[0])
		b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(pair[1])
		if string(a) != string(b) {
			t.Fatalf("two builds differ: %v / %v", pair[0], pair[1])
		}
	}
}

// FuzzSynthesizedTerminal: over any last recorded state a run's snapshot can
// decode to, and any close, the shared ending never fails, never changes the
// state it was given, keeps every row that had ended as it was, ends the run
// with the close's status at the close's instant, and gives the event the
// sequence it was asked for.
func FuzzSynthesizedTerminal(f *testing.F) {
	seed := func(run *orkstackv1.Run) []byte {
		b, err := proto.Marshal(run)
		if err != nil {
			f.Fatal(err)
		}
		return b
	}
	f.Add(seed(&orkstackv1.Run{Id: "ork-r", TaskRuns: []*orkstackv1.TaskRun{
		{TaskId: "a", Status: orkstackv1.Status_STATUS_RUNNING},
		{TaskId: "b", Status: orkstackv1.Status_STATUS_SUCCEEDED}}}), int32(orkstackv1.Status_STATUS_FAILED), "write snapshot for event 3: down", int64(4))
	f.Add(seed(&orkstackv1.Run{Id: "ork-r", Error: &orkstackv1.Error{Code: "RUN_FAILED"}}), int32(orkstackv1.Status_STATUS_CANCELED), "", int64(1))
	f.Add([]byte{}, int32(orkstackv1.Status_STATUS_SUCCEEDED), "", int64(0))
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	f.Fuzz(func(t *testing.T, raw []byte, status int32, message string, seq int64) {
		last := &orkstackv1.Run{}
		if err := proto.Unmarshal(raw, last); err != nil {
			return
		}
		before := proto.Clone(last).(*orkstackv1.Run)
		closed := RunClose{Status: orkstackv1.Status(status), Cause: &orkstackv1.Error{Code: "RUN_FAILED", Message: message}, At: closedAt}
		event, run := SynthesizedTerminalEvent(last, "ork-r", closed, seq)
		if !proto.Equal(last, before) {
			t.Fatal("the last recorded state was changed")
		}
		if event.GetSequence() != seq || event.GetStatus() != closed.Status || run.GetStatus() != closed.Status ||
			!run.GetFinishedAt().AsTime().Equal(closedAt) {
			t.Fatalf("event %v / run %v do not end at the close", event, run)
		}
		if len(run.GetTaskRuns()) != len(last.GetTaskRuns()) {
			t.Fatalf("%d rows, want %d", len(run.GetTaskRuns()), len(last.GetTaskRuns()))
		}
		for i, row := range run.GetTaskRuns() {
			was := last.GetTaskRuns()[i]
			if isTerminal(was.GetStatus()) && !proto.Equal(row, was) {
				t.Fatalf("ended row %d changed: %v, was %v", i, row, was)
			}
			if !isTerminal(was.GetStatus()) && row.GetPendingReason() != StoppedAtRunEnd {
				t.Fatalf("row %d the run ended under reads %q", i, row.GetPendingReason())
			}
		}
	})
}
