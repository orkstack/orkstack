package engine

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/temporal"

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
// stopped-row sentence on a row the run ended under, the close's own reason
// beside the run's (Error.cause) and the last failure it recorded.
func withoutAdditions(run, before *orkstackv1.Run) *orkstackv1.Run {
	run = proto.Clone(run).(*orkstackv1.Run)
	run.LastFailure = nil
	if run.GetError() != nil {
		run.Error.Cause = nil
	}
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

// TestSynthesizedTerminalEvent_SaysWhatTheCloseSaid: beside the run's error,
// the close's own reason, where it is not that error, and the last failure
// the run recorded: its own reason where it was already failing, else the
// error of the task whose failure was its last such event. Each is one level
// deep.
func TestSynthesizedTerminalEvent_SaysWhatTheCloseSaid(t *testing.T) {
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	unwritable := &orkstackv1.Error{Code: "RUN_STATE_UNWRITABLE", Message: "write snapshot for event 7: store unavailable"}
	broke := &orkstackv1.Error{Code: "ACTIVITY_FAILED", Message: "exit 1", Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED,
		Cause: &orkstackv1.Error{Code: "DEEPER"}}
	rows := func() []*orkstackv1.TaskRun {
		return []*orkstackv1.TaskRun{{TaskId: "broke", Status: orkstackv1.Status_STATUS_FAILED, Error: broke},
			{TaskId: "next", Status: orkstackv1.Status_STATUS_RUNNING}}
	}
	failing := &orkstackv1.Error{Code: "RUN_FAILED", Message: "task broke failed", Details: `task "broke"`}
	for name, tc := range map[string]struct {
		last       *orkstackv1.Run
		failedTask string
		cause      *orkstackv1.Error
		wantError  *orkstackv1.Error
		wantLast   *orkstackv1.Error
	}{
		"mid-run, after a task failed": {
			last: &orkstackv1.Run{Id: "ork-r", TaskRuns: rows()}, failedTask: "broke", cause: unwritable,
			wantError: &orkstackv1.Error{Code: "RUN_STATE_UNWRITABLE", Message: unwritable.GetMessage()},
			wantLast:  &orkstackv1.Error{Code: "ACTIVITY_FAILED", Message: "exit 1", Category: broke.GetCategory()},
		},
		"while failing: the original reason": {
			last: &orkstackv1.Run{Id: "ork-r", TaskRuns: rows(), Error: failing}, failedTask: "broke", cause: unwritable,
			wantError: &orkstackv1.Error{Code: "RUN_FAILED", Message: failing.GetMessage(), Details: failing.GetDetails(),
				Cause: &orkstackv1.Error{Code: "RUN_STATE_UNWRITABLE", Message: unwritable.GetMessage()}},
			wantLast: &orkstackv1.Error{Code: "RUN_FAILED", Message: failing.GetMessage(), Details: failing.GetDetails()},
		},
		"with no failure recorded": {
			last: &orkstackv1.Run{Id: "ork-r", TaskRuns: rows()[1:]}, cause: unwritable,
			wantError: &orkstackv1.Error{Code: "RUN_STATE_UNWRITABLE", Message: unwritable.GetMessage()},
		},
		"a failed task that is not a row": {
			last: &orkstackv1.Run{Id: "ork-r", TaskRuns: rows()[1:]}, failedTask: "gone", cause: unwritable,
			wantError: &orkstackv1.Error{Code: "RUN_STATE_UNWRITABLE", Message: unwritable.GetMessage()},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, run := SynthesizedTerminalEvent(tc.last, "ork-r", RunClose{Status: orkstackv1.Status_STATUS_FAILED,
				Cause: tc.cause, FailedTask: tc.failedTask, At: closedAt}, 8)
			if !proto.Equal(run.GetError(), tc.wantError) {
				t.Errorf("error = %v, want %v", run.GetError(), tc.wantError)
			}
			if !proto.Equal(run.GetLastFailure(), tc.wantLast) {
				t.Errorf("last_failure = %v, want %v", run.GetLastFailure(), tc.wantLast)
			}
		})
	}
}

// closedWith is the failure a run's execution closed with when it returned
// err, read back as the reader reads it: through the cluster's failure.
func closedWith(t *testing.T, err error) error {
	t.Helper()
	return failureConverter.FailureToError(failureConverter.ErrorToFailure(err))
}

// activityFailure is the error a run holds when a task's activity failed
// with app, as the SDK hands it to the workflow.
func activityFailure(app error) error {
	return failureConverter.FailureToError(&failurepb.Failure{Message: "activity error",
		FailureInfo: &failurepb.Failure_ActivityFailureInfo{ActivityFailureInfo: &failurepb.ActivityFailureInfo{
			ScheduledEventId: 5, StartedEventId: 6, Identity: "orker-1"}},
		Cause: failureConverter.ErrorToFailure(app)})
}

// TestSynthesizedTerminalEvent_RecordedRunKeepsItsOwnFailure: a run whose
// results the engine records, whose terminal event could not be stored,
// reads the failure it would have written itself (runFailureFor): RUN_FAILED
// with the cause's text, the task, and that task's own code and category.
// With no task failure recorded, or with its plan unread, it keeps the
// close's reason and names no task; a run whose results the engine does not
// record keeps it byte for byte.
func TestSynthesizedTerminalEvent_RecordedRunKeepsItsOwnFailure(t *testing.T) {
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	unread := &orkstackv1.Error{Code: ResolutionRecordUnavailableCode, Message: "whether anyone answered could not be read",
		Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR}
	causeOf := map[string]error{
		"approve": temporal.NewNonRetryableApplicationError(unread.GetMessage(), ResolutionRecordUnavailableCode, nil),
		"build":   activityFailure(temporal.NewApplicationError("exit 1", "ACTIVITY_FAILED")),
		"child":   temporal.NewNonRetryableApplicationError(`child run "ork-c" failed`, "CHILD_FAILED", nil),
	}
	rows := []*orkstackv1.TaskRun{
		{TaskId: "approve", Status: orkstackv1.Status_STATUS_FAILED, Error: unread, Await: &orkstackv1.TaskAwait{}},
		{TaskId: "build", Status: orkstackv1.Status_STATUS_FAILED, Error: &orkstackv1.Error{Code: "ACTIVITY_FAILED", Message: "exit 1",
			Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED}},
		{TaskId: "child", Status: orkstackv1.Status_STATUS_FAILED, Child: &orkstackv1.TaskChild{},
			Error: &orkstackv1.Error{Code: "CHILD_FAILED", Message: "x", Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED}},
		{TaskId: "after", Status: orkstackv1.Status_STATUS_PENDING},
	}
	for _, task := range []string{"approve", "build", "child"} {
		t.Run("recorded, failed at "+task, func(t *testing.T) {
			failure := closedWith(t, causeOf[task])
			legacy := &orkstackv1.Error{Code: "RUN_FAILED", Message: failureConverter.ErrorToFailure(causeOf[task]).GetMessage()}
			_, run := SynthesizedTerminalEvent(&orkstackv1.Run{Id: "ork-r", TaskRuns: rows}, "ork-r", RunClose{
				Status: orkstackv1.Status_STATUS_FAILED, Cause: legacy, Failure: failure, Plan: PlanRecorded,
				FailedTask: task, At: closedAt}, 8)
			// What the run writes itself, from the error it held.
			want := &orkstackv1.Error{Code: "RUN_FAILED", Message: ownWords(causeOf[task]), Details: `task "` + task + `"`}
			if task == "child" {
				want.Message = `child run "ork-c" failed`
			}
			var own *orkstackv1.Error
			for _, row := range rows {
				if row.GetTaskId() == task {
					own = row.GetError()
				}
			}
			want.TaskCode, want.Category, want.Details = own.GetCode(), own.GetCategory(), `task "`+task+`"; `+own.GetCode()
			got := proto.Clone(run.GetError()).(*orkstackv1.Error)
			// The close's own reason stands beside it where it differs.
			wantCause := (*orkstackv1.Error)(nil)
			if !sameReason(want, legacy) {
				wantCause = &orkstackv1.Error{Code: legacy.GetCode(), Message: legacy.GetMessage()}
			}
			if !proto.Equal(got.GetCause(), wantCause) {
				t.Errorf("cause = %v, want %v", got.GetCause(), wantCause)
			}
			got.Cause = nil
			if !proto.Equal(got, want) {
				t.Errorf("error = %v, want %v", got, want)
			}
		})
	}
	legacy := &orkstackv1.Error{Code: "RUN_FAILED", Message: "activity error"}
	for name, closed := range map[string]RunClose{
		"recorded, with no task failure recorded": {Plan: PlanRecorded},
		"recorded, its plan unread":               {Plan: PlanUnread, FailedTask: "build"},
		"not recorded":                            {Plan: PlanNotRecorded, FailedTask: "build"},
	} {
		t.Run(name, func(t *testing.T) {
			closed.Status, closed.Cause, closed.At = orkstackv1.Status_STATUS_FAILED, legacy, closedAt
			closed.Failure = closedWith(t, causeOf["build"])
			_, run := SynthesizedTerminalEvent(&orkstackv1.Run{Id: "ork-r", TaskRuns: rows}, "ork-r", closed, 8)
			if !proto.Equal(run.GetError(), legacy) {
				t.Errorf("error = %v, want the close's own %v, naming no task", run.GetError(), legacy)
			}
		})
	}
}

// TestClosedFailure_ReadsAsTheRunHeldIt: the text of a failure the reader
// reads from the close is the text of the error the run returned, which is
// what lets the reader write the failure the run would have.
func TestClosedFailure_ReadsAsTheRunHeldIt(t *testing.T) {
	for _, err := range []error{
		activityFailure(temporal.NewApplicationError("exit 1", "ACTIVITY_FAILED")),
		temporal.NewNonRetryableApplicationError("could not be read", ResolutionRecordUnavailableCode, nil),
		activityFailure(temporal.NewTimeoutError(0, errors.New("no heartbeat"))),
	} {
		if got := closedWith(t, err).Error(); got != err.Error() {
			t.Errorf("read back as %q, held as %q", got, err.Error())
		}
	}
}

// depthOf is how many levels of cause err has under it.
func depthOf(err *orkstackv1.Error) int {
	n := 0
	for ; err.GetCause() != nil; err = err.GetCause() {
		n++
	}
	return n
}

// FuzzBoundErrorCauses: any run read back from storage reads with every
// error's cause at most one level deep, and nothing else of it changed;
// bounding twice changes nothing more.
func FuzzBoundErrorCauses(f *testing.F) {
	deep := &orkstackv1.Error{Code: "A", Cause: &orkstackv1.Error{Code: "B", Cause: &orkstackv1.Error{Code: "C"}}}
	for _, run := range []*orkstackv1.Run{
		{Id: "ork-r"},
		{Id: "ork-r", Error: deep, LastFailure: deep, TaskRuns: []*orkstackv1.TaskRun{{TaskId: "a", Error: deep}}},
	} {
		b, err := proto.Marshal(run)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		run := &orkstackv1.Run{}
		if proto.Unmarshal(raw, run) != nil {
			return
		}
		before := proto.Clone(run).(*orkstackv1.Run)
		BoundErrorCauses(run)
		errs := []*orkstackv1.Error{run.GetError(), run.GetLastFailure()}
		for _, row := range run.GetTaskRuns() {
			errs = append(errs, row.GetError())
		}
		for _, e := range errs {
			if depthOf(e) > 1 {
				t.Fatalf("an error %d levels deep", depthOf(e))
			}
		}
		again := proto.Clone(run).(*orkstackv1.Run)
		BoundErrorCauses(again)
		if !proto.Equal(again, run) {
			t.Fatal("bounding twice changed the run")
		}
		// Only causes under a cause go.
		for _, r := range []*orkstackv1.Run{before, run} {
			for _, e := range []*orkstackv1.Error{r.GetError(), r.GetLastFailure()} {
				if e.GetCause() != nil {
					e.Cause.Cause = nil
				}
			}
			for _, row := range r.GetTaskRuns() {
				if row.GetError().GetCause() != nil {
					row.Error.Cause.Cause = nil
				}
			}
		}
		if !proto.Equal(before, run) {
			t.Fatalf("bounding changed more than causes: %v became %v", before, run)
		}
	})
}

// TestSynthesizedTerminalEvent_RebuildsOnlyThePlainPath: the failure a
// recorded run would have written is rebuilt only where runFailureFor writes
// it plainly; a task whose row is not FAILED (a sibling canceled as the run
// failed), a pinned task, a run still reading back a resumed run's results,
// and a cancellation keep the close's own reason and name no task.
func TestSynthesizedTerminalEvent_RebuildsOnlyThePlainPath(t *testing.T) {
	closedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	legacy := &orkstackv1.Error{Code: "RUN_FAILED", Message: "activity error"}
	failed := func() *orkstackv1.TaskRun {
		return &orkstackv1.TaskRun{TaskId: "build", Status: orkstackv1.Status_STATUS_FAILED,
			Error: &orkstackv1.Error{Code: "ACTIVITY_FAILED", Message: "exit 1"}}
	}
	for name, tc := range map[string]struct {
		rows    func() []*orkstackv1.TaskRun
		failure error
	}{
		"a canceled sibling": {rows: func() []*orkstackv1.TaskRun {
			r := failed()
			r.Status = orkstackv1.Status_STATUS_CANCELED
			return []*orkstackv1.TaskRun{r}
		}},
		"a pinned task": {rows: func() []*orkstackv1.TaskRun {
			r := failed()
			r.Pin = "workspace"
			return []*orkstackv1.TaskRun{r}
		}},
		"a run reading back": {rows: func() []*orkstackv1.TaskRun {
			return []*orkstackv1.TaskRun{failed(), {TaskId: "kept", Status: orkstackv1.Status_STATUS_RUNNING, ReadingBack: true}}
		}},
		"a cancellation": {rows: func() []*orkstackv1.TaskRun { return []*orkstackv1.TaskRun{failed()} },
			failure: temporal.NewCanceledError()},
		"a task with no row": {rows: func() []*orkstackv1.TaskRun { return nil }},
	} {
		t.Run(name, func(t *testing.T) {
			failure := tc.failure
			if failure == nil {
				failure = closedWith(t, activityFailure(temporal.NewApplicationError("exit 1", "ACTIVITY_FAILED")))
			}
			_, run := SynthesizedTerminalEvent(&orkstackv1.Run{Id: "ork-r", TaskRuns: tc.rows()}, "ork-r", RunClose{
				Status: orkstackv1.Status_STATUS_FAILED, Cause: legacy, Failure: failure, Plan: PlanRecorded,
				FailedTask: "build", At: closedAt}, 8)
			if !proto.Equal(run.GetError(), legacy) {
				t.Errorf("error = %v, want the close's own %v", run.GetError(), legacy)
			}
		})
	}
}

// TestSynthesizedTerminalEvent_StopsItemsAndKeepsNoTime: an unfinished
// fan-out item says it stopped as its task does, and a close with no time
// ends the run with none, as before.
func TestSynthesizedTerminalEvent_StopsItemsAndKeepsNoTime(t *testing.T) {
	item := int32(0)
	last := &orkstackv1.Run{Id: "ork-r", TaskRuns: []*orkstackv1.TaskRun{{TaskId: "spread", Status: orkstackv1.Status_STATUS_RUNNING,
		Items: []*orkstackv1.TaskRun{{TaskId: "spread", Item: &item, Status: orkstackv1.Status_STATUS_RUNNING},
			{TaskId: "spread", Status: orkstackv1.Status_STATUS_SUCCEEDED}}}}}
	event, run := SynthesizedTerminalEvent(last, "ork-r", RunClose{Status: orkstackv1.Status_STATUS_FAILED}, 2)
	items := run.GetTaskRuns()[0].GetItems()
	if items[0].GetPendingReason() != StoppedAtRunEnd || items[1].GetPendingReason() != "" {
		t.Errorf("items = %v, want the running one stopped and the ended one untouched", items)
	}
	if run.GetFinishedAt() != nil || event.GetTimestamp() != nil {
		t.Errorf("a close with no time ended at %v / %v", run.GetFinishedAt(), event.GetTimestamp())
	}
}

// TestRunArchive_StatesItsLosses: the losses an archive states are its own
// loss lines, in the order written, and never what the run's error says,
// which a task wrote part of; an empty loss is neither written nor read.
func TestRunArchive_StatesItsLosses(t *testing.T) {
	run := &orkstackv1.Run{Id: "ork-r", Error: &orkstackv1.Error{Code: "RUN_FAILED", Message: recordLostSentence,
		Details: `task "a"; ` + planLostSentence}}
	body, err := MarshalRunArchive(run, nil)
	if err != nil {
		t.Fatal(err)
	}
	if losses, err := UnmarshalRunArchiveLosses(body); err != nil || losses != nil {
		t.Fatalf("a run whose task wrote the words states %q, %v", losses, err)
	}
	stated := []string{recordStaleSentence, planUnreadSentence}
	body, err = MarshalRunArchiveStating(run, nil, stated)
	if err != nil {
		t.Fatal(err)
	}
	losses, err := UnmarshalRunArchiveLosses(body)
	if err != nil || !slices.Equal(losses, stated) {
		t.Fatalf("losses = %q, %v; want %q", losses, err, stated)
	}
	if read, _, err := UnmarshalRunArchive(body); err != nil || read.GetId() != "ork-r" {
		t.Fatalf("a body stating losses reads as %v, %v", read, err)
	}
	for _, bad := range []string{" ", strings.Repeat("x", ArchiveLossMaxBytes+1)} {
		if _, err := MarshalRunArchiveStating(run, nil, []string{bad}); err == nil {
			t.Fatalf("a loss of %d bytes was written", len(bad))
		}
	}
}
