package engine

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// StoppedAtRunEnd is what a task row says when its run ended with no terminal
// event of its own: the row is as of an earlier event, and nothing of it ran
// on after the run's end.
const StoppedAtRunEnd = "stopped when the run ended, as of an earlier event"

// RunClose is how a run's execution closed, as its history holds it, for a run
// that published no terminal event of its own.
type RunClose struct {
	// Status and Cause are what the close itself says (closedExecution).
	Status orkstackv1.Status
	Cause  *orkstackv1.Error
	// Forced is set for a force cancel's termination; when built, the ending
	// is the force cancel's (ForceCanceledTerminalEvent).
	Forced ForceCancelClose
	// At is when the execution closed.
	At time.Time
	// LastFailedTask is the task of the run's last TASK_FAILED event, "" when
	// it published none.
	LastFailedTask string
	// Failure is the failure the execution closed with, read back as an
	// error; nil for a close that is not a failure.
	Failure error
	// Plan says whether the run's results are recorded by the engine, as its
	// plan says, or that its plan could not be read.
	Plan RecordedPlan
}

// RecordedPlan is what a run's plan says of whether the engine records its
// results.
type RecordedPlan int

const (
	// PlanNotRecorded: the run's results are not recorded by the engine.
	PlanNotRecorded RecordedPlan = iota
	// PlanRecorded: the run's plan carries ValueRecords.
	PlanRecorded
	// PlanUnread: the run's plan could not be read, so nothing is known of it.
	PlanUnread
)

// SynthesizedTerminalEvent is the terminal event at seq of a run that closed
// with no terminal event of its own, and the run as it ended, from last, its
// last recorded state, which is not changed (nil when none was recorded). It
// is the one function the reader, the archive and the evidence bundle build
// such an ending with, so every surface shows the same bytes: it is a pure
// function of its inputs.
//
// A force-canceled close is the force cancel's ending. Any other close keeps
// the run's last recorded state, reads the close's status from its end, keeps
// the run's own error when it had one and the close's otherwise, and says on
// each task row that had not ended that it stopped with the run.
func SynthesizedTerminalEvent(last *orkstackv1.Run, runID string, closed RunClose, seq int64) (*orkstackv1.Event, *orkstackv1.Run) {
	if last == nil {
		last = &orkstackv1.Run{Id: runID}
	}
	if closed.Forced.built() {
		return ForceCanceledTerminalEvent(last, closed.Forced, seq, closed.At)
	}
	run := proto.Clone(last).(*orkstackv1.Run)
	run.Status = closed.Status
	run.FinishedAt = timestamppb.New(closed.At)
	own := last.GetError() // the run was already failing, for this reason
	switch {
	case own != nil:
	case closed.rebuildsFailure():
		run.Error = closed.recordedFailure(run)
	case closed.Cause != nil:
		run.Error = proto.Clone(closed.Cause).(*orkstackv1.Error)
	}
	if run.GetError() != nil && closed.Cause != nil && !sameReason(run.GetError(), closed.Cause) {
		run.Error.Cause = &orkstackv1.Error{Code: closed.Cause.GetCode(), Message: closed.Cause.GetMessage()}
	}
	run.LastFailure = lastFailure(own, run, closed.LastFailedTask)
	for _, row := range run.GetTaskRuns() {
		if !isTerminal(row.GetStatus()) {
			row.PendingReason = StoppedAtRunEnd
		}
	}
	BoundErrorCauses(run)
	message := "run ended without a lifecycle event"
	if closed.Cause.GetMessage() != "" {
		message = closed.Cause.GetMessage()
	}
	return &orkstackv1.Event{
		RunId:     runID,
		Sequence:  seq,
		Type:      terminalEventFor(closed.Status),
		Status:    closed.Status,
		Message:   message,
		Timestamp: timestamppb.New(closed.At),
	}, run
}

// rebuildsFailure reports a close whose run would have written its own
// failure at a task (runFailureFor), had its terminal event been stored: a
// run whose results the engine records, failed, at a task its history names,
// with a failure its close carries. Any other close keeps its own reason and
// names no task: a run with no task failure recorded, and one whose plan
// could not be read, are never given one.
func (c RunClose) rebuildsFailure() bool {
	return c.Plan == PlanRecorded && c.Status == orkstackv1.Status_STATUS_FAILED &&
		c.LastFailedTask != "" && c.Failure != nil && c.Cause.GetCode() == "RUN_FAILED"
}

// recordedFailure is the failure the run would have written itself
// (runFailureFor and nameTaskFailure): RUN_FAILED with the cause's text, a
// fan-out's or composed task's own sentence for one of those, and the task
// with its own code and category.
func (c RunClose) recordedFailure(run *orkstackv1.Run) *orkstackv1.Error {
	task := c.LastFailedTask
	failure := &orkstackv1.Error{Code: "RUN_FAILED", Message: c.Failure.Error(), Details: fmt.Sprintf("task %q", task)}
	row := endedRowOf(run, task)
	if row.GetEach() != nil || row.GetChild() != nil {
		if node := categoryOf(c.Failure); node.isApplication() {
			failure.Message = node.appMessage()
		}
	}
	if own := row.GetError(); own.GetCode() != "" {
		failure.TaskCode = own.GetCode()
		failure.Category = own.GetCategory()
		failure.Details = fmt.Sprintf("task %q; %s", task, own.GetCode())
	}
	return failure
}

// lastFailure is the last failure a run recorded: its own reason where it
// was already failing, else the error of the task whose failure was its last
// such event; nil when it recorded none.
func lastFailure(own *orkstackv1.Error, run *orkstackv1.Run, task string) *orkstackv1.Error {
	last := own
	if last == nil {
		last = endedRowOf(run, task).GetError()
	}
	if last == nil {
		return nil
	}
	last = proto.Clone(last).(*orkstackv1.Error)
	last.Cause = nil
	return last
}

// endedRowOf is run's row for task, nil without one.
func endedRowOf(run *orkstackv1.Run, task string) *orkstackv1.TaskRun {
	if task == "" {
		return nil
	}
	for _, row := range run.GetTaskRuns() {
		if row.GetTaskId() == task {
			return row
		}
	}
	return nil
}

// sameReason reports two errors that give the same reason.
func sameReason(a, b *orkstackv1.Error) bool {
	return a.GetCode() == b.GetCode() && a.GetMessage() == b.GetMessage()
}

// BoundErrorCauses keeps every error of run, and of its task rows, at most
// one cause deep: a cause has no cause of its own. Every reader of a run from
// storage applies it, whatever wrote the bytes.
func BoundErrorCauses(run *orkstackv1.Run) {
	bound := func(e *orkstackv1.Error) {
		if e.GetCause() != nil {
			e.Cause.Cause = nil
		}
	}
	bound(run.GetError())
	bound(run.GetLastFailure())
	for _, row := range run.GetTaskRuns() {
		bound(row.GetError())
	}
}
