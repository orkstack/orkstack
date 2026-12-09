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
	// FailedTask is the task the run failed at: the first task its history,
	// since its newest reset, announces FAILED; "" when it announced none.
	FailedTask string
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
	run.FinishedAt = timeOrNil(closed.At)
	own := last.GetError() // the run was already failing, for this reason
	switch {
	case own != nil:
	case closed.rebuildsFailure(run):
		run.Error = closed.recordedFailure(run)
	case closed.Cause != nil:
		run.Error = proto.Clone(closed.Cause).(*orkstackv1.Error)
	}
	if run.GetError() != nil && closed.Cause != nil && !sameReason(run.GetError(), closed.Cause) {
		run.Error.Cause = &orkstackv1.Error{Code: closed.Cause.GetCode(), Message: closed.Cause.GetMessage()}
	}
	run.LastFailure = lastFailure(own, run, closed.FailedTask)
	for _, row := range run.GetTaskRuns() {
		stopUnfinished(row)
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
		Timestamp: timeOrNil(closed.At),
	}, run
}

// stopUnfinished says, on row and each of its fan-out items that had not
// ended, that it stopped when the run ended.
func stopUnfinished(row *orkstackv1.TaskRun) {
	if !isTerminal(row.GetStatus()) {
		row.PendingReason = StoppedAtRunEnd
	}
	for _, item := range row.GetItems() {
		stopUnfinished(item)
	}
}

// timeOrNil is at as a timestamp, nil for the zero time: a close whose history
// event carries no time ends with none.
func timeOrNil(at time.Time) *timestamppb.Timestamp {
	if at.IsZero() {
		return nil
	}
	return timestamppb.New(at)
}

// rebuildsFailure reports a close whose run would have written its own
// failure at a task (runFailureFor), had its terminal event been stored, on
// its plain path: a run whose results the engine records, failed with a
// failure its close carries, at a task its history names that its last
// recorded state shows FAILED. The paths runFailureFor words otherwise are
// not rebuilt, and keep the close's own reason: a pinned task (a lost pin's
// sentence), a run still reading back a resumed run's results (a read-back's
// sentence), and a cancellation. So does a run with no task failure
// recorded, and one whose plan could not be read: neither is given a task.
func (c RunClose) rebuildsFailure(run *orkstackv1.Run) bool {
	if c.Plan != PlanRecorded || c.Status != orkstackv1.Status_STATUS_FAILED || c.Failure == nil ||
		c.Cause.GetCode() != "RUN_FAILED" || categoryOf(c.Failure).canceled {
		return false
	}
	row := endedRowOf(run, c.FailedTask)
	if row.GetStatus() != orkstackv1.Status_STATUS_FAILED || row.GetPin() != "" {
		return false
	}
	for _, other := range run.GetTaskRuns() {
		if other.GetReadingBack() {
			return false
		}
	}
	return true
}

// recordedFailure is the failure the run would have written itself
// (runFailureFor and nameTaskFailure): RUN_FAILED with the cause's text, a
// fan-out's or composed task's own sentence for one of those, and the task
// with its own code and category.
func (c RunClose) recordedFailure(run *orkstackv1.Run) *orkstackv1.Error {
	task := c.FailedTask
	failure := &orkstackv1.Error{Code: "RUN_FAILED", Message: ownWords(c.Failure), Details: fmt.Sprintf("task %q", task)}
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
// was already failing, else the error of the task it failed at; nil when it
// recorded none.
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
	BoundErrorCause(run.GetError())
	BoundErrorCause(run.GetLastFailure())
	for _, row := range run.GetTaskRuns() {
		boundRowCauses(row)
	}
}

// boundRowCauses bounds row's error and its fan-out items'.
func boundRowCauses(row *orkstackv1.TaskRun) {
	BoundErrorCause(row.GetError())
	for _, item := range row.GetItems() {
		boundRowCauses(item)
	}
}

// BoundErrorCause keeps e at most one cause deep.
func BoundErrorCause(e *orkstackv1.Error) {
	if e.GetCause() != nil {
		e.Cause.Cause = nil
	}
}
