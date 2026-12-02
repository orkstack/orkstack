package engine

import (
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
}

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
	if run.GetError() == nil && closed.Cause != nil {
		run.Error = proto.Clone(closed.Cause).(*orkstackv1.Error)
	}
	for _, row := range run.GetTaskRuns() {
		if !isTerminal(row.GetStatus()) {
			row.PendingReason = StoppedAtRunEnd
		}
	}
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
