package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ActivityWriteResumeEnding writes the terminal snapshot of a reset run whose
// plan cannot be run (E85 R4-1).
const ActivityWriteResumeEnding = "WriteResumeEnding"

// ResumeEndingInput is a reset run's ending: its base's last snapshot, at
// From, rewritten as this run's at To with its failure.
type ResumeEndingInput struct {
	Namespace  string    `json:"namespace"`
	RunID      string    `json:"run_id"`
	From       int64     `json:"from"`
	To         int64     `json:"to"`
	Code       string    `json:"code"`
	Message    string    `json:"message"`
	FinishedAt time.Time `json:"finished_at"`
	// Input is a Run holding only the run's own start input, encoded (proto),
	// so an empty input is told from none: the ending holds it where the
	// base's archive did not keep it, so the run never ends as one started
	// from nothing. A local activity's input is not persisted in history.
	Input []byte `json:"input,omitempty"`
}

// snapshotLocator is a snapshot store that names a snapshot's URI by its
// sequence (artifacts.BlobRunSnapshotStore).
type snapshotLocator interface {
	SnapshotURI(namespace, runID string, sequence int64) (string, error)
	CreateSnapshot(ctx context.Context, namespace, runID string, sequence int64, data []byte) (string, error)
}

// resumeEnding is how a run ends whose resume was not carried out: failed, or
// canceled by its operator.
func resumeEnding(code, message string) (orkstackv1.Status, *orkstackv1.Error) {
	if code == runCanceledCode {
		return orkstackv1.Status_STATUS_CANCELED, &orkstackv1.Error{Code: code, Message: message, Category: orkstackv1.FailureCategory_FAILURE_CATEGORY_CANCELLED}
	}
	return orkstackv1.Status_STATUS_FAILED, &orkstackv1.Error{Code: code, Message: message, Category: runLevelFailureCategory(code)}
}

// WriteResumeEnding reads the base's last snapshot at in.From and writes it
// as the run's terminal snapshot at in.To, with in's reason and its
// rows unchanged, so the run reads exactly as its base ended (R4-1). Only
// the URI crosses into history: a full snapshot can exceed the payload
// bound. A base snapshot that is gone, or does not decode, is final.
func (a *SnapshotActivities) WriteResumeEnding(ctx context.Context, in ResumeEndingInput) (string, error) {
	loc, ok := a.store.(snapshotLocator)
	if !ok {
		return "", temporal.NewNonRetryableApplicationError("this engine's snapshot store cannot name a snapshot by its sequence", ReasonResumePlanUnreadable, nil)
	}
	run, err := a.baseEnding(ctx, loc, in)
	if err != nil {
		return "", err
	}
	run.Status, run.Error = resumeEnding(in.Code, in.Message)
	run.FinishedAt = timestamppb.New(in.FinishedAt)
	if run.GetInput() == nil && len(in.Input) > 0 {
		// The input only completes the ending: one that does not decode costs
		// the ending its input, and its archive then says the input is not kept.
		own := &orkstackv1.Run{}
		if err := proto.Unmarshal(in.Input, own); err != nil {
			slog.ErrorContext(ctx, "a reset run's own input does not decode; its ending is written without it",
				"run_id", in.RunID, "error", err)
		} else {
			run.Input = own.GetInput()
		}
	}
	// Deterministic, so a retry whose first answer was lost finds its own bytes.
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(run)
	if err != nil {
		return "", fmt.Errorf("encode the ending of run %s: %w", in.RunID, err)
	}
	uri, err := loc.CreateSnapshot(ctx, in.Namespace, in.RunID, in.To, out)
	if refused := savedStateTooLarge("ending", err); refused != nil {
		return "", refused
	}
	if errors.Is(err, artifacts.ErrSnapshotExists) {
		// A retry of this same write, whose first answer was lost, finds its
		// own bytes there: that is this ending, written.
		if there, readErr := loc.SnapshotURI(in.Namespace, in.RunID, in.To); readErr == nil {
			stored, getErr := a.store.ReadSnapshot(ctx, there)
			if getErr == nil && bytes.Equal(stored, out) {
				return there, nil
			}
			if errors.Is(getErr, artifacts.ErrObjectTooLarge) {
				// Read again, it is as large: no retry changes it.
				return "", temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("the snapshot already at %d of run %s is larger than can be read back", in.To, in.RunID),
					ReasonResumePlanUnreadable, getErr)
			}
			if getErr != nil && !errors.Is(getErr, artifacts.ErrNotFound) {
				// What is there was not read: that says nothing of whether it
				// is another ending, so it is not told as one.
				return "", fmt.Errorf("read the snapshot already at %d of run %s: %w", in.To, in.RunID, getErr)
			}
		}
		return "", temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("run %s already has a snapshot at %d, so this ending is no longer its last", in.RunID, in.To), ReasonResumePlanInvalid, err)
	}
	if err != nil {
		return "", fmt.Errorf("write the ending of run %s: %w", in.RunID, err)
	}
	return uri, nil
}

// baseEnding is the run as its base ended, whose rows a reset run that
// cannot run its plan ends with: the base's last, terminal snapshot, at
// in.From; or, for a base that closed with no ending of its own and so no
// terminal snapshot (E85-14, E85-W), the newest ending archived below in.To,
// which ResumeRun archived from the base's history before it reset it.
func (a *SnapshotActivities) baseEnding(ctx context.Context, loc snapshotLocator, in ResumeEndingInput) (*orkstackv1.Run, error) {
	from, err := loc.SnapshotURI(in.Namespace, in.RunID, in.From)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("the base's last snapshot: %v", err), ReasonResumePlanUnreadable, err)
	}
	data, err := a.store.ReadSnapshot(ctx, from)
	switch {
	case err == nil:
		run := &orkstackv1.Run{}
		if err := proto.Unmarshal(data, run); err != nil {
			return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("the base's last snapshot %s does not decode: %v", from, err), ReasonResumePlanUnreadable, err)
		}
		BoundErrorCauses(run)
		if run.GetId() == in.RunID && isTerminal(run.GetStatus()) {
			return run, nil
		}
		if run.GetId() != in.RunID {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("the snapshot at %s is not run %s's", from, in.RunID), ReasonResumePlanUnreadable, nil)
		}
	case !errors.Is(err, artifacts.ErrNotFound):
		return nil, fmt.Errorf("read the base's last snapshot %s: %w", from, err)
	}
	// No terminal snapshot: the base ended with none of its own.
	return a.archivedBaseEnding(ctx, in, from)
}

// archivedBaseEnding is the newest ending of the run archived below in.To:
// the base's, set aside before the reset.
func (a *SnapshotActivities) archivedBaseEnding(ctx context.Context, in ResumeEndingInput, from string) (*orkstackv1.Run, error) {
	missing := func() error {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("the base left no terminal snapshot at %s and no archived ending", from), ReasonResumePlanUnreadable, nil)
	}
	if a.endings == nil {
		return nil, missing()
	}
	endings, err := a.endings.RunEndings(ctx, in.RunID)
	if err != nil {
		return nil, fmt.Errorf("list the archived endings of run %s: %w", in.RunID, err)
	}
	scope, found := uint64(0), false
	for _, s := range append([]uint64{0}, endings.Archived...) {
		if int64(s) < in.To && s >= scope {
			scope, found = s, true
		}
	}
	if !found {
		return nil, missing()
	}
	body, err := a.endings.LoadEnding(ctx, in.RunID, scope)
	if errors.Is(err, artifacts.ErrNotFound) {
		return nil, missing()
	}
	if err != nil {
		return nil, fmt.Errorf("read the archived ending %d of run %s: %w", scope, in.RunID, err)
	}
	run, err := UnmarshalRunLine(body)
	if err != nil || run.GetId() != in.RunID || !isTerminal(run.GetStatus()) {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("the archived ending %d of run %s is not its base's ending", scope, in.RunID), ReasonResumePlanUnreadable, err)
	}
	BoundErrorCauses(run)
	// What the archive reduced of this ending, the run ends without too: its
	// ending keeps those sentences for whoever reads it, and the archive write
	// (PublishEvent) and the reader (carrySnapshotReductions) state the ones
	// that still hold for the run and pass none on as a field. What the
	// archive says of its record is the archive's, not the run's.
	run.ArchiveLosses = slices.DeleteFunc(run.ArchiveLosses, func(loss string) bool { return !isReduction(loss) })
	return run, nil
}

// endResumeUnrunnable ends a reset run whose plan cannot be run (§30.3):
// FAILED with the failure's reason, or CANCELED by its operator, at the key's
// seq_base, with its base's rows (R4-1). When no key was read, no sequence
// above the base's events is known, so the run ends with no event rather than
// reuse one (R4-2); so it does too when the base's last snapshot cannot be
// read. Either way nothing has run again, and one that failed can be resumed.
func (s *runState) endResumeUnrunnable(ctx workflow.Context, failure error) (*orkstackv1.Run, error) {
	var f *resumeLoadFailure
	if !errors.As(failure, &f) {
		f = &resumeLoadFailure{code: ReasonResumePlanUnreadable, message: failure.Error()}
	}
	if ctx.Err() != nil {
		f = resumeCanceled(f.scope)
	}
	var final error = runLevelError(f.code, f.message)
	eventType := orkstackv1.EventType_EVENT_TYPE_RUN_FAILED
	if f.code == runCanceledCode {
		final, eventType = temporal.NewCanceledError(), orkstackv1.EventType_EVENT_TYPE_RUN_CANCELED
	}
	// A cancel, then or now, reaches neither the ending's snapshot nor its event.
	ctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	// The key's scope is the ending's sequence only when it lies above every
	// event this execution has: a scope at or below them is no seq_base of
	// this base (a stale plan, or a reason shaped like a key), and the run
	// fails with no event rather than reuse a sequence (H1 of PR4a review).
	if f.scope == 0 || int64(f.scope) <= int64(s.eventSeq) {
		workflow.GetLogger(ctx).Error("a reset run cannot read the reset that made it; it ends with no event",
			"run_id", s.runID, "code", f.code, "error", f.message)
		return nil, final
	}
	now := workflow.Now(ctx)
	var input []byte
	if s.input != nil {
		var err error
		if input, err = (proto.MarshalOptions{Deterministic: true}).Marshal(&orkstackv1.Run{Input: s.input}); err != nil {
			workflow.GetLogger(ctx).Error("a reset run cannot encode its own input for its ending; it ends without it",
				"run_id", s.runID, "error", err)
			input = nil
		}
	}
	var uri string
	err := s.getLocal(ctx, workflow.ExecuteLocalActivity(workflow.WithLocalActivityOptions(ctx, snapshotLocalActivityOptions()), ActivityWriteResumeEnding,
		ResumeEndingInput{
			Namespace: s.wf.GetNamespace(), RunID: s.runID,
			From: int64(f.scope) - 1, To: int64(f.scope),
			Code: f.code, Message: f.message, FinishedAt: now, Input: input,
		}), &uri)
	if err != nil {
		workflow.GetLogger(ctx).Error("a reset run cannot write its ending from its base's last snapshot; it ends with no event",
			"run_id", s.runID, "code", f.code, "error", err)
		return nil, final
	}
	s.eventSeq = int(f.scope) - 1
	s.status, s.runError = resumeEnding(f.code, f.message)
	s.finished = timestamppb.New(now)
	if _, err := s.emitTaskEvent(ctx, eventType, "", s.status, f.message, uri, false); err != nil {
		workflow.GetLogger(ctx).Error("emit the ending of a reset run failed", "run_id", s.runID, "error", err)
	}
	return nil, final
}
