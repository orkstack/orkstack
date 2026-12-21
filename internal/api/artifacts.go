package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

const artifactChunkSize = 64 << 10

// ListRunArtifacts exposes only references recorded in the authoritative run
// snapshot. It never accepts a URI from the caller.
func (s *Service) ListRunArtifacts(ctx context.Context, req *connect.Request[orkstackv1.ListRunArtifactsRequest]) (*connect.Response[orkstackv1.ListRunArtifactsResponse], error) {
	if req.Msg.GetRunId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("run_id is required"))
	}
	if err := checkItemRequiresTask(req.Msg.GetTaskId(), req.Msg.Item); err != nil {
		return nil, err
	}
	run, err := s.LookupRunIn(ctx, req.Msg.GetRunId(), req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	rows, stale, err := taskRowsOf(run)
	if err != nil {
		return nil, err
	}
	if err := checkArtifactTaskRows(run, rows, req.Msg.GetTaskId()); err != nil {
		return nil, err
	}
	if _, err := itemRunOf(run, req.Msg.GetTaskId(), req.Msg.Item); err != nil {
		return nil, err
	}
	items := runArtifacts(rows, run, req.Msg.GetTaskId(), req.Msg.Item)
	return connect.NewResponse(&orkstackv1.ListRunArtifactsResponse{Artifacts: items, ReadLosses: staleReadLosses(run, stale)}), nil
}

func (s *Service) ReadArtifact(ctx context.Context, req *connect.Request[orkstackv1.ReadArtifactRequest], stream *connect.ServerStream[orkstackv1.ArtifactChunk]) error {
	if req.Msg.GetRunId() == "" || req.Msg.GetTaskId() == "" || req.Msg.GetName() == "" || req.Msg.GetKind() == orkstackv1.ArtifactKind_ARTIFACT_KIND_UNSPECIFIED {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("run_id, task_id, kind and name are required"))
	}
	if s.artifactStore == nil {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("artifact store is not configured"))
	}
	run, err := s.LookupRunIn(ctx, req.Msg.GetRunId(), req.Msg.GetNamespace())
	if err != nil {
		return err
	}
	rows, stale, err := taskRowsOf(run)
	if err != nil {
		return err
	}
	// The item selector: required for a fan-out (two items may record the
	// same name), refused for any other task. Resolution is still against the
	// recorded references, never a caller URI.
	if err := checkReceived(run); err != nil {
		return err
	}
	if hasTaskIn(rows, req.Msg.GetTaskId()) || req.Msg.GetTaskId() == dsl.InputsProducer {
		if _, err := itemRunOf(run, req.Msg.GetTaskId(), req.Msg.Item); err != nil {
			return err
		}
		if req.Msg.Item == nil {
			if err := needsItem(run, req.Msg.GetTaskId(), "orkctl run artifact download …"); err != nil {
				return err
			}
		}
	}
	var selected *orkstackv1.RunArtifact
	for _, item := range runArtifacts(rows, run, req.Msg.GetTaskId(), req.Msg.Item) {
		if item.GetKind() == req.Msg.GetKind() && item.GetArtifact().GetName() == req.Msg.GetName() {
			selected = item
			break
		}
	}
	if selected == nil {
		if stale {
			return errTaskRowsUnreadable(run)
		}
		return connect.NewError(connect.CodeNotFound, fmt.Errorf("artifact %q of kind %s is not recorded for task %q in run %q", req.Msg.GetName(), req.Msg.GetKind(), req.Msg.GetTaskId(), run.GetId()))
	}
	reader, err := s.artifactStore.Get(ctx, selected.GetArtifact().GetUri())
	if err != nil {
		code := connect.CodeUnavailable
		if errors.Is(err, artifacts.ErrNotFound) {
			if s.reclaimedByGC(ctx, selected.GetArtifact().GetUri()) {
				return artifactReclaimed(fmt.Sprintf("recorded artifact %q", selected.GetArtifact().GetName()))
			}
			code = connect.CodeNotFound
		}
		return connect.NewError(code, fmt.Errorf("read recorded artifact %q: %w", selected.GetArtifact().GetName(), err))
	}
	defer reader.Close()
	hash := sha256.New()
	var total int64
	buf := make([]byte, artifactChunkSize)
	first := true
	for {
		n, readErr := reader.Read(buf)
		if n > 0 {
			data := append([]byte(nil), buf[:n]...)
			_, _ = hash.Write(data)
			total += int64(n)
			chunk := &orkstackv1.ArtifactChunk{Data: data}
			if first {
				chunk.Artifact = selected.GetArtifact()
				first = false
			}
			if err := stream.Send(chunk); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("read recorded artifact %q: %w", selected.GetArtifact().GetName(), readErr))
		}
	}
	if total != selected.GetArtifact().GetSizeBytes() || (selected.GetArtifact().GetSha256() != "" && !strings.EqualFold(hex.EncodeToString(hash.Sum(nil)), strings.TrimPrefix(selected.GetArtifact().GetSha256(), "sha256:"))) {
		return connect.NewError(connect.CodeDataLoss, fmt.Errorf("recorded artifact %q failed integrity verification", selected.GetArtifact().GetName()))
	}
	return stream.Send(&orkstackv1.ArtifactChunk{Last: true, Artifact: func() *orkstackv1.ArtifactRef {
		if first {
			return selected.GetArtifact()
		}
		return nil
	}()})
}

// checkArtifactTask refuses an artifact read scoped to a task run does not
// hold. The reserved task _inputs is one exactly when run received artifacts
// (docs/DSL.md, "Passing artifacts to a child run"); "" is every task.
func checkArtifactTask(run *orkstackv1.Run, id string) error {
	rows, _, err := taskRowsOf(run)
	if err != nil {
		return err
	}
	return checkArtifactTaskRows(run, rows, id)
}

// checkArtifactTaskRows is checkArtifactTask over rows already read through
// the accessor: a run whose rows could not be read has already refused.
func checkArtifactTaskRows(run *orkstackv1.Run, rows []*orkstackv1.TaskRun, id string) error {
	if err := checkReceived(run); err != nil {
		return err
	}
	switch {
	case id == "" || hasTaskIn(rows, id):
		return nil
	case id == dsl.InputsProducer && len(run.GetInputArtifacts()) > 0:
		return nil
	case id == dsl.InputsProducer:
		return connect.NewError(connect.CodeNotFound, fmt.Errorf("run %q received no artifacts", run.GetId()))
	}
	return connect.NewError(connect.CodeNotFound, fmt.Errorf("task %q not found in run %q", id, run.GetId()))
}

// checkReceived refuses a record that names a received artifact and holds no
// reference to it: the engine always records one, so the record is damaged.
func checkReceived(run *orkstackv1.Run) error {
	for _, received := range run.GetInputArtifacts() {
		if received.GetArtifact() == nil {
			return connect.NewError(connect.CodeDataLoss, fmt.Errorf(
				"run %q records artifact input %q with no reference to its object", run.GetId(), received.GetName()))
		}
	}
	return nil
}

// runArtifacts lists the references recorded in run for taskID (every task
// when empty). A fan-out's own row records none: its items do, and each item's
// references are listed in index order carrying their item and the item's own
// attempt. item narrows a fan-out to one item.
func runArtifacts(rows []*orkstackv1.TaskRun, run *orkstackv1.Run, taskID string, item *int32) []*orkstackv1.RunArtifact {
	var result []*orkstackv1.RunArtifact
	for _, task := range rows {
		if taskID != "" && task.GetTaskId() != taskID {
			continue
		}
		if task.GetEach() != nil {
			for _, row := range task.GetItems() {
				if item != nil && row.GetItem() != *item {
					continue
				}
				result = append(result, rowArtifacts(row)...)
			}
			continue
		}
		result = append(result, rowArtifacts(task)...)
	}
	// What a child run received, under the reserved producer _inputs: no
	// task row holds them, the run does (docs/DSL.md, "Passing artifacts to
	// a child run"). Listed and read like any task's outputs.
	if (taskID == "" || taskID == dsl.InputsProducer) && item == nil {
		for _, received := range run.GetInputArtifacts() {
			if received.GetArtifact() == nil {
				continue // a damaged record; checkReceived refuses it where it is the answer
			}
			ref := proto.Clone(received.GetArtifact()).(*orkstackv1.ArtifactRef)
			ref.Name = received.GetName()
			result = append(result, &orkstackv1.RunArtifact{TaskId: dsl.InputsProducer,
				Kind: orkstackv1.ArtifactKind_ARTIFACT_KIND_OUTPUT, Artifact: ref})
		}
	}
	return result
}

// rowArtifacts is one task's — or one item's — recorded references.
func rowArtifacts(task *orkstackv1.TaskRun) []*orkstackv1.RunArtifact {
	var result []*orkstackv1.RunArtifact
	{
		for _, ref := range task.GetArtifacts() {
			result = append(result, &orkstackv1.RunArtifact{TaskId: task.GetTaskId(), Kind: orkstackv1.ArtifactKind_ARTIFACT_KIND_OUTPUT, Artifact: ref, Attempt: task.GetAttempt()})
		}
		if ref := task.GetValuesRef(); ref != nil {
			result = append(result, &orkstackv1.RunArtifact{TaskId: task.GetTaskId(), Kind: orkstackv1.ArtifactKind_ARTIFACT_KIND_VALUES, Artifact: ref, Attempt: task.GetAttempt()})
		}
		for _, ref := range task.GetSystemArtifacts() {
			kind := orkstackv1.ArtifactKind_ARTIFACT_KIND_UNSPECIFIED
			switch ref.GetName() {
			case "stdout.log":
				kind = orkstackv1.ArtifactKind_ARTIFACT_KIND_STDOUT
			case "stderr.log":
				kind = orkstackv1.ArtifactKind_ARTIFACT_KIND_STDERR
			}
			if kind != orkstackv1.ArtifactKind_ARTIFACT_KIND_UNSPECIFIED {
				result = append(result, &orkstackv1.RunArtifact{TaskId: task.GetTaskId(), Kind: kind, Artifact: ref, Attempt: task.GetAttempt()})
			}
		}
	}
	if task.Item != nil {
		for _, artifact := range result {
			index := task.GetItem()
			artifact.Item = &index
		}
	}
	return result
}
