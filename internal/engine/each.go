package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// Fan-out (docs/DSL.md "Fan-out"): a task that declares `each:` is ONE node of
// the DAG that runs as one item per element of an array. The interpreter
// counts the array once — from the run input, or through a local activity
// whose result is recorded as a marker — and dispatches every item as its own
// ExecuteTask activity, on the node's pool, with its own idempotency key,
// commit key, retry budget and timeout. Nothing here is a scheduler: items are
// ordinary activities in the interpreter's own in-flight set, and the only
// per-item state is the interpreter's, rebuilt from history on replay.

const (
	// Codes recorded on a fan-out's own TaskRun.error.
	EachOverMissingCode     = "EACH_OVER_MISSING"     // ContractViolation, not retryable
	EachOverNotArrayCode    = "EACH_OVER_NOT_ARRAY"   // ContractViolation, not retryable
	EachTooManyItemsCode    = "EACH_TOO_MANY_ITEMS"   // ContractViolation, not retryable
	EachExpansionFailedCode = "EACH_EXPANSION_FAILED" // InfrastructureError
	InvalidEachCode         = "INVALID_EACH"          // a hand-built definition the DSL refuses

	// ActivityCountEachItems is the local activity that counts a task
	// source's array. Internal: no user-facing surface names it.
	ActivityCountEachItems = "CountEachItems"

	eachItemInputBudget    = 16 << 20
	eachItemArtifactBudget = 16384
	// eachDispatchBytes bounds the item inputs one workflow task may
	// schedule: batch = max(1, eachDispatchBytes / item input bound).
	eachDispatchBytes = 2 << 20
	// eachDispatchYield is the timer that ends a dispatch batch's workflow
	// task when more items are due. A Temporal timer, not a scheduler.
	eachDispatchYield = time.Millisecond
	// eachSnapshotsPerFanOut bounds how many item events of one fan-out write
	// a fresh snapshot.
	eachSnapshotsPerFanOut = 20
	// The count activity's budget mirrors the snapshot write's: 10s per
	// attempt, 3 attempts, 60s end to end.
	eachCountAttemptTimeout = 10 * time.Second
	eachCountTimeout        = 60 * time.Second
)

// eachDispatchDescending is a TEST-ONLY switch, the precedent of
// awaitDeadlineAfterEmit: TestEachHistory_CatchesAReorderedDispatch flips it
// to prove the fan-out fixture can see a reordered dispatch. Never set in
// production code.
var eachDispatchDescending = false

// eachState is one fan-out's life in this run. Every field is a pure function
// of the workflow input and recorded history, like pinState.
type eachState struct {
	spec     *orkstackv1.EachSpec
	expanded bool
	count    int32 // set at expansion
	next     int32 // lowest index not yet dispatched
	inFlight int32
	settled  int32 // items in a terminal status
	limit    int32 // max_parallel, or count when 0; never above count
	stride   int32 // max(1, ceil(count / eachSnapshotsPerFanOut))
	// again is the items an interruption put back that are due to run
	// again, in the order they became due; dispatchItems takes them before
	// the next new index. Rebuilt from the rows at a restore.
	again []int32
	// indexing is set while a fan-out over an artifact's lines has its
	// line index in flight (each_lines.go), under the node's own id; lines
	// is that expansion once collected, which every item carries and the
	// saved state holds (TaskEach.lines).
	indexing bool
	lines    *orkstackv1.EachLines
}

// itemFlightKey is an item's key in the loop's in-flight map. A task id is a
// slug (^[a-z][a-z0-9-]*$), so it can never contain "#" and no item key can
// equal a task key.
func itemFlightKey(id string, index int32) string {
	return id + "#" + strconv.Itoa(int(index))
}

// eachBounds are the two per-item bounds, derived from the Orkflow's
// declared item total S and the run's pinned floor alone, so they are known
// at apply and fixed by the definition and the plan on replay. A run with no
// fan-out computes neither.
//
//   - inputLimit = min(values_max_bytes, MaxActivityInputBytes,
//     max(eachItemInputBudget/S, floor));
//   - artifactMax = min(artifact_max_count, eachItemArtifactBudget/S), which
//     keeps the AGGREGATE budget of eachItemArtifactBudget workload artifacts
//     per run, so a saved state's artifact rows stay bounded.
//
// floor is the plan's ContinuationBudget.ItemInputFloorBytes: 0 for every
// plan built before it, and for a run without continuation. It is inert for
// S ≤ eachItemInputBudget/floor (1,024 at the 16 KiB default), so every
// recorded history computes the bounds it computed then.
func eachBounds(wf *orkstackv1.Orkflow, limits WorkspaceLimits, floor int64) (share int32, inputLimit int64, artifactMax int32) {
	share = dsl.EachItemsDeclared(wf)
	if share <= 0 {
		return 0, 0, 0
	}
	proto := limits.Proto()
	inputLimit = proto.GetValuesMaxBytes()
	if inputLimit <= 0 || inputLimit > task.MaxActivityInputBytes {
		inputLimit = task.MaxActivityInputBytes
	}
	if shared := max(int64(eachItemInputBudget)/int64(share), floor); shared < inputLimit {
		inputLimit = shared
	}
	artifactMax = proto.GetArtifactMaxCount()
	if shared := int32(eachItemArtifactBudget / int(share)); shared < artifactMax {
		artifactMax = shared
	}
	return share, inputLimit, artifactMax
}

// EachItemBounds exposes eachBounds to internal/api, which checks a fan-out's
// own share of every item's input at apply. floor is the floor a run of this
// deployment would pin: DefaultItemInputFloorBytes with continuation on, 0
// with it off.
func EachItemBounds(wf *orkstackv1.Orkflow, limits WorkspaceLimits, floor int64) (inputLimit int64, artifactMax int32) {
	_, inputLimit, artifactMax = eachBounds(wf, limits, floor)
	return inputLimit, artifactMax
}

// EachError is a failed expansion, as data.
type EachError struct{ Code, Message string }

func (e *EachError) Error() string { return e.Code + ": " + e.Message }

// EachArrayLength walks root by path and returns the length of the array it
// reaches, or an *EachError whose Code is EACH_OVER_MISSING (a key is absent,
// or a value on the way is not an object — the error names the key and what
// it found) or EACH_OVER_NOT_ARRAY (the value reached is null, an object, a
// string, a number or a boolean — named). root is decoded JSON: map[string]any
// / []any / stablejson.Number / string / bool / nil (a structpb AsMap value is the
// same shapes with float64 numbers, which the count ignores). Never mutates
// root. Pure: shared by the workflow, the local activity and Simulate, so the
// three cannot disagree.
func EachArrayLength(root any, path []string, over string) (int32, *EachError) {
	cur := root
	walked := ""
	for _, key := range path {
		obj, ok := cur.(map[string]any)
		if !ok {
			where := "the value"
			if walked != "" {
				where = strconv.Quote(walked)
			}
			return 0, &EachError{Code: EachOverMissingCode, Message: fmt.Sprintf(
				"each.over %s: %s is %s, not an object, so it has no key %q", over, where, jsonKind(cur), key)}
		}
		next, present := obj[key]
		if !present {
			return 0, &EachError{Code: EachOverMissingCode, Message: fmt.Sprintf(
				"each.over %s: key %q is absent (found keys: %s)", over, key, keysOf(obj))}
		}
		if walked == "" {
			walked = key
		} else {
			walked += "." + key
		}
		cur = next
	}
	list, ok := cur.([]any)
	if !ok {
		return 0, &EachError{Code: EachOverNotArrayCode, Message: fmt.Sprintf(
			"each.over %s resolved to %s, not an array", over, jsonKind(cur))}
	}
	if len(list) > 1<<31-1 {
		return 0, &EachError{Code: EachTooManyItemsCode, Message: fmt.Sprintf(
			"each.over %s resolved to %d items", over, len(list))}
	}
	return int32(len(list)), nil
}

// jsonKind names a decoded JSON value's kind for a refusal sentence.
func jsonKind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case map[string]any:
		return "an object"
	case []any:
		return "an array"
	case string:
		return "a string"
	case bool:
		return "a boolean"
	case stablejson.Number, float64, float32, int, int32, int64:
		return "a number"
	default:
		return fmt.Sprintf("a %T", v)
	}
}

func keysOf(obj map[string]any) string {
	if len(obj) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, strconv.Quote(k))
	}
	sort.Strings(keys)
	if len(keys) > 10 {
		keys = append(keys[:10], "…")
	}
	return strings.Join(keys, ", ")
}

// eachCountOfInput counts an input source's array from the defaulted run
// input. Shared by the interpreter and Simulate, so the two say one sentence.
func eachCountOfInput(inputs map[string]any, spec *orkstackv1.EachSpec) (int32, *EachError) {
	source := spec.GetSource()
	root, present := inputs[source.GetInput()]
	if !present {
		return 0, &EachError{Code: EachOverMissingCode, Message: fmt.Sprintf(
			"each.over %s: the run input has no %q", spec.GetOver(), source.GetInput())}
	}
	return EachArrayLength(root, source.GetPath(), spec.GetOver())
}

// eachTooMany is the EACH_TOO_MANY_ITEMS refusal, or nil within the bound.
func eachTooMany(count int32, spec *orkstackv1.EachSpec, taskIndex int) *EachError {
	if count <= spec.GetMaxItems() {
		return nil
	}
	return &EachError{Code: EachTooManyItemsCode, Message: fmt.Sprintf(
		"each.over resolved to %d items, over max_items %d declared at tasks[%d].each.max_items",
		count, spec.GetMaxItems(), taskIndex)}
}

// eachErrorCategory is the failure category of an expansion code.
func eachErrorCategory(code string) (string, orkstackv1.FailureCategory) {
	if code == EachExpansionFailedCode {
		return task.CategoryInfrastructureError, orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR
	}
	return task.CategoryContractViolation, orkstackv1.FailureCategory_FAILURE_CATEGORY_CONTRACT_VIOLATION
}

// ---------------------------------------------------------------- the count

// EachValuesReader is the one method of artifacts.Store the count needs.
type EachValuesReader interface {
	Get(ctx context.Context, uri string) (io.ReadCloser, error)
}

// EachActivities owns the local activity that counts a task source's array.
type EachActivities struct{ store EachValuesReader }

// NewEachActivities builds the count activity over the store the run's
// values.json objects live in.
func NewEachActivities(store EachValuesReader) *EachActivities {
	return &EachActivities{store: store}
}

// eachActivityError is a non-retryable expansion refusal with the reason-code
// detail recordFailure's reading already understands.
func eachActivityError(code, message string) error {
	categoryName, category := eachErrorCategory(code)
	return temporal.NewNonRetryableApplicationError(message, categoryName, nil,
		&orkstackv1.ActivityFailureDetail{ReasonCode: code, Category: category})
}

// CountEachItems reads the committed values.json at ref.uri, at most
// maxBytes+1 bytes; refuses bytes whose sha256 is not ref.sha256
// (non-retryable EACH_EXPANSION_FAILED: the store contradicts the commit, and
// no retry makes it agree); decodes with stablejson.UseNumber; and returns
// EachArrayLength(value, path, over). A read error is returned as-is and is
// retried by the local activity's policy.
func (a *EachActivities) CountEachItems(
	ctx context.Context,
	ref *orkstackv1.ArtifactRef,
	path []string,
	over string,
	maxBytes int64,
) (int32, error) {
	if a == nil || a.store == nil {
		return 0, eachActivityError(EachExpansionFailedCode,
			fmt.Sprintf("each.over %s: this engine has no artifact store to read the array from", over))
	}
	if maxBytes <= 0 {
		maxBytes = DefaultValuesMaxBytes
	}
	reader, err := a.store.Get(ctx, ref.GetUri())
	if err != nil {
		return 0, fmt.Errorf("each.over %s: read the committed values.json at %s: %w", over, ref.GetUri(), err)
	}
	defer func() { _ = reader.Close() }()
	raw, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return 0, fmt.Errorf("each.over %s: read the committed values.json at %s: %w", over, ref.GetUri(), err)
	}
	if int64(len(raw)) > maxBytes {
		return 0, eachActivityError(EachExpansionFailedCode, fmt.Sprintf(
			"each.over %s: the committed values.json at %s is over the %d-byte values limit",
			over, ref.GetUri(), maxBytes))
	}
	sum := sha256.Sum256(raw)
	if want := ref.GetSha256(); want != "" && hex.EncodeToString(sum[:]) != want {
		return 0, eachActivityError(EachExpansionFailedCode, fmt.Sprintf(
			"each.over %s: the values.json at %s hashes to %s but its commit records %s",
			over, ref.GetUri(), hex.EncodeToString(sum[:]), want))
	}
	var value any
	if err := json.Unmarshal(raw, &value, stablejson.UseNumber); err != nil {
		return 0, eachActivityError(EachOverNotArrayCode, fmt.Sprintf(
			"each.over %s: the committed values.json is not JSON: %s", over, stablejson.Explain(err)))
	}
	n, eerr := EachArrayLength(value, path, over)
	if eerr != nil {
		return 0, eachActivityError(eerr.Code, eerr.Message)
	}
	return n, nil
}

// ---------------------------------------------------------------- expansion

// expandEach counts a ready fan-out's array once and creates its items. It is
// called from the main loop for a task classify decided to run. The returned
// error is always a non-retryable ApplicationError carrying the node's own
// sentence, so Run.error.message is the node's however the array was counted.
func (s *runState) expandEach(ctx, runCtx workflow.Context, id string, inFlight map[string]workflow.Future) error {
	t := s.tasks[id]
	e := s.eaches[id]
	spec := e.spec
	source := spec.GetSource()

	// Refusals a hand-built definition could reach; the DSL refuses both.
	if t.GetPin() != "" || source == nil {
		why := "it names a pin"
		if source == nil {
			why = "its each.source is unset"
		}
		return s.failExpansion(ctx, id, InvalidEachCode, fmt.Sprintf(
			"task %q is a fan-out the DSL refuses: %s (docs/DSL.md rules 19 and 23)", id, why))
	}
	// A fan-out over an artifact's lines is counted by an index activity on
	// an Orker of its pool; it expands when that is collected. Only a
	// definition declaring over_artifact reaches here, so no recorded
	// history does.
	if source.GetArtifact() != nil {
		return s.startEachLines(ctx, runCtx, id, inFlight)
	}

	var count int32
	if source.GetInput() != "" {
		// The input is a workflow argument: no IO, no command.
		n, eerr := eachCountOfInput(s.inputs, spec)
		if eerr != nil {
			return s.failExpansion(ctx, id, eerr.Code, eerr.Message)
		}
		count = n
	} else {
		// A fan-out joined with none_failed may be reached with its task
		// source skipped — the author's wiring, not the store's fault, so a
		// ContractViolation naming it rather than EACH_EXPANSION_FAILED.
		// Without a join every ancestor of a fan-out that runs succeeded, so
		// this is unreachable for every earlier definition and history.
		if srcID := source.GetTaskId(); s.taskRuns[srcID] != nil &&
			s.taskRuns[srcID].GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			return s.failExpansion(ctx, id, EachOverMissingCode, eachOverMissingMessage(
				spec.GetOver(), srcID, statusWord(s.taskRuns[srcID].GetStatus())))
		}
		ref := s.results[source.GetTaskId()].GetValuesRef()
		if s.plan.CommitRoot == "" || ref == nil {
			return s.failExpansion(ctx, id, EachExpansionFailedCode, fmt.Sprintf(
				"each.over %s: the values of task %q are not addressable in this run", spec.GetOver(), source.GetTaskId()))
		}
		localCtx := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
			StartToCloseTimeout:    eachCountAttemptTimeout,
			ScheduleToCloseTimeout: eachCountTimeout,
			RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 3},
		})
		// Recorded as a marker: a replay reads it and never calls the activity,
		// so the array cannot change between replays.
		if err := s.getLocal(localCtx, workflow.ExecuteLocalActivity(localCtx, ActivityCountEachItems,
			ref, source.GetPath(), spec.GetOver(), s.plan.Limits.Proto().GetValuesMaxBytes(),
		), &count); err != nil {
			failure := categoryOf(err)
			if reason := failure.reasonCode(); reason != "" {
				return s.failExpansion(ctx, id, reason, failure.appMessage())
			}
			return s.failExpansion(ctx, id, EachExpansionFailedCode, fmt.Sprintf(
				"each.over %s: the array could not be counted: %v", spec.GetOver(), err))
		}
	}

	return s.expandCounted(ctx, runCtx, id, count, inFlight)
}

// expandCounted expands fan-out id into count items once they are counted:
// by expandEach for an array, by collectEachLines for an artifact's lines.
func (s *runState) expandCounted(ctx, runCtx workflow.Context, id string, count int32, inFlight map[string]workflow.Future) error {
	t := s.tasks[id]
	e := s.eaches[id]
	spec := e.spec
	if eerr := eachTooMany(count, spec, s.taskIndex(id)); eerr != nil {
		return s.failExpansion(ctx, id, eerr.Code, eerr.Message)
	}
	if message, ok := s.resumedCount(id, count); !ok {
		return s.failExpansion(ctx, id, ResumeFanOutChangedCode, message)
	}

	// Routed before anything about the node changes: a pool this run's plan
	// has no route for fails the node with the routing reason (INVALID_POOL
	// or RESERVED_QUEUE) and no item, exactly as a refused count does, so
	// the node can never read expanded with items it does not have. A
	// zero-item fan-out dispatches nothing and needs no route.
	if count > 0 {
		if _, err := s.queueForTask(t); err != nil {
			code, message := ReasonInvalidPool, ownWords(err)
			if failure := categoryOf(err); failure.isApplication() {
				code, message = failure.appType(), failure.appMessage()
			}
			return s.failExpansion(ctx, id, code, message)
		}
	}

	taskRun := s.taskRuns[id]
	now := timestamppb.New(workflow.Now(ctx))
	resumed := s.keptItems(id)
	e.expanded = true
	e.count = count
	taskRun.Each = &orkstackv1.TaskEach{Expanded: true, Count: count, Lines: e.lines}
	if e.lines == nil {
		// A lines fan-out was charged when its index was scheduled.
		s.chargeFanOutExpand()
	}

	if count == 0 {
		taskRun.Status = orkstackv1.Status_STATUS_SUCCEEDED
		taskRun.FinishedAt = now
		return s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED, id,
			orkstackv1.Status_STATUS_SUCCEEDED, "fan-out over 0 items: nothing to run")
	}

	pool := s.poolForTask(t)
	e.limit, e.stride = eachPacing(spec, count)
	taskRun.Status = orkstackv1.Status_STATUS_RUNNING
	if e.lines == nil {
		taskRun.ScheduledAt = now // a lines fan-out's is its index's
	}
	taskRun.Pool = pool
	kept := int32(0)
	if resumed {
		kept = s.resumeItems(id)
	} else {
		taskRun.Items = make([]*orkstackv1.TaskRun, count)
		for i := int32(0); i < count; i++ {
			taskRun.Items[i] = &orkstackv1.TaskRun{
				TaskId: id,
				Item:   proto.Int32(i),
				Status: orkstackv1.Status_STATUS_PENDING,
				// A fan-out a resume runs again whole: each item runs under
				// its scope. Both are unset in every other run.
				ResultEpoch:       taskRun.GetResultEpoch(),
				ResumeDisposition: taskRun.GetResumeDisposition(),
			}
		}
	}
	scheduled := fmt.Sprintf("fan-out of %d items scheduled on pool %s", count, pool)
	if kept > 0 {
		scheduled += fmt.Sprintf(", %d of them kept", kept)
	}
	if e.limit < count {
		scheduled += fmt.Sprintf(", at most %d at a time", e.limit)
	}
	if e.lines != nil {
		// TASK_SCHEDULED said the lines were being indexed; this says what
		// they made.
		started := fmt.Sprintf("fan-out of %d items: dispatching to orkers", count)
		if k := spec.GetBatch(); k >= 2 {
			started = fmt.Sprintf("fan-out of %d items of %d lines: dispatching to orkers", count, k)
		}
		if err := s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_STARTED, id,
			orkstackv1.Status_STATUS_RUNNING, started); err != nil {
			return err
		}
		return s.dispatchExpanded(ctx, runCtx, id, inFlight)
	}
	// As in schedule: nothing changes between these two events, so on the lean
	// event path TASK_STARTED reuses TASK_SCHEDULED's snapshot.
	// The version is asked before TASK_SCHEDULED, so its marker precedes the
	// pair it decides.
	s.leanEvents(ctx)
	scheduledURI, err := s.emitWithSnapshot(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_SCHEDULED, id,
		orkstackv1.Status_STATUS_RUNNING, scheduled, "")
	if err != nil {
		return err
	}
	reuse := s.startedSnapshotURI(ctx, scheduledURI)
	if _, err := s.emitWithSnapshot(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_STARTED, id,
		orkstackv1.Status_STATUS_RUNNING, fmt.Sprintf("dispatching %d items to orkers", count-kept), reuse); err != nil {
		return err
	}
	return s.dispatchExpanded(ctx, runCtx, id, inFlight)
}

// dispatchExpanded starts an expanded fan-out's items. One a resume keeps
// every item of, though its own unit runs again, has none to start.
func (s *runState) dispatchExpanded(ctx, runCtx workflow.Context, id string, inFlight map[string]workflow.Future) error {
	if e := s.eaches[id]; e.settled < e.count {
		return s.dispatchItems(ctx, runCtx, id, inFlight)
	}
	node := s.taskRuns[id]
	node.Status = orkstackv1.Status_STATUS_SUCCEEDED
	node.FinishedAt = timestamppb.New(workflow.Now(ctx))
	return s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED, id,
		orkstackv1.Status_STATUS_SUCCEEDED, fmt.Sprintf("all %d items succeeded", s.eaches[id].count))
}

// taskIndex is id's position in the definition, for a rule-anchored sentence.
func (s *runState) taskIndex(id string) int {
	for i, candidate := range s.order {
		if candidate == id {
			return i
		}
	}
	return -1
}

// eachOverMissingMessage is the sentence for a fan-out whose task source did
// not succeed. Shared by expandEach and Simulate.
func eachOverMissingMessage(over, source, status string) string {
	return fmt.Sprintf("each.over %s: task %q is %s, so its values do not exist — a fan-out joined "+
		"with none_failed reads its array from an input or from a task that always runs", over, source, status)
}

// failExpansion records a fan-out that could not be expanded: the node FAILED
// with code and message, no item created, TASK_FAILED emitted, and the
// non-retryable error the loop hands to fail().
func (s *runState) failExpansion(ctx workflow.Context, id, code, message string) error {
	categoryName, category := eachErrorCategory(code)
	taskRun := s.taskRuns[id]
	taskRun.Status = orkstackv1.Status_STATUS_FAILED
	taskRun.FinishedAt = timestamppb.New(workflow.Now(ctx))
	taskRun.Error = &orkstackv1.Error{
		Code:     code,
		Message:  message,
		Details:  fmt.Sprintf("task %q", id),
		Category: category,
	}
	if err := s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_FAILED, id,
		orkstackv1.Status_STATUS_FAILED, message); err != nil {
		workflow.GetLogger(ctx).Error("emit fan-out expansion failure failed",
			"run_id", s.runID, "task_id", id, "error", err)
	}
	return temporal.NewNonRetryableApplicationError(message, categoryName, nil)
}

// ---------------------------------------------------------------- dispatch

// dispatchItems schedules items in ascending index order while a slot is free
// and an item is due, at most batch per workflow task; a yield timer ends the
// workflow task between batches, so no completion carries more than
// eachDispatchBytes of item inputs.
func (s *runState) dispatchItems(ctx, runCtx workflow.Context, id string, inFlight map[string]workflow.Future) error {
	e := s.eaches[id]
	batch := int64(eachDispatchBytes) / s.itemInputLimit
	if batch < 1 {
		batch = 1
	}
	var sent int64
	for e.inFlight < e.limit && (len(e.again) > 0 || e.next < e.count) {
		if sent == batch {
			if err := workflow.Sleep(runCtx, eachDispatchYield); err != nil {
				return err
			}
			sent = 0
		}
		// The history guard, check point 3: before e.next moves, so an item
		// the guard stops is never dispatched and never marked FAILED; the
		// run, not the fan-out, owns the reason (fail).
		if err := s.historyExhaustedBefore(ctx, inFlight, s.nextItemBytes()); err != nil {
			return err
		}
		// A quiesce or the in-flight cap holds the item: e.next is unchanged,
		// and the fan-out is resumed from the main loop's top
		// (resumeHeldFanOuts).
		s.updateContinuation(ctx, inFlight)
		if s.holdDispatch(ctx, id, inFlight) {
			s.heldFanOuts = true
			break
		}
		var index int32
		if len(e.again) > 0 {
			// An item an interruption put back runs again before the next
			// new one, in the order it became due.
			index = e.again[0]
			e.again = e.again[1:]
		} else {
			index = e.next
			if eachDispatchDescending {
				index = e.count - 1 - e.next
			}
			e.next++
		}
		future, err := s.scheduleItem(runCtx, id, index)
		if err != nil {
			e.settled++
			if stop, ferr := s.itemRefused(ctx, id, index, err); stop {
				return ferr
			}
			sent++ // a refusal emits an event: it counts toward the batch's yield
			continue
		}
		inFlight[itemFlightKey(id, index)] = future
		e.inFlight++
		sent++
	}
	return nil
}

// itemRefused records an item the engine refused before scheduling it
// (INPUT_TOO_LARGE), then ends it as a failed item does: a fail_fast fan-out
// fails, and a continue one goes on unless it is past its bound or this was
// its last item. stop says whether the dispatch loop ends, with err.
func (s *runState) itemRefused(ctx workflow.Context, id string, index int32, cause error) (stop bool, err error) {
	item := s.taskRuns[id].Items[index]
	item.Status = orkstackv1.Status_STATUS_FAILED
	item.FinishedAt = timestamppb.New(workflow.Now(ctx))
	code := InvalidEachCode
	if failure := categoryOf(cause); failure.isApplication() {
		code = failure.appType()
		if code == task.CategoryContractViolation {
			code = task.ReasonInputTooLarge
		}
	}
	item.Error = &orkstackv1.Error{
		Code:      code,
		Message:   ownWords(cause),
		Details:   fmt.Sprintf("task %q item %d", id, index),
		Category:  orkstackv1.FailureCategory_FAILURE_CATEGORY_CONTRACT_VIOLATION,
		Retryable: false,
	}
	if err := s.emitItem(ctx, id, index, item.Status, fmt.Sprintf("item %d failed: %s", index, ownWords(cause)), true); err != nil {
		workflow.GetLogger(ctx).Error("emit item failure failed", "run_id", s.runID, "task_id", id, "error", err)
	}
	return s.itemFailedForGood(ctx, id, index)
}

// itemFailedForGood is what an item failing for good does to its fan-out.
// fail_fast: the node fails with it. continue: the node fails fast once more
// items have failed than max_failed_items allows, fails once its last item
// has ended, and otherwise goes on (stop false).
func (s *runState) itemFailedForGood(ctx workflow.Context, id string, index int32) (stop bool, err error) {
	e := s.eaches[id]
	if !dsl.EachContinues(e.spec) {
		return true, s.failNodeOnItem(ctx, id, index)
	}
	if limit := e.spec.GetMaxFailedItems(); limit > 0 && s.itemsFailed(id) > limit {
		return true, s.failContinued(ctx, id, fmt.Sprintf("more than max_failed_items %d: ", limit))
	}
	if e.settled == e.count {
		return true, s.failContinued(ctx, id, "")
	}
	return false, nil
}

// itemsFailed counts a fan-out's items that failed for good.
func (s *runState) itemsFailed(id string) int32 {
	var n int32
	for _, item := range s.taskRuns[id].GetItems() {
		if item.GetStatus() == orkstackv1.Status_STATUS_FAILED {
			n++
		}
	}
	return n
}

// failContinued fails a continue fan-out with its lowest-index failed item's
// reason, its message counting the failures behind prefix:
// "3 of 500 items failed; item 7: …".
func (s *runState) failContinued(ctx workflow.Context, id, prefix string) error {
	e := s.eaches[id]
	for _, item := range s.taskRuns[id].GetItems() {
		if item.GetStatus() != orkstackv1.Status_STATUS_FAILED {
			continue
		}
		index := item.GetItem()
		return s.failNodeWith(ctx, id, index, fmt.Sprintf("%s%d of %d items failed; item %d: %s",
			prefix, s.itemsFailed(id), e.count, index, item.GetError().GetMessage()))
	}
	// Every caller has seen an item fail; a fan-out without one is a bug.
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(
		"fan-out %q was failed for its items with none failed", id), InvalidEachCode, nil)
}

// scheduleItem is schedule for one item, with exactly these differences: the item's idempotency key and commit URI, the per-item artifact
// limit, and EachContext. No event is emitted at dispatch.
func (s *runState) scheduleItem(runCtx workflow.Context, id string, index int32) (workflow.Future, error) {
	t := s.tasks[id]
	e := s.eaches[id]
	item := s.taskRuns[id].Items[index]
	queue, err := s.queueForTask(t)
	if err != nil {
		return nil, err
	}
	pool := s.poolForTask(t)
	item.Status = orkstackv1.Status_STATUS_RUNNING
	item.ScheduledAt = timestamppb.New(workflow.Now(runCtx))
	item.Pool = pool

	commitURI, key, err := s.commitFor(t, index, item.GetResultEpoch())
	if err != nil {
		return nil, err
	}
	input := s.executeTaskInput(t, id, int(index), pool, nil)
	devices, err := s.deviceRefs(pool, t)
	if err != nil {
		return nil, err
	}
	input.Devices = devices
	input.IdempotencyKey = key
	input.CommitUri = commitURI
	s.nameScope(input, item.GetResultEpoch())
	input.Limits.ArtifactMaxCount = s.itemArtifactMax
	input.Each = &orkstackv1.EachContext{
		Index:  index,
		Count:  e.count,
		As:     e.spec.GetAs(),
		Source: e.spec.GetSource(),
		Lines:  e.lines,
	}
	if e.lines != nil {
		// The source is never staged: an item reads only its own span.
		input.Upstream = dropSource(input.GetUpstream(), e.spec.GetSource().GetArtifact())
	}
	if input.RunContext, err = s.runContextFor(t, item); err != nil {
		return nil, err
	}
	// The input is encoded once: sized from these bytes and handed to the
	// SDK as they are, so a fan-out's expansion does not encode each item
	// twice. They are the bytes the SDK would have written itself
	// (TestItemInputPayload_IsWhatTheSDKWouldWrite), so the commands a run
	// issues are unchanged and every recorded history replays.
	payload, err := DataConverter().ToPayload(input)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s: task %q item %d: encode the activity input: %v", task.ReasonInputTooLarge, id, index, err),
			task.CategoryContractViolation, err)
	}
	size, err := s.userInputSize(input, task.PayloadDataSize(payload), min(s.itemInputLimit, s.planInputLimit()))
	if err != nil {
		return nil, err
	}
	if err := s.checkItemInput(id, index, size); err != nil {
		return nil, err
	}
	// Sealed after its bound is checked (payload-encryption.md §3).
	if payload, err = s.scope.SealPayload(payload); err != nil {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), task.CategoryInfrastructureError, err)
	}
	if limit := s.historyLimit(); limit != nil {
		s.noteCommand(runCtx, 1, s.itemInputLimit+s.runContextBound()+limit.Reserve.CommandBytes)
		s.chargeItemDispatch()
	}
	activityCtx := s.taskActivityContext(runCtx, t, queue, item, itemFlightKey(id, index), artifacts.Item{Index: index, Set: true})
	return workflow.ExecuteActivity(activityCtx, task.ActivityExecuteTask, converter.NewRawValue(payload)), nil
}

// checkItemInput is CheckInputSize at the per-item bound, for an input
// already measured (size), with the shared-budget sentence when the bound is
// the fan-outs' share rather than the plan's own limit.
func (s *runState) checkItemInput(id string, index int32, size int64) error {
	planLimit := s.planInputLimit()
	if s.itemInputLimit >= planLimit {
		if err := task.CheckSize(id, size, planLimit); err != nil {
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("%v (item %d)", err, index), task.CategoryContractViolation, err)
		}
		return nil
	}
	if size <= s.itemInputLimit {
		return nil
	}
	if s.itemInputLimit > int64(eachItemInputBudget)/int64(max(s.eachShare, 1)) {
		// The run's pinned floor binds (more than 1,024 declared items):
		// the shared budget is not what limits this item.
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s: task %q item %d: the activity input serializes to %d bytes, over this Orkflow's %d-byte "+
				"per-item limit for a fan-out total of %d items. Move large with: values and run inputs into "+
				"an artifact.", task.ReasonInputTooLarge, id, index, size, s.itemInputLimit, s.eachShare),
			task.CategoryContractViolation, nil)
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(
		"%s: task %q item %d: the activity input serializes to %d bytes, over this Orkflow's %d-byte "+
			"per-item limit: its fan-outs declare %d items, and the items of one run share a 16 MiB "+
			"history budget. Declare fewer items, or move large with: values and run inputs into an artifact.",
		task.ReasonInputTooLarge, id, index, size, s.itemInputLimit, s.eachShare),
		task.CategoryContractViolation, nil)
}

// ---------------------------------------------------------------- collection

// collectItem awaits one item future and records its outcome; when not
// draining, it refills the freed slot and decides the node.
func (s *runState) collectItem(
	ctx, runCtx workflow.Context,
	id string,
	index int32,
	future workflow.Future,
	inFlight map[string]workflow.Future,
	draining bool,
) error {
	e := s.eaches[id]
	node := s.taskRuns[id]
	item := node.Items[index]
	e.inFlight--
	e.settled++

	result := &orkstackv1.ExecuteTaskResult{}
	cause := s.openFailure(future.Get(ctx, result))
	if cause != nil {
		// An interruption its execution listed runs the item again in its
		// fan-out's window, or — its budgets spent — fails it with its
		// account added.
		account := ""
		if d, ok := s.interruptionOf(ctx, id, index, item, cause); ok {
			if d.redispatch {
				e.settled--
				s.requeueUnit(ctx, id, index, item, d)
				return s.dispatchItems(ctx, runCtx, id, inFlight)
			}
			account = d.message
		}
		s.recordFailureOn(ctx, item, fmt.Sprintf("task %q item %d", id, index), cause)
		if account != "" && item.GetError() != nil {
			item.Error.Message += "; " + account
		}
	} else {
		delete(s.listed, itemFlightKey(id, index))
		item.Status = orkstackv1.Status_STATUS_SUCCEEDED
		item.FinishedAt = timestamppb.New(workflow.Now(ctx))
		item.Artifacts = result.GetArtifacts()
		item.SystemArtifacts = result.GetSystemArtifacts()
		item.ValuesRef = result.GetValuesRef()
		item.Commit = result.GetCommit()
		item.ExitCode = result.GetExitCode()
		item.OrkerId = result.GetOrkerId()
		item.StartedAt = result.GetStartedAt()
		if result.GetAttempt() > 0 {
			item.Attempt = result.GetAttempt()
		}
		// A cached fan-out's memo decision lives on the item, never on the
		// fan-out's own row. Nil for every uncached item.
		item.Cache = result.GetCache()
		// No output and no s.outputs entry: nothing reads an item's values
		// in workflow code (docs/DSL.md rule 24).
	}
	if started := item.GetStartedAt(); started != nil &&
		(node.GetStartedAt() == nil || started.AsTime().Before(node.GetStartedAt().AsTime())) {
		node.StartedAt = started
	}

	// The refill comes first, so a snapshot written by the event below
	// already shows the freed slot's replacement as RUNNING. A refill the
	// engine refuses (INPUT_TOO_LARGE) has already failed the node by the
	// time it returns; this item's own event is still emitted below before
	// that refusal goes to fail(), so every settled item has its one event,
	// after the refused item's.
	// A continue fan-out refills after a failed item too, unless that item
	// took it past its bound.
	continues := dsl.EachContinues(e.spec)
	tripped := continues && item.GetStatus() == orkstackv1.Status_STATUS_FAILED &&
		e.spec.GetMaxFailedItems() > 0 && s.itemsFailed(id) > e.spec.GetMaxFailedItems()
	var refused error
	if !draining && (cause == nil || (continues && !tripped && item.GetStatus() == orkstackv1.Status_STATUS_FAILED)) {
		refused = s.dispatchItems(ctx, runCtx, id, inFlight)
	}

	var message string
	switch item.GetStatus() {
	case orkstackv1.Status_STATUS_SUCCEEDED:
		message = fmt.Sprintf("item %d succeeded", index) + cachedSuffix(item.GetCache())
	case orkstackv1.Status_STATUS_CANCELED:
		message = fmt.Sprintf("item %d canceled: %s", index, item.GetError().GetMessage())
	default:
		message = fmt.Sprintf("item %d failed: %s", index, item.GetError().GetMessage())
	}
	fresh := e.settled == e.count || e.settled%e.stride == 0
	if err := s.emitItem(ctx, id, index, item.GetStatus(), message, fresh); err != nil {
		if !draining && refused == nil {
			return err
		}
		workflow.GetLogger(ctx).Error("emit item event failed", "run_id", s.runID, "task_id", id, "error", err)
	}
	if refused != nil {
		return refused
	}
	if draining {
		return nil
	}

	switch item.GetStatus() {
	case orkstackv1.Status_STATUS_FAILED:
		if stop, err := s.itemFailedForGood(ctx, id, index); stop {
			return err
		}
		return nil
	case orkstackv1.Status_STATUS_CANCELED:
		// Only the operator's run cancellation reaches an item's context
		// while the run is not ending; fail() records RUN_CANCELED.
		return cause
	}
	if e.settled == e.count && continues && s.itemsFailed(id) > 0 && node.GetStatus() == orkstackv1.Status_STATUS_RUNNING {
		// The last item of a continue fan-out an earlier item failed.
		return s.failContinued(ctx, id, "")
	}
	if e.settled == e.count && s.allItemsSucceeded(id) {
		node.Status = orkstackv1.Status_STATUS_SUCCEEDED
		node.FinishedAt = timestamppb.New(workflow.Now(ctx))
		return s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED, id,
			orkstackv1.Status_STATUS_SUCCEEDED, fmt.Sprintf("all %d items succeeded", e.count))
	}
	return nil
}

// allItemsSucceeded is true when the node holds every one of its items and
// each SUCCEEDED; a node missing items never reads as having succeeded.
func (s *runState) allItemsSucceeded(id string) bool {
	items := s.taskRuns[id].GetItems()
	if e := s.eaches[id]; e == nil || int32(len(items)) != e.count {
		return false
	}
	for _, item := range items {
		if item.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			return false
		}
	}
	return true
}

// failNodeOnItem fails a fan-out because its item index failed for good: the
// node takes the item's code, category and retry state, its message names the
// item, TASK_FAILED is emitted, and the non-retryable error goes to fail().
func (s *runState) failNodeOnItem(ctx workflow.Context, id string, index int32) error {
	e := s.eaches[id]
	return s.failNodeWith(ctx, id, index, fmt.Sprintf("item %d of %d failed: %s",
		index, e.count, s.taskRuns[id].Items[index].GetError().GetMessage()))
}

// failNodeWith is failNodeOnItem with its message.
func (s *runState) failNodeWith(ctx workflow.Context, id string, index int32, message string) error {
	node := s.taskRuns[id]
	item := node.Items[index]
	itemErr := item.GetError()
	details := fmt.Sprintf("task %q item %d", id, index)
	if d := itemErr.GetDetails(); d != "" && d != details {
		details += "; " + strings.TrimPrefix(d, details+"; ")
	}
	node.Status = orkstackv1.Status_STATUS_FAILED
	node.FinishedAt = timestamppb.New(workflow.Now(ctx))
	node.Error = &orkstackv1.Error{
		Code:      itemErr.GetCode(),
		Message:   message,
		Details:   details,
		Retryable: itemErr.GetRetryable(),
		Category:  itemErr.GetCategory(),
	}
	node.RetryState = item.GetRetryState()
	if err := s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_FAILED, id,
		orkstackv1.Status_STATUS_FAILED, message); err != nil {
		workflow.GetLogger(ctx).Error("emit fan-out failure failed",
			"run_id", s.runID, "task_id", id, "error", err)
	}
	return temporal.NewNonRetryableApplicationError(message, categoryNameOf(itemErr.GetCategory()), nil)
}

// categoryNameOf maps a FailureCategory back to its ApplicationError type.
func categoryNameOf(category orkstackv1.FailureCategory) string {
	switch category {
	case orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED:
		return task.CategoryActivityFailed
	case orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR:
		return task.CategoryInfrastructureError
	case orkstackv1.FailureCategory_FAILURE_CATEGORY_CONTRACT_VIOLATION:
		return task.CategoryContractViolation
	case orkstackv1.FailureCategory_FAILURE_CATEGORY_TIMED_OUT:
		return task.CategoryTimedOut
	case orkstackv1.FailureCategory_FAILURE_CATEGORY_CANCELLED:
		return task.CategoryCancelled
	default:
		return "TASK_FAILED"
	}
}

// finishFanOutOnRunEnd is cancelInFlight's second half for one expanded
// fan-out that is not SUCCEEDED: its never-dispatched items become CANCELED
// with no event each; then the node SUCCEEDED (every item had), stays FAILED,
// or becomes CANCELED, with one node summary TASK_LOG when items were
// unfinished.
func (s *runState) finishFanOutOnRunEnd(ctx workflow.Context, id string) {
	e := s.eaches[id]
	node := s.taskRuns[id]
	if node != nil {
		node.DispatchHeld = false // the run is ending: nothing of it waits now
	}
	s.cancelUnexpandedItems(ctx, id)
	if e == nil || !e.expanded || e.count == 0 || node.GetStatus() == orkstackv1.Status_STATUS_SUCCEEDED {
		return
	}
	now := timestamppb.New(workflow.Now(ctx))
	e.again = nil
	for i, item := range node.GetItems() {
		// An item an interruption put back fails with its reason when the
		// run fails; a canceled or timed-out run cancels it.
		if waitingToRunAgain(item) {
			if s.failingRun {
				s.notRunAgain(ctx, id, int32(i), item)
				e.settled++
				continue
			}
			s.dropWait(id, int32(i))
		}
		if item.GetStatus() == orkstackv1.Status_STATUS_PENDING {
			item.Status = orkstackv1.Status_STATUS_CANCELED
			item.FinishedAt = now
			e.settled++
		}
	}
	if node.GetStatus() != orkstackv1.Status_STATUS_FAILED && s.allItemsSucceeded(id) {
		node.Status = orkstackv1.Status_STATUS_SUCCEEDED
		node.FinishedAt = now
		if err := s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED, id,
			orkstackv1.Status_STATUS_SUCCEEDED, fmt.Sprintf("all %d items succeeded", e.count)); err != nil {
			workflow.GetLogger(ctx).Error("emit fan-out success failed", "run_id", s.runID, "task_id", id, "error", err)
		}
		return
	}
	var running, never, interrupted int32
	for _, item := range node.GetItems() {
		if stoppedByRunTimeout(item) {
			interrupted++
			continue
		}
		if item.GetStatus() != orkstackv1.Status_STATUS_CANCELED {
			continue
		}
		if item.GetScheduledAt() != nil {
			running++
		} else {
			never++
		}
	}
	// Items the run's deadline interrupted count as running, and the node is
	// itself work the deadline stopped.
	running += interrupted
	if interrupted > 0 && node.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		s.recordInterrupted(ctx, node, fmt.Sprintf("task %q", id))
	}
	status := orkstackv1.Status_STATUS_CANCELED
	verb := "canceled"
	if interrupted > 0 && stoppedByRunTimeout(node) {
		status, verb = orkstackv1.Status_STATUS_FAILED, "stopped when the run timed out"
	} else if node.GetStatus() == orkstackv1.Status_STATUS_FAILED {
		status = orkstackv1.Status_STATUS_FAILED
		verb = "failed"
	} else {
		node.Status = orkstackv1.Status_STATUS_CANCELED
		node.FinishedAt = now
	}
	if running+never == 0 {
		return
	}
	if err := s.emit(ctx, orkstackv1.EventType_EVENT_TYPE_TASK_LOG, id, status, fmt.Sprintf(
		"task %s: run ended with %d of %d items unfinished (%d were running, %d never started)",
		verb, running+never, e.count, running, never)); err != nil {
		workflow.GetLogger(ctx).Error("emit fan-out summary failed", "run_id", s.runID, "task_id", id, "error", err)
	}
}

// ---------------------------------------------------------------- events

// emitItem publishes one item event. It numbers the event from the same
// counter emit uses (history, the bus and the archive stay identical,
// AGENTS.md §7) and writes a fresh snapshot only when fresh is true; otherwise
// it schedules PublishEvent with an EMPTY snapshot URI, and the event carries
// no snapshot of its own — and, on the lean event path, is not waited for
// (lean_events.go). A fresh event is always awaited: it applies a snapshot to
// the RunStore, and letting two of those reorder could regress the copy a
// webhook body is built from.
func (s *runState) emitItem(ctx workflow.Context, id string, index int32,
	status orkstackv1.Status, message string, fresh bool,
) error {
	// The contexts a cancel does not reach (emit_past_cancel.go).
	writeCtx, publishCtx := s.emitContexts(ctx, false)
	s.eventSeq++
	event := &orkstackv1.Event{
		RunId:     s.runID,
		Sequence:  int64(s.eventSeq),
		Type:      orkstackv1.EventType_EVENT_TYPE_TASK_LOG,
		TaskId:    id,
		Status:    status,
		Message:   message,
		Timestamp: timestamppb.New(workflow.Now(ctx)),
		Item:      proto.Int32(index),
		// Set only on an interruption's notice (emitInterruption).
		Interruption: s.takeEventInterruption(),
	}
	dedupeKey := fmt.Sprintf("%s#%d", s.runID, s.eventSeq)
	if !fresh && s.leanEvents(ctx) {
		// The lean event path: an event without a snapshot of its own applies
		// nothing to the RunStore and notifies nothing (PublishEvent), so its
		// publish may finish in any order — the bus orders by sequence — and
		// the main loop does not wait for it. It is still one PublishEvent
		// scheduled in history, numbered from the same counter, so a reader
		// sees exactly the stream it always has. drainItemPublishes awaits
		// every one before the run's terminal event.
		s.recordEvent(event)
		s.publishItemDetached(ctx, event, "", dedupeKey)
		return nil
	}
	snapshotURI := ""
	if fresh {
		// The same helper emit's snapshots go through, so an item's fresh
		// snapshot is an overlay exactly when emit's would be, and the base
		// an overlay names is the run's last full snapshot, whichever site
		// wrote it.
		uri, err := s.writeEventSnapshot(writeCtx, orkstackv1.EventType_EVENT_TYPE_TASK_LOG)
		if err != nil {
			return fmt.Errorf("write snapshot for event %d: %w", s.eventSeq, err)
		}
		snapshotURI = uri
	}
	base := publishCtx
	if s.leanEvents(ctx) {
		// Awaited, but on the same disconnected context as the item publishes
		// that are not, so an operator's cancel arriving while it is in flight
		// does not cancel it either.
		base = s.itemPublishContext(ctx)
	}
	activityCtx := workflow.WithActivityOptions(base, eventActivityOptions())
	s.recordEvent(event)
	if err := workflow.ExecuteActivity(activityCtx, ActivityPublishEvent,
		payloadcrypt.Seal(s.scope, event), payloadcrypt.Seal(s.scope, snapshotURI), payloadcrypt.PlainIn(s.scope, dedupeKey)).
		Get(publishCtx, nil); err != nil {
		s.logPublishFailed(ctx, event, err)
	}
	return nil
}

// ---------------------------------------------------------------- bodies

// WithoutItems returns a clone of run with every TaskRun.items cleared, and
// the record of a force cancel (showForceCancel), and everything else kept:
// the shape of the workflow's own result, a ListRuns
// page and a webhook body. For a run with no fan-out the clone
// equals the input.
func WithoutItems(run *orkstackv1.Run) *orkstackv1.Run {
	if run == nil {
		return nil
	}
	has := run.GetForceCancelRecord() != ""
	for _, taskRun := range run.GetTaskRuns() {
		if len(taskRun.GetItems()) > 0 {
			has = true
			break
		}
	}
	if !has {
		return run
	}
	clone := proto.Clone(run).(*orkstackv1.Run)
	for _, taskRun := range clone.GetTaskRuns() {
		taskRun.Items = nil
	}
	clone.ForceCancelRecord = ""
	return clone
}

// ActivityTaskInput is the task input an ExecuteTask activity argument
// carries, as a workflow outbound interceptor sees it: the message itself,
// or a fan-out item's input, which the engine encodes once and passes as a
// raw value. False for anything else.
func ActivityTaskInput(arg any) (*orkstackv1.ExecuteTaskInput, bool) {
	switch v := arg.(type) {
	case *orkstackv1.ExecuteTaskInput:
		return v, true
	case converter.RawValue:
		var in *orkstackv1.ExecuteTaskInput
		if err := DataConverter().FromPayload(v.Payload(), &in); err != nil || in == nil {
			return nil, false
		}
		return in, true
	}
	return nil, false
}

// itemsNotSucceeded is the ascending indices of a fan-out's items that did
// not succeed: failed, cancelled, or never dispatched.
func (s *runState) itemsNotSucceeded(id string) []int32 {
	e := s.eaches[id]
	succeeded := make([]bool, e.count)
	for _, item := range s.taskRuns[id].GetItems() {
		if i := item.GetItem(); i >= 0 && i < e.count && item.GetStatus() == orkstackv1.Status_STATUS_SUCCEEDED {
			succeeded[i] = true
		}
	}
	var out []int32
	for i, ok := range succeeded {
		if !ok {
			out = append(out, int32(i))
		}
	}
	return out
}

// attemptActivityID is the activity id a task's attempts run under in an
// admitted run (identity.ActivityID's rule: ork/<task>, or ork/<task>/<item>
// for an item of a fan-out), and "" in every other run, which the SDK then
// numbers as it always has. A sealed tree is admitted whether or not it
// holds an identity: a run key's release looks the caller's attempt up by
// these ids, as the mint does.
func (s *runState) attemptActivityID(taskID string, item artifacts.Item) string {
	if s.plan.AdmissionSHA256() == "" {
		return ""
	}
	if !item.Set {
		return "ork/" + taskID
	}
	return "ork/" + taskID + "/" + strconv.Itoa(int(item.Index))
}
