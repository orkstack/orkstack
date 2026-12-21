package api

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"connectrpc.com/connect"
	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// ListTaskAttempts serves the retry history of a run's tasks.
//
// It is ListRunArtifacts' shape — namespace-scoped lookup, an optional task
// selector, references out of the record rather than anything a caller named —
// with one difference: an artifact list can only report what exists, while an
// attempt list has to report what is MISSING. A retried task whose first Orker
// died leaves no record for that attempt, and returning only the records would
// quietly renumber the timeline, so every attempt number up to the highest one
// anything knows about is present, the ones with no record marked UNREPORTED.
//
// Nothing here reads process memory: the run comes from the reader (the
// cluster) and the records from the shared store, so the replica that never
// started the run answers it identically.
func (s *Service) ListTaskAttempts(
	ctx context.Context,
	req *connect.Request[orkstackv1.ListTaskAttemptsRequest],
) (*connect.Response[orkstackv1.ListTaskAttemptsResponse], error) {
	if req.Msg.GetRunId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("run_id is required"))
	}
	if err := checkItemRequiresTask(req.Msg.GetTaskId(), req.Msg.Item); err != nil {
		return nil, err
	}
	if s.attempts == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition,
			fmt.Errorf("task attempt store is not configured"))
	}
	run, err := s.LookupRunIn(ctx, req.Msg.GetRunId(), req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	rows, stale, err := taskRowsOf(run)
	if err != nil {
		return nil, err
	}
	taskID := req.Msg.GetTaskId()
	if taskID != "" && !hasTaskIn(rows, taskID) {
		return nil, connect.NewError(connect.CodeNotFound,
			fmt.Errorf("task %q not found in run %q", taskID, run.GetId()))
	}
	selected, err := itemRunOf(run, taskID, req.Msg.Item)
	if err != nil {
		return nil, err
	}
	// The whole run at once — the run page's seed, `run get --attempts`, `run
	// timing` — is read run-wide when the stores can: one listing of the
	// run's records and one of its log attempts, where the scope-by-scope
	// path below costs a listing of each (and a listing of every log chunk of
	// each) per task and per fan-out item. The answer is identical.
	if taskID == "" {
		if reader, ok := s.attempts.(artifacts.RunAttemptReader); ok {
			attempts, err := s.runAttemptTimelines(ctx, run, rows, reader)
			if err != nil {
				return nil, err
			}
			return s.attemptsResponse(ctx, run, stale, "", nil, attempts)
		}
	}
	// Task order is the snapshot's order, never the store's: the run says what
	// the tasks are and in which order an operator already sees them, and a
	// listing sorted by key would put "build" after "apply" for no reason a
	// reader could see.
	attempts := make([]*orkstackv1.TaskAttempt, 0, len(rows))
	for _, task := range rows {
		if taskID != "" && task.GetTaskId() != taskID {
			continue
		}
		// A fan-out answers one timeline per item, items ascending: its own
		// row has no attempts.
		if task.GetEach() != nil {
			items := task.GetItems()
			if selected != nil {
				items = []*orkstackv1.TaskRun{selected}
			}
			timelines, err := s.itemTimelines(ctx, run, items)
			if err != nil {
				return nil, err
			}
			attempts = append(attempts, timelines...)
			continue
		}
		records, err := s.attempts.ListAttempts(ctx, run.GetId(), task.GetTaskId(), artifacts.NoItem)
		if err != nil {
			return nil, connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("read attempt records of task %q in run %q: %w",
					task.GetTaskId(), run.GetId(), err))
		}
		logged := s.latestLoggedAttempt(ctx, run.GetId(), task.GetTaskId(), artifacts.NoItem)
		attempts = append(attempts, taskAttemptTimeline(run, task, records, logged)...)
	}
	return s.attemptsResponse(ctx, run, stale, taskID, req.Msg.Item, attempts)
}

// attemptsResponse is the answer for the timelines a request selected —
// every task's, one task's, or one item's — with their timing derived.
func (s *Service) attemptsResponse(
	ctx context.Context,
	run *orkstackv1.Run,
	stale bool,
	taskID string,
	item *int32,
	attempts []*orkstackv1.TaskAttempt,
) (*connect.Response[orkstackv1.ListTaskAttemptsResponse], error) {
	retired, err := s.runRetired(ctx, run, attempts)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&orkstackv1.ListTaskAttemptsResponse{
		Attempts:   attempts,
		Timings:    AttemptTimings(run, taskID, item, attempts, retired),
		ReadLosses: staleReadLosses(run, stale),
	}), nil
}

// runRetired says whether run was retired, which is what tells a record
// reclaimed with the run's retention from one an Orker never filed. It asks
// only where the answer can matter: a finished run whose answer is missing a
// record. A run is retired when its retirement record is in the store, or when
// the cluster no longer holds its execution: cleanup removes the execution
// first, then the run's records, and writes the retirement record last, so
// between those steps (and while that last write keeps failing) only the
// cluster says so. The cluster's own retention ends an execution only after
// the longest run retention, by which time cleanup reclaims its records too.
// An answer that cannot be read is an error, never "not retired": that would
// blame retention's work on an Orker.
func (s *Service) runRetired(ctx context.Context, run *orkstackv1.Run, attempts []*orkstackv1.TaskAttempt) (bool, error) {
	if !statusIsTerminal(run.GetStatus()) {
		return false, nil
	}
	missing := len(attempts) == 0
	for _, attempt := range attempts {
		missing = missing || attempt.GetOutcome() == orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_UNREPORTED
	}
	if !missing {
		return false, nil
	}
	return s.retired(ctx, run.GetId())
}

// retired says whether the finished run runID was retired: its retirement
// record is in the store, or the cluster no longer holds its execution
// (runRetired says why both). An answer that cannot be read is an error.
func (s *Service) retired(ctx context.Context, runID string) (bool, error) {
	if index, ok := s.archive.(ObjectReferenceReader); ok {
		_, err := index.CleanupState(ctx, runID)
		switch {
		case err == nil:
			return true, nil
		case errors.Is(err, artifacts.ErrNotFound), errors.Is(err, engine.ErrNoRunArchive):
			// No record, or no archive to hold one: ask the cluster.
		default:
			return false, redacted(connect.CodeUnavailable,
				fmt.Sprintf("the retirement record of run %q could not be read", runID), "try again", err)
		}
	}
	return s.executionRetired(ctx, runID)
}

// executionRetired says whether the cluster no longer holds runID's execution,
// from its start event alone (one history event). With no cluster wired there
// is nothing to ask, and nothing retired the run.
func (s *Service) executionRetired(ctx context.Context, runID string) (bool, error) {
	binding, err := s.router.Locate(ctx, runID)
	if err != nil {
		return false, redacted(connect.CodeUnavailable,
			fmt.Sprintf("the cluster of run %q could not be located", runID), "try again", err)
	}
	if binding.Reader == nil {
		return false, nil
	}
	_, err = binding.Reader.RunStart(ctx, runID)
	switch {
	case err == nil:
		return false, nil
	case errors.Is(err, engine.ErrRunNotFound):
		return true, nil
	case errors.Is(err, engine.ErrRunRecordUndecodable), errors.Is(err, payloadcrypt.ErrKeyless):
		// The cluster answered with the start event, which this reader
		// cannot open: the execution is there, so the run was not retired.
		return false, nil
	default:
		return false, redacted(connect.CodeUnavailable,
			fmt.Sprintf("whether run %q was retired could not be asked", runID), "try again", err)
	}
}

// runAttemptTimelines answers ListTaskAttempts for a whole run from two
// run-wide reads: every record key in one listing (then the records, at most
// storeFanout in flight), and — when the log store can — every scope's
// highest logged attempt in one more. The timelines are then laid out exactly
// as the scope-by-scope path lays them out: snapshot task order, a fan-out's
// items in their order, each by taskAttemptTimeline.
func (s *Service) runAttemptTimelines(
	ctx context.Context,
	run *orkstackv1.Run,
	rows []*orkstackv1.TaskRun,
	reader artifacts.RunAttemptReader,
) ([]*orkstackv1.TaskAttempt, error) {
	listed, err := reader.ListRunAttemptRefs(ctx, run.GetId())
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			fmt.Errorf("list the attempt records of run %q: %w", run.GetId(), err))
	}
	// Only the run's own tasks and items are read, and at most
	// AttemptRecordsPerScopeMax of each: what a key names is a store
	// writer's, and decides nothing about how much is read.
	scopes := runAttemptScopes(rows)
	ours := listed[:0:0]
	for _, ref := range listed {
		if scopes[artifacts.LogScope{TaskID: ref.TaskID, Item: ref.Item}] {
			ours = append(ours, ref)
		}
	}
	refs, cut := artifacts.LimitAttemptRefs(ours)
	records := make([]*orkstackv1.TaskAttempt, len(refs))
	errs := make([]error, len(refs))
	inParallel(len(refs), func(i int) {
		record, err := reader.GetAttempt(ctx, refs[i])
		switch {
		case errors.Is(err, artifacts.ErrNotFound):
			// Reclaimed between the listing and this read: a missing record
			// reads as a missing record, as it does scope by scope.
		case err != nil:
			errs[i] = connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("read attempt %d of task %q in run %q: %w",
					refs[i].Attempt, refs[i].TaskID, run.GetId(), err))
		default:
			records[i] = record
		}
	})
	byScope := make(map[artifacts.LogScope][]*orkstackv1.TaskAttempt)
	for i, ref := range refs {
		if errs[i] != nil {
			return nil, errs[i]
		}
		if records[i] == nil {
			continue
		}
		scope := artifacts.LogScope{TaskID: ref.TaskID, Item: ref.Item}
		byScope[scope] = append(byScope[scope], records[i])
	}
	for _, ref := range cut {
		key, err := artifacts.AttemptKey(ref)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		scope := artifacts.LogScope{TaskID: ref.TaskID, Item: ref.Item}
		byScope[scope] = append(byScope[scope], artifacts.AttemptsOverLimit(ref, key).Record)
	}
	logged := s.latestLoggedAttempts(ctx, run.GetId())

	timeline := func(row *orkstackv1.TaskRun) []*orkstackv1.TaskAttempt {
		scope := artifacts.LogScope{TaskID: row.GetTaskId(), Item: artifacts.ItemOf(row.Item)}
		scoped := byScope[scope]
		// The listing is in key order, which is attempt order; the stable
		// sort by the record's own attempt is what ListAttempts does too.
		sort.SliceStable(scoped, func(i, j int) bool { return scoped[i].GetAttempt() < scoped[j].GetAttempt() })
		mark := int32(0)
		if logged != nil {
			mark = logged[scope]
		} else {
			mark = s.latestLoggedAttempt(ctx, run.GetId(), row.GetTaskId(), scope.Item)
		}
		return taskAttemptTimeline(run, row, scoped, mark)
	}
	attempts := make([]*orkstackv1.TaskAttempt, 0, len(rows))
	for _, task := range rows {
		if task.GetEach() != nil {
			for _, item := range task.GetItems() {
				attempts = append(attempts, timeline(item)...)
			}
			continue
		}
		attempts = append(attempts, timeline(task)...)
	}
	return attempts, nil
}

// runAttemptScopes is every scope the run's state names: each task, and
// each item of a fan-out.
func runAttemptScopes(rows []*orkstackv1.TaskRun) map[artifacts.LogScope]bool {
	scopes := map[artifacts.LogScope]bool{}
	for _, task := range rows {
		scopes[artifacts.LogScope{TaskID: task.GetTaskId(), Item: artifacts.ItemOf(task.Item)}] = true
		for _, item := range task.GetItems() {
			scopes[artifacts.LogScope{TaskID: item.GetTaskId(), Item: artifacts.ItemOf(item.Item)}] = true
		}
	}
	return scopes
}

// latestLoggedAttempts is latestLoggedAttempt for a whole run, in one call,
// when the log store can answer run-wide. nil means it cannot (no store, or a
// store without the run-wide read), and the caller asks scope by scope. Like
// the per-scope read it never fails the RPC: an unreachable store is "no
// opinion" for every scope.
func (s *Service) latestLoggedAttempts(ctx context.Context, runID string) map[artifacts.LogScope]int32 {
	if s.logs == nil {
		return map[artifacts.LogScope]int32{}
	}
	lister, ok := s.logs.(artifacts.RunLogAttemptLister)
	if !ok {
		return nil
	}
	latest, err := lister.LatestLogAttempts(ctx, runID)
	if err != nil {
		s.logger.Warn("latest logged attempts unavailable; attempt timelines may be short",
			"run_id", runID, "error", err)
		return map[artifacts.LogScope]int32{}
	}
	return latest
}

// taskAttemptTimeline merges one task's stored records with the attempts that
// left no record, ascending and gapless.
//
// The highest attempt number is whatever the three sources that could know it
// agree is highest:
//
//   - TaskRun.attempt, the final attempt the engine saw. It is 0 for a task
//     Temporal timed out (the error carries no attempt) and, for an adopted
//     commit, the COMMITTING attempt rather than the last one — which is
//     exactly why it is not trusted alone.
//   - the records themselves, which is the only source for an attempt that
//     failed and was retried.
//   - the log store, which knows an attempt happened whenever it wrote a byte,
//     including one whose Orker died before it could file a record.
//
// A task nothing knows anything about (never dispatched) yields an EMPTY
// timeline, not a synthesized attempt 1: no attempt has happened, and claiming
// an unreported one would invent a failure.
//
// logged is the log store's answer for this scope (latestLoggedAttempt or the
// run-wide latestLoggedAttempts): 0 when it has none.
func taskAttemptTimeline(
	run *orkstackv1.Run,
	task *orkstackv1.TaskRun,
	records []*orkstackv1.TaskAttempt,
	logged int32,
) []*orkstackv1.TaskAttempt {
	highest := task.GetAttempt()
	byAttempt := make(map[int32]*orkstackv1.TaskAttempt, len(records))
	for _, record := range records {
		if record.GetAttempt() < 1 {
			// Not addressable as a key, so it cannot have been written by this
			// build. Skipped rather than refused: a foreign or corrupt object
			// must not cost an operator the rest of the timeline.
			continue
		}
		if _, seen := byAttempt[record.GetAttempt()]; seen {
			continue
		}
		byAttempt[record.GetAttempt()] = record
		if record.GetAttempt() > highest {
			highest = record.GetAttempt()
		}
	}
	if logged > highest {
		highest = logged
	}
	if highest < 1 {
		return nil
	}
	// An attempt that left no record is laid out only up to the run's own
	// attempt count plus a margin (artifacts.AttemptFillMax), taken from the
	// run's state and never from a key or a log: a record or a log key above
	// it is a store writer's, and is shown as its own row, never as a range.
	fill := min(highest, artifacts.AttemptFillMax(task.GetAttempt()))
	timeline := make([]*orkstackv1.TaskAttempt, 0, int(fill)+len(byAttempt))
	for attempt := int32(1); attempt <= fill; attempt++ {
		if record, ok := byAttempt[attempt]; ok {
			timeline = append(timeline, record)
			continue
		}
		timeline = append(timeline, &orkstackv1.TaskAttempt{
			RunId:   run.GetId(),
			TaskId:  task.GetTaskId(),
			Attempt: attempt,
			Outcome: orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_UNREPORTED,
			Item:    artifacts.ItemOf(task.Item).Proto(),
		})
	}
	above := make([]*orkstackv1.TaskAttempt, 0)
	for attempt, record := range byAttempt {
		if attempt > fill {
			above = append(above, record)
		}
	}
	sort.Slice(above, func(i, j int) bool { return above[i].GetAttempt() < above[j].GetAttempt() })
	return append(timeline, above...)
}

// latestLoggedAttempt asks the log store how far a task's attempts got, which
// is the one durable attempt count that predates attempt records.
//
// It never fails the RPC. The records are the answer; this only widens the
// range they are laid out over, and refusing to show a retry history because
// the log index was briefly unreachable would trade the whole answer for a
// footnote. No store wired, nothing logged, or an unreachable store all read
// the same here: zero, meaning "no opinion".
func (s *Service) latestLoggedAttempt(ctx context.Context, runID, taskID string, item artifacts.Item) int32 {
	if s.logs == nil {
		return 0
	}
	attempt, err := s.logs.LatestLogAttempt(ctx, runID, taskID, item)
	switch {
	case err == nil:
		return attempt
	case errors.Is(err, artifacts.ErrNotFound):
		return 0
	default:
		s.logger.Warn("latest logged attempt unavailable; attempt timeline may be short",
			"run_id", runID, "task_id", taskID, "error", err)
		return 0
	}
}

// itemTimelines reads one timeline per item of a fan-out, at most storeFanout
// reads in flight, reassembled in index order, each record carrying its item.
func (s *Service) itemTimelines(ctx context.Context, run *orkstackv1.Run, items []*orkstackv1.TaskRun) ([]*orkstackv1.TaskAttempt, error) {
	timelines := make([][]*orkstackv1.TaskAttempt, len(items))
	errs := make([]error, len(items))
	inParallel(len(items), func(i int) {
		item := items[i]
		records, err := s.attempts.ListAttempts(ctx, run.GetId(), item.GetTaskId(), artifacts.ItemOf(item.Item))
		if err != nil {
			errs[i] = connect.NewError(connect.CodeUnavailable,
				fmt.Errorf("read attempt records of task %q item %d in run %q: %w",
					item.GetTaskId(), item.GetItem(), run.GetId(), err))
			return
		}
		logged := s.latestLoggedAttempt(ctx, run.GetId(), item.GetTaskId(), artifacts.ItemOf(item.Item))
		timelines[i] = taskAttemptTimeline(run, item, records, logged)
	})
	var out []*orkstackv1.TaskAttempt
	for i := range items {
		if errs[i] != nil {
			return nil, errs[i]
		}
		out = append(out, timelines[i]...)
	}
	return out, nil
}
