package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// A dashboard's numbers come from the two records that already exist, and from
// nothing else. There is no counter, no rollup and no write path: a stat is
// derived when it is asked for, or it is not reported.
//
//	live runs, and how long finished ones took   the cluster's execution index
//	how many runs finished, and how they ended   the run archive's INDEX KEYS
//
// The split is not arbitrary. The cluster holds an execution's timing but only
// while it is inside retention; the archive holds every run that ever finished
// but its index key carries a run's namespace, orkflow, status and time and no
// duration at all. So counts come from the archive, which is complete, and
// percentiles come from the cluster, which is timed — and the answer says
// which window the percentiles actually cover rather than presenting a partial
// one as whole.
//
// Neither source is this process's memory. Two replicas therefore compute the
// same numbers from the same bytes, including a replica that started nothing
// (AGENTS.md §7).

const (
	// statsPageSize is one page of the execution index.
	statsPageSize = 1000

	// maxStatsPages bounds a walk whose namespace the cluster applied itself.
	// Every record it reads already belongs to the namespace that asked, so
	// the bound is about this deployment's own volume.
	maxStatsPages = 100

	// maxStatsScanPages bounds the walk taken when the namespace could NOT be
	// pushed into the query and every other namespace's records have to be
	// read and discarded. It is the same reasoning as ListRuns' own scan
	// bound: a tenancy filter must not be answered by "as far as the budget
	// got", so the walk is generous and running out of it is a failure.
	maxStatsScanPages = 2000

	// statsTimeLayout renders a time bound for the index's query language:
	// UTC, RFC 3339, nanosecond precision.
	statsTimeLayout = "2006-01-02T15:04:05.000000000Z"
)

// StatsWindow is one stats question: a namespace, and a half-open time range.
//
// Since is inclusive and Until exclusive, so consecutive windows tile without
// counting a run twice.
type StatsWindow struct {
	Namespace string
	Since     time.Time
	Until     time.Time
}

// Executions is what the cluster's execution index says about one window.
//
// Running is a fact about NOW rather than about the window: a run that started
// last week and is still going is running, and a dashboard that hid it because
// it began before the window would be hiding the run most worth seeing. Until
// still applies as an upper bound, so a window that ends in the past cannot
// report a run that had not started by then.
//
// Durations holds one sample per run the window CREATED and that has since
// finished, sorted ascending, ready for a percentile. Created, not closed:
// that is the same population the archive counts, and the two halves of one
// answer must be about one set of runs (see stats.proto, GetStatsResponse).
type Executions struct {
	Running   []*orkstackv1.Run
	Durations []time.Duration
	// Queued holds the ids of the Running runs the cluster indexes as
	// waiting for a concurrency slot (OrkflowRunQueued). GetStats' queued
	// bucket counts the ones it keeps as running.
	Queued map[string]struct{}
	// Resumed holds the ids of the runs the window created that were resumed
	// at least once, as the cluster holds them.
	Resumed map[string]struct{}
}

// ErrSeriesInconsistent reports a series that does not fit the scan it was
// folded from: edges out of order, edges that do not span the window, or an
// index entry outside them. None of it can come from a request — the API
// validates and builds the edges — so it is a fault in this process or the
// store, and an API answers it as one rather than as a store outage.
var ErrSeriesInconsistent = errors.New("the stats series does not fit the archive scan")

// ErrNoRunArchive reports a stats question asked of a process with no run
// archive wired. It is not "nothing finished": it is "this process cannot
// tell", and the two need opposite reactions — look at the runs, or configure
// the deployment.
var ErrNoRunArchive = fmt.Errorf("no run archive is configured")

// ExecutionReader is the cluster half of a stats answer.
//
// It is declared beside RunReader and satisfied by the same type on purpose.
// A stats source that could be wired to a different cluster from the run
// reader would answer about runs the reader cannot see; travelling together
// makes that unrepresentable (see Binding).
type ExecutionReader interface {
	Executions(ctx context.Context, w StatsWindow) (Executions, error)
}

// Executions reports the runs executing now and how long the window's own
// finished runs took, both from the cluster's execution index.
//
// Nothing here reads a run's history: a page of the index carries the status,
// the times and the memo this needs, and reading history would cost one call
// per run — the cost the whole service is built to avoid.
func (r *TemporalRunReader) Executions(ctx context.Context, w StatsWindow) (Executions, error) {
	if w.Since.IsZero() || w.Until.IsZero() {
		return Executions{}, fmt.Errorf(
			"engine: stats window needs both bounds (since=%v until=%v)", w.Since, w.Until)
	}
	running, queued, err := r.runningExecutions(ctx, w)
	if err != nil {
		return Executions{}, err
	}
	durations, resumed, err := r.windowRunDurations(ctx, w)
	if err != nil {
		return Executions{}, err
	}
	return Executions{Running: running, Durations: durations, Queued: queued, Resumed: resumed}, nil
}

// runningExecutions lists the namespace's unfinished runs as shallow
// projections, newest first, and the ids of those among them indexed as
// queued for a concurrency slot.
func (r *TemporalRunReader) runningExecutions(
	ctx context.Context,
	w StatsWindow,
) ([]*orkstackv1.Run, map[string]struct{}, error) {
	// Live runs, a chain caught between its two records included: one row
	// per run, its ContinuedAsNew record settled (visibility.go).
	query := fmt.Sprintf("WorkflowType = %q AND %s", RunWorkflowType, liveRunPredicate(r.clock()))
	var records []*workflowpb.WorkflowExecutionInfo
	err := r.walkExecutions(ctx, w, query, func(info *workflowpb.WorkflowExecutionInfo) {
		if inNamespace(r.memoString(info.GetMemo(), MemoNamespace), w.Namespace) {
			records = append(records, info)
		}
	})
	if err != nil {
		return nil, nil, err
	}
	records, _, err = r.resolveChains(ctx, records)
	if err != nil {
		return nil, nil, err
	}
	out := []*orkstackv1.Run{}
	queued := map[string]struct{}{}
	for _, info := range records {
		run := r.listedRun(info)
		if started := run.GetCreatedAt(); started != nil && !started.AsTime().Before(w.Until) {
			// It had not started by the end of the window this answer is
			// about, so it is not part of it.
			continue
		}
		out = append(out, run)
		if indexedRunQueued(info) {
			queued[run.GetId()] = struct{}{}
		}
	}
	// Newest first, stably: the index already answers in start-time order, and
	// a stable sort therefore leaves two replicas with the same list. Nothing
	// falls back to comparing run ids — an id carries no order (AGENTS.md
	// §1.5) and inventing one here would be the third place in the tree to do
	// it.
	sort.SliceStable(out, func(i, j int) bool {
		return runStartTime(out[i]).After(runStartTime(out[j]))
	})
	return out, queued, nil
}

// indexedRunQueued reports whether an open execution's index entry says the
// run waits for a concurrency slot: OrkflowRunQueued holds exactly "true"
// while it waits and is absent otherwise (concurrency_run.go
// syncConcAttributes). Only the run itself writes the attribute, always as
// that keyword, so anything else, an undecodable payload included, is a run
// that is not waiting.
func indexedRunQueued(info *workflowpb.WorkflowExecutionInfo) bool {
	p := info.GetSearchAttributes().GetIndexedFields()[task.SearchAttrOrkflowRunQueued]
	if p == nil {
		return false
	}
	var value string
	return DataConverter().FromPayload(p, &value) == nil && value == "true"
}

// RunningCount is how many runs of namespace are in flight now, from the
// cluster's execution index — the same population runningExecutions lists
// for GetStats.running, asked as a count.
//
// When the cluster indexes a run's namespace it is one CountWorkflow call
// with the namespace as a predicate. Otherwise the cluster cannot count a
// namespace it does not index, and countRunning walks the index filtering on
// the memo instead.
//
// A count that cannot be read is an error, never zero: reporting zero runs in
// flight is exactly the number a cap is built to distrust. It is never cached.
//
// A run that continued as new is ONE run however the index shows it — both
// of its executions Running for a moment, or only the one that just closed
// (ContinuedAsNew) — so the count is of distinct live runs (liveRunCount).
// ceiling is the namespace's max_running: below it at most two CountWorkflow
// calls answer, and at or above it a deduplicated, settled walk decides, so a
// switching run neither refuses a submit at max_running − 1 nor is read as
// gone. A walk, list or describe that fails returns the error.
func (r *TemporalRunReader) RunningCount(ctx context.Context, namespace string, ceiling int64) (int64, error) {
	if !r.namespaceIndexed {
		return r.countRunning(ctx, namespace, ceiling)
	}
	namespace = artifacts.ResolveNamespace(namespace)
	base := fmt.Sprintf("WorkflowType = %q AND %s = %q",
		RunWorkflowType, task.SearchAttrOrkflowNamespace, namespace)
	stamped, err := r.liveRunCount(ctx, base, ceiling)
	if err != nil {
		return 0, err
	}
	if ceiling > 0 && stamped >= ceiling {
		return stamped, nil
	}
	// A run started without the attribute (by an engine that booted
	// unindexed) is not counted by the predicate, and the cluster cannot count
	// it by a memo. Those are walked and kept by their memo; a chain carries
	// its attribute, or its absence, into every generation, so no run is in
	// both halves.
	// One count first, so a fleet with no such run pays a count, not a walk.
	unstampedQuery := fmt.Sprintf("WorkflowType = %q AND %s IS NULL AND %s",
		RunWorkflowType, task.SearchAttrOrkflowNamespace, liveRunPredicate(r.clock()))
	if candidates, err := r.countAll(ctx, unstampedQuery); err != nil {
		return 0, err
	} else if candidates == 0 {
		return stamped, nil
	}
	stopAt := int64(0)
	if ceiling > 0 {
		stopAt = ceiling - stamped
	}
	unstamped, err := r.walkLiveRuns(ctx, unstampedQuery,
		func(info *workflowpb.WorkflowExecutionInfo) bool {
			return inNamespace(r.memoString(info.GetMemo(), MemoNamespace), namespace)
		}, stopAt)
	if err != nil {
		return 0, err
	}
	return stamped + unstamped, nil
}

// scopedNamespacePredicate selects a namespace's runs on a cluster that
// indexes it: the runs stamped with it, and the runs stamped with nothing.
//
// The second half is what keeps a run started by an engine that booted
// unindexed — before an upgrade, or while the cluster could not yet see a new
// namespace — readable by namespace. Every caller still applies the memo
// namespace over the page, so such a run of ANOTHER namespace is read and
// dropped, and each walk is bounded as an unscoped one is.
func scopedNamespacePredicate(namespace string) string {
	return fmt.Sprintf("(%s = %q OR %s IS NULL)", task.SearchAttrOrkflowNamespace,
		artifacts.ResolveNamespace(namespace), task.SearchAttrOrkflowNamespace)
}

// countRunning is the unindexed half of RunningCount: the live-run query
// runningExecutions issues, walked to the end (the scan bound, failing
// closed) keeping only the records whose memo namespace matches, then
// deduplicated by workflow id and settled, so a chain counts once. No window,
// no sort, no projection — the cluster is asked how many, not which.
func (r *TemporalRunReader) countRunning(ctx context.Context, namespace string, ceiling int64) (int64, error) {
	namespace = artifacts.ResolveNamespace(namespace)
	query := fmt.Sprintf("WorkflowType = %q AND %s", RunWorkflowType, liveRunPredicate(r.clock()))
	return r.walkLiveRuns(ctx, query, func(info *workflowpb.WorkflowExecutionInfo) bool {
		return inNamespace(r.memoString(info.GetMemo(), MemoNamespace), namespace)
	}, ceiling)
}

// windowRunDurations samples how long each run the window CREATED took, for
// the ones that have finished, ascending.
//
// The population is the window's own runs — those whose START falls inside it
// — and not those that happened to CLOSE inside it. That was the defect: the
// archive's index stamps a run by its creation time (RunIndexTime), so
// runs_by_status, success_rate and most_failing count the runs a window
// created, while these percentiles counted the runs it closed. One answer
// carried two populations and said nothing about the difference:
// `orkctl stats --since 15m` over hour-long runs reported no finished runs at
// all beside a p50 of 58 minutes over twelve of them.
//
// Two consequences, both deliberate:
//
//   - A run created inside the window and still going is sampled by nothing
//     and counted as running, which is what runs_by_status says about it too.
//   - A window in the past keeps filling in as its runs end, exactly as its
//     archive counts do. A pinned window is a question about a set of runs,
//     not a photograph of an instant.
//
// The time bound is pushed into the query, so the cluster reads its own index
// by start time instead of handing over every execution it holds. The duration
// is the record's own ExecutionDuration where it has one, and close minus
// start otherwise — the same record either way, never a second call.
//
// A run's creation time and the cluster's StartTime are the two ends of one
// StartRun call, so they differ by the milliseconds that call took: a run
// submitted within that skew of a boundary can be counted on one side of it by
// the archive and sampled on the other by the cluster. Nothing closer exists —
// the cluster does not store the engine's created_at — and the alternative
// (two different populations) is what this replaced.
//
// A run that continued as new is one run with one record per execution. Its
// created_at is the memo the first switch wrote, and its duration is its
// final record's CloseTime minus that created_at. So:
//
//  1. Query A is the window's records that are not a closed generation
//     (ExecutionStatus != "ContinuedAsNew" — this is a duration sample, not
//     a liveness question). Membership is the memo created_at when present,
//     else StartTime; the sample is CloseTime − created_at when the memo is
//     present, else the record's own duration.
//  2. Query B finds the chains created in the window whose final generation
//     started after it (so A never saw them): the ContinuedAsNew records that
//     started in the window, whose memo created_at is in it, not sampled by
//     A. They are settled with one WorkflowId IN (…) listing per 100 ids: a
//     latest record closed and not ContinuedAsNew is sampled; only an id
//     still latest-ContinuedAsNew is described. This is bounded by the chains
//     created in the window, and exact for as long as cluster retention holds
//     generation 0's record.
//
// A resumed run is one run too, with one record per execution. Its newest is
// what it counts as, so:
//
//  3. Query A keeps one record per run, the latest; and Query C lists every
//     record of those a resume marked, because the newest may have started
//     after the window. A deployment that resumes nothing asks no Query C.
func (r *TemporalRunReader) windowRunDurations(
	ctx context.Context,
	w StatsWindow,
) ([]time.Duration, map[string]struct{}, error) {
	inWindow := func(at time.Time) bool { return !at.Before(w.Since) && at.Before(w.Until) }
	query := fmt.Sprintf("WorkflowType = %q AND StartTime >= %q AND StartTime < %q AND ExecutionStatus != %q",
		RunWorkflowType, statsTime(w.Since), statsTime(w.Until), executionStatusContinuedAsNew)
	sampled := map[string]bool{}
	newest := map[string]*workflowpb.WorkflowExecutionInfo{}
	var order []string
	err := r.walkExecutions(ctx, w, query, func(info *workflowpb.WorkflowExecutionInfo) {
		if !inNamespace(r.memoString(info.GetMemo(), MemoNamespace), w.Namespace) {
			return
		}
		// The bound is checked here as well as in the query. A cluster that
		// answered a predicate loosely would otherwise widen the population
		// silently, and this is the half of the answer that has no visible
		// length.
		if started := info.GetStartTime(); started == nil ||
			started.AsTime().Before(w.Since) || !started.AsTime().Before(w.Until) {
			return
		}
		if created, carried := r.memoTime(info.GetMemo(), MemoCreatedAt); carried && !inWindow(created) {
			// A chain created before the window whose final generation
			// started inside it: the window did not create it.
			return
		}
		id := info.GetExecution().GetWorkflowId()
		sampled[id] = true
		current, seen := newest[id]
		if !seen {
			order = append(order, id)
		}
		if !seen || laterRecord(info, current) {
			newest[id] = info
		}
	})
	if err != nil {
		return nil, nil, err
	}
	resumed, err := r.windowResumed(ctx, order, newest)
	if err != nil {
		return nil, nil, err
	}
	out := []time.Duration{}
	for _, id := range order {
		info := newest[id]
		// Unfinished runs come back from this query too — the window's own
		// runs are a mix — and one has no duration to sample.
		if info.GetCloseTime() == nil || isContinuedAsNew(info) {
			continue
		}
		sample := executionDuration(info)
		if created, carried := r.memoTime(info.GetMemo(), MemoCreatedAt); carried {
			sample = info.GetCloseTime().AsTime().Sub(created)
		}
		if sample > 0 {
			out = append(out, sample)
		}
	}
	chains, err := r.windowChainDurations(ctx, w, sampled)
	if err != nil {
		return nil, nil, err
	}
	out = append(out, chains...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, resumed, nil
}

// windowResumed is windowRunDurations' Query C: it replaces the record of each
// marked run in newest with its latest of all, and names the runs whose latest
// record a resume made.
func (r *TemporalRunReader) windowResumed(
	ctx context.Context, order []string, newest map[string]*workflowpb.WorkflowExecutionInfo,
) (map[string]struct{}, error) {
	if r.endings == nil {
		return nil, nil
	}
	marked, err := r.endings.ResumedRuns(ctx)
	if err != nil {
		return nil, fmt.Errorf("engine: which runs of the window were resumed: %w", err)
	}
	var ids []string
	for _, id := range order {
		if marked[id] {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	latest, err := r.listChainRecords(ctx, ids)
	if err != nil {
		return nil, err
	}
	resumed := map[string]struct{}{}
	for _, id := range ids {
		if info, ok := latest[id]; ok && laterRecord(info, newest[id]) {
			newest[id] = info
		}
		// Only a resume's reset starts an execution after the run was created
		// and carries that creation: a marked run never carried on into a
		// later history.
		created, carried := r.memoTime(newest[id].GetMemo(), MemoCreatedAt)
		if carried && newest[id].GetStartTime().AsTime().After(created) {
			resumed[id] = struct{}{}
		}
	}
	return resumed, nil
}

// windowChainDurations is windowRunDurations' Query B: the chains the window
// created whose final generation started after it.
func (r *TemporalRunReader) windowChainDurations(
	ctx context.Context,
	w StatsWindow,
	sampled map[string]bool,
) ([]time.Duration, error) {
	query := fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = %q AND StartTime >= %q AND StartTime < %q",
		RunWorkflowType, executionStatusContinuedAsNew, statsTime(w.Since), statsTime(w.Until))
	created := map[string]time.Time{}
	var ids []string
	err := r.walkExecutions(ctx, w, query, func(info *workflowpb.WorkflowExecutionInfo) {
		if !inNamespace(r.memoString(info.GetMemo(), MemoNamespace), w.Namespace) {
			return
		}
		id := info.GetExecution().GetWorkflowId()
		at, ok := r.memoTime(info.GetMemo(), MemoCreatedAt)
		if !ok || at.Before(w.Since) || !at.Before(w.Until) || sampled[id] {
			return
		}
		if _, seen := created[id]; !seen {
			ids = append(ids, id)
		}
		created[id] = at
	})
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	latest, err := r.listChainRecords(ctx, ids)
	if err != nil {
		return nil, err
	}
	var out []time.Duration
	for _, id := range ids {
		info, ok := latest[id]
		if !ok || isContinuedAsNew(info) {
			// Still caught mid-switch: ask the chain itself.
			resp, err := r.client.DescribeWorkflowExecution(ctx, id, "")
			if err != nil {
				var notFound *serviceerror.NotFound
				if errors.As(err, &notFound) {
					continue
				}
				return nil, fmt.Errorf("engine: describe run %s for the stats window: %w", id, err)
			}
			info = resp.GetWorkflowExecutionInfo()
		}
		if info.GetCloseTime() == nil || isContinuedAsNew(info) || isOpenExecution(info) {
			continue
		}
		if sample := info.GetCloseTime().AsTime().Sub(created[id]); sample > 0 {
			out = append(out, sample)
		}
	}
	return out, nil
}

// walkExecutions pages one query through the execution index, handing every
// record to visit.
//
// Running out of pages is a FAILURE, not a short answer. A truncated page of a
// list is visibly short; a percentile over a truncated sample looks like an
// answer and is not one, and a count that stopped early reads as an outage
// that did not happen.
func (r *TemporalRunReader) walkExecutions(
	ctx context.Context,
	w StatsWindow,
	query string,
	visit func(*workflowpb.WorkflowExecutionInfo),
) error {
	scoped := false
	if w.Namespace != "" && r.namespaceIndexed {
		query = fmt.Sprintf("%s AND %s", query, scopedNamespacePredicate(w.Namespace))
		scoped = true
	}
	// A scoped read also returns every run stamped with no namespace, of any
	// namespace, which the caller's memo filter drops: it is bounded as a
	// walk that filters, not as one the cluster scoped whole.
	pages := maxStatsPages
	if w.Namespace != "" {
		pages = maxStatsScanPages
	}
	var token []byte
	for page := 0; page < pages; page++ {
		response, err := r.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			PageSize:      statsPageSize,
			NextPageToken: token,
		})
		if err != nil {
			return fmt.Errorf("engine: read the cluster's run index: %w", err)
		}
		for _, info := range response.GetExecutions() {
			visit(info)
		}
		token = response.GetNextPageToken()
		if len(token) == 0 {
			return nil
		}
	}
	return fmt.Errorf(
		"engine: stats for namespace %q read %d pages of the execution index without "+
			"reaching the end, so any number computed from it would be a subset "+
			"presented as a total. Narrow the window with since/until%s",
		w.Namespace, pages, unindexedAdvice(scoped, w.Namespace))
}

// unindexedAdvice adds the fix an operator can act on when the namespace could
// not be pushed into the query and every other namespace's records had to be
// read and discarded.
func unindexedAdvice(scoped bool, namespace string) string {
	if scoped || namespace == "" {
		return ""
	}
	return ", or have the cluster index a run's namespace, so the read is scoped to it " +
		"instead of filtered: the engine provisions the index at boot and warns there if " +
		"it cannot (run_namespace_index, docs/DEPLOY.md)"
}

// executionDuration is how long one execution took, from its own record.
func executionDuration(info *workflowpb.WorkflowExecutionInfo) time.Duration {
	if d := info.GetExecutionDuration(); d != nil && d.AsDuration() > 0 {
		return d.AsDuration()
	}
	start, closed := info.GetStartTime(), info.GetCloseTime()
	if start == nil || closed == nil {
		return 0
	}
	return closed.AsTime().Sub(start.AsTime())
}

// inNamespace compares a run's namespace with the one asked for, resolving the
// built-in default on both sides. An empty filter matches everything.
func inNamespace(got, want string) bool {
	if want == "" {
		return true
	}
	return artifacts.ResolveNamespace(got) == artifacts.ResolveNamespace(want)
}

// runStartTime is when a listed run began, for ordering.
func runStartTime(run *orkstackv1.Run) time.Time {
	if ts := run.GetCreatedAt(); ts != nil {
		return ts.AsTime()
	}
	return time.Time{}
}

// statsTime renders a time bound the way the index's query language reads one.
func statsTime(t time.Time) string { return t.UTC().Format(statsTimeLayout) }

// OrkflowTally is one orkflow's record inside a window: how many of its runs
// finished, and how many of those failed.
type OrkflowTally struct {
	Failed int64
	Total  int64
}

// RunTally is what one keys-only scan of the archive index adds up.
//
// Every number in it comes from the KEY of an index object. No body is read,
// which is what makes the cost a function of how many runs finished rather
// than of how big they were.
type RunTally struct {
	// ByStatus counts finished runs by the status the key spells: lowercase
	// and unprefixed ("succeeded", "failed", "canceled").
	ByStatus map[string]int64
	// ByOrkflow counts each orkflow's finished and failed runs.
	ByOrkflow map[string]OrkflowTally
	// FinishedIDs is the id of every run the tally counted. A run the archive
	// holds has ended, and a run id names one run, so a reader of live runs
	// drops these: the cluster's index of executions reports a close a moment
	// after the archive holds the run, and for that moment the run would
	// otherwise be counted twice, finished and running.
	FinishedIDs map[string]struct{}
	// ResumedIDs is the id of each of them a resume ended up in this ending.
	ResumedIDs map[string]struct{}
	// ByBucket counts the same runs by status again, one map per bucket of a
	// series, in the order of the edges the tally was asked for. It is nil
	// for a tally asked for no series (TallyRuns), and every map is empty for
	// a bucket nothing finished in.
	ByBucket []map[string]int64
}

// Archive index statuses, as a key spells them.
const (
	StatusKeySucceeded = "succeeded"
	StatusKeyFailed    = "failed"
	StatusKeyCanceled  = "canceled"
	// StatusKeyRunning is not an archive status — nothing finished is running
	// — but it is the key the cluster's half of the answer fills in, and it is
	// named here so both halves spell it the same way.
	StatusKeyRunning = "running"
)

// Finished is how many runs the tally counted, whatever their outcome.
func (t RunTally) Finished() int64 {
	var total int64
	for _, count := range t.ByStatus {
		total += count
	}
	return total
}

// Succeeded is how many of them succeeded.
func (t RunTally) Succeeded() int64 { return t.ByStatus[StatusKeySucceeded] }

// TallyRunIndex folds index entries into a tally. It is pure over its input,
// so the aggregation is testable without a store of any kind.
func TallyRunIndex(entries []artifacts.RunIndexEntry) RunTally {
	tally := RunTally{
		ByStatus:    map[string]int64{},
		ByOrkflow:   map[string]OrkflowTally{},
		FinishedIDs: map[string]struct{}{},
	}
	for _, entry := range entries {
		tally.add(entry)
	}
	return tally
}

// add counts one index entry into the window half of a tally and returns the
// status it counted it under.
func (t *RunTally) add(entry artifacts.RunIndexEntry) string {
	status := artifacts.NormalizeRunStatus(entry.Status)
	t.ByStatus[status]++
	t.FinishedIDs[entry.RunID] = struct{}{}
	if entry.Scope > 0 {
		if t.ResumedIDs == nil {
			t.ResumedIDs = map[string]struct{}{}
		}
		t.ResumedIDs[entry.RunID] = struct{}{}
	}
	per := t.ByOrkflow[entry.Orkflow]
	per.Total++
	if status == StatusKeyFailed {
		per.Failed++
	}
	t.ByOrkflow[entry.Orkflow] = per
	return status
}

// tallyRunIndexSeries folds index entries into a tally AND a series, in one
// pass: every entry is counted in the window, as TallyRunIndex counts it, and
// again in the one bucket its time falls in. edges are the series' bounds,
// ascending — bucket i is [edges[i], edges[i+1]) — so the buckets tile
// [edges[0], edges[len-1]) and their counts sum to the window's exactly.
//
// An entry outside the edges is an error, not a run left out. The archive's
// scan bounds every entry to the window (artifacts.RunQuery.Matches), so one
// outside it is a store that answered loosely, and dropping it would draw a
// series that no longer adds up to the totals printed beside it.
func tallyRunIndexSeries(entries []artifacts.RunIndexEntry, edges []time.Time) (RunTally, error) {
	if len(edges) < 2 {
		return RunTally{}, fmt.Errorf("engine: a series needs at least two edges, got %d: %w",
			len(edges), ErrSeriesInconsistent)
	}
	for i := 1; i < len(edges); i++ {
		if !edges[i].After(edges[i-1]) {
			return RunTally{}, fmt.Errorf("engine: series edge %d (%s) is not after edge %d (%s): %w",
				i, edges[i].Format(time.RFC3339Nano), i-1, edges[i-1].Format(time.RFC3339Nano),
				ErrSeriesInconsistent)
		}
	}
	tally := TallyRunIndex(nil)
	tally.ByBucket = make([]map[string]int64, len(edges)-1)
	for i := range tally.ByBucket {
		tally.ByBucket[i] = map[string]int64{}
	}
	for _, entry := range entries {
		bucket, ok := BucketOf(edges, entry.Time)
		if !ok {
			return RunTally{}, fmt.Errorf(
				"engine: the archive index returned run %s created at %s, outside the window "+
					"[%s, %s) it was asked for: %w", entry.RunID, entry.Time.Format(time.RFC3339Nano),
				edges[0].Format(time.RFC3339Nano), edges[len(edges)-1].Format(time.RFC3339Nano),
				ErrSeriesInconsistent)
		}
		status := tally.add(entry)
		tally.ByBucket[bucket][status]++
	}
	return tally, nil
}

// BucketOf is the index of the bucket of edges that holds at — the i with
// edges[i] <= at < edges[i+1] — and false when at is outside them all. edges
// must be ascending.
func BucketOf(edges []time.Time, at time.Time) (int, bool) {
	if len(edges) < 2 || at.Before(edges[0]) || !at.Before(edges[len(edges)-1]) {
		return 0, false
	}
	// The first edge after at closes at's bucket.
	closing := sort.Search(len(edges), func(i int) bool { return edges[i].After(at) })
	return closing - 1, true
}

// TallyRuns counts the archived runs a query matches, reading INDEX KEYS ONLY.
//
// It is deliberately not ListRuns. That one fetches a body per run on the page
// so it can return whole runs; a tally needs no field a body holds, and
// fetching one would make a dashboard's cost scale with how much output its
// tasks produced. The query's Limit is ignored for the same reason: a total
// that stopped at a page size is not a total.
func (a *RunArchiver) TallyRuns(ctx context.Context, q ArchiveQuery) (RunTally, error) {
	if a == nil {
		// Not an empty tally. "No archive is configured" and "no run finished"
		// are opposite facts that would render identically, and the second is
		// the one a dashboard would believe. ListRuns may answer an absent
		// archive with an empty page — a list of nothing is still a list — but
		// a TOTAL of nothing is a claim, and this one cannot be made.
		return RunTally{}, ErrNoRunArchive
	}
	entries, err := a.archive.ListRuns(ctx, artifacts.RunQuery{
		Namespace: q.Namespace,
		Orkflow:   q.OrkflowName,
		Status:    archiveStatus(q.Status),
		Since:     q.Since,
		Until:     q.Until,
	})
	if err != nil {
		return RunTally{}, err
	}
	return TallyRunIndex(entries), nil
}

// TallyRunSeries is TallyRuns with a series: the same keys-only scan, folded
// once into the window's tally and into one tally per bucket of edges
// (tallyRunIndexSeries). The query's window must be the edges' span; it is
// passed separately so the scan is bounded by the same instants the buckets
// tile, and an edge list that does not span it is refused before any read.
func (a *RunArchiver) TallyRunSeries(ctx context.Context, q ArchiveQuery, edges []time.Time) (RunTally, error) {
	if a == nil {
		return RunTally{}, ErrNoRunArchive
	}
	if len(edges) < 2 || !edges[0].Equal(q.Since) || !edges[len(edges)-1].Equal(q.Until) {
		return RunTally{}, fmt.Errorf("engine: a series must span exactly the window it tallies: %w",
			ErrSeriesInconsistent)
	}
	entries, err := a.archive.ListRuns(ctx, artifacts.RunQuery{
		Namespace: q.Namespace,
		Orkflow:   q.OrkflowName,
		Status:    archiveStatus(q.Status),
		Since:     q.Since,
		Until:     q.Until,
	})
	if err != nil {
		return RunTally{}, err
	}
	return tallyRunIndexSeries(entries, edges)
}

// ListRunIndex is the failure breakdown's population: every FAILED index row
// a query's namespace, orkflow and window match, read out of KEYS only.
//
// It is how the breakdown learns WHICH runs failed before it reads any of
// them. Two of the query's fields are deliberately not honoured: Status is
// always FAILED, whatever the caller set, and Limit — whose convention on
// ArchiveQuery is "0 means a page" — is ignored along with Exhaustive,
// because a population that stopped at a page size is not a population. The
// breakdown bounds its cost by refusing an over-large population outright
// (api.FailureBreakdownMaxScan), never by reading part of one.
func (a *RunArchiver) ListRunIndex(ctx context.Context, q ArchiveQuery) ([]artifacts.RunIndexEntry, error) {
	if a == nil {
		// Not an empty population, on TallyRuns' terms: "no archive" and "no
		// run failed" are opposite facts that would render identically.
		return nil, ErrNoRunArchive
	}
	return a.archive.ListRuns(ctx, artifacts.RunQuery{
		Namespace: q.Namespace,
		Orkflow:   q.OrkflowName,
		Status:    archiveStatus(orkstackv1.Status_STATUS_FAILED),
		Since:     q.Since,
		Until:     q.Until,
		Limit:     0,
	})
}

// ListFinishedRunIndex is the flake index's population: every index row a
// query's namespace, orkflow and window match, WHATEVER its finished status —
// succeeded, failed and canceled — read out of KEYS only. It is the same set
// TallyRuns counts, so the flake index's runs_in_window equals GetStats'
// succeeded + failed + canceled for the same window.
//
// It is ListRunIndex's sibling rather than a change to it: ListRunIndex's
// contract is "always FAILED, whatever the caller set", and the failure
// breakdown relies on it. Here Status, Limit and Exhaustive are all ignored,
// for the same reason — a population narrowed or stopped at a page is not a
// population. The flake index bounds its cost by refusing an over-large
// population outright (api.FlakeIndexMaxScan), never by reading part of one.
func (a *RunArchiver) ListFinishedRunIndex(ctx context.Context, q ArchiveQuery) ([]artifacts.RunIndexEntry, error) {
	if a == nil {
		return nil, ErrNoRunArchive
	}
	return a.archive.ListRuns(ctx, artifacts.RunQuery{
		Namespace: q.Namespace,
		Orkflow:   q.OrkflowName,
		Status:    archiveStatus(orkstackv1.Status_STATUS_UNSPECIFIED),
		Since:     q.Since,
		Until:     q.Until,
		Limit:     0,
	})
}

// PercentileDuration returns the p-th percentile of an ASCENDING sample by
// nearest rank: the smallest value at or above p per cent of the samples.
//
// Nearest rank rather than an interpolating variant because every value it
// can return is a duration some run actually took. An interpolated p95 of two
// runs is a number no run ever produced, which is a poor thing to page someone
// about. An empty sample has no percentile and reports zero; callers gate on
// the sample count rather than reading that zero as "instant".
func PercentileDuration(ascending []time.Duration, p int) time.Duration {
	rank := NearestRank(len(ascending), p)
	if rank == 0 {
		return 0
	}
	return ascending[rank-1]
}

// releaseRunsQuery is the run index predicate for runs executing on one
// release (docs/DEPLOY.md §3). RunWorkflow only: the idempotency claim is
// AutoUpgrade and holds no release; a schedule's fire workflow lives exactly
// as long as the run it starts and is not a run.
//
// It names no ExecutionStatus: liveRunCount and the listing add the live-run
// predicate, so a chain caught between its two records — visible only as its
// ContinuedAsNew record — still counts on its release, and a release whose
// count is its drain authority never reads a live chain as gone.
func releaseRunsQuery(indexedVersion string) string {
	return fmt.Sprintf("WorkflowType = %q AND %s = %q",
		RunWorkflowType, task.SearchAttrDeploymentVersion, indexedVersion)
}

// ReleaseEventSources counts the open workflows of event sources pinned to
// one release, from the cluster's index, as a release's runs are counted.
func (r *TemporalRunReader) ReleaseEventSources(ctx context.Context, deployment, buildID string) (int64, error) {
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, err
	}
	n, err := r.countAll(ctx, fmt.Sprintf("WorkflowType = %q AND %s = %q AND %s", SourceWorkflowType,
		task.SearchAttrDeploymentVersion, indexed, openExecutionsPredicate()))
	if err != nil {
		return 0, fmt.Errorf("engine: count the event sources on release %s: %w", buildID, err)
	}
	return n, nil
}

// ReleaseResumableRuns counts the failed runs pinned to one release that the
// cluster still holds, child runs among them: no more than these could be
// resumed, and stopping it ends that. It is one count, less the failures a
// resume set aside, which only marked runs have.
func (r *TemporalRunReader) ReleaseResumableRuns(ctx context.Context, deployment, buildID string) (int64, error) {
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, err
	}
	failed := fmt.Sprintf("%s AND ExecutionStatus = %q", releaseRunsQuery(indexed), "Failed")
	n, err := r.countAll(ctx, failed)
	if err != nil {
		return 0, fmt.Errorf("engine: count the resumable runs of release %s: %w", buildID, err)
	}
	if n == 0 || r.endings == nil {
		return n, nil
	}
	marked, err := r.endings.ResumedRuns(ctx)
	if err != nil {
		return 0, fmt.Errorf("engine: count the resumable runs of release %s: %w", buildID, err)
	}
	ids := slices.Sorted(maps.Keys(marked))
	records := map[string][]string{}
	err = r.eachRecordOf(ctx, failed, ids, func(info *workflowpb.WorkflowExecutionInfo) {
		id := info.GetExecution().GetWorkflowId()
		records[id] = append(records[id], info.GetExecution().GetRunId())
	})
	if err != nil {
		return 0, fmt.Errorf("engine: count the resumable runs of release %s: %w", buildID, err)
	}
	latest, err := r.listChainRecords(ctx, slices.Sorted(maps.Keys(records)))
	if err != nil {
		return 0, fmt.Errorf("engine: count the resumable runs of release %s: %w", buildID, err)
	}
	for id, executions := range records {
		for _, execution := range executions {
			if newest, ok := latest[id]; ok && newest.GetExecution().GetRunId() != execution {
				n--
			}
		}
	}
	return max(n, 0), nil
}

// ReleaseRuns counts the runs executing on one release (liveRunCount: at
// most two CountWorkflow calls, plus a settling of chains that switched in
// the last hour) and lists the newest `limit` (one ListWorkflow page of that
// size, deduplicated by workflow id and settled), each through listedRun. The
// index is deployment-wide on purpose: a release carries runs of every
// namespace.
// ReleasePausedRuns counts the live runs on one release whose
// OrkflowRunPaused is "true": what keeps a release from draining for as long
// as their pauses last. Where the cluster does not index paused runs it asks
// nothing and answers ok false.
func (r *TemporalRunReader) ReleasePausedRuns(ctx context.Context, deployment, buildID string) (int64, bool, error) {
	if !r.pausedIndexed {
		return 0, false, nil
	}
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, false, err
	}
	base := fmt.Sprintf("%s AND %s = %q", releaseRunsQuery(indexed), task.SearchAttrOrkflowRunPaused, "true")
	n, err := r.liveRunCount(ctx, base, 0)
	if err != nil {
		return 0, false, fmt.Errorf("engine: count the paused runs on release %s: %w", buildID, err)
	}
	return n, true, nil
}

// ReleaseQueuedRuns counts the live runs on one release waiting in a
// concurrency limit's line (OrkflowRunQueued "true"): each keeps its release
// from draining for up to its queue_timeout. Where the cluster does not index
// them it asks nothing and answers ok false.
func (r *TemporalRunReader) ReleaseQueuedRuns(ctx context.Context, deployment, buildID string) (int64, bool, error) {
	if !r.queuedIndexed {
		return 0, false, nil
	}
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, false, err
	}
	base := fmt.Sprintf("%s AND %s = %q", releaseRunsQuery(indexed), task.SearchAttrOrkflowRunQueued, "true")
	n, err := r.liveRunCount(ctx, base, 0)
	if err != nil {
		return 0, false, fmt.Errorf("engine: count the queued runs on release %s: %w", buildID, err)
	}
	return n, true, nil
}

// ReleaseIdentityRuns counts the live runs on one release that use task
// identity (OrkflowResultsRecorded "true", stamped at submit on every run of a
// tree that holds one): what a rollback to a release that cannot carry them
// would strand. Where the cluster does not index the mark it asks nothing and
// answers ok false, never a 0.
func (r *TemporalRunReader) ReleaseIdentityRuns(ctx context.Context, deployment, buildID string) (int64, bool, error) {
	if !r.resultsRecordedIndexed {
		return 0, false, nil
	}
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, false, err
	}
	n, err := r.liveRunCount(ctx, releaseRunsQuery(indexed)+identityRunsPredicate(), 0)
	if err != nil {
		return 0, false, fmt.Errorf("engine: count the runs that use task identity on release %s: %w", buildID, err)
	}
	return n, true, nil
}

// RunningIdentityRuns counts every live run that uses task identity, on any
// release or none; ok is false where the cluster does not index the mark.
func (r *TemporalRunReader) RunningIdentityRuns(ctx context.Context) (int64, bool, error) {
	if !r.resultsRecordedIndexed {
		return 0, false, nil
	}
	n, err := r.liveRunCount(ctx, fmt.Sprintf("WorkflowType = %q", RunWorkflowType)+identityRunsPredicate(), 0)
	if err != nil {
		return 0, false, fmt.Errorf("engine: count the runs that use task identity: %w", err)
	}
	return n, true, nil
}

// identityRunsPredicate keeps the runs whose results the engine records.
func identityRunsPredicate() string {
	return fmt.Sprintf(" AND %s = %q", task.SearchAttrOrkflowResultsRecorded, "true")
}

// ReleaseEncryptedRuns counts the live runs on one release whose payloads are
// encrypted (OrkflowPayloadEngineKey present, stamped at submit): what a
// rollback to a release whose engines cannot read them would strand. Where the
// cluster does not index the attribute it asks nothing and answers ok false,
// never a 0.
func (r *TemporalRunReader) ReleaseEncryptedRuns(ctx context.Context, deployment, buildID string) (int64, bool, error) {
	switch mode, err := r.encryptedRunsMode(ctx); {
	case err != nil:
		return 0, false, err
	case mode == encryptedRunsUnknown:
		return 0, false, nil
	case mode == encryptedRunsNone:
		return 0, true, nil
	}
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, false, err
	}
	n, err := r.liveRunCount(ctx, releaseRunsQuery(indexed)+encryptedRunsPredicate(), 0)
	if err != nil {
		return 0, false, fmt.Errorf("engine: count the runs with encrypted payloads on release %s: %w", buildID, err)
	}
	return n, true, nil
}

// RunningEncryptedRuns counts every live run whose payloads are encrypted, on
// any release or none; ok is false where the cluster does not index the
// attribute.
func (r *TemporalRunReader) RunningEncryptedRuns(ctx context.Context) (int64, bool, error) {
	switch mode, err := r.encryptedRunsMode(ctx); {
	case err != nil:
		return 0, false, err
	case mode == encryptedRunsUnknown:
		return 0, false, nil
	case mode == encryptedRunsNone:
		return 0, true, nil
	}
	n, err := r.liveRunCount(ctx, fmt.Sprintf("WorkflowType = %q", RunWorkflowType)+encryptedRunsPredicate(), 0)
	if err != nil {
		return 0, false, fmt.Errorf("engine: count the runs with encrypted payloads: %w", err)
	}
	return n, true, nil
}

// encryptedRunsModeKind is what the engine knows of a count of the runs with
// encrypted payloads before it asks the index.
type encryptedRunsModeKind int

const (
	// encryptedRunsUnknown: the cluster's index cannot be used and nothing
	// says no such run exists; the count is not taken.
	encryptedRunsUnknown encryptedRunsModeKind = iota
	// encryptedRunsNone: the cluster does not have the attribute, so no run
	// can carry it; the count is 0 and needs no query.
	encryptedRunsNone
	// encryptedRunsIndexed: the index is asked.
	encryptedRunsIndexed
)

// encryptedRunsMode is how a count of the runs with encrypted payloads is
// answered. An engine that registered the attribute at boot asks the index.
// One that did not (payload encryption off) asks the cluster, when it has a
// probe, whether another engine has the attribute now: absent, no run can
// carry it; present, the index is asked; unanswered or with no probe, the
// count is unknown, never 0.
func (r *TemporalRunReader) encryptedRunsMode(ctx context.Context) (encryptedRunsModeKind, error) {
	if r.payloadEngineKeyIndexed {
		return encryptedRunsIndexed, nil
	}
	if r.payloadEngineKeyProbe == nil {
		return encryptedRunsUnknown, nil
	}
	present, err := r.probePayloadEngineKey(ctx)
	if err != nil {
		return encryptedRunsUnknown, fmt.Errorf("engine: ask whether the cluster indexes runs with encrypted payloads: %w", err)
	}
	if !present {
		return encryptedRunsNone, nil
	}
	return encryptedRunsIndexed, nil
}

// payloadProbeTTL is how long the probe's answer is kept. It decides no
// workflow command: only whether a count asks the index or answers 0.
const payloadProbeTTL = 15 * time.Second

// probePayloadEngineKey is the probe's answer, asked of the cluster at most
// once in payloadProbeTTL. An error is returned and never kept.
func (r *TemporalRunReader) probePayloadEngineKey(ctx context.Context) (bool, error) {
	r.payloadProbeMu.Lock()
	defer r.payloadProbeMu.Unlock()
	now := r.clock()
	if r.payloadProbed && now.Before(r.payloadProbeUntil) {
		return r.payloadProbePres, nil
	}
	present, err := r.payloadEngineKeyProbe(ctx)
	if err != nil {
		r.payloadProbed = false
		return false, err
	}
	r.payloadProbed, r.payloadProbePres, r.payloadProbeUntil = true, present, now.Add(payloadProbeTTL)
	return present, nil
}

// encryptedRunsPredicate keeps the runs that carry the id of the engines'
// payload key, which only a run with encrypted payloads is given.
func encryptedRunsPredicate() string {
	return fmt.Sprintf(" AND %s IS NOT NULL", task.SearchAttrOrkflowPayloadEngineKey)
}

func (r *TemporalRunReader) ReleaseRuns(ctx context.Context, deployment, buildID string, limit int) (int64, []*orkstackv1.Run, error) {
	indexed, err := task.IndexedVersion(deployment, buildID)
	if err != nil {
		return 0, nil, err
	}
	base := releaseRunsQuery(indexed)
	count, err := r.liveRunCount(ctx, base, 0)
	if err != nil {
		return 0, nil, fmt.Errorf("engine: count the runs on release %s: %w", buildID, err)
	}
	runs := []*orkstackv1.Run{}
	if limit > 0 && count > 0 {
		listed, err := r.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:    base + " AND " + liveRunPredicate(r.clock()),
			PageSize: int32(limit),
		})
		if err != nil {
			return 0, nil, fmt.Errorf("engine: list the runs on release %s: %w", buildID, err)
		}
		records, _, err := r.resolveChains(ctx, listed.GetExecutions())
		if err != nil {
			return 0, nil, fmt.Errorf("engine: list the runs on release %s: %w", buildID, err)
		}
		for _, info := range records {
			runs = append(runs, r.listedRun(info))
		}
		sort.SliceStable(runs, func(i, j int) bool {
			return runStartTime(runs[i]).After(runStartTime(runs[j]))
		})
		if len(runs) > limit {
			runs = runs[:limit]
		}
	}
	return count, runs, nil
}

// RunningRuns counts every executing run, on any release or none — the
// population runningExecutions lists, a chain once (liveRunCount).
func (r *TemporalRunReader) RunningRuns(ctx context.Context) (int64, error) {
	count, err := r.liveRunCount(ctx, fmt.Sprintf("WorkflowType = %q", RunWorkflowType), 0)
	if err != nil {
		return 0, fmt.Errorf("engine: count the runs in flight: %w", err)
	}
	return count, nil
}

// PausedNamespace is one namespace's paused runs, as the paused-run census
// reads them: how many, and the soonest instant an own pause ends (zero when
// none of them has an own pause, only a parent's).
type PausedNamespace struct {
	Count   int64
	Soonest time.Time
}

// PausedRuns reads every live paused run's record, deployment-wide, and
// groups them by namespace: the census behind ork.runs.paused. Where the
// cluster does not index paused runs it asks nothing and answers none. A
// run between two records is one run (dedupeChains).
func (r *TemporalRunReader) PausedRuns(ctx context.Context) (map[string]PausedNamespace, error) {
	out := map[string]PausedNamespace{}
	if !r.pausedIndexed {
		return out, nil
	}
	query := fmt.Sprintf("WorkflowType = %q AND %s AND %s = %q",
		RunWorkflowType, liveRunPredicate(r.clock()), task.SearchAttrOrkflowRunPaused, "true")
	var records []*workflowpb.WorkflowExecutionInfo
	if err := r.listAll(ctx, query, func(info *workflowpb.WorkflowExecutionInfo) {
		records = append(records, info)
	}); err != nil {
		return nil, fmt.Errorf("engine: list the paused runs: %w", err)
	}
	for _, info := range dedupeChains(records) {
		if r.listedRun(info).GetStatus() != orkstackv1.Status_STATUS_PAUSED {
			continue
		}
		ns := artifacts.ResolveNamespace(r.memoString(info.GetMemo(), MemoNamespace))
		entry := out[ns]
		entry.Count++
		if at, ok := r.memoTime(info.GetMemo(), MemoPauseExpiresAt); ok && (entry.Soonest.IsZero() || at.Before(entry.Soonest)) {
			entry.Soonest = at
		}
		out[ns] = entry
	}
	return out, nil
}

// RunsUnderPayloadEngineKey counts the live runs sealed under one key of the
// engines (OrkflowPayloadEngineKey = the key's id), on any release: what a
// key can leave payload_encryption.engine_key_files only after. A chain is
// counted once (liveRunCount). The caller asks only where the cluster indexes
// the attribute.
func (r *TemporalRunReader) RunsUnderPayloadEngineKey(ctx context.Context, engineKeyID string) (int64, error) {
	query := fmt.Sprintf("WorkflowType = %q AND %s = %q", RunWorkflowType, task.SearchAttrOrkflowPayloadEngineKey, engineKeyID)
	n, err := r.liveRunCount(ctx, query, 0)
	if err != nil {
		return 0, fmt.Errorf("engine: count the runs sealed under payload key %s: %w", engineKeyID, err)
	}
	return n, nil
}
