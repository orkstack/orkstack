package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The reads submit's key and line checks make (E88 §3.6, §7.1 steps 5-7,
// and the count a max_running refusal names). Each is a lock-free read of
// the cluster, best-effort by a bounded overshoot, as max_running is: the
// gate itself is what holds a limit strictly.

// More submit refusals of a concurrency limit (§7.1): a line or a
// namespace's queued runs at their bound, and a namespace at its bound of
// active keys. Both are ResourceExhausted.
const (
	ConcurrencyQueueFullCode     = "CONCURRENCY_QUEUE_FULL"
	ConcurrencyKeysExhaustedCode = "CONCURRENCY_KEYS_EXHAUSTED"
)

// GateLine is a gate's answer to submit: how many runs and tasks hold its
// key and how many wait. Present is false when no gate runs for the key,
// which is a key that nothing holds or waits for.
type GateLine struct {
	Present bool
	Holders int
	Queued  int
	// QueuedReplace is how many of the queued entries arrived with replace:
	// those a replace arrival removes before it joins the line (§6.2).
	QueuedReplace int

	// What GetRun reads to say where a queued run stands (LiveQueued):
	// the line in order, run-level and task-level entries alike; the runs
	// holding a slot, each once, earliest granted first, and those of them a liveness
	// pass found stalled; and whether the gate is rebuilding its record,
	// and since when a rebuild has been failing (zero when it is not).
	Line                []GateLineEntry
	HolderRuns          []string
	StalledRuns         []string
	Rebuilding          bool
	RebuildFailingSince time.Time
}

// GateLineEntry is one place in a gate's line.
type GateLineEntry struct {
	Run      string
	RunLevel bool // the run's own slot, not one of its tasks'
}

// ConcurrencyAdmissionReader is what submit reads of the cluster for a
// limit. A read that cannot be made is an error, never zero.
type ConcurrencyAdmissionReader interface {
	// ActiveGates counts the namespace's active gates (§3.6).
	ActiveGates(ctx context.Context, namespace string) (int64, error)
	// QueuedRuns counts the namespace's runs waiting in a line (§7.1 step
	// 1 and step 7), composed children included: they carry the attribute
	// too.
	QueuedRuns(ctx context.Context, namespace string) (int64, error)
	// GateLine is one gate's line, by its state query.
	GateLine(ctx context.Context, gateID string) (GateLine, error)
	// OpenGates counts every running gate of the deployment: a key with
	// runs holding or waiting, or lingering empty. A release refuses a
	// target whose engines cannot hold limits while it is above zero.
	OpenGates(ctx context.Context) (int64, error)
	// ClosedRuns is those of runs the cluster reports ended, or no longer
	// has: holders a full key still counts that free it once the gate
	// checks them.
	ClosedRuns(ctx context.Context, runs []string) ([]string, error)
	// WaitingRuns is those of runs that wait in a line now; a run the cluster
	// no longer has, or that has ended, waits for nothing. The runs found are
	// returned beside the error of any that could not be described.
	WaitingRuns(ctx context.Context, runs []string) ([]string, error)
	// Verify asks the gate to check its holders now.
	Verify(ctx context.Context, gateID string) error
	// Gates lists a namespace's open gates a page at a time, each read
	// from its own state; a gate that does not answer is listed, not
	// answering (ConcurrencyService).
	Gates(ctx context.Context, namespace string, pageSize int, token []byte) ([]GateView, []byte, error)
	// Gate reads one gate; present is false when no gate runs for it.
	Gate(ctx context.Context, gateID string) (view GateView, present bool, err error)
}

// TemporalConcurrencyReader reads the cluster for submit's checks.
type TemporalConcurrencyReader struct {
	client       client.Client
	queryTimeout time.Duration
}

// NewTemporalConcurrencyReader reads through c; a state query or a count
// waits at most queryTimeout (the census's bound when zero).
func NewTemporalConcurrencyReader(c client.Client, queryTimeout time.Duration) *TemporalConcurrencyReader {
	if queryTimeout <= 0 {
		queryTimeout = censusQueryTimeout
	}
	return &TemporalConcurrencyReader{client: c, queryTimeout: queryTimeout}
}

// ActiveGates is CountWorkflow over the namespace's active gates.
func (r *TemporalConcurrencyReader) ActiveGates(ctx context.Context, namespace string) (int64, error) {
	return r.count(ctx, activeGatesQuery(namespace))
}

// QueuedRuns is CountWorkflow over the namespace's running runs that wait
// in a line.
func (r *TemporalConcurrencyReader) QueuedRuns(ctx context.Context, namespace string) (int64, error) {
	return r.count(ctx, queuedRunsQuery(namespace))
}

// OpenGates is CountWorkflow over every running gate.
func (r *TemporalConcurrencyReader) OpenGates(ctx context.Context) (int64, error) {
	return r.count(ctx, openGatesQuery())
}

func openGatesQuery() string {
	return fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = %q", ConcurrencyGateWorkflowType, "Running")
}

func activeGatesQuery(namespace string) string {
	return fmt.Sprintf("WorkflowType = %q AND %s = %q AND %s = %q AND ExecutionStatus = %q",
		ConcurrencyGateWorkflowType, task.SearchAttrOrkflowNamespace, artifacts.ResolveNamespace(namespace),
		task.SearchAttrOrkflowGatePhase, gatePhaseActive, "Running")
}

func queuedRunsQuery(namespace string) string {
	return fmt.Sprintf("WorkflowType = %q AND %s = %q AND %s = %q AND ExecutionStatus = %q",
		RunWorkflowType, task.SearchAttrOrkflowNamespace, artifacts.ResolveNamespace(namespace),
		task.SearchAttrOrkflowRunQueued, "true", "Running")
}

func (r *TemporalConcurrencyReader) count(ctx context.Context, query string) (int64, error) {
	// Bounded as the state query is: a slow index refuses the submit
	// unavailable rather than holding it.
	cctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	response, err := r.client.CountWorkflow(cctx, &workflowservice.CountWorkflowExecutionsRequest{Query: query})
	if err != nil {
		return 0, fmt.Errorf("engine: count the cluster's index for a concurrency limit: %w", err)
	}
	return response.GetCount(), nil
}

// ClosedRuns describes each run, within one query timeout for them all; a
// run the cluster no longer has is closed.
func (r *TemporalConcurrencyReader) ClosedRuns(ctx context.Context, runs []string) ([]string, error) {
	dctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	var closed []string
	for _, run := range runs {
		described, err := r.client.DescribeWorkflow(dctx, run, "")
		var missing *serviceerror.NotFound
		switch {
		case errors.As(err, &missing):
			closed = append(closed, run)
		case err != nil:
			return nil, fmt.Errorf("engine: describe run %s, which holds a concurrency slot: %w", run, err)
		case described == nil || described.RawResponse.GetWorkflowExecutionInfo() == nil:
			return nil, fmt.Errorf("engine: describe run %s, which holds a concurrency slot: the cluster returned no execution", run)
		case described.RawResponse.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
			closed = append(closed, run)
		}
	}
	return closed, nil
}

// WaitingRuns describes each run, all at once, within one query timeout for
// them all.
func (r *TemporalConcurrencyReader) WaitingRuns(ctx context.Context, runs []string) ([]string, error) {
	dctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	waiting, errs := make([]bool, len(runs)), make([]error, len(runs))
	var wg sync.WaitGroup
	for i, run := range runs {
		wg.Go(func() {
			described, err := r.client.DescribeWorkflow(dctx, run, "")
			var missing *serviceerror.NotFound
			switch {
			case errors.As(err, &missing):
			case err != nil:
				errs[i] = fmt.Errorf("engine: describe run %s, which may wait for a concurrency slot: %w", run, err)
			case described == nil || described.RawResponse.GetWorkflowExecutionInfo() == nil:
				errs[i] = fmt.Errorf("engine: describe run %s, which may wait for a concurrency slot: the cluster returned no execution", run)
			default:
				waiting[i] = runWaits(described.RawResponse.GetWorkflowExecutionInfo())
			}
		})
	}
	wg.Wait()
	var out []string
	for i, run := range runs {
		if waiting[i] {
			out = append(out, run)
		}
	}
	return out, errors.Join(errs...)
}

// runWaits reports that a running execution says it waits in a line.
func runWaits(info *workflowpb.WorkflowExecutionInfo) bool {
	p := info.GetSearchAttributes().GetIndexedFields()[task.SearchAttrOrkflowRunQueued]
	if p == nil || info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return false
	}
	var queued string
	return converter.GetDefaultDataConverter().FromPayload(p, &queued) == nil && queued == "true"
}

// Verify signals the gate to run a check pass.
func (r *TemporalConcurrencyReader) Verify(ctx context.Context, gateID string) error {
	sctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	if err := r.client.SignalWorkflow(sctx, gateID, "", GateSignalVerify, nil); err != nil {
		return fmt.Errorf("engine: ask the concurrency limit %s to check its holders: %w", gateID, err)
	}
	return nil
}

// GateLine queries the gate's state; a gate id with no execution is no
// line.
func (r *TemporalConcurrencyReader) GateLine(ctx context.Context, gateID string) (GateLine, error) {
	qctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	value, err := r.client.QueryWorkflow(qctx, gateID, "", GateQueryState)
	var missing *serviceerror.NotFound
	switch {
	case errors.As(err, &missing):
		return GateLine{}, nil
	case err != nil:
		return GateLine{}, fmt.Errorf("engine: ask the concurrency limit %s for its line: %w", gateID, err)
	}
	var view GateStateView
	if err := value.Get(&view); err != nil {
		return GateLine{}, fmt.Errorf("engine: read the concurrency limit %s's line: %w", gateID, err)
	}
	return gateLineOf(view.State), nil
}

// gateLineOf reads a gate's state as GateLine.
func gateLineOf(g gateState) GateLine {
	line := GateLine{Present: true, Holders: len(g.Holders), Queued: len(g.Queue)}
	// The line's order: the superseding group first (§6.1), each part by
	// arrival, then the gate's sequence.
	queue := slices.Clone(g.Queue)
	slices.SortStableFunc(queue, func(a, b gateEntry) int {
		switch {
		case a.Superseding != b.Superseding:
			if a.Superseding {
				return -1
			}
			return 1
		case a.before(b.ArrivedAt, b.Seq):
			return -1
		case b.before(a.ArrivedAt, a.Seq):
			return 1
		}
		return 0
	})
	for _, e := range queue {
		line.Line = append(line.Line, GateLineEntry{Run: e.Run, RunLevel: e.TaskIx == gateRunLevel})
		if e.Strategy == gateStrategyReplace {
			line.QueuedReplace++
		}
	}
	// A run holds as many entries as it has slots of the key (its own and
	// its tasks'); it is named once, where it was first granted.
	holders := slices.Clone(g.Holders)
	slices.SortStableFunc(holders, func(a, b gateEntry) int { return a.GrantedAt.Compare(b.GrantedAt) })
	for _, e := range holders {
		if !slices.Contains(line.HolderRuns, e.Run) {
			line.HolderRuns = append(line.HolderRuns, e.Run)
		}
		if e.Stalled && !slices.Contains(line.StalledRuns, e.Run) {
			line.StalledRuns = append(line.StalledRuns, e.Run)
		}
	}
	// Every state but none is a rebuild not yet done, a newer release's too.
	line.Rebuilding = g.Rebuild.State != gateRebuildNone
	if g.Rebuild.State == gateRebuildFailing {
		line.RebuildFailingSince = g.Rebuild.Since
	}
	return line
}
