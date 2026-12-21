//go:build integration

package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// sizeRefusingStore answers the writes it is told to with the store's own
// too-large refusal, as artifacts' write bounds do for an object over 512 MiB,
// and passes the rest to the real object store. The refusal is the real error
// (artifacts.ErrObjectTooLarge); only the size that causes it is not built.
type sizeRefusingStore struct {
	engine.SnapshotStore
	continuations bool // refuse WriteContinuation
	snapshotAt    int64
	runID         string
	refused       atomic.Int64
}

func (r *sizeRefusingStore) WriteContinuation(ctx context.Context, namespace, runID string, generation int64, kind string, data []byte) (string, error) {
	if r.continuations {
		r.refused.Add(1)
		return "", fmt.Errorf("artifacts: continuation object is %d bytes, over the %d-byte ceiling: %w", len(data), 512<<20, artifacts.ErrObjectTooLarge)
	}
	return r.SnapshotStore.WriteContinuation(ctx, namespace, runID, generation, kind, data)
}

func (r *sizeRefusingStore) WriteSnapshot(ctx context.Context, namespace, runID string, sequence int64, data []byte) (string, error) {
	if r.snapshotAt != 0 && sequence == r.snapshotAt && runID == r.runID {
		r.refused.Add(1)
		return "", fmt.Errorf("artifacts: snapshot s3://bucket/snapshots/%s/%d.pb is %d bytes, over the ceiling: %w", runID, sequence, len(data), artifacts.ErrObjectTooLarge)
	}
	return r.SnapshotStore.WriteSnapshot(ctx, namespace, runID, sequence, data)
}

func (r *sizeRefusingStore) WriteSnapshotVersion(ctx context.Context, namespace, runID string, sequence int64, data []byte) (string, string, error) {
	if r.snapshotAt != 0 && sequence == r.snapshotAt && runID == r.runID {
		r.refused.Add(1)
		return "", "", fmt.Errorf("artifacts: snapshot s3://bucket/snapshots/%s/%d.pb is %d bytes, over the ceiling: %w", runID, sequence, len(data), artifacts.ErrObjectTooLarge)
	}
	return r.SnapshotStore.WriteSnapshotVersion(ctx, namespace, runID, sequence, data)
}

// A switch whose saved state the store refuses as too large does not fail the
// run: it carries on in its current history, finishes, and never starts a
// second generation.
func TestIntegration_ARefusedSwitchWriteLetsTheRunCarryOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	refusing := &sizeRefusingStore{continuations: true}
	canStackSnapshotWrap = func(inner engine.SnapshotStore) engine.SnapshotStore {
		refusing.SnapshotStore = inner
		return refusing
	}
	s := startCANStack(t, ctx, "e122c-switch", false, canFixtureBehavior)
	canStackSnapshotWrap = nil

	budget := engine.DefaultContinuationBudget(50, 1<<20, time.Minute)
	// Any other failed write is tried again once the run has grown by its retry
	// spacing; with the spacing at one event, a refusal that were treated like
	// that would be asked again as soon as the run moves.
	budget.RetryEvents, budget.RetryBytes = 1, 1
	plan := s.plan(400, &budget)
	limit := engine.DefaultInFlightLimit(16)
	plan.InFlight = &limit
	runID := fmt.Sprintf("ork-e122c-sw-%d", time.Now().UnixNano())
	must.OKf(t, s.starter.StartRun(ctx, runID, compile(t, canFixtureDocument()), nil, plan), "StartRun")
	// The run waits at its await with nothing in flight, past its budget: the
	// switch is attempted there and refused.
	must.OKf(t, s.waitIdle(runID, 90*time.Second), "the run went idle")
	deadline := time.Now().Add(60 * time.Second)
	for refusing.refused.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the switch never tried to write its saved state; the test proves nothing")
		}
		time.Sleep(100 * time.Millisecond)
	}
	must.OKf(t, s.starter.SignalAwait(ctx, runID, completion("approve", `{"approved":true}`, "e122c")), "resolve approve")
	if err := s.client.GetWorkflow(ctx, runID, "").Get(ctx, nil); err != nil {
		t.Fatalf("the run failed for a refused switch write: %v", err)
	}
	described, err := describeExecution(s.client, ctx, runID, "")
	must.OK(t, err)
	chain := s.chainOf(runID, described.GetWorkflowExecutionInfo().GetExecution().GetRunId())
	if len(chain) != 1 {
		t.Fatalf("%d generations; a refused switch must leave the run in its one history", len(chain))
	}
	run, err := s.reader.GetRun(ctx, runID)
	must.OK(t, err)
	if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("GetRun = %s, want SUCCEEDED", run.GetStatus())
	}
	if n := refusing.refused.Load(); n != 1 {
		t.Fatalf("the switch wrote its saved state %d times; a size refusal is permanent and must be tried once", n)
	}
}

// An event snapshot the store refuses as too large ends the run explicitly,
// in the run's words: the error is permanent (never retried), says the run's
// saved state is larger than the store can read back, and names no storage
// location.
func TestIntegration_ARefusedEventSnapshotEndsTheRunExplicitly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	runID := fmt.Sprintf("ork-e122c-ev-%d", time.Now().UnixNano())
	refusing := &sizeRefusingStore{snapshotAt: 2, runID: runID}
	canStackSnapshotWrap = func(inner engine.SnapshotStore) engine.SnapshotStore {
		refusing.SnapshotStore = inner
		return refusing
	}
	s := startCANStack(t, ctx, "e122c-event", false, canFixtureBehavior)
	canStackSnapshotWrap = nil

	budget := engine.DefaultContinuationBudget(5000, 1<<20, time.Minute)
	plan := s.plan(10000, &budget)
	must.OKf(t, s.starter.StartRun(ctx, runID, compile(t, canFixtureDocument()), nil, plan), "StartRun")
	err := s.client.GetWorkflow(ctx, runID, "").Get(ctx, nil)
	if err == nil {
		t.Fatal("the run succeeded though its snapshot was refused")
	}
	if refusing.refused.Load() == 0 {
		t.Fatalf("the snapshot was never refused (run ended %v); the test proves nothing", err)
	}
	var app *temporal.ApplicationError
	text := err.Error()
	for e := err; e != nil; e = errors.Unwrap(e) {
		if errors.As(e, &app) {
			text += " " + app.Error()
		}
	}
	if strings.Contains(text, "s3://") || strings.Contains(text, "bucket/") {
		t.Fatalf("the ending names a storage location: %s", text)
	}
	if !strings.Contains(text, "larger than the store can read back") {
		t.Fatalf("the ending does not say the saved state is too large: %s", text)
	}
	if n := refusing.refused.Load(); n != 1 {
		t.Fatalf("the refused snapshot was written %d times; a size refusal is permanent and must not be retried", n)
	}
	run, rerr := s.reader.GetRun(ctx, runID)
	must.OK(t, rerr)
	if got := run.GetError(); run.GetStatus() != orkstackv1.Status_STATUS_FAILED || got.GetCode() != engine.RunStateTooLargeCode || got.GetDetails() != "" {
		t.Fatalf("GetRun = %s %v; want FAILED %s naming no task", run.GetStatus(), got, engine.RunStateTooLargeCode)
	}
}
