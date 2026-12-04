package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.temporal.io/sdk/converter"

	"github.com/orkstack/orkstack/internal/task"
)

// A release's open runs whose payloads are encrypted are counted by the
// attribute submit stamps on them, present, with the release's version
// predicate; the deployment's are the same count with none. Where the cluster
// does not index the attribute nothing is asked and the answer says so: never
// a 0 that would let a rollback through.
func TestEncryptedRuns_CountedByTheEngineKeyOnlyWhereIndexed(t *testing.T) {
	ctx := context.Background()
	mark := fmt.Sprintf(" AND %s IS NOT NULL", task.SearchAttrOrkflowPayloadEngineKey)

	t.Run("unindexed asks nothing", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 3}
		reader := newRunReader(index, converter.GetDefaultDataConverter())
		if n, ok, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1"); err != nil || ok || n != 0 {
			t.Fatalf("ReleaseEncryptedRuns = %d, %t, %v; want 0, false, nil", n, ok, err)
		}
		if n, ok, err := reader.RunningEncryptedRuns(ctx); err != nil || ok || n != 0 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 0, false, nil", n, ok, err)
		}
		if len(index.counts) != 0 {
			t.Fatalf("asked %q", index.counts)
		}
	})

	t.Run("a release's", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 3}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).WithPayloadEngineKeyIndex(true)
		n, ok, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1")
		if err != nil || !ok || n != 3 {
			t.Fatalf("ReleaseEncryptedRuns = %d, %t, %v; want 3, true, nil", n, ok, err)
		}
		want := releaseRunsQuery("orkstack:v1") + mark + " AND " + openExecutionsPredicate()
		if len(index.counts) == 0 || index.counts[0] != want {
			t.Fatalf("counts = %q\nwant first %q", index.counts, want)
		}
	})

	t.Run("the deployment's", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 5}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).WithPayloadEngineKeyIndex(true)
		n, ok, err := reader.RunningEncryptedRuns(ctx)
		if err != nil || !ok || n != 5 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 5, true, nil", n, ok, err)
		}
		want := fmt.Sprintf("WorkflowType = %q", RunWorkflowType) + mark + " AND " + openExecutionsPredicate()
		if len(index.counts) == 0 || index.counts[0] != want {
			t.Fatalf("counts = %q\nwant first %q", index.counts, want)
		}
	})

	t.Run("a read error is an error, never a 0", func(t *testing.T) {
		boom := errors.New("index down")
		index := &fakeReleaseIndex{countErr: boom}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).WithPayloadEngineKeyIndex(true)
		if n, ok, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1"); !errors.Is(err, boom) || ok || n != 0 {
			t.Fatalf("ReleaseEncryptedRuns = %d, %t, %v; want 0, false, the read error", n, ok, err)
		}
		if n, ok, err := reader.RunningEncryptedRuns(ctx); !errors.Is(err, boom) || ok || n != 0 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 0, false, the read error", n, ok, err)
		}
	})

	// An engine with payload encryption off asks the cluster itself: no
	// attribute there means no run can carry it, a count of 0 that needs no
	// query; the attribute there means the count is taken as usual; a cluster
	// that cannot be asked is unknown, never 0.
	t.Run("unindexed at boot, the cluster has no attribute", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 3}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).
			WithPayloadEngineKeyProbe(func(context.Context) (bool, error) { return false, nil })
		if n, ok, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1"); err != nil || !ok || n != 0 {
			t.Fatalf("ReleaseEncryptedRuns = %d, %t, %v; want 0, true, nil", n, ok, err)
		}
		if n, ok, err := reader.RunningEncryptedRuns(ctx); err != nil || !ok || n != 0 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 0, true, nil", n, ok, err)
		}
		if len(index.counts) != 0 {
			t.Fatalf("asked %q", index.counts)
		}
	})

	t.Run("unindexed at boot, the cluster has the attribute", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 4}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).
			WithPayloadEngineKeyProbe(func(context.Context) (bool, error) { return true, nil })
		n, ok, err := reader.RunningEncryptedRuns(ctx)
		if err != nil || !ok || n != 4 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 4, true, nil", n, ok, err)
		}
		want := fmt.Sprintf("WorkflowType = %q", RunWorkflowType) + mark + " AND " + openExecutionsPredicate()
		if len(index.counts) == 0 || index.counts[0] != want {
			t.Fatalf("counts = %q\nwant first %q", index.counts, want)
		}
	})

	t.Run("unindexed at boot, the cluster cannot be asked", func(t *testing.T) {
		boom := errors.New("operator away")
		index := &fakeReleaseIndex{count: 3}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).
			WithPayloadEngineKeyProbe(func(context.Context) (bool, error) { return false, boom })
		if n, ok, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1"); !errors.Is(err, boom) || ok || n != 0 {
			t.Fatalf("ReleaseEncryptedRuns = %d, %t, %v; want 0, false, the probe's error", n, ok, err)
		}
		if n, ok, err := reader.RunningEncryptedRuns(ctx); !errors.Is(err, boom) || ok || n != 0 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 0, false, the probe's error", n, ok, err)
		}
		if len(index.counts) != 0 {
			t.Fatalf("asked %q", index.counts)
		}
	})

	t.Run("indexed at boot never asks the probe", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 2}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).WithPayloadEngineKeyIndex(true).
			WithPayloadEngineKeyProbe(func(context.Context) (bool, error) { t.Fatal("the probe was asked"); return false, nil })
		if n, ok, err := reader.RunningEncryptedRuns(ctx); err != nil || !ok || n != 2 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 2, true, nil", n, ok, err)
		}
	})
}

// The probe's answer is kept for a short time, so a status that counts every
// release asks the cluster once, and asked again after it; an error is never
// kept.
func TestEncryptedRuns_ProbeAnswerIsCachedBriefly(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	calls := 0
	var probeErr error
	index := &fakeReleaseIndex{}
	reader := newRunReader(index, converter.GetDefaultDataConverter()).
		WithPayloadEngineKeyProbe(func(context.Context) (bool, error) {
			calls++
			return false, probeErr
		})
	reader.now = func() time.Time { return now }

	for range 3 {
		if n, ok, err := reader.RunningEncryptedRuns(ctx); err != nil || !ok || n != 0 {
			t.Fatalf("RunningEncryptedRuns = %d, %t, %v; want 0, true, nil", n, ok, err)
		}
	}
	if calls != 1 {
		t.Fatalf("probe asked %d times within the TTL; want 1", calls)
	}
	now = now.Add(payloadProbeTTL + time.Second)
	if _, _, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1"); err != nil || calls != 2 {
		t.Fatalf("after the TTL: error %v, probe asked %d times; want nil and 2", err, calls)
	}

	// An error is returned and never kept: the next count asks again.
	now = now.Add(payloadProbeTTL + time.Second)
	probeErr = errors.New("away")
	if _, ok, err := reader.RunningEncryptedRuns(ctx); err == nil || ok {
		t.Fatalf("RunningEncryptedRuns = ok %t, %v; want the error", ok, err)
	}
	probeErr = nil
	if n, ok, err := reader.RunningEncryptedRuns(ctx); err != nil || !ok || n != 0 || calls != 4 {
		t.Fatalf("after the error = %d, %t, %v, probe asked %d times; want 0, true, nil, 4", n, ok, err, calls)
	}
}
