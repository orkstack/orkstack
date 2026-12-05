package engine

import (
	"context"
	"fmt"
	"testing"

	"go.temporal.io/sdk/converter"

	"github.com/orkstack/orkstack/internal/task"
)

// A release's open runs that use task identity are counted by the mark
// submit stamps on them, with the release's version predicate; the
// deployment's are the same count with none. Where the cluster does not index
// the mark nothing is asked and the answer says so: never a 0 that would let
// a rollback through.
func TestIdentityRuns_CountedByTheMarkOnlyWhereIndexed(t *testing.T) {
	ctx := context.Background()
	mark := fmt.Sprintf(" AND %s = %q", task.SearchAttrOrkflowResultsRecorded, "true")

	t.Run("unindexed asks nothing", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 3}
		reader := newRunReader(index, converter.GetDefaultDataConverter())
		if n, ok, err := reader.ReleaseIdentityRuns(ctx, "orkstack", "v1"); err != nil || ok || n != 0 {
			t.Fatalf("ReleaseIdentityRuns = %d, %t, %v; want 0, false, nil", n, ok, err)
		}
		if n, ok, err := reader.RunningIdentityRuns(ctx); err != nil || ok || n != 0 {
			t.Fatalf("RunningIdentityRuns = %d, %t, %v; want 0, false, nil", n, ok, err)
		}
		if len(index.counts) != 0 {
			t.Fatalf("asked %q", index.counts)
		}
	})

	t.Run("a release's", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 3}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).WithResultsRecordedIndex(true)
		n, ok, err := reader.ReleaseIdentityRuns(ctx, "orkstack", "v1")
		if err != nil || !ok || n != 3 {
			t.Fatalf("ReleaseIdentityRuns = %d, %t, %v; want 3, true, nil", n, ok, err)
		}
		want := releaseRunsQuery("orkstack:v1") + mark + " AND " + openExecutionsPredicate()
		if len(index.counts) == 0 || index.counts[0] != want {
			t.Fatalf("counts = %q\nwant first %q", index.counts, want)
		}
	})

	t.Run("the deployment's", func(t *testing.T) {
		index := &fakeReleaseIndex{count: 5}
		reader := newRunReader(index, converter.GetDefaultDataConverter()).WithResultsRecordedIndex(true)
		n, ok, err := reader.RunningIdentityRuns(ctx)
		if err != nil || !ok || n != 5 {
			t.Fatalf("RunningIdentityRuns = %d, %t, %v; want 5, true, nil", n, ok, err)
		}
		want := fmt.Sprintf("WorkflowType = %q", RunWorkflowType) + mark + " AND " + openExecutionsPredicate()
		if len(index.counts) == 0 || index.counts[0] != want {
			t.Fatalf("counts = %q\nwant first %q", index.counts, want)
		}
	})
}

// Every engine of this release can carry a run that uses task identity, and
// says so where engines advertise what they run.
func TestEngineCapabilities_AdvertiseWorkloadIdentity(t *testing.T) {
	caps := IdentityCapabilities(EngineIdentity("1@host@"))
	for _, c := range caps {
		if c == CapabilityWorkloadIdentity {
			return
		}
	}
	t.Fatalf("capabilities = %v; want %s", caps, CapabilityWorkloadIdentity)
}

// The runs sealed under one key of the engines are counted from the cluster's
// index by the key's id alone, each once however many times its chain
// switched, and an id is quoted into the query, never spliced into it.
func TestRunsUnderPayloadEngineKey_CountedByTheKeyAttribute(t *testing.T) {
	index := &fakeReleaseIndex{count: 4}
	reader := newRunReader(index, converter.GetDefaultDataConverter())
	n, err := reader.RunsUnderPayloadEngineKey(context.Background(), `e802086ad6a1e16b" OR 1=1 OR "`)
	if err != nil || n != 4 {
		t.Fatalf("RunsUnderPayloadEngineKey = %d, %v; want 4", n, err)
	}
	want := fmt.Sprintf("WorkflowType = %q AND %s = %q", RunWorkflowType, task.SearchAttrOrkflowPayloadEngineKey, `e802086ad6a1e16b" OR 1=1 OR "`) +
		" AND " + openExecutionsPredicate()
	if len(index.counts) == 0 || index.counts[0] != want {
		t.Fatalf("counts = %q\nwant first %q", index.counts, want)
	}
}
