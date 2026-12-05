package engine

import (
	"context"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// chainCalls records the chain records a snapshot write completes.
type chainCalls struct{ calls []string }

func (c *chainCalls) complete(_ context.Context, namespace, runID, sha string) error {
	c.calls = append(c.calls, namespace+"/"+runID+"/"+sha)
	return nil
}

// A snapshot write completes its run's chain record when it is handed an
// admission, once the snapshot is stored, and never otherwise.
func TestSnapshotActivities_TheFirstEventCompletesTheChain(t *testing.T) {
	ctx := context.Background()
	for _, write := range []struct {
		name string
		call func(a *SnapshotActivities, run *orkstackv1.Run, seq int64, chain string) error
	}{
		{"full", func(a *SnapshotActivities, run *orkstackv1.Run, seq int64, chain string) error {
			_, err := a.WriteSnapshot(ctx, run, seq, chain)
			return err
		}},
		{"full or overlay", func(a *SnapshotActivities, run *orkstackv1.Run, seq int64, chain string) error {
			_, err := a.WriteSnapshotOrOverlay(ctx, run, seq, SnapshotBase{}, DefaultOverlayPolicy(), chain)
			return err
		}},
	} {
		t.Run(write.name, func(t *testing.T) {
			chains := &chainCalls{}
			a := NewSnapshotActivities(newMemSnapshotStore()).WithChainCompleter(chains.complete)
			run := &orkstackv1.Run{Id: "ork-1", Namespace: "default"}
			must.OK(t, write.call(a, run, 1, "abc"))
			must.OK(t, write.call(a, run, 2, ""))
			if len(chains.calls) != 1 || chains.calls[0] != "default/ork-1/abc" {
				t.Fatalf("chains completed = %q, want the first event's alone", chains.calls)
			}
		})
	}
}

// Only a root run's first event hands its admission on: never a later
// event, a run with a parent, or a run that was not admitted.
func TestRunState_FirstEventChain(t *testing.T) {
	admitted := RunPlan{PayloadKey: &PayloadKeyPlan{AdmissionSHA256: "abc"}}
	child := admitted
	child.Origin = &RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_PARENT_RUN.String()}
	for _, tc := range []struct {
		name string
		plan RunPlan
		seq  int
		want string
	}{
		{"an admitted root's first event", admitted, 1, "abc"},
		{"its second event", admitted, 2, ""},
		{"a child's first event", child, 1, ""},
		{"a run not admitted", RunPlan{}, 1, ""},
	} {
		s := &runState{plan: tc.plan, eventSeq: tc.seq}
		if got := s.firstEventChain(); got != tc.want {
			t.Errorf("%s: firstEventChain = %q, want %q", tc.name, got, tc.want)
		}
	}
}
