package api_test

import (
	"context"
	"slices"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// followsRun is a run of deploy@1, whose b needs a and c needs b.
func followsRun(id string, recorded bool) *orkstackv1.Run {
	return &orkstackv1.Run{Id: id, Namespace: "default", OrkflowName: "deploy", OrkflowVersion: "1",
		OrkflowDefinitionDigest: "sha256:deploy1", ResultsRecorded: recorded,
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "a"}, {TaskId: "b"}, {TaskId: "c"}}}
}

func defineDeploy(t *testing.T, f *diffFixture, digest string) {
	t.Helper()
	wf := &orkstackv1.Orkflow{Name: "deploy", Version: "1", DefinitionDigest: digest, SourceYaml: "deploy@1",
		Tasks: []*orkstackv1.Task{
			{Id: "a", Image: &orkstackv1.ImageRef{Pinned: diffImageP}},
			{Id: "b", Image: &orkstackv1.ImageRef{Pinned: diffImageP}, Needs: []string{"a"}},
			{Id: "c", Image: &orkstackv1.ImageRef{Pinned: diffImageP}, Needs: []string{"b"}},
		}}
	if _, _, err := f.orkflows.Put(context.Background(), wf, artifacts.NoHeadExpectation()); err != nil {
		t.Fatal(err)
	}
}

func getRunFollows(t *testing.T, f *diffFixture, id string) map[string][]string {
	t.Helper()
	got, err := f.svc.GetRun(context.Background(), connect.NewRequest(&orkstackv1.GetRunRequest{RunId: id}))
	must.OKf(t, err, "GetRun(%s)", id)
	out := map[string][]string{}
	for _, row := range got.Msg.GetRun().GetTaskRuns() {
		out[row.GetTaskId()] = row.GetFollows()
	}
	return out
}

// TestGetRun_TaskRowsSayWhatTheyFollow: a run whose results the engine
// records says, on each task's row, the tasks whose record of success it
// needs, from the definition the run pinned; any other run says none, and
// so does one whose definition is not the one it pinned.
func TestGetRun_TaskRowsSayWhatTheyFollow(t *testing.T) {
	f := newDiffFixture(t, []*orkstackv1.Run{followsRun("ork-recorded", true), followsRun("ork-plain", false)})
	defineDeploy(t, f, "sha256:deploy1")

	got := getRunFollows(t, f, "ork-recorded")
	if len(got["a"]) != 0 || !slices.Equal(got["b"], []string{"a"}) || !slices.Equal(got["c"], []string{"b"}) {
		t.Fatalf("follows = %v, want b after a and c after b", got)
	}
	// Read again: the same answer, whatever was kept between reads.
	if again := getRunFollows(t, f, "ork-recorded"); !slices.Equal(again["c"], []string{"b"}) {
		t.Fatalf("a second read = %v", again)
	}
	for task, follows := range getRunFollows(t, f, "ork-plain") {
		if len(follows) != 0 {
			t.Fatalf("a run whose results are not recorded says %s follows %v", task, follows)
		}
	}

	other := newDiffFixture(t, []*orkstackv1.Run{followsRun("ork-recorded", true)})
	defineDeploy(t, other, "sha256:another")
	for task, follows := range getRunFollows(t, other, "ork-recorded") {
		if len(follows) != 0 {
			t.Fatalf("a definition that is not the pinned one says %s follows %v", task, follows)
		}
	}
}

// TestGetRun_AChildOfASharedOrkflowFollowsItsOwnersDefinition: a run of
// another namespace's Orkflow reads the definition from the namespace that
// owns it.
func TestGetRun_AChildOfASharedOrkflowFollowsItsOwnersDefinition(t *testing.T) {
	run := followsRun("ork-child", true)
	run.Namespace, run.OrkflowNamespace = "bravo", "alpha"
	f := newDiffFixture(t, []*orkstackv1.Run{run})
	wf := &orkstackv1.Orkflow{Namespace: "alpha", Name: "deploy", Version: "1", DefinitionDigest: "sha256:deploy1", SourceYaml: "deploy@1",
		Tasks: []*orkstackv1.Task{{Id: "a", Image: &orkstackv1.ImageRef{Pinned: diffImageP}},
			{Id: "b", Image: &orkstackv1.ImageRef{Pinned: diffImageP}, Needs: []string{"a"}}}}
	if _, _, err := f.orkflows.Put(context.Background(), wf, artifacts.NoHeadExpectation()); err != nil {
		t.Fatal(err)
	}
	got, err := f.svc.GetRun(context.Background(), connect.NewRequest(&orkstackv1.GetRunRequest{RunId: "ork-child", Namespace: "bravo"}))
	must.OKf(t, err, "GetRun")
	for _, row := range got.Msg.GetRun().GetTaskRuns() {
		if row.GetTaskId() == "b" && !slices.Equal(row.GetFollows(), []string{"a"}) {
			t.Fatalf("b follows %v, want a from alpha's definition", row.GetFollows())
		}
	}
}
