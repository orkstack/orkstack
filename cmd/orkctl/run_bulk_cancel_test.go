package main

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// bulkCLI is a deployment with two open runs of hello-ork, one ended and one
// child run.
func bulkCLI(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	for i, r := range []struct {
		id     string
		status orkstackv1.Status
		child  bool
	}{{"ork-a", orkstackv1.Status_STATUS_RUNNING, false}, {"ork-b", orkstackv1.Status_STATUS_PENDING, false},
		{"ork-done", orkstackv1.Status_STATUS_FAILED, false}, {"ork-kid", orkstackv1.Status_STATUS_RUNNING, true}} {
		run := &orkstackv1.Run{Id: r.id, Namespace: "default", OrkflowName: "hello-ork", Status: r.status,
			CreatedAt: timestamppb.New(time.Now().Add(-time.Duration(10-i) * time.Minute)),
			Origin:    &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT}}
		if r.child {
			run.Origin = &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_PARENT_RUN, Id: "ork-a", RootRunId: "ork-a"}
		}
		f.runs.Save(run)
	}
	return f
}

// --filter previews and cancels nothing; --yes confirms that exact preview
// and asks each listed run to cancel, never a child run or an ended one.
func TestRunBulkCancel(t *testing.T) {
	f := bulkCLI(t)
	f.run("run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "incident").requireExit(t, 0).
		requireContains(t, "ork-a", "ork-b", "would_cancel", "ork-kid", "excluded_child", "2 runs would be cancelled", "digest", "--yes")
	if got := f.starter.canceledRuns(); len(got) != 0 {
		t.Fatalf("a preview cancelled %v", got)
	}
	got := f.run("run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "incident", "--yes").requireExit(t, 0).
		requireContains(t, "cancel_requested", "2 of 2 runs were asked to cancel")
	if strings.Contains(got.stdout, "ork-done") {
		t.Errorf("an ended run is listed: %s", got.stdout)
	}
	canceled := f.starter.canceledRuns()
	slices.Sort(canceled)
	if !slices.Equal(canceled, []string{"ork-a", "ork-b"}) {
		t.Fatalf("cancelled %v, want [ork-a ork-b]", canceled)
	}
	if got := f.run("run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "incident", "-j"); got.code != 0 ||
		!strings.Contains(got.stdout, `"previewDigest"`) {
		t.Errorf("-j preview: %d %s", got.code, got.stdout)
	}
}

// A run whose cancel fails makes the confirm exit 1, naming it; a request
// the server refuses exits 5; nothing matching is not an error.
func TestRunBulkCancel_Exits(t *testing.T) {
	f := bulkCLI(t)
	f.starter.mu.Lock()
	f.starter.cancelErr = errors.New("the cluster said no")
	f.starter.mu.Unlock()
	f.run("run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "incident", "--yes").requireExit(t, 1).
		requireContains(t, "failed", "the cluster said no")
	f.run("run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "incident", "--max", "501").requireExit(t, 5).
		requireStderrContains(t, "BULK_CANCEL_TOO_MANY")
	f.run("run", "cancel", "-n", "default", "--filter", "orkflow_name=nothing-here", "--reason", "incident", "--yes").requireExit(t, 0).
		requireContains(t, "No open run matches")
}

// Flags that cannot go together ask for nothing.
func TestRunBulkCancel_Usage(t *testing.T) {
	f := bulkCLI(t)
	for _, args := range [][]string{
		{"run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork"},                             // no reason
		{"run", "cancel", "ork-a", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "x"},   // an id and a filter
		{"run", "cancel", "-n", "default", "--filter", "orkflow_name=hello-ork", "--reason", "x", "--force"}, // --force takes one run
		{"run", "cancel", "--filter", "orkflow_name=hello-ork", "--reason", "x"},                             // no namespace
		{"run", "cancel", "ork-a", "--reason", "x", "--yes"},                                                 // --yes needs --filter
		{"run", "cancel", "ork-a", "--reason", "x", "--max", "3"},                                            // --max needs --filter
		{"run", "cancel", "--reason", "x"},                                                                   // nothing to cancel
	} {
		f.run(args...).requireExit(t, 1)
	}
	if got := f.starter.canceledRuns(); len(got) != 0 {
		t.Fatalf("cancelled %v", got)
	}
}
