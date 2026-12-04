//go:build integration

package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_ARunIDStartedBySomethingElseHoldsNoIdentity is AGENTS.md
// §11's run id an engine admitted, started by something else after its run
// ended: whoever may write to the cluster's namespace starts the id again,
// with the very input the engine started it with. The engines run it, as
// they run any execution of the cluster, and its identity task, which has
// no result to adopt, asks for a token: none is issued, no result of it is
// recorded, and every record of the run the engine admitted is still in the
// store. The positive control is the run's own first execution, which held
// its identity.
func TestIntegration_ARunIDStartedBySomethingElseHoldsNoIdentity(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	// The task holds its token and then fails, so the run records no result
	// of it that a later execution could adopt: one that asks must be
	// refused.
	s.create("default", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", "", "exit 3"))
	run := s.run("default", "deploy")
	if run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Fatalf("the run ended %v; its task exits 3 after holding its token", run.GetStatus())
	}
	id := run.GetId()
	issued := s.issued("default", id)
	if len(issued) != 1 {
		t.Fatalf("the run's own execution was issued %v; want one token", issued)
	}
	records := func() []string {
		var out []string
		for _, key := range s.recorded("metadata/snapshots", "default", id) {
			if strings.HasPrefix(key, "identity/") {
				out = append(out, key)
			}
		}
		return out
	}
	admitted, attested := records(), s.recorded(artifacts.AttestedPrefix, "default", id)
	if len(admitted) == 0 {
		t.Fatal("the run left no identity records to keep")
	}

	// Start the id again, from outside every engine, with its first start's
	// own input. The run's ending is published before its execution closes,
	// and the cluster takes a second start of the id only once it has.
	s.await("the run's own execution to close", func() (bool, string) {
		d, err := describeExecution(s.temporal, s.ctx, id, "")
		if err != nil {
			return false, err.Error()
		}
		status := d.GetWorkflowExecutionInfo().GetStatus()
		return status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING, status.String()
	})
	first := s.historyOf(id)[0].GetWorkflowExecutionStartedEventAttributes()
	started, err := s.temporal.WorkflowService().StartWorkflowExecution(s.ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: s.namespace, WorkflowId: id, WorkflowType: first.GetWorkflowType(), TaskQueue: first.GetTaskQueue(),
		Input: first.GetInput(), WorkflowRunTimeout: first.GetWorkflowRunTimeout(), Identity: "cluster-writer",
		RequestId: fmt.Sprintf("forged-%s", id), WorkflowIdReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
	})
	must.OKf(t, err, "start %s again from the cluster", id)
	s.await("the forged execution to end", func() (bool, string) {
		d, err := describeExecution(s.temporal, s.ctx, id, started.GetRunId())
		if err != nil {
			return false, err.Error()
		}
		status := d.GetWorkflowExecutionInfo().GetStatus()
		return status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING, status.String()
	})
	// It reached its identity task, which was refused a token: the refusal
	// is the attempt's own failure, and nothing of it was issued.
	failures := s.activityFailures(id)
	if !slices.ContainsFunc(failures, func(f string) bool { return strings.Contains(strings.ToLower(f), "identity") }) {
		t.Fatalf("the forged execution's attempts failed with %v; want an identity refusal among them", failures)
	}
	if got := s.issued("default", id); len(got) != len(issued) {
		t.Fatalf("the forged execution was issued tokens: %v, was %v", got, issued)
	}
	if got := s.recorded(artifacts.AttestedPrefix, "default", id); !slices.Equal(got, attested) {
		t.Fatalf("the engine recorded %v for the run, was %v", got, attested)
	}
	if got := records(); !slices.Equal(got, admitted) {
		t.Fatalf("the run's identity records are %v, were %v", got, admitted)
	}
}
