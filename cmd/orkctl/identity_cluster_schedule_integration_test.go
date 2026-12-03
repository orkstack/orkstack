//go:build integration

package main

import (
	"fmt"
	"os"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_AScheduleCreatedOnTheClusterStartsNoIdentityRun is
// AGENTS.md §11's schedule created on the cluster by anything but the API: a
// schedule whose action is exactly the one the API writes (the fire workflow,
// its schedule record as argument, on the run channel) but that the API never
// accepted fires, and no run it starts holds an identity. (control: the
// fire is seen to run on the cluster; and the same Orkflow submitted through
// the API is issued its token.)
func TestIntegration_AScheduleCreatedOnTheClusterStartsNoIdentityRun(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))

	// The API's control: the Orkflow does hold an identity when submitted.
	control := s.run("default", "deploy")
	s.succeeded(control)
	if got := s.issued("default", control.GetId()); len(got) != 1 {
		t.Fatalf("the Orkflow submitted through the API was issued %v; want one token", got)
	}

	// The forged schedule, written as the API's TemporalScheduler writes one,
	// through a client that encodes as the engine does.
	forger, err := client.DialContext(s.ctx, client.Options{HostPort: temporalAddress(), Namespace: s.namespace, DataConverter: engine.DataConverter()})
	must.OKf(t, err, "dial the cluster as a forger")
	defer forger.Close()
	scheduleID := fmt.Sprintf("forged-%d", os.Getpid())
	rec := &orkstackv1.ScheduleRecord{ScheduleId: scheduleID, Name: "forged", Namespace: "default", OrkflowName: "deploy",
		Spec: &orkstackv1.ScheduleSpec{Interval: durationpb.New(time.Hour)}}
	handle, err := forger.ScheduleClient().Create(s.ctx, client.ScheduleOptions{
		ID:   engine.TemporalScheduleID("default", "forged"),
		Spec: client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: time.Hour}}},
		Action: &client.ScheduleWorkflowAction{
			ID: engine.ScheduleFireWorkflowIDPrefix + scheduleID, Workflow: engine.ScheduleFireWorkflowType,
			Args: []any{rec}, TaskQueue: task.DefaultQueue,
		},
	})
	must.OKf(t, err, "create a schedule on the cluster")
	defer func() { _ = handle.Delete(s.ctx) }()
	must.OKf(t, handle.Trigger(s.ctx, client.ScheduleTriggerOptions{}), "fire the forged schedule")

	// The control: the fire ran on the cluster and ended.
	// fires is how many fires ran, how many ended, and how many of those
	// ended in anything but completion (a refused fire fails).
	fires := func() (all, closed, refused int) {
		resp, err := forger.ListWorkflow(s.ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: s.namespace,
			Query: fmt.Sprintf("WorkflowType = '%s'", engine.ScheduleFireWorkflowType)})
		must.OKf(t, err, "list the fires")
		for _, e := range resp.GetExecutions() {
			if e.GetCloseTime() != nil {
				closed++
				if e.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
					refused++
				}
			}
		}
		return len(resp.GetExecutions()), closed, refused
	}
	var refused int
	s.await("the forged schedule's fire to run and end", func() (bool, string) {
		all, closed, r := fires()
		refused = r
		return all >= 1 && closed == all, fmt.Sprintf("%d fires, %d ended, %d refused", all, closed, r)
	})

	// No run it started holds an identity: every run of the Orkflow but the
	// control ends, and was issued nothing. The fire must have done one or
	// the other, started a run or been refused, so this is never vacuous.
	var started []string
	for _, id := range listedIDs(t, s.cli("-n", "default", "--json", "run", "list", "--filter", "orkflow_name=deploy")) {
		if id != control.GetId() {
			started = append(started, id)
		}
	}
	if len(started) == 0 && refused == 0 {
		t.Fatal("the forged schedule's fire completed, started no run and was not refused")
	}
	for _, id := range started {
		s.try("-n", "default", "run", "watch", id)
		if got := s.issued("default", id); len(got) != 0 {
			t.Fatalf("run %s, started by a schedule the API never accepted, was issued %v", id, got)
		}
	}
	t.Logf("the forged schedule's fire started %d run(s) besides the control; %d fire(s) refused", len(started), refused)
}
