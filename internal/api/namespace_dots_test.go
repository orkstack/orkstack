package api_test

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// T-NS-4: an event source is created, read and listed in a dotted namespace,
// and the one in `team_a` (the namespace it extends) is not it.
func TestEventSourceService_DottedNamespaceCreateGetList(t *testing.T) {
	f := newSourceFixture(t, nil)
	got := f.create(t, orderSource("team_a.prod"))
	if got.GetNamespace() != "team_a.prod" {
		t.Fatalf("created %v", got)
	}
	read, err := f.client.GetEventSource(context.Background(), connect.NewRequest(&orkstackv1.GetEventSourceRequest{Namespace: "team_a.prod", Name: "orders"}))
	if err != nil || read.Msg.GetEventSource().GetId() != got.GetId() {
		t.Fatalf("Get in team_a.prod = %v, %v", read, err)
	}
	list, err := f.client.ListEventSources(context.Background(), connect.NewRequest(&orkstackv1.ListEventSourcesRequest{Namespace: "team_a.prod"}))
	if err != nil || len(list.Msg.GetEventSources()) != 1 {
		t.Fatalf("List in team_a.prod = %v, %v", list, err)
	}
	if _, err := f.client.GetEventSource(context.Background(), connect.NewRequest(&orkstackv1.GetEventSourceRequest{Namespace: "team_a", Name: "orders"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("team_a.prod's source must not answer in team_a (a dot implies no hierarchy): want NotFound, got %v", err)
	}
	if _, err := f.client.GetEventSource(context.Background(), connect.NewRequest(&orkstackv1.GetEventSourceRequest{Namespace: "team_a..prod", Name: "orders"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("an empty segment is InvalidArgument: %v", err)
	}
}

// T-NS-4: an Orkflow applied in a dotted namespace is listed and submitted
// there, its run belongs to that namespace and no other, and `team_a` (the
// namespace it extends) sees none of it.
func TestDottedNamespace_ApplyListSubmitStayInTheNamespace(t *testing.T) {
	const doc = `
apiVersion: orkstack/v1
kind: Orkflow
namespace: team_a.prod
name: deploy
version: 1.0.0
shared_with:
  - namespace: team_b.dev
tasks:
  - id: build
    uses: shell
    with: {command: "echo build"}
`
	reg := newFakeRegistry(&orkstackv1.Namespace{Name: "team_a.prod"}, &orkstackv1.Namespace{Name: "team_a"})
	svc, _ := namespacedService(t, reg)
	ctx := context.Background()
	applied := mustApply(t, svc, doc, "")
	if applied.GetNamespace() != "team_a.prod" {
		t.Fatalf("applied in namespace %q", applied.GetNamespace())
	}
	listed, err := svc.ListOrkflows(ctx, connect.NewRequest(&orkstackv1.ListOrkflowsRequest{Namespace: "team_a.prod"}))
	if err != nil || len(listed.Msg.GetOrkflows()) != 1 {
		t.Fatalf("ListOrkflows(team_a.prod) = %v, %v", listed, err)
	}
	other, err := svc.ListOrkflows(ctx, connect.NewRequest(&orkstackv1.ListOrkflowsRequest{Namespace: "team_a"}))
	if err != nil || len(other.Msg.GetOrkflows()) != 0 {
		t.Fatalf("ListOrkflows(team_a) = %v, %v; a dot implies no hierarchy", other, err)
	}
	submitted, err := svc.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "deploy", Namespace: "team_a.prod"}))
	if err != nil {
		t.Fatalf("SubmitRun in team_a.prod: %v", err)
	}
	if got := submitted.Msg.GetRun().GetNamespace(); got != "team_a.prod" {
		t.Fatalf("the run's namespace = %q", got)
	}
	runs, err := svc.ListRuns(ctx, connect.NewRequest(&orkstackv1.ListRunsRequest{Namespace: "team_a.prod"}))
	if err != nil || len(runs.Msg.GetRuns()) != 1 {
		t.Fatalf("ListRuns(team_a.prod) = %v, %v", runs, err)
	}
	none, err := svc.ListRuns(ctx, connect.NewRequest(&orkstackv1.ListRunsRequest{Namespace: "team_a"}))
	if err != nil || len(none.Msg.GetRuns()) != 0 {
		t.Fatalf("ListRuns(team_a) = %v, %v; it must not see team_a.prod's run", none, err)
	}
}
