package canary

import (
	"context"
	"slices"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// chain is a cluster holding one workflow that carried on once: execution
// "g0", then "g1", the current one.
type chain struct {
	executions map[string][]*historypb.HistoryEvent
	memo       *commonpb.Memo
}

func (c *chain) GetWorkflowHistory(_ context.Context, _, runID string, _ bool, _ enumspb.HistoryEventFilterType) client.HistoryEventIterator {
	if runID == "" {
		runID = "g1"
	}
	return &events{list: c.executions[runID]}
}

func (c *chain) DescribeWorkflow(context.Context, string, string) (*client.WorkflowExecutionDescription, error) {
	return &client.WorkflowExecutionDescription{RawResponse: &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: "w", RunId: "g1"}, Memo: c.memo}}}, nil
}

type events struct {
	list []*historypb.HistoryEvent
	next int
}

func (e *events) HasNext() bool { return e.next < len(e.list) }
func (e *events) Next() (*historypb.HistoryEvent, error) {
	e.next++
	return e.list[e.next-1], nil
}

func started(previous string, input string) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{EventId: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				ContinuedExecutionRunId: previous,
				Input:                   &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(input)}}}}}}
}

// Find walks back from the current execution to the first and reads the
// describe: a needle in an earlier generation, or in the memo, is found and
// named by where it is; a needle nowhere is not.
func TestFind_EveryGenerationAndTheDescribe(t *testing.T) {
	c := &chain{
		executions: map[string][]*historypb.HistoryEvent{
			"g0": {started("", "the first generation's canary-a")},
			"g1": {started("g0", "nothing here")},
		},
		memo: &commonpb.Memo{Fields: map[string]*commonpb.Payload{"note": {Data: []byte("canary-b")}}},
	}
	got, err := Find(context.Background(), c, "w", "canary-a", "canary-b", "canary-c")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`execution g0 event 1 WorkflowExecutionStarted holds "canary-a"`, `the describe holds "canary-b"`}
	if !slices.Equal(got, want) {
		t.Fatalf("Find = %q, want %q", got, want)
	}
}
