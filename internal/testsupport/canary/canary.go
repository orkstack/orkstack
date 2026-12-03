// Package canary finds a test's canary values where the execution cluster
// holds them in plaintext: a workflow's recorded events, in every execution
// of its continue-as-new chain, and its current execution's describe (memo
// and search attributes). Read raw, with no codec, so a payload that is
// sealed is never opened. Test-only (internal/testsupport).
package canary

import (
	"bytes"
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

// Cluster is the slice of client.Client Find reads.
type Cluster interface {
	GetWorkflowHistory(ctx context.Context, workflowID, runID string, isLongPoll bool, filter enumspb.HistoryEventFilterType) client.HistoryEventIterator
	DescribeWorkflow(ctx context.Context, workflowID, runID string) (*client.WorkflowExecutionDescription, error)
}

// maxExecutions bounds the walk back through a chain.
const maxExecutions = 64

// Find is every place c holds one of needles in plaintext for workflowID,
// one line each, naming where and which: each execution's events, the
// current one first and then each it continued, and the current execution's
// describe. Nothing found is an empty list.
func Find(ctx context.Context, c Cluster, workflowID string, needles ...string) ([]string, error) {
	var found []string
	see := func(where string, m proto.Message) error {
		raw, err := proto.Marshal(m)
		if err != nil {
			return fmt.Errorf("canary: marshal %s: %w", where, err)
		}
		for _, n := range needles {
			if bytes.Contains(raw, []byte(n)) {
				found = append(found, fmt.Sprintf("%s holds %q", where, n))
			}
		}
		return nil
	}
	described, err := c.DescribeWorkflow(ctx, workflowID, "")
	if err != nil {
		return nil, fmt.Errorf("canary: describe %s: %w", workflowID, err)
	}
	var executions []string
	execution := described.RawResponse.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	for len(executions) < maxExecutions && execution != "" {
		executions = append(executions, execution)
		var previous string
		events := c.GetWorkflowHistory(ctx, workflowID, execution, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			e, err := events.Next()
			if err != nil {
				return nil, fmt.Errorf("canary: history of %s/%s: %w", workflowID, execution, err)
			}
			if attrs := e.GetWorkflowExecutionStartedEventAttributes(); attrs != nil {
				previous = attrs.GetContinuedExecutionRunId()
			}
			if err := see(fmt.Sprintf("execution %s event %d %s", execution, e.GetEventId(), e.GetEventType()), e); err != nil {
				return nil, err
			}
		}
		execution = previous
	}
	if execution != "" {
		return nil, fmt.Errorf("canary: %s has more than %d executions", workflowID, maxExecutions)
	}
	if err := see("the describe", described.RawResponse); err != nil {
		return nil, err
	}
	return found, nil
}
