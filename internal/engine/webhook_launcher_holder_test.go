package engine_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/workflow"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// holder is what DescribeWorkflow answers for the workflow under a delivery's
// id: its type, its status and, when set, the body digest its memo names.
func holder(t *testing.T, workflowType string, status enums.WorkflowExecutionStatus, bodySHA256 string) *client.WorkflowExecutionDescription {
	t.Helper()
	d := &client.WorkflowExecutionDescription{WorkflowExecutionMetadata: client.WorkflowExecutionMetadata{
		Status:       status,
		WorkflowType: workflow.Type{Name: workflowType},
	}}
	if bodySHA256 != "" {
		payload, err := engine.DataConverter().ToPayload(bodySHA256)
		if err != nil {
			t.Fatal(err)
		}
		d.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{engine.WebhookDeliveryBodyMemo: payload}}
	}
	return d
}

func bodyDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func launcherDelivery(run string) webhooks.Delivery {
	return webhooks.Delivery{ID: "dlv-20261108T120000.000000000Z-0011223344556677", RunID: "ork-1", Run: []byte(run)}
}

var launcherHook = webhooks.Webhook{ID: "wh-0123456789abcdef", URL: "https://example.test"}

// TestWebhookLauncher_StartNamesItsBodyInTheMemo: the workflow is started
// with the digest of the body it sends in its memo, so a repeat announcement
// can tell its own body from the one the workflow reads.
func TestWebhookLauncher_StartNamesItsBodyInTheMemo(t *testing.T) {
	bodies, err := artifacts.NewLocalDeliveryBodyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c := &mocks.Client{}
	var options client.StartWorkflowOptions
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, engine.WebhookDeliveryWorkflowType, mock.Anything).
		Run(func(args mock.Arguments) { options = args.Get(1).(client.StartWorkflowOptions) }).
		Return(&mocks.WorkflowRun{}, nil)
	delivery := launcherDelivery(`{"id":"ork-1"}`)
	if err := engine.NewWebhookLauncher(c, "ork-tasks", bodies, engine.DefaultWebhookDeliveryPolicy()).
		Launch(context.Background(), launcherHook, delivery); err != nil {
		t.Fatalf("Launch: %v", err)
	}
	body, _ := delivery.Body()
	// Without it the client swallows the cluster's "started before" and
	// answers as if this call had started it: no repeat would ever be told
	// apart from a first start.
	if !options.WorkflowExecutionErrorWhenAlreadyStarted {
		t.Error("started without WorkflowExecutionErrorWhenAlreadyStarted: a repeat's refusal never reaches Launch")
	}
	if got := options.Memo[engine.WebhookDeliveryBodyMemo]; got != bodyDigest(body) {
		t.Errorf("memo %s = %v, want the body's digest %s", engine.WebhookDeliveryBodyMemo, got, bodyDigest(body))
	}
}

// TestWebhookLauncher_ARepeatWithAnotherBodyLeavesNothingBehind: a repeat
// announcement that renders another body (another replica's snapshot of the
// run) while the delivery's workflow still runs is queued, and the body it
// stored, which no workflow reads, is deleted; the body the workflow reads
// stays. One whose body is the workflow's keeps it.
func TestWebhookLauncher_ARepeatWithAnotherBodyLeavesNothingBehind(t *testing.T) {
	first := launcherDelivery(`{"id":"ork-1","snapshot":1}`)
	firstBody, _ := first.Body()
	for _, tc := range []struct {
		name     string
		repeat   webhooks.Delivery
		wantKept bool
	}{
		{"another body", launcherDelivery(`{"id":"ork-1","snapshot":2}`), false},
		{"the workflow's body, stored again", first, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies, err := artifacts.NewLocalDeliveryBodyStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := bodies.PutDeliveryBody(context.Background(), first.ID, firstBody); err != nil {
				t.Fatal(err)
			}
			repeatBody, _ := tc.repeat.Body()
			if tc.wantKept {
				// Gone (a settle's retry deleted it), so this launch
				// creates it again: created, and still the workflow's body.
				if err := bodies.DeleteDeliveryBody(context.Background(), first.ID, bodyDigest(firstBody)); err != nil {
					t.Fatal(err)
				}
			}
			c := &mocks.Client{}
			c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(nil, serviceerror.NewWorkflowExecutionAlreadyStarted("started", "req", "run"))
			c.On("DescribeWorkflow", mock.Anything, first.ID, "").
				Return(holder(t, engine.WebhookDeliveryWorkflowType, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, bodyDigest(firstBody)), nil)
			launcher := engine.NewWebhookLauncher(c, "ork-tasks", bodies, engine.DefaultWebhookDeliveryPolicy())
			if err := launcher.Launch(context.Background(), launcherHook, tc.repeat); err != nil {
				t.Fatalf("Launch = %v, want queued", err)
			}
			_, err = bodies.GetDeliveryBody(context.Background(), first.ID, bodyDigest(repeatBody))
			if tc.wantKept && err != nil {
				t.Errorf("the body the running workflow reads = %v, want it kept", err)
			}
			if !tc.wantKept {
				if !errors.Is(err, artifacts.ErrNotFound) {
					t.Errorf("the repeat's own body = %v, want it deleted", err)
				}
				if _, err := bodies.GetDeliveryBody(context.Background(), first.ID, bodyDigest(firstBody)); err != nil {
					t.Errorf("the body the running workflow reads = %v, want it kept", err)
				}
			}
		})
	}
}

// TestWebhookLauncher_AFailedStartKeepsABodyAWorkflowReads: a start that
// fails deletes the body only when this call stored it and the cluster holds
// no workflow under the delivery's id; a body another replica stored, or one
// a workflow under the id reads, stays.
func TestWebhookLauncher_AFailedStartKeepsABodyAWorkflowReads(t *testing.T) {
	delivery := launcherDelivery(`{"id":"ork-1"}`)
	body, _ := delivery.Body()
	startFailed := serviceerror.NewInvalidArgument("refused")
	for _, tc := range []struct {
		name       string
		storedBy   string // "other" when another replica stored it first
		startErr   error  // the start's failure; a definite refusal when nil
		describe   func(t *testing.T) (*client.WorkflowExecutionDescription, error)
		wantKept   bool
		wantQueued bool
	}{
		{
			name: "no workflow under the id", describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, serviceerror.NewNotFound("not found")
			},
		},
		{
			// The start may still commit after the cluster answered
			// nothing: the body stays for it, one object at worst.
			name: "no workflow under the id yet, the start's outcome unknown", startErr: context.DeadlineExceeded,
			describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, serviceerror.NewNotFound("not found")
			},
			wantKept: true,
		},
		{
			// A failure the cluster did not classify may have committed.
			name: "no workflow under the id yet, the start failed unclassified", startErr: serviceerror.NewInternal("boom"),
			describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, serviceerror.NewNotFound("not found")
			},
			wantKept: true,
		},
		{
			name: "another replica stored the body", storedBy: "other",
			describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, serviceerror.NewNotFound("not found")
			},
			wantKept: true,
		},
		{
			name: "the start reached the cluster after all",
			describe: func(t *testing.T) (*client.WorkflowExecutionDescription, error) {
				return holder(t, engine.WebhookDeliveryWorkflowType, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, bodyDigest(body)), nil
			},
			wantKept: true, wantQueued: true,
		},
		{
			name: "the cluster cannot say", describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, errors.New("frontend unavailable")
			},
			wantKept: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies, err := artifacts.NewLocalDeliveryBodyStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if tc.storedBy == "other" {
				if _, _, err := bodies.PutDeliveryBody(context.Background(), delivery.ID, body); err != nil {
					t.Fatal(err)
				}
			}
			c := &mocks.Client{}
			startErr := tc.startErr
			if startErr == nil {
				startErr = startFailed
			}
			c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, startErr)
			c.On("DescribeWorkflow", mock.Anything, delivery.ID, "").Return(tc.describe(t))
			err = engine.NewWebhookLauncher(c, "ork-tasks", bodies, engine.DefaultWebhookDeliveryPolicy()).
				Launch(context.Background(), launcherHook, delivery)
			if tc.wantQueued != (err == nil) {
				t.Errorf("Launch = %v, want queued %t", err, tc.wantQueued)
			}
			if err != nil && webhooks.NotQueuedReason(err) != webhooks.NotQueuedNotStarted {
				t.Errorf("Launch = %v, want reason %s", err, webhooks.NotQueuedNotStarted)
			}
			_, err = bodies.GetDeliveryBody(context.Background(), delivery.ID, bodyDigest(body))
			if tc.wantKept && err != nil {
				t.Errorf("body = %v, want it kept", err)
			}
			if !tc.wantKept && !errors.Is(err, artifacts.ErrNotFound) {
				t.Errorf("body = %v, want it deleted", err)
			}
		})
	}
}

// TestWebhookLauncher_AnotherWorkflowUnderTheIdIsNotTheDelivery: a workflow
// of another type started under the delivery's predictable id is not taken
// for the delivery: the delivery is not queued, and its body is deleted.
func TestWebhookLauncher_AnotherWorkflowUnderTheIdIsNotTheDelivery(t *testing.T) {
	bodies, err := artifacts.NewLocalDeliveryBodyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	delivery := launcherDelivery(`{"id":"ork-1"}`)
	body, _ := delivery.Body()
	c := &mocks.Client{}
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, serviceerror.NewWorkflowExecutionAlreadyStarted("started", "req", "run"))
	c.On("DescribeWorkflow", mock.Anything, delivery.ID, "").
		Return(holder(t, "SomethingElse", enums.WORKFLOW_EXECUTION_STATUS_RUNNING, bodyDigest(body)), nil)
	err = engine.NewWebhookLauncher(c, "ork-tasks", bodies, engine.DefaultWebhookDeliveryPolicy()).
		Launch(context.Background(), launcherHook, delivery)
	if got := webhooks.NotQueuedReason(err); got != webhooks.NotQueuedNotStarted {
		t.Fatalf("Launch = %v (reason %q), want not queued: %s", err, got, webhooks.NotQueuedNotStarted)
	}
	if _, err := bodies.GetDeliveryBody(context.Background(), delivery.ID, bodyDigest(body)); !errors.Is(err, artifacts.ErrNotFound) {
		t.Errorf("body = %v, want it deleted", err)
	}
}

// TestWebhookLauncher_DescribesTheIdPastTheLaunchsDeadline: a start whose
// answer was lost because the launch's own deadline ran out is checked on a
// context of its own, so a start that reached the cluster after all is
// queued, not reported as not queued beside a delivery that is sent.
func TestWebhookLauncher_DescribesTheIdPastTheLaunchsDeadline(t *testing.T) {
	bodies, err := artifacts.NewLocalDeliveryBodyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	delivery := launcherDelivery(`{"id":"ork-1"}`)
	body, _ := delivery.Body()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &mocks.Client{}
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(mock.Arguments) { cancel() }). // the launch's deadline runs out during the start
		Return(nil, context.DeadlineExceeded)
	c.On("DescribeWorkflow", mock.Anything, delivery.ID, "").
		Return(func(ctx context.Context, _, _ string) (*client.WorkflowExecutionDescription, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return holder(t, engine.WebhookDeliveryWorkflowType, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, bodyDigest(body)), nil
		})
	if err := engine.NewWebhookLauncher(c, "ork-tasks", bodies, engine.DefaultWebhookDeliveryPolicy()).
		Launch(ctx, launcherHook, delivery); err != nil {
		t.Fatalf("Launch = %v, want queued: the start reached the cluster", err)
	}
	if _, err := bodies.GetDeliveryBody(context.Background(), delivery.ID, bodyDigest(body)); err != nil {
		t.Errorf("body = %v, want it kept for the workflow that sends it", err)
	}
}

// TestWebhookLauncher_ARefusedRepeatAnswersFromWhatHoldsTheId: a start
// refused as started before is queued whatever the describe says, and the
// body it stored stays exactly when a running delivery may read it.
func TestWebhookLauncher_ARefusedRepeatAnswersFromWhatHoldsTheId(t *testing.T) {
	delivery := launcherDelivery(`{"id":"ork-1"}`)
	body, _ := delivery.Body()
	for _, tc := range []struct {
		name     string
		describe func(t *testing.T) (*client.WorkflowExecutionDescription, error)
		wantKept bool
	}{
		{
			// A running delivery started by a release that wrote no memo.
			name: "a running delivery with no memo",
			describe: func(t *testing.T) (*client.WorkflowExecutionDescription, error) {
				return holder(t, engine.WebhookDeliveryWorkflowType, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, ""), nil
			},
			wantKept: true,
		},
		{
			name: "the cluster cannot say",
			describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, errors.New("frontend unavailable")
			},
			wantKept: true,
		},
		{
			name: "the cluster has forgotten it",
			describe: func(*testing.T) (*client.WorkflowExecutionDescription, error) {
				return nil, serviceerror.NewNotFound("not found")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies, err := artifacts.NewLocalDeliveryBodyStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			c := &mocks.Client{}
			c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(nil, serviceerror.NewWorkflowExecutionAlreadyStarted("started", "req", "run"))
			c.On("DescribeWorkflow", mock.Anything, delivery.ID, "").Return(tc.describe(t))
			if err := engine.NewWebhookLauncher(c, "ork-tasks", bodies, engine.DefaultWebhookDeliveryPolicy()).
				Launch(context.Background(), launcherHook, delivery); err != nil {
				t.Fatalf("Launch = %v, want queued", err)
			}
			_, err = bodies.GetDeliveryBody(context.Background(), delivery.ID, bodyDigest(body))
			if tc.wantKept && err != nil {
				t.Errorf("body = %v, want it kept", err)
			}
			if !tc.wantKept && !errors.Is(err, artifacts.ErrNotFound) {
				t.Errorf("body = %v, want it deleted", err)
			}
		})
	}
}
