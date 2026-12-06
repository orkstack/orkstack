//go:build integration

package main

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/mototest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// TestIntegration_ExampleOrdersSQSStartsOneRun is the gate of the SQS event
// source example: examples/orders-sqs.ork.yaml and
// examples/orders-sqs.source.yaml created from their files, with `uses: sqs`
// resolved to this tree's source-sqs image, Orkers that hold the
// EXAMPLE_AWS_* credentials the example's secrets name under the
// `env:EXAMPLE_*` floor, and nothing changed but where Moto is, given as
// flags. A cancelled order is filtered; a created one starts exactly one run,
// which succeeds with the order id of the message.
func TestIntegration_ExampleOrdersSQSStartsOneRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	requireServiceHost(t)
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	// The instance runs on a network of its own, so it reads Moto where the
	// host publishes it, as host.docker.internal, exactly as the example
	// says (TestIntegration_OrdersEventSourceExample does the same for NATS).
	gateway := bridgeGateway(ctx, t)
	m, err := mototest.StartPublished(ctx, root, brokerProofID(), dextest.ProcessOwner(), gateway)
	if errors.Is(err, mototest.ErrAbsent) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := m.Stop(ctx); err != nil {
			t.Errorf("stop Moto: %v", err)
		}
	})
	// The queue and its dead-letter queue, as scripts/dev-seed.sh creates them.
	motoSQS(ctx, t, m.URL(), url.Values{"Action": {"CreateQueue"}, "QueueName": {"orders-dlq"}})
	motoSQS(ctx, t, m.URL(), url.Values{"Action": {"CreateQueue"}, "QueueName": {"orders"},
		"Attribute.1.Name":  {"RedrivePolicy"},
		"Attribute.1.Value": {`{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:123456789012:orders-dlq","maxReceiveCount":"5"}`}})

	orkerEnv := []string{
		"EXAMPLE_AWS_ACCESS_KEY_ID=test",
		"EXAMPLE_AWS_SECRET_ACCESS_KEY=test",
		"ORK_ORKER_SECRET_ALLOW=env:EXAMPLE_*",
	}
	s := exampleSourceStack(ctx, t, "orders-sqs", "sqs", "orders-sqs",
		sourcestack.OrkerSpec{Name: "orker-a", Env: orkerEnv}, sourcestack.OrkerSpec{Name: "orker-b", Env: orkerEnv})
	_, port, err := net.SplitHostPort(m.Published)
	must.OK(t, err)
	endpoint := "http://host.docker.internal:" + port
	source := createExampleSource(t, s, "orders-sqs",
		"--with", "endpoint="+endpoint, "--with", "queue_url="+endpoint+"/123456789012/orders")
	s.AwaitState(source, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)

	queue := m.URL() + "/123456789012/orders"
	for _, body := range []string{`{"kind":"cancelled","id":"o-1000"}`, `{"kind":"created","id":"o-1001"}`} {
		motoSQS(ctx, t, m.URL(), url.Values{"Action": {"SendMessage"}, "QueueUrl": {queue}, "MessageBody": {body}})
	}
	accepted := s.AwaitReceipt(source, "an ACCEPTED receipt", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
	})
	if accepted.GetRunId() == "" || !strings.HasPrefix(accepted.GetMessageId(), "sqs:orders:") {
		t.Fatalf("the receipt %v; want a run and a message id sqs:orders:<id>", accepted)
	}
	filtered := s.AwaitReceipt(source, "a FILTERED receipt", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED
	})
	if filtered.GetRunId() != "" || filtered.GetMessageId() == accepted.GetMessageId() {
		t.Fatalf("the filtered receipt %v; want no run, and another message than %s", filtered, accepted.GetMessageId())
	}
	run := s.AwaitRun(accepted.GetRunId())
	if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || run.GetOrkflowName() != "orders-sqs" {
		t.Fatalf("the run %s of %s ended %v: %v; want orders-sqs SUCCEEDED", run.GetId(), run.GetOrkflowName(),
			run.GetStatus(), run.GetError())
	}
	result, _ := taskRunOf(t, run, "echo").GetOutput().GetData().AsMap()["result"].(map[string]any)
	if got := result["order"]; got != "o-1001" {
		t.Fatalf("the run's echo values order = %v, want o-1001: %v", got, taskRunOf(t, run, "echo").GetOutput())
	}

	// Exactly one run, and each message settled once: the created order
	// accepted once and the cancelled one never, whatever was released on
	// the way. The list is read after the run ended.
	list := &orkstackv1.ListRunsResponse{}
	must.OK(t, api.UnmarshalJSON([]byte(s.MustCLI("run", "list", "--filter", "orkflow_name=orders-sqs", "--json")), list))
	if len(list.GetRuns()) != 1 || list.GetRuns()[0].GetId() != run.GetId() {
		t.Fatalf("runs of orders-sqs: %v; want only %s", list.GetRuns(), run.GetId())
	}
	settled := map[string]map[orkstackv1.ReceiptOutcome]int{}
	for _, r := range exampleReceipts(t, s, source) {
		if settled[r.GetMessageId()] == nil {
			settled[r.GetMessageId()] = map[orkstackv1.ReceiptOutcome]int{}
		}
		settled[r.GetMessageId()][r.GetOutcome()]++
	}
	if got := settled[accepted.GetMessageId()]; got[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 1 {
		t.Fatalf("the created order's receipts count %v; want one accepted", got)
	}
	if got := settled[filtered.GetMessageId()]; got[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 0 {
		t.Fatalf("the cancelled order's receipts count %v; want it never accepted", got)
	}
	if len(settled) != 2 {
		t.Fatalf("receipts name the messages %v; want the two sent", settled)
	}
}
