package api_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// TestWebhookNotifier_WithholdsARunWhoseDataIsEncrypted: an event of a run
// whose payloads are encrypted reaches no subscriber, whose body would carry
// the run's input and output in plaintext. (control: the same event of a run
// that is not encrypted, sent after it, arrives, so the notifier was
// working, and it is the one delivery the subscriber was sent.)
func TestWebhookNotifier_WithholdsARunWhoseDataIsEncrypted(t *testing.T) {
	f := newNotifierFixture(t)
	_, err := f.registry.Register(webhooks.Registration{URL: f.server.URL, Events: []webhooks.Event{webhooks.EventRunSucceeded}, Secret: "s3cr3t"})
	must.OKf(t, err, "Register")
	at := time.Unix(1755302400, 0).UTC()
	event := func(run *orkstackv1.Run) *orkstackv1.Event {
		return &orkstackv1.Event{RunId: run.GetId(), Sequence: 3, Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
			Status: orkstackv1.Status_STATUS_SUCCEEDED, Timestamp: timestamppb.New(at)}
	}
	sealed := &orkstackv1.Run{Id: "ork-sealed", OrkflowName: "hello-ork", Status: orkstackv1.Status_STATUS_SUCCEEDED, PayloadEncrypted: true}
	plain := &orkstackv1.Run{Id: "ork-plain", OrkflowName: "hello-ork", Status: orkstackv1.Status_STATUS_SUCCEEDED}

	f.adapter.NotifyRunEvent(context.Background(), event(sealed), sealed)
	f.adapter.NotifyRunEvent(context.Background(), event(plain), plain)
	body, _ := f.awaitDelivery(t)
	must.OK(t, f.notifier.Wait(context.Background()))
	if f.count() != 1 || !strings.Contains(string(body), `"runId":"ork-plain"`) {
		t.Fatalf("the subscriber was sent %d deliveries, the last %s; want only the run that is not encrypted", f.count(), body)
	}
}

// TestRedeliverWebhook_RefusesARunWhoseDataIsEncrypted: a redelivery is built
// from the run as it reads now, so a run whose payloads are encrypted is not
// sent again in plaintext by hand either: refused, saying nothing was sent,
// and nothing is posted or recorded. (control: the original was delivered to
// the same subscription before the run read as encrypted.)
func TestRedeliverWebhook_RefusesARunWhoseDataIsEncrypted(t *testing.T) {
	f := newDeliveryFixture(t, http.StatusBadGateway)
	original, run, _ := f.failedOriginal(t)
	sealed := proto.Clone(run).(*orkstackv1.Run)
	sealed.PayloadEncrypted = true
	f.runs.Save(sealed)
	f.receiver.answer(http.StatusOK)
	before, recordsBefore := f.receiver.count(), len(f.store.Documents())

	_, err := f.svc.RedeliverWebhook(context.Background(),
		connect.NewRequest(&orkstackv1.RedeliverWebhookRequest{Id: original.GetId()}))
	wantCode(t, err, connect.CodeFailedPrecondition, "a run whose data is encrypted")
	if err != nil && (!strings.Contains(err.Error(), "nothing was sent") || !strings.Contains(err.Error(), "encrypted")) {
		t.Errorf("refusal %q does not say the run is encrypted and nothing was sent", err)
	}
	if f.receiver.count() != before || len(f.store.Documents()) != recordsBefore {
		t.Error("a refused redelivery posted or recorded something")
	}
}
