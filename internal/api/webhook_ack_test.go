package api_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestWebhook_AcknowledgingPlaintextRuns: a subscription registered as
// accepting encrypted runs' data in plaintext says so, and is sent such a
// run; one registered without it is not. (control: both are sent a run that
// is not encrypted.)
func TestWebhook_AcknowledgingPlaintextRuns(t *testing.T) {
	d := newDurableNotifier(t)
	f := newFixtureWith(t, func(cfg *api.Config) { cfg.Webhooks = d.registry })
	ctx := context.Background()
	register := func(path string, ack bool) *orkstackv1.Webhook {
		resp, err := f.webhookClient().RegisterWebhook(ctx, connect.NewRequest(&orkstackv1.RegisterWebhookRequest{
			Url: d.server.URL + path, Namespace: "payments", AcknowledgePlaintextRuns: ack,
			Events: []orkstackv1.EventType{orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED},
		}))
		must.OKf(t, err, "RegisterWebhook")
		return resp.Msg.GetWebhook()
	}
	if !register("/accepts", true).GetPlaintextRunsAcknowledged() || register("/plain", false).GetPlaintextRunsAcknowledged() {
		t.Fatal("a subscription does not say what it was registered with")
	}
	listed, err := f.webhookClient().ListWebhooks(ctx, connect.NewRequest(&orkstackv1.ListWebhooksRequest{}))
	must.OKf(t, err, "ListWebhooks")
	acknowledged := 0
	for _, w := range listed.Msg.GetWebhooks() {
		if w.GetPlaintextRunsAcknowledged() {
			acknowledged++
		}
	}
	if acknowledged != 1 {
		t.Fatalf("the list shows %d acknowledged subscriptions, want 1", acknowledged)
	}

	at := time.Unix(1755302400, 0).UTC()
	for _, encrypted := range []bool{true, false} {
		run := &orkstackv1.Run{Id: "ork-ack", Namespace: "payments", OrkflowName: "pay", Status: orkstackv1.Status_STATUS_SUCCEEDED, PayloadEncrypted: encrypted}
		d.adapter.NotifyRunEvent(ctx, &orkstackv1.Event{RunId: run.GetId(), Sequence: 4, Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
			Status: orkstackv1.Status_STATUS_SUCCEEDED, Timestamp: timestamppb.New(at)}, run)
		must.OK(t, d.notifier.Wait(ctx))
		var paths []string
		for len(d.posts) > 0 {
			paths = append(paths, (<-d.posts).path)
		}
		want := 2
		if encrypted {
			want = 1
		}
		if len(paths) != want || (encrypted && paths[0] != "/accepts") {
			t.Errorf("encrypted=%v: delivered to %v, want %d delivery(ies)%s", encrypted, paths, want, map[bool]string{true: ", to /accepts"}[encrypted])
		}
	}
}

// TestUpdateWebhook_AnAcknowledgmentDoesNotMoveWithTheURLOrScope: an update
// that would carry an acknowledgment of plaintext to another URL or scope must
// say again whether it stands, and is refused otherwise, changing nothing; set
// true it is given for the new URL and scope, set false it is withdrawn; an
// update that moves neither and leaves it out keeps it. A subscription that
// never acknowledged may move freely: nothing would be carried.
func TestUpdateWebhook_AnAcknowledgmentDoesNotMoveWithTheURLOrScope(t *testing.T) {
	d := newDurableNotifier(t)
	f := newFixtureWith(t, func(cfg *api.Config) { cfg.Webhooks = d.registry })
	ctx := context.Background()
	registered, err := f.webhookClient().RegisterWebhook(ctx, connect.NewRequest(&orkstackv1.RegisterWebhookRequest{
		Url: d.server.URL + "/first", Namespace: "payments", AcknowledgePlaintextRuns: true,
	}))
	must.OKf(t, err, "RegisterWebhook")
	id := registered.Msg.GetWebhook().GetId()
	update := func(req *orkstackv1.UpdateWebhookRequest) (*orkstackv1.Webhook, error) {
		req.Id = id
		resp, err := f.webhookClient().UpdateWebhook(ctx, connect.NewRequest(req))
		if err != nil {
			return nil, err
		}
		return resp.Msg.GetWebhook(), nil
	}
	current := func() *orkstackv1.Webhook {
		listed, err := f.webhookClient().ListWebhooks(ctx, connect.NewRequest(&orkstackv1.ListWebhooksRequest{}))
		must.OKf(t, err, "ListWebhooks")
		for _, w := range listed.Msg.GetWebhooks() {
			if w.GetId() == id {
				return w
			}
		}
		t.Fatalf("webhook %s is gone", id)
		return nil
	}

	for name, req := range map[string]*orkstackv1.UpdateWebhookRequest{
		"another URL":          {Url: d.server.URL + "/second", Namespace: "payments"},
		"the whole deployment": {Url: d.server.URL + "/first"},
	} {
		_, err := update(req)
		if connectCode(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "say whether") {
			t.Errorf("%s with the field left out = %v, want InvalidArgument asking to say whether it stands", name, err)
		}
		if w := current(); !strings.HasSuffix(w.GetUrl(), "/first") || w.GetNamespace() != "payments" || !w.GetPlaintextRunsAcknowledged() {
			t.Errorf("%s: a refused update changed the subscription: %v", name, w)
		}
	}
	kept, err := update(&orkstackv1.UpdateWebhookRequest{Url: d.server.URL + "/first", Namespace: "payments",
		Events: []orkstackv1.EventType{orkstackv1.EventType_EVENT_TYPE_RUN_FAILED}})
	must.OKf(t, err, "an update of its events")
	if !kept.GetPlaintextRunsAcknowledged() {
		t.Error("an update that moved nothing dropped the acknowledgment")
	}
	moved, err := update(&orkstackv1.UpdateWebhookRequest{Url: d.server.URL + "/second", Namespace: "payments", AcknowledgePlaintextRuns: proto.Bool(true)})
	must.OKf(t, err, "a move that says it stands")
	if !moved.GetPlaintextRunsAcknowledged() || !strings.HasSuffix(moved.GetUrl(), "/second") {
		t.Errorf("a move that says it stands = %v", moved)
	}
	withdrawn, err := update(&orkstackv1.UpdateWebhookRequest{Url: d.server.URL + "/second", Namespace: "payments", AcknowledgePlaintextRuns: proto.Bool(false)})
	must.OKf(t, err, "a withdrawal")
	if withdrawn.GetPlaintextRunsAcknowledged() {
		t.Error("a withdrawal left the acknowledgment")
	}
	free, err := update(&orkstackv1.UpdateWebhookRequest{Url: d.server.URL + "/third"})
	must.OKf(t, err, "a move of a subscription that acknowledges nothing")
	if free.GetPlaintextRunsAcknowledged() {
		t.Error("a move of a subscription that acknowledged nothing gained an acknowledgment")
	}
}
