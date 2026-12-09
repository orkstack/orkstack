package api_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"go.temporal.io/api/serviceerror"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/webhooks"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// webhookJSON performs one management call and returns the status and body.
func (f *fixture) webhookJSON(t *testing.T, method, path string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := stablejson.Marshal(body)
		if err != nil {
			t.Fatalf("encode request: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, f.baseURL+path, reader)
	must.OKf(t, err, "build request")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := f.client.Do(req)
	must.OKf(t, err, "%s %s", method, path)
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	must.OKf(t, err, "read response")
	return resp.StatusCode, payload
}

func TestWebhookAPI_RegisterThenListShowsTheSubscriptionWithoutItsSecret(t *testing.T) {
	f := newFixture(t)

	status, body := f.webhookJSON(t, http.MethodPost, api.WebhookCollectionPath, map[string]any{
		"url":    "https://example.test/hooks",
		"events": []string{"RUN_SUCCEEDED", "RUN_FAILED"},
	})
	if status != http.StatusCreated {
		t.Fatalf("register status = %d, want 201: %s", status, body)
	}
	var registered struct {
		Webhook webhooks.Webhook `json:"webhook"`
	}
	if err := json.Unmarshal(body, &registered); err != nil {
		t.Fatalf("decode register response: %v (%s)", err, body)
	}
	hook := registered.Webhook
	if hook.ID == "" {
		t.Error("registration returned no id")
	}
	if hook.URL != "https://example.test/hooks" {
		t.Errorf("url = %q", hook.URL)
	}
	if len(hook.Events) != 2 {
		t.Errorf("events = %v, want the two requested", hook.Events)
	}
	if hook.Secret == "" {
		t.Error("registration disclosed no signing secret; the subscriber could never verify a delivery")
	}
	if hook.CreatedAt.IsZero() {
		t.Error("registration recorded no createdAt")
	}

	status, body = f.webhookJSON(t, http.MethodGet, api.WebhookCollectionPath, nil)
	if status != http.StatusOK {
		t.Fatalf("list status = %d, want 200: %s", status, body)
	}
	var listed struct {
		Webhooks []webhooks.Webhook `json:"webhooks"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("decode list response: %v (%s)", err, body)
	}
	if len(listed.Webhooks) != 1 {
		t.Fatalf("list returned %d webhooks, want 1: %s", len(listed.Webhooks), body)
	}
	if listed.Webhooks[0].ID != hook.ID || listed.Webhooks[0].URL != hook.URL {
		t.Errorf("listed %+v, want the registered webhook", listed.Webhooks[0])
	}
	if listed.Webhooks[0].Secret != "" {
		t.Error("list disclosed the signing secret")
	}
	if strings.Contains(string(body), hook.Secret) {
		t.Error("the list response body contains the signing secret")
	}
}

func TestWebhookAPI_ListIsEmptyBeforeAnythingIsRegistered(t *testing.T) {
	f := newFixture(t)
	status, body := f.webhookJSON(t, http.MethodGet, api.WebhookCollectionPath, nil)
	if status != http.StatusOK {
		t.Fatalf("list status = %d, want 200: %s", status, body)
	}
	var listed struct {
		Webhooks []webhooks.Webhook `json:"webhooks"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("decode list response: %v (%s)", err, body)
	}
	if len(listed.Webhooks) != 0 {
		t.Errorf("list returned %+v, want nothing", listed.Webhooks)
	}
}

func TestWebhookAPI_RejectsAnUnreachableURLAndAnUnknownEvent(t *testing.T) {
	f := newFixture(t)
	cases := []struct {
		label string
		body  map[string]any
		want  string
	}{
		{"no url", map[string]any{"events": []string{"RUN_FAILED"}}, "url is required"},
		{"relative url", map[string]any{"url": "/hooks"}, "scheme must be http or https"},
		{"unknown event", map[string]any{
			"url": "https://example.test/hooks", "events": []string{"RUN_EXPLODED"},
		}, "unknown event"},
	}
	for _, tc := range cases {
		status, body := f.webhookJSON(t, http.MethodPost, api.WebhookCollectionPath, tc.body)
		if status != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400: %s", tc.label, status, body)
		}
		if !strings.Contains(string(body), tc.want) {
			t.Errorf("%s: body %s does not explain %q", tc.label, body, tc.want)
		}
	}
	if got := f.svc.Webhooks().List(); len(got) != 0 {
		t.Errorf("a rejected registration was stored: %+v", got)
	}
}

func TestWebhookAPI_DeleteRemovesTheSubscriptionAndReportsAnUnknownID(t *testing.T) {
	f := newFixture(t)
	hook, err := f.svc.Webhooks().Register(webhooks.Registration{URL: "https://example.test/hooks"})
	must.OKf(t, err, "Register")
	itemPath := strings.Replace(api.WebhookItemPath, "{id}", hook.ID, 1)

	status, body := f.webhookJSON(t, http.MethodGet, itemPath, nil)
	if status != http.StatusOK {
		t.Fatalf("get status = %d, want 200: %s", status, body)
	}
	if status, body := f.webhookJSON(t, http.MethodDelete, itemPath, nil); status != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204: %s", status, body)
	}
	if got := f.svc.Webhooks().List(); len(got) != 0 {
		t.Errorf("after delete the registry still holds %+v", got)
	}
	status, body = f.webhookJSON(t, http.MethodDelete, itemPath, nil)
	if status != http.StatusNotFound {
		t.Errorf("deleting the same webhook twice = %d, want 404: %s", status, body)
	}
	status, body = f.webhookJSON(t, http.MethodGet,
		strings.Replace(api.WebhookItemPath, "{id}", "wh-never", 1), nil)
	if status != http.StatusNotFound {
		t.Errorf("get unknown id = %d, want 404: %s", status, body)
	}
}

// notifierFixture wires a real registry, dispatcher and notifier to a test
// receiver, which is as close to production as a unit test gets.
type notifierFixture struct {
	registry *webhooks.Registry
	notifier *webhooks.Notifier
	adapter  *api.WebhookNotifier
	server   *httptest.Server

	mu       sync.Mutex
	bodies   [][]byte
	headers  []http.Header
	received chan struct{}
}

func newNotifierFixture(t *testing.T) *notifierFixture {
	t.Helper()
	f := &notifierFixture{received: make(chan struct{}, 16)}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.bodies = append(f.bodies, body)
		f.headers = append(f.headers, r.Header.Clone())
		f.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		f.received <- struct{}{}
	}))
	t.Cleanup(f.server.Close)

	f.registry = webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	f.notifier = webhooks.NewNotifier(f.registry, webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhooktest.LoopbackPolicy()}),
		webhooks.NotifierOptions{})
	f.adapter = api.NewWebhookNotifier(f.notifier, nil)
	return f
}

func (f *notifierFixture) awaitDelivery(t *testing.T) ([]byte, http.Header) {
	t.Helper()
	select {
	case <-f.received:
	case <-time.After(10 * time.Second):
		t.Fatal("no delivery arrived")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	last := len(f.bodies) - 1
	return f.bodies[last], f.headers[last]
}

func (f *notifierFixture) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.bodies)
}

func TestWebhookNotifier_PostsASignedPayloadNamingTheRunAndItsStatus(t *testing.T) {
	f := newNotifierFixture(t)
	hook, err := f.registry.Register(webhooks.Registration{
		URL:    f.server.URL,
		Events: []webhooks.Event{webhooks.EventRunSucceeded},
		Secret: "s3cr3t",
	})
	must.OKf(t, err, "Register")

	finished := time.Unix(1755302400, 0).UTC()
	input, err := structpb.NewStruct(map[string]any{"url": "https://httpbin.org/json"})
	must.OKf(t, err, "build input")
	run := &orkstackv1.Run{
		Id:             "ork-1755302400123456789-1",
		OrkflowName:    "hello-ork",
		OrkflowVersion: "0.1.0",
		Status:         orkstackv1.Status_STATUS_SUCCEEDED,
		Input:          &orkstackv1.Payload{Data: input},
		FinishedAt:     timestamppb.New(finished),
		TaskRuns: []*orkstackv1.TaskRun{{
			TaskId: "fetch",
			Status: orkstackv1.Status_STATUS_SUCCEEDED,
		}},
	}
	f.adapter.NotifyRunEvent(context.Background(), &orkstackv1.Event{
		RunId:     run.GetId(),
		Sequence:  5,
		Type:      orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
		Status:    orkstackv1.Status_STATUS_SUCCEEDED,
		Timestamp: timestamppb.New(finished),
	}, run)

	body, headers := f.awaitDelivery(t)
	if headers.Get(webhooks.SequenceHeader) != "5" {
		t.Errorf("%s = %q, want the event's sequence 5", webhooks.SequenceHeader, headers.Get(webhooks.SequenceHeader))
	}
	if !webhooks.Verify("s3cr3t", body, headers.Get(webhooks.SignatureHeader)) {
		t.Errorf("the delivery signature does not verify against the body")
	}
	if headers.Get(webhooks.WebhookHeader) != hook.ID {
		t.Errorf("%s = %q, want %q", webhooks.WebhookHeader, headers.Get(webhooks.WebhookHeader), hook.ID)
	}
	if headers.Get(webhooks.EventHeader) != "RUN_SUCCEEDED" {
		t.Errorf("%s = %q", webhooks.EventHeader, headers.Get(webhooks.EventHeader))
	}

	var payload struct {
		RunID       string             `json:"runId"`
		OrkflowName string             `json:"orkflowName"`
		Status      string             `json:"status"`
		Timestamp   string             `json:"timestamp"`
		Sequence    int64              `json:"sequence"`
		Run         stablejson.RawJSON `json:"run"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode payload: %v (%s)", err, body)
	}
	if payload.Sequence != 5 {
		t.Errorf("sequence = %d, want the event's sequence 5", payload.Sequence)
	}
	if payload.RunID != run.GetId() {
		t.Errorf("runId = %q, want %q", payload.RunID, run.GetId())
	}
	if payload.OrkflowName != "hello-ork" {
		t.Errorf("orkflowName = %q, want hello-ork", payload.OrkflowName)
	}
	if payload.Status != "SUCCEEDED" {
		t.Errorf("status = %q, want SUCCEEDED without its proto prefix", payload.Status)
	}
	if payload.Timestamp != "2025-08-16T00:00:00Z" {
		t.Errorf("timestamp = %q, want the transition's", payload.Timestamp)
	}

	// The embedded run is the same JSON the rest of the API emits, enum
	// dialect included, and it is the whole run rather than a summary.
	wantRun, err := api.MarshalJSON(run)
	must.OKf(t, err, "MarshalJSON")
	var got, want map[string]any
	if err := json.Unmarshal(payload.Run, &got); err != nil {
		t.Fatalf("decode embedded run: %v", err)
	}
	if err := json.Unmarshal(wantRun, &want); err != nil {
		t.Fatalf("decode expected run: %v", err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("embedded run =\n%v\nwant\n%v", got, want)
	}
	if got["status"] != "SUCCEEDED" {
		t.Errorf("embedded run status = %v, want the short enum dialect", got["status"])
	}
	if got["taskRuns"] == nil {
		t.Error("embedded run carries no task runs")
	}
}

func TestWebhookNotifier_NilAdapterIsInert(t *testing.T) {
	var adapter *api.WebhookNotifier
	if api.NewWebhookNotifier(nil, nil) != nil {
		t.Error("NewWebhookNotifier(nil) returned a live adapter")
	}
	// Calling through a nil adapter must not panic: it is what "webhooks are
	// switched off" looks like at every call site.
	adapter.NotifyRunEvent(context.Background(),
		&orkstackv1.Event{Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED},
		&orkstackv1.Run{Id: "ork-1-1"})
}

func TestSubmitRun_AnnouncesARunThatNeverReachedTemporal(t *testing.T) {
	// A run that fails to start is still a run that failed. A subscriber must
	// see it, because nothing downstream will ever report it.
	f := newNotifierFixture(t)
	if _, err := f.registry.Register(webhooks.Registration{
		URL:    f.server.URL,
		Events: []webhooks.Event{webhooks.EventRunFailed},
		Secret: "s3cr3t",
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	fixture := newFixtureWithNotifier(t, f.adapter)
	fixture.starter.err = serviceerror.NewFailedPrecondition("temporal is unreachable")
	ctx := context.Background()
	if _, err := fixture.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := fixture.runClient().SubmitRun(ctx,
		connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello-ork"})); err == nil {
		t.Fatal("SubmitRun succeeded even though the starter failed")
	}

	body, headers := f.awaitDelivery(t)
	if !webhooks.Verify("s3cr3t", body, headers.Get(webhooks.SignatureHeader)) {
		t.Error("the delivery signature does not verify against the body")
	}
	// Its stream shows RUN_CREATED at 1 and RUN_FAILED at 2, and the
	// delivery carries the sequence the stream shows.
	if headers.Get(webhooks.SequenceHeader) != "2" {
		t.Errorf("%s = %q, want 2, the RUN_FAILED event's sequence", webhooks.SequenceHeader, headers.Get(webhooks.SequenceHeader))
	}
	var payload struct {
		Status   string `json:"status"`
		Sequence int64  `json:"sequence"`
		Run      struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		} `json:"run"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode payload: %v (%s)", err, body)
	}
	if payload.Status != "FAILED" {
		t.Errorf("status = %q, want FAILED", payload.Status)
	}
	if payload.Sequence != 2 {
		t.Errorf("sequence = %d, want 2, the RUN_FAILED event's sequence", payload.Sequence)
	}
	if payload.Run.Error.Code != "RUN_START_FAILED" {
		t.Errorf("run error code = %q, want RUN_START_FAILED", payload.Run.Error.Code)
	}
}

// endingLauncher is the cluster's one start per delivery id.
type endingLauncher struct {
	mu      sync.Mutex
	started map[string]int
}

func (l *endingLauncher) Launch(_ context.Context, _ webhooks.Webhook, d webhooks.Delivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.started[d.ID]++
	return nil
}

// TestWebhookNotifier_QueueEndingOnceAcrossSweeps: the ending the archive
// sweep builds for a run that closed failed with none of its own is queued
// as any RUN_FAILED is, under one id per subscription however many sweeps
// queue it.
func TestWebhookNotifier_QueueEndingOnceAcrossSweeps(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	if _, err := registry.Register(webhooks.Registration{URL: "https://a.example/hook"}); err != nil {
		t.Fatal(err)
	}
	launcher := &endingLauncher{started: map[string]int{}}
	notifier := api.NewWebhookNotifier(webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{Launcher: launcher}), nil)
	at := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	event := &orkstackv1.Event{RunId: "ork-r", Sequence: 7, Type: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED,
		Status: orkstackv1.Status_STATUS_FAILED, Timestamp: timestamppb.New(at)}
	run := &orkstackv1.Run{Id: "ork-r", OrkflowName: "wf", Status: orkstackv1.Status_STATUS_FAILED}
	for range 2 {
		refused, err := notifier.QueueEnding(context.Background(), event, run)
		if err != nil || refused != nil {
			t.Fatalf("QueueEnding = %v, %v", refused, err)
		}
	}
	if len(launcher.started) != 1 {
		t.Fatalf("started %v, want one delivery, launched twice under one id", launcher.started)
	}
	for id, n := range launcher.started {
		if n != 2 || !webhooks.ValidDeliveryID(id) {
			t.Fatalf("delivery %s launched %d times, want a valid id launched twice", id, n)
		}
	}
}

// A delivery's run is rendered only once a subscription matches (the
// notifier's NotifyRun), and that changes nothing a subscriber receives: the
// body's run is byte-for-byte the run without its fan-out items, its
// force-cancel record and the trace context it was started in.
func TestWebhookNotifier_DeliveredRunIsTheRunAsEncodedForSubscribers(t *testing.T) {
	f := newNotifierFixture(t)
	_, err := f.registry.Register(webhooks.Registration{URL: f.server.URL, Secret: "s"})
	must.OKf(t, err, "Register")

	finished := time.Unix(1755302400, 0).UTC()
	input, err := structpb.NewStruct(map[string]any{"rows": 3.0})
	must.OKf(t, err, "build input")
	run := func(withHidden bool) *orkstackv1.Run {
		r := &orkstackv1.Run{
			Id:             "ork-lazy-body-1",
			OrkflowName:    "etl",
			OrkflowVersion: "0.1.0",
			Namespace:      "default",
			Status:         orkstackv1.Status_STATUS_SUCCEEDED,
			Input:          &orkstackv1.Payload{Data: input},
			FinishedAt:     timestamppb.New(finished),
			TaskRuns: []*orkstackv1.TaskRun{
				{TaskId: "split", Status: orkstackv1.Status_STATUS_SUCCEEDED},
				{TaskId: "convert", Status: orkstackv1.Status_STATUS_SUCCEEDED},
			},
		}
		if withHidden {
			r.Traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
			r.ForceCancelRecord = "record"
			r.TaskRuns[1].Items = []*orkstackv1.TaskRun{{TaskId: "convert", Status: orkstackv1.Status_STATUS_SUCCEEDED}}
		}
		return r
	}
	want, err := api.MarshalJSON(run(false))
	must.OKf(t, err, "encode the expected run")

	f.adapter.NotifyRunEvent(context.Background(), &orkstackv1.Event{
		RunId:     "ork-lazy-body-1",
		Sequence:  9,
		Type:      orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
		Status:    orkstackv1.Status_STATUS_SUCCEEDED,
		Timestamp: timestamppb.New(finished),
	}, run(true))

	body, _ := f.awaitDelivery(t)
	var payload struct {
		Run stablejson.RawJSON `json:"run"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode payload: %v (%s)", err, body)
	}
	if !bytes.Equal(payload.Run, want) {
		t.Errorf("delivered run =\n%s\nwant\n%s", payload.Run, want)
	}
}
