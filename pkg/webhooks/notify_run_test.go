package webhooks_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// countingBody is a RunBody that counts how often the notifier asked for the
// run's bytes. A run's body is the costly part of a delivery (the whole run,
// every task row), so the count is what NotifyRun's laziness is held to.
type countingBody struct {
	mu    sync.Mutex
	calls int
	body  stablejson.RawJSON
	err   error
}

func (c *countingBody) encode() (stablejson.RawJSON, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return c.body, c.err
}

func (c *countingBody) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

// lazyRun is a run body no receiver could mistake for another delivery's.
var lazyRun = stablejson.RawJSON(`{"id":"ork-lazy-1","orkflowName":"etl","status":"SUCCEEDED","taskRuns":[{"taskId":"t0"}]}`)

// runDelivery is sampleDelivery without its run: NotifyRun supplies it.
func runDelivery() webhooks.Delivery {
	d := sampleDelivery()
	d.Run = nil
	return d
}

func TestNotifier_NotifyRunEncodesNothingWithoutAMatchingSubscription(t *testing.T) {
	target := newReceiver(t, http.StatusOK)
	failedOnly := []webhooks.Event{webhooks.EventRunFailed}
	durableFailed := &countingStore{hooks: []webhooks.Webhook{{ID: "whk-failed", URL: target.server.URL, Secret: "s", Events: failedOnly}}}
	cases := []struct {
		name     string
		registry func(t *testing.T) *webhooks.Registry
		delivery func() webhooks.Delivery
		// withheld is how often the withheld metric must be told.
		withheld int
		// looked, when set, says whether the registry's store was read.
		looked func() bool
	}{
		{
			name: "an empty registry",
			registry: func(*testing.T) *webhooks.Registry {
				return webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
			},
			delivery: runDelivery,
		},
		{
			name: "a subscription to another event",
			registry: func(t *testing.T) *webhooks.Registry {
				r := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
				mustRegister(t, r, webhooks.Registration{URL: target.server.URL, Events: failedOnly})
				return r
			},
			delivery: runDelivery,
		},
		{
			// The durable registry looks up off the caller's goroutine: the
			// encoder must not run there either.
			name: "a durable subscription to another event",
			registry: func(*testing.T) *webhooks.Registry {
				return webhooks.NewDurableRegistry(durableFailed, webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
			},
			delivery: runDelivery,
			looked: func() bool {
				durableFailed.mu.Lock()
				defer durableFailed.mu.Unlock()
				return durableFailed.deliveryRead == 1
			},
		},
		{
			// A run whose payloads are encrypted goes only to a subscription
			// that accepted it in plaintext; one that did not matches the
			// event and is still never sent the body, so nothing encodes it.
			name: "only a subscription the delivery is withheld from",
			registry: func(t *testing.T) *webhooks.Registry {
				r := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
				mustRegister(t, r, webhooks.Registration{URL: target.server.URL})
				return r
			},
			delivery: func() webhooks.Delivery {
				d := runDelivery()
				d.PayloadEncrypted = true
				return d
			},
			withheld: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := &countingBody{body: lazyRun}
			var mu sync.Mutex
			withheld := 0
			notifier := webhooks.NewNotifier(tc.registry(t), webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhooktest.LoopbackPolicy()}),
				webhooks.NotifierOptions{OnWithheld: func(context.Context, string, string) {
					mu.Lock()
					withheld++
					mu.Unlock()
				}})
			if queued := notifier.NotifyRun(context.Background(), tc.delivery(), body.encode); queued != 0 {
				t.Errorf("queued %d deliveries, want none", queued)
			}
			drain(t, notifier)
			if n := body.count(); n != 0 {
				t.Errorf("the run was encoded %d times for a transition no subscription is sent; want 0", n)
			}
			if n := target.count(); n != 0 {
				t.Errorf("the receiver got %d POSTs, want none", n)
			}
			mu.Lock()
			defer mu.Unlock()
			if withheld != tc.withheld {
				t.Errorf("the withheld metric was told %d times, want %d", withheld, tc.withheld)
			}
			if tc.looked != nil && !tc.looked() {
				t.Errorf("the durable store was not read once: the case proves nothing about matching")
			}
		})
	}
}

func TestNotifier_NotifyRunEncodesOnceForEveryMatchingSubscription(t *testing.T) {
	for _, durable := range []bool{false, true} {
		name := "in-memory registry"
		if durable {
			name = "durable registry"
		}
		t.Run(name, func(t *testing.T) {
			first := newReceiver(t, http.StatusOK)
			second := newReceiver(t, http.StatusOK)
			elsewhere := newReceiver(t, http.StatusOK)
			var registry *webhooks.Registry
			if durable {
				registry = webhooks.NewDurableRegistry(&countingStore{hooks: []webhooks.Webhook{
					{ID: "whk-1", URL: first.server.URL, Secret: "s1"},
					{ID: "whk-2", URL: second.server.URL, Secret: "s2"},
					{ID: "whk-3", URL: elsewhere.server.URL, Secret: "s3", Events: []webhooks.Event{webhooks.EventRunFailed}},
				}}, webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
			} else {
				registry = webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
				mustRegister(t, registry, webhooks.Registration{URL: first.server.URL})
				mustRegister(t, registry, webhooks.Registration{URL: second.server.URL})
				mustRegister(t, registry, webhooks.Registration{URL: elsewhere.server.URL, Events: []webhooks.Event{webhooks.EventRunFailed}})
			}
			body := &countingBody{body: lazyRun}
			notifier := webhooks.NewNotifier(registry, webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhooktest.LoopbackPolicy()}),
				webhooks.NotifierOptions{})

			notifier.NotifyRun(context.Background(), runDelivery(), body.encode)
			drain(t, notifier)

			if n := body.count(); n != 1 {
				t.Errorf("the run was encoded %d times for two matching subscriptions; want once, shared", n)
			}
			for i, rec := range []*receiver{first, second} {
				if rec.count() != 1 {
					t.Fatalf("subscriber %d got %d POSTs, want 1", i+1, rec.count())
				}
				posted, _ := rec.request(0)
				var payload struct {
					Run stablejson.RawJSON `json:"run"`
				}
				if err := json.Unmarshal(posted, &payload); err != nil {
					t.Fatalf("subscriber %d: decode body: %v (%s)", i+1, err, posted)
				}
				if !bytes.Equal(payload.Run, lazyRun) {
					t.Errorf("subscriber %d's run =\n%s\nwant the encoder's bytes\n%s", i+1, payload.Run, lazyRun)
				}
			}
			if elsewhere.count() != 0 {
				t.Errorf("the RUN_FAILED subscriber got %d POSTs for RUN_SUCCEEDED", elsewhere.count())
			}
		})
	}
}

func TestNotifier_NotifyRunSendsNothingWhenTheRunCannotBeEncoded(t *testing.T) {
	cases := []struct {
		name     string
		registry func(url string) *webhooks.Registry
	}{
		{
			name: "in-memory registry",
			registry: func(url string) *webhooks.Registry {
				r := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
				mustRegister(t, r, webhooks.Registration{URL: url})
				return r
			},
		},
		{
			// The durable registry encodes off the caller's goroutine: a
			// failure there is logged all the same.
			name: "durable registry",
			registry: func(url string) *webhooks.Registry {
				return webhooks.NewDurableRegistry(&countingStore{hooks: []webhooks.Webhook{{ID: "whk-1", URL: url, Secret: "s"}}},
					webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := newReceiver(t, http.StatusOK)
			logs := &syncBuffer{}
			notifier := webhooks.NewNotifier(tc.registry(target.server.URL), webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhooktest.LoopbackPolicy()}),
				webhooks.NotifierOptions{Logger: slog.New(slog.NewTextHandler(logs, nil))})
			body := &countingBody{err: errors.New("the run has no JSON form")}

			if queued := notifier.NotifyRun(context.Background(), runDelivery(), body.encode); queued != 0 {
				t.Errorf("queued %d deliveries of a run that could not be encoded", queued)
			}
			drain(t, notifier)

			if n := body.count(); n != 1 {
				t.Errorf("the encoder ran %d times, want once", n)
			}
			if target.count() != 0 {
				t.Errorf("the receiver got %d POSTs of a run that could not be encoded", target.count())
			}
			for _, want := range []string{"webhook encode run", "the run has no JSON form", "run_id=" + runDelivery().RunID} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("log does not contain %q:\n%s", want, logs.String())
				}
			}
		})
	}
}
