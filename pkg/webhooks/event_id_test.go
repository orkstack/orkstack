package webhooks_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// idLauncher is a Launcher that notes each delivery it is handed.
type idLauncher struct {
	mu  sync.Mutex
	got []webhooks.Delivery
}

func (l *idLauncher) Launch(_ context.Context, _ webhooks.Webhook, d webhooks.Delivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got = append(l.got, d)
	return nil
}

func (l *idLauncher) deliveries() []webhooks.Delivery {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]webhooks.Delivery(nil), l.got...)
}

// replica is one engine process's notifier over a registry every replica
// shares, as the durable registry is shared by every engine.
func replica(registry *webhooks.Registry, launcher webhooks.Launcher, options webhooks.NotifierOptions) *webhooks.Notifier {
	options.Launcher = launcher
	return webhooks.NewNotifier(registry, webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhooktest.LoopbackPolicy()}), options)
}

// F3: a PublishEvent retried on another replica announces the same event
// again. Each replica must queue it under the same id, so the cluster starts
// the delivery once.
func TestNotifier_TheSameEventIsQueuedUnderOneIDOnEveryReplica(t *testing.T) {
	target := newReceiver(t, 200)
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: target.server.URL})
	mustRegister(t, registry, webhooks.Registration{URL: target.server.URL})

	idsOf := func(delivery webhooks.Delivery) map[string]string {
		launcher := &idLauncher{}
		n := replica(registry, launcher, webhooks.NotifierOptions{})
		n.NotifyRun(context.Background(), delivery, nil)
		if err := n.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		ids := map[string]string{}
		for _, d := range launcher.deliveries() {
			if !webhooks.ValidDeliveryID(d.ID) {
				t.Fatalf("delivery id %q is not a delivery id", d.ID)
			}
			if !d.QueuedAt.Equal(delivery.Timestamp) {
				t.Errorf("QueuedAt = %s, want the event's instant %s", d.QueuedAt, delivery.Timestamp)
			}
			ids[d.ID] = d.ID
		}
		return ids
	}

	first, second := idsOf(runDelivery()), idsOf(runDelivery())
	if len(first) != 2 {
		t.Fatalf("one replica queued %d distinct ids for 2 subscriptions, want 2: %v", len(first), first)
	}
	for id := range first {
		if _, ok := second[id]; !ok {
			t.Errorf("a second replica announcing the same event queued ids %v, the first %v: want the same", second, first)
			break
		}
	}

	next := runDelivery()
	next.Sequence++
	for id := range idsOf(next) {
		if _, ok := first[id]; ok {
			t.Errorf("the next event of the run reuses id %s", id)
		}
	}
}

// An event with no instant of its own has nothing to derive an id from: it
// keeps a fresh id, as before.
func TestNotifier_AnEventWithoutAnInstantKeepsAFreshID(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: newReceiver(t, 200).server.URL})
	d := runDelivery()
	d.Timestamp = time.Time{}
	seen := map[string]bool{}
	for range 2 {
		launcher := &idLauncher{}
		n := replica(registry, launcher, webhooks.NotifierOptions{})
		n.NotifyRun(context.Background(), d, nil)
		if err := n.Wait(context.Background()); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if got := launcher.deliveries(); len(got) != 1 {
			t.Fatalf("queued %d deliveries, want 1", len(got))
		}
		for _, got := range launcher.deliveries() {
			if seen[got.ID] {
				t.Fatalf("id %s queued twice for an event with no instant", got.ID)
			}
			seen[got.ID] = true
		}
	}
}

type notQueuedRecorder struct {
	mu      sync.Mutex
	results []webhooks.Result
	reasons []string
}

func (r *notQueuedRecorder) options() webhooks.NotifierOptions {
	return webhooks.NotifierOptions{
		Record: func(_ context.Context, res webhooks.Result) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.results = append(r.results, res)
			return nil
		},
		OnNotQueued: func(_ context.Context, _ string, reason string) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.reasons = append(r.reasons, reason)
		},
	}
}

// A run body that cannot be encoded loses the delivery for every matching
// subscription: each gets a not-queued record, so an operator can redeliver.
func TestNotifier_AnUnencodableRunLeavesANotQueuedRecordPerSubscription(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	a := mustRegister(t, registry, webhooks.Registration{URL: newReceiver(t, 200).server.URL})
	b := mustRegister(t, registry, webhooks.Registration{URL: newReceiver(t, 200).server.URL})
	rec := &notQueuedRecorder{}
	launcher := &idLauncher{}
	n := replica(registry, launcher, rec.options())

	n.NotifyRun(context.Background(), runDelivery(), func() (stablejson.RawJSON, error) { return nil, errors.New("run too odd") })
	if err := n.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := launcher.deliveries(); len(got) != 0 {
		t.Fatalf("launched %d deliveries for a run that could not be encoded", len(got))
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.results) != 2 {
		t.Fatalf("recorded %d not-queued deliveries, want 2 (one per subscription)", len(rec.results))
	}
	hooks := map[string]bool{a.ID: true, b.ID: true}
	for _, res := range rec.results {
		if res.BodySHA256 != "" || res.Signature != "" {
			t.Errorf("record claims a body digest %q for a body never built", res.BodySHA256)
		}
		if !hooks[res.WebhookID] || res.Delivered || !webhooks.ValidDeliveryID(res.DeliveryID) || res.RunID != runDelivery().RunID {
			t.Errorf("unexpected record %+v", res)
		}
	}
	if len(rec.reasons) != 2 || rec.reasons[0] != webhooks.NotQueuedBodyUnencodable {
		t.Errorf("not-queued metric reasons = %v, want 2 × %s", rec.reasons, webhooks.NotQueuedBodyUnencodable)
	}
}

// A delivery id that cannot be made is a delivery that cannot be queued: it
// leaves a not-queued record too.
func TestNotifier_AnIDFailureLeavesANotQueuedRecord(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	hook := mustRegister(t, registry, webhooks.Registration{URL: newReceiver(t, 200).server.URL})
	rec := &notQueuedRecorder{}
	opts := rec.options()
	opts.NewDeliveryID = func(time.Time) (string, error) { return "", errors.New("no entropy") }
	n := replica(registry, &idLauncher{}, opts)

	n.Notify(context.Background(), sampleDelivery())
	if err := n.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.results) != 1 || rec.results[0].WebhookID != hook.ID || !webhooks.ValidDeliveryID(rec.results[0].DeliveryID) {
		t.Fatalf("records = %+v, want one not-queued record of %s under a valid id", rec.results, hook.ID)
	}
	if len(rec.reasons) != 1 || rec.reasons[0] != webhooks.NotQueuedUnknown {
		t.Errorf("reasons = %v", rec.reasons)
	}
}

// F1: the subscriptions cannot be read, so no delivery can be named; the event
// is counted on the not-queued metric rather than lost unseen.
func TestNotifier_ALookupFailureIsCountedNotQueued(t *testing.T) {
	store := &countingStore{deliveryErr: errors.New("store down")}
	registry := webhooks.NewDurableRegistry(store, webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	rec := &notQueuedRecorder{}
	n := replica(registry, &idLauncher{}, rec.options())
	n.Notify(context.Background(), sampleDelivery())
	_ = n.Wait(context.Background())
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.reasons) != 1 || rec.reasons[0] != webhooks.NotQueuedUnknown {
		t.Fatal("a failed subscription lookup was neither counted on the not-queued metric nor recorded")
	}
}

// H1: a not-queued record never takes the id the delivery is (or was, on
// another replica) queued under: that record is create-only, and the real
// delivery's would find it there and leave a delivered event listed as unsent.
func TestNotifier_ANotQueuedRecordDoesNotTakeTheDerivedID(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: newReceiver(t, 200).server.URL})
	rec := &notQueuedRecorder{}
	refusing := &failingLauncher{}
	n := replica(registry, refusing, rec.options())
	n.Notify(context.Background(), sampleDelivery())
	if err := n.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.results) != 1 || len(refusing.ids) != 1 {
		t.Fatalf("records %d, launches %d, want 1 each", len(rec.results), len(refusing.ids))
	}
	if rec.results[0].DeliveryID == refusing.ids[0] || !webhooks.ValidDeliveryID(rec.results[0].DeliveryID) {
		t.Errorf("not-queued record %q shares the derived id %q or is malformed", rec.results[0].DeliveryID, refusing.ids[0])
	}
}

type failingLauncher struct{ ids []string }

func (l *failingLauncher) Launch(_ context.Context, _ webhooks.Webhook, d webhooks.Delivery) error {
	l.ids = append(l.ids, d.ID)
	return &webhooks.NotQueuedError{Reason: "the engine could not start it", Code: webhooks.NotQueuedNotStarted, Err: errors.New("frontend down")}
}

// TestEventDeliveryID: an event's delivery id is valid, the same for the same
// event and subscription, and different when any one part of it differs.
func TestEventDeliveryID(t *testing.T) {
	at := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	id := webhooks.EventDeliveryID("default", "ork-r", "wh-a", webhooks.EventTaskFailed, 3, "build", at)
	if !webhooks.ValidDeliveryID(id) || id != webhooks.EventDeliveryID("default", "ork-r", "wh-a", webhooks.EventTaskFailed, 3, "build", at) {
		t.Fatalf("id %q is not valid and stable", id)
	}
	for name, other := range map[string]string{
		"namespace": webhooks.EventDeliveryID("other", "ork-r", "wh-a", webhooks.EventTaskFailed, 3, "build", at),
		"run":       webhooks.EventDeliveryID("default", "ork-s", "wh-a", webhooks.EventTaskFailed, 3, "build", at),
		"webhook":   webhooks.EventDeliveryID("default", "ork-r", "wh-b", webhooks.EventTaskFailed, 3, "build", at),
		"event":     webhooks.EventDeliveryID("default", "ork-r", "wh-a", webhooks.EventRunFailed, 3, "build", at),
		"sequence":  webhooks.EventDeliveryID("default", "ork-r", "wh-a", webhooks.EventTaskFailed, 4, "build", at),
		"task":      webhooks.EventDeliveryID("default", "ork-r", "wh-a", webhooks.EventTaskFailed, 3, "test", at),
		"instant":   webhooks.EventDeliveryID("default", "ork-r", "wh-a", webhooks.EventTaskFailed, 3, "build", at.Add(time.Nanosecond)),
	} {
		if other == id {
			t.Errorf("a different %s gives the same id %q", name, id)
		}
	}
}
