package webhooks_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// dedupingLauncher is the cluster's REJECT_DUPLICATE: a delivery id it has
// started once is not started again, and the repeat counts as queued.
type dedupingLauncher struct {
	mu      sync.Mutex
	started map[string]webhooks.Delivery
	refuse  error
}

func (l *dedupingLauncher) Launch(_ context.Context, _ webhooks.Webhook, delivery webhooks.Delivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.refuse != nil {
		return l.refuse
	}
	if l.started == nil {
		l.started = map[string]webhooks.Delivery{}
	}
	l.started[delivery.ID] = delivery
	return nil
}

// TestQueueEnding_OneDeliveryPerSubscriptionWhateverSweepsIt: the ending of
// a run that published none of its own is queued by whichever sweep archives
// it, on any replica and as often as passes repeat: each subscription gets
// one delivery, under an id stable across them all, queued at the ending's
// own instant.
func TestQueueEnding_OneDeliveryPerSubscriptionWhateverSweepsIt(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	mustRegister(t, registry, webhooks.Registration{URL: "https://b.example/hook"})
	launcher := &dedupingLauncher{}
	ending := sampleDelivery()
	ending.Event, ending.Status = webhooks.EventRunFailed, "FAILED"
	var ids [][]string
	for range 3 { // two replicas' sweeps, and a pass repeated
		notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{Launcher: launcher})
		failed, err := notifier.QueueEnding(context.Background(), ending)
		if err != nil || len(failed) != 0 {
			t.Fatalf("QueueEnding = %v, %v", failed, err)
		}
		var these []string
		for id := range launcher.started {
			these = append(these, id)
		}
		slices.Sort(these)
		ids = append(ids, these)
	}
	if len(launcher.started) != 2 || !slices.Equal(ids[0], ids[2]) {
		t.Fatalf("started %d deliveries (%v), want 2, the same every time", len(launcher.started), ids)
	}
	for id, delivery := range launcher.started {
		if !webhooks.ValidDeliveryID(id) || !delivery.QueuedAt.Equal(ending.Timestamp) {
			t.Errorf("delivery %s queued at %s, want a valid id queued at %s", id, delivery.QueuedAt, ending.Timestamp)
		}
	}
}

// TestQueueEnding_SaysWhatCouldNotBeQueued: a delivery the launcher refuses
// is named, not recorded, so the sweep can try again; once it gives up,
// recording it writes the not-queued record and tells the metric, once per
// delivery.
func TestQueueEnding_SaysWhatCouldNotBeQueued(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	var records []webhooks.Result
	var metric []string
	notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{
		Launcher: &dedupingLauncher{refuse: &webhooks.NotQueuedError{Reason: "the engine could not start it",
			Code: webhooks.NotQueuedNotStarted, Err: errors.New("frontend unavailable")}},
		Record:      func(_ context.Context, r webhooks.Result) error { records = append(records, r); return nil },
		OnNotQueued: func(_ context.Context, _, reason string) { metric = append(metric, reason) },
	})
	failed, err := notifier.QueueEnding(context.Background(), sampleDelivery())
	if err != nil || len(failed) != 1 || len(records) != 0 || len(metric) != 0 {
		t.Fatalf("QueueEnding = %v, %v with %d records and %v counted, want one named and nothing recorded", failed, err, len(records), metric)
	}
	notifier.RecordNotQueued(context.Background(), failed)
	if len(records) != 1 || records[0].Delivered || records[0].DeliveryID != failed[0].Delivery.ID ||
		!slices.Equal(metric, []string{webhooks.NotQueuedNotStarted}) {
		t.Fatalf("recorded %+v, counted %v; want one not-queued record and one count", records, metric)
	}
}

// TestRecordNotQueued_IsOnceForADelivery: a sweep pass that cannot archive
// the run records the same refusals again on the next pass; the record is
// create-only, so the repeat writes nothing and counts nothing.
func TestRecordNotQueued_IsOnceForADelivery(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	seen := map[string]bool{}
	var metric []string
	notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{
		Launcher: &dedupingLauncher{refuse: &webhooks.NotQueuedError{Reason: "too large",
			Code: webhooks.NotQueuedNotStarted, Err: errors.New("body too large")}},
		Record: func(_ context.Context, r webhooks.Result) error {
			if seen[r.DeliveryID] {
				return fmt.Errorf("record %s: %w", r.DeliveryID, webhooks.ErrRecordExists)
			}
			seen[r.DeliveryID] = true
			return nil
		},
		OnNotQueued: func(_ context.Context, _, reason string) { metric = append(metric, reason) },
	})
	for pass := 0; pass < 3; pass++ {
		failed, err := notifier.QueueEnding(context.Background(), sampleDelivery())
		if err != nil || len(failed) != 1 {
			t.Fatalf("pass %d: QueueEnding = %v, %v", pass, failed, err)
		}
		notifier.RecordNotQueued(context.Background(), failed)
	}
	if len(metric) != 1 {
		t.Fatalf("counted %v after three passes, want one", metric)
	}
}

// TestEndingDeliveryID: an ending's delivery id is valid, the same for the
// same ending and subscription, whatever sequence a pass read it at, and
// different for any other.
func TestEndingDeliveryID(t *testing.T) {
	at := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	id := webhooks.EndingDeliveryID("default", "ork-r", "wh-a", at)
	if !webhooks.ValidDeliveryID(id) || id != webhooks.EndingDeliveryID("default", "ork-r", "wh-a", at) {
		t.Fatalf("id %q is not valid and stable", id)
	}
	for _, other := range []string{
		webhooks.EndingDeliveryID("other", "ork-r", "wh-a", at),
		webhooks.EndingDeliveryID("default", "ork-s", "wh-a", at),
		webhooks.EndingDeliveryID("default", "ork-r", "wh-b", at),
		webhooks.EndingDeliveryID("default", "ork-r", "wh-a", at.Add(time.Nanosecond)),
	} {
		if other == id {
			t.Errorf("%q names another ending's delivery too", id)
		}
	}
}
