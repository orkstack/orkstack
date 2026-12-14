package webhooks_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// createOnlyRecords is the record store's create-only write: a second record
// under one delivery id is ErrRecordExists.
type createOnlyRecords struct {
	mu   sync.Mutex
	byID map[string]webhooks.Result
}

func (r *createOnlyRecords) record(_ context.Context, result webhooks.Result) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byID == nil {
		r.byID = map[string]webhooks.Result{}
	}
	if _, ok := r.byID[result.DeliveryID]; ok {
		return fmt.Errorf("record %s: %w", result.DeliveryID, webhooks.ErrRecordExists)
	}
	r.byID[result.DeliveryID] = result
	return nil
}

// TestRecordNotQueued_NeverShadowsTheEndingsDeliveryRecord: an ending's
// not-queued record has an id of its own, never the delivery's, so when a
// later pass queues the same delivery and it lands, its record is written
// beside the not-queued one rather than refused as already there; and the
// not-queued record is still written once, however many passes record it.
func TestRecordNotQueued_NeverShadowsTheEndingsDeliveryRecord(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	records := &createOnlyRecords{}
	refusing := &dedupingLauncher{refuse: &webhooks.NotQueuedError{Reason: "the engine could not start it",
		Code: webhooks.NotQueuedNotStarted, Err: errors.New("frontend unavailable")}}
	notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{Launcher: refusing, Record: records.record})
	ending := sampleDelivery()
	ending.Event, ending.Status = webhooks.EventRunFailed, "FAILED"
	var deliveryID string
	for range 2 {
		failed, err := notifier.QueueEnding(context.Background(), ending)
		if err != nil || len(failed) != 1 {
			t.Fatalf("QueueEnding = %v, %v", failed, err)
		}
		deliveryID = failed[0].Delivery.ID
		notifier.RecordNotQueued(context.Background(), failed)
	}
	if len(records.byID) != 1 {
		t.Fatalf("%d not-queued records after two passes, want one", len(records.byID))
	}
	for id := range records.byID {
		if id == deliveryID || !webhooks.ValidDeliveryID(id) {
			t.Fatalf("not-queued record %q: want a valid id other than the delivery's %q", id, deliveryID)
		}
	}
	// A later pass queues it, and its workflow settles it delivered.
	delivered := webhooks.NewResult(webhooks.Webhook{ID: "wh-a"}, webhooks.Delivery{ID: deliveryID, RunID: ending.RunID}, nil)
	delivered.Delivered = true
	created, err := notifier.SettleRecord(context.Background(), delivered)
	if err != nil || !created {
		t.Fatalf("the delivered record = created %t, %v; want it written", created, err)
	}
}

// TestNotifier_NotQueuedRecordHasItsOwnIdWhateverMintsIds: the record of an
// event's delivery that could not be queued never takes the id the delivery
// was to be queued under, whether the notifier derived it or a caller's
// generator minted it.
func TestNotifier_NotQueuedRecordHasItsOwnIdWhateverMintsIds(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	records := &createOnlyRecords{}
	refusing := &failingLauncher{}
	notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{
		Launcher: refusing, Record: records.record,
		NewDeliveryID: func(queuedAt time.Time) (string, error) {
			return "dlv-" + queuedAt.UTC().Format(webhooks.DeliveryIDLayout) + "-00000000000000aa", nil
		},
	})
	notifier.Notify(context.Background(), sampleDelivery())
	drain(t, notifier)
	if len(refusing.ids) != 1 || len(records.byID) != 1 {
		t.Fatalf("launched %v, recorded %d; want one each", refusing.ids, len(records.byID))
	}
	for id := range records.byID {
		if id == refusing.ids[0] || !webhooks.ValidDeliveryID(id) {
			t.Errorf("not-queued record %q: want a valid id other than the launched %q", id, refusing.ids[0])
		}
	}
}

// TestNotifier_LogsNoSubscriptionURL: a URL often carries a credential, so
// neither a delivery that could not be queued nor one that failed in-process
// logs it; the subscription's id names it.
func TestNotifier_LogsNoSubscriptionURL(t *testing.T) {
	const credential = "s3cret-token"
	for _, tc := range []struct {
		name     string
		launcher webhooks.Launcher
	}{
		{"not queued", &failingLauncher{}},
		{"failed in-process", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newReceiver(t, http.StatusInternalServerError)
			registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
			mustRegister(t, registry, webhooks.Registration{URL: rec.server.URL + "/hook?token=" + credential})
			var mu sync.Mutex
			var logs bytes.Buffer
			notifier := webhooks.NewNotifier(registry,
				webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhooktest.LoopbackPolicy()}),
				webhooks.NotifierOptions{Launcher: tc.launcher, Logger: slog.New(slog.NewJSONHandler(&lockedWriter{w: &logs, mu: &mu}, nil))})
			notifier.Notify(context.Background(), sampleDelivery())
			drain(t, notifier)
			mu.Lock()
			defer mu.Unlock()
			if !strings.Contains(logs.String(), "webhook_id") {
				t.Fatalf("logged nothing about the delivery: %s", logs.String())
			}
			if strings.Contains(logs.String(), credential) {
				t.Errorf("the log names the subscription's URL: %s", logs.String())
			}
		})
	}
}

type lockedWriter struct {
	w  *bytes.Buffer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// TestNotifier_ARepeatedRefusalIsCountedOnce: the same event's delivery
// refused again (the announcing activity retried, or another replica
// announced it) finds its not-queued record there, and logs and counts
// nothing more.
func TestNotifier_ARepeatedRefusalIsCountedOnce(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	records := &createOnlyRecords{}
	var mu sync.Mutex
	var counted []string
	notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{
		Launcher: &failingLauncher{}, Record: records.record,
		OnNotQueued: func(_ context.Context, _, reason string) { mu.Lock(); counted = append(counted, reason); mu.Unlock() },
	})
	for range 3 {
		notifier.Notify(context.Background(), sampleDelivery())
		drain(t, notifier)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(records.byID) != 1 || len(counted) != 1 {
		t.Fatalf("%d records, counted %v; want one record counted once", len(records.byID), counted)
	}
}
