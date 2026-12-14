package webhooks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// EndingDeliveryID is the delivery id of a run's ending that the run did not
// publish itself, which the archive sweep queues (QueueEnding): the same for
// the same ending and subscription on every replica and every pass, so the
// cluster starts its delivery once, and different for any other. The stamp
// is the ending's own instant, so the id keeps NewDeliveryID's shape and
// listing order.
func EndingDeliveryID(namespace, runID, webhookID string, at time.Time) string {
	// Not the ending's sequence: it follows the history a pass could read,
	// which a lost event segment changes, and the id must not.
	return stampedID(at, "ending", namespace, runID, webhookID, at.UTC().Format(time.RFC3339Nano))
}

// EventDeliveryID is the delivery id of one run event to one subscription:
// the same on every replica that announces the event and on every retry of
// the activity that does, and different for any other event or subscription,
// so the cluster starts the delivery once (Launcher: a start refused as
// already started is a success). The event is named by its run, sequence,
// type and task, the stamp is the event's own instant, and the
// id keeps NewDeliveryID's shape and listing order. An operator's redelivery
// does not use it: it is a new delivery and gets NewDeliveryID.
func EventDeliveryID(namespace, runID, webhookID string, event Event, sequence int64, taskID string, at time.Time) string {
	return stampedID(at, "event", namespace, runID, webhookID, string(event), strconv.FormatInt(sequence, 10), taskID, at.UTC().Format(time.RFC3339Nano))
}

// NotQueuedDeliveryID is the id of the record that says the delivery under
// deliveryID could not be queued: never deliveryID itself, since records are
// create-only and the delivery, queued later by another replica or pass,
// writes its own record there, which a not-queued record would shadow. It is
// the same for the same delivery, so a refusal recorded again is recorded
// once, and it keeps NewDeliveryID's shape, stamped at queuedAt.
func NotQueuedDeliveryID(deliveryID string, queuedAt time.Time) string {
	return stampedID(queuedAt, "not-queued", deliveryID)
}

// stampedID is deliveryIDPrefix, at in DeliveryIDLayout and the first 16 hex
// characters of the SHA-256 of parts, each ended by a zero byte.
func stampedID(at time.Time, parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return deliveryIDPrefix + at.UTC().Format(DeliveryIDLayout) + "-" + hex.EncodeToString(h.Sum(nil))[:2*deliveryIDRandomBytes]
}

// EndingNotQueued is one delivery of a run's ending its launcher refused.
type EndingNotQueued struct {
	Hook     Webhook
	Delivery Delivery
	Err      error
}

// QueueEnding queues, now and in the caller's goroutine, one delivery per
// subscription that wants delivery, a run's ending the run did not publish
// itself, each under its EndingDeliveryID and queued at the ending's own
// instant: whoever archives the run queues it, as often as it must, and each
// subscription is sent it once. It returns the deliveries the launcher
// refused, recording none, so the caller can try again later
// (RecordNotQueued when it gives up), and an error when the subscriptions
// could not be read.
func (n *Notifier) QueueEnding(ctx context.Context, delivery Delivery) ([]EndingNotQueued, error) {
	if n == nil || n.registry == nil {
		return nil, nil
	}
	if delivery.Timestamp.IsZero() {
		return nil, errors.New("webhooks: queue a run's ending: it has no instant")
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	hooks, err := n.registry.MatchingContext(lookupCtx, delivery.match())
	cancel()
	if err != nil {
		return nil, fmt.Errorf("webhooks: queue run %s's ending: read the subscriptions: %w", delivery.RunID, err)
	}
	var refused []EndingNotQueued
	for _, hook := range hooks {
		if n.withhold(ctx, hook, delivery) {
			continue
		}
		one := delivery
		one.ID = EndingDeliveryID(delivery.Namespace, delivery.RunID, hook.ID, delivery.Timestamp)
		one.QueuedAt = delivery.Timestamp.UTC()
		if n.launcher == nil {
			n.dispatch(ctx, hook, one) // one attempt in-process, as Notify makes
			continue
		}
		launchCtx, cancel := context.WithTimeout(ctx, launchTimeout)
		err := n.launcher.Launch(launchCtx, hook, one)
		cancel()
		if err != nil {
			refused = append(refused, EndingNotQueued{Hook: hook, Delivery: one, Err: err})
		}
	}
	return refused, nil
}

// RecordNotQueued records each delivery QueueEnding could not queue and the
// caller gave up on: its not-queued record, which an operator lists and can
// redeliver, and the not-queued metric.
func (n *Notifier) RecordNotQueued(ctx context.Context, refused []EndingNotQueued) {
	if n == nil {
		return
	}
	for _, r := range refused {
		// The record is create-only under an id of its own, the same on
		// every pass (NotQueuedDeliveryID), so a pass that repeats this one
		// finds it there and logs and counts nothing: a refusal is told once,
		// however many sweep passes meet it before the run is archived.
		record := NotQueued(r.Hook, r.Delivery, r.Err)
		record.DeliveryID = NotQueuedDeliveryID(r.Delivery.ID, r.Delivery.QueuedAt)
		if !n.settleLoggedCreated(ctx, record) {
			continue
		}
		n.logger.Error("webhook delivery of a run's ending not queued",
			"webhook_id", r.Hook.ID, "delivery_id", r.Delivery.ID, "record_id", record.DeliveryID, "event", string(r.Delivery.Event),
			"run_id", r.Delivery.RunID, "error", r.Err)
		if n.notQueued != nil {
			n.notQueued(ctx, r.Delivery.Namespace, NotQueuedReason(r.Err))
		}
	}
}

// CountNotQueued counts one delivery that could not be queued on the
// not-queued metric, under reason, one of NotQueuedReasons.
func (n *Notifier) CountNotQueued(ctx context.Context, namespace, reason string) {
	if n != nil && n.notQueued != nil {
		n.notQueued(ctx, namespace, reason)
	}
}
