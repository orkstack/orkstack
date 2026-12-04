package webhooks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// EndingDeliveryID is the delivery id of a run's ending that the run did not
// publish itself, which the archive sweep queues (QueueEnding): the same for
// the same ending and subscription on every replica and every pass, so the
// cluster starts its delivery once, and different for any other. The stamp
// is the ending's own instant, so the id keeps NewDeliveryID's shape and
// listing order.
func EndingDeliveryID(namespace, runID, webhookID string, at time.Time) string {
	h := sha256.New()
	// Not the ending's sequence: it follows the history a pass could read,
	// which a lost event segment changes, and the id must not.
	for _, part := range []string{"ending", namespace, runID, webhookID, at.UTC().Format(time.RFC3339Nano)} {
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
		n.logger.Error("webhook delivery of a run's ending not queued",
			"webhook_id", r.Hook.ID, "delivery_id", r.Delivery.ID, "event", string(r.Delivery.Event),
			"run_id", r.Delivery.RunID, "error", r.Err)
		if n.notQueued != nil {
			n.notQueued(ctx, r.Delivery.Namespace, NotQueuedReason(r.Err))
		}
		n.settleLogged(ctx, NotQueued(r.Hook, r.Delivery, r.Err))
	}
}

// CountNotQueued counts one delivery that could not be queued on the
// not-queued metric, under reason, one of NotQueuedReasons.
func (n *Notifier) CountNotQueued(ctx context.Context, namespace, reason string) {
	if n != nil && n.notQueued != nil {
		n.notQueued(ctx, namespace, reason)
	}
}
