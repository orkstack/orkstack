package webhooks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// DeliveryIDLayout renders the instant a delivery was queued inside its id:
// UTC, fixed width, ordered the same lexicographically as chronologically.
// It is the layout pkg/artifacts uses for the run index (RunStampLayout),
// spelled here so this package stays free of that import.
const DeliveryIDLayout = "20060102T150405.000000000Z"

// deliveryIDPrefix and deliveryIDRandomBytes shape NewDeliveryID's output.
const (
	deliveryIDPrefix      = "dlv-"
	deliveryIDRandomBytes = 8
)

// deliveryIDPattern is the shape NewDeliveryID produces.
var deliveryIDPattern = regexp.MustCompile(`^dlv-\d{8}T\d{6}\.\d{9}Z-[0-9a-f]{16}$`)

// NewDeliveryID returns "dlv-" + queuedAt in DeliveryIDLayout + "-" + 16 hex
// characters from crypto/rand. The stamp makes a day's records list in the
// order they were queued; the random half keeps two replicas from minting
// one id. The receiver's X-Ork-Delivery is this value, and it is opaque to
// the receiver as it always was.
func NewDeliveryID(queuedAt time.Time) (string, error) {
	var raw [deliveryIDRandomBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("webhooks: delivery id: %w", err)
	}
	return deliveryIDPrefix + queuedAt.UTC().Format(DeliveryIDLayout) + "-" + hex.EncodeToString(raw[:]), nil
}

// ValidDeliveryID reports whether id has the shape NewDeliveryID produces.
func ValidDeliveryID(id string) bool { return deliveryIDPattern.MatchString(id) }

// Notifier fans one run transition out to every subscription that wants it.
//
// Matching and queuing run off the caller's goroutine on purpose. The caller
// is the engine recording a run's state change, and a slow or unreachable
// subscriber, store or cluster must not hold that up: notification is
// observability, not orchestration.
//
// A Launcher hands each delivery to something durable — the engine's
// WebhookDeliveryWorkflow, whose activity Temporal retries — so a delivery
// outlives the process that queued it. Without one, the Notifier makes one
// attempt in-process and settles it, which is what a test or an embedding
// without a cluster gets; nothing here retries. Wait drains what is still
// being matched, queued or sent in this process at shutdown.
type Notifier struct {
	registry   *Registry
	dispatcher *Dispatcher
	launcher   Launcher
	record     func(ctx context.Context, result Result) error
	notQueued  func(ctx context.Context, namespace, reason string)
	withheld   func(ctx context.Context, namespace, reason string)
	logger     *slog.Logger
	newID      func(queuedAt time.Time) (string, error)

	wg sync.WaitGroup

	mu        sync.Mutex
	observers []func(Result)
}

// Launcher queues one delivery durably: the engine stores its body and starts
// the workflow that sends it. An error means the delivery was not queued and
// will never be sent.
type Launcher interface {
	Launch(ctx context.Context, hook Webhook, delivery Delivery) error
}

// launchTimeout bounds queuing one delivery: storing its body and starting
// its workflow. Past it the delivery is not queued, and its record says so.
const launchTimeout = 10 * time.Second

// NotifierOptions tunes a Notifier.
type NotifierOptions struct {
	// Launcher queues each delivery durably. Nil makes one attempt in-process.
	Launcher Launcher
	// Record writes a settled delivery's immutable record. Nil records
	// nothing. Settle returns its error, so the engine's activity retries a
	// record that could not be written. An error wrapping ErrRecordExists
	// says the record was already there — a retried write's success — and
	// is not returned.
	Record func(ctx context.Context, result Result) error
	// OnNotQueued, when set, is told each delivery that could not be queued,
	// with its namespace and one of NotQueuedReasons. It must not block.
	OnNotQueued func(ctx context.Context, namespace, reason string)
	// OnWithheld, when set, is told each delivery withheld from a
	// subscription (Withheld), with its namespace and one of WithheldReasons.
	// It must not block.
	OnWithheld func(ctx context.Context, namespace, reason string)
	// Logger records delivery outcomes. Nil discards them.
	Logger *slog.Logger
	// NewDeliveryID generates delivery ids from the instant the delivery was
	// queued. Nil derives each id from the event it announces
	// (EventDeliveryID), or, for an event with no instant of its own, uses
	// NewDeliveryID.
	NewDeliveryID func(queuedAt time.Time) (string, error)
}

// NewNotifier wires a registry to a dispatcher.
func NewNotifier(registry *Registry, dispatcher *Dispatcher, options NotifierOptions) *Notifier {
	n := &Notifier{
		registry:   registry,
		dispatcher: dispatcher,
		launcher:   options.Launcher,
		record:     options.Record,
		notQueued:  options.OnNotQueued,
		withheld:   options.OnWithheld,
		logger:     options.Logger,
		newID:      options.NewDeliveryID,
	}
	if n.dispatcher == nil {
		n.dispatcher = NewDispatcher(DispatcherOptions{})
	}
	if n.logger == nil {
		n.logger = slog.New(slog.DiscardHandler)
	}
	return n
}

// Observe registers a callback invoked with every delivery result, after the
// delivery settles and its record is written. It is the seam tests and proof
// runs use to watch the wire without a real subscriber. It runs in the process
// that settled the delivery, which with a Launcher is whichever engine replica
// ran the delivery's last step.
func (n *Notifier) Observe(observer func(Result)) {
	if observer == nil {
		return
	}
	n.mu.Lock()
	n.observers = append(n.observers, observer)
	n.mu.Unlock()
}

// RunBody renders the run a delivery carries (Delivery.Run). It is the costly
// part of a delivery, the whole run with every task row, so NotifyRun calls it
// only once a subscription is to be sent the event, and then once, for every
// such subscription. It may run on another goroutine after NotifyRun returns.
type RunBody func() (stablejson.RawJSON, error)

// Notify queues delivery to every matching subscription and returns how many
// it queued for an in-memory registry. For a durable registry lookup happens
// asynchronously, so it returns zero because the count is not yet known.
//
// The caller's context supplies values and nothing else: it is stripped of
// cancellation, because the activity that observed the transition returns
// before the delivery is queued.
func (n *Notifier) Notify(ctx context.Context, delivery Delivery) int {
	return n.NotifyRun(ctx, delivery, nil)
}

// NotifyRun is Notify for a delivery whose run is rendered by body: body is
// called at most once, and only when at least one subscription matches the
// event and is not withheld it (Withheld); the bytes it returns are the
// delivery's Run for every such subscription. With no such subscription
// nothing is encoded. A body that fails is logged and nothing is queued. A
// nil body sends delivery as it is.
func (n *Notifier) NotifyRun(ctx context.Context, delivery Delivery, body RunBody) int {
	if n == nil || n.registry == nil {
		return 0
	}
	if n.registry.Durable() {
		// A durable lookup may wait on object storage. It must never occupy the
		// workflow projection activity, because notifications are observability
		// and a registry outage cannot stall a run transition.
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			hooks, ok := n.lookup(ctx, delivery)
			if !ok {
				return
			}
			n.queueRun(ctx, delivery, hooks, body)
		}()
		return 0
	}
	hooks, ok := n.lookup(ctx, delivery)
	if !ok {
		return 0
	}
	return n.queueRun(ctx, delivery, hooks, body)
}

// lookup reads the subscriptions that match delivery. It is deliberately
// bounded and detached from the workflow transition: a shared-store outage
// loses only this best-effort fanout; it cannot delay or fail a run.
func (n *Notifier) lookup(ctx context.Context, delivery Delivery) ([]Webhook, bool) {
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	hooks, err := n.registry.MatchingContext(lookupCtx, delivery.match())
	if err != nil {
		// The subscriptions are unknown, so no delivery can be named and none
		// recorded: the event is counted and logged, and lost to every
		// subscription until the cluster carries matching and queuing itself
		// (nothing retries it: the announcing activity has already returned).
		n.logger.Error("webhook lookup failed: the event is sent to no subscription",
			"event", delivery.Event, "run_id", delivery.RunID, "sequence", delivery.Sequence, "error", err)
		if n.notQueued != nil {
			n.notQueued(context.WithoutCancel(ctx), delivery.Namespace, NotQueuedUnknown)
		}
		return nil, false
	}
	return hooks, true
}

// queueRun drops the subscriptions delivery is withheld from, renders the run
// once for those left, and queues one delivery to each.
func (n *Notifier) queueRun(ctx context.Context, delivery Delivery, hooks []Webhook, body RunBody) int {
	detached := context.WithoutCancel(ctx)
	sent := make([]Webhook, 0, len(hooks))
	for _, hook := range hooks {
		if n.withhold(detached, hook, delivery) {
			continue
		}
		sent = append(sent, hook)
	}
	if len(sent) == 0 {
		return 0
	}
	if body != nil {
		run, err := body()
		if err != nil {
			n.logger.Error("webhook encode run", "event", string(delivery.Event), "run_id", delivery.RunID, "error", err)
			if delivery.Timestamp.IsZero() {
				delivery.Timestamp = time.Now().UTC()
			}
			cause := &NotQueuedError{Reason: "its body could not be encoded", Code: NotQueuedBodyUnencodable, Err: err}
			for _, hook := range sent {
				one := n.stamp(delivery, hook)
				n.recordNotQueued(detached, hook, one, cause)
			}
			return 0
		}
		delivery.Run = run
	}
	return n.queue(ctx, delivery, sent)
}

// queue starts one delivery per supplied hook, each one it may be sent
// (queueRun withheld the others). Lookup has already completed; this routine
// has no storage operation and returns immediately.
func (n *Notifier) queue(ctx context.Context, delivery Delivery, hooks []Webhook) int {
	derived := n.newID == nil && !delivery.Timestamp.IsZero()
	if delivery.Timestamp.IsZero() {
		delivery.Timestamp = time.Now().UTC()
	}
	detached := context.WithoutCancel(ctx)
	// One instant per event: every delivery of this transition carries it as
	// QueuedAt and inside its id, so an id's stamp and its record's
	// created_at are the same instant by construction. An event that has an
	// instant of its own is queued at it, under an id derived from the event
	// (EventDeliveryID), so a repeat announcement queues the same delivery.
	now := time.Now().UTC()
	queued := 0
	for _, hook := range hooks {
		if hook.Secret == "" {
			// A stored subscription always has a secret (registration
			// generates one), so this can only mean the read path lost it.
			// It is a diagnostic, not a refusal: the delivery still goes out.
			n.logger.Warn("webhook delivery unsigned",
				"webhook_id", hook.ID, "event", string(delivery.Event), "run_id", delivery.RunID)
		}
		one := delivery
		if !derived {
			id, err := n.mintID(now)
			if err != nil {
				n.logger.Error("webhook delivery id", "webhook_id", hook.ID, "error", err)
				failed := n.stamp(delivery, hook)
				n.recordNotQueued(detached, hook, failed, &NotQueuedError{Reason: "its delivery id could not be made", Code: NotQueuedUnknown, Err: err})
				continue
			}
			one.ID, one.QueuedAt = id, now
		} else {
			one = n.stamp(delivery, hook)
		}
		queued++

		n.wg.Add(1)
		go func(hook Webhook, one Delivery) {
			defer n.wg.Done()
			n.dispatch(detached, hook, one)
		}(hook, one)
	}
	return queued
}

// stamp is delivery as it is queued to hook: under the id and at the instant
// its event derives (EventDeliveryID).
func (n *Notifier) stamp(delivery Delivery, hook Webhook) Delivery {
	at := delivery.Timestamp.UTC()
	delivery.ID = EventDeliveryID(delivery.Namespace, delivery.RunID, hook.ID, delivery.Event, delivery.Sequence, delivery.TaskID, at)
	delivery.QueuedAt = at
	return delivery
}

// mintID makes a delivery id from the injected generator, or from the clock
// and entropy when none was injected.
func (n *Notifier) mintID(at time.Time) (string, error) {
	if n.newID != nil {
		return n.newID(at)
	}
	return NewDeliveryID(at)
}

// recordNotQueued records a delivery that could not be queued and counts it:
// the record an operator lists and can redeliver.
//
// The record is written under an id of its own (NotQueuedDeliveryID), never
// the id the delivery would have been queued under: records are create-only,
// and a delivery another replica queues under that id writes its own record
// there, which an earlier "not queued" record would otherwise shadow, leaving
// a delivered event listed as never sent.
func (n *Notifier) recordNotQueued(ctx context.Context, hook Webhook, delivery Delivery, cause error) {
	record := NotQueued(hook, delivery, cause)
	record.DeliveryID = NotQueuedDeliveryID(delivery.ID, delivery.QueuedAt)
	// The same delivery refused again (its announcement retried, or another
	// replica's) finds its record there: it was told once already.
	if !n.settleLoggedCreated(ctx, record) {
		return
	}
	// The URL is never logged: it often carries a credential.
	n.logger.Error("webhook delivery not queued",
		"webhook_id", hook.ID, "delivery_id", delivery.ID, "record_id", record.DeliveryID,
		"event", string(delivery.Event), "run_id", delivery.RunID, "error", cause)
	if n.notQueued != nil {
		n.notQueued(ctx, delivery.Namespace, NotQueuedReason(cause))
	}
}

// WithheldPlaintextNotAcknowledged is why a delivery of a run whose payloads
// are encrypted was not started for a subscription: it has not accepted that
// run's data in plaintext, for its URL and scope as they are now.
const WithheldPlaintextNotAcknowledged = "plaintext_not_acknowledged"

// WithheldReasons are the closed reasons a delivery is withheld, the
// ork.webhook.deliveries_withheld metric's reason label.
func WithheldReasons() []string { return []string{WithheldPlaintextNotAcknowledged} }

// Withheld reports why delivery must not be started for hook, or "" when it
// may. A run whose payloads are encrypted keeps its input, output and origin
// sealed in the cluster; its delivery would send them in plaintext to the
// subscriber, so it goes only to a subscription that accepts that, for the
// URL and scope it has now (Webhook.AcceptsPlaintextRuns). The delivery's
// mark is the run's own (Run.payload_encrypted), which every reader of a
// run sets from the run's start, so a sealed run is never read unmarked.
func Withheld(hook Webhook, delivery Delivery) string {
	if delivery.PayloadEncrypted && !hook.AcceptsPlaintextRuns() {
		return WithheldPlaintextNotAcknowledged
	}
	return ""
}

// withhold reports whether delivery is withheld from hook, and if so logs and
// counts it. Nothing is started, sent or recorded for it.
func (n *Notifier) withhold(ctx context.Context, hook Webhook, delivery Delivery) bool {
	reason := Withheld(hook, delivery)
	if reason == "" {
		return false
	}
	n.logger.Debug("webhook delivery withheld: the run's data is encrypted and the subscription has not accepted it in plaintext",
		"webhook_id", hook.ID, "event", string(delivery.Event), "run_id", delivery.RunID, "reason", reason)
	if n.withheld != nil {
		n.withheld(ctx, delivery.Namespace, reason)
	}
	return true
}

// dispatch hands one delivery to the launcher, or makes its one in-process
// attempt and settles it.
func (n *Notifier) dispatch(ctx context.Context, hook Webhook, delivery Delivery) {
	if n.launcher == nil {
		result, err := n.dispatcher.Deliver(ctx, hook, delivery)
		n.logOutcome(hook, delivery, result, err)
		n.settleLogged(ctx, result)
		return
	}
	launchCtx, cancel := context.WithTimeout(ctx, launchTimeout)
	err := n.launcher.Launch(launchCtx, hook, delivery)
	cancel()
	if err == nil {
		return
	}
	// Never queued, so never sent: its record says why, so an operator who
	// asks what was delivered sees this one and can redeliver it.
	n.recordNotQueued(ctx, hook, delivery, err)
}

// NotQueuedError is a Launcher's refusal. Reason is what the delivery's
// record says, in OrkStack's own words; Code is one of NotQueuedReasons, for
// a metric; Err is the underlying failure, which only the engine's log names.
type NotQueuedError struct {
	Reason string
	Code   string
	Err    error
}

// Why a delivery could not be queued, a closed set.
const (
	NotQueuedBodyUnencodable = "body_unencodable"
	NotQueuedBodyUnstored    = "body_unstored"
	NotQueuedBodyTooLarge    = "body_too_large"
	NotQueuedNotStarted      = "not_started"
	NotQueuedUnknown         = "unknown"
)

// NotQueuedReasons is the closed set of not-queued reasons, a fresh copy.
func NotQueuedReasons() []string {
	return []string{NotQueuedBodyUnencodable, NotQueuedBodyUnstored, NotQueuedBodyTooLarge, NotQueuedNotStarted, NotQueuedUnknown}
}

// NotQueuedReason is the closed reason of a Launcher's refusal: its Code
// when it names one of NotQueuedReasons, unknown otherwise.
func NotQueuedReason(err error) string {
	var refused *NotQueuedError
	if errors.As(err, &refused) {
		switch refused.Code {
		case NotQueuedBodyUnencodable, NotQueuedBodyUnstored, NotQueuedBodyTooLarge, NotQueuedNotStarted:
			return refused.Code
		}
	}
	return NotQueuedUnknown
}

// ErrRecordExists is what a Record returns, wrapped, for a delivery whose
// record is already there.
var ErrRecordExists = errors.New("webhook delivery record already exists")

func (e *NotQueuedError) Error() string { return e.Reason + ": " + e.Err.Error() }

func (e *NotQueuedError) Unwrap() error { return e.Err }

// NotQueued is the record of a delivery that could not be queued: no attempt
// was made, and its one attempt row says why.
func NotQueued(hook Webhook, delivery Delivery, cause error) Result {
	reason := cause.Error()
	var refused *NotQueuedError
	if errors.As(cause, &refused) {
		reason = refused.Reason
	}
	body, bodyErr := delivery.Body()
	result := NewResult(hook, delivery, body)
	if bodyErr != nil || (refused != nil && refused.Code == NotQueuedBodyUnencodable) {
		result.BodySHA256, result.BodyBytes, result.Signature = "", 0, ""
	}
	now := time.Now().UTC()
	result.Attempts = []Attempt{{Number: 1, Error: "the delivery could not be queued, so no request was made: " + reason, At: now}}
	result.SettledAt = now
	return result
}

// logOutcome logs one settled delivery, naming its subscription by id: a
// URL often carries a credential.
func (n *Notifier) logOutcome(hook Webhook, delivery Delivery, result Result, err error) {
	if err != nil {
		n.logger.Error("webhook delivery failed",
			"webhook_id", hook.ID, "delivery_id", delivery.ID,
			"event", string(delivery.Event), "run_id", delivery.RunID,
			"attempts", len(result.Attempts), "error", err)
		return
	}
	n.logger.Info("webhook delivered",
		"webhook_id", hook.ID, "delivery_id", delivery.ID,
		"event", string(delivery.Event), "run_id", delivery.RunID,
		"attempts", len(result.Attempts), "status", result.LastAttempt().StatusCode)
}

// settleLogged settles a delivery this process cannot retry: a record that
// cannot be written is logged.
func (n *Notifier) settleLogged(ctx context.Context, result Result) {
	recordCtx, cancel := context.WithTimeout(ctx, launchTimeout)
	defer cancel()
	if err := n.Settle(recordCtx, result); err != nil {
		n.logger.Warn("webhook delivery record dropped",
			"delivery_id", result.DeliveryID, "webhook_id", result.WebhookID, "run_id", result.RunID,
			"event", string(result.Event), "delivered", result.Delivered, "error", err)
	}
}

// settleLoggedCreated is settleLogged, saying whether this call wrote the
// record. A record that could not be written is reported created, so what
// it stands for is still logged and counted.
func (n *Notifier) settleLoggedCreated(ctx context.Context, result Result) bool {
	recordCtx, cancel := context.WithTimeout(ctx, launchTimeout)
	defer cancel()
	created, err := n.SettleRecord(recordCtx, result)
	if err != nil {
		n.logger.Warn("webhook delivery record dropped",
			"delivery_id", result.DeliveryID, "webhook_id", result.WebhookID, "run_id", result.RunID,
			"event", string(result.Event), "delivered", result.Delivered, "error", err)
		return true
	}
	return created
}

// Settle writes a settled delivery's record and then hands the result to
// every observer. It returns the record's error, and calls no observer, when
// the record could not be written, so a caller that retries — the engine's
// settle activity — observes a delivery once its record exists. Writing a
// record that already exists is the recorder's success, so a retried Settle
// is safe.
func (n *Notifier) Settle(ctx context.Context, result Result) error {
	_, err := n.SettleRecord(ctx, result)
	return err
}

// SettleRecord is Settle, also saying whether this call wrote the record:
// false for a record already there, which a retried settle finds. The
// observers are handed the result either way.
func (n *Notifier) SettleRecord(ctx context.Context, result Result) (created bool, err error) {
	if n == nil {
		return false, nil
	}
	created = true
	if n.record != nil {
		if err := n.record(ctx, result); err != nil {
			if !errors.Is(err, ErrRecordExists) {
				return false, err
			}
			created = false
		}
	}
	n.mu.Lock()
	observers := append([]func(Result){}, n.observers...)
	n.mu.Unlock()
	for _, observe := range observers {
		observe(result)
	}
	return created, nil
}

// Wait blocks until every delivery this process is matching, queuing or
// sending in-process has been handed off or settled, or ctx ends. It returns
// ctx.Err() in the second case, so a shutdown can bound how long it waits on a
// subscriber that is not answering.
func (n *Notifier) Wait(ctx context.Context) error {
	if n == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		n.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// match is what the registry filters a delivery on.
func (d Delivery) match() Match {
	return Match{Event: d.Event, Namespace: d.Namespace, OrkflowName: d.OrkflowName, OrkflowNamespace: d.OrkflowNamespace, TaskID: d.TaskID}
}
