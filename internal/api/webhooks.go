package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/stablejson"

	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// Webhook management is served as plain JSON over HTTP rather than as a
// Connect service, because proto is the single source of truth for
// cross-process types (AGENTS.md §12) and webhooks have not been added to it.
// The paths are versioned so a later proto-backed service can take them over
// without breaking a registered subscriber.
const (
	// WebhookCollectionPath registers and lists subscriptions.
	WebhookCollectionPath = "/v1/webhooks"
	// WebhookItemPath addresses one subscription.
	WebhookItemPath = "/v1/webhooks/{id}"

	// httpRequestBodyLimit bounds every plain-HTTP request body this package
	// reads: a webhook registration here, and a trigger invocation's input
	// object (triggers.go). It is one number rather than one per adapter, so
	// the surfaces cannot drift apart — and 1 MiB is already far above the
	// 256 KiB an input payload may occupy in a Temporal payload (AGENTS.md
	// §2.2), which is the real limit a large body meets next.
	httpRequestBodyLimit = 1 << 20
)

// webhookEnvelope is the response body for a single subscription.
type webhookEnvelope struct {
	Webhook webhooks.Webhook `json:"webhook"`
}

// legacyWebhook is a subscription as the legacy JSON routes answer it: as
// they always did, without what an acknowledgment of plaintext was given for,
// which the Connect service reports as plaintext_runs_acknowledged.
func legacyWebhook(hook webhooks.Webhook) webhooks.Webhook {
	hook.PlaintextAck = nil
	return hook
}

func legacyWebhooks(hooks []webhooks.Webhook) []webhooks.Webhook {
	out := make([]webhooks.Webhook, len(hooks))
	for i, hook := range hooks {
		out[i] = legacyWebhook(hook)
	}
	return out
}

// webhookListEnvelope is the response body for a collection.
type webhookListEnvelope struct {
	Webhooks []webhooks.Webhook `json:"webhooks"`
}

// webhookErrorEnvelope is the response body for a failure. It mirrors the
// shape of the Error message the rest of the API uses, so a client renders
// both the same way.
type webhookErrorEnvelope struct {
	Error webhookError `json:"error"`
}

type webhookError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// registerWebhookRequest is the POST body. Events are read as plain strings so
// an unknown name is reported as a 400 naming the valid values, rather than
// silently decoding to an event that matches nothing.
type registerWebhookRequest struct {
	URL    string   `json:"url"`
	Events []string `json:"events,omitempty"`
	Secret string   `json:"secret,omitempty"`
	// The scope, spelled as webhooks.Webhook spells it, so the envelope a GET
	// returns is what a POST accepts.
	Namespace   string `json:"namespace,omitempty"`
	OrkflowName string `json:"orkflowName,omitempty"`
	TaskID      string `json:"taskId,omitempty"`
	// Name is the subscription's optional handle, spelled as the envelope a
	// GET returns spells it. It requires a namespace (webhooks.ValidateName).
	Name string `json:"name,omitempty"`
}

// NewWebhookHandler serves webhook registration, listing and deletion against
// registry. The adapter is plain HTTP, outside Connect, so the audit
// interceptor cannot see it: its two writes record themselves through
// recorder, with the same actions the Connect WebhookService records and the
// HTTP route as the procedure. A nil recorder records nothing.
func NewWebhookHandler(registry *webhooks.Registry, recorder *AuditRecorder) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+WebhookCollectionPath, func(w http.ResponseWriter, r *http.Request) {
		// A body not declared JSON is refused before it is read. A browser
		// sends a body declared otherwise, or not declared at all, to another
		// site without asking first; one declared JSON it sends only after a
		// CORS preflight, which this server never grants. The refusal is not a
		// write and is not recorded, as Connect's own refusal of a codec it
		// does not serve never reaches the audit interceptor.
		if !declaresJSON(r) {
			writeWebhookError(w, http.StatusUnsupportedMediaType, "invalid_argument",
				"the request body must be declared Content-Type: application/json")
			return
		}
		status := &statusWriter{ResponseWriter: w}
		entry := registerWebhook(status, r, registry)
		recordLegacyWebhook(r, recorder, "POST "+WebhookCollectionPath, entry, status.status())
	})
	mux.HandleFunc("GET "+WebhookCollectionPath, func(w http.ResponseWriter, r *http.Request) {
		hooks, err := registry.ListContext(r.Context())
		if err != nil {
			writeWebhookError(w, http.StatusInternalServerError, "storage_error", err.Error())
			return
		}
		writeWebhookJSON(w, http.StatusOK, webhookListEnvelope{Webhooks: legacyWebhooks(hooks)})
	})
	mux.HandleFunc("GET "+WebhookItemPath, func(w http.ResponseWriter, r *http.Request) {
		hook, ok, err := registry.GetContext(r.Context(), r.PathValue("id"))
		if err != nil {
			writeWebhookError(w, http.StatusInternalServerError, "storage_error", err.Error())
			return
		}
		if !ok {
			writeWebhookError(w, http.StatusNotFound, "not_found",
				fmt.Sprintf("webhook %q not found", r.PathValue("id")))
			return
		}
		writeWebhookJSON(w, http.StatusOK, webhookEnvelope{Webhook: legacyWebhook(hook)})
	})
	mux.HandleFunc("DELETE "+WebhookItemPath, func(w http.ResponseWriter, r *http.Request) {
		status := &statusWriter{ResponseWriter: w}
		deleteWebhook(status, r, registry)
		recordLegacyWebhook(r, recorder, "DELETE "+WebhookItemPath,
			auditEntry{Action: "webhook.delete", Target: r.PathValue("id")}, status.status())
	})
	return mux
}

func deleteWebhook(w http.ResponseWriter, r *http.Request, registry *webhooks.Registry) {
	ok, err := registry.DeleteContext(r.Context(), r.PathValue("id"))
	if err != nil {
		writeWebhookError(w, http.StatusInternalServerError, "storage_error", err.Error())
		return
	}
	if !ok {
		writeWebhookError(w, http.StatusNotFound, "not_found",
			fmt.Sprintf("webhook %q not found", r.PathValue("id")))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// registerWebhook validates and stores one subscription. The response is the
// only time the signing secret is disclosed. It returns the audit entry for
// the call, which is built from the URL and the event names only — the secret
// never reaches it.
func registerWebhook(w http.ResponseWriter, r *http.Request, registry *webhooks.Registry) auditEntry {
	entry := auditEntry{Action: "webhook.register", Target: auditNoTarget}
	var body registerWebhookRequest
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, httpRequestBodyLimit))
	if err == nil {
		err = decodeJSONValue(raw, &body, false)
	}
	if err != nil {
		writeWebhookError(w, http.StatusBadRequest, "invalid_argument",
			fmt.Sprintf("decode request body: %v", err))
		return entry
	}
	entry.Detail = webhookAuditDetail(body.URL, body.Events, body.Namespace, body.OrkflowName, body.TaskID) + auditNameSuffix(body.Name)
	events := make([]webhooks.Event, 0, len(body.Events))
	for _, raw := range body.Events {
		event, err := webhooks.ParseEvent(raw)
		if err != nil {
			writeWebhookError(w, http.StatusBadRequest, "invalid_argument", err.Error())
			return entry
		}
		events = append(events, event)
	}
	if _, err := registry.ValidateDestination(body.URL); err != nil {
		writeWebhookError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return entry
	}
	if err := webhooks.ValidateScope(body.Namespace, body.OrkflowName, body.TaskID, events); err != nil {
		writeWebhookError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return entry
	}
	if err := webhooks.ValidateName(body.Name, body.Namespace); err != nil {
		writeWebhookError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return entry
	}
	hook, err := registry.RegisterContext(r.Context(), webhooks.Registration{
		URL:         body.URL,
		Events:      events,
		Secret:      body.Secret,
		Namespace:   body.Namespace,
		OrkflowName: body.OrkflowName,
		TaskID:      body.TaskID,
		Name:        body.Name,
	})
	if errors.Is(err, webhooks.ErrNameTaken) {
		writeWebhookError(w, http.StatusConflict, "already_exists", webhookNameTaken(body.Name, body.Namespace).Error())
		return entry
	}
	if err != nil {
		status, code := legacyRegisterFailure(err)
		writeWebhookError(w, status, code, err.Error())
		return entry
	}
	entry.Target = hook.ID
	writeWebhookJSON(w, http.StatusCreated, webhookEnvelope{Webhook: legacyWebhook(hook)})
	return entry
}

// declaresJSON reports whether r declares its body application/json, with any
// parameters (such as charset) and in any case. A missing or malformed
// Content-Type declares nothing.
func declaresJSON(r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/json"
}

// statusWriter remembers the status a handler wrote, so the adapter can
// record whether its write succeeded without reaching into the handler.
type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusWriter) status() int {
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

// recordLegacyWebhook writes the adapter's audit record after the handler
// answered: the same record shape the interceptor writes, with the HTTP route
// as the procedure and the TCP peer as the source address.
func recordLegacyWebhook(r *http.Request, recorder *AuditRecorder, procedure string, entry auditEntry, status int) {
	if recorder == nil {
		return
	}
	rec := &orkstackv1.AuditRecord{
		Principal:     authn.Recorded(r.Context(), r.Header).ID,
		SourceAddress: r.RemoteAddr,
		Action:        entry.Action,
		Procedure:     procedure,
		Namespace:     entry.Namespace,
		Target:        entry.Target,
		Detail:        entry.Detail,
		Succeeded:     status >= 200 && status < 300,
	}
	stampDecision(r.Context(), rec, decisionFrom(r.Context()))
	if !rec.Succeeded {
		rec.ErrorCode = legacyWebhookErrorCode(status)
	}
	recorder.Record(r.Context(), rec)
}

// legacyWebhookErrorCode names a refused adapter call in the Connect code
// vocabulary every other record uses: the adapter's statuses are exactly
// these three, and each maps to what the Connect WebhookService returns for
// the same refusal.
func legacyWebhookErrorCode(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return connect.CodeInvalidArgument.String()
	case http.StatusNotFound:
		return connect.CodeNotFound.String()
	default:
		return connect.CodeInternal.String()
	}
}

func writeWebhookJSON(w http.ResponseWriter, status int, body any) {
	encoded, err := stablejson.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(encoded, '\n'))
}

func writeWebhookError(w http.ResponseWriter, status int, code, message string) {
	writeWebhookJSON(w, status, webhookErrorEnvelope{Error: webhookError{Code: code, Message: message}})
}

// WebhookNotifier adapts the engine's run-event seam to pkg/webhooks. It
// lives here because it is the point where a Run becomes wire JSON, and this
// package owns that dialect (json.go): a subscriber reads "SUCCEEDED" in a
// delivery exactly as it does in every other OrkStack response.
type WebhookNotifier struct {
	notifier *webhooks.Notifier
	logger   *slog.Logger
	now      func() time.Time
}

// Compile-time proof that the adapter satisfies the engine's seam.
var _ engine.RunNotifier = (*WebhookNotifier)(nil)

// NewWebhookNotifier wraps a fan-out notifier. A nil notifier yields a nil
// adapter, which every caller treats as "webhooks are switched off".
func NewWebhookNotifier(notifier *webhooks.Notifier, logger *slog.Logger) *WebhookNotifier {
	if notifier == nil {
		return nil
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &WebhookNotifier{notifier: notifier, logger: logger, now: time.Now}
}

// NotifyRunEvent queues one delivery per matching subscription, for a run
// transition or a task outcome. It never blocks and never fails the caller: a
// run's progress does not depend on a third party answering its HTTP.
func (n *WebhookNotifier) NotifyRunEvent(
	ctx context.Context,
	event *orkstackv1.Event,
	run *orkstackv1.Run,
) {
	delivery, ok := n.deliveryHead(event, run)
	if !ok {
		return
	}
	// The run is encoded only once a subscription is to be sent this event,
	// and once for all of them: most transitions match no subscription, and
	// a large run's body is the costly part of a delivery. The engine hands
	// over a run it no longer changes (engine.EventNotifier), so encoding it
	// later, off this goroutine, reads what it reads now.
	n.notifier.NotifyRun(ctx, delivery, func() (stablejson.RawJSON, error) {
		return encodeDeliveryRun(run)
	})
}

// Compile-time proof that the adapter queues the endings the archive sweep
// builds.
var _ engine.EndingNotifier = (*WebhookNotifier)(nil)

// QueueEnding queues, now, the deliveries of a run's ending that the run did
// not publish itself, each under its one id (webhooks.EndingDeliveryID), and
// answers those it could not queue.
func (n *WebhookNotifier) QueueEnding(ctx context.Context, event *orkstackv1.Event, run *orkstackv1.Run) (engine.EndingNotQueued, error) {
	delivery, ok := n.deliveryOf(event, run)
	if !ok {
		return nil, nil
	}
	refused, err := n.notifier.QueueEnding(ctx, delivery)
	if err != nil || len(refused) == 0 {
		return nil, err
	}
	return endingNotQueued{n: n.notifier, refused: refused}, nil
}

// CountEndingUnread counts an ending whose subscriptions could not be read at
// the archive's last chance, on the not-queued metric.
func (n *WebhookNotifier) CountEndingUnread(ctx context.Context, namespace string) {
	n.notifier.CountNotQueued(ctx, namespace, webhooks.NotQueuedUnknown)
}

// endingNotQueued is an ending's deliveries the launcher refused.
type endingNotQueued struct {
	n       *webhooks.Notifier
	refused []webhooks.EndingNotQueued
}

func (e endingNotQueued) Webhooks() []string {
	ids := make([]string, 0, len(e.refused))
	for _, r := range e.refused {
		ids = append(ids, r.Hook.ID)
	}
	return ids
}

// Permanent is true when every refusal is a delivery body too large to store:
// the same body is refused on every pass.
func (e endingNotQueued) Permanent() bool {
	for _, r := range e.refused {
		if webhooks.NotQueuedReason(r.Err) != webhooks.NotQueuedBodyTooLarge {
			return false
		}
	}
	return len(e.refused) > 0
}

func (e endingNotQueued) Record(ctx context.Context) { e.n.RecordNotQueued(ctx, e.refused) }

// deliveryOf is the delivery of one run event, as every subscription that
// wants it is sent it; false for an event no subscription can want, or one
// that cannot be encoded.
func (n *WebhookNotifier) deliveryOf(event *orkstackv1.Event, run *orkstackv1.Run) (webhooks.Delivery, bool) {
	delivery, ok := n.deliveryHead(event, run)
	if !ok {
		return webhooks.Delivery{}, false
	}
	encoded, err := encodeDeliveryRun(run)
	if err != nil {
		n.logger.Error("webhook encode run", "run_id", event.GetRunId(), "error", err)
		return webhooks.Delivery{}, false
	}
	delivery.Run = encoded
	return delivery, true
}

// encodeDeliveryRun is the run a delivery body carries. A delivery body never
// carries a fan-out's items: it stays small, and a subscriber reads items
// with GetRun. Nor the trace context the run was started in, which is for a
// reader of the run.
func encodeDeliveryRun(run *orkstackv1.Run) (stablejson.RawJSON, error) {
	return MarshalJSON(withoutTraceparent(engine.WithoutItems(run)))
}

// deliveryHead is deliveryOf without the run's body, which the caller
// supplies; false for an event no subscription can want.
func (n *WebhookNotifier) deliveryHead(event *orkstackv1.Event, run *orkstackv1.Run) (webhooks.Delivery, bool) {
	// The engine already gates on this; the same check here is the boundary
	// where the event turns into wire JSON, and it must hold on its own.
	if n == nil || !engine.IsSubscribableEvent(event) {
		return webhooks.Delivery{}, false
	}
	transition, err := webhooks.ParseEvent(event.GetType().String())
	if err != nil {
		n.logger.Error("webhook transition", "run_id", event.GetRunId(), "error", err)
		return webhooks.Delivery{}, false
	}
	// An event with no instant of its own is left without one: the notifier
	// then queues it under a fresh id, as no id derived from a local clock
	// could match another replica's.
	var timestamp time.Time
	if ts := event.GetTimestamp(); ts.IsValid() {
		timestamp = ts.AsTime().UTC()
	}
	return webhooks.Delivery{
		Event:       transition,
		RunID:       event.GetRunId(),
		OrkflowName: run.GetOrkflowName(),
		// Set only for another namespace's shared Orkflow.
		OrkflowNamespace: run.GetOrkflowNamespace(),
		// The one place an unset namespace becomes "default", so a
		// subscription scoped to "default" matches a run that named none.
		Namespace: artifacts.ResolveNamespace(run.GetNamespace()),
		// The event's status is the transition itself, which is what a
		// subscriber filtered on.
		Status:    enumname.Of(event.GetStatus()),
		Timestamp: timestamp,
		Sequence:  event.GetSequence(),
		// What the event did to the run's pause, when it did anything.
		PauseTransition: pauseTransitionName(event.GetPauseTransition()),
		ResumeCount:     event.GetResumed().GetResumeCount(),
		ResultsKept:     resultsKept(event.GetResultsKept()),
		TaskID:          event.GetTaskId(),
		Attempt:         taskAttempt(run, event.GetTaskId()),
		// Its body would carry the run's data in plaintext: the notifier
		// withholds it from a subscription that has not accepted that.
		PayloadEncrypted: run.GetPayloadEncrypted(),
	}, true
}

// resultsKept is a RUN_RESULTS_KEPT delivery's account, nil for every other.
func resultsKept(kept *orkstackv1.RunResultsKept) *webhooks.ResultsKept {
	if kept == nil {
		return nil
	}
	return &webhooks.ResultsKept{KeptCount: kept.GetKeptCount(), SettledCount: kept.GetSettledCount(), ReadBackSeconds: kept.GetReadBackSeconds()}
}

// taskAttempt is the attempt TaskRun records for taskID: the attempt that
// produced a final outcome, and 0 — omitted from the body — for a task
// Temporal has not numbered yet, a run transition, or a task the run does not
// carry. It is never invented.
func taskAttempt(run *orkstackv1.Run, taskID string) int32 {
	if taskID == "" {
		return 0
	}
	for _, taskRun := range run.GetTaskRuns() {
		if taskRun.GetTaskId() == taskID {
			return taskRun.GetAttempt()
		}
	}
	return 0
}

// pauseTransitionName is a delivery's pauseTransition: the short enum
// spelling, or empty for an event that did nothing to a pause.
func pauseTransitionName(transition orkstackv1.PauseTransition) string {
	if transition == orkstackv1.PauseTransition_PAUSE_TRANSITION_UNSPECIFIED {
		return ""
	}
	return enumname.Of(transition)
}

// legacyRegisterFailure is how a registration the store refused is answered:
// a record over the bound the store reads records back at is the caller's to
// shorten, anything else is the store's.
func legacyRegisterFailure(err error) (status int, code string) {
	if errors.Is(err, artifacts.ErrWriteTooLarge) {
		return http.StatusBadRequest, "invalid_argument"
	}
	return http.StatusInternalServerError, "storage_error"
}
