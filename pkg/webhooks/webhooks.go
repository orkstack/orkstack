package webhooks

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/pkg/names"
)

// Store is the durable subscription registry. Production implementations read
// on every operation so registrations made through another engine replica are
// visible both to management and delivery. Registry remains the lightweight
// in-memory implementation used by focused unit tests.
type Store interface {
	Register(context.Context, Registration) (Webhook, error)
	// List returns every subscription without its secret. It is the API's
	// read: what ListWebhooks and the JSON adapter answer with.
	List(context.Context) ([]Webhook, error)
	// ListForDelivery returns every subscription WITH its signing secret, in
	// the same order List uses. It is the dispatcher's read and nobody
	// else's: no handler, adapter, CLI or client calls it, and its result is
	// never serialized. Registry.MatchingContext is its only caller.
	ListForDelivery(context.Context) ([]Webhook, error)
	// GetForDelivery reads one subscription WITH its signing secret, for
	// an attempt, its settling and a redelivery: Registry.LookupForDelivery
	// is its only caller. A record that cannot be read is an error, never
	// absence: absence ends a delivery as deleted.
	GetForDelivery(context.Context, string) (Webhook, bool, error)
	Get(context.Context, string) (Webhook, bool, error)
	Delete(context.Context, string) (bool, error)
	// Update applies change to the subscription with this id and stores the
	// result, reporting whether it existed. change may alter Name, URL,
	// Events, Namespace, OrkflowName and TaskID; ID, Secret and CreatedAt are
	// carried over and any change to them is refused before anything is
	// written. The returned Webhook is Public(): the secret never leaves.
	// It judges URL syntax only (ApplyChange): Registry.UpdateContext wraps
	// change so that a new URL meets the registry's destination policy, so a
	// store is never updated except through the registry.
	Update(ctx context.Context, id string, change func(*Webhook) error) (Webhook, bool, error)
}

// ErrNameTaken reports a named registration or a rename onto a name another
// subscription of the same namespace scope already holds.
var ErrNameTaken = errors.New("webhooks: name already in use in this namespace")

// ErrUpdateContention reports a conditional update that lost its race on
// every round it was allowed. Nothing was written; trying again is the remedy.
var ErrUpdateContention = errors.New("webhooks: the subscription kept changing while it was being updated; try again")

// UpdateAttempts bounds a durable Update's read-modify-conditional-write
// rounds, as pkg/triggers.UpdateAttempts does for triggers.
const UpdateAttempts = 8

// CreateAttempts bounds how many fresh ids a durable Register tries before it
// reports a repeated collision, as pkg/triggers.CreateAttempts does for
// triggers. An id is 64 random bits, so a second attempt is already rare.
const CreateAttempts = 8

// Event names a transition a subscriber can ask for: one of the run's own
// transitions, or a task outcome. The values are the lifecycle event types
// without their proto prefix, which is how every other OrkStack JSON surface
// spells an enum (see internal/api/json.go). TASK_LOG is deliberately not one:
// a log line is not a state transition.
type Event string

const (
	// EventRunQueued is a run that waits for a concurrency slot before it
	// starts, or, after a resume or an unpause, before it continues.
	EventRunQueued Event = "RUN_QUEUED"
	// EventRunStarted is PENDING → RUNNING.
	EventRunStarted Event = "RUN_STARTED"
	// EventTaskQueued is a task that waits for a task-level concurrency slot.
	EventTaskQueued Event = "TASK_QUEUED"
	// EventTaskScheduled is a task handed to the interpreter's scheduler.
	EventTaskScheduled Event = "TASK_SCHEDULED"
	// EventTaskStarted is a task dispatched to an Orker. It means the activity
	// was scheduled, not that a container is running.
	EventTaskStarted Event = "TASK_STARTED"
	// EventTaskAwaiting is an awaited task that started waiting to be
	// resolved from outside its run.
	EventTaskAwaiting Event = "TASK_AWAITING"
	// EventTaskResolved is an awaited task resolved from outside its run:
	// SUCCEEDED for a completion, FAILED for a rejection.
	EventTaskResolved Event = "TASK_RESOLVED"
	// EventTaskSleeping is a sleeping task that started its fixed wait.
	EventTaskSleeping Event = "TASK_SLEEPING"
	// EventTaskSucceeded is a task's committed success.
	EventTaskSucceeded Event = "TASK_SUCCEEDED"
	// EventTaskFailed is a task's final failure, after Temporal stopped
	// retrying it. A task canceled because its run ended is never one.
	EventTaskFailed Event = "TASK_FAILED"
	// EventRunPaused is a run that became paused, by a person or by its
	// parent run's pause, or is still paused with its causes changed
	// (pause_transition says which). Its status is PAUSED. Opt-in: an empty
	// subscription does not select it.
	EventRunPaused Event = "RUN_PAUSED"
	// EventRunUnpaused is a run that continues after a pause (status RUNNING),
	// or an unpause of a run that was not paused (pause_transition
	// NOT_PAUSED). A pause its run's end closed has none. Opt-in.
	EventRunUnpaused Event = "RUN_UNPAUSED"
	// EventRunSucceeded is RUNNING → SUCCEEDED.
	EventRunSucceeded Event = "RUN_SUCCEEDED"
	// EventRunFailed is RUNNING → FAILED.
	EventRunFailed Event = "RUN_FAILED"
	// EventRunCanceled is RUNNING → CANCELED.
	EventRunCanceled Event = "RUN_CANCELED"
	// EventRunResumed is a run that had ended and runs again under its own
	// id, FAILED → RUNNING. An empty subscription selects it: a receiver that
	// keeps a run's final state would otherwise keep an ending that no longer
	// stands.
	EventRunResumed Event = "RUN_RESUMED"
	// EventRunResultsKept is a resumed run that has read back the results it
	// keeps (resultsKept says how many). Its status is RUNNING. Opt-in.
	EventRunResultsKept Event = "RUN_RESULTS_KEPT"
)

// KnownEvents lists every subscribable event, in lifecycle order. The task
// events sit between RUN_STARTED and RUN_SUCCEEDED, then a pause's two events
// (opt-in, inside an open run), which leaves the relative
// order of the run transitions what it always was; an await's two events sit
// where an awaited task reaches them, before its outcome. A wait for a
// concurrency slot sits before what it waits for: RUN_QUEUED before
// RUN_STARTED, TASK_QUEUED before TASK_SCHEDULED. A resume's two follow the
// endings, because they follow one.
func KnownEvents() []Event {
	return []Event{
		EventRunQueued, EventRunStarted,
		EventTaskQueued, EventTaskScheduled, EventTaskStarted, EventTaskAwaiting, EventTaskResolved,
		EventTaskSleeping, EventTaskSucceeded, EventTaskFailed,
		EventRunPaused, EventRunUnpaused,
		EventRunSucceeded, EventRunFailed, EventRunCanceled,
		EventRunResumed, EventRunResultsKept,
	}
}

// RunEvents lists the run's lifecycle, its start, its endings and the resume
// that re-opens an ended run: what an empty subscription means. A transition
// inside an open run is opt-in.
func RunEvents() []Event {
	return []Event{EventRunStarted, EventRunSucceeded, EventRunFailed, EventRunCanceled, EventRunResumed}
}

func isRunEvent(event Event) bool {
	for _, run := range RunEvents() {
		if run == event {
			return true
		}
	}
	return false
}

// taskEvents is every task event, in lifecycle order: the one list
// isTaskEvent and ValidateScope's message read.
var taskEvents = []Event{
	EventTaskQueued, EventTaskScheduled, EventTaskStarted, EventTaskAwaiting, EventTaskResolved,
	EventTaskSleeping, EventTaskSucceeded, EventTaskFailed,
}

// TaskEvents lists the task events: opt-in by name, and the ones a task scope
// filters. The result is a copy.
func TaskEvents() []Event { return slices.Clone(taskEvents) }

func isTaskEvent(event Event) bool { return slices.Contains(taskEvents, event) }

// ParseEvent reads an event name. It accepts the short form a subscriber
// writes ("RUN_SUCCEEDED"), the proto spelling the engine carries
// ("EVENT_TYPE_RUN_SUCCEEDED"), and either in lower case (ASCII case only: a
// letter such as U+017F that Unicode upper-cases to an ASCII one is not that
// letter), so a caller never has to know which layer produced the string it
// is holding.
func ParseEvent(raw string) (Event, error) {
	normalized := Event(strings.TrimPrefix(upperASCII(strings.TrimSpace(raw)), "EVENT_TYPE_"))
	for _, known := range KnownEvents() {
		if normalized == known {
			return known, nil
		}
	}
	names := make([]string, 0, len(KnownEvents()))
	for _, known := range KnownEvents() {
		names = append(names, string(known))
	}
	return "", fmt.Errorf("webhooks: unknown event %q, want one of %s", raw, strings.Join(names, ", "))
}

// upperASCII upper-cases the ASCII letters of s and leaves every other byte
// as it is. strings.ToUpper would also map U+017F to S and U+0131 to I, so a
// spelling no event has would read as one.
func upperASCII(s string) string {
	upper := []byte(s)
	for i, c := range upper {
		if c >= 'a' && c <= 'z' {
			upper[i] = c - 'a' + 'A'
		}
	}
	return string(upper)
}

// Webhook is one registered subscription.
type Webhook struct {
	// ID addresses the subscription. It is assigned at registration.
	ID string `json:"id"`
	// URL receives the POST.
	URL string `json:"url"`
	// Events selects transitions. Empty means the run's lifecycle (RunEvents);
	// every other event is delivered only to a subscription that names it.
	Events []Event `json:"events,omitempty"`
	// Secret signs the body. It is returned once, by Register, and never
	// again: List and Get answer with Public copies.
	Secret string `json:"secret,omitempty"`
	// CreatedAt is when the subscription was registered, in UTC.
	CreatedAt time.Time `json:"createdAt"`
	// Namespace, OrkflowName and TaskID are the subscription's scope. Each is
	// an exact match and empty means every; all three empty is a
	// deployment-wide subscription. OrkflowName is an Orkflow of the
	// namespace the run ran in, never another's shared one. TaskID is consulted only for task
	// outcome events.
	Namespace   string `json:"namespace,omitempty"`
	OrkflowName string `json:"orkflowName,omitempty"`
	TaskID      string `json:"taskId,omitempty"`
	// Name is the operator's handle: a name unique among the named
	// subscriptions of its namespace scope, or empty for an unnamed one. It
	// requires Namespace (ValidateName) and plays no part in delivery.
	Name string `json:"name,omitempty"`
	// PlaintextAck is the acknowledgment that this subscription accepts the
	// bodies of runs whose payloads are encrypted, in plaintext, as it was
	// given: for one URL and one scope (AcknowledgmentOf). Nil: none given.
	// It counts only while both still match (AcceptsPlaintextRuns).
	PlaintextAck *PlaintextAcknowledgment `json:"plaintextAcknowledgment,omitempty"`
}

// PlaintextAcknowledgment is what an acknowledgment of plaintext was given
// for: the SHA-256 of the subscription's URL, never the URL itself, and its
// scope.
type PlaintextAcknowledgment struct {
	URLSHA256 string `json:"urlSha256"`
	Scope     string `json:"scope"`
}

// AcknowledgmentOf is the acknowledgment w would carry if it were given now,
// for w's URL and scope.
func AcknowledgmentOf(w Webhook) *PlaintextAcknowledgment {
	sum := sha256.Sum256([]byte(w.URL))
	return &PlaintextAcknowledgment{URLSHA256: hex.EncodeToString(sum[:]), Scope: ScopeLabel(w.Namespace, w.OrkflowName, w.TaskID)}
}

// ScopeLabel is a scope as a record states it: namespace/orkflow/task, each
// part "*" when it is every.
func ScopeLabel(namespace, orkflow, task string) string {
	part := func(v string) string {
		if v == "" {
			return "*"
		}
		return v
	}
	return part(namespace) + "/" + part(orkflow) + "/" + part(task)
}

// AcceptsPlaintextRuns reports whether w accepts the bodies of runs whose
// payloads are encrypted: it was acknowledged, and for the URL and the scope
// w has now. Consent to send a sealed run's data to one address, for one
// reach, is not carried to another by a change of either.
func (w Webhook) AcceptsPlaintextRuns() bool {
	return w.PlaintextAck != nil && *w.PlaintextAck == *AcknowledgmentOf(w)
}

// Subscribes reports whether w wants event. A subscription that named no
// events wants every run transition — the useful default for an audit sink,
// and the meaning it had when run transitions were the only events. Task
// outcome events are opt-in by name, always.
func (w Webhook) Subscribes(event Event) bool {
	if len(w.Events) == 0 {
		return isRunEvent(event)
	}
	for _, want := range w.Events {
		if want == event {
			return true
		}
	}
	return false
}

// Match is what one event looks like to the registry: which transition, of
// which run, of which task. Namespace is always the resolved name ("default",
// never ""), because the adapter resolves it before asking; TaskID is empty
// for a run transition.
type Match struct {
	Event       Event
	Namespace   string
	OrkflowName string
	// OrkflowNamespace owns the Orkflow when that is not Namespace: a shared
	// Orkflow's child run. Empty for a namespace's own.
	OrkflowNamespace string
	TaskID           string
}

// Matches reports whether w wants this event. Each scope field is an equality
// on one coordinate, and an empty field matches every value. TaskID is
// consulted only when the event is a task outcome event, so one subscription
// can want TASK_SUCCEEDED of one task and RUN_FAILED of the whole run.
func (w Webhook) Matches(m Match) bool {
	if !w.Subscribes(m.Event) {
		return false
	}
	if w.Namespace != "" && w.Namespace != m.Namespace {
		return false
	}
	// A name in a scope is the run's own namespace's Orkflow: another
	// namespace's shared one of that name is another Orkflow.
	if w.OrkflowName != "" && (w.OrkflowName != m.OrkflowName || m.OrkflowNamespace != "") {
		return false
	}
	if w.TaskID != "" && isTaskEvent(m.Event) && w.TaskID != m.TaskID {
		return false
	}
	return true
}

// Public returns a copy safe to hand back to a caller: everything but the
// secret.
func (w Webhook) Public() Webhook {
	w.Secret = ""
	return w
}

// Registration is the caller-supplied half of a Webhook.
type Registration struct {
	// URL must be an absolute http or https URL.
	URL string `json:"url"`
	// Events selects transitions. Empty means every run transition.
	Events []Event `json:"events,omitempty"`
	// Secret signs deliveries. Empty means "generate one for me", which is
	// the path most callers take.
	Secret string `json:"secret,omitempty"`
	// Namespace, OrkflowName and TaskID are the scope, on the terms Webhook
	// states them. ValidateScope decides whether they can be stored.
	Namespace   string `json:"namespace,omitempty"`
	OrkflowName string `json:"orkflowName,omitempty"`
	TaskID      string `json:"taskId,omitempty"`
	// Name is optional; see Webhook.Name and ValidateName.
	Name string `json:"name,omitempty"`
	// AcknowledgePlaintextRuns registers the subscription as accepting the
	// bodies of runs whose payloads are encrypted, in plaintext, for its URL
	// and scope (Webhook.PlaintextAck).
	AcknowledgePlaintextRuns bool `json:"acknowledgePlaintextRuns,omitempty"`
}

// maxScopeBytes bounds a namespace, an orkflow name, a task id and a
// subscription's name, the bound of pkg/names. This package stays ignorant of
// proto and pkg/artifacts, as pkg/triggers does.
const maxScopeBytes = names.MaxBytes

// ValidateScope reports why a scope cannot be stored. Each non-empty field
// must be a name (pkg/names; a namespace may join names with '.'), validated
// and never sanitized. A task id requires at least one task outcome event in events: an
// empty events means run transitions only, so the task filter could never be
// consulted.
func ValidateScope(namespace, orkflowName, taskID string, events []Event) error {
	for _, field := range []struct{ name, value string }{
		{"namespace", namespace}, {"orkflow", orkflowName}, {"task", taskID},
	} {
		if field.value == "" {
			continue
		}
		if len(field.value) > maxScopeBytes {
			return fmt.Errorf("webhooks: invalid %s scope %q: longer than %d bytes", field.name, field.value, maxScopeBytes)
		}
		check := func(v string) error { return names.Check(field.name, v) }
		if field.name == "namespace" {
			check = names.CheckNamespace
		}
		if err := check(field.value); err != nil {
			return fmt.Errorf("webhooks: invalid %s scope: %w", field.name, err)
		}
	}
	if taskID == "" {
		return nil
	}
	for _, raw := range events {
		if event, err := ParseEvent(string(raw)); err == nil && isTaskEvent(event) {
			return nil
		}
	}
	names := make([]string, len(taskEvents))
	for i, event := range taskEvents {
		names[i] = string(event)
	}
	return fmt.Errorf("webhooks: a task scope %q needs at least one task event (%s); "+
		"without one the subscription receives run transitions only and the task filter is never consulted", taskID, strings.Join(names, ", "))
}

// ValidateName reports why name cannot be a subscription's name in this
// namespace scope. Empty is valid — an unnamed subscription. A name is a name
// (pkg/names) of at most 200 bytes and REQUIRES a namespace: a name is unique within one
// namespace, and a deployment-wide subscription belongs to none.
func ValidateName(name, namespace string) error {
	if name == "" {
		return nil
	}
	if len(name) > maxScopeBytes {
		return fmt.Errorf("webhooks: invalid name %q: longer than %d bytes", name, maxScopeBytes)
	}
	if err := names.Check("name", name); err != nil {
		return fmt.Errorf("webhooks: invalid %w", err)
	}
	if namespace == "" {
		return errors.New("webhooks: a name requires a namespace scope: a name is unique within one namespace, " +
			"and a deployment-wide subscription belongs to none")
	}
	return nil
}

// NameHeld reports whether a subscription other than self already holds name
// in namespace among list. An empty name is never held.
func NameHeld(list []Webhook, name, namespace, self string) bool {
	if name == "" {
		return false
	}
	for _, hook := range list {
		if hook.ID != self && hook.Name == name && hook.Namespace == namespace {
			return true
		}
	}
	return false
}

// ApplyChange runs change against a copy of current and returns the result
// with its URL validated and its events normalised, refusing any change to
// the id, the secret or the creation time and any scope or name the register
// path would refuse. Every Update implementation calls it, so one place
// decides what an update may touch.
func ApplyChange(current Webhook, change func(*Webhook) error) (Webhook, error) {
	next := current
	next.Events = append([]Event(nil), current.Events...)
	if err := change(&next); err != nil {
		return Webhook{}, err
	}
	switch {
	case next.ID != current.ID:
		return Webhook{}, errors.New("webhooks: an update cannot change a subscription's id")
	case next.Secret != current.Secret:
		return Webhook{}, errors.New("webhooks: an update cannot change a subscription's signing secret")
	case !next.CreatedAt.Equal(current.CreatedAt):
		return Webhook{}, errors.New("webhooks: an update cannot change a subscription's creation time")
	}
	// The URL is syntax-checked here; a new one has met the destination
	// policy in the change itself (Registry.UpdateContext), and one left as it
	// was is not judged again, so a subscription registered before the policy
	// can still be disabled or renamed while delivery refuses its address at
	// dial.
	target, err := ValidateURL(next.URL)
	if err != nil {
		return Webhook{}, err
	}
	next.URL = target
	events, err := normalizeEvents(next.Events)
	if err != nil {
		return Webhook{}, err
	}
	next.Events = events
	if err := ValidateScope(next.Namespace, next.OrkflowName, next.TaskID, events); err != nil {
		return Webhook{}, err
	}
	if err := ValidateName(next.Name, next.Namespace); err != nil {
		return Webhook{}, err
	}
	// An acknowledgment of plaintext that no longer matches the URL and scope
	// it was given for is dropped, whoever made the change: it never counts
	// (AcceptsPlaintextRuns), and it is not kept to count again were the
	// subscription moved back.
	if next.PlaintextAck != nil && !next.AcceptsPlaintextRuns() {
		next.PlaintextAck = nil
	}
	return next, nil
}

// Registry holds subscriptions in process. It is the smallest thing that
// satisfies the contract: registrations live as long as the engine does.
// Persisting them is a storage decision, and the seam for it is this type's
// method set, not its callers.
type Registry struct {
	mu    sync.RWMutex
	byID  map[string]Webhook
	order []string

	newID     func() (string, error)
	newSecret func() (string, error)
	now       func() time.Time
	store     Store
	policy    DestinationPolicy
}

// NewDurableRegistry adapts a shared store to the existing registry API. It
// deliberately retains no subscription cache.
func NewDurableRegistry(store Store, options ...RegistryOption) *Registry {
	r := &Registry{store: store}
	for _, option := range options {
		option(r)
	}
	return r
}

// Durable reports whether reads leave this process. It lets the notifier keep
// the historical synchronous queued-count contract for unit-test registries
// while ensuring object-store lookup never runs on a workflow transition.
func (r *Registry) Durable() bool { return r != nil && r.store != nil }

// RegistryOption tunes a Registry. The generators and clock are injectable so
// tests can pin ids, secrets and timestamps.
type RegistryOption func(*Registry)

// WithIDGenerator replaces the subscription id source.
func WithIDGenerator(gen func() (string, error)) RegistryOption {
	return func(r *Registry) { r.newID = gen }
}

// WithSecretGenerator replaces the signing-secret source.
func WithSecretGenerator(gen func() (string, error)) RegistryOption {
	return func(r *Registry) { r.newSecret = gen }
}

// WithDestinationPolicy sets the policy a registration's or an update's new
// URL must meet. Without it the registry admits public addresses only.
func WithDestinationPolicy(p DestinationPolicy) RegistryOption {
	return func(r *Registry) { r.policy = p }
}

// ValidateDestination is the registry's policy applied to raw: what a
// registration or a change of URL must meet.
func (r *Registry) ValidateDestination(raw string) (string, error) {
	return r.policy.ValidateDestination(raw)
}

// WithClock replaces the registration clock.
func WithClock(now func() time.Time) RegistryOption {
	return func(r *Registry) { r.now = now }
}

// NewRegistry returns an empty registry.
func NewRegistry(options ...RegistryOption) *Registry {
	r := &Registry{
		byID:      map[string]Webhook{},
		newID:     func() (string, error) { return randomToken("wh-", 8) },
		newSecret: func() (string, error) { return randomToken("", 32) },
		now:       time.Now,
	}
	for _, option := range options {
		option(r)
	}
	return r
}

// Register validates and stores a subscription, returning it with its assigned
// id and its secret. This is the only time the secret is disclosed.
func (r *Registry) Register(reg Registration) (Webhook, error) {
	return r.RegisterContext(context.Background(), reg)
}

// RegisterContext persists one subscription when Registry is backed by a
// Store. The in-memory fallback is retained for unit tests.
func (r *Registry) RegisterContext(ctx context.Context, reg Registration) (Webhook, error) {
	if r.store != nil {
		// The store judges syntax only; the destination is the registry's.
		if _, err := r.policy.ValidateDestination(reg.URL); err != nil {
			return Webhook{}, err
		}
		return r.store.Register(ctx, reg)
	}
	target, err := r.policy.ValidateDestination(reg.URL)
	if err != nil {
		return Webhook{}, err
	}
	events, err := normalizeEvents(reg.Events)
	if err != nil {
		return Webhook{}, err
	}
	if err := ValidateScope(reg.Namespace, reg.OrkflowName, reg.TaskID, events); err != nil {
		return Webhook{}, err
	}
	if err := ValidateName(reg.Name, reg.Namespace); err != nil {
		return Webhook{}, err
	}

	secret := reg.Secret
	if secret == "" {
		secret, err = r.newSecret()
		if err != nil {
			return Webhook{}, fmt.Errorf("webhooks: generate secret: %w", err)
		}
	}
	id, err := r.newID()
	if err != nil {
		return Webhook{}, fmt.Errorf("webhooks: generate id: %w", err)
	}

	hook := Webhook{
		ID:          id,
		URL:         target,
		Events:      events,
		Secret:      secret,
		CreatedAt:   r.now().UTC(),
		Namespace:   reg.Namespace,
		OrkflowName: reg.OrkflowName,
		TaskID:      reg.TaskID,
		Name:        reg.Name,
	}
	if reg.AcknowledgePlaintextRuns {
		hook.PlaintextAck = AcknowledgmentOf(hook)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nameHeldLocked(hook.Name, hook.Namespace, "") {
		return Webhook{}, ErrNameTaken
	}
	if _, clash := r.byID[id]; clash {
		return Webhook{}, fmt.Errorf("webhooks: id %q is already registered", id)
	}
	r.byID[id] = hook
	r.order = append(r.order, id)
	return hook, nil
}

// List returns every subscription in registration order, without secrets.
func (r *Registry) List() []Webhook {
	hooks, _ := r.ListContext(context.Background())
	return hooks
}

// ListContext returns public subscriptions. It returns storage failures so an
// API never turns an unavailable shared registry into an empty deployment.
func (r *Registry) ListContext(ctx context.Context) ([]Webhook, error) {
	if r.store != nil {
		return r.store.List(ctx)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Webhook, 0, len(r.order))
	for _, id := range r.order {
		out = append(out, r.byID[id].Public())
	}
	return out, nil
}

// Get returns one subscription without its secret.
func (r *Registry) Get(id string) (Webhook, bool) {
	hook, ok, _ := r.GetContext(context.Background(), id)
	return hook, ok
}

func (r *Registry) GetContext(ctx context.Context, id string) (Webhook, bool, error) {
	if r.store != nil {
		return r.store.Get(ctx, id)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	hook, ok := r.byID[id]
	return hook.Public(), ok, nil
}

// Delete removes a subscription, reporting whether it existed.
func (r *Registry) Delete(id string) bool {
	ok, _ := r.DeleteContext(context.Background(), id)
	return ok
}

func (r *Registry) DeleteContext(ctx context.Context, id string) (bool, error) {
	if r.store != nil {
		return r.store.Delete(ctx, id)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.byID[id]; !ok {
		return false, nil
	}
	delete(r.byID, id)
	for i, existing := range r.order {
		if existing == id {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	return true, nil
}

// UpdateContext changes one subscription in place, reporting whether it
// existed. The durable branch is the store's conditional update; the
// in-memory branch applies the same rules under r.mu. Either way the id and
// the signing secret are kept and the returned copy is Public. Delivery reads
// the store on every lookup, so the next delivery on every replica honours
// the update with no cache to refresh.
func (r *Registry) UpdateContext(ctx context.Context, id string, change func(*Webhook) error) (Webhook, bool, error) {
	change = r.policy.guardURLChange(change)
	if r.store != nil {
		return r.store.Update(ctx, id, change)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.byID[id]
	if !ok {
		return Webhook{}, false, nil
	}
	next, err := ApplyChange(current, change)
	if err != nil {
		return Webhook{}, true, err
	}
	if (next.Name != current.Name || next.Namespace != current.Namespace) &&
		r.nameHeldLocked(next.Name, next.Namespace, id) {
		return Webhook{}, true, ErrNameTaken
	}
	r.byID[id] = next
	return next.Public(), true, nil
}

// nameHeldLocked reports whether a subscription other than self holds name in
// namespace. The caller holds r.mu.
func (r *Registry) nameHeldLocked(name, namespace, self string) bool {
	if name == "" {
		return false
	}
	for _, hook := range r.byID {
		if hook.ID != self && hook.Name == name && hook.Namespace == namespace {
			return true
		}
	}
	return false
}

// Matching returns the subscriptions that want this event, secrets included:
// this is the dispatcher's read, not an API response.
func (r *Registry) Matching(m Match) []Webhook {
	hooks, _ := r.MatchingContext(context.Background(), m)
	return hooks
}

// MatchingContext performs the lookup against the shared registry. Callers
// that dispatch run notifications should bound this context and treat errors
// as best-effort delivery failures.
func (r *Registry) MatchingContext(ctx context.Context, m Match) ([]Webhook, error) {
	if r.store != nil {
		hooks, err := r.store.ListForDelivery(ctx)
		if err != nil {
			return nil, err
		}
		out := hooks[:0]
		for _, hook := range hooks {
			if hook.Matches(m) {
				out = append(out, hook)
			}
		}
		return out, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Webhook, 0, len(r.order))
	for _, id := range r.order {
		if hook := r.byID[id]; hook.Matches(m) {
			out = append(out, hook)
		}
	}
	return out, nil
}

// LookupForDelivery returns the subscription with the given id WITH its
// signing secret, or ok=false when no such subscription is registered. It is
// the redelivery read and nobody else's: RedeliverWebhook is its only
// caller, and its result is never serialized. The durable branch reads the
// one record by id (Store.GetForDelivery), so a record the store cannot read
// is an error here, never a subscription that was deleted, even where the
// delivery listing skips it; the in-memory branch reads byID under the lock.
func (r *Registry) LookupForDelivery(ctx context.Context, id string) (Webhook, bool, error) {
	if r.store != nil {
		hook, found, err := r.store.GetForDelivery(ctx, id)
		if err != nil {
			return Webhook{}, false, fmt.Errorf("lookup webhook %s for delivery: %w", id, err)
		}
		return hook, found, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	hook, ok := r.byID[id]
	if !ok {
		return Webhook{}, false, nil
	}
	return hook, true, nil
}

// ValidateURL accepts the absolute http(s) URLs a delivery can actually reach
// and returns the URL as stored. It checks syntax only; ValidateDestination
// adds the destination policy.
func ValidateURL(raw string) (string, error) {
	trimmed, _, err := parseURL(raw)
	return trimmed, err
}

// parseURL is ValidateURL's check, returning the parsed URL too, so a caller
// that judges the host never parses it a second time.
func parseURL(raw string) (string, *url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil, fmt.Errorf("webhooks: url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", nil, fmt.Errorf("webhooks: invalid url %q: %w", raw, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", nil, fmt.Errorf("webhooks: invalid url %q: scheme must be http or https", raw)
	}
	if parsed.Host == "" {
		return "", nil, fmt.Errorf("webhooks: invalid url %q: missing host", raw)
	}
	return trimmed, parsed, nil
}

// ValidateDestination is ValidateURL plus the policy: a host that is an IP
// literal, or localhost, in a non-public range p does not allow is refused
// with ErrDestinationBlocked. A name is judged when it is dialled. Only the
// engine, which holds the operator's allow-list, calls it; a client's
// ValidateURL checks syntax alone.
func (p DestinationPolicy) ValidateDestination(raw string) (string, error) {
	trimmed, parsed, err := parseURL(raw)
	if err != nil {
		return "", err
	}
	if err := p.checkHost(parsed.Hostname()); err != nil {
		return "", fmt.Errorf("webhooks: invalid url %q: %w", raw, err)
	}
	return trimmed, nil
}

// guardURLChange wraps an update so that a URL it changes meets p. A URL it
// leaves as it was is not judged again.
func (p DestinationPolicy) guardURLChange(change func(*Webhook) error) func(*Webhook) error {
	return func(w *Webhook) error {
		before := w.URL
		if err := change(w); err != nil {
			return err
		}
		if w.URL != before {
			if _, err := p.ValidateDestination(w.URL); err != nil {
				return err
			}
		}
		return nil
	}
}

// normalizeEvents validates a subscription's events and removes duplicates,
// keeping lifecycle order so two equivalent registrations read identically.
func normalizeEvents(events []Event) ([]Event, error) {
	if len(events) == 0 {
		return nil, nil
	}
	wanted := map[Event]struct{}{}
	for _, raw := range events {
		event, err := ParseEvent(string(raw))
		if err != nil {
			return nil, err
		}
		wanted[event] = struct{}{}
	}
	out := make([]Event, 0, len(wanted))
	for _, known := range KnownEvents() {
		if _, ok := wanted[known]; ok {
			out = append(out, known)
		}
	}
	return out, nil
}

// SortEvents orders events the way KnownEvents does, for stable output.
func SortEvents(events []Event) {
	rank := map[Event]int{}
	for i, known := range KnownEvents() {
		rank[known] = i
	}
	sort.SliceStable(events, func(i, j int) bool { return rank[events[i]] < rank[events[j]] })
}

// randomToken returns prefix followed by size bytes of crypto-random hex.
func randomToken(prefix string, size int) (string, error) {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(buf), nil
}
