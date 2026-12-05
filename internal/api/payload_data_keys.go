package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/typeid"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// A namespace's payload key could not be had (payload-encryption.md §9):
// its provider or the store could not be asked, or its provider said no.
// Both refuse new runs of the namespace and nothing else.
var (
	ErrPayloadKeyUnavailable = errors.New("PAYLOAD_KEY_UNAVAILABLE")
	ErrPayloadKeyRefused     = errors.New("PAYLOAD_KEY_REFUSED")
)

// The pacing of a namespace's key that fails (payload-encryption.md §4).
const (
	payloadKeyFirstWait   = 5 * time.Second
	payloadKeyMaxWait     = 60 * time.Second
	payloadKeyRefusedWait = 5 * time.Minute
	payloadKeyRefusals    = 3
	payloadKeyRefusalSpan = 30 * time.Second
)

// PayloadDataKeys are an engine's own data keys of each namespace that
// selects a payload key (payload-encryption.md §4): made at the namespace's
// provider as its key user, kept in memory for Rotate, stored wrapped before
// first use, and asked for again no sooner than a delay that grows while the
// provider fails. A run's key is derived from one; it is a
// payloadcrypt.DataKeySource.
type PayloadDataKeys struct {
	// Policy is a namespace's payload key and its id; nil for none.
	Policy func(ctx context.Context, namespace string) (*artifacts.PayloadKey, string, error)
	// PolicyRead is Policy for a read: it makes no namespace id. Nil is Policy.
	PolicyRead func(ctx context.Context, namespace string) (*artifacts.PayloadKey, string, error)
	// Provider is a declared provider by name.
	Provider func(name string) (provider.Provider, bool)
	// Allowed reports whether the deployment still allows a payload key
	// (payload_encryption.allowed_keys), checked at every ask; nil allows every key.
	Allowed func(k artifacts.PayloadKey) bool
	// Token signs the namespace's key user a token for audience.
	Token func(ctx context.Context, namespace, namespaceID, audience string) (string, error)
	// Store keeps the wrapped data keys, create-only.
	Store  PayloadKeyStore
	Rotate time.Duration
	// By names this engine in what it stores.
	By  string
	Now func() time.Time
	// Log says what the engine could not do and went on without; nil is the
	// default logger.
	Log *slog.Logger

	mu         sync.Mutex
	namespaces map[string]*namespaceDataKey
	stamps     map[string]*stampCache
}

var _ payloadcrypt.DataKeySource = (*PayloadDataKeys)(nil)

// namespaceDataKey is one namespace's held key, its pacing and its state.
// mu guards every field and is never held over I/O, so a read of the state
// waits for no provider; turn lets one make run at a time, and a caller
// waiting for it gives up with its own context.
type namespaceDataKey struct {
	turn chan struct{}

	mu   sync.Mutex
	id   string
	key  *payloadcrypt.Key
	made time.Time
	// madeUnder is the rotate-after stamp this engine held when it made the
	// key: a stamp that has moved since drops the key (RotateNow).
	madeUnder time.Time
	policy    artifacts.PayloadKey
	nsID      string
	failedFor artifacts.PayloadKey
	failedNS  string
	next      time.Time
	wait      time.Duration
	refusals  []time.Time
	penalised bool
	last      error
	state     orkstackv1.PayloadKeyState
	code      string
	since     time.Time
}

// dataKeyMakeBound bounds one make: a login, a data key and its store.
const dataKeyMakeBound = 30 * time.Second

func (d *PayloadDataKeys) of(namespace string) *namespaceDataKey {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.namespaces == nil {
		d.namespaces = map[string]*namespaceDataKey{}
	}
	n, ok := d.namespaces[namespace]
	if !ok {
		n = &namespaceDataKey{turn: make(chan struct{}, 1)}
		d.namespaces[namespace] = n
	}
	return n
}

// answer is the held key when it serves policy and no rotation (a stamp
// that moved since it was made) dropped it, or the failure that is
// still within its wait; ok false asks for a make. A failure of another
// policy or namespace id is forgotten: its wait was its own. Locked.
func (d *PayloadDataKeys) answer(n *namespaceDataKey, policy artifacts.PayloadKey, nsID string, stamp, now time.Time) (string, *payloadcrypt.Key, error, bool) {
	if n.key != nil && n.policy == policy && n.nsID == nsID && now.Sub(n.made) < d.Rotate && !stamp.After(n.madeUnder) {
		return n.id, n.key, nil, true
	}
	if n.last != nil && (n.failedFor != policy || n.failedNS != nsID) {
		n.last, n.wait, n.refusals, n.penalised = nil, 0, nil, false
	}
	if n.last != nil && now.Before(n.next) {
		return "", nil, n.last, true
	}
	return "", nil, nil, false
}

// DataKey is the data key new runs of namespace derive their keys from: the
// one held, while it is younger than Rotate and the namespace still selects
// the key it was made under, or a new one. A provider that failed is not
// asked again before its wait: the failure is answered at once. The make
// runs on its own, bounded, so a caller that leaves ends nothing for the
// others.
func (d *PayloadDataKeys) DataKey(ctx context.Context, namespace string) (string, *payloadcrypt.Key, error) {
	id, key, _, err := d.DataKeyOf(ctx, namespace)
	return id, key, err
}

// DataKeyOf is DataKey and the namespace id the key was had for, which a
// run's key is bound to beside it.
func (d *PayloadDataKeys) DataKeyOf(ctx context.Context, namespace string) (string, *payloadcrypt.Key, string, error) {
	return d.dataKey(ctx, namespace)
}

func (d *PayloadDataKeys) dataKey(ctx context.Context, namespace string) (string, *payloadcrypt.Key, string, error) {
	policy, namespaceID, err := d.Policy(ctx, namespace)
	if err != nil {
		return "", nil, namespaceID, fmt.Errorf("%w: read namespace %q's payload key: %w", ErrPayloadKeyUnavailable, namespace, err)
	}
	if policy == nil {
		return "", nil, namespaceID, fmt.Errorf("namespace %q selects no payload key", namespace)
	}
	n := d.of(namespace)
	if d.Allowed != nil && !d.Allowed(*policy) {
		n.mu.Lock()
		if n.state != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_REFUSED || n.code != "KeyNotAllowed" {
			n.state, n.code, n.since = orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_REFUSED, "KeyNotAllowed", d.Now()
		}
		n.mu.Unlock()
		return "", nil, namespaceID, fmt.Errorf("%w: namespace %q's payload key is no longer one payload_encryption.allowed_keys lists", ErrPayloadKeyRefused, namespace)
	}
	stamp, err := d.rotateAfter(ctx, namespace)
	if err != nil {
		return "", nil, namespaceID, err
	}
	n.mu.Lock()
	id, key, err, ok := d.answer(n, *policy, namespaceID, stamp, d.Now())
	n.mu.Unlock()
	if ok {
		return id, key, namespaceID, err
	}
	select {
	case n.turn <- struct{}{}:
	case <-ctx.Done():
		return "", nil, namespaceID, fmt.Errorf("%w: %w", ErrPayloadKeyUnavailable, ctx.Err())
	}
	type made struct {
		id  string
		key *payloadcrypt.Key
		err error
	}
	result := make(chan made, 1)
	go func() {
		defer func() { <-n.turn }()
		n.mu.Lock()
		id, key, err, ok := d.answer(n, *policy, namespaceID, stamp, d.Now())
		n.mu.Unlock()
		if ok {
			result <- made{id, key, err}
			return
		}
		mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dataKeyMakeBound)
		id, key, err = d.make(mctx, namespace, namespaceID, *policy, d.Now())
		cancel()
		n.mu.Lock()
		defer n.mu.Unlock()
		now := d.Now()
		if err != nil {
			d.failed(n, err, now, *policy, namespaceID)
			result <- made{err: n.last}
			return
		}
		n.id, n.key, n.made, n.madeUnder, n.policy, n.nsID = id, key, now, stamp, *policy, namespaceID
		n.last, n.wait, n.refusals, n.penalised = nil, 0, nil, false
		if n.state != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_ADMITS {
			n.state, n.code, n.since = orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_ADMITS, "", now
		}
		result <- made{id: id, key: key}
	}()
	select {
	case r := <-result:
		return r.id, r.key, namespaceID, r.err
	case <-ctx.Done():
		return "", nil, namespaceID, fmt.Errorf("%w: %w", ErrPayloadKeyUnavailable, ctx.Err())
	}
}

// make makes one data key at the namespace's provider and stores it wrapped
// before answering it.
func (d *PayloadDataKeys) make(ctx context.Context, namespace, namespaceID string, k artifacts.PayloadKey, now time.Time) (string, *payloadcrypt.Key, error) {
	p, ok := d.Provider(k.Provider)
	if !ok {
		return "", nil, &provider.Error{Class: provider.Invalid, Op: "data-key", Code: "ProviderNotDeclared"}
	}
	token := func(ctx context.Context) (string, time.Duration, error) {
		tok, err := d.Token(ctx, namespace, namespaceID, p.Audience())
		return tok, 10 * time.Minute, err
	}
	session, err := p.Login(ctx, k.Principal, provider.Attempt{Namespace: namespace, RunID: "payload-keys-" + namespace, Attempt: 1}, token)
	if err != nil {
		return "", nil, err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = session.Close(cctx)
	}()
	keys, ok := session.(provider.DataKeySession)
	if !ok {
		return "", nil, &provider.Error{Class: provider.Invalid, Op: "data-key", Code: "NoDataKeys"}
	}
	plain, wrapped, err := keys.GenerateDataKey(ctx, k.Key)
	if err != nil {
		return "", nil, err
	}
	key, err := payloadcrypt.NewKey(plain)
	clear(plain)
	if err != nil {
		return "", nil, &provider.Error{Class: provider.Unavailable, Op: "data-key", Code: "IncompleteAnswer", Err: err}
	}
	id := "pk_" + typeid.New()
	if err := d.Store.WritePayloadKey(ctx, artifacts.PayloadKeyRecord{ID: id, Namespace: namespace, NamespaceID: namespaceID,
		Provider: k.Provider, Principal: k.Principal, Key: k.Key, Wrapped: wrapped, Algorithm: artifacts.PayloadKeyAlgorithm,
		CreatedAt: now, By: d.By}); err != nil {
		return "", nil, &provider.Error{Class: provider.Unavailable, Op: "store", Code: "StoreUnanswered", Err: err}
	}
	return id, key, nil
}

// OpenStored opens the stored data key id of namespace, for what reads a run
// key back from it. It opens one only as the namespace's own under the key it
// selects now. The one other opener is the rewrap's own, openForRewrap
// (payload_data_keys_rewrap.go), which keeps every check made here except
// that the record's key is the one selected now: it opens a record under the
// key the namespace left, as long as that key is still one
// payload_encryption.allowed_keys lists, to wrap it under the one it selects.
// Here: the record must name the namespace's live id and the
// provider, principal and key its policy names, and that key must still be
// one payload_encryption.allowed_keys lists. Any other record is refused
// before the provider is asked, so a record of a deleted namespace that was
// created again under its name, or one made under a key the namespace has
// since left, is never opened as this namespace's.
//
// The record carries no engine MAC: only an engine's credential reaches
// metadata/identity/ (docs/STORAGE.md), and the provider binds what it opens
// to the namespace's key (at KMS, to the namespace too, by its encryption
// context), so a record that passes these checks opens nothing the
// namespace's key user could not open itself. It is not paced: it is asked
// by an operator's action, which its caller bounds.
func (d *PayloadDataKeys) OpenStored(ctx context.Context, namespace, id string) (*payloadcrypt.Key, error) {
	policy, namespaceID, err := d.Policy(ctx, namespace)
	if err != nil {
		return nil, fmt.Errorf("%w: read namespace %q's payload key: %w", ErrPayloadKeyUnavailable, namespace, err)
	}
	if policy == nil {
		return nil, fmt.Errorf("%w: namespace %q selects no payload key, so none of its stored data keys is opened", ErrPayloadKeyRefused, namespace)
	}
	if d.Allowed != nil && !d.Allowed(*policy) {
		return nil, fmt.Errorf("%w: namespace %q's payload key is no longer one payload_encryption.allowed_keys lists", ErrPayloadKeyRefused, namespace)
	}
	r, found, err := d.Store.ReadPayloadKey(ctx, namespace, id)
	if err != nil {
		return nil, fmt.Errorf("%w: read data key %s of namespace %q: %w", ErrPayloadKeyUnavailable, id, namespace, err)
	}
	if !found {
		return nil, fmt.Errorf("%w: namespace %q has no stored data key %s", ErrPayloadKeyRefused, namespace, id)
	}
	if r.ID != id || r.Namespace != namespace {
		return nil, fmt.Errorf("%w: the record read for data key %s of namespace %q names another key", ErrPayloadKeyRefused, id, namespace)
	}
	if r.NamespaceID != namespaceID {
		return nil, fmt.Errorf("%w: data key %s was made for another namespace of the name %q (id %s, not %s)", ErrPayloadKeyRefused, id, namespace, r.NamespaceID, namespaceID)
	}
	if (artifacts.PayloadKey{Provider: r.Provider, Principal: r.Principal, Key: r.Key}) != *policy {
		return nil, fmt.Errorf("%w: data key %s of namespace %q was made under %s:%s %s, not the key the namespace selects now", ErrPayloadKeyRefused, id, namespace, r.Provider, r.Principal, r.Key)
	}
	p, ok := d.Provider(r.Provider)
	if !ok {
		return nil, fmt.Errorf("%w: data key %s: provider %q is not declared", ErrPayloadKeyRefused, id, r.Provider)
	}
	token := func(ctx context.Context) (string, time.Duration, error) {
		tok, err := d.Token(ctx, namespace, namespaceID, p.Audience())
		return tok, 10 * time.Minute, err
	}
	session, err := p.Login(ctx, r.Principal, provider.Attempt{Namespace: namespace, RunID: "payload-keys-" + namespace, Attempt: 1}, token)
	if err != nil {
		return nil, openFailed(id, err)
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = session.Close(cctx)
	}()
	keys, ok := session.(provider.DataKeySession)
	if !ok {
		return nil, fmt.Errorf("%w: data key %s: provider %q makes no data keys", ErrPayloadKeyRefused, id, r.Provider)
	}
	plain, err := keys.DecryptDataKey(ctx, r.Key, r.Wrapped)
	if err != nil {
		return nil, openFailed(id, err)
	}
	key, err := payloadcrypt.NewKey(plain)
	clear(plain)
	if err != nil {
		return nil, fmt.Errorf("%w: data key %s opened to no key: %w", ErrPayloadKeyRefused, id, err)
	}
	return key, nil
}

// openFailed is a provider's failure to open data key id: unavailable when
// it could not be asked, refused otherwise.
func openFailed(id string, err error) error {
	if provider.ClassOf(err) == provider.Unavailable {
		return fmt.Errorf("%w: open data key %s: %w", ErrPayloadKeyUnavailable, id, err)
	}
	return fmt.Errorf("%w: open data key %s: %w", ErrPayloadKeyRefused, id, err)
}

// failed records a failure of policy for nsID, and when to ask again. A
// provider that could not be asked (Unavailable) is NOT_ANSWERING; one that
// said no (Refused, NotFound) is REFUSED; a key the engine cannot use as
// named (Invalid: a provider not declared, a reference the provider does
// not take) is REFUSED too, and is the operator's to fix. Each waits a delay
// that doubles from 5 s to 60 s; a provider that refused three times in
// 30 s waits 5 min, and keeps waiting 5 min while it goes on refusing.
// Locked.
func (d *PayloadDataKeys) failed(n *namespaceDataKey, err error, now time.Time, policy artifacts.PayloadKey, nsID string) {
	n.failedFor, n.failedNS = policy, nsID
	n.wait = min(max(2*n.wait, payloadKeyFirstWait), payloadKeyMaxWait)
	n.next = now.Add(n.wait)
	state, sentinel := orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_REFUSED, ErrPayloadKeyRefused
	switch provider.ClassOf(err) {
	case provider.Unavailable:
		state, sentinel = orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_NOT_ANSWERING, ErrPayloadKeyUnavailable
	case provider.Refused, provider.NotFound:
		n.refusals = append(slices.DeleteFunc(n.refusals, func(at time.Time) bool { return now.Sub(at) > payloadKeyRefusalSpan }), now)
		if n.penalised || len(n.refusals) >= payloadKeyRefusals {
			n.penalised = true
			n.next = now.Add(payloadKeyRefusedWait)
		}
	}
	code := ""
	var pe *provider.Error
	if errors.As(err, &pe) {
		code = pe.Code
	}
	n.last = fmt.Errorf("%w: %w", sentinel, err)
	if n.state != state || n.code != code {
		n.state, n.code, n.since = state, code, now
	}
}

// State is namespace's key as this engine sees it now, for the output
// fields of its identity policy's payload_encryption; nil before this
// engine asked for one.
func (d *PayloadDataKeys) State(namespace string) *orkstackv1.PayloadEncryption {
	d.mu.Lock()
	n, ok := d.namespaces[namespace]
	d.mu.Unlock()
	if !ok {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	out := &orkstackv1.PayloadEncryption{State: n.state, StateCode: n.code}
	if !n.since.IsZero() {
		out.StateSince = timestamppb.New(n.since)
	}
	if n.key != nil {
		out.CurrentKeyId, out.CurrentKeySince = n.id, timestamppb.New(n.made)
	}
	return out
}
