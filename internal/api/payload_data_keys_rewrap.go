package api

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// payloadKeyStampTTL is how long an engine keeps the rotate-after stamp it
// read for a namespace before it reads it again: the bound within which a
// rotation reaches every engine. It is an engine's cache and decides no
// workflow command (docs/PAYLOAD_ENCRYPTION.md, "Rotating a data key").
const payloadKeyStampTTL = 10 * time.Second

// stampCache is one namespace's rotate-after stamp as this engine last read
// it. at only moves forward. A read the store did not answer leaves it as it
// was: the last stamp read stands, and with none read yet the namespace is
// unrotated. A stamp that was answered and is no stamp is bad: it serves no
// key, so a rotation it may hold is never skipped.
type stampCache struct {
	mu           sync.Mutex
	at           time.Time
	checked      time.Time
	tried        bool
	reading      bool
	bad          error
	warnedUnread bool
}

func (d *PayloadDataKeys) stampOf(namespace string) *stampCache {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stamps == nil {
		d.stamps = map[string]*stampCache{}
	}
	c, ok := d.stamps[namespace]
	if !ok {
		c = &stampCache{}
		d.stamps[namespace] = c
	}
	return c
}

func (d *PayloadDataKeys) log() *slog.Logger {
	if d.Log != nil {
		return d.Log
	}
	return slog.Default()
}

// payloadKeyStampReadCap caps one read of the stamp, so that a store that
// answers slowly delays a submit by no more.
const payloadKeyStampReadCap = 2 * time.Second

// rotateAfter is the namespace's rotate-after stamp: the cached one while it
// is younger than payloadKeyStampTTL, or after one read of the store, bounded
// by the caller's context and payloadKeyStampReadCap. A caller never waits on
// another's read: it takes the stamp held, and one that finds none ever read
// is told so in the log, once per namespace.
//
// A store that does not answer keeps the last stamp read (with none, the
// namespace is unrotated) and is logged; a read cut short by the caller's own
// context is no read, and the next ask tries again. A stamp that was answered
// and is not one (artifacts.ErrInvalidRecordKey) is an error,
// ErrPayloadKeyUnavailable, until it is mended: no key is served under a
// rotation that cannot be read. No metric is kept: the payload key state has
// none to join, and the log line names the namespace.
func (d *PayloadDataKeys) rotateAfter(ctx context.Context, namespace string) (time.Time, error) {
	c := d.stampOf(namespace)
	now := d.Now()
	c.mu.Lock()
	if c.reading || (c.tried && now.Sub(c.checked) < payloadKeyStampTTL) {
		at, bad := c.at, c.bad
		if c.reading && !c.tried && !c.warnedUnread {
			c.warnedUnread = true
			d.log().Warn("a namespace's payload key rotate-after stamp was never read yet; a caller takes it as unrotated while another reads it",
				"namespace", namespace)
		}
		c.mu.Unlock()
		return at, bad
	}
	c.reading = true
	c.mu.Unlock()

	rctx, cancel := context.WithTimeout(ctx, payloadKeyStampReadCap)
	at, _, err := d.Store.ReadPayloadKeyRotateAfter(rctx, namespace)
	cancel()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.reading = false
	switch {
	case err == nil:
		c.tried, c.checked, c.bad = true, now, nil
		if at.After(c.at) {
			c.at = at
		}
	case ctx.Err() != nil:
		// The caller left: that is not the store's answer.
		return c.at, c.bad
	case errors.Is(err, artifacts.ErrInvalidRecordKey):
		c.tried, c.checked = true, now
		c.bad = fmt.Errorf("%w: namespace %q's rotate-after stamp is not a stamp, so no data key is served until it is mended: %w", ErrPayloadKeyUnavailable, namespace, err)
		d.log().Error("a namespace's payload key rotate-after stamp is not a stamp; new runs of it are refused until it is mended", "namespace", namespace, "error", err)
	default:
		c.tried, c.checked = true, now
		d.log().Warn("a namespace's payload key rotate-after stamp could not be read; the last one read stands",
			"namespace", namespace, "have_last", !c.at.IsZero(), "error", err)
	}
	return c.at, c.bad
}

// noteStamp is a stamp this engine itself wrote, held at once.
func (d *PayloadDataKeys) noteStamp(namespace string, at time.Time) {
	c := d.stampOf(namespace)
	c.mu.Lock()
	defer c.mu.Unlock()
	if at.After(c.at) {
		c.at = at
	}
	c.tried, c.checked, c.bad = true, d.Now(), nil
}

// RotateNow stamps the namespace so that the data key every engine holds for
// it is dropped, and the next run admitted makes a new one. The stamp is
// recorded in the store (compare-and-swap, never earlier than the one there)
// and this engine honours it at once; every other engine reads it within
// payloadKeyStampTTL. Two rotations at one instant still move the stamp, so a
// second is never a no-op. It answers the stamp now recorded.
//
// A key is dropped when the stamp moved after the key was made, which is
// judged by the stamp this engine held when it made the key, never by
// comparing the key's creation time with another engine's clock.
func (d *PayloadDataKeys) RotateNow(ctx context.Context, namespace string) (time.Time, error) {
	at := d.Now().UTC().Truncate(time.Millisecond)
	there, found, err := d.Store.ReadPayloadKeyRotateAfter(ctx, namespace)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: read namespace %q's rotate-after stamp: %w", ErrPayloadKeyUnavailable, namespace, err)
	}
	if found && !at.After(there) {
		at = there.Add(time.Millisecond)
	}
	stored, err := d.Store.RotatePayloadKeyAfter(ctx, namespace, at)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: record namespace %q's rotate-after stamp: %w", ErrPayloadKeyUnavailable, namespace, err)
	}
	d.noteStamp(namespace, stored)
	return stored, nil
}

// RewrapResult is what a rewrap did.
type RewrapResult struct {
	// Rewrapped is how many data keys it wrapped under the selected key, and
	// Current how many were under it already.
	Rewrapped, Current int64
	// Remaining are the records still under another key, and why.
	Remaining []RewrapRemaining
}

// RewrapRemaining is one record a rewrap could not move.
type RewrapRemaining struct {
	ID, Reason, Detail string
}

// rewrapRefusal is why one record was not moved. It is not an error of the
// rewrap: the record is reported and the others go on.
type rewrapRefusal struct {
	Reason, Detail string
	// cause is what the engine saw, for its log; it is never answered.
	cause error
}

func (r *rewrapRefusal) Error() string { return r.Reason + ": " + r.Detail }

// providerRefusal is a provider's failure as a reason: UNAVAILABLE when it
// could not be asked, else the code in which it refused. Only a provider's
// own, sanitized words are quoted.
func providerRefusal(err error) *rewrapRefusal {
	var pe *provider.Error
	if !errors.As(err, &pe) {
		return &rewrapRefusal{Reason: "UNAVAILABLE", Detail: "the provider could not be asked", cause: err}
	}
	if pe.Class == provider.Unavailable {
		return &rewrapRefusal{Reason: "UNAVAILABLE", Detail: pe.Error(), cause: err}
	}
	reason := pe.Code
	if reason == "" {
		reason = "REFUSED"
	}
	return &rewrapRefusal{Reason: reason, Detail: pe.Error(), cause: err}
}

// rewrapOpened is a stored data key as the rewrap holds it: its record, the
// version it was read at, and its plaintext, which lives only until the wrap.
type rewrapOpened struct {
	rec     artifacts.PayloadKeyRecord
	version string
	target  artifacts.PayloadKey
	// current says the record is under the target already: nothing was opened.
	current bool
	plain   []byte
}

// keySession logs the namespace's own identity in as k's principal at k's
// provider and answers its data-key session and a close for it.
func (d *PayloadDataKeys) keySession(ctx context.Context, namespace, namespaceID string, k artifacts.PayloadKey) (provider.DataKeySession, func(), *rewrapRefusal) {
	p, ok := d.Provider(k.Provider)
	if !ok {
		return nil, nil, &rewrapRefusal{Reason: "ProviderNotDeclared", Detail: fmt.Sprintf("provider %q is not declared", k.Provider)}
	}
	token := func(ctx context.Context) (string, time.Duration, error) {
		tok, err := d.Token(ctx, namespace, namespaceID, p.Audience())
		return tok, 10 * time.Minute, err
	}
	session, err := p.Login(ctx, k.Principal, provider.Attempt{Namespace: namespace, RunID: "payload-keys-" + namespace, Attempt: 1}, token)
	if err != nil {
		return nil, nil, providerRefusal(err)
	}
	closeSession := func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := session.Close(cctx); err != nil {
			d.log().Warn("a payload key session did not close", "namespace", namespace, "provider", k.Provider, "error", err)
		}
	}
	keys, ok := session.(provider.DataKeySession)
	if !ok {
		closeSession()
		return nil, nil, &rewrapRefusal{Reason: "NoDataKeys", Detail: fmt.Sprintf("provider %q makes no data keys", k.Provider)}
	}
	return keys, closeSession, nil
}

// openForRewrap opens the stored data key id of namespace for a rewrap, and
// only for a rewrap (RewrapPayloadKeys, which needs payload.keys.manage). It
// keeps every check OpenStored makes except that the record's key is the one
// the namespace selects now, which a rewrap exists to change:
//
//   - the namespace selects a key now, and that target is still allowed;
//   - the record is the one asked for and its namespace id is the live
//     namespace's, so a record of a deleted namespace created again under
//     its name is never opened;
//   - a record already under the target is not opened: it is current;
//   - the record's own key must still be allowed (payload_encryption.allowed_keys),
//     else KeyNotAllowed, so a key an operator removed is never used to open;
//   - its provider is declared;
//   - it is opened as the namespace's own identity, as OpenStored does, so
//     the provider's own authorization decides whether the namespace may
//     use that key: OrkStack grants nothing its key user could not do.
//
// A failure of the namespace's own state (no target, a target not allowed, a
// policy that cannot be read) is returned as an ErrPayloadKey* error and ends
// the rewrap; one of a record is a *rewrapRefusal, reported on its own.
func (d *PayloadDataKeys) openForRewrap(ctx context.Context, namespace, id string) (*rewrapOpened, error) {
	target, namespaceID, err := d.Policy(ctx, namespace)
	if err != nil {
		return nil, fmt.Errorf("%w: read namespace %q's payload key: %w", ErrPayloadKeyUnavailable, namespace, err)
	}
	if target == nil {
		return nil, fmt.Errorf("%w: namespace %q selects no payload key, so there is none to wrap its data keys under", ErrPayloadKeyRefused, namespace)
	}
	if d.Allowed != nil && !d.Allowed(*target) {
		return nil, fmt.Errorf("%w: namespace %q's payload key is no longer one payload_encryption.allowed_keys lists", ErrPayloadKeyRefused, namespace)
	}
	r, version, found, err := d.Store.ReadPayloadKeyVersion(ctx, namespace, id)
	if errors.Is(err, artifacts.ErrInvalidRecordKey) {
		return nil, &rewrapRefusal{Reason: "RecordInvalid", Detail: fmt.Sprintf("the stored record of data key %s is not a data key of its own key", id), cause: err}
	}
	if err != nil {
		return nil, &rewrapRefusal{Reason: "UNAVAILABLE", Detail: "the record could not be read from the store", cause: err}
	}
	if !found {
		return nil, &rewrapRefusal{Reason: "RecordGone", Detail: fmt.Sprintf("namespace %q has no stored data key %s", namespace, id)}
	}
	if r.ID != id || r.Namespace != namespace || r.NamespaceID != namespaceID {
		return nil, &rewrapRefusal{Reason: "RecordMismatch", Detail: fmt.Sprintf("data key %s was made for another namespace of the name %q", id, namespace)}
	}
	old := artifacts.PayloadKey{Provider: r.Provider, Principal: r.Principal, Key: r.Key}
	if old == *target {
		return &rewrapOpened{rec: r, version: version, target: *target, current: true}, nil
	}
	if d.Allowed != nil && !d.Allowed(old) {
		return nil, &rewrapRefusal{Reason: "KeyNotAllowed", Detail: fmt.Sprintf(
			"data key %s is wrapped under %s:%s %s, which payload_encryption.allowed_keys no longer lists; allow it again to move the key", id, r.Provider, r.Principal, r.Key)}
	}
	session, closeSession, refusal := d.keySession(ctx, namespace, namespaceID, old)
	if refusal != nil {
		return nil, refusal
	}
	defer closeSession()
	plain, err := session.DecryptDataKey(ctx, r.Key, r.Wrapped)
	if err != nil {
		return nil, providerRefusal(err)
	}
	if len(plain) != provider.DataKeySize {
		clear(plain)
		return nil, &rewrapRefusal{Reason: "IncompleteAnswer", Detail: "the provider opened the data key to bytes of another size"}
	}
	return &rewrapOpened{rec: r, version: version, target: *target, plain: plain}, nil
}

// rewrapOne moves one record under the target: opened, wrapped under the
// target, rewritten by compare-and-swap. A rewrite that loses to another
// change opens the record again once, which then may be current. It returns
// whether it wrote, or the record's refusal; an error is the namespace's own.
func (d *PayloadDataKeys) rewrapOne(ctx context.Context, namespace, id string) (rewrote bool, err error) {
	for range 2 {
		o, err := d.openForRewrap(ctx, namespace, id)
		if err != nil {
			return false, err
		}
		if o.current {
			return false, nil
		}
		wrapped, refusal := d.wrapUnder(ctx, namespace, o)
		if refusal != nil {
			return false, refusal
		}
		next := o.rec
		next.Provider, next.Principal, next.Key, next.Wrapped = o.target.Provider, o.target.Principal, o.target.Key, wrapped
		next.RewrappedAt = d.Now()
		switch err := d.Store.RewritePayloadKey(ctx, next, o.version); {
		case err == nil:
			return true, nil
		case errors.Is(err, artifacts.ErrPayloadKeyChanged):
			continue
		case errors.Is(err, artifacts.ErrInvalidRecordKey):
			return false, &rewrapRefusal{Reason: "RecordMismatch", Detail: fmt.Sprintf("data key %s cannot be rewritten", id), cause: err}
		default:
			return false, &rewrapRefusal{Reason: "UNAVAILABLE", Detail: "the record could not be written to the store", cause: err}
		}
	}
	return false, &rewrapRefusal{Reason: "CAS_CONFLICT", Detail: "another change to the record won twice; repeat the rewrap"}
}

// wrapUnder wraps o's plaintext under its target, as the namespace's own
// identity at the target's provider, and zeroes the plaintext whatever the
// answer.
func (d *PayloadDataKeys) wrapUnder(ctx context.Context, namespace string, o *rewrapOpened) ([]byte, *rewrapRefusal) {
	defer clear(o.plain)
	session, closeSession, refusal := d.keySession(ctx, namespace, o.rec.NamespaceID, o.target)
	if refusal != nil {
		return nil, refusal
	}
	defer closeSession()
	wrapped, err := session.EncryptDataKey(ctx, o.target.Key, o.plain)
	if err != nil {
		return nil, providerRefusal(err)
	}
	if len(wrapped) == 0 {
		return nil, &rewrapRefusal{Reason: "IncompleteAnswer", Detail: "the provider wrapped the data key to nothing"}
	}
	// What the provider answered is opened again, in the same session, and
	// must be the key it was given: a wrap that is not would be counted as
	// moved, the old key removed, and the runs under the data key lost.
	back, err := session.DecryptDataKey(ctx, o.target.Key, wrapped)
	defer clear(back)
	if err != nil {
		return nil, providerRefusal(err)
	}
	if subtle.ConstantTimeCompare(back, o.plain) != 1 {
		return nil, &rewrapRefusal{Reason: "IncompleteAnswer", Detail: "the new wrap does not open to the data key; nothing was written"}
	}
	return wrapped, nil
}

// rewrapRecordBound bounds one record's rewrap: its opens, its wrap and its
// write.
const rewrapRecordBound = 60 * time.Second

// Rewrap wraps every stored data key of namespace under the key the
// namespace selects now, so the key it used before can leave
// payload_encryption.allowed_keys. A record that cannot move is reported with
// its reason and does not stop the others. It is safe to repeat: a record
// already under the target is counted, not touched. An error is the
// namespace's own (no target, a target not allowed, the policy or the list
// not readable); the records moved before it stay moved.
func (d *PayloadDataKeys) Rewrap(ctx context.Context, namespace string) (RewrapResult, error) {
	var res RewrapResult
	target, _, err := d.Policy(ctx, namespace)
	switch {
	case err != nil:
		return res, fmt.Errorf("%w: read namespace %q's payload key: %w", ErrPayloadKeyUnavailable, namespace, err)
	case target == nil:
		return res, fmt.Errorf("%w: namespace %q selects no payload key, so there is none to wrap its data keys under", ErrPayloadKeyRefused, namespace)
	case d.Allowed != nil && !d.Allowed(*target):
		return res, fmt.Errorf("%w: namespace %q's payload key is no longer one payload_encryption.allowed_keys lists", ErrPayloadKeyRefused, namespace)
	}
	records, err := d.Store.ListPayloadKeys(ctx, namespace)
	if err != nil {
		return res, fmt.Errorf("%w: list namespace %q's data keys: %w", ErrPayloadKeyUnavailable, namespace, err)
	}
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return res, fmt.Errorf("%w: %w", ErrPayloadKeyUnavailable, err)
		}
		rctx, cancel := context.WithTimeout(ctx, rewrapRecordBound)
		rewrote, err := d.rewrapOne(rctx, namespace, rec.ID)
		cancel()
		var refusal *rewrapRefusal
		switch {
		case errors.As(err, &refusal):
			if refusal.cause != nil {
				d.log().Warn("a payload data key was not re-wrapped", "namespace", namespace, "id", rec.ID, "reason", refusal.Reason, "error", refusal.cause)
			}
			res.Remaining = append(res.Remaining, RewrapRemaining{ID: rec.ID, Reason: refusal.Reason, Detail: refusal.Detail})
		case err != nil:
			return res, err
		case rewrote:
			res.Rewrapped++
		default:
			res.Current++
		}
	}
	return res, nil
}
