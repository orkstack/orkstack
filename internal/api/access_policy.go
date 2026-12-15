package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The access document's cache bounds (docs/ACCESS.md, "One rule for every
// cache"): fresh for the refresh interval, served stale for the stale limit
// when the store cannot be read, then closed.
const (
	DefaultPolicyRefresh    = 10 * time.Second
	DefaultPolicyStaleLimit = 5 * time.Minute
	// policyRetryFloor keeps a store that does not answer from being asked
	// by every request: a failed read is not tried again inline sooner.
	policyRetryFloor = time.Second
	// DefaultPolicyReadTimeout bounds one read of the document: a store that
	// accepts a read and never answers is a store that did not answer.
	DefaultPolicyReadTimeout = 5 * time.Second
	// maxChainWalk bounds how far back a replica follows revisions to find
	// the one it last saw before calling a head "written around the API".
	maxChainWalk = 32
)

// ErrPolicyUnavailable is a replica whose copy of the access document is
// past its stale limit: every request but configuration's principals is
// refused, unavailable.
var ErrPolicyUnavailable = errors.New("the access document could not be read within its stale limit")

// PolicyCache holds one replica's compiled access document. It is a
// disposable in-memory cache of an immutable revision (AGENTS.md §13): it
// answers no run read, and every decision is made against one revision,
// which the audit record names.
type PolicyCache struct {
	store      *artifacts.AccessStore
	configured []authz.Binding
	refresh    time.Duration
	staleLimit time.Duration
	readTime   time.Duration
	now        func() time.Time
	logger     *slog.Logger

	// refreshMu serialises reads of the store; mu guards the state below.
	refreshMu sync.Mutex
	mu        sync.Mutex
	policy    *authz.Policy // the last good copy, as compiled
	// restricted is what decides while degraded is set: configuration's
	// bindings alone plus degraded's restrictions, and none of the last good
	// copy. It is derived from those two alone, under mu, and is nil when
	// degraded is nil.
	restricted *authz.Policy
	etag       string
	sha        string
	readAt     time.Time // when the last good read was sent
	failedAt   time.Time
	lastErr    error
	// aroundPending is a head written around the API (or gone) that no
	// admin has acknowledged; aroundRevision and aroundSHA name it (both
	// empty for a head gone). acknowledged is the highest revision an
	// acknowledgement record names, as last listed.
	aroundPending  bool
	aroundRevision int64
	aroundSHA      string
	acknowledged   int64
	// ackStale is a listing of the records that failed: the next read
	// lists them again, whether or not the head moved.
	ackStale     bool
	onRead       func(outcome string)
	onUnexpected func()
	// onUncompilable is OnUncompilable; degraded is set while the head does
	// not compile or decode, and says what a fallback policy must still
	// refuse.
	onUncompilable func(reason, document string)
	degraded       *policyDegraded
	// decideHook is a test's hook between Decide's read and its snapshot.
	decideHook func()
	subs       map[chan struct{}]struct{}
}

// PolicyCacheOptions configures a cache. Zero durations take the defaults;
// a negative StaleLimit closes at once.
type PolicyCacheOptions struct {
	Configured []authz.Binding
	Refresh    time.Duration
	StaleLimit time.Duration
	// OnRead is told each read's outcome (unchanged, changed, failed), and
	// OnUnexpected each head found written around the API or gone.
	OnRead       func(outcome string)
	OnUnexpected func()
	// OnUncompilable is told each read of a head that does not compile or
	// decode, or that no read ever found: the reason (does_not_compile,
	// unreadable, unread) and the document's location.
	OnUncompilable func(reason, document string)
	// ReadTimeout bounds one read of the store; zero takes
	// DefaultPolicyReadTimeout.
	ReadTimeout time.Duration
	Now         func() time.Time
	Logger      *slog.Logger
}

// NewPolicyCache builds a cache over store. Nothing is read until the first
// decision or the first Run tick.
func NewPolicyCache(store *artifacts.AccessStore, opts PolicyCacheOptions) *PolicyCache {
	c := &PolicyCache{store: store, configured: opts.Configured, refresh: opts.Refresh, staleLimit: opts.StaleLimit,
		readTime: opts.ReadTimeout, now: opts.Now, logger: opts.Logger, subs: map[chan struct{}]struct{}{},
		onRead: opts.OnRead, onUnexpected: opts.OnUnexpected, onUncompilable: opts.OnUncompilable}
	if c.readTime <= 0 {
		c.readTime = DefaultPolicyReadTimeout
	}
	if c.refresh <= 0 {
		c.refresh = DefaultPolicyRefresh
	}
	if c.staleLimit == 0 {
		c.staleLimit = DefaultPolicyStaleLimit
	}
	if c.staleLimit < 0 {
		c.staleLimit = 0
	}
	if c.now == nil {
		c.now = time.Now
	}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	return c
}

// policyDegraded is what a head this release cannot use still says: the
// ids its `disabled` list holds, read without compiling the rest, or, when
// the head does not decode at all, that nothing can be said (closed).
type policyDegraded struct {
	disabled []string
	closed   bool
	reason   string
}

// The reasons a head is not used (the `reason` of ork.auth.document.uncompilable).
const (
	DocumentDoesNotCompile = "does_not_compile"
	DocumentUnreadable     = "unreadable"
	// DocumentUnread: no head was ever read and the store could not be, so
	// nothing is known of the document.
	DocumentUnread = "unread"
)

// PolicyState is what the Access page's banners and the age metric read.
type PolicyState struct {
	Revision         int64
	ReadAt           time.Time
	Age              time.Duration
	Stale            bool // past its refresh bound, served because the store did not answer
	Unavailable      bool // past its stale limit
	WrittenAroundAPI bool
	// AcknowledgedRevision is the highest revision an acknowledgement
	// record names (AccessStatus.acknowledged_revision).
	AcknowledgedRevision int64
}

// State reports the cache's state now, without reading the store.
func (c *PolicyCache) State() PolicyState {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	s := PolicyState{ReadAt: c.readAt, WrittenAroundAPI: c.aroundPending, AcknowledgedRevision: c.acknowledged}
	if c.policy != nil {
		s.Revision = c.policy.Revision
		s.Age = now.Sub(c.readAt)
		s.Stale = s.Age >= c.refresh
		s.Unavailable = s.Age >= c.refresh+c.staleLimit
	} else {
		s.Unavailable = true
	}
	return s
}

// Policy answers the policy a decision is made against: the cached copy
// while fresh; else it revalidates with one conditional read; a copy past
// its refresh bound whose store does not answer is served until the stale
// limit, then ErrPolicyUnavailable. A decision never waits behind a read
// another caller has in flight: it is answered from the copy.
func (c *PolicyCache) Policy(ctx context.Context) (*authz.Policy, error) {
	if p, ok := c.fresh(); ok {
		return p, nil
	}
	if !c.refreshMu.TryLock() {
		c.mu.Lock()
		first := c.policy == nil
		c.mu.Unlock()
		if !first {
			return c.servable()
		}
		// The first read is in flight: wait for it, bounded by its timeout.
		c.refreshMu.Lock()
	}
	if p, ok := c.fresh(); ok {
		c.refreshMu.Unlock()
		return p, nil
	}
	c.mu.Lock()
	recentFailure := !c.failedAt.IsZero() && c.now().Sub(c.failedAt) < policyRetryFloor
	c.mu.Unlock()
	if !recentFailure {
		c.revalidate(ctx)
	}
	c.refreshMu.Unlock()
	return c.servable()
}

// PolicyReadAfter answers a policy from a read sent at or after t, or an
// error: a refusal that must rest on a document read now asks for one.
func (c *PolicyCache) PolicyReadAfter(ctx context.Context, t time.Time) (*authz.Policy, error) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	c.mu.Lock()
	have := c.policy != nil && !c.readAt.Before(t)
	c.mu.Unlock()
	c.mu.Lock()
	recentFailure := !c.failedAt.IsZero() && c.now().Sub(c.failedAt) < policyRetryFloor
	c.mu.Unlock()
	if !have && !recentFailure {
		c.revalidate(ctx)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.policy == nil || c.readAt.Before(t) {
		if c.lastErr != nil {
			return nil, fmt.Errorf("%w: %w", ErrPolicyUnavailable, c.lastErr)
		}
		return nil, ErrPolicyUnavailable
	}
	return c.view(), nil
}

// PolicyAt is Policy, or with after set PolicyReadAfter, answered with the
// instant the read its copy rests on was sent, both taken under one lock:
// a newer read adopted meanwhile is answered with its own time, never an
// older copy with a newer read's.
func (c *PolicyCache) PolicyAt(ctx context.Context, after time.Time) (*authz.Policy, time.Time, error) {
	var err error
	if after.IsZero() {
		_, err = c.Policy(ctx)
	} else {
		_, err = c.PolicyReadAfter(ctx, after)
	}
	if err != nil {
		return nil, time.Time{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.policy == nil || c.readAt.Before(after) {
		return nil, time.Time{}, ErrPolicyUnavailable
	}
	return c.view(), c.readAt, nil
}

// Last is the last copy this replica compiled, however old; nil before the
// first read.
func (c *PolicyCache) Last() *authz.Policy {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.view()
}

// Decide is the policy a decision is made against, and whether it is the
// fallback (past the stale limit, or no copy was ever read). Once no copy
// may be served, the answer is taken from the cache in one critical
// section, so it is never a mix of one state's copy and another's
// restrictions.
func (c *PolicyCache) Decide(ctx context.Context) (*authz.Policy, bool) {
	_, err := c.Policy(ctx)
	if c.decideHook != nil {
		c.decideHook()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.restricted != nil {
		return c.restricted, true
	}
	if err == nil && c.policy != nil {
		// The copy now, not p: a head adopted since Policy() read may have
		// lifted the restrictions p carried.
		return c.policy, false
	}
	if c.policy != nil {
		return c.policy.ConfigurationOnly(), true
	}
	return c.fallbackLocked(), true
}

func (c *PolicyCache) fallbackLocked() *authz.Policy {
	// Compiling no document cannot fail: configuration was validated at boot.
	p, _ := authz.Compile(nil, c.configured, c.now())
	if d := c.degraded; d != nil {
		p = p.Restricted(d.disabled, d.closed)
	}
	return p
}

func (c *PolicyCache) fresh() (*authz.Policy, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.policy != nil && c.now().Sub(c.readAt) < c.refresh {
		return c.view(), true
	}
	return nil, false
}

func (c *PolicyCache) servable() (*authz.Policy, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.policy != nil && c.now().Sub(c.readAt) < c.refresh+c.staleLimit {
		return c.view(), nil
	}
	if c.lastErr != nil {
		return nil, fmt.Errorf("%w: %w", ErrPolicyUnavailable, c.lastErr)
	}
	return nil, ErrPolicyUnavailable
}

// Refresh revalidates now, whatever the copy's age: Run's tick and a test.
func (c *PolicyCache) Refresh(ctx context.Context) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	c.revalidate(ctx)
}

// Run revalidates every refresh interval until ctx ends, so an open stream
// is checked again at each change and the age metric stays true.
func (c *PolicyCache) Run(ctx context.Context) {
	t := time.NewTicker(c.refresh)
	defer t.Stop()
	c.Refresh(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.Refresh(ctx)
		}
	}
}

// revalidate is one conditional read and, on a change, one compile. The
// caller holds refreshMu.
func (c *PolicyCache) revalidate(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.readTime)
	defer cancel()
	sent := c.now()
	c.mu.Lock()
	etag := c.etag
	if c.policy == nil || c.degraded != nil {
		// While the head is unusable it is read in full each time, so the
		// restrictions come off the moment a usable head is stored.
		etag = ""
	}
	c.mu.Unlock()
	head, changed, err := c.store.Revalidate(ctx, etag)
	if errors.Is(err, artifacts.ErrNotFound) {
		// A deployment that never wrote a document: only configuration grants.
		// A head this replica saw that is now gone was removed around the API.
		c.mu.Lock()
		seen := c.sha != ""
		c.mu.Unlock()
		if seen {
			c.logger.Error("the access document this replica read is gone: it was removed around the API; only configuration grants now",
				"store", c.store.Location())
		}
		c.read("changed")
		// Compiling no document cannot fail: configuration was validated at boot.
		p, _ := authz.Compile(nil, c.configured, sent)
		c.adopt(p, "", "", sent, seen)
		c.checkAcknowledged(ctx, true)
		return
	}
	if errors.Is(err, artifacts.ErrAccessUnreadable) {
		c.read("failed")
		c.degrade(&policyDegraded{closed: true, reason: DocumentUnreadable}, DocumentUnreadable, 0, err)
		c.fail(err)
		return
	}
	if err != nil {
		c.read("failed")
		c.mu.Lock()
		neverRead := c.policy == nil && (c.degraded == nil || c.degraded.reason == DocumentUnread)
		c.mu.Unlock()
		if neverRead {
			// No head was ever read: nothing says who is disabled, so only
			// configuration's admins are served until one is.
			c.degrade(&policyDegraded{closed: true, reason: DocumentUnread}, DocumentUnread, 0, err)
		}
		c.fail(err)
		return
	}
	if changed {
		c.read("changed")
	} else {
		c.read("unchanged")
	}
	if !changed {
		c.mu.Lock()
		c.readAt, c.failedAt, c.lastErr = sent, time.Time{}, nil
		c.mu.Unlock()
		c.checkAcknowledged(ctx, false)
		return
	}
	p, err := authz.Compile(head.Document, c.configured, sent)
	if err != nil {
		// The disabled list is ids, not role or scope names: it is read
		// whatever else about the document does not compile.
		c.degrade(&policyDegraded{disabled: slices.Clone(head.Document.GetDisabled()), reason: DocumentDoesNotCompile}, DocumentDoesNotCompile, head.Meta.Revision, err)
		c.fail(err)
		return
	}
	around := c.writtenAround(ctx, head)
	c.adopt(p, head.ETag, head.Meta.SHA256, sent, around)
	c.checkAcknowledged(ctx, true)
}

// checkAcknowledged reads the acknowledgement records: their highest
// revision when the head changed, the last listing failed or a banner is
// up, and, while a
// banner is up, whether the head it was raised for, or the head the
// deployment has now, has one. A record decides the banner only, never
// access, and a store that does not answer clears nothing. The caller holds
// refreshMu.
func (c *PolicyCache) checkAcknowledged(ctx context.Context, changed bool) {
	c.mu.Lock()
	pending, aroundRev, aroundSHA := c.aroundPending, c.aroundRevision, c.aroundSHA
	var headRev int64
	if c.policy != nil {
		headRev = c.policy.Revision
	}
	headSHA := c.sha
	if c.etag == "" {
		headSHA = "" // no head: the document is gone
	}
	// While a banner is up the records are listed at every read, so the
	// highest reported follows another replica's acknowledgement.
	list := changed || c.ackStale || pending
	c.mu.Unlock()
	if !list {
		return
	}
	highest := int64(-1)
	listFailed := false
	if acks, truncated, err := c.store.ListAcknowledged(ctx); err != nil {
		listFailed = true
		c.logger.Warn("access acknowledgements could not be listed; looked at again at the next read", "store", c.store.Location(), "error", err)
	} else {
		highest = 0
		for _, a := range acks {
			highest = max(highest, a.Revision)
		}
		if truncated {
			c.logger.Warn("more access acknowledgements than one listing reads: the highest reported may be lower than the store's",
				"store", c.store.Location(), "listed", len(acks))
		}
	}
	cleared := false
	if pending {
		for i, want := range []struct {
			rev int64
			sha string
		}{{aroundRev, aroundSHA}, {headRev, headSHA}} {
			rev, sha := want.rev, want.sha
			if rev < aroundRev || sha == "" || (i == 1 && rev == aroundRev && sha == aroundSHA) {
				continue // nothing to look for, or the same record looked for already
			}
			ok, err := c.store.IsAcknowledged(ctx, rev, sha)
			if err != nil {
				c.logger.Warn("whether the access document's revision was acknowledged could not be read; looked at again at the next read",
					"store", c.store.Location(), "revision", rev, "error", err)
				continue
			}
			if ok {
				cleared = true
				break
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if highest >= 0 {
		c.acknowledged = max(c.acknowledged, highest)
	}
	c.ackStale = listFailed
	// A banner raised for another head while this replica looked is left.
	if cleared && c.aroundPending && c.aroundRevision == aroundRev && c.aroundSHA == aroundSHA {
		c.aroundPending = false
	}
}

// writtenAround reports a head that has no revision, or whose chain does
// not lead back to the head this replica last saw.
func (c *PolicyCache) writtenAround(ctx context.Context, head *artifacts.AccessHead) bool {
	ok, err := c.store.HasRevision(ctx, head.Meta)
	if err != nil {
		return false // unknown, not alarmed: the next change looks again
	}
	if !ok {
		c.logger.Error("access document has no revision: it was written around the API",
			"store", c.store.Location(), "revision", head.Meta.Revision, "sha256", head.Meta.SHA256)
		return true
	}
	c.mu.Lock()
	last := c.sha
	c.mu.Unlock()
	if last == "" {
		return false
	}
	meta := head.Meta
	for i := 0; i < maxChainWalk && meta.PreviousSHA256 != ""; i++ {
		if meta.PreviousSHA256 == last {
			return false
		}
		prev, err := c.store.GetRevision(ctx, meta.Revision-1, meta.PreviousSHA256)
		if errors.Is(err, artifacts.ErrNotFound) {
			break // the chain ends here: the head does not lead back
		}
		if err != nil {
			c.logger.Warn("access document's chain could not be followed now; looked at again at the next change",
				"store", c.store.Location(), "error", err)
			return false // unknown, not alarmed
		}
		meta = prev.Meta
	}
	c.logger.Error("access document's chain does not lead back to the revision this replica saw: it was written around the API",
		"store", c.store.Location(), "revision", head.Meta.Revision, "seen_sha256", last)
	return true
}

// degrade records a head this release cannot use (or that no read has ever
// found), derives the policy that decides from then on (configuration alone
// plus the head's disabled ids, never the last good copy), tells open
// streams, logs the refusal and counts it. The caller holds refreshMu.
func (c *PolicyCache) degrade(d *policyDegraded, reason string, revision int64, err error) {
	c.mu.Lock()
	changed := c.degraded == nil || c.degraded.closed != d.closed || !sameIDs(c.degraded.disabled, d.disabled)
	c.degraded = d
	// Configuration compiles alone: it was validated at boot.
	base, _ := authz.Compile(nil, c.configured, c.now())
	c.restricted = base.Restricted(d.disabled, d.closed).ConfigurationOnly()
	subs := make([]chan struct{}, 0, len(c.subs))
	for ch := range c.subs {
		subs = append(subs, ch)
	}
	c.mu.Unlock()
	if changed {
		// Open streams are decided again: a principal this head disables
		// must not keep a stream the last copy admitted.
		notify(subs)
	}
	msg := "access document does not compile: principals it disables stay disabled, and configuration's bindings alone otherwise apply"
	if reason == DocumentUnread {
		msg = "access document has never been read and the store does not answer: every principal but configuration's admins is refused until it is"
	} else if d.closed {
		msg = "access document cannot be read: every principal but configuration's admins is refused until it is fixed"
	}
	c.logger.Error(msg, "reason", reason, "document", c.store.Location(), "revision", revision,
		"disabled_honored", len(d.disabled), "error", err)
	if c.onUncompilable != nil {
		c.onUncompilable(reason, c.store.Location())
	}
}

func sameIDs(a, b []string) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// view is the copy a decision is made against: the last good one, or, while
// the head cannot be used, configuration with its restrictions. The caller
// holds mu.
func (c *PolicyCache) view() *authz.Policy {
	if c.restricted != nil {
		return c.restricted
	}
	return c.policy
}

func (c *PolicyCache) adopt(p *authz.Policy, etag, sha string, sent time.Time, around bool) {
	c.mu.Lock()
	changed := c.policy == nil || c.etag != etag || c.policy.Revision != p.Revision || c.degraded != nil
	// A usable head lifts the restrictions in the same section that
	// replaces the copy: a reader sees one or the other, never neither.
	c.policy, c.etag, c.readAt, c.failedAt, c.lastErr = p, etag, sent, time.Time{}, nil
	c.degraded, c.restricted = nil, nil
	if sha != "" {
		c.sha = sha
	}
	if around {
		c.aroundPending, c.aroundRevision, c.aroundSHA = true, p.Revision, sha
	}
	subs := make([]chan struct{}, 0, len(c.subs))
	for ch := range c.subs {
		subs = append(subs, ch)
	}
	c.mu.Unlock()
	if around && c.onUnexpected != nil {
		c.onUnexpected()
	}
	if changed {
		notify(subs)
	}
}

func (c *PolicyCache) fail(err error) {
	c.mu.Lock()
	c.failedAt, c.lastErr = c.now(), err
	expired := c.policy != nil && c.now().Sub(c.readAt) >= c.refresh+c.staleLimit
	subs := make([]chan struct{}, 0, len(c.subs))
	for ch := range c.subs {
		subs = append(subs, ch)
	}
	c.mu.Unlock()
	c.logger.Warn("access document could not be read", "store", c.store.Location(), "error", err)
	if expired {
		notify(subs)
	}
}

// read reports one read's outcome.
func (c *PolicyCache) read(outcome string) {
	if c.onRead != nil {
		c.onRead(outcome)
	}
}

// Wrote adopts a head this replica has just written: a write through a
// replica is seen by it at once (authn-authz.md §6.2). It waits out a read
// in flight, so an older head that read found is never adopted after this
// one. A head that does not compile is left to the next read.
func (c *PolicyCache) Wrote(head *artifacts.AccessHead) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	p, err := authz.Compile(head.Document, c.configured, c.now())
	if err != nil {
		// It was validated before it was written: a head this replica wrote
		// that does not compile is an anomaly, left to the next read.
		c.logger.Error("the access document this replica just wrote does not compile", "revision", head.Meta.Revision, "error", err)
		return
	}
	c.mu.Lock()
	newer := c.policy != nil && c.policy.Revision >= p.Revision
	c.mu.Unlock()
	if newer {
		// A read already adopted this revision or a later one (another
		// replica's write since): going back to this one would undo it.
		return
	}
	c.adopt(p, head.ETag, head.Meta.SHA256, c.now(), false)
}

// Acknowledge is this replica's own acknowledgement, recorded: it clears
// the written-around banner at once when revision and sha name the head it
// was raised for, or the head this replica has now at or after it.
func (c *PolicyCache) Acknowledge(revision int64, sha string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.acknowledged = max(c.acknowledged, revision)
	if !c.aroundPending {
		return
	}
	found := revision == c.aroundRevision && sha == c.aroundSHA
	current := c.policy != nil && c.etag != "" && revision == c.policy.Revision && sha == c.sha && revision >= c.aroundRevision
	if found || current {
		c.aroundPending = false
	}
}

// Subscribe returns a channel told of every change of revision and of the
// copy passing its stale limit, and a function that stops it. A send never
// blocks: a subscriber that has not read the last notice gets no second.
func (c *PolicyCache) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	c.mu.Lock()
	c.subs[ch] = struct{}{}
	c.mu.Unlock()
	return ch, func() {
		c.mu.Lock()
		delete(c.subs, ch)
		c.mu.Unlock()
	}
}

func notify(subs []chan struct{}) {
	for _, ch := range subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// ErrAccessClosed is a principal refused only because no usable document
// could be read (DisabledID): the check is unavailable for it, it is not
// disabled, so a sign-in is paused and not ended.
var ErrAccessClosed = errors.New("the access document cannot be read")

// DisabledID reports whether id is disabled, decided from one snapshot of
// the cache: while the head cannot be used the restricted policy decides, so
// a configured admin is answered even where no copy may be served; a
// principal the head disables is disabled; and, when nothing can be said of
// anyone else, ErrAccessClosed. Otherwise the copy decides, or the error
// that no copy could be served.
func (c *PolicyCache) DisabledID(ctx context.Context, id string) (bool, error) {
	_, perr := c.Policy(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if r := c.restricted; r != nil {
		if r.FailClosed() {
			if r.Disabled(id) {
				return false, ErrAccessClosed
			}
			return false, nil
		}
		return r.Disabled(id), nil
	}
	if perr != nil || c.policy == nil {
		if perr == nil {
			perr = ErrPolicyUnavailable
		}
		return false, perr
	}
	return c.policy.Disabled(id), nil
}
