package identity

import (
	"strconv"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// The mint's bounds (workload-identity §3, "Bounds on the mint itself"):
// each calling principal a bucket of 64 refilled 8 a second, and each
// attempt 4 granted mints a minute. A mint that is refused or answered
// unavailable spends neither.
const (
	principalBurst  = 64
	principalRate   = 8
	attemptBudget   = 4
	attemptWindow   = time.Minute
	maxLimiterKeys  = 65536
	limiterIdleDrop = 10 * time.Minute

	// The commit's bounds (workload-identity §3.4): an Orker commits as
	// fast as its tasks finish, so each principal's bucket is 512 refilled
	// 128 a second; each attempt is granted 4 calls a minute, as a mint.
	commitPrincipalBurst = 512
	commitPrincipalRate  = 128

	// The ceiling ahead of every read for an instance (workload-identity
	// §3, "A ceiling ahead of every read, for an instance"): each calling
	// Orker's instance mints, granted or not, 64 refilled 4 a second, and
	// under it each instance's, 8 refilled one a second, in a bounded map.
	instanceOrkerBurst = 64
	instanceOrkerRate  = 4
	instanceBurst      = 8
	instanceRate       = 1
	maxInstanceKeys    = 16384
)

// MintLimits holds the buckets in this replica's memory: nothing of it is
// stored or shared. Both maps are bounded; an idle bucket is dropped first,
// and one dropped gives its caller nothing a fresh bucket would not.
type MintLimits struct {
	mu         sync.Mutex
	principals map[string]*limiterEntry
	attempts   map[string]*limiterEntry
	// An instance's ceiling: its caller's Orker's bucket, and its own.
	instanceOrkers map[string]*limiterEntry
	instances      map[string]*limiterEntry
	now            func() time.Time
	// The principal bucket's refill and size.
	principalRate  rate.Limit
	principalBurst int
}

type limiterEntry struct {
	l    *rate.Limiter
	seen time.Time
}

// NewMintLimits builds the mint's buckets on clock now (nil is time.Now).
func NewMintLimits(now func() time.Time) *MintLimits {
	if now == nil {
		now = time.Now
	}
	return &MintLimits{principals: map[string]*limiterEntry{}, attempts: map[string]*limiterEntry{},
		instanceOrkers: map[string]*limiterEntry{}, instances: map[string]*limiterEntry{}, now: now,
		principalRate: rate.Limit(principalRate), principalBurst: principalBurst}
}

// NewCommitLimits builds CommitResult's buckets on clock now (nil is
// time.Now): the mint's attempt budget and a wider principal bucket.
func NewCommitLimits(now func() time.Time) *MintLimits {
	l := NewMintLimits(now)
	l.principalRate, l.principalBurst = rate.Limit(commitPrincipalRate), commitPrincipalBurst
	return l
}

// NewResolveLimits builds the await doors' buckets on clock now (nil is
// time.Now): a caller's requests that make no record, ten a minute, as its
// audited denials are.
func NewResolveLimits(now func() time.Time) *MintLimits {
	l := NewMintLimits(now)
	l.principalRate, l.principalBurst = rate.Every(time.Minute/10), 10
	return l
}

// NewReadLimits builds the buckets of those who list recorded results on clock
// now (nil is time.Now): a caller's calls, one a second.
func NewReadLimits(now func() time.Time) *MintLimits {
	l := NewMintLimits(now)
	l.principalRate, l.principalBurst = 1, 4
	return l
}

// Spend is a reservation of a mint's tokens: Refund it when the mint is
// refused or unavailable, so only a granted mint spends.
type Spend struct {
	reservations []*rate.Reservation
	at           time.Time
}

// Refund gives the reservation back.
func (s *Spend) Refund() {
	for _, r := range s.reservations {
		r.CancelAt(s.at)
	}
}

// TakePrincipal reserves one of principal's tokens; false is
// resource_exhausted, and nothing is spent.
func (m *MintLimits) TakePrincipal(principal string) (*Spend, bool) {
	return m.take(m.principals, principal, m.principalRate, m.principalBurst)
}

// TakeAttempt reserves one of the attempt's granted mints; false is
// resource_exhausted, and nothing is spent.
func (m *MintLimits) TakeAttempt(attempt string) (*Spend, bool) {
	return m.take(m.attempts, attempt, rate.Every(attemptWindow/attemptBudget), attemptBudget)
}

// TakeInstance spends one of an instance's mints from its ceiling, which
// every mint of an instance spends, granted, refused or unavailable alike,
// before anything is read: false is resource_exhausted. It is keyed by the
// principal that called and the Orker its credential names, and under that
// by the instance's index and epoch; a credential that names no Orker
// (orkerID "") is keyed by its principal alone, whatever it presents, and
// has no instance bucket.
func (m *MintLimits) TakeInstance(principal, orkerID string, index int32, epoch int64) bool {
	orker := principal + "\x00" + orkerID
	if orkerID == "" {
		_, ok := m.take(m.instanceOrkers, orker, rate.Limit(instanceOrkerRate), instanceOrkerBurst)
		return ok
	}
	// The Orker's token stays spent whatever the instance's own bucket
	// answers: the Orker's bucket bounds everything its credential sends.
	if _, ok := m.take(m.instanceOrkers, orker, rate.Limit(instanceOrkerRate), instanceOrkerBurst); !ok {
		return false
	}
	_, ok := m.takeWithin(m.instances, orker+"\x00"+strconv.FormatInt(int64(index), 10)+"/"+strconv.FormatInt(epoch, 10),
		rate.Limit(instanceRate), instanceBurst, maxInstanceKeys)
	return ok
}

func (m *MintLimits) take(set map[string]*limiterEntry, key string, limit rate.Limit, burst int) (*Spend, bool) {
	return m.takeWithin(set, key, limit, burst, maxLimiterKeys)
}

func (m *MintLimits) takeWithin(set map[string]*limiterEntry, key string, limit rate.Limit, burst, bound int) (*Spend, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	e, ok := set[key]
	if !ok {
		if len(set) >= bound {
			m.drop(set, now, bound)
		}
		e = &limiterEntry{l: rate.NewLimiter(limit, burst)}
		set[key] = e
	}
	e.seen = now
	r := e.l.ReserveN(now, 1)
	if !r.OK() || r.DelayFrom(now) > 0 {
		r.CancelAt(now)
		return nil, false
	}
	return &Spend{reservations: []*rate.Reservation{r}, at: now}, true
}

// drop removes the buckets idle longest, and at least one, so the map
// never grows past its bound.
func (m *MintLimits) drop(set map[string]*limiterEntry, now time.Time, bound int) {
	var oldestKey string
	var oldest time.Time
	for k, e := range set {
		if now.Sub(e.seen) > limiterIdleDrop {
			delete(set, k)
			continue
		}
		if oldestKey == "" || e.seen.Before(oldest) {
			oldestKey, oldest = k, e.seen
		}
	}
	if len(set) >= bound && oldestKey != "" {
		delete(set, oldestKey)
	}
}
