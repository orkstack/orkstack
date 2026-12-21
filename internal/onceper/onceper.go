// Package onceper is a bounded, process-local "once per key per interval"
// throttle. The reader's snapshot-loss warning, the snapshot writer's
// base-check warning and the API's await-refusal logs use it: each key is
// allowed once per ttl, at most maxEntries keys are remembered, and a nil
// Limiter allows everything.
package onceper

import (
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
)

// Limiter allows a key once per interval. It is safe for concurrent use.
type Limiter struct {
	mu  sync.Mutex
	lru *expirable.LRU[string, struct{}]
}

// New returns a limiter that remembers at most maxEntries keys, each for ttl.
// A non-positive maxEntries or ttl still makes a limiter; maxEntries is
// clamped to at least 1 so a limiter is never accidentally unbounded, and a
// non-positive ttl means no expiry.
func New(maxEntries int, ttl time.Duration) *Limiter {
	if maxEntries < 1 {
		maxEntries = 1
	}
	return &Limiter{lru: expirable.NewLRU[string, struct{}](maxEntries, nil, ttl)}
}

// Allow reports whether key is new (true) or is still inside its interval
// (false). An allowed key starts its interval.
func (l *Limiter) Allow(key string) bool {
	if l == nil || l.lru == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.lru.Get(key); ok {
		return false
	}
	l.lru.Add(key, struct{}{})
	return true
}

// Has reports whether key is inside an interval, without starting one.
func (l *Limiter) Has(key string) bool {
	if l == nil || l.lru == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.lru.Get(key)
	return ok
}

// Remember starts key's interval, for a caller that arms a throttle only
// after the action it paces succeeded.
func (l *Limiter) Remember(key string) {
	if l == nil || l.lru == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lru.Add(key, struct{}{})
}
