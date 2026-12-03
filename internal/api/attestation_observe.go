package api

import (
	"context"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
)

// unattestedLogEvery is how often one principal's would-be refusal at one
// pool is logged under the observe rung; the count is never deduped.
const unattestedLogEvery = time.Hour

// unattestedLog remembers, process-locally and never stored, when each
// principal's would-be refusal at a pool was last logged (e63-design.md §5).
type unattestedLog struct {
	mu   sync.Mutex
	last map[string]time.Time
}

// observeAttestation is the observe rung of auth.orker_attestation: an
// Orker-only permission just granted that enforce would refuse is counted by
// pool and permission, and logged once per principal, pool and hour. It
// decides nothing.
func (a *AccessControl) observeAttestation(ctx context.Context, policy *authz.Policy, sub *authz.Subject, perm authz.Permission, r authz.Resource) {
	if a == nil || sub == nil || policy.Attestation() != authz.AttestationObserve || !policy.OrkerUnattested(sub, perm, r) {
		return
	}
	if a.Counter != nil {
		a.Counter.CountOrkerUnattested(ctx, r.Pool, string(perm))
	}
	if a.Logger == nil {
		return
	}
	now := time.Now()
	if a.Now != nil {
		now = a.Now()
	}
	key := sub.ID + "\x00" + r.Pool
	a.unattested.mu.Lock()
	if a.unattested.last == nil {
		a.unattested.last = map[string]time.Time{}
	}
	last, seen := a.unattested.last[key]
	due := !seen || now.Sub(last) >= unattestedLogEvery
	if due {
		// Forget what is an hour old, so the map holds at most an hour's
		// principals and pools.
		for k, at := range a.unattested.last {
			if now.Sub(at) >= unattestedLogEvery {
				delete(a.unattested.last, k)
			}
		}
		a.unattested.last[key] = now
	}
	a.unattested.mu.Unlock()
	if due {
		a.Logger.Warn("authorization: an Orker that is not attested was granted what auth.orker_attestation enforce would refuse",
			"principal", sub.ID, "pool", r.Pool, "permission", string(perm), "attestor", sub.Attestor)
	}
}
