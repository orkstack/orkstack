package api

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"connectrpc.com/connect"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// recordRefuses holds an Orker-only permission this replica's configuration
// just granted to the mode record's Orker attestation (e63-design.md §5):
// under an enforce record, at a pool the record attests, the caller must be
// attested and match a recorded subject of its kind, with its token's
// issuer, audience, pod namespace and life within that subject's. So each
// replica grants at most what the record grants, whatever configuration it
// started from. A refusal is unavailable, logged at error: this replica's
// configuration and the record disagree, which a restart or a raise ends.
// Under an observe record it only logs. Nil when nothing is refused.
func (a *AccessControl) recordRefuses(ctx context.Context, sub *authz.Subject, perm authz.Permission, r authz.Resource) error {
	if a == nil || a.ModeRecord == nil || sub == nil || !authz.IsOrkerPermission(perm) {
		return nil
	}
	if stale, limit := a.ModeRecord.attestationStale(r.Pool); stale {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf(
			"%s at pool %q: the mode record has not been read for more than %s (auth.policy_stale_limit), so this engine cannot tell what Orker attestation the deployment runs; it grants none of the Orker-only permissions at an attested pool until a read succeeds",
			perm, r.Pool, limit))
	}
	m := a.ModeRecord.RecordedAttestation()
	if m == nil {
		return nil
	}
	subjects, attested := m.Pools[r.Pool]
	if !attested || recordAdmits(subjects, sub) {
		return nil
	}
	if a.Logger != nil {
		a.Logger.ErrorContext(ctx, "authorization: this engine's configuration grants an Orker-only permission the mode record's Orker attestation does not",
			"principal", sub.ID, "pool", r.Pool, "permission", string(perm), "attestor", sub.Attestor, "recorded", m.Rung)
	}
	if m.Rung != artifacts.OrkerAttestationEnforce {
		return nil
	}
	return connect.NewError(connect.CodeUnavailable, fmt.Errorf(
		"%s at pool %q is not granted to %s: the mode record's Orker attestation attests that pool with other subjects than this engine's configuration; restart this engine on the configuration the record holds, or record it with `orkctl admin auth raise --orker-attestation --replace-pool %s`",
		perm, r.Pool, sub.ID, r.Pool))
}

// recordAdmits reports a recorded subject that admits sub: its kind, its
// selector, and its token's issuer, audience, pod namespace and life.
func recordAdmits(subjects []artifacts.AttestedSubject, sub *authz.Subject) bool {
	for _, s := range subjects {
		if s.Kind != sub.Attestor || s.Issuer != sub.TokenIssuer || s.Audience != sub.TokenAudience {
			continue
		}
		if s.Kind == "kubernetes" && !slices.Contains(s.PodNamespaces, sub.TokenPodNamespace) {
			continue
		}
		life, err := time.ParseDuration(s.MaxLifetime)
		if err != nil || sub.TokenLife <= 0 || sub.TokenLife > life {
			continue
		}
		parse := authz.ParseSubject
		if s.Kind == "spiffe" {
			parse = authz.ParseAttestedSubject
		}
		sel, err := parse(s.Subject)
		if err != nil {
			continue // a subject this build cannot read admits no one (AttestedSelectors says so)
		}
		if sel.Matches(sub) {
			return true
		}
	}
	return false
}

// AttestedSelectors is the subjects the record's Orker attestation lists
// for the attesting issuer named issuer, for the authenticator: a sub only
// the record lists is refused unavailable (e63-design.md §3.3).
func (g *ModeGuard) AttestedSelectors(issuer string) []authz.Selector {
	m := g.RecordedAttestation()
	if m == nil {
		return nil
	}
	var out []authz.Selector
	for _, subjects := range m.Pools {
		for _, s := range subjects {
			parse := authz.ParseSubject
			if s.Kind == "spiffe" {
				parse = authz.ParseAttestedSubject
			}
			sel, err := parse(s.Subject)
			if err != nil {
				// The record's decoder checks a subject's shape, not its
				// grammar (pkg/artifacts does not link authz): a subject this
				// build cannot read admits no one, and is said.
				g.logger().Error("the mode record's Orker attestation lists a subject this engine cannot read; it admits no one",
					"subject", s.Subject, "error", err)
				continue
			}
			if name, ok := sel.ClaimsOf(); ok && name == issuer {
				out = append(out, sel)
			}
		}
	}
	return out
}

// AttestationLag is the pools where this engine's Orker attestation differs
// from the mode record's: one only one of them attests, or whose subjects
// differ, sorted. A replica that lags grants at most what both grant.
func (g *ModeGuard) AttestationLag() []string {
	recorded := g.RecordedAttestation()
	var own, rec map[string][]artifacts.AttestedSubject
	if g.AttestMember != nil {
		own = g.AttestMember.Pools
	}
	if recorded != nil {
		rec = recorded.Pools
	}
	var lag []string
	for pool := range own {
		if !reflect.DeepEqual(own[pool], rec[pool]) {
			lag = append(lag, pool)
		}
	}
	for pool := range rec {
		if own[pool] == nil {
			lag = append(lag, pool)
		}
	}
	slices.Sort(lag)
	return lag
}

// attestationStaleAny reports a record gone unread past the stale limit
// while some pool is attested by it or by this engine.
func (g *ModeGuard) attestationStaleAny() (bool, time.Duration) {
	var pools []string
	for _, m := range []*artifacts.OrkerAttestationMember{g.RecordedAttestation(), g.AttestMember} {
		if m != nil {
			for pool := range m.Pools {
				pools = append(pools, pool)
			}
		}
	}
	for _, pool := range pools {
		if stale, limit := g.attestationStale(pool); stale {
			return true, limit
		}
	}
	return false, 0
}
