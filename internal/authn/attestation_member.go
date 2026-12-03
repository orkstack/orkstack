package authn

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// CompileAttestationMember is the mode record's Orker attestation member as
// this engine's configuration compiles it at rung (off, observe or enforce):
// each pool an attested: entry of auth.orkers names, with every subject it
// admits and what that subject's issuer holds a token to (e63-design.md §5).
// The member is nil at off. digest is the same at every rung, off included,
// and is what an engine says on the presence channel as attest=<digest>;
// digestOf makes it from the member's canonical lines (engine.ConfigDigest,
// which this package does not link). entries must have passed
// CompileAttested against set.
func CompileAttestationMember(rung string, entries []authz.OrkerEntry, set Issuers, digestOf func([]string) string) (*artifacts.OrkerAttestationMember, string, error) {
	if artifacts.OrkerAttestationRank(rung) == 0 {
		return nil, "", fmt.Errorf("auth.orker_attestation %q is not off, observe or enforce", rung)
	}
	pools := map[string][]artifacts.AttestedSubject{}
	for n, e := range entries {
		if e.Attested == "" {
			continue
		}
		parse := authz.ParseSubject
		if Attestor(e.Attested) == AttestsSPIFFE {
			parse = authz.ParseAttestedSubject
		}
		sel, err := parse(e.Subject)
		if err != nil {
			return nil, "", fmt.Errorf("auth.orkers[%d]: %w", n, err)
		}
		name, _ := sel.ClaimsOf()
		i, found := set.ByName(name)
		if !found || string(i.Attests) != e.Attested || len(i.Audiences) != 1 {
			return nil, "", fmt.Errorf("auth.orkers[%d]: %q is not an issuer that attests %s", n, name, e.Attested)
		}
		namespaces := slices.Clone(i.PodNamespaces)
		slices.Sort(namespaces)
		pools[e.Pool] = append(pools[e.Pool], artifacts.AttestedSubject{Kind: e.Attested, Subject: sel.String(),
			Issuer: i.Issuer, Audience: i.Audiences[0], PodNamespaces: namespaces, MaxLifetime: i.MaxLifetime.String()})
	}
	lines := []string{"rung=" + rung}
	for pool, subjects := range pools {
		slices.SortFunc(subjects, func(a, b artifacts.AttestedSubject) int {
			return cmp.Or(cmp.Compare(a.Subject, b.Subject), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Issuer, b.Issuer))
		})
		subjects = slices.CompactFunc(subjects, func(a, b artifacts.AttestedSubject) bool {
			return a.Kind == b.Kind && a.Subject == b.Subject && a.Issuer == b.Issuer
		})
		pools[pool] = subjects
		for _, s := range subjects {
			// \x1f is a byte no field holds, so two members never share lines.
			lines = append(lines, strings.Join([]string{"pool=" + pool, s.Kind, s.Subject, s.Issuer, s.Audience,
				strings.Join(s.PodNamespaces, ","), s.MaxLifetime}, "\x1f"))
		}
	}
	slices.Sort(lines[1:])
	digest := digestOf(lines)
	if rung == "off" || len(pools) == 0 {
		return nil, digest, nil
	}
	return &artifacts.OrkerAttestationMember{Rung: rung, Pools: pools, Digest: digest}, digest, nil
}
