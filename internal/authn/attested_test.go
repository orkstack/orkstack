package authn

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
)

const attestedIssuers = `issuers:
  cluster:
    issuer: https://oidc.prod-east.acme.dev
    kind: service
    attests: kubernetes
    pod_namespaces:
      - orkstack-gpu
      - orkstack-cpu
    dedicated: true
    audiences:
      - https://ork.acme.dev/orker
    algorithms:
      - ES256
    max_lifetime: 10m
  spire:
    issuer: https://spire.acme.dev
    kind: service
    attests: spiffe
    spiffe_id_prefix: spiffe://orkers.acme.dev/orker/
    dedicated: true
    audiences:
      - https://ork.acme.dev/orker
    algorithms:
      - ES256
    max_lifetime: 10m
  ci:
    issuer: https://ci.example
    kind: service
    dedicated: true
    audiences:
      - orkstack
    algorithms:
      - ES256
    max_lifetime: 10m
`

// TestCompileAttested: each attested: entry is held to §4.1's boot refusals,
// naming the entry; a valid entry of each kind compiles.
func TestCompileAttested(t *testing.T) {
	set, err := ParseIssuers([]byte(attestedIssuers))
	if err != nil {
		t.Fatal(err)
	}
	gpu := authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", Pool: "gpu", Attested: "kubernetes"}
	main := authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1", Pool: "main", Attested: "spiffe"}
	edge := authz.OrkerEntry{Subject: "serviceaccount:orker-edge", Pool: "edge"}
	got, err := CompileAttested([]authz.OrkerEntry{gpu, main, edge}, set)
	if err != nil {
		t.Fatal(err)
	}
	if len(got["cluster"]) != 1 || len(got["spire"]) != 1 || len(got["ci"]) != 0 {
		t.Fatalf("compiled %v; want one subject for cluster and one for spire", got)
	}
	for name, tc := range map[string]struct {
		entry authz.OrkerEntry
		want  string
	}{
		"orker_ids: any":                              {authz.OrkerEntry{Subject: gpu.Subject, Pool: "gpu", Attested: "kubernetes", OrkerIDsAny: true}, "orker_ids"},
		"a kind outside the set":                      {authz.OrkerEntry{Subject: gpu.Subject, Pool: "gpu", Attested: "tpm"}, "kubernetes or spiffe"},
		"a kind no issuer attests":                    {authz.OrkerEntry{Subject: gpu.Subject, Pool: "gpu", Attested: "spiffe"}, "attests spiffe"},
		"not a claims subject":                        {authz.OrkerEntry{Subject: "serviceaccount:orker", Pool: "gpu", Attested: "kubernetes"}, "claims:"},
		"an issuer that does not attest":              {authz.OrkerEntry{Subject: "claims:ci:sub=build", Pool: "gpu", Attested: "kubernetes"}, `"ci"`},
		"no sub selector":                             {authz.OrkerEntry{Subject: "claims:cluster:aud=x", Pool: "gpu", Attested: "kubernetes"}, "sub="},
		"a sub spanning namespaces":                   {authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-*,aud=https://ork.acme.dev/orker", Pool: "gpu", Attested: "kubernetes"}, "namespace"},
		"a namespace not listed":                      {authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:default:orker", Pool: "gpu", Attested: "kubernetes"}, "pod_namespaces"},
		"not a service account":                       {authz.OrkerEntry{Subject: "claims:cluster:sub=orker", Pool: "gpu", Attested: "kubernetes"}, "system:serviceaccount:"},
		"outside the SPIFFE prefix":                   {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/other/o1", Pool: "main", Attested: "spiffe"}, "spiffe_id_prefix"},
		"another trust domain":                        {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://evil.dev/orker/o1", Pool: "main", Attested: "spiffe"}, "spiffe_id_prefix"},
		"a dot segment before the wildcard":           {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/./*", Pool: "main", Attested: "spiffe"}, "segment"},
		"an attesting issuer bound without attested:": {authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", Pool: "gpu", OrkerIDsAny: true}, "attested:"},
		"a wildcard not at a path boundary":           {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/main*", Pool: "main", Attested: "spiffe"}, "path boundary"},
		"a wildcard of the whole prefix":              {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/*", Pool: "main", Attested: "spiffe"}, "segment"},
		"a wildcard with an empty segment":            {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker//*", Pool: "main", Attested: "spiffe"}, "segment"},
		"the prefix itself":                           {authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/", Pool: "main", Attested: "spiffe"}, "segment"},
		"a wildcard-only kubernetes sub":              {authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:*", Pool: "gpu", Attested: "kubernetes"}, "literal"},
	} {
		_, err := CompileAttested([]authz.OrkerEntry{edge, tc.entry}, set)
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "auth.orkers[1]") {
			t.Errorf("%s: got %v; want a refusal of auth.orkers[1] naming %s", name, err, tc.want)
		}
	}
}

// TestAuthenticate_AttestedSubject: an attesting issuer's token is a principal
// only when its sub matches an attested: entry naming that issuer; any other
// service account of a listed namespace is refused at authentication, naming
// the rule (§3.3).
func TestAuthenticate_AttestedSubject(t *testing.T) {
	set, err := ParseIssuers([]byte(attestedIssuers))
	if err != nil {
		t.Fatal(err)
	}
	attested, err := CompileAttested([]authz.OrkerEntry{
		{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", Pool: "gpu", Attested: "kubernetes"},
		{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1", Pool: "main", Attested: "spiffe"},
	}, set)
	if err != nil {
		t.Fatal(err)
	}
	signer := newSigner(t)
	keys, _ := jwt.StaticByThumbprint(signer.Public())
	a := &Authenticator{Issuers: set, Attested: attested, Leeway: time.Minute, Now: func() time.Time { return now0 },
		Keys: map[string]jwt.KeySource{"cluster": keys, "spire": keys}}
	authenticate := func(claims map[string]any) (*Principal, error) {
		base := map[string]any{"aud": "https://ork.acme.dev/orker", "iat": now0.Unix(), "exp": now0.Add(5 * time.Minute).Unix()}
		for k, v := range claims {
			base[k] = v
		}
		tok, err := signer.Sign("JWT", base)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		return a.Authenticate(context.Background(), Request{HTTP: req})
	}
	k8s := func(sa string) map[string]any {
		return map[string]any{"iss": "https://oidc.prod-east.acme.dev", "sub": "system:serviceaccount:orkstack-gpu:" + sa,
			"kubernetes.io": pod("orkstack-gpu", "orker-0", "6f1c")}
	}
	// An attested principal carries what its token held, for the mode
	// record's intersection (e63-design.md §5).
	if p, err := authenticate(k8s("orker")); err != nil || p.Attestor != AttestsKubernetes ||
		p.AttestedToken != (AttestedToken{Issuer: "https://oidc.prod-east.acme.dev", Audience: "https://ork.acme.dev/orker",
			PodNamespace: "orkstack-gpu", Life: 5 * time.Minute}) {
		t.Fatalf("the bound service account: %+v, %v", p, err)
	}
	if p, err := authenticate(map[string]any{"iss": "https://spire.acme.dev", "sub": "spiffe://orkers.acme.dev/orker/main/o1"}); err != nil || p.Attestor != AttestsSPIFFE ||
		p.AttestedToken != (AttestedToken{Issuer: "https://spire.acme.dev", Audience: "https://ork.acme.dev/orker", Life: 5 * time.Minute}) {
		t.Fatalf("the bound SPIFFE ID: %+v, %v", p, err)
	}
	for name, claims := range map[string]map[string]any{
		"another service account of the namespace": k8s("default"),
		"another SPIFFE ID under the prefix":       {"iss": "https://spire.acme.dev", "sub": "spiffe://orkers.acme.dev/orker/main/o2"},
	} {
		p, err := authenticate(claims)
		if err == nil || !strings.Contains(err.Error(), "attested:") {
			t.Errorf("%s: %+v, %v; want a refusal naming attested:", name, p, err)
		}
	}
	// A sub the mode record lists for the issuer, which this engine's
	// configuration lacks, is refused unavailable: the engine is behind the
	// record, and an outage never counts toward an Orker's self-cordon (§3.3).
	recorded, err := authz.ParseSubject("claims:cluster:sub=system:serviceaccount:orkstack-gpu:default")
	if err != nil {
		t.Fatal(err)
	}
	a.RecordedAttested = func(issuer string) []authz.Selector {
		if issuer == "cluster" {
			return []authz.Selector{recorded}
		}
		return nil
	}
	_, err = authenticate(k8s("default"))
	var refused *Refusal
	if !errors.As(err, &refused) || !refused.Unavailable || !strings.Contains(err.Error(), "mode record") {
		t.Fatalf("a sub only the record lists = %v; want an unavailable refusal naming the mode record", err)
	}
	if _, err := authenticate(map[string]any{"iss": "https://spire.acme.dev", "sub": "spiffe://orkers.acme.dev/orker/main/o2"}); !errors.As(err, &refused) || refused.Unavailable {
		t.Fatalf("a sub neither lists = %v; want a refusal of the caller", err)
	}
	a.RecordedAttested = nil
	wild, err := CompileAttested([]authz.OrkerEntry{
		{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/main/*", Pool: "main", Attested: "spiffe"},
	}, set)
	if err != nil {
		t.Fatalf("a SPIFFE pool bound by its path: %v", err)
	}
	a.Attested = wild
	for sub, want := range map[string]bool{
		"spiffe://orkers.acme.dev/orker/main/o1":      true,
		"spiffe://orkers.acme.dev/orker/main/o2":      true,
		"spiffe://orkers.acme.dev/orker/mainx/o1":     false, // a sibling prefix is another pool
		"spiffe://orkers.acme.dev/orker/main-east/o1": false,
	} {
		p, err := authenticate(map[string]any{"iss": "https://spire.acme.dev", "sub": sub})
		if want != (err == nil) {
			t.Errorf("%s under …/orker/main/*: %+v, %v; accepted %v", sub, p, err, want)
		}
	}
	a.Attested = nil
	if p, err := authenticate(k8s("orker")); err == nil {
		t.Fatalf("with no attested: entry an attesting issuer's token was a principal: %+v", p)
	}
}

// FuzzCompileAttested holds every attested: entry CompileAttested accepts to
// §4.1: never orker_ids: any; a kubernetes sub that fixes a listed namespace;
// a spiffe sub under the prefix with a segment beyond it, whose `*` follows a
// path boundary so that a sibling path is never selected. Seeded from
// TestCompileAttested's table.
func FuzzCompileAttested(f *testing.F) {
	set, err := ParseIssuers([]byte(attestedIssuers))
	if err != nil {
		f.Fatal(err)
	}
	for _, seed := range []struct {
		subject, kind string
		any           bool
	}{
		{"claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", "kubernetes", false},
		{"claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", "kubernetes", true},
		{"claims:cluster:sub=system:serviceaccount:orkstack-*,aud=https://ork.acme.dev/orker", "kubernetes", false},
		{"claims:cluster:sub=system:serviceaccount:orkstack-gpu:*", "kubernetes", false},
		{"claims:cluster:sub=system:serviceaccount:default:orker", "kubernetes", false},
		{"claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1", "spiffe", false},
		{"claims:spire:sub=spiffe://orkers.acme.dev/orker/main/*", "spiffe", false},
		{"claims:spire:sub=spiffe://orkers.acme.dev/orker/main*", "spiffe", false},
		{"claims:spire:sub=spiffe://orkers.acme.dev/orker/*", "spiffe", false},
		{"claims:spire:sub=spiffe://orkers.acme.dev/orker//*", "spiffe", false},
		{"claims:spire:sub=spiffe://evil.dev/orker/o1", "spiffe", false},
		{"claims:ci:sub=build", "kubernetes", false},
		{"serviceaccount:orker", "spiffe", false},
	} {
		f.Add(seed.subject, seed.kind, seed.any)
	}
	f.Fuzz(func(t *testing.T, subject, kind string, any bool) {
		got, err := CompileAttested([]authz.OrkerEntry{{Subject: subject, Pool: "p", Attested: kind, OrkerIDsAny: any}}, set)
		if err != nil {
			return
		}
		if kind == "" {
			if len(got) != 0 {
				t.Fatalf("an entry that attests nothing compiled %v", got)
			}
			return
		}
		if any {
			t.Fatal("accepted orker_ids: any")
		}
		for issuer, sels := range got {
			i, _ := set.ByName(issuer)
			if string(i.Attests) != kind || len(sels) != 1 {
				t.Fatalf("compiled %q under issuer %q, which attests %s", subject, issuer, i.Attests)
			}
			sub, wildcard, ok := sels[0].ClaimPattern("sub")
			if !ok {
				t.Fatal("accepted a subject with no sub=")
			}
			switch i.Attests {
			case AttestsKubernetes:
				rest, isSA := strings.CutPrefix(sub, "system:serviceaccount:")
				ns, _, fixed := strings.Cut(rest, ":")
				if !isSA || !fixed || !slices.Contains(i.PodNamespaces, ns) {
					t.Fatalf("accepted sub %q, which fixes no listed namespace", sub)
				}
			case AttestsSPIFFE:
				under, ok := strings.CutPrefix(sub, i.SPIFFEIDPrefix)
				if !ok || strings.Trim(under, "/") == "" {
					t.Fatalf("accepted sub %q with no segment under %q", sub, i.SPIFFEIDPrefix)
				}
				if wildcard {
					if !strings.HasSuffix(under, "/") {
						t.Fatalf("accepted sub %q whose * follows no path boundary", sub)
					}
					sibling := strings.TrimSuffix(sub, "/") + "x/o1"
					p := &Principal{Kind: KindService, Issuer: issuer, Attestor: AttestsSPIFFE, attestedSub: sibling}
					if matchAttested(got, p) == nil {
						t.Fatalf("%q selects the sibling path %q", subject, sibling)
					}
				}
			}
		}
	})
}

// TestCompileAttestationMember: the member an engine compiles from its own
// configuration lists each attested pool's subjects with what their issuer
// holds a token to, and none of a pool no attested: entry names; its digest
// is the same whatever order the entries are written in, and changes with the
// rung, a subject and what the issuer holds a token to. Off records no member
// and still has a digest, which an engine says on the presence channel
// (e63-design.md §5).
func TestCompileAttestationMember(t *testing.T) {
	set, err := ParseIssuers([]byte(attestedIssuers))
	if err != nil {
		t.Fatal(err)
	}
	gpu := authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", Pool: "gpu", Attested: "kubernetes"}
	main := authz.OrkerEntry{Subject: "claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1", Pool: "main", Attested: "spiffe"}
	edge := authz.OrkerEntry{Subject: "serviceaccount:orker-edge", Pool: "edge"}
	digest := func(lines []string) string { return strings.Join(lines, "|") }
	m, d, err := CompileAttestationMember("enforce", []authz.OrkerEntry{gpu, main, edge}, set, digest)
	if err != nil {
		t.Fatal(err)
	}
	if m == nil || m.Rung != "enforce" || m.Digest != d || len(m.Pools) != 2 || m.Pools["edge"] != nil {
		t.Fatalf("member = %+v, digest %q", m, d)
	}
	k := m.Pools["gpu"]
	if len(k) != 1 || k[0].Kind != "kubernetes" || k[0].Subject != gpu.Subject || k[0].Issuer != "https://oidc.prod-east.acme.dev" ||
		k[0].Audience != "https://ork.acme.dev/orker" || !slices.Equal(k[0].PodNamespaces, []string{"orkstack-cpu", "orkstack-gpu"}) ||
		k[0].MaxLifetime != "10m0s" {
		t.Errorf("gpu = %+v", k)
	}
	if s := m.Pools["main"]; len(s) != 1 || s[0].Kind != "spiffe" || s[0].Issuer != "https://spire.acme.dev" || s[0].PodNamespaces != nil {
		t.Errorf("main = %+v", s)
	}
	if _, again, _ := CompileAttestationMember("enforce", []authz.OrkerEntry{edge, main, gpu}, set, digest); again != d {
		t.Errorf("the digest follows the entries' order: %q, %q", d, again)
	}
	other := authz.OrkerEntry{Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker2", Pool: "gpu", Attested: "kubernetes"}
	shorter, err := ParseIssuers([]byte(strings.Replace(attestedIssuers, "max_lifetime: 10m\n  spire", "max_lifetime: 5m\n  spire", 1)))
	if err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]string{
		"observe":         second(CompileAttestationMember("observe", []authz.OrkerEntry{gpu, main}, set, digest)),
		"another subject": second(CompileAttestationMember("enforce", []authz.OrkerEntry{other, main}, set, digest)),
		"a shorter life":  second(CompileAttestationMember("enforce", []authz.OrkerEntry{gpu, main}, shorter, digest)),
		"a pool fewer":    second(CompileAttestationMember("enforce", []authz.OrkerEntry{gpu}, set, digest)),
	} {
		if got == d || got == "" {
			t.Errorf("%s: digest %q; want one of its own", name, got)
		}
	}
	off, offDigest, err := CompileAttestationMember("off", []authz.OrkerEntry{gpu, main}, set, digest)
	if err != nil || off != nil || offDigest == "" || offDigest == d {
		t.Errorf("off = %+v, %q, %v; want no member and a digest of its own", off, offDigest, err)
	}
	if _, _, err := CompileAttestationMember("paranoid", nil, set, digest); err == nil {
		t.Error("an unknown rung compiled")
	}
}

func second[A, B any](_ A, b B, _ error) B { return b }
