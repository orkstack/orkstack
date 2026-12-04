package authn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/jwt"
)

const k8sAttesting = `issuers:
  cluster:
    issuer: https://oidc.prod-east.acme.dev
    kind: service
    attests: kubernetes
    pod_namespaces:
      - orkstack-gpu
    dedicated: true
    audiences:
      - https://ork.acme.dev/orker
    algorithms:
      - RS256
    max_lifetime: 10m
    jwks_file: /etc/orkstack/cluster-jwks.json
`

const spireAttesting = `issuers:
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
    max_stale: 15m
`

// TestParseIssuers_Attests: an attesting entry of each kind is read with its
// keys and a stale bound of 15 min by default, and every refusal of the
// spec's list (e63-design.md §3.3) that one document can show names the
// entry and the rule.
func TestParseIssuers_Attests(t *testing.T) {
	set, err := ParseIssuers([]byte(k8sAttesting))
	if err != nil {
		t.Fatalf("kubernetes: %v", err)
	}
	cluster, _ := set.ByName("cluster")
	if cluster.Attests != AttestsKubernetes || len(cluster.PodNamespaces) != 1 || cluster.PodNamespaces[0] != "orkstack-gpu" || cluster.MaxStale != 15*time.Minute {
		t.Errorf("cluster = %+v", cluster)
	}
	set, err = ParseIssuers([]byte(spireAttesting))
	if err != nil {
		t.Fatalf("spiffe: %v", err)
	}
	spire, _ := set.ByName("spire")
	if spire.Attests != AttestsSPIFFE || spire.SPIFFEIDPrefix != "spiffe://orkers.acme.dev/orker/" {
		t.Errorf("spire = %+v", spire)
	}
	for _, tc := range []struct{ doc, name, from, to, want string }{
		{k8sAttesting, "another kind", "attests: kubernetes", "attests: aws", `attests "aws" is not kubernetes or spiffe`},
		{k8sAttesting, "a user issuer", "kind: service", "kind: user", "attests: is for a service issuer"},
		{k8sAttesting, "orker_id_claim", "    dedicated: true\n", "    dedicated: true\n    orker_id_claim: orker\n", "orker_id_claim"},
		{k8sAttesting, "a lifetime over an hour", "max_lifetime: 10m", "max_lifetime: 61m", "max_lifetime"},
		{k8sAttesting, "a stale bound over 15 min", "    max_lifetime: 10m\n", "    max_lifetime: 10m\n    max_stale: 16m\n", "max_stale"},
		{k8sAttesting, "the API server's audience", "      - https://ork.acme.dev/orker\n", "      - https://kubernetes.default.svc.cluster.local\n", "the cluster's API server"},
		{k8sAttesting, "two audiences", "      - https://ork.acme.dev/orker\n", "      - https://ork.acme.dev/orker\n      - vault\n", "exactly one audience"},
		{k8sAttesting, "no pod namespaces", "    pod_namespaces:\n      - orkstack-gpu\n", "", "pod_namespaces"},
		{k8sAttesting, "a pod namespace that is no name", "- orkstack-gpu", "- Orkstack_GPU", "pod_namespaces"},
		{k8sAttesting, "the legacy issuer", "https://oidc.prod-east.acme.dev", "kubernetes/serviceaccount", "https URL"},
		{k8sAttesting, "a host with no dot", "https://oidc.prod-east.acme.dev", "https://kubernetes", "the cluster's default issuer"},
		{k8sAttesting, "the default service", "https://oidc.prod-east.acme.dev", "https://kubernetes.default.svc", "the cluster's default issuer"},
		{k8sAttesting, "the default service with its domain", "https://oidc.prod-east.acme.dev", "https://kubernetes.default.svc.cluster.local", "the cluster's default issuer"},
		{k8sAttesting, "a port and a slash", "https://oidc.prod-east.acme.dev", "https://kubernetes.default.svc.cluster.local:443/", "the cluster's default issuer"},
		{k8sAttesting, "a custom cluster domain", "https://oidc.prod-east.acme.dev", "https://kubernetes.default.svc.corp.internal", "the cluster's default issuer"},
		{k8sAttesting, "any .svc host", "https://oidc.prod-east.acme.dev", "https://issuer.kube-system.svc", "the cluster's default issuer"},
		{k8sAttesting, "upper case", "https://oidc.prod-east.acme.dev", "https://KUBERNETES.DEFAULT.SVC.", "the cluster's default issuer"},
		{k8sAttesting, "a spiffe prefix on kubernetes", "    dedicated: true\n", "    dedicated: true\n    spiffe_id_prefix: spiffe://a.dev/x/\n", "spiffe_id_prefix"},
		{spireAttesting, "pod namespaces on spiffe", "    dedicated: true\n", "    dedicated: true\n    pod_namespaces:\n      - a\n", "pod_namespaces"},
		{spireAttesting, "no prefix", "    spiffe_id_prefix: spiffe://orkers.acme.dev/orker/\n", "", "spiffe_id_prefix"},
		{spireAttesting, "no trailing slash", "spiffe://orkers.acme.dev/orker/", "spiffe://orkers.acme.dev/orker", "end with /"},
		{spireAttesting, "not a SPIFFE ID", "spiffe://orkers.acme.dev/orker/", "https://orkers.acme.dev/orker/", "SPIFFE ID"},
		{spireAttesting, "an upper-case trust domain", "spiffe://orkers.acme.dev/orker/", "spiffe://Orkers.acme.dev/orker/", "SPIFFE ID"},
		{spireAttesting, "a dot segment", "spiffe://orkers.acme.dev/orker/", "spiffe://orkers.acme.dev/../orker/", "SPIFFE ID"},
		{spireAttesting, "an empty segment", "spiffe://orkers.acme.dev/orker/", "spiffe://orkers.acme.dev//orker/", "SPIFFE ID"},
		{spireAttesting, "OrkStack's task path", "spiffe://orkers.acme.dev/orker/", "spiffe://orkers.acme.dev/ork/", "/ork/"},
		{spireAttesting, "OrkStack's task path under a trust domain named ork", "spiffe://orkers.acme.dev/orker/", "spiffe://ork/ork/x/", "/ork/"},
		{spireAttesting, "only the trust domain", "spiffe://orkers.acme.dev/orker/", "spiffe://orkers.acme.dev/", "a path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.from != "" && !strings.Contains(tc.doc, tc.from) {
				t.Fatalf("fixture lacks %q", tc.from)
			}
			_, err := ParseIssuers([]byte(strings.Replace(tc.doc, tc.from, tc.to, 1)))
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "issuer ") {
				t.Fatalf("got %v, want an error naming the entry and %q", err, tc.want)
			}
		})
	}
	// A trust domain named ork is not OrkStack's task path: only a path
	// under /ork/ is.
	if _, err := ParseIssuers([]byte(strings.Replace(spireAttesting, "spiffe://orkers.acme.dev/orker/", "spiffe://ork/0/", 1))); err != nil {
		t.Errorf("a prefix in a trust domain named ork: %v", err)
	}
	// Without attests: an entry may still say what it always could.
	if _, err := ParseIssuers([]byte(strings.Replace(strings.Replace(k8sAttesting, "    attests: kubernetes\n", "", 1),
		"    pod_namespaces:\n      - orkstack-gpu\n", "", 1))); err != nil {
		t.Errorf("a cluster issuer that does not attest: %v", err)
	}
}

// TestCheckAttesting: the refusals that read another setting beside the
// issuers: an audience that is auth.public_url, a SPIFFE prefix in task
// identity's own trust domain, and a static Orker id an attesting entry's
// ids would share.
func TestCheckAttesting(t *testing.T) {
	k8s, err := ParseIssuers([]byte(k8sAttesting))
	if err != nil {
		t.Fatal(err)
	}
	spire, err := ParseIssuers([]byte(spireAttesting))
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckAttesting(k8s, AttestingContext{PublicURL: "https://ork.acme.dev", TrustDomain: "tasks.acme.dev",
		StaticOrkerIDs: []string{"orker-edge", "clusterx/a"}}); err != nil {
		t.Errorf("control: %v", err)
	}
	for name, tc := range map[string]struct {
		set  Issuers
		ctx  AttestingContext
		want string
	}{
		"the audience is the public URL":   {k8s, AttestingContext{PublicURL: "https://ork.acme.dev/orker"}, "auth.public_url"},
		"the prefix in task identity's TD": {spire, AttestingContext{TrustDomain: "orkers.acme.dev"}, "identity.spiffe.trust_domain"},
		"a service account's Orker id":     {k8s, AttestingContext{StaticOrkerIDs: []string{"cluster/orkstack-gpu/x"}}, `"cluster/"`},
		"a service account's id on spiffe": {spire, AttestingContext{StaticOrkerIDs: []string{"spire/main/o1"}}, `"spire/"`},
	} {
		if err := CheckAttesting(tc.set, tc.ctx); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error naming %s", name, err, tc.want)
		}
	}
}

func attesting(t *testing.T, doc, name string) *Issuer {
	t.Helper()
	set, err := ParseIssuers([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	i, _ := set.ByName(name)
	return i
}

func pod(ns, name, uid string) map[string]any {
	return map[string]any{"namespace": ns, "pod": map[string]any{"name": name, "uid": uid},
		"serviceaccount": map[string]any{"name": "orker", "uid": "sa-1"}}
}

// TestPrincipal_Attestor: a pod-bound token is an attested principal of its
// pod, with the per-pod principal and Orker ids; two pods of one account, and
// two pods of one name with two uids, are two of each; a SPIFFE SVID's ids
// come from its path under the prefix. Each token that does not attest is
// refused, naming the rule.
func TestPrincipal_Attestor(t *testing.T) {
	cluster := attesting(t, k8sAttesting, "cluster")
	const sa = "system:serviceaccount:orkstack-gpu:orker"
	p, _, err := PrincipalFromClaims(cluster, verified(t, cluster, map[string]any{"sub": sa, "kubernetes.io": pod("orkstack-gpu", "orker-0", "6f1c")}), MethodJWT)
	if err != nil {
		t.Fatal(err)
	}
	if p.Attestor != AttestsKubernetes || p.ID != "service:cluster:"+sa+"#6f1c" || p.OrkerID != "cluster/orkstack-gpu/orker-0/6f1c" {
		t.Errorf("pod principal = %+v", p)
	}
	seen := map[string]bool{p.ID: true}
	ids := map[string]bool{p.OrkerID: true}
	for _, other := range []map[string]any{pod("orkstack-gpu", "orker-1", "7a2d"), pod("orkstack-gpu", "orker-0", "8b3e")} {
		q, _, err := PrincipalFromClaims(cluster, verified(t, cluster, map[string]any{"sub": sa, "kubernetes.io": other}), MethodJWT)
		if err != nil || seen[q.ID] || ids[q.OrkerID] {
			t.Errorf("another pod: %+v %v", q, err)
		}
		seen[q.ID], ids[q.OrkerID] = true, true
	}

	spire := attesting(t, spireAttesting, "spire")
	const id = "spiffe://orkers.acme.dev/orker/main/o1"
	s, _, err := PrincipalFromClaims(spire, verified(t, spire, map[string]any{"sub": id}), MethodJWT)
	if err != nil {
		t.Fatal(err)
	}
	if s.Attestor != AttestsSPIFFE || s.ID != "service:spire:"+id || s.OrkerID != "spire/main/o1" {
		t.Errorf("svid principal = %+v", s)
	}

	long := strings.Repeat("p", 190)
	for name, tc := range map[string]struct {
		issuer *Issuer
		claims map[string]any
		want   string
	}{
		"no pod binding":             {cluster, map[string]any{"sub": sa, "kubernetes.io": map[string]any{"namespace": "orkstack-gpu"}}, "pod"},
		"no kubernetes.io":           {cluster, map[string]any{"sub": sa}, "pod"},
		"another namespace":          {cluster, map[string]any{"sub": sa, "kubernetes.io": pod("default", "orker-0", "6f1c")}, "pod_namespaces"},
		"two audiences":              {cluster, map[string]any{"sub": sa, "aud": []string{"https://ork.acme.dev/orker", "vault"}, "kubernetes.io": pod("orkstack-gpu", "orker-0", "6f1c")}, "one audience"},
		"a sub of another namespace": {cluster, map[string]any{"sub": "system:serviceaccount:orkstack-cpu:orker", "kubernetes.io": pod("orkstack-gpu", "orker-0", "6f1c")}, "namespace"},
		"an Orker id too long":       {cluster, map[string]any{"sub": sa, "kubernetes.io": pod("orkstack-gpu", long, "6f1c")}, "bytes"},
		"an id outside the prefix":   {spire, map[string]any{"sub": "spiffe://orkers.acme.dev/other/o1"}, "spiffe_id_prefix"},
		"an id under /ork/":          {spire, map[string]any{"sub": "spiffe://orkers.acme.dev/ork/ns/x"}, "spiffe_id_prefix"},
		"a sub that is no SPIFFE ID": {spire, map[string]any{"sub": "orker-1"}, "SPIFFE ID"},
		"the prefix alone":           {spire, map[string]any{"sub": "spiffe://orkers.acme.dev/orker/"}, "SPIFFE ID"},
	} {
		if _, _, err := PrincipalFromClaims(tc.issuer, verified(t, tc.issuer, tc.claims), MethodJWT); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want a refusal naming %q", name, err, tc.want)
		}
	}
}

// TestAuthenticate_StaticOrkerIDOfAnAttestedEntry: a static credential whose
// Orker id begins with an attesting entry's name and "/" is refused at
// authentication, so it never shares an attested Orker's control channel.
// Control: another static Orker id is accepted.
func TestAuthenticate_StaticOrkerIDOfAnAttestedEntry(t *testing.T) {
	doc := k8sAttesting + `  ci:
    issuer: https://ci.example
    kind: service
    dedicated: true
    orker_id_claim: orker
    audiences:
      - orkstack
    algorithms:
      - ES256
    max_lifetime: 10m
`
	set, err := ParseIssuers([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	signer := newSigner(t)
	keys, _ := jwt.StaticByThumbprint(signer.Public())
	a := &Authenticator{Issuers: set, Keys: map[string]jwt.KeySource{"ci": keys}, Leeway: time.Minute, Now: func() time.Time { return now0 }}
	for orker, refused := range map[string]bool{"cluster/orkstack-gpu/orker-0/6f1c": true, "edge-1": false, "clusterx/a": false} {
		tok, err := signer.Sign("JWT", map[string]any{"iss": "https://ci.example", "sub": "build", "aud": "orkstack",
			"iat": now0.Unix(), "exp": now0.Add(time.Minute).Unix(), "orker": orker})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		p, err := a.Authenticate(context.Background(), Request{HTTP: req})
		if refused != (err != nil) {
			t.Errorf("Orker id %q: %+v, %v; refused %v", orker, p, err, refused)
		}
		if refused && (err == nil || !strings.Contains(err.Error(), `"cluster/"`)) {
			t.Errorf("Orker id %q: the refusal does not name the attested ids: %v", orker, err)
		}
	}
}
