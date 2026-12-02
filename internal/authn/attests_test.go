package authn

import (
	"strings"
	"testing"
	"time"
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
