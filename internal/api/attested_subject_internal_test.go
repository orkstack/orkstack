package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
)

// TestSubjectOf_AttestedPod: a pod the authenticator verified through an
// attesting issuer is decided as its service account, so its auth.orkers
// binding grants it, while its id keeps the pod's uid (e63-design.md §3.3).
func TestSubjectOf_AttestedPod(t *testing.T) {
	set, err := authn.ParseIssuers([]byte(`issuers:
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
      - ES256
    max_lifetime: 10m
`))
	if err != nil {
		t.Fatal(err)
	}
	const sa = "system:serviceaccount:orkstack-gpu:orker"
	entry := authz.OrkerEntry{Subject: "claims:cluster:sub=" + sa, Pool: "gpu", Attested: "kubernetes"}
	attested, err := authn.CompileAttested([]authz.OrkerEntry{entry}, set)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := jwt.StaticByThumbprint(signer.Public())
	now := time.Unix(1_800_000_000, 0)
	a := &authn.Authenticator{Issuers: set, Keys: map[string]jwt.KeySource{"cluster": keys}, Attested: attested,
		Leeway: time.Minute, Now: func() time.Time { return now }}
	tok, err := signer.Sign("JWT", map[string]any{"iss": "https://oidc.prod-east.acme.dev", "sub": sa,
		"aud": "https://ork.acme.dev/orker", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
		"kubernetes.io": map[string]any{"namespace": "orkstack-gpu", "pod": map[string]any{"name": "orker-0", "uid": "6f1c"}}})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	p, err := a.Authenticate(context.Background(), authn.Request{HTTP: req})
	if err != nil {
		t.Fatal(err)
	}
	s := subjectOf(p)
	if s.ID != "service:cluster:"+sa+"#6f1c" {
		t.Fatalf("the decision's subject id is %q; want the pod's", s.ID)
	}
	if s.Attestor != "kubernetes" || s.OrkerID != "cluster/orkstack-gpu/orker-0/6f1c" {
		t.Fatalf("the decision's subject has attestor %q and Orker %q; want the verified credential's", s.Attestor, s.OrkerID)
	}
	if s.TokenIssuer != "https://oidc.prod-east.acme.dev" || s.TokenAudience != "https://ork.acme.dev/orker" ||
		s.TokenPodNamespace != "orkstack-gpu" || s.TokenLife != 5*time.Minute {
		t.Fatalf("the decision's subject carries token %q %q %q %s; want what the verified token held",
			s.TokenIssuer, s.TokenAudience, s.TokenPodNamespace, s.TokenLife)
	}
	sel, err := authz.ParseSubject(entry.Subject)
	if err != nil {
		t.Fatal(err)
	}
	if !sel.Matches(s) {
		t.Fatal("an attested pod does not match its service account's auth.orkers subject")
	}
}

// TestAuthenticate_AccessDocumentAdmitsNoAttestedToken: an attesting issuer's
// valid token whose sub matches no attested: entry of auth.orkers is no
// principal, even when the access document binds that sub to the orker role:
// the document grants a principal more, never makes one (E63a ships on this).
func TestAuthenticate_AccessDocumentAdmitsNoAttestedToken(t *testing.T) {
	set, err := authn.ParseIssuers([]byte(`issuers:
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
      - ES256
    max_lifetime: 10m
`))
	if err != nil {
		t.Fatal(err)
	}
	const bound, unbound = "system:serviceaccount:orkstack-gpu:orker", "system:serviceaccount:orkstack-gpu:builder"
	attested, err := authn.CompileAttested([]authz.OrkerEntry{{Subject: "claims:cluster:sub=" + bound, Pool: "gpu", Attested: "kubernetes"}}, set)
	if err != nil {
		t.Fatal(err)
	}
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1, Bindings: []*orkstackv1.Binding{
		{Name: "builder-orkers", Role: authz.RoleOrker, Scope: "pool:gpu", Subjects: []string{"claims:cluster:sub=" + unbound}},
		{Name: "builder-orkers-any", Role: authz.RoleOrker, Scope: "pool:gpu", Subjects: []string{"claims:cluster:sub=" + unbound}, OrkerIdsAny: true},
	}}
	policy, err := authz.Compile(doc, nil, time.Unix(1_800_000_000, 0))
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := jwt.StaticByThumbprint(signer.Public())
	now := time.Unix(1_800_000_000, 0)
	a := &authn.Authenticator{Issuers: set, Keys: map[string]jwt.KeySource{"cluster": keys}, Attested: attested,
		Leeway: time.Minute, Now: func() time.Time { return now }}
	authenticate := func(sub string) (*authn.Principal, error) {
		tok, err := signer.Sign("JWT", map[string]any{"iss": "https://oidc.prod-east.acme.dev", "sub": sub,
			"aud": "https://ork.acme.dev/orker", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
			"kubernetes.io": map[string]any{"namespace": "orkstack-gpu", "pod": map[string]any{"name": "builder-0", "uid": "9a2b"}}})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		return a.Authenticate(context.Background(), authn.Request{HTTP: req})
	}
	// The document does bind the unbound account's pods: were it a principal,
	// it would be an Orker of gpu.
	would := &authz.Subject{ID: "service:cluster:" + unbound + "#9a2b", Kind: "service", Issuer: "cluster", AttestedSub: unbound}
	if _, ok := policy.GrantingBinding(would, authz.PermTaskResultCommit, authz.Resource{Pool: "gpu"}); !ok {
		t.Fatal("the access document does not bind the account; the test proves nothing")
	}
	if p, err := authenticate(unbound); err == nil || p != nil {
		t.Fatalf("a token the access document alone binds was a principal: %+v, %v", p, err)
	}
	if _, err := authenticate(bound); err != nil {
		t.Fatalf("control: the account auth.orkers binds: %v", err)
	}
}
