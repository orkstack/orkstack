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
	sel, err := authz.ParseSubject(entry.Subject)
	if err != nil {
		t.Fatal(err)
	}
	if !sel.Matches(s) {
		t.Fatal("an attested pod does not match its service account's auth.orkers subject")
	}
}
