//go:build integration

package api

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/kubeapitest"
	"github.com/orkstack/orkstack/internal/testsupport/spiretest"
)

// The two attestation tests that wait on a real clock (e63-design.md §9.6,
// O109): each proves on the wall clock what its parent's subtest proves on
// an injected one, and both run in the nightly tier
// (scripts/proof-nightly-tests.txt names the covering parents). Their waits
// are the measurement, not synchronization: each waits for an instant a
// token's own claims fix.

// untilInstant waits until at on the wall clock, or fails when ctx ends first.
func untilInstant(ctx context.Context, t *testing.T, at time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", at.Format(time.RFC3339), ctx.Err())
	}
}

// TestIntegration_KubernetesAttestation_RealExpiry: a real API server's 600 s
// pod-bound token, through an authenticator on the wall clock, is accepted
// just before its exp plus the leeway and refused as expired just after.
// Control: the token the API server issues next for the same pod is accepted
// at that instant. About twelve minutes. Cover:
// TestIntegration_KubernetesAttestation/ExpiryOnInjectedClock.
func TestIntegration_KubernetesAttestation_RealExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 16*time.Minute)
	defer cancel()
	s, err := kubeapitest.Start(ctx, t, kubeapitest.Options{Root: attestRoot(t), Issuer: clusterIssuer,
		Audiences: []string{attestAudience}, ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	skipWithoutImage(t, err, kubeapitest.ErrNoImage)
	if err := s.CreateNamespace(ctx, attestNS); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateServiceAccount(ctx, attestNS, attestSA); err != nil {
		t.Fatal(err)
	}
	uid, err := s.CreatePod(ctx, attestNS, "orker-0", attestSA)
	if err != nil {
		t.Fatal(err)
	}
	bound := kubeapitest.TokenRequest{Namespace: attestNS, ServiceAccount: attestSA, Pod: "orker-0", PodUID: uid,
		ExpirationSeconds: 600, Audiences: []string{attestAudience}}
	jwks, err := s.JWKS(ctx)
	if err != nil {
		t.Fatal(err)
	}
	a := clusterAuthenticator(t, "", time.Now)
	a.Keys["cluster"] = fileKeys(t, a, "cluster", jwks, time.Now)

	start := time.Now()
	tok, err := s.Token(ctx, bound)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := requestWith(ctx, a, tok); err != nil {
		t.Fatalf("the fresh token: %v", err)
	}
	edge := tokenTime(t, tok, "exp").Add(a.Leeway)
	untilInstant(ctx, t, edge.Add(-5*time.Second))
	if _, err := requestWith(ctx, a, tok); err != nil {
		t.Fatalf("5 s before exp + leeway, on the wall clock: %v", err)
	}
	untilInstant(ctx, t, edge.Add(time.Second))
	if _, err := requestWith(ctx, a, tok); jwt.ReasonOf(err) != jwt.ReasonExpired {
		t.Fatalf("1 s past exp + leeway, on the wall clock: %v; want refused as expired", err)
	}
	next, err := s.Token(ctx, bound)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := requestWith(ctx, a, next); err != nil {
		t.Fatalf("control: the token the API server issued next for the pod: %v", err)
	}
	t.Logf("waited %s on the wall clock for a 600 s token's exp + %s", time.Since(start).Round(time.Second), a.Leeway)
}

// TestIntegration_SPIREAttestation_SVIDRotation: an Orker's engine client
// reads spiffe-helper's own SVID file, which the helper rewrites at half the
// SVID's TTL, and every call across at least two rewrites succeeds, each
// carrying the token the file held. Cover:
// TestIntegration_SPIREAttestation/TokenFileSwap, which swaps the file by
// hand; the helper's own rewrite is proved only here. About five minutes.
func TestIntegration_SPIREAttestation_SVIDRotation(t *testing.T) {
	const ttl = 2 * time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	sp, err := spiretest.Start(ctx, t, spiretest.Options{Root: attestRoot(t), WorkloadPath: "/orkers/main/o1",
		SVIDTTL: ttl, ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	skipWithoutImage(t, err, spiretest.ErrNoImage)
	a := spireAuthenticator(t, sp, "spiffe://"+sp.TrustDomain+"/orkers/", time.Now)

	svc, _ := accessWriter(t)
	path, handler := orkstackv1connect.NewAuthServiceHandler(authHandler{svc: svc})
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	var mu sync.Mutex
	seen := map[string]bool{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")] = true
		mu.Unlock()
		authn.Middleware(mux, authn.MiddlewareOptions{Mode: authn.ModeEnforce, Mux: mux, Authenticator: a}).ServeHTTP(w, r)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := orker.NewEngineClient(orker.EngineSettings{URL: srv.URL, CAFile: caFile, Method: orker.EngineAuthTokenFile, TokenFile: sp.SVIDPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)

	// Two rewrites at half the TTL, and a margin.
	start := time.Now()
	calls := 0
	for until := start.Add(ttl + ttl/2 + 30*time.Second); time.Now().Before(until); calls++ {
		resp, err := client.Whoami(ctx)
		if err != nil {
			t.Fatalf("call %d, %s in: %v", calls, time.Since(start).Round(time.Second), err)
		}
		if resp.GetAttestor() != "spiffe" || resp.GetOrkerId() != "spire/main/o1" {
			t.Fatalf("call %d answered %v", calls, resp)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(2 * time.Second): // the pace of the calls, not a wait for anything
		}
	}
	mu.Lock()
	tokens := len(seen)
	mu.Unlock()
	if tokens < 3 {
		t.Fatalf("the engine saw %d distinct SVIDs over %d calls in %s; want the first and at least two rewrites",
			tokens, calls, time.Since(start).Round(time.Second))
	}
	t.Logf("%d calls over %s, every one accepted, carrying %d SVIDs the helper wrote (TTL %s)",
		calls, time.Since(start).Round(time.Second), tokens, ttl)
}
