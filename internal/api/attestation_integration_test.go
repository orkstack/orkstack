//go:build integration

package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/faultproxy"
	"github.com/orkstack/orkstack/internal/testsupport/kubeapitest"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/spiretest"
)

// The attestation audience, and the issuer a test cluster signs with: a
// dotted https host of its own, as §3.3 requires of an attested cluster.
const (
	attestAudience = "https://ork.orkstack.test/orker"
	clusterIssuer  = "https://oidc.cluster-a.orkstack.test"
	attestNS       = "orkstack-gpu"
	attestSA       = "orker"
)

func attestRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root, err := dextest.RepoRoot(wd)
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func attestProofID() string {
	if id := os.Getenv(proof.EnvID); id != "" {
		return id
	}
	return "by-hand"
}

// skipWithoutImage skips a test whose pinned image the daemon lacks, unless
// ORK_REQUIRE_INFRA=1 makes that a failure.
func skipWithoutImage(t *testing.T, err, missing error) {
	t.Helper()
	if errors.Is(err, missing) && os.Getenv("ORK_REQUIRE_INFRA") != "1" {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// tokenPart decodes one of a token's first two parts (0 the header, 1 the
// claims), unverified: what the test reads of a token it was handed.
func tokenPart(t *testing.T, token string, n int) map[string]any {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("not a JWT: %d parts", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[n])
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func tokenTime(t *testing.T, token, claim string) time.Time {
	t.Helper()
	v, ok := tokenPart(t, token, 1)[claim].(float64)
	if !ok {
		t.Fatalf("the token has no %s", claim)
	}
	return time.Unix(int64(v), 0)
}

func tokenKid(t *testing.T, token string) string {
	t.Helper()
	kid, _ := tokenPart(t, token, 0)["kid"].(string)
	return kid
}

// requestWith authenticates one request that carries token as its bearer.
func requestWith(ctx context.Context, a *authn.Authenticator, token string) (*authn.Principal, error) {
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/x", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	return a.Authenticate(ctx, authn.Request{HTTP: req})
}

type attestClock struct{ at time.Time }

func (c *attestClock) now() time.Time { return c.at }

const clusterIssuerDoc = `  cluster:
    issuer: ` + clusterIssuer + `
    kind: service
    attests: kubernetes
    pod_namespaces:
      - ` + attestNS + `
    dedicated: true
    audiences:
      - ` + attestAudience + `
    algorithms:
      - ES256
    max_lifetime: 1h
    max_stale: 5m
`

const ciIssuerDoc = `  ci:
    issuer: https://ci.orkstack.test
    kind: service
    dedicated: true
    audiences:
      - orkstack
    algorithms:
      - ES256
    max_lifetime: 10m
`

// clusterAuthenticator trusts the test cluster as an attesting issuer (and,
// with extra, more entries), binds its one service account, and leaves the
// cluster's key source to the caller.
func clusterAuthenticator(t *testing.T, extra string, now func() time.Time) *authn.Authenticator {
	t.Helper()
	set, err := authn.ParseIssuers([]byte("issuers:\n" + clusterIssuerDoc + extra))
	if err != nil {
		t.Fatal(err)
	}
	attested, err := authn.CompileAttested([]authz.OrkerEntry{{
		Subject: "claims:cluster:sub=system:serviceaccount:" + attestNS + ":" + attestSA, Pool: "gpu", Attested: "kubernetes"}}, set)
	if err != nil {
		t.Fatal(err)
	}
	return &authn.Authenticator{Issuers: set, Keys: map[string]jwt.KeySource{}, Attested: attested, Leeway: time.Minute, Now: now}
}

// fileKeys is a key cache of issuer name of a, reading raw as its jwks_file.
func fileKeys(t *testing.T, a *authn.Authenticator, name string, raw []byte, now func() time.Time) *authn.KeyCache {
	t.Helper()
	path := filepath.Join(t.TempDir(), "jwks.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	i, _ := a.Issuers.ByName(name)
	copied := *i
	copied.JWKSFile = path
	k, err := authn.NewKeyCache(&copied, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// clientTrusting is an https client that trusts caPEM alone.
func clientTrusting(t *testing.T, caPEM []byte) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("no CA certificate")
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
}

// ciSigner signs tokens of the ci entry, a static service issuer: a control.
func ciSigner(t *testing.T) (jwt.KeySource, func(at time.Time) string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := jwt.StaticByThumbprint(signer.Public())
	if err != nil {
		t.Fatal(err)
	}
	return keys, func(at time.Time) string {
		tok, err := signer.Sign("JWT", map[string]any{"iss": "https://ci.orkstack.test", "sub": "build", "aud": "orkstack",
			"iat": at.Unix(), "exp": at.Add(5 * time.Minute).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
}

// TestIntegration_KubernetesAttestation proves the kubernetes attestor against
// a real API server's tokens (e63-design.md §9.3, verify E63-2).
func TestIntegration_KubernetesAttestation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	s, err := kubeapitest.Start(ctx, t, kubeapitest.Options{Root: attestRoot(t), Issuer: clusterIssuer,
		Audiences: []string{attestAudience, "vault"}, ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	skipWithoutImage(t, err, kubeapitest.ErrNoImage)
	for _, ns := range []string{attestNS, "elsewhere"} {
		if err := s.CreateNamespace(ctx, ns); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateServiceAccount(ctx, ns, attestSA); err != nil {
			t.Fatal(err)
		}
	}
	uid, err := s.CreatePod(ctx, attestNS, "orker-0", attestSA)
	if err != nil {
		t.Fatal(err)
	}
	elsewhereUID, err := s.CreatePod(ctx, "elsewhere", "orker-0", attestSA)
	if err != nil {
		t.Fatal(err)
	}
	token := func(r kubeapitest.TokenRequest) string {
		t.Helper()
		if r.ExpirationSeconds == 0 {
			r.ExpirationSeconds = 600
		}
		if r.Audiences == nil {
			r.Audiences = []string{attestAudience}
		}
		tok, err := s.Token(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	bound := kubeapitest.TokenRequest{Namespace: attestNS, ServiceAccount: attestSA, Pod: "orker-0", PodUID: uid}
	jwks, err := s.JWKS(ctx)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("ClaimShape", func(t *testing.T) {
		a := clusterAuthenticator(t, "", time.Now)
		a.Keys["cluster"] = fileKeys(t, a, "cluster", jwks, time.Now)
		p, err := requestWith(ctx, a, token(bound))
		if err != nil {
			t.Fatalf("the pod-bound token: %v", err)
		}
		wantID := "service:cluster:system:serviceaccount:" + attestNS + ":" + attestSA + "#" + uid
		wantOrker := "cluster/" + attestNS + "/orker-0/" + uid
		if p.Attestor != authn.AttestsKubernetes || p.ID != wantID || p.OrkerID != wantOrker {
			t.Fatalf("principal %+v; want attestor kubernetes, id %q, Orker id %q", p, wantID, wantOrker)
		}
		for name, r := range map[string]kubeapitest.TokenRequest{
			"no bound object": {Namespace: attestNS, ServiceAccount: attestSA},
			"two audiences": {Namespace: attestNS, ServiceAccount: attestSA, Pod: "orker-0", PodUID: uid,
				Audiences: []string{attestAudience, "vault"}},
			"a namespace not listed": {Namespace: "elsewhere", ServiceAccount: attestSA, Pod: "orker-0", PodUID: elsewhereUID},
		} {
			if p, err := requestWith(ctx, a, token(r)); err == nil {
				t.Errorf("%s: accepted as %+v", name, p)
			}
		}
		if _, err := requestWith(ctx, a, token(bound)); err != nil {
			t.Fatalf("control, in the same window: the bound token: %v", err)
		}
	})

	t.Run("ExpiryOnInjectedClock", func(t *testing.T) {
		tok := token(bound)
		exp := tokenTime(t, tok, "exp")
		clock := &attestClock{at: exp.Add(time.Minute - time.Second)}
		a := clusterAuthenticator(t, "", clock.now)
		a.Keys["cluster"] = fileKeys(t, a, "cluster", jwks, clock.now)
		if _, err := requestWith(ctx, a, tok); err != nil {
			t.Fatalf("at exp + leeway − 1 s: %v", err)
		}
		clock.at = exp.Add(time.Minute)
		if _, err := requestWith(ctx, a, tok); jwt.ReasonOf(err) != jwt.ReasonExpired {
			t.Fatalf("at exp + leeway: %v; want refused as expired", err)
		}
		next := token(bound)
		clock.at = tokenTime(t, next, "iat").Add(time.Second)
		if _, err := requestWith(ctx, a, next); err != nil {
			t.Fatalf("control: the token the API server issued next for the pod: %v", err)
		}
	})

	t.Run("KeysUnreachable", func(t *testing.T) {
		// The engine's caller may read the cluster's key set, as DEPLOY.md
		// asks of a deployment that pins jwks_uri.
		if _, err := s.Do(ctx, http.MethodPost, "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings", map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
			"metadata": map[string]any{"name": "orkstack-test-discovery"},
			"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "system:service-account-issuer-discovery"},
			"subjects": []any{map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Group", "name": "system:unauthenticated"}},
		}); err != nil {
			t.Fatal(err)
		}
		upstream, err := url.Parse(s.URL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := faultproxy.New(t, upstream.Host)
		// A token that outlives the window below (21 min), so its refusal past
		// max_stale is the keys', never its expiry.
		long := bound
		long.ExpirationSeconds = 3600
		tok := token(long)
		clock := &attestClock{at: tokenTime(t, tok, "iat").Add(time.Second)}
		a := clusterAuthenticator(t, ciIssuerDoc, clock.now)
		i, _ := a.Issuers.ByName("cluster")
		pinned := *i
		pinned.JWKSURI = "https://" + proxy.Addr() + "/openid/v1/jwks"
		client := clientTrusting(t, s.CAPEM)
		// The binding takes effect when the API server's authorizer has read
		// it: wait for the key set to answer through the proxy, and say what
		// it answered if it never does.
		for deadline := time.Now().Add(30 * time.Second); ; {
			resp, err := client.Get(pinned.JWKSURI)
			if err == nil && resp.StatusCode == http.StatusOK {
				resp.Body.Close()
				break
			}
			why := ""
			if err != nil {
				why = err.Error()
			} else {
				body := make([]byte, 512)
				n, _ := resp.Body.Read(body)
				resp.Body.Close()
				why = resp.Status + ": " + string(body[:n])
			}
			if time.Now().After(deadline) {
				t.Fatalf("the key set never answered through the proxy: %s", why)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(500 * time.Millisecond):
			}
		}
		// What the API server answers a fetch that accepts application/json
		// alone, the key cache's request before it named the JWK set type.
		if req, err := http.NewRequestWithContext(ctx, http.MethodGet, pinned.JWKSURI, nil); err == nil {
			req.Header.Set("Accept", "application/json")
			if resp, err := client.Do(req); err == nil {
				t.Logf("a key-set fetch accepting application/json alone is answered %s", resp.Status)
				resp.Body.Close()
			}
		}
		keys, err := authn.NewKeyCache(&pinned, client, clock.now)
		if err != nil {
			t.Fatal(err)
		}
		a.Keys["cluster"] = keys
		ciKeys, ciToken := ciSigner(t)
		a.Keys["ci"] = ciKeys

		if _, err := requestWith(ctx, a, tok); err != nil {
			t.Fatalf("with the keys reachable: %v (cause: %v)", err, errors.Unwrap(err))
		}
		proxy.Cut()
		// Past the set's age (the API server's max-age, held to an attesting
		// issuer's 15 min) and within max_stale (5 min): the last set serves.
		clock.at = clock.at.Add(authn.MaxAttestingKeySetAge + time.Minute)
		if _, err := requestWith(ctx, a, tok); err != nil {
			t.Fatalf("within max_stale, the keys unreachable: %v", err)
		}
		if _, err := requestWith(ctx, a, ciToken(clock.at)); err != nil {
			t.Fatalf("control within the window: a static principal: %v", err)
		}
		clock.at = clock.at.Add(5 * time.Minute)
		_, err = requestWith(ctx, a, tok)
		var ref *authn.Refusal
		if err == nil || (jwt.ReasonOf(err) != jwt.ReasonUnavailable && !(errors.As(err, &ref) && ref.Unavailable)) {
			t.Fatalf("past max_stale: %v; want refused unavailable", err)
		}
		if _, err := requestWith(ctx, a, ciToken(clock.at)); err != nil {
			t.Fatalf("control past the window: a static principal: %v", err)
		}
		if proxy.Stats().Forwarded == 0 {
			t.Fatal("the key set was never fetched through the proxy")
		}
	})
}

// spireIssuerDoc trusts sp as an attesting spiffe issuer under prefix, its
// keys spiffe-helper's bundle file.
func spireIssuerDoc(sp *spiretest.SPIRE, prefix string) string {
	return `issuers:
  spire:
    issuer: ` + sp.Issuer + `
    kind: service
    attests: spiffe
    spiffe_id_prefix: ` + prefix + `
    dedicated: true
    audiences:
      - ` + sp.Audience + `
    algorithms:
      - ES256
      - RS256
    max_lifetime: 10m
    jwks_file: ` + sp.BundlePath + `
`
}

// spireAuthenticator binds the SPIFFE IDs under prefix with a wildcard, and
// reads the keys from spiffe-helper's bundle file.
func spireAuthenticator(t *testing.T, sp *spiretest.SPIRE, prefix string, now func() time.Time) *authn.Authenticator {
	t.Helper()
	set, err := authn.ParseIssuers([]byte(spireIssuerDoc(sp, prefix)))
	if err != nil {
		t.Fatal(err)
	}
	attested, err := authn.CompileAttested([]authz.OrkerEntry{{Subject: "claims:spire:sub=" + prefix + "main/*", Pool: "main", Attested: "spiffe"}}, set)
	if err != nil {
		t.Fatal(err)
	}
	i, _ := set.ByName("spire")
	keys, err := authn.NewKeyCache(i, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	return &authn.Authenticator{Issuers: set, Keys: map[string]jwt.KeySource{"spire": keys}, Attested: attested,
		Leeway: time.Minute, Now: now}
}

// waitForSVID waits for the helper to write an SVID that done accepts.
func waitForSVID(ctx context.Context, t *testing.T, sp *spiretest.SPIRE, done func(string) bool) string {
	t.Helper()
	for {
		if svid, err := sp.SVID(); err == nil && svid != "" && done(svid) {
			return svid
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the helper wrote no such SVID: %v", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// TestIntegration_SPIREAttestation proves the spiffe attestor against real
// JWT-SVIDs and spiffe-helper's real bundle file (e63-design.md §9.3).
func TestIntegration_SPIREAttestation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	sp, err := spiretest.Start(ctx, t, spiretest.Options{Root: attestRoot(t), WorkloadPath: "/orkers/main/o1",
		SVIDTTL: 30 * time.Second, ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	skipWithoutImage(t, err, spiretest.ErrNoImage)
	prefix := "spiffe://" + sp.TrustDomain + "/orkers/"

	t.Run("ClaimShape", func(t *testing.T) {
		a := spireAuthenticator(t, sp, prefix, time.Now)
		svid, err := sp.SVID()
		if err != nil {
			t.Fatal(err)
		}
		p, err := requestWith(ctx, a, svid)
		if err != nil {
			t.Fatalf("the helper's SVID: %v", err)
		}
		if p.Attestor != authn.AttestsSPIFFE || p.ID != "service:spire:"+sp.SPIFFEID || p.OrkerID != "spire/main/o1" {
			t.Fatalf("principal %+v; want attestor spiffe and Orker id spire/main/o1", p)
		}
		outside := spireAuthenticator(t, sp, "spiffe://"+sp.TrustDomain+"/elsewhere/", time.Now)
		if p, err := requestWith(ctx, outside, svid); err == nil {
			t.Fatalf("an SVID outside the prefix was accepted as %+v", p)
		}
	})

	t.Run("TokenFileSwap", func(t *testing.T) {
		a := spireAuthenticator(t, sp, prefix, time.Now)
		svc, _ := accessWriter(t)
		path, handler := orkstackv1connect.NewAuthServiceHandler(authHandler{svc: svc})
		mux := http.NewServeMux()
		mux.Handle(path, handler)
		seen := make(chan string, 8)
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen <- strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			authn.Middleware(mux, authn.MiddlewareOptions{Mode: authn.ModeEnforce, Mux: mux, Authenticator: a}).ServeHTTP(w, r)
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		t.Cleanup(srv.Close)
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
			t.Fatal(err)
		}
		tokenFile := filepath.Join(t.TempDir(), "token")
		first, err := sp.SVID()
		if err != nil {
			t.Fatal(err)
		}
		second := waitForSVID(ctx, t, sp, func(s string) bool { return s != first })
		client, err := orker.NewEngineClient(orker.EngineSettings{URL: srv.URL, CAFile: caFile, Method: orker.EngineAuthTokenFile, TokenFile: tokenFile})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		for n, svid := range []string{first, second, first, second} {
			tmp := tokenFile + ".tmp"
			if err := os.WriteFile(tmp, []byte(svid+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tmp, tokenFile); err != nil {
				t.Fatal(err)
			}
			resp, err := client.Whoami(ctx)
			if err != nil {
				t.Fatalf("call %d: %v", n, err)
			}
			if resp.GetAttestor() != "spiffe" || resp.GetOrkerId() != "spire/main/o1" {
				t.Fatalf("call %d answered %v", n, resp)
			}
			if got := <-seen; got != svid {
				t.Fatalf("call %d: the engine saw another token than the file held", n)
			}
		}
	})

	t.Run("KeyRotation", func(t *testing.T) {
		// The clock is real time plus an offset the test moves on by an
		// interval to make the key cache look at the file again; the leeway
		// (jwt.MaxLeeway) outlasts the 30 s SVIDs' checks here, so expiry never decides here, and a
		// refusal below is checked not to be an expiry.
		var offset time.Duration
		now := func() time.Time { return time.Now().Add(offset) }
		a := spireAuthenticator(t, sp, prefix, now)
		a.Leeway = jwt.MaxLeeway
		old := waitForSVID(ctx, t, sp, func(string) bool { return true })
		oldKid := tokenKid(t, old)
		oldAuthority, err := sp.ActiveJWTAuthority(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := requestWith(ctx, a, old); err != nil {
			t.Fatalf("the old key's SVID: %v", err)
		}
		next, err := sp.PrepareJWTAuthority(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := sp.ActivateJWTAuthority(ctx, next); err != nil {
			t.Fatal(err)
		}
		rotated := waitForSVID(ctx, t, sp, func(s string) bool { return tokenKid(t, s) != oldKid })
		offset += authn.UnknownKidInterval
		if _, err := requestWith(ctx, a, rotated); err != nil {
			t.Fatalf("the new key's SVID, after one interval, with no restart: %v", err)
		}
		if _, err := requestWith(ctx, a, old); err != nil {
			t.Fatalf("control: the old key's SVID before its key is revoked: %v", err)
		}
		if err := sp.TaintAndRevokeJWTAuthority(ctx, oldAuthority); err != nil {
			t.Fatal(err)
		}
		for {
			raw, err := sp.BundleFileBytes()
			if err == nil {
				if set, err := jwt.ParseSPIFFEKeySet(raw, sp.TrustDomain); err == nil {
					if _, held := set.Lookup(oldKid); !held {
						break
					}
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("the bundle kept the revoked key: %v", ctx.Err())
			case <-time.After(200 * time.Millisecond):
			}
		}
		offset += authn.UnknownKidInterval
		if _, err := requestWith(ctx, a, rotated); err != nil {
			t.Fatalf("the new key's SVID after the revocation: %v", err)
		}
		_, err = requestWith(ctx, a, old)
		if err == nil || jwt.ReasonOf(err) == jwt.ReasonExpired {
			t.Fatalf("the revoked key's SVID: %v; want refused for its key", err)
		}
	})
}

// TestIntegration_NoAttestationFromPersonOrTask: a person's token from a real
// Dex is a principal with no attestor, and a task token signed by the
// engine's own issuer is refused at authentication (e63-design.md §9.3).
func TestIntegration_NoAttestationFromPersonOrTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	root := attestRoot(t)
	base, err := os.ReadFile(filepath.Join(root, "deploy", "dex", "config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	// The password grant, so the test holds a person's ID token without a
	// browser.
	config := strings.Replace(string(base), "  skipApprovalScreen: true\n", "  skipApprovalScreen: true\n  passwordConnector: local\n", 1)
	cfgPath := filepath.Join(t.TempDir(), "dex.yaml")
	if err := os.WriteFile(cfgPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	d, err := dextest.Start(ctx, dextest.Options{Root: root, Dir: t.TempDir(), Addr: "127.0.0.1:0",
		WebRedirect: "https://ork.orkstack.test/v1/auth/callback/dex", ConfigFile: cfgPath,
		ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	skipWithoutImage(t, err, dextest.ErrNoImage)
	t.Cleanup(func() { _ = dextest.Stop(context.Background(), d.ID) })
	dexClient, err := dextest.ClientTrusting(d.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := dexClient.PostForm(d.Issuer+"/token", url.Values{"grant_type": {"password"}, "username": {"dev@example.test"},
		"password": {"password"}, "scope": {"openid email groups"}, "client_id": {"orkstack-web"}, "client_secret": {d.WebSecret}})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var answer struct {
		IDToken string `json:"id_token"`
	}
	if err := json.UnmarshalRead(resp.Body, &answer); err != nil || answer.IDToken == "" {
		t.Fatalf("Dex answered %s with no ID token: %v", resp.Status, err)
	}

	a := clusterAuthenticator(t, `  dex:
    issuer: `+d.Issuer+`
    kind: user
    audiences:
      - orkstack-web
    algorithms:
      - RS256
    username_claim: email
    require_verified_email: true
    max_lifetime: 24h
    ca_file: `+d.CAFile+`
`, time.Now)
	dexIssuer, _ := a.Issuers.ByName("dex")
	dexKeys, err := authn.NewKeyCache(dexIssuer, dexClient, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	a.Keys["dex"] = dexKeys
	p, err := requestWith(ctx, a, answer.IDToken)
	if err != nil {
		t.Fatalf("the person's token: %v", err)
	}
	if p.Attestor != "" || p.OrkerID != "" || p.Kind != authn.KindUser {
		t.Fatalf("a person's principal %+v carries an attestor or an Orker id", p)
	}

	// A task token: the engine's own issuer, which no auth.issuers entry
	// names, signing a task's subject under /ork/.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	task, err := signer.Sign("JWT", map[string]any{"iss": "https://ork.orkstack.test", "aud": attestAudience,
		"sub": "spiffe://tasks.orkstack.test/ork/default/build/run-1/compile", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	if p, err := requestWith(ctx, a, task); err == nil {
		t.Fatalf("a task token was a principal: %+v", p)
	}
}
