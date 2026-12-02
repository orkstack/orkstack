package authn

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
)

// spiffeHelperFile is a JWT bundle file as spiffe-helper 0.12.1 writes it: a
// JSON object of trust domain to the standard base64 of a JWK set.
func spiffeHelperFile(t *testing.T, td string, entries ...string) []byte {
	t.Helper()
	inner := `{"keys":[` + strings.Join(entries, ",") + `]}`
	return []byte(`{"` + td + `":"` + base64.StdEncoding.EncodeToString([]byte(inner)) + `"}`)
}

func jwkWithUse(t *testing.T, k jwt.PublicKey, kid, use string) string {
	t.Helper()
	raw, err := k.MarshalJWK(kid)
	if err != nil {
		t.Fatal(err)
	}
	if use == "" {
		return strings.Replace(string(raw), `"use":"sig",`, "", 1)
	}
	return strings.Replace(string(raw), `"use":"sig"`, `"use":"`+use+`"`, 1)
}

func spiffeIssuer(file string) *Issuer {
	return &Issuer{Name: "spire", Issuer: "https://spire.acme.dev", JWKSFile: file,
		Attests: AttestsSPIFFE, SPIFFEIDPrefix: "spiffe://acme.dev/orker", MaxStale: MaxAttestingStale}
}

func TestKeyCache_SPIFFEKeySet(t *testing.T) {
	jwtKey, x509Key := newSigner(t).Public(), newSigner(t).Public()
	file := spiffeHelperFile(t, "acme.dev", jwkWithUse(t, jwtKey, "jwt", ""), jwkWithUse(t, x509Key, "x509", "x509-svid"))
	path := filepath.Join(t.TempDir(), "bundle.json")
	if err := os.WriteFile(path, file, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("an attests: spiffe entry reads spiffe-helper's file in its trust domain", func(t *testing.T) {
		k, err := NewKeyCache(spiffeIssuer(path), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := k.Key(context.Background(), "jwt"); !ok || err != nil {
			t.Fatalf("jwt authority: %v %v", ok, err)
		}
		if _, ok, _ := k.Key(context.Background(), "x509"); ok {
			t.Fatal("an x509-svid key verifies a token")
		}
	})
	t.Run("another trust domain's file is refused", func(t *testing.T) {
		i := spiffeIssuer(path)
		i.SPIFFEIDPrefix = "spiffe://other.dev/orker"
		if _, err := NewKeyCache(i, nil, nil); err == nil || !strings.Contains(err.Error(), "other.dev") {
			t.Fatalf("got %v; want a refusal naming the trust domain", err)
		}
	})
	t.Run("an entry that attests nothing does not read it", func(t *testing.T) {
		if _, err := NewKeyCache(&Issuer{Name: "spire", Issuer: "spiffe://acme.dev", JWKSFile: path}, nil, nil); err == nil {
			t.Fatal("a plain issuer read spiffe-helper's wrapper")
		}
	})
	t.Run("a fetched SPIFFE bundle counts its jwt-svid keys only", func(t *testing.T) {
		f := newFakeIssuer(t)
		f.mu.Lock()
		f.jwks = []byte(`{"spiffe_sequence":3,"spiffe_refresh_hint":300,"keys":[` +
			jwkWithUse(t, jwtKey, "jwt", "jwt-svid") + "," + jwkWithUse(t, x509Key, "x509", "x509-svid") + `]}`)
		f.mu.Unlock()
		i := spiffeIssuer("")
		i.Issuer = f.srv.URL
		k, err := NewKeyCache(i, f.srv.Client(), newClock().now)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := k.Key(context.Background(), "jwt"); !ok || err != nil {
			t.Fatalf("jwt authority: %v %v", ok, err)
		}
		if _, ok, _ := k.Key(context.Background(), "x509"); ok {
			t.Fatal("an x509-svid key verifies a token")
		}
	})
}

// A fetched set with no key that verifies a token is a failed fetch, never a
// set to serve: it is reported as one, not as an unknown kid.
func TestKeyCache_FetchedSetWithNoUsableKey(t *testing.T) {
	x509Key := newSigner(t).Public()
	f := newFakeIssuer(t)
	f.mu.Lock()
	f.jwks = []byte(`{"keys":[` + jwkWithUse(t, x509Key, "x509", "x509-svid") + `]}`)
	f.mu.Unlock()
	i := spiffeIssuer("")
	i.Issuer = f.srv.URL
	k, err := NewKeyCache(i, f.srv.Client(), newClock().now)
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := k.Key(context.Background(), "x509")
	said := false
	for e := err; e != nil; e = errors.Unwrap(e) {
		said = said || strings.Contains(e.Error(), "no key that verifies")
	}
	if ok || jwt.ReasonOf(err) != jwt.ReasonUnavailable || !said {
		t.Fatalf("got %v, %v; want unavailable, caused by a set holding no key that verifies", ok, err)
	}
}

// A key-set fetch accepts the JWK set media type (RFC 7517 §8.5): a
// Kubernetes API server's /openid/v1/jwks produces application/jwk-set+json
// alone and refuses a request that accepts only application/json.
func TestKeyCache_AcceptsTheJWKSetMediaType(t *testing.T) {
	a := newSigner(t).Public()
	f := newFakeIssuer(t, a)
	k := cacheFor(t, f, newClock(), time.Hour)
	if _, ok, err := k.Key(context.Background(), kidOf(a)); !ok || err != nil {
		t.Fatalf("lookup: %v %v", ok, err)
	}
	f.mu.Lock()
	accept := f.keysAccept
	f.mu.Unlock()
	if !strings.Contains(accept, "application/jwk-set+json") || !strings.Contains(accept, "application/json") {
		t.Fatalf("Accept %q; want application/jwk-set+json and application/json", accept)
	}
}

// An attesting issuer's fetched set is fresh for at most 15 min whatever its
// Cache-Control says, so a retired attestor key verifies for at most that plus
// max_stale (§3.4); another issuer's keeps the hour.
func TestKeyCache_AttestingFetchedSetAge(t *testing.T) {
	for _, tc := range []struct {
		name    string
		attests Attestor
		refetch time.Duration
	}{
		{"attesting", AttestsKubernetes, MaxAttestingKeySetAge},
		{"not attesting", "", MaxKeySetAge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newSigner(t).Public()
			f := newFakeIssuer(t, a)
			f.cacheControl = "max-age=86400"
			c := newClock()
			i := &Issuer{Name: "cluster", Issuer: f.srv.URL, MaxStale: MaxAttestingStale, Attests: tc.attests}
			k, err := NewKeyCache(i, f.srv.Client(), c.now)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			_, _, _ = k.Key(ctx, kidOf(a))
			c.advance(tc.refetch - time.Second)
			_, _, _ = k.Key(ctx, kidOf(a))
			if f.fetches.Load() != 1 {
				t.Fatalf("refetched before %s", tc.refetch)
			}
			c.advance(time.Second)
			_, _, _ = k.Key(ctx, kidOf(a))
			if f.fetches.Load() != 2 {
				t.Fatalf("not refetched at %s: %d fetches", tc.refetch, f.fetches.Load())
			}
		})
	}
}

// unreachableKeys is a key source whose keys cannot be had now, as a fetch
// that fails past max_stale answers.
type unreachableKeys struct{}

func (unreachableKeys) Key(context.Context, string) (jwt.PublicKey, bool, error) {
	return jwt.PublicKey{}, false, jwt.Unavailable("issuer \"cluster\"'s keys could not be refreshed", errors.New("keys unreachable"))
}

// TestAuthenticate_NeverLogsBearer: every line the authenticator writes for an
// attested request, accepted, refused or unavailable, holds no part of the
// token; a refused attestation is logged at debug naming its rule (§3.3).
func TestAuthenticate_NeverLogsBearer(t *testing.T) {
	doc := strings.Replace(k8sAttesting, "      - RS256", "      - ES256", 1)
	set, err := ParseIssuers([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	signer := newSigner(t)
	keys, _ := jwt.StaticByThumbprint(signer.Public())
	const sa = "system:serviceaccount:orkstack-gpu:orker"
	token := func(ns string) string {
		tok, err := signer.Sign("JWT", map[string]any{"iss": "https://oidc.prod-east.acme.dev", "sub": sa,
			"aud": "https://ork.acme.dev/orker", "iat": now0.Unix(), "exp": now0.Add(5 * time.Minute).Unix(),
			"kubernetes.io": pod(ns, "orker-0", "6f1c")})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	for _, tc := range []struct {
		name   string
		ns     string
		keys   jwt.KeySource
		status int
		logged string
	}{
		{"accepted", "orkstack-gpu", keys, http.StatusOK, ""},
		{"refused", "default", keys, http.StatusUnauthorized, "pod_namespaces"},
		{"unavailable", "orkstack-gpu", unreachableKeys{}, http.StatusServiceUnavailable, "unavailable"},
		{"malformed", "", keys, http.StatusUnauthorized, "refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			bound, err := CompileAttested([]authz.OrkerEntry{{Subject: "claims:cluster:sub=" + sa, Pool: "gpu", Attested: "kubernetes"}}, set)
			if err != nil {
				t.Fatal(err)
			}
			auth := &Authenticator{Issuers: set, Keys: map[string]jwt.KeySource{"cluster": tc.keys}, Leeway: time.Minute,
				Now: func() time.Time { return now0 }, Attested: bound}
			mux := http.NewServeMux()
			mux.Handle("/api/{x}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
			h := Middleware(mux, MiddlewareOptions{Mode: ModeEnforce, Mux: mux, Authenticator: auth, Logger: logger})
			tok := token(tc.ns)
			if tc.ns == "" {
				tok = "eyJhbGciOiJFUzI1NiJ9.bm90IGpzb24gYXQgYWxs.c2lnbmF0dXJlLW9mLW5vdGhpbmc"
			}
			req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status %d; want %d", rec.Code, tc.status)
			}
			out := buf.String() + rec.Body.String()
			for i, part := range strings.Split(tok, ".") {
				if len(part) >= 8 && strings.Contains(out, part[:8]) {
					t.Fatalf("part %d of the token reached a log line or the answer:\n%s", i, out)
				}
			}
			if tc.logged != "" && !strings.Contains(buf.String(), tc.logged) {
				t.Fatalf("the log does not name %q:\n%s", tc.logged, buf.String())
			}
		})
	}
}
