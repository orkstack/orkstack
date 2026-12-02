package authn

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
