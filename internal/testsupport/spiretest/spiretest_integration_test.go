//go:build integration

package spiretest

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
)

// TestIntegration_SPIREWritesJWTSVIDs is the stand-in's smoke test: the helper
// writes a JWT-SVID for the audience, issued with `iss` (E63-8) and the
// workload's SPIFFE ID, and the trust domain's bundle of JWT authorities, in
// which the SVID's key is and no key says it is an X.509 authority's (E63-1);
// a JWT authority prepared and activated on demand signs
// the SVIDs the helper writes next, and once the old one is tainted and
// revoked its key leaves the bundle (E63-5). It reports how long the three
// took to be ready and how much memory they hold (E63-9).
func TestIntegration_SPIREWritesJWTSVIDs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	s, err := Start(ctx, t, Options{Root: root + "/../../..", SVIDTTL: 30 * time.Second, ProofID: id, Owner: dextest.ProcessOwner()})
	if errors.Is(err, ErrNoImage) && os.Getenv("ORK_REQUIRE_INFRA") != "1" {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("first SVID in %s; resident: server %s, agent %s, helper %s", s.Ready.Round(100*time.Millisecond),
		memory(ctx, s.ServerID), memory(ctx, s.AgentID), memory(ctx, s.HelperID))

	svid, err := s.SVID()
	must(t, err)
	kid, claims, err := decode(svid)
	must(t, err)
	if claims["iss"] != s.Issuer || claims["sub"] != s.SPIFFEID || !audienceIs(claims["aud"], s.Audience) {
		t.Fatalf("claims %v, want iss %s, sub %s, aud %s", claims, s.Issuer, s.SPIFFEID, s.Audience)
	}
	if life := claims["exp"].(float64) - claims["iat"].(float64); life > 31 || life < 29 {
		t.Errorf("the SVID lives %.0f s, want the 30 s asked", life)
	}
	kids, err := bundleKids(s)
	must(t, err)
	if !slices.Contains(kids, kid) {
		raw, _ := s.BundleFileBytes()
		t.Fatalf("the SVID's key %s is not among the bundle's jwt-svid keys %v; the bundle file:\n%s", kid, kids, raw)
	}

	// Rotation on demand: the new authority's key is in the bundle before it
	// signs, then signs the next SVID; the old one, retired, leaves it.
	old := kid
	oldID, err := s.ActiveJWTAuthority(ctx)
	must(t, err)
	prepared, err := s.PrepareJWTAuthority(ctx)
	must(t, err)
	waitUntil(ctx, t, "the prepared key in the bundle", func() bool {
		now, err := bundleKids(s)
		return err == nil && len(now) > len(kids)
	})
	must(t, s.ActivateJWTAuthority(ctx, prepared))
	var next string
	waitUntil(ctx, t, "an SVID of the new authority", func() bool {
		svid, err := s.SVID()
		if err != nil {
			return false
		}
		got, _, err := decode(svid)
		if err != nil {
			return false // caught mid-write: not yet
		}
		next = got
		return next != old
	})
	must(t, s.TaintAndRevokeJWTAuthority(ctx, oldID))
	waitUntil(ctx, t, "the old key out of the bundle", func() bool {
		now, err := bundleKids(s)
		return err == nil && !slices.Contains(now, old)
	})
	if now, err := bundleKids(s); err != nil || !slices.Contains(now, next) {
		t.Errorf("the new key %s is not in the bundle after the old one left: %v %v", next, now, err)
	}
}

func decode(token string) (string, map[string]any, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", nil, fmt.Errorf("not a JWT: %q", token)
	}
	var header struct {
		Kid string `json:"kid"`
	}
	var claims map[string]any
	for i, into := range []any{&header, &claims} {
		raw, err := base64.RawURLEncoding.DecodeString(parts[i])
		if err != nil {
			return "", nil, err
		}
		if err := json.Unmarshal(raw, into); err != nil {
			return "", nil, err
		}
	}
	return header.Kid, claims, nil
}

func audienceIs(aud any, want string) bool {
	switch a := aud.(type) {
	case string:
		return a == want
	case []any:
		return len(a) == 1 && a[0] == want
	}
	return false
}

// bundleKids are the bundle's JWT authorities' key ids. spiffe-helper's JWT
// bundle file holds JWT authorities only and writes no `use`; a SPIFFE bundle
// marks them `jwt-svid`. A key that says anything else is an error: an X.509
// authority's key never verifies an SVID.
func bundleKids(s *SPIRE) ([]string, error) {
	raw, err := s.Bundle()
	if err != nil {
		return nil, err
	}
	var set struct {
		Keys []struct {
			Kid string `json:"kid"`
			Use string `json:"use"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(raw, &set); err != nil {
		return nil, err
	}
	var kids []string
	for _, k := range set.Keys {
		if k.Use != "" && k.Use != "jwt-svid" {
			return nil, fmt.Errorf("a bundle key %s says use %q, not a JWT authority's", k.Kid, k.Use)
		}
		kids = append(kids, k.Kid)
	}
	return kids, nil
}

func waitUntil(ctx context.Context, t *testing.T, what string, ok func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for !ok() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: not within 90 s", what)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func memory(ctx context.Context, id string) string {
	out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", id).Output()
	if err != nil {
		return "unknown: " + err.Error()
	}
	return strings.TrimSpace(string(out))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
