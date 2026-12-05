//go:build integration

package vault_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/vault"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/vaulttest"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// transitStand is a real Vault of this test's own with a JWT auth mount that
// trusts a key of the test's, two Transit keys, and a role whose policy
// reaches a data key under the first and a wrap under the second. It is the
// stand of vault_integration_test.go in brief: that file is in package vault,
// which internal/api imports, so a test that drives PayloadDataKeys lives
// beside it, in package vault_test.
type transitStand struct {
	ctx    context.Context
	p      provider.Provider
	signer *jwt.Signer
}

func (s *transitStand) token(context.Context) (string, time.Duration, error) {
	now := time.Now()
	tok, err := s.signer.Sign("JWT", map[string]any{"iss": "https://orkstack.test", "sub": "orkstack:run:payments", "aud": "vault.internal",
		"iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(10 * time.Minute).Unix()})
	return tok, 10 * time.Minute, err
}

func newTransitStand(t *testing.T) *transitStand {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	wd, err := os.Getwd()
	must.OK(t, err)
	root, err := dextest.RepoRoot(wd)
	must.OK(t, err)
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	v, err := vaulttest.Start(ctx, vaulttest.Options{Root: root, Dir: t.TempDir(), ProofID: id, Owner: dextest.ProcessOwner()})
	if errors.Is(err, vaulttest.ErrNoImage) && os.Getenv("ORK_REQUIRE_INFRA") != "1" {
		t.Skip(err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		if t.Failed() {
			if out, err := exec.Command("docker", "logs", "--tail", "60", v.ID).CombinedOutput(); err == nil {
				t.Logf("Vault's log:\n%s", out)
			}
		}
		stop, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := v.Stop(stop); err != nil {
			t.Error(err)
		}
	})
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must.OK(t, err)
	signer, err := jwt.NewSigner(crypto.Signer(key))
	must.OK(t, err)
	der, err := x509.MarshalPKIXPublicKey(key.Public())
	must.OK(t, err)
	public := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	do := func(method, path string, in any) {
		t.Helper()
		_, err := v.Do(ctx, method, path, in)
		must.OKf(t, err, "%s %s", method, path)
	}
	do("POST", "sys/auth/jwt", map[string]any{"type": "jwt"})
	do("POST", "auth/jwt/config", map[string]any{"jwt_validation_pubkeys": []string{public}, "bound_issuer": "https://orkstack.test"})
	do("POST", "sys/mounts/transit", map[string]any{"type": "transit"})
	do("POST", "transit/keys/ork-payments", map[string]any{})
	do("POST", "transit/keys/ork-next", map[string]any{})
	do("PUT", "sys/policies/acl/payload-keys", map[string]string{"policy": `path "transit/datakey/plaintext/ork-payments" { capabilities = ["update"] }
path "transit/decrypt/ork-payments" { capabilities = ["update"] }
path "transit/encrypt/ork-next" { capabilities = ["update"] }
path "transit/decrypt/ork-next" { capabilities = ["update"] }`})
	do("POST", "auth/jwt/role/payload-keys", map[string]any{"role_type": "jwt", "user_claim": "sub", "bound_audiences": []string{"vault.internal"},
		"bound_subject": "orkstack:run:payments", "token_ttl": "10m", "token_policies": []string{"payload-keys"}})
	set, err := provider.ParseWith(fmt.Appendf(nil, "providers:\n  vault:\n    type: vault\n    address: %s\n    audience: vault.internal\n    ca_file: %s\n", v.Address, v.CAFile),
		map[string]provider.Type{"vault": vault.Type{}})
	must.OK(t, err)
	p, _ := set.ByName("vault")
	return &transitStand{ctx: ctx, p: p, signer: signer}
}

// TestIntegration_VaultEncryptsADataKey: the key user wraps a data key it
// opened under one Transit key under another, and the new wrap opens to the
// same plaintext; a key its policy does not reach is refused, not
// unavailable.
func TestIntegration_VaultEncryptsADataKey(t *testing.T) {
	s := newTransitStand(t)
	got, err := s.p.Login(s.ctx, "payload-keys", provider.Attempt{Namespace: "payments", RunID: "ork-x", TaskID: "t", Attempt: 1}, s.token)
	must.OK(t, err)
	session := got.(provider.DataKeySession)
	plain, old, err := session.GenerateDataKey(s.ctx, "transit/ork-payments")
	must.OK(t, err)
	wrapped, err := session.EncryptDataKey(s.ctx, "transit/ork-next", plain)
	if err != nil || len(wrapped) == 0 || bytes.Equal(wrapped, old) {
		t.Fatalf("EncryptDataKey = %d bytes, %v", len(wrapped), err)
	}
	again, err := session.DecryptDataKey(s.ctx, "transit/ork-next", wrapped)
	if err != nil || !bytes.Equal(again, plain) {
		t.Fatalf("DecryptDataKey of the new wrap = %v, want the key it was made from", err)
	}
	if _, err := session.EncryptDataKey(s.ctx, "transit/ork-payments", plain); err == nil || provider.ClassOf(err) == provider.Unavailable {
		t.Fatalf("a key the policy does not reach = %v, want a refusal", err)
	}
}

// TestIntegration_VaultRewrapsAStoredDataKey: a data key made under one
// Transit key is wrapped under another by PayloadDataKeys.Rewrap against the
// real provider and the real record store; it keeps its id and its key, a
// repeat moves nothing, and a record whose key is no longer allowed is left
// and reported.
func TestIntegration_VaultRewrapsAStoredDataKey(t *testing.T) {
	s := newTransitStand(t)
	store, err := artifacts.NewRecordStore(s.ctx, artifacts.Config{Backend: "local", LocalDir: t.TempDir()})
	must.OK(t, err)
	selected := artifacts.PayloadKey{Provider: "vault", Principal: "payload-keys", Key: "transit/ork-payments"}
	allowed := func(artifacts.PayloadKey) bool { return true }
	keys := &api.PayloadDataKeys{
		Policy: func(context.Context, string) (*artifacts.PayloadKey, string, error) {
			k := selected
			return &k, "ns_payments", nil
		},
		Provider: func(name string) (provider.Provider, bool) { return s.p, name == "vault" },
		Allowed:  func(k artifacts.PayloadKey) bool { return allowed(k) },
		Token: func(ctx context.Context, _, _, _ string) (string, error) {
			tok, _, err := s.token(ctx)
			return tok, err
		},
		Store: store, Rotate: time.Hour, By: "engine-1", Now: time.Now,
	}
	id, made, err := keys.DataKey(s.ctx, "payments")
	must.OK(t, err)
	before, _, err := store.ReadPayloadKey(s.ctx, "payments", id)
	must.OK(t, err)

	selected.Key = "transit/ork-next"
	res, err := keys.Rewrap(s.ctx, "payments")
	if err != nil || res.Rewrapped != 1 || res.Current != 0 || len(res.Remaining) != 0 {
		t.Fatalf("Rewrap = %+v, %v", res, err)
	}
	after, found, err := store.ReadPayloadKey(s.ctx, "payments", id)
	if err != nil || !found || after.Key != "transit/ork-next" || bytes.Equal(after.Wrapped, before.Wrapped) || after.RewrappedAt.IsZero() {
		t.Fatalf("record after = %+v, %v (before %+v)", after, err, before)
	}
	opened, err := keys.OpenStored(s.ctx, "payments", id)
	if err != nil || opened.ID() != made.ID() {
		t.Fatalf("OpenStored under the new key = %v, %v; want the key made", opened, err)
	}
	if again, err := keys.Rewrap(s.ctx, "payments"); err != nil || again.Rewrapped != 0 || again.Current != 1 {
		t.Fatalf("a repeat = %+v, %v", again, err)
	}

	selected.Key = "transit/ork-payments"
	allowed = func(k artifacts.PayloadKey) bool { return k.Key == "transit/ork-payments" }
	res, err = keys.Rewrap(s.ctx, "payments")
	if err != nil || res.Rewrapped != 0 || len(res.Remaining) != 1 || res.Remaining[0].Reason != "KeyNotAllowed" {
		t.Fatalf("Rewrap with the old key not allowed = %+v, %v", res, err)
	}
}
