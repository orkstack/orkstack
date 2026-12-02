//go:build integration

package vault

import (
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_VaultLeaseReadLateInItsLogin: Vault cuts a lease to what is
// left of the token that reads it. One read when the login has less left than
// a credential must have is read once more from a fresh login and lives as
// the secret's own ttl allows; under a role whose logins are always too short,
// the credential is refused, naming the lease's ttl.
func TestIntegration_VaultLeaseReadLateInItsLogin(t *testing.T) {
	s := newStandOf(t, true, "")
	s.do("POST", "kv/creds/app", map[string]string{"username": "u-app", "password": "leased-password-value", "ttl": "5m"})
	s.role("brief", map[string]any{"token_ttl": "40s", "token_max_ttl": "40s", "token_policies": []string{"app"}})
	s.role("tiny", map[string]any{"token_ttl": "25s", "token_max_ttl": "25s", "token_policies": []string{"app"}})
	p := s.provider()
	ref := parsed(t, p, provider.KindCredential, "kv/creds/app")

	sess, err := s.login("brief")
	must.OK(t, err)
	t.Cleanup(func() { _ = sess.Close(s.ctx) })
	first, err := sess.current()
	must.OK(t, err)
	// Until the login has less left than a credential must have.
	s.aged("POST", "auth/token/lookup-accessor", "ttl", map[string]string{"accessor": first.accessor}, provider.MinBundleLifetime+4*time.Second)
	b, err := sess.Credential(s.ctx, ref)
	must.OKf(t, err, "a lease read late in its login")
	now, err := sess.current()
	must.OK(t, err)
	if now == first || b.Lifetime < provider.MinBundleLifetime || b.Lifetime > 40*time.Second || string(b.Files["password"]) != "leased-password-value" {
		t.Fatalf("read for %s from a fresh login %v; want a lease of the new login's 40s", b.Lifetime, now != first)
	}

	tiny, err := s.login("tiny")
	must.OK(t, err)
	t.Cleanup(func() { _ = tiny.Close(s.ctx) })
	if _, err := tiny.Credential(s.ctx, ref); provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "-under-30s") {
		t.Fatalf("a lease under a role whose logins are 25s = %v", err)
	}
	if n := len(tiny.logins); n != 2 {
		t.Fatalf("%d logins; want the first and one fresh one", n)
	}
}
