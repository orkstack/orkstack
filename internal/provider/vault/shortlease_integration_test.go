//go:build integration

package vault

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_VaultLeaseTooShortIsRefused: a secret whose own ttl is under
// what a credential must have is refused, naming its ttl, from the one login:
// nothing asked again would change it.
func TestIntegration_VaultLeaseTooShortIsRefused(t *testing.T) {
	s := newStandOf(t, true, "")
	s.do("POST", "kv/creds/brief", map[string]string{"username": "u-app", "password": "brief-password-value", "ttl": "20s"})
	sess, err := s.login("app")
	must.OK(t, err)
	t.Cleanup(func() { _ = sess.Close(s.ctx) })
	_, err = sess.Credential(s.ctx, parsed(t, s.provider(), provider.KindCredential, "kv/creds/brief"))
	if provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "lease-ttl-") || !strings.Contains(err.Error(), "-under-30s") {
		t.Fatalf("a secret of a 20s ttl = %v; want it refused, naming its ttl", err)
	}
	sess.mu.Lock()
	logins := len(sess.logins)
	sess.mu.Unlock()
	if logins != 1 {
		t.Fatalf("%d logins; want the one it was read with", logins)
	}
}
