package authz_test

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/authz"
)

// Issuer and service-account names keep the hyphenated rule (E158-D12): every
// other name moved to snake_case, but these are part of a principal.
func TestPrincipalNames_KeepTheirOwnRule(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"break-glass", "ci-bot", "a", "ci2"} {
		if err := authz.ValidServiceAccountName(ok); err != nil {
			t.Errorf("service account %q refused: %v", ok, err)
		}
	}
	for _, ok := range []string{"dex", "corp-okta", strings.Repeat("a", 32)} {
		if err := authz.ValidIssuerName(ok); err != nil {
			t.Errorf("issuer %q refused: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "_a", "a_b", "A", "1a", "a/b", "a:b"} {
		if authz.ValidServiceAccountName(bad) == nil {
			t.Errorf("service account %q accepted", bad)
		}
		if authz.ValidIssuerName(bad) == nil {
			t.Errorf("issuer %q accepted", bad)
		}
	}
	if authz.ValidIssuerName(strings.Repeat("a", 33)) == nil {
		t.Error("an issuer name over 32 bytes accepted")
	}
	if authz.ValidServiceAccountName(strings.Repeat("a", 201)) == nil {
		t.Error("a service account name over 200 bytes accepted")
	}
}
