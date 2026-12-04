package api

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
)

// TestAttemptRefusals_NameAnUnattestedCaller: a mint or a commit refused
// because the caller is not attested at an attested pool says so, naming
// ORKER_NOT_ATTESTED and the pool, so the Orker's task fails with its cause;
// every other denial keeps the generic text, and both stay PermissionDenied.
func TestAttemptRefusals_NameAnUnattestedCaller(t *testing.T) {
	s := &Service{}
	ctx := context.Background()
	denial := func(reason string, perm authz.Permission) *mintDenied {
		return &mintDenied{perm: perm, pool: "gpu",
			err: deniedAsConnect(&authz.DeniedError{Subject: "service:dev:orker", Permission: perm, Scope: "pool:gpu", Reason: reason})}
	}
	for _, c := range []struct {
		name    string
		refuse  func(*mintDenied) error
		perm    authz.Permission
		generic string
	}{
		{"mint", func(d *mintDenied) error {
			return s.mintRefused(ctx, &orkstackv1.MintAttemptTokensRequest{}, nil, d)
		}, authz.PermIdentityTokenMint, "the caller may not mint for this attempt"},
		{"commit", func(d *mintDenied) error {
			return s.commitRefused(ctx, &orkstackv1.CommitResultRequest{}, nil, d)
		}, authz.PermTaskResultCommit, "the caller may not commit a result for this attempt"},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.refuse(denial(authz.ReasonOrkerNotAttested, c.perm))
			if connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Fatalf("code %v; want permission_denied", connect.CodeOf(err))
			}
			for _, want := range []string{c.generic, authz.ReasonOrkerNotAttested, `pool "gpu"`} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("an unattested caller's refusal %q does not say %q", err, want)
				}
			}
			for _, reason := range []string{authz.ReasonPermissionDenied, authz.ReasonPrincipalDisabled} {
				err := c.refuse(denial(reason, c.perm))
				if connect.CodeOf(err) != connect.CodePermissionDenied || !strings.HasSuffix(err.Error(), c.generic) {
					t.Errorf("%s: refusal %q; want the generic %q", reason, err, c.generic)
				}
			}
		})
	}
}
