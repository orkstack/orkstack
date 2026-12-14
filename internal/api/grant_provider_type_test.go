package api

import (
	"context"
	"errors"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestGrantProviderType: a grant resolves to the type of the provider it
// names; a grant the namespace lacks, and a provider the engine does not
// declare, resolve to "" so the credential hint says nothing.
func TestGrantProviderType(t *testing.T) {
	policy := artifacts.NamespacePolicy{Grants: map[string]artifacts.Grant{
		"deployer": {Provider: "kms"},
		"vaulted":  {Provider: "transit"},
		"ghost":    {Provider: "undeclared"},
	}}
	resolve := (&Service{providers: payloadKeyProviders(t)}).grantProviderType(policy)
	for grant, want := range map[string]string{"deployer": "aws", "vaulted": "vault", "ghost": "", "missing": ""} {
		if got := resolve(grant); got != want {
			t.Errorf("grantProviderType(%q) = %q, want %q", grant, got, want)
		}
	}
}

// TestCredentialEnvIssues: the grant is resolved from the stored identity
// policy, never from the namespace document (which holds none): a task that
// holds a credential under an aws grant and sets no AWS_* variable is warned;
// an unreadable policy warns that the check was not made; a document with no
// credential reads no policy.
func TestCredentialEnvIssues(t *testing.T) {
	ctx := context.Background()
	ns := &orkstackv1.Namespace{Name: "payments"}
	wf := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "keys",
		Credentials: []*orkstackv1.CredentialRef{{Name: "aws", Grant: "deployer"}}}}}
	stored := &stubPolicies{policy: artifacts.NamespacePolicy{Grants: map[string]artifacts.Grant{"deployer": {Provider: "kms"}}}}
	issues := (&Service{providers: payloadKeyProviders(t), namespacePolicies: stored}).credentialEnvIssues(ctx, ns, wf)
	if len(issues) != 1 || issues[0].GetSeverity() != orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING ||
		!strings.Contains(issues[0].GetMessage(), "AWS_CONFIG_FILE") {
		t.Fatalf("issues = %v", issues)
	}

	down := &stubPolicies{err: errors.New("store down")}
	issues = (&Service{providers: payloadKeyProviders(t), namespacePolicies: down}).credentialEnvIssues(ctx, ns, wf)
	if len(issues) != 1 || !strings.Contains(issues[0].GetMessage(), "could not be checked") {
		t.Fatalf("unreadable policy: issues = %v", issues)
	}

	none := &stubPolicies{}
	plain := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "plain"}}}
	if issues := (&Service{namespacePolicies: none}).credentialEnvIssues(ctx, ns, plain); len(issues) != 0 || none.reads != 0 {
		t.Fatalf("no credential: issues = %v, reads = %d", issues, none.reads)
	}
}
