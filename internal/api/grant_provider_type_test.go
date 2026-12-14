package api

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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
	issues = (&Service{providers: payloadKeyProviders(t), namespacePolicies: down, logger: slog.New(slog.DiscardHandler)}).credentialEnvIssues(ctx, ns, wf)
	if len(issues) != 1 || !strings.Contains(issues[0].GetMessage(), "could not be checked") {
		t.Fatalf("unreadable policy: issues = %v", issues)
	}

	none := &stubPolicies{}
	plain := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "plain"}}}
	if issues := (&Service{namespacePolicies: none}).credentialEnvIssues(ctx, ns, plain); len(issues) != 0 || none.reads != 0 {
		t.Fatalf("no credential: issues = %v, reads = %d", issues, none.reads)
	}
}

// TestCredentialEnvIssues_AnUnreadablePolicyWarnsInPlainWords: the warning a
// caller reads says only that the check was not made; the store's own error
// (its bucket, its key, its backend's words) goes to the engine's log.
func TestCredentialEnvIssues_AnUnreadablePolicyWarnsInPlainWords(t *testing.T) {
	ctx := context.Background()
	ns := &orkstackv1.Namespace{Name: "payments"}
	wf := &orkstackv1.Orkflow{Tasks: []*orkstackv1.Task{{Id: "keys",
		Credentials: []*orkstackv1.CredentialRef{{Name: "aws", Grant: "deployer"}}}}}
	const fault = `get "s3://ork-secret-bucket/metadata/identity/payments.json": connection reset`
	var logged bytes.Buffer
	svc := &Service{providers: payloadKeyProviders(t), namespacePolicies: &stubPolicies{err: errors.New(fault)},
		logger: slog.New(slog.NewTextHandler(&logged, nil))}
	issues := svc.credentialEnvIssues(ctx, ns, wf)
	if len(issues) != 1 || issues[0].GetSeverity() != orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING {
		t.Fatalf("issues = %v; want one warning", issues)
	}
	msg := issues[0].GetMessage()
	if !strings.Contains(msg, "could not be checked") || strings.Contains(msg, "s3://") || strings.Contains(msg, "connection reset") {
		t.Fatalf("warning %q; want a plain sentence without the store's error", msg)
	}
	if line := logged.String(); !strings.Contains(line, "connection reset") || !strings.Contains(line, "payments") {
		t.Fatalf("log %q; want the store's error and the namespace", line)
	}
}
