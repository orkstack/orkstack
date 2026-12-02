package accessdoc_test

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/accessdoc"
)

// storedDoc is a document as the store holds it: pins, key ids and dates
// the export leaves out.
func storedDoc() *orkstackv1.AccessDocument {
	return &orkstackv1.AccessDocument{
		SchemaVersion: 1, Revision: 7, Etag: "e1",
		Roles: []*orkstackv1.Role{{Name: "release-manager", Description: "Promote: and roll back", Permissions: []string{"orkflow.read", "orkflow.promote"}}},
		Bindings: []*orkstackv1.Binding{
			{Name: "devs", Role: "developer", Scope: "namespace:payments", Subjects: []string{"group:corp:payments-eng"}, ScopeId: "ns-1"},
			{Name: "gpu", Role: "orker", Scope: "pool:gpu", Subjects: []string{"cert:spiffe://acme.dev/orker/gpu-*"}, OrkerIdsAny: true},
		},
		ServiceAccounts: []*orkstackv1.ServiceAccount{{Name: "bot", Description: "nightly",
			Keys: []*orkstackv1.ServiceAccountKey{{Kid: "k1", PublicKeyPem: "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"}}}},
		Disabled: []string{"user:corp:mallory@acme.dev"},
	}
}

func TestExport_IsTheDocumentAPlanMakesNoChangeFrom(t *testing.T) {
	stored := storedDoc()
	yaml, err := accessdoc.Export(stored)
	if err != nil {
		t.Fatal(err)
	}
	for _, leaked := range []string{"ns-1", "k1", "revision", "etag", "scope_id", "schema_version"} {
		if strings.Contains(yaml, leaked) {
			t.Errorf("the export holds %q:\n%s", leaked, yaml)
		}
	}
	if !strings.HasPrefix(yaml, "apiVersion: orkstack/v1\nkind: Access\n") || strings.Contains(yaml, "{") || strings.Contains(yaml, "[") {
		t.Errorf("the export is not block style under its header:\n%s", yaml)
	}
	authored, err := accessdoc.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("the export does not parse: %v\n%s", err, yaml)
	}
	plan, err := accessdoc.PlanAccess(stored, authored, accessdoc.Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range plan.Steps {
		if accessdoc.Actionable(s.GetAction()) {
			t.Errorf("a plan from the export has a step: %s", s.GetSummary())
		}
	}
}

func TestExport_AnEmptyStoreIsTheHeaderAlone(t *testing.T) {
	for _, stored := range []*orkstackv1.AccessDocument{nil, {}} {
		yaml, err := accessdoc.Export(stored)
		if err != nil || yaml != "apiVersion: orkstack/v1\nkind: Access\n" {
			t.Fatalf("Export(%v) = %q, %v", stored, yaml, err)
		}
	}
}
