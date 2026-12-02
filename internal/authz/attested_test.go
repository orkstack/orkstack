package authz_test

import (
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
)

// TestAttestedSPIFFEWildcard: configuration's attested: spiffe entry alone may
// bind a SPIFFE pool by a wildcard-only sub (e63-design.md §4.1); the same
// subject stays refused everywhere else, an access-document binding included.
func TestAttestedSPIFFEWildcard(t *testing.T) {
	const wild = "claims:spire:sub=spiffe://orkers.acme.dev/orker/main/*"
	if _, err := authz.ParseAttestedSubject(wild); err != nil {
		t.Fatalf("an attested: spiffe subject: %v", err)
	}
	if _, err := authz.ParseSubject(wild); err == nil {
		t.Fatal("ParseSubject accepted a wildcard-only claims: subject")
	}
	if _, err := authz.CompileConfiguration(authz.Configuration{Orkers: []authz.OrkerEntry{{Subject: wild, Pool: "main", Attested: "spiffe"}}}); err != nil {
		t.Fatalf("configuration's attested: spiffe entry: %v", err)
	}
	for name, e := range map[string]authz.OrkerEntry{
		"an entry that attests nothing": {Subject: wild, Pool: "main"},
		"an attested: kubernetes entry": {Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:*", Pool: "gpu", Attested: "kubernetes"},
	} {
		if _, err := authz.CompileConfiguration(authz.Configuration{Orkers: []authz.OrkerEntry{e}}); err == nil {
			t.Errorf("%s: a wildcard-only subject was accepted", name)
		}
	}
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1,
		Roles:    []*orkstackv1.Role{{Name: "submitter", Permissions: []string{"run.submit"}}},
		Bindings: []*orkstackv1.Binding{{Name: "spire-pool", Role: "submitter", Scope: "deployment", Subjects: []string{wild}}}}
	if _, err := authz.Compile(doc, nil, time.Unix(1700000000, 0)); err == nil {
		t.Fatal("an access-document binding took the attested: wildcard")
	}
}
