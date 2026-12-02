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

// TestAttestedSub: an attested principal's sub, without its pod's uid, is
// what a claims: binding's sub= reads; the id keeps the uid. A principal not
// attested reads sub from its id as before, so a sub holding `#` can never
// pass for an attested one.
func TestAttestedSub(t *testing.T) {
	sel, err := authz.ParseSubject("claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker")
	if err != nil {
		t.Fatal(err)
	}
	const id = "service:cluster:system:serviceaccount:orkstack-gpu:orker#6f1c"
	attested := &authz.Subject{ID: id, Kind: "service", Issuer: "cluster", AttestedSub: "system:serviceaccount:orkstack-gpu:orker"}
	if !sel.Matches(attested) {
		t.Fatal("an attested pod does not match its service account's binding")
	}
	for name, s := range map[string]*authz.Subject{
		"the same id, not attested": {ID: id, Kind: "service", Issuer: "cluster"},
		"a sub ending in the uid":   {ID: "service:cluster:system:serviceaccount:orkstack-gpu:orker#", Kind: "service", Issuer: "cluster"},
		"another account, attested": {ID: id, Kind: "service", Issuer: "cluster", AttestedSub: "system:serviceaccount:orkstack-gpu:other"},
	} {
		if sel.Matches(s) {
			t.Errorf("%s matched", name)
		}
	}
}
