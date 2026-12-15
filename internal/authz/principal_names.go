package authz

import (
	"fmt"
	"regexp"

	"github.com/orkstack/orkstack/pkg/names"
)

// principalNamePattern is the rule for the two names that are part of who a
// caller is: an issuer's name (`user:<issuer>:<sub>`, its sign-in redirect
// URI) and a service account's name (`serviceaccount:<name>`, the signed `iss`
// of its assertions). They keep the hyphenated rule every other name left for
// snake_case (pkg/names), because a rename would change principals recorded
// in idempotency claims, binders, consents and sign-in records, and redirect
// URIs registered at identity providers (AGENTS.md §7; decision E158-D12).
// The built-in `break-glass` follows it.
var principalNamePattern = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// MaxServiceAccountNameBytes bounds a service account's name.
const MaxServiceAccountNameBytes = 200

// PrincipalNamePattern is the rule issuer and service-account names follow,
// for a schema that states it.
func PrincipalNamePattern() string { return principalNamePattern.String() }

// ValidIssuerName reports why name cannot name a trusted issuer, or nil. The
// one rule for an issuer's name, held by authn when it reads ORK_AUTH_ISSUERS
// and by a binding that names one.
func ValidIssuerName(name string) error {
	if name == "" || len(name) > maxIssuerNameBytes || !principalNamePattern.MatchString(name) {
		return fmt.Errorf("issuer name %q is not %s of at most %d bytes", name, principalNamePattern, maxIssuerNameBytes)
	}
	return nil
}

// ValidServiceAccountName reports why name cannot name a service account, or
// nil.
func ValidServiceAccountName(name string) error {
	if name == "" || len(name) > MaxServiceAccountNameBytes || !principalNamePattern.MatchString(name) {
		return fmt.Errorf("service account name %q is not %s of at most %d bytes", name, principalNamePattern, MaxServiceAccountNameBytes)
	}
	return nil
}

// PrincipalNameRules is the table of the two principal-name rules, for the
// UI's generated name rules (internal/schemas), in a fixed order: the issuer's
// name, then the service account's. pkg/names stays a leaf; the generator reads
// both tables.
func PrincipalNameRules() []names.Rule {
	pattern := principalNamePattern.String()
	return []names.Rule{
		names.NewRule("issuerName", pattern, maxIssuerNameBytes),
		names.NewRule("serviceAccountName", pattern, MaxServiceAccountNameBytes),
	}
}
