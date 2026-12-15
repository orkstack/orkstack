package provider

import (
	"encoding/base64"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/names"
)

// The rules a declared identity, credential and grant secret meet in the
// document that declares it, a task's (docs/DSL.md, rules 59, 62, 63 and 65)
// or an event source's (docs/EVENT_SOURCES.md): one copy, which internal/dsl
// and pkg/eventsources both call. What a grant and a provider allow is judged
// later, with the namespace and the deployment in hand.

// RefRefusal names the entry of a declared list a rule refuses and why. Index
// is the entry's position, -1 for the list itself; Field is the entry's key
// ("" for the list); Message names the entry, never its owner, so a caller
// says whose it is.
type RefRefusal struct {
	Index   int
	Field   string
	Message string
}

func refuseRef(index int, field, format string, args ...any) *RefRefusal {
	return &RefRefusal{Index: index, Field: field, Message: fmt.Sprintf(format, args...)}
}

// MaxIdentities is how many identities one declaration may hold.
const MaxIdentities = 8

// MinIdentityTTLSeconds is the shortest life an identity may ask for (rule
// 59); the deployment's identity.token.min_ttl may hold it higher.
const MinIdentityTTLSeconds = 600

// MaxAudienceBytes bounds an identity's audience.
const MaxAudienceBytes = 255

// MaxIdentityNameBytes bounds an identity's name.
const MaxIdentityNameBytes = 63

// The bounds of a secret's ciphertext (rule 65): each, and all of one
// declaration's together.
const (
	MaxCiphertextChars = 8192
	MaxCiphertextBytes = 16 << 10
)

// AudienceRefusal says why audience cannot be a token's aud, or "".
func AudienceRefusal(audience string) string {
	switch {
	case audience == "":
		return "is required"
	case len(audience) > MaxAudienceBytes:
		return fmt.Sprintf("is %d bytes; at most %d", len(audience), MaxAudienceBytes)
	case strings.IndexFunc(audience, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0:
		return "holds whitespace or a control character"
	}
	return ""
}

// IdentitiesRefusal holds identities to rule 59: at most MaxIdentities, each
// with a name of ^[a-z][a-z0-9_]{0,62}$ declared once, an audience, and a
// life of 0 (the deployment's default) or at least MinIdentityTTLSeconds.
func IdentitiesRefusal(ids []*orkstackv1.IdentityRef) *RefRefusal {
	if len(ids) > MaxIdentities {
		return refuseRef(-1, "", "%d identities are declared; at most %d", len(ids), MaxIdentities)
	}
	seen := map[string]bool{}
	for i, id := range ids {
		switch {
		case ValidCredentialName(id.GetName()) != nil:
			return refuseRef(i, "name", "identity name %q must match %s", id.GetName(), names.PatternN(MaxIdentityNameBytes))
		case seen[id.GetName()]:
			return refuseRef(i, "name", "identity %q is declared twice", id.GetName())
		}
		seen[id.GetName()] = true
		if why := AudienceRefusal(id.GetAudience()); why != "" {
			return refuseRef(i, "audience", "identity %q's audience %s", id.GetName(), why)
		}
		if t := id.GetTtlSeconds(); t != 0 && t < MinIdentityTTLSeconds {
			return refuseRef(i, "ttl_seconds", "identity %q's ttl_seconds %d is under %d", id.GetName(), t, MinIdentityTTLSeconds)
		}
	}
	return nil
}

// CredentialsRefusal holds credentials to rules 62 and 63: at most
// MaxCredentials, each with a name declared once, a grant, a path that names
// no field, and params only with a path, of a bounded shape, never templated.
func CredentialsRefusal(creds []*orkstackv1.CredentialRef) *RefRefusal {
	if len(creds) > MaxCredentials {
		return refuseRef(-1, "", "%d credentials are declared; at most %d", len(creds), MaxCredentials)
	}
	seen := map[string]bool{}
	for i, c := range creds {
		switch {
		case ValidCredentialName(c.GetName()) != nil:
			return refuseRef(i, "name", "credential name %q must match %s", c.GetName(), names.PatternN(MaxCredentialNameBytes))
		case seen[c.GetName()]:
			return refuseRef(i, "name", "credential %q is declared twice", c.GetName())
		}
		seen[c.GetName()] = true
		if c.GetGrant() == "" {
			return refuseRef(i, "grant", "credential %q names no grant", c.GetName())
		}
		if err := ValidGrantName(c.GetGrant()); err != nil {
			return refuseRef(i, "grant", "credential %q: %v", c.GetName(), err)
		}
		if c.GetPath() != "" {
			if err := ValidLocator(c.GetPath()); err != nil {
				return refuseRef(i, "path", "credential %q's path: %v", c.GetName(), err)
			}
			if strings.Contains(c.GetPath(), "#") {
				return refuseRef(i, "path", "credential %q's path names a field; a path never does", c.GetName())
			}
		}
		if len(c.GetParams()) == 0 {
			continue
		}
		if c.GetPath() == "" {
			return refuseRef(i, "params", "credential %q sets params with no path", c.GetName())
		}
		if err := ValidParamsShape(c.GetParams()); err != nil {
			return refuseRef(i, "params", "credential %q: %v", c.GetName(), err)
		}
		for _, key := range slices.Sorted(maps.Keys(c.GetParams())) {
			if strings.Contains(c.GetParams()[key], "{{") {
				return refuseRef(i, "params", "credential %q's params %q is a template; params are literal strings", c.GetName(), key)
			}
		}
	}
	return nil
}

// GrantSecretsRefusal holds secrets read through a grant to rule 65: a grant
// names a provider's source, never the Orker's own (env:, file:); a
// provider's source is read only through a grant; the source is a provider
// name and a locator; a ciphertext comes with a grant, is standard base64 of
// at most MaxCiphertextChars, and all of them together decode to at most
// MaxCiphertextBytes. A secret with neither a grant nor a provider's source
// is the Orker's own and not judged here.
func GrantSecretsRefusal(secrets []*orkstackv1.SecretRef) *RefRefusal {
	total := 0
	for i, s := range secrets {
		scheme, locator, hasScheme := SplitSource(s.GetSource())
		own := scheme == "env" || scheme == "file"
		if s.GetGrant() == "" {
			if s.GetCiphertext() != "" {
				return refuseRef(i, "ciphertext", "secret %q has a ciphertext and no grant; a ciphertext is a provider's to decrypt", s.GetName())
			}
			// Any scheme but the Orker's own is a provider's, and a provider
			// is read only as a grant.
			if hasScheme && !own {
				return refuseRef(i, "grant", "secret %q's source %q is a provider's, and a provider's source needs a grant", s.GetName(), printableScheme(scheme))
			}
			continue
		}
		if own {
			return refuseRef(i, "grant", "secret %q names a grant, and its source %q is the Orker's own; a grant is for a provider's source", s.GetName(), scheme+":")
		}
		if err := ValidGrantName(s.GetGrant()); err != nil {
			return refuseRef(i, "grant", "secret %q: %v", s.GetName(), err)
		}
		if err := ValidName(scheme); err != nil {
			return refuseRef(i, "source", "secret %q: %v", s.GetName(), err)
		}
		if err := ValidLocator(locator); err != nil {
			return refuseRef(i, "source", "secret %q's source: %v", s.GetName(), err)
		}
		c := s.GetCiphertext()
		if c == "" {
			continue
		}
		if len(c) > MaxCiphertextChars {
			return refuseRef(i, "ciphertext", "secret %q's ciphertext is %d characters; at most %d", s.GetName(), len(c), MaxCiphertextChars)
		}
		raw, err := base64.StdEncoding.Strict().DecodeString(c)
		// The decoder skips line breaks; a ciphertext is one canonical
		// spelling of its bytes, so a digest names them once.
		if err != nil || base64.StdEncoding.EncodeToString(raw) != c {
			return refuseRef(i, "ciphertext", "secret %q's ciphertext is not standard base64", s.GetName())
		}
		total += len(raw)
	}
	if total > MaxCiphertextBytes {
		return refuseRef(-1, "", "the ciphertexts are %d bytes; at most %d", total, MaxCiphertextBytes)
	}
	return nil
}

// printableScheme is a scheme as a refusal may quote it: the grammar has not
// judged it yet.
func printableScheme(scheme string) string {
	if len(scheme) > 32 || strings.ContainsFunc(scheme, func(r rune) bool { return r < 0x21 || r > 0x7e }) {
		return "the scheme"
	}
	return scheme + ":"
}
