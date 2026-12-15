package dsl

import (
	"fmt"
	"maps"
	"regexp"
	"strings"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/names"
)

// A task's credentials (docs/DSL.md, "Credentials"): each a bundle of files
// a provider issues for each attempt, as one of the namespace's grants.
// Rules 62 to 64 are held here, and rule 60 in the awaited, sleeping and
// composed tasks' own lists. What a credential's grant and provider allow is
// checked with the namespace and the deployment in hand, at validate, create
// and submit; this file holds what the document alone says.

// credentialNamePattern is a credential's and a grant's name, for the
// schema; provider.ValidCredentialName and ValidGrantName hold the same rule.
var credentialNamePattern = regexp.MustCompile(names.PatternN(63))

// credentialDocument is one entry of a task's credentials.
type credentialDocument struct {
	Name  string `yaml:"name"`
	Grant string `yaml:"grant"`
	// Path is where the provider issues from; absent for a credential that
	// is the login itself.
	Path string `yaml:"path"`
	// Params are literal strings, for a path the provider writes.
	Params map[string]string `yaml:"params"`
	// Refresh is required (absent) or best_effort.
	Refresh string `yaml:"refresh"`
}

// compileCredentials maps a task's credentials to the proto.
func compileCredentials(taskIndex int, td taskDocument) ([]*orkstackv1.CredentialRef, error) {
	var out []*orkstackv1.CredentialRef
	for i, d := range td.Credentials {
		refresh, ok := refreshWords[d.Refresh]
		if !ok {
			return nil, validationError(fmt.Sprintf("tasks[%d].credentials[%d].refresh", taskIndex, i), fmt.Errorf(
				"task %q: credential %q's refresh %q is required or best_effort", td.ID, d.Name, d.Refresh))
		}
		ref := &orkstackv1.CredentialRef{Name: d.Name, Grant: d.Grant, Path: d.Path, Refresh: refresh}
		if len(d.Params) > 0 {
			ref.Params = maps.Clone(d.Params)
		}
		out = append(out, ref)
	}
	return out, nil
}

// validateCredentials holds a container task's credentials to rule 64, then
// to rules 62 and 63, which an event source's credentials share
// (provider.CredentialsRefusal).
func validateCredentials(taskIndex int, task *orkstackv1.Task) error {
	creds := task.GetCredentials()
	if len(creds) == 0 {
		return nil
	}
	// Rule 64, first, so the refusal names the fan-out: every item holds the
	// same credentials. A template there would fail rule 62 too.
	if task.GetEach() != nil && len(creds) <= provider.MaxCredentials {
		for i, c := range creds {
			for _, field := range []struct{ name, value string }{{"name", c.GetName()}, {"grant", c.GetGrant()}, {"path", c.GetPath()}} {
				if strings.Contains(field.value, "{{") {
					return validationError(fmt.Sprintf("tasks[%d].credentials[%d].%s", taskIndex, i, field.name), fmt.Errorf(
						"task %q: a fan-out's credentials are the same for every item, so credential %q's %s is not a template", task.GetId(), c.GetName(), field.name))
				}
			}
		}
	}
	// Rule 62: the name, the grant, the path and the params' shape.
	// Rule 63: params are literals, never templates.
	if r := provider.CredentialsRefusal(creds); r != nil {
		return validationError(refPath(taskIndex, "credentials", r), fmt.Errorf("task %q: %s", task.GetId(), r.Message))
	}
	return nil
}

// The bounds of a secret's ciphertext (rule 65).
const (
	MaxCiphertextChars     = provider.MaxCiphertextChars
	MaxCiphertextTaskBytes = provider.MaxCiphertextBytes
)

// validateProviderSecrets holds a container task's provider secrets to rule
// 65, which an event source's secrets share (provider.GrantSecretsRefusal).
// Whether the provider is declared, decrypts, and the grant admits this
// Orkflow is checked with the deployment and the namespace in hand.
func validateProviderSecrets(taskIndex int, task *orkstackv1.Task) error {
	if r := provider.GrantSecretsRefusal(task.GetSecrets()); r != nil {
		return validationError(refPath(taskIndex, "secrets", r), fmt.Errorf("task %q: %s", task.GetId(), r.Message))
	}
	return nil
}

// canonicalCredentials is a task's credentials as its canonical form holds
// them, or nil when it declares none.
func canonicalCredentials(t *orkstackv1.Task) []any {
	if len(t.GetCredentials()) == 0 {
		return nil
	}
	out := make([]any, 0, len(t.GetCredentials()))
	for _, c := range t.GetCredentials() {
		entry := map[string]any{
			"name":    c.GetName(),
			"grant":   c.GetGrant(),
			"path":    c.GetPath(),
			"refresh": int64(c.GetRefresh()),
		}
		if len(c.GetParams()) > 0 {
			params := map[string]any{}
			for k, v := range c.GetParams() {
				params[k] = v
			}
			entry["params"] = params
		}
		out = append(out, entry)
	}
	return out
}
