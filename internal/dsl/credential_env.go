package dsl

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// credentialEnvHints is, by provider type, the variables a well-known tool
// reads to find a credential's files, and the file each should name. It is
// a hint table and no more: OrkStack sets no variable for a credential
// (AGENTS.md §3, the files are the contract), and a type with no entry here
// is never warned about. `vault` has none: no Vault tool reads the path of
// its token from a variable (VAULT_TOKEN holds the value, which an env: may
// not), so there is nothing a task's env: could point at.
var credentialEnvHints = map[string][]credentialEnvHint{
	"aws": {
		{Var: "AWS_CONFIG_FILE", File: "config"},
		{Var: "AWS_SHARED_CREDENTIALS_FILE", File: "credentials"},
	},
}

type credentialEnvHint struct{ Var, File string }

// CredentialEnvWarnings warns, never refuses, for a task that holds a
// credential of a type credentialEnvHints knows while its env: points none
// of that type's variables under the credential's directory. A task whose
// with: names the directory itself reads the files directly, and is not
// warned. providerType says the provider type a grant resolves to, or ""
// when it is not known; an unknown grant is judged elsewhere. Pure.
func CredentialEnvWarnings(wf *orkstackv1.Orkflow, providerType func(grant string) string) []*orkstackv1.ValidationIssue {
	var issues []*orkstackv1.ValidationIssue
	for i, t := range wf.GetTasks() {
		for j, c := range t.GetCredentials() {
			hints := credentialEnvHints[providerType(c.GetGrant())]
			if len(hints) == 0 {
				continue
			}
			dir := "/orkstack/credentials/" + c.GetName() + "/"
			if credentialDirUsed(t, dir, hints) {
				continue
			}
			set := make([]string, len(hints))
			for k, h := range hints {
				set[k] = h.Var + "=" + dir + h.File
			}
			issues = append(issues, &orkstackv1.ValidationIssue{
				Field: fmt.Sprintf("tasks[%d].credentials[%d]", i, j),
				Message: fmt.Sprintf("task %q holds credential %q, but its env: points nothing at the files in %s, so a tool in the image may not find them; "+
					"set one of %s in env:, or read the files yourself",
					t.GetId(), c.GetName(), dir, strings.Join(set, ", ")),
				Severity: orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING,
			})
		}
	}
	return issues
}

// credentialDirUsed is whether one of the hint variables of t's env: names a
// file under dir, or t's with: or command: mentions the directory (with or
// without its closing slash, and not as the prefix of another name), which is
// a task reading the files itself. Any env: value counts too.
func credentialDirUsed(t *orkstackv1.Task, dir string, hints []credentialEnvHint) bool {
	for _, h := range hints {
		if strings.HasPrefix(t.GetEnv()[h.Var], dir) {
			return true
		}
	}
	text := strings.Join(t.GetCommand(), " ")
	for _, k := range slices.Sorted(maps.Keys(t.GetEnv())) {
		text += " " + t.GetEnv()[k]
	}
	if t.GetWith() != nil {
		text += " " + fmt.Sprint(t.GetWith().AsMap())
	}
	bare := strings.TrimSuffix(dir, "/")
	for rest := text; ; {
		i := strings.Index(rest, bare)
		if i < 0 {
			return false
		}
		rest = rest[i+len(bare):]
		if rest == "" || !isNameByte(rest[0]) {
			return true
		}
	}
}

// isNameByte is a byte a credential's name may continue with.
func isNameByte(b byte) bool {
	return b == '-' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9'
}
