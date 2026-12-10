//go:build integration

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// gitTestEnv is the environment of every host git command the test git server
// runs: environ without any GIT_* variable of it, no system or global
// configuration, and a fixed identity, so neither a developer's configuration,
// a CI machine without one, nor the shell the suite was started from changes
// what it builds. A terminal may carry configuration in GIT_CONFIG_PARAMETERS
// or GIT_CONFIG_COUNT, which outranks every file, and a hook carries GIT_DIR.
func gitTestEnv(environ []string) []string {
	env := slices.DeleteFunc(slices.Clone(environ), func(kv string) bool {
		return strings.HasPrefix(kv, "GIT_")
	})
	return append(env,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_AUTHOR_NAME=orkstack-test",
		"GIT_COMMITTER_NAME=orkstack-test",
		"GIT_AUTHOR_EMAIL=test@example.invalid",
		"GIT_COMMITTER_EMAIL=test@example.invalid",
		"GIT_TERMINAL_PROMPT=0",
	)
}

// TestGitTestEnv_IgnoresTheShellsGitSettings: the commands the test git server
// runs in a bare repository succeed whatever git settings the shell exports.
// A terminal that exported safe.bareRepository=explicit failed every suite
// that uses the server.
func TestGitTestEnv_IgnoresTheShellsGitSettings(t *testing.T) {
	git, err := exec.LookPath("git")
	if err != nil {
		infraAbsent(t, "git is not on PATH: %v", err)
	}
	tests := []struct {
		name string
		env  map[string]string
	}{
		{"none", nil},
		{"GIT_CONFIG_PARAMETERS", map[string]string{
			"GIT_CONFIG_PARAMETERS": "'safe.bareRepository=explicit'",
		}},
		{"GIT_CONFIG_COUNT", map[string]string{
			"GIT_CONFIG_COUNT":   "1",
			"GIT_CONFIG_KEY_0":   "safe.bareRepository",
			"GIT_CONFIG_VALUE_0": "explicit",
		}},
		{"GIT_DIR", map[string]string{
			"GIT_DIR": filepath.Join(t.TempDir(), "elsewhere.git"),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			bare := t.TempDir()
			for _, args := range [][]string{
				{"init", "--quiet", "--bare"},
				{"symbolic-ref", "HEAD", "refs/heads/main"},
			} {
				cmd := exec.Command(git, args...)
				cmd.Dir = bare
				cmd.Env = gitTestEnv(os.Environ())
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
				}
			}
			head, err := os.ReadFile(filepath.Join(bare, "HEAD"))
			if err != nil {
				t.Fatalf("the repository was not made in its own directory: %v", err)
			}
			if got := strings.TrimSpace(string(head)); got != "ref: refs/heads/main" {
				t.Errorf("HEAD = %q, want ref: refs/heads/main", got)
			}
		})
	}
}
