package docscheck

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestGitignore_IgnoresEveryCommandsBinary: `go build ./cmd/X` or
// `./test/tools/X` at the module root writes the binary X there, and inside
// the command's own directory writes it beside its source. git ignores both,
// so nothing that commits the work tree (the quickstart smoke's scratch
// commit, a hasty `git add -A`) can carry a build artifact.
func TestGitignore_IgnoresEveryCommandsBinary(t *testing.T) {
	root := repoRoot(t)
	var paths []string
	for _, parent := range []string{"cmd", "test/tools"} {
		entries, err := os.ReadDir(filepath.Join(root, parent))
		must.OK(t, err)
		for _, e := range entries {
			if !e.IsDir() || !isMainPackage(t, filepath.Join(root, parent, e.Name())) {
				continue
			}
			paths = append(paths, e.Name(), filepath.Join(parent, e.Name(), e.Name()))
		}
	}
	if len(paths) < 2*len([]string{"ork", "orker", "orkctl", "devtoken"}) {
		t.Fatalf("found only %v: the walk sees no commands", paths)
	}
	for _, p := range paths {
		cmd := exec.Command("git", "check-ignore", "-q", "--no-index", p)
		cmd.Dir = root
		if err := cmd.Run(); err != nil {
			t.Errorf(".gitignore does not ignore %s, a binary `go build` writes (%v)", p, err)
		}
	}
	// The check is not blind: a path no rule names is not ignored.
	cmd := exec.Command("git", "check-ignore", "-q", "--no-index", "not-a-built-binary")
	cmd.Dir = root
	if cmd.Run() == nil {
		t.Error("git check-ignore ignores a path no rule names: the check proves nothing")
	}
}

// isMainPackage says whether dir holds a Go file of package main.
func isMainPackage(t *testing.T, dir string) bool {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	must.OK(t, err)
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		must.OK(t, err)
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "package ") {
				if strings.TrimSpace(line) == "package main" {
					return true
				}
				break
			}
		}
	}
	return false
}
