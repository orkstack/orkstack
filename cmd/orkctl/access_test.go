package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const accessDoc = `apiVersion: orkstack/v1
kind: Access
roles:
  - name: release-manager
    permissions:
      - orkflow.read
      - orkflow.promote
bindings:
  - name: releases
    role: release-manager
    scope: namespace:default
    subjects:
      - group:corp:release
disabled:
  - user:corp:mallory
`

func writeAccessDoc(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "access.ork.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestAccessApplyAndExport: a dry run writes nothing; an apply stores the
// document; its export applied with --check changes nothing; a change is
// drift, exit 4; and a reviewed digest that no longer holds refuses.
func TestAccessApplyAndExport(t *testing.T) {
	orkctl := accessEngine(t)
	doc := writeAccessDoc(t, accessDoc)

	out, errOut, code := orkctl("access", "apply", doc, "--dry-run")
	if code != exitOK || !strings.Contains(out, "+ create role release-manager") || !strings.Contains(out, "+ create binding releases") ||
		!strings.Contains(out, "+ disable principal user:corp:mallory") {
		t.Fatalf("dry run: exit %d\n%s%s", code, out, errOut)
	}
	digest := regexp.MustCompile(`sha256:[0-9a-f]{64}`).FindString(out)
	if digest == "" {
		t.Fatalf("the dry run names no digest:\n%s", out)
	}
	if exported, _, _ := orkctl("access", "export"); strings.Contains(exported, "release-manager") {
		t.Fatal("a dry run wrote the document")
	}

	if out, errOut, code := orkctl("access", "apply", doc, "--expect-plan", digest); code != exitOK || !strings.Contains(out, "applied 3 changes") {
		t.Fatalf("apply: exit %d\n%s%s", code, out, errOut)
	}
	exported, errOut, code := orkctl("access", "export")
	if code != exitOK || !strings.Contains(exported, "kind: Access") || !strings.Contains(exported, "release-manager") {
		t.Fatalf("export: exit %d\n%s%s", code, exported, errOut)
	}
	if out, errOut, code := orkctl("access", "apply", writeAccessDoc(t, exported), "--check", "--prune"); code != exitOK || !strings.Contains(out, "no changes") {
		t.Fatalf("the export, checked: exit %d\n%s%s", code, out, errOut)
	}

	changed := strings.Replace(accessDoc, "group:corp:release", "group:corp:releasers", 1)
	if out, errOut, code := orkctl("access", "apply", writeAccessDoc(t, changed), "--check"); code != exitApplyCheckChanges || !strings.Contains(out, "~ update binding releases") {
		t.Fatalf("drift: exit %d, want %d\n%s%s", code, exitApplyCheckChanges, out, errOut)
	}
	// --json prints the plan as JSON and exits as the text form does.
	if out, errOut, code := orkctl("--json", "access", "apply", writeAccessDoc(t, changed), "--check"); code != exitApplyCheckChanges || !strings.Contains(out, "planDigest") {
		t.Fatalf("drift, as JSON: exit %d, want %d\n%s%s", code, exitApplyCheckChanges, out, errOut)
	}
	broken := strings.Replace(accessDoc, "role: release-manager", "role: nope", 1)
	for _, mode := range []string{"--check", "--dry-run"} {
		if out, errOut, code := orkctl("--json", "access", "apply", writeAccessDoc(t, broken), mode); code == exitOK || code == exitApplyCheckChanges {
			t.Fatalf("a plan with an error, as JSON %s: exit %d\n%s%s", mode, code, out, errOut)
		}
	}
	if _, errOut, code := orkctl("access", "apply", writeAccessDoc(t, changed), "--expect-plan", digest); code == exitOK || !strings.Contains(errOut, "differs") {
		t.Fatalf("a digest that no longer holds: exit %d\n%s", code, errOut)
	}
}

func TestAccessApply_Refuses(t *testing.T) {
	orkctl := accessEngine(t)
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"a document that does not read": {[]string{writeAccessDoc(t, "kind: Access\n")}, "apiVersion"},
		"dry run and check":             {[]string{writeAccessDoc(t, accessDoc), "--dry-run", "--check"}, "--check is a dry run"},
		"a repin of nothing":            {[]string{writeAccessDoc(t, accessDoc), "--repin", "nope"}, "nope"},
		"no file":                       {[]string{filepath.Join(t.TempDir(), "missing.yaml")}, "missing.yaml"},
	} {
		t.Run(name, func(t *testing.T) {
			// The plan, its issues among it, is printed on stdout; why
			// nothing was written, on stderr.
			out, errOut, code := orkctl(append([]string{"access", "apply"}, tc.args...)...)
			if code == exitOK || !strings.Contains(out+errOut, tc.want) {
				t.Fatalf("exit %d, output %q; want a refusal naming %q", code, out+errOut, tc.want)
			}
		})
	}
}
