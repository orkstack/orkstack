package docscheck

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestBinaries_DoNotLinkTheTemporalServer holds the line test/tools/
// temporal-authz is kept behind: go.temporal.io/server needs an
// OpenTelemetry log API that ork and orker do not link, so the server lives in
// that tool's own module and no package of the main module may import it.
// Its go.mod must not require it either, which would move the binaries'
// versions under minimal version selection.
func TestBinaries_DoNotLinkTheTemporalServer(t *testing.T) {
	root := repoRoot(t)
	gomod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	if strings.Contains(string(gomod), "go.temporal.io/server ") {
		t.Fatal("go.mod requires go.temporal.io/server; it belongs to test/tools/temporal-authz's own module")
	}
	cmd := exec.Command("go", "list", "-deps", "-tags=integration", "-f", "{{.ImportPath}}", "./...")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.Output()
	if err != nil {
		var stderr string
		if ee, ok := err.(*exec.ExitError); ok {
			stderr = string(ee.Stderr)
		}
		t.Fatalf("go list -deps: %v\n%s", err, stderr)
	}
	for _, pkg := range strings.Fields(string(out)) {
		if strings.HasPrefix(pkg, "go.temporal.io/server") {
			t.Fatalf("the main module's graph includes %s: only test/tools/temporal-authz may import the Temporal server", pkg)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "test", "tools", "temporal-authz", "go.mod")); err != nil {
		t.Fatalf("test/tools/temporal-authz is not a module of its own: %v", err)
	}
}
