package identity

import (
	"go/build"
	"path/filepath"
	"strings"
	"testing"
)

const modulePath = "github.com/orkstack/orkstack"

// TestHeld_DoesNotImportIdentity: the held check (internal/held) that both
// the door and the mint ask is below this package, which calls it; were it
// to import identity, directly or through another of this module's
// packages, the two would be a cycle waiting for its first caller.
func TestHeld_DoesNotImportIdentity(t *testing.T) {
	// The positive control: a package that does import identity is found.
	if chain := importChain(t, "internal/api", "internal/identity"); chain == "" {
		t.Fatal("the walk does not find internal/api's import of internal/identity")
	}
	if chain := importChain(t, "internal/held", "internal/identity"); chain != "" {
		t.Fatalf("internal/held imports internal/identity: %s", chain)
	}
}

// importChain is how from imports to within this module, or "".
func importChain(t *testing.T, from, to string) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var walk func(path string, chain []string) string
	walk = func(path string, chain []string) string {
		if seen[path] {
			return ""
		}
		seen[path] = true
		pkg, err := build.Default.Import(path, root, 0)
		if err != nil {
			t.Fatalf("import %s: %v", path, err)
		}
		for _, imp := range pkg.Imports {
			if !strings.HasPrefix(imp, modulePath+"/") {
				continue
			}
			via := append(append([]string(nil), chain...), imp)
			if imp == modulePath+"/"+to {
				return strings.Join(via, " -> ")
			}
			if found := walk(imp, via); found != "" {
				return found
			}
		}
		return ""
	}
	return walk(modulePath+"/"+from, []string{modulePath + "/" + from})
}
