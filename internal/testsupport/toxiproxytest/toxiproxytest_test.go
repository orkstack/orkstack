package toxiproxytest

import (
	"slices"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
)

func TestImage_IsPinned(t *testing.T) {
	root, err := dextest.RepoRoot(".")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Image(root); err != nil {
		t.Fatal(err)
	}
}

func TestImageFrom(t *testing.T) {
	digest := "@sha256:" + strings.Repeat("a", 64)
	for name, tc := range map[string]struct {
		data string
		ok   bool
	}{
		"pinned, after a comment": {"# why\n\nghcr.io/shopify/toxiproxy:2.13.0" + digest + "\n", true},
		"a tag alone":             {"ghcr.io/shopify/toxiproxy:2.13.0\n", false},
		"latest":                  {"ghcr.io/shopify/toxiproxy:latest" + digest, false},
		"another image":           {"example.test/toxiproxy:2.13.0" + digest, false},
		"two images":              {"ghcr.io/shopify/toxiproxy:2.13.0" + digest + "\nghcr.io/shopify/toxiproxy:2.13.1" + digest, false},
		"none":                    {"# nothing\n", false},
	} {
		if got, err := imageFrom(tc.data); (err == nil) != tc.ok {
			t.Errorf("%s: %q, %v", name, got, err)
		}
	}
}

func TestRunArgs(t *testing.T) {
	args := RunArgs("img", 8474, "p1", "host:1:2")
	for _, want := range []string{"never", "host", "orkstack.proof=p1", "orkstack.proof.owner=host:1:2", "no-new-privileges", "127.0.0.1", "8474"} {
		if !slices.Contains(args, want) {
			t.Errorf("docker %v lacks %s", args, want)
		}
	}
	if i := slices.Index(args, "img"); i < 0 || args[i+1] != "-host" {
		t.Errorf("docker %v does not run the image with its API on loopback", args)
	}
	if slices.ContainsFunc(RunArgs("img", 1, "p1", ""), func(a string) bool { return strings.HasPrefix(a, "orkstack.proof") }) {
		t.Error("a Toxiproxy with no owner is labelled as a proof's")
	}
}
