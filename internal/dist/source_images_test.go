package dist_test

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
	"github.com/orkstack/orkstack/internal/dsl"
)

// TestSourceImages_PinTheirBasesAndTheWorkflowsGo: each first-party source
// image builds from images/sources with the Go the workflows build with
// (proof.yml go-version, and the module's toolchain line), and every base it
// names is pinned by digest. The two source images name the same bases, so
// one update moves both.
func TestSourceImages_PinTheirBasesAndTheWorkflowsGo(t *testing.T) {
	t.Parallel()
	goVersion := proofPin(t, "go-version")
	if mod := string(readRepoFile(t, "images/sources/go.mod")); !strings.Contains(mod, "\ntoolchain go"+goVersion+"\n") {
		t.Errorf("images/sources/go.mod does not say toolchain go%s, the workflows' go-version", goVersion)
	}
	from := regexp.MustCompile(`(?m)^FROM\s+(?:--platform=\S+\s+)?(\S+)`)
	var first []string
	for _, name := range dist.SourceNames() {
		path := "images/" + dist.SourcePrefix + name + "/Dockerfile"
		var bases []string
		for _, m := range from.FindAllStringSubmatch(string(readRepoFile(t, path)), -1) {
			bases = append(bases, m[1])
			ref, err := dsl.ParseReference(m[1])
			if err != nil {
				t.Errorf("%s: FROM %s: %v", path, m[1], err)
				continue
			}
			if !dsl.ValidDigest(ref.Digest) {
				t.Errorf("%s: FROM %s is not pinned by digest", path, m[1])
			}
			if ref.Repository == "library/golang" && ref.Tag != goVersion+"-alpine" {
				t.Errorf("%s: builds with golang %s, but the workflows build with Go %s", path, ref.Tag, goVersion)
			}
		}
		if len(bases) == 0 {
			t.Errorf("%s names no base", path)
		}
		if first == nil {
			first = bases
		} else if !slices.Equal(bases, first) {
			t.Errorf("%s builds from %v, the other source images from %v", path, bases, first)
		}
	}
}
