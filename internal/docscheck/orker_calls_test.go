package docscheck

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/orker"
)

// TestDeployDoc_OrkerCallsMatchTheLists holds docs/DEPLOY.md's recipe for a
// narrower Orker credential to the lists TestIntegration_AnOrkerCallsOnlyItsList
// proves: every call the table names is on orker.TemporalCalls or, marked as a
// pin host's, on orker.PinHostTemporalCalls, and every call on them is in the
// table.
func TestDeployDoc_OrkerCallsMatchTheLists(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "docs", "DEPLOY.md"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(raw)
	start := strings.Index(doc, "#### A narrower credential for Orkers")
	if start < 0 {
		t.Fatal(`docs/DEPLOY.md has no "A narrower credential for Orkers" section`)
	}
	section := doc[start+1:]
	if end := strings.Index(section, "\n#"); end >= 0 {
		section = section[:end]
	}
	row := regexp.MustCompile("(?m)^\\| `(/temporal\\.api\\.[^`]+)` \\| ([^|]+) \\|")
	var plain, pinOnly []string
	for _, m := range row.FindAllStringSubmatch(section, -1) {
		if strings.Contains(m[2], "pin hosts only") {
			pinOnly = append(pinOnly, m[1])
		} else {
			plain = append(plain, m[1])
		}
	}
	var wantPin []string
	for _, c := range orker.PinHostTemporalCalls {
		if name, scoped := strings.CutSuffix(c, orker.SessionSignalOnly); scoped {
			wantPin = append(wantPin, name)
		}
	}
	for _, pair := range []struct {
		what      string
		got, want []string
	}{{"every Orker's calls", plain, orker.TemporalCalls}, {"a pin host's own calls", pinOnly, wantPin}} {
		got, want := slices.Sorted(slices.Values(pair.got)), slices.Sorted(slices.Values(pair.want))
		if !slices.Equal(got, want) {
			t.Errorf("docs/DEPLOY.md lists %s as %v; the code's list is %v", pair.what, got, want)
		}
	}
}
