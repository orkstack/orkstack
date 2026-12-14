package main

import (
	"strings"
	"testing"
)

// TestRun_Section: dist section prints one version's section body, word for
// word, and exits 1 when the changelog has no such section.
func TestRun_Section(t *testing.T) {
	t.Parallel()
	root := repoWith(t, changelogFor("0.4.1"))
	tests := []struct {
		name   string
		args   []string
		code   int
		stdout string
		stderr string
	}{
		{"the section", []string{"section", "-root", root, "v0.4.1"}, 0, "- What this release did.\n", ""},
		{"a missing section", []string{"section", "-root", root, "v0.4.2"}, 1, "", `no "## [0.4.2]" section`},
		{"no version", []string{"section", "-root", root}, 2, "", "takes 1 argument"},
		{"a version that is not one", []string{"section", "-root", root, "0.4.1"}, 2, "", "not vMAJOR.MINOR.PATCH"},
		{"no changelog", []string{"section", "-root", t.TempDir(), "v0.4.1"}, 1, "", "read CHANGELOG.md"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := invoke(t, nil, nil, tt.args...)
			if got.code != tt.code || got.stdout != tt.stdout || !strings.Contains(got.stderr, tt.stderr) {
				t.Errorf("dist %q = exit %d, stdout %q, stderr %q; want exit %d, stdout %q, stderr containing %q",
					tt.args, got.code, got.stdout, got.stderr, tt.code, tt.stdout, tt.stderr)
			}
		})
	}
	if usage := invoke(t, nil, nil); !strings.Contains(usage.stderr, "section -root DIR vX.Y.Z") {
		t.Errorf("usage does not list section: %q", usage.stderr)
	}
}
