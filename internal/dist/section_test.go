package dist

import "testing"

func TestSection_OneVersionsBody(t *testing.T) {
	t.Parallel()
	changelog := []byte("# Changelog\n\n## [Unreleased]\n\n## [0.4.2] - 2026-12-01\n\n" +
		"Not released: abandoned, superseded by v0.4.3.\n\n- a fix\n\n## [0.4.1]\n\n- an earlier fix\n\n" +
		"## [0.4.0]\n\n## [0.3.0]\n\n- old\n\n[0.3.0]: https://example.invalid/0.3.0\n")
	tests := []struct {
		name      string
		version   Version
		body      string
		found     bool
		abandoned bool
	}{
		{"a section with a date", Version{0, 4, 2}, "Not released: abandoned, superseded by v0.4.3.\n\n- a fix\n", true, true},
		{"a section without one", Version{0, 4, 1}, "- an earlier fix\n", true, false},
		{"an empty section", Version{0, 4, 0}, "", true, false},
		{"the last section, without its link definitions", Version{0, 3, 0}, "- old\n", true, false},
		{"a missing section", Version{0, 5, 0}, "", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			body, found := Section(changelog, tt.version)
			if body != tt.body || found != tt.found {
				t.Errorf("Section(%s) = %q, %t; want %q, %t", tt.version, body, found, tt.body, tt.found)
			}
			if got := AbandonedSection(body); got != tt.abandoned {
				t.Errorf("AbandonedSection(%q) = %t, want %t", body, got, tt.abandoned)
			}
		})
	}
}
