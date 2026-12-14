package main

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
)

func TestReleaseVersionFromRef(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, kind, ref string
		want            string // "" when refused
		err             string
	}{
		{"a candidate branch", "candidate", "validate/release/v0.4.1", "v0.4.1", ""},
		{"a candidate of a major", "candidate", "validate/release/v12.0.0", "v12.0.0", ""},
		{"a tag", "tag", "v0.4.1", "v0.4.1", ""},
		{"a tag's full ref", "tag", "refs/tags/v0.4.1", "", "is not a release tag"},
		{"a candidate's full ref", "candidate", "refs/heads/validate/release/v0.4.1", "", "is not a candidate branch"},
		{"a branch named like a tag", "candidate", "v0.4.1", "", "is not a candidate branch"},
		{"a tag named like a branch", "tag", "validate/release/v0.4.1", "", "is not a release tag"},
		{"a suffix", "candidate", "validate/release/v0.4.1-rc1", "", "is not a candidate branch"},
		{"a leading zero", "tag", "v0.04.1", "", "is not a release tag"},
		{"a nested candidate", "candidate", "validate/release/x/v0.4.1", "", "is not a candidate branch"},
		{"a full-proof branch", "candidate", "validate/full/v0.4.1", "", "is not a candidate branch"},
		{"an unknown kind", "branch", "validate/release/v0.4.1", "", "kind"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := releaseVersionFromRef(tt.kind, tt.ref)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("releaseVersionFromRef(%q, %q) = %v, %v; want an error containing %q", tt.kind, tt.ref, got, err, tt.err)
				}
				return
			}
			if err != nil || got.String() != tt.want {
				t.Fatalf("releaseVersionFromRef(%q, %q) = %v, %v; want %s", tt.kind, tt.ref, got, err, tt.want)
			}
		})
	}
}

// FuzzReleaseVersionFromRef: whatever the ref, an accepted one names exactly
// the version it returns, so the branch or tag and the version never differ.
func FuzzReleaseVersionFromRef(f *testing.F) {
	for _, seed := range []string{"validate/release/v0.4.1", "v0.4.1", "refs/tags/v0.4.1", "validate/release/v0.4.1-rc1",
		"v0.04.1", "validate/release/", "validate/release/v1.2.3\n", "v99999999999999999999.0.0", ""} {
		f.Add("candidate", seed)
		f.Add("tag", seed)
	}
	f.Fuzz(func(t *testing.T, kind, ref string) {
		v, err := releaseVersionFromRef(kind, ref)
		if err != nil {
			return
		}
		switch kind {
		case "candidate":
			if ref != candidatePrefix+v.String() {
				t.Fatalf("%q accepted as %s", ref, v)
			}
		case "tag":
			if ref != v.String() {
				t.Fatalf("%q accepted as %s", ref, v)
			}
		default:
			t.Fatalf("kind %q accepted", kind)
		}
		if again, err := dist.ParseVersion(v.String()); err != nil || again != v {
			t.Fatalf("%s does not parse back: %v, %v", v, again, err)
		}
	})
}

func TestReleaseGitVersionAtLeast(t *testing.T) {
	t.Parallel()
	tests := []struct {
		out   string
		major int
		minor int
		ok    bool
		err   bool
	}{
		{"git version 2.56.1\n", 2, 44, true, false},
		{"git version 2.44.0", 2, 44, true, false},
		{"git version 2.43.9", 2, 44, false, false},
		{"git version 2.40.1.windows.1", 2, 40, true, false},
		{"git version 3.0.0 (Apple Git-1)", 2, 44, true, false},
		{"git version 1.99.0", 2, 40, false, false},
		{"not git", 2, 40, false, true},
	}
	for _, tt := range tests {
		ok, err := gitVersionAtLeast(tt.out, tt.major, tt.minor)
		if ok != tt.ok || (err != nil) != tt.err {
			t.Errorf("gitVersionAtLeast(%q, %d, %d) = %t, %v; want %t, error %t", tt.out, tt.major, tt.minor, ok, err, tt.ok, tt.err)
		}
	}
}

func TestReleaseParseCSV(t *testing.T) {
	t.Parallel()
	got, err := parseAbandon(" v0.5.1, v0.5.0 ,,v0.5.1")
	if err != nil || strings.Join(got, ",") != "v0.5.0,v0.5.1" {
		t.Fatalf("parseAbandon = %q, %v; want v0.5.0,v0.5.1", got, err)
	}
	if _, err := parseAbandon("v0.5.0,main"); err == nil || !strings.Contains(err.Error(), `"main"`) {
		t.Fatalf("parseAbandon(main) = %v; want a refusal naming it", err)
	}
	if got := parseCSV(" b , a,,a "); strings.Join(got, ",") != "a,b" {
		t.Fatalf("parseCSV = %q; want a,b", got)
	}
}

// TestListReleaseTags_ATagThatNamesNoCommitIsAnError: a v* tag that cannot be
// peeled to a commit is never dropped from the tags the checks count.
func TestListReleaseTags_ATagThatNamesNoCommitIsAnError(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.git("tag", "-a", "-m", "a tree", "v0.6.0", s.d3+"^{tree}")
	_, err := releaseGit{dir: s.dir, env: s.env}.listReleaseTags()
	if err == nil || !strings.Contains(err.Error(), "v0.6.0") {
		t.Fatalf("listReleaseTags with a tag of a tree: %v; want an error naming v0.6.0", err)
	}
}

// FuzzParseAbandon: an accepted abandon input is sorted by version, names
// each tag once, and reads back as itself; a refused one names what it
// refuses.
func FuzzParseAbandon(f *testing.F) {
	for _, seed := range []string{"", "v0.4.2", "v0.4.10, v0.4.2,v0.4.2", " , ,", "0.4.2", "v0.4.2,main", "v1.0.0,v0.9.9"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got, err := parseAbandon(s)
		if err != nil {
			if !strings.Contains(err.Error(), "abandon names") {
				t.Fatalf("parseAbandon(%q): %v names nothing", s, err)
			}
			return
		}
		for i, name := range got {
			v, err := dist.ParseVersion(name)
			if err != nil {
				t.Fatalf("parseAbandon(%q) = %q: %q is no version", s, got, name)
			}
			if i > 0 {
				prev, _ := dist.ParseVersion(got[i-1])
				if compareVersions(prev, v) >= 0 {
					t.Fatalf("parseAbandon(%q) = %q: not sorted and unique", s, got)
				}
			}
		}
		again, err := parseAbandon(strings.Join(got, ","))
		if err != nil || strings.Join(again, ",") != strings.Join(got, ",") {
			t.Fatalf("parseAbandon(%q) = %q, which reads back as %q, %v", s, got, again, err)
		}
	})
}
