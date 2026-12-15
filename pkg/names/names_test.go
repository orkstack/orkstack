package names_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/names"
)

func TestIs(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"one letter", "a", true},
		{"snake", "resolve_repo", true},
		{"digit after underscore", "step_2", true},
		{"double underscore", "a__b", true},
		{"trailing underscore", "a_", true},
		{"at the bound", strings.Repeat("a", names.MaxBytes), true},
		{"empty", "", false},
		{"reserved sentinel", "_inputs", false},
		{"leading underscore", "_a", false},
		{"leading digit", "1a", false},
		{"upper case", "A", false},
		{"hyphen", "a-b", false},
		{"dot", "a.b", false},
		{"space", "a b", false},
		{"slash", "a/b", false},
		{"hash", "a#1", false},
		{"at", "a@b", false},
		{"non-ascii", "é", false},
		{"one over the bound", strings.Repeat("a", names.MaxBytes+1), false},
		{"nul", "a\x00", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := names.Is(tc.in); got != tc.want {
				t.Fatalf("Is(%q) = %v, want %v", tc.in, got, tc.want)
			}
			if err := names.Check("task id", tc.in); (err == nil) != tc.want {
				t.Fatalf("Check(%q) = %v, want ok=%v", tc.in, err, tc.want)
			}
		})
	}
}

func TestIsN(t *testing.T) {
	t.Parallel()
	for _, max := range []int{63, 64} {
		if !names.IsN(strings.Repeat("a", max), max) {
			t.Fatalf("IsN at the %d-byte bound refused", max)
		}
		if names.IsN(strings.Repeat("a", max+1), max) {
			t.Fatalf("IsN one over the %d-byte bound accepted", max)
		}
		if names.IsN("a-b", max) {
			t.Fatalf("IsN(%d) accepted a hyphen", max)
		}
		if err := names.CheckN("grant", strings.Repeat("a", max+1), max); err == nil {
			t.Fatalf("CheckN one over the %d-byte bound accepted", max)
		}
	}
}

func TestPatternN_MatchesIsN(t *testing.T) {
	t.Parallel()
	for _, max := range []int{0, 1, 63, 64, names.MaxBytes} {
		re := regexp.MustCompile(names.PatternN(max))
		for _, in := range []string{"a", "a_b", "a-b", "_a", strings.Repeat("a", max), strings.Repeat("a", max+1)} {
			if re.MatchString(in) != names.IsN(in, max) {
				t.Fatalf("PatternN(%d) and IsN disagree on %q", max, in)
			}
		}
	}
	if names.PatternN(names.MaxBytes) != names.Pattern && !strings.HasPrefix(names.PatternN(names.MaxBytes), "^[a-z]") {
		t.Fatalf("PatternN(MaxBytes) = %q", names.PatternN(names.MaxBytes))
	}
}

func TestCheck_OffersTheSnakeSpellingOnlyWhenItPasses(t *testing.T) {
	t.Parallel()
	err := names.Check("task id", "resolve-repo")
	if err == nil || !strings.Contains(err.Error(), "write it resolve_repo") {
		t.Fatalf("Check(resolve-repo) = %v, want the snake spelling offered", err)
	}
	for _, in := range []string{"_inputs", "Resolve-Repo", "a.b", "-a"} {
		err := names.Check("task id", in)
		if err == nil {
			t.Fatalf("Check(%q) accepted", in)
		}
		if strings.Contains(err.Error(), "write it") {
			t.Fatalf("Check(%q) offered a spelling that does not pass: %v", in, err)
		}
	}
	if err := names.Check("namespace", strings.Repeat("a", 300)); err == nil || len(err.Error()) > 200 {
		t.Fatalf("an over-long value must be refused with a bounded message: %v", err)
	}
}

func FuzzNames_IsIsThePattern(f *testing.F) {
	for _, s := range []string{"a", "a_b", "a-b", "_a", "1a", "A", "a.b", "é", strings.Repeat("a", 201)} {
		f.Add(s)
	}
	re := regexp.MustCompile(names.Pattern)
	f.Fuzz(func(t *testing.T, s string) {
		want := re.MatchString(s) && len(s) <= names.MaxBytes
		if got := names.Is(s); got != want {
			t.Fatalf("Is(%q) = %v, pattern says %v", s, got, want)
		}
		if err := names.Check("name", s); err != nil {
			if want {
				t.Fatalf("Check(%q) refused a valid name: %v", s, err)
			}
			if _, after, ok := strings.Cut(err.Error(), "write it "); ok && !names.Is(after) {
				t.Fatalf("Check(%q) offered %q, which does not pass", s, after)
			}
		} else if !want {
			t.Fatalf("Check(%q) accepted an invalid name", s)
		}
	})
}

func TestCheckPool(t *testing.T) {
	for _, in := range []string{"main", "build_x", "gpu_1", "a__b"} {
		if err := names.CheckPool(in); err != nil {
			t.Errorf("CheckPool(%q) = %v", in, err)
		}
	}
	cases := []struct{ in, want string }{
		{"build-x", "write it build_x"},
		{"", "not a name"},
		{"Build", "not a name"},
		{"x__internal_session_creation", "which OrkStack reserves"},
		{"build_x__internal_session_creation", "which OrkStack reserves"},
	}
	for _, c := range cases {
		err := names.CheckPool(c.in)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("CheckPool(%q) = %v, want it to say %q", c.in, err, c.want)
		}
	}
	if names.SessionCreationSuffix != "__internal_session_creation" {
		t.Errorf("SessionCreationSuffix = %q", names.SessionCreationSuffix)
	}
}

// A hint is offered only for a spelling CheckPool itself accepts: a hyphenated
// pool whose snake spelling ends in the reserved suffix is told so, not told
// to write what is then refused.
func TestCheckPool_NeverOffersASpellingItRefuses(t *testing.T) {
	err := names.CheckPool("build-x" + names.SessionCreationSuffix)
	if err == nil || strings.Contains(err.Error(), "write it") {
		t.Fatalf("CheckPool = %v, want a refusal that offers no spelling", err)
	}
	if !strings.Contains(err.Error(), "OrkStack reserves") && !strings.Contains(err.Error(), "not a name") {
		t.Fatalf("CheckPool = %v, want a reason", err)
	}
	if err := names.CheckPool("build-x"); err == nil || !strings.Contains(err.Error(), "write it build_x") {
		t.Fatalf("CheckPool(build-x) = %v, want the hint kept", err)
	}
}
