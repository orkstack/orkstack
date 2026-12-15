package names_test

import (
	"encoding/json/v2"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/names"
)

func TestIsNamespace(t *testing.T) {
	seg := func(n int) string { return strings.Repeat("a", n) }
	for _, in := range []string{"a", "a.b", "team_a.prod_2", "a.b.c", "a.json", seg(200)} {
		if !names.IsNamespace(in) {
			t.Errorf("IsNamespace(%q) = false, want true", in)
		}
		if err := names.CheckNamespace(in); err != nil {
			t.Errorf("CheckNamespace(%q) = %v", in, err)
		}
	}
	for _, in := range []string{"", ".a", "a.", "a..b", "a/b", "a-b", "a._b", "a.1b", "A.b", seg(201), "a.b.", "é"} {
		if names.IsNamespace(in) {
			t.Errorf("IsNamespace(%q) = true, want false", in)
		}
		if err := names.CheckNamespace(in); err == nil {
			t.Errorf("CheckNamespace(%q) = nil", in)
		}
	}
	if names.Is("a.b") {
		t.Error("Is(a.b) must stay false: a dot is a namespace's alone")
	}
}

func TestCheckNamespace_NamesTheDottedRuleAndSuggestsSnake(t *testing.T) {
	err := names.CheckNamespace("team-a.prod")
	if err == nil || !strings.Contains(err.Error(), names.NamespacePattern) || !strings.Contains(err.Error(), "write it team_a.prod") {
		t.Fatalf("want the dotted rule and a snake spelling, got %v", err)
	}
	err = names.CheckNamespace("a..b")
	if err == nil || !strings.Contains(err.Error(), names.NamespacePattern) || strings.Contains(err.Error(), "write it") {
		t.Fatalf("a dot error offers nothing, got %v", err)
	}
	if err := names.CheckNamespace(strings.Repeat("a", 300)); err == nil || len(err.Error()) > 250 {
		t.Fatalf("an over-long value gets a bounded message: %v", err)
	}
}

func FuzzNames_IsNamespaceIsThePattern(f *testing.F) {
	for _, s := range []string{"a", "a.b", "a..b", ".a", "a.", "a/b", "a-b", "A.b", "a._b", "é", strings.Repeat("a", 201)} {
		f.Add(s)
	}
	re := regexp.MustCompile(names.NamespacePattern)
	f.Fuzz(func(t *testing.T, s string) {
		want := re.MatchString(s) && len(s) <= names.MaxBytes
		if got := names.IsNamespace(s); got != want {
			t.Fatalf("IsNamespace(%q) = %v, pattern says %v", s, got, want)
		}
		if err := names.CheckNamespace(s); (err == nil) != want {
			t.Fatalf("CheckNamespace(%q) = %v, want ok=%v", s, err, want)
		}
	})
}

type vector struct {
	Rule   string   `json:"rule"`
	Accept []string `json:"accept"`
	Refuse []string `json:"refuse"`
}

func loadVectors(t *testing.T) []vector {
	t.Helper()
	raw, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v []vector
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// Every rule of the table agrees with the shared fixture the UI test reads.
func TestRules_AgreeWithTheSharedVectors(t *testing.T) {
	rules := map[string]names.Rule{}
	for _, r := range names.Rules() {
		rules[r.Name] = r
	}
	for _, v := range loadVectors(t) {
		r, ok := rules[v.Rule]
		if !ok {
			// Only the principal rules belong to internal/authz; any other
			// rule missing from the table is a misspelling, not a skip.
			if v.Rule != "issuerName" && v.Rule != "serviceAccountName" {
				t.Errorf("vectors.json names the rule %q, which names.Rules() does not hold", v.Rule)
			}
			continue
		}
		re := regexp.MustCompile(r.Pattern)
		// The byte loops answer as the pattern does.
		is := func(in string) bool { return names.IsN(in, r.MaxBytes) }
		if r.Name == "namespace" {
			is = names.IsNamespace
		}
		for _, in := range v.Accept {
			if !re.MatchString(in) || len(in) > r.MaxBytes || !is(in) {
				t.Errorf("%s: %q must pass", v.Rule, in)
			}
		}
		for _, in := range v.Refuse {
			if (re.MatchString(in) && len(in) <= r.MaxBytes) || is(in) {
				t.Errorf("%s: %q must be refused", v.Rule, in)
			}
		}
		if r.Body != strings.TrimSuffix(strings.TrimPrefix(r.Pattern, "^"), "$") {
			t.Errorf("%s: body %q is not the pattern without its anchors", v.Rule, r.Body)
		}
	}
	for _, want := range []string{"name", "namespace", "identityName", "credentialName", "grantName", "signingKeyName", "sinkName", "opName"} {
		if _, ok := rules[want]; !ok {
			t.Errorf("Rules() lacks %s", want)
		}
	}
}

func TestRules_NamespaceAndNameBoundsAndHolders(t *testing.T) {
	for _, r := range names.Rules() {
		switch r.Name {
		case "name":
			if r.Pattern != names.Pattern || r.MaxBytes != names.MaxBytes {
				t.Errorf("name rule = %+v", r)
			}
		case "namespace":
			if r.Pattern != names.NamespacePattern || r.MaxBytes != names.MaxBytes {
				t.Errorf("namespace rule = %+v", r)
			}
		}
	}
}
