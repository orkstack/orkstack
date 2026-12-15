package schemas_test

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/schemas"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

const namesFile = "ui/src/lib/names.gen.ts"

// ruleLine is one generated rule: export const <id>: NameRule = {...}.
var ruleLine = regexp.MustCompile(`(?m)^export const (\w+): NameRule = rule\((".*?"), (\d+)\);$`)

type vectorSet struct {
	Rule   string   `json:"rule"`
	Accept []string `json:"accept"`
	Refuse []string `json:"refuse"`
}

// Delta B: the UI's name rules are generated inside schemas.Files, so the
// staleness test covers them, from the one table in pkg/names and authz.
func TestNamesGen_IsAGeneratedFile(t *testing.T) {
	files, err := schemas.Files(root)
	must.OK(t, err)
	content, ok := files[namesFile]
	if !ok {
		t.Fatalf("schemas.Files writes no %s", namesFile)
	}
	text := string(content)
	for _, want := range []string{"generated", "RE2", "ECMAScript"} {
		if !strings.Contains(text, want) {
			t.Errorf("the header does not say %q", want)
		}
	}
	if strings.Contains(text, "a-z0-9-]") {
		t.Error(`a hyphen in a class must be written \-: a bare one is a SyntaxError under the v flag`)
	}
	got, err := os.ReadFile(filepath.Join(root, namesFile))
	if err != nil || string(got) != text {
		t.Errorf("%s is stale (%v): run go run ./internal/schemas/cmd/genschemas", namesFile, err)
	}
}

// Every generated rule, read back from the file the UI imports and compiled
// with RE2, answers the shared vectors the UI test reads too.
func TestNamesGen_RulesAnswerTheSharedVectors(t *testing.T) {
	files, err := schemas.Files(root)
	must.OK(t, err)
	rules := map[string]struct {
		re  *regexp.Regexp
		max int
	}{}
	for _, m := range ruleLine.FindAllStringSubmatch(string(files[namesFile]), -1) {
		body, err := strconv.Unquote(m[2])
		must.OK(t, err)
		max, _ := strconv.Atoi(m[3])
		rules[m[1]] = struct {
			re  *regexp.Regexp
			max int
		}{regexp.MustCompile("^" + body + "$"), max}
	}
	raw, err := os.ReadFile(filepath.Join(root, "pkg/names/testdata/vectors.json"))
	must.OK(t, err)
	var vectors []vectorSet
	must.OK(t, json.Unmarshal(raw, &vectors))
	if len(vectors) < 10 {
		t.Fatalf("the vectors name %d rules", len(vectors))
	}
	for _, v := range vectors {
		r, ok := rules[v.Rule]
		if !ok {
			t.Errorf("vectors name the rule %q, which the generator does not write", v.Rule)
			continue
		}
		for _, in := range v.Accept {
			if !r.re.MatchString(in) || len(in) > r.max {
				t.Errorf("%s accepts %q in the vectors, the generated rule refuses it", v.Rule, in)
			}
		}
		for _, in := range v.Refuse {
			if r.re.MatchString(in) && len(in) <= r.max {
				t.Errorf("%s refuses %q in the vectors, the generated rule accepts it", v.Rule, in)
			}
		}
	}
	for _, id := range []string{"name", "namespace", "identityName", "credentialName", "grantName", "signingKeyName", "sinkName", "opName", "issuerName", "serviceAccountName"} {
		if _, ok := rules[id]; !ok {
			t.Errorf("the generator writes no %s rule", id)
		}
	}
	if rules["issuerName"].max != 32 || rules["serviceAccountName"].max != 200 || rules["identityName"].max != 63 || rules["opName"].max != 64 {
		t.Errorf("bounds: issuer %d, service account %d, identity %d, op %d", rules["issuerName"].max, rules["serviceAccountName"].max, rules["identityName"].max, rules["opName"].max)
	}
}

// A namespace-valued key of an authored document's schema takes the namespace
// rule (names joined by '.'); the name-valued keys beside it keep the plain one.
func TestSchemas_NamespaceKeysCarryTheDottedPattern(t *testing.T) {
	const dotted = `^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`
	for _, file := range []string{"orkflow.v1.json", "automation.v1.json", "eventsource.v1.json"} {
		raw, err := os.ReadFile(filepath.Join(root, schemas.Dir, file))
		must.OK(t, err)
		var doc map[string]any
		must.OK(t, json.Unmarshal(raw, &doc))
		if got := findNamespaceProperty(doc); got != dotted {
			t.Errorf("%s: the namespace key's pattern = %q, want %q", file, got, dotted)
		}
	}
}

// findNamespaceProperty returns the pattern of the first top-level `namespace`
// property it finds in the schema's properties, wherever the schema nests them.
func findNamespaceProperty(node any) string {
	switch n := node.(type) {
	case map[string]any:
		if props, ok := n["properties"].(map[string]any); ok {
			if ns, ok := props["namespace"].(map[string]any); ok {
				if p, ok := ns["pattern"].(string); ok && !strings.HasPrefix(p, "^(") {
					return p
				}
			}
		}
		for _, v := range n {
			if got := findNamespaceProperty(v); got != "" {
				return got
			}
		}
	case []any:
		for _, v := range n {
			if got := findNamespaceProperty(v); got != "" {
				return got
			}
		}
	}
	return ""
}
