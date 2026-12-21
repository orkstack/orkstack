package s3scope

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// documentedSection is docs/DEPLOY.md's "An Orker's own storage credential",
// to the heading or the paragraph that begins the scope check.
func documentedSection(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "DEPLOY.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(raw), "\n### An Orker's own storage credential\n")
	if !ok {
		t.Fatal("docs/DEPLOY.md has no section for an Orker's own storage credential")
	}
	section, _, ok := strings.Cut(rest, "\n**The scope check.**")
	if !ok {
		t.Fatal("the section does not reach the scope check")
	}
	return section
}

// granted is the verbs a statement of the policy grants, by prefix; a HEAD is
// a GET to a store's policy, so it is not named.
type granted map[string]map[Verb]bool

func (g granted) add(prefix string, v Verb) {
	if g[prefix] == nil {
		g[prefix] = map[Verb]bool{}
	}
	g[prefix][v] = true
}

// tableGrants reads the section's prefix table: a cell's verbs are its
// comma-separated words, up to a semicolon. A verb cell that starts "nothing"
// names prefixes the Orker must be refused instead; those are returned in
// denied, and no verb is parsed for them.
func tableGrants(t *testing.T, section string) (allowed granted, denied map[string]bool) {
	t.Helper()
	allowed, denied = granted{}, map[string]bool{}
	for _, line := range strings.Split(section, "\n") {
		if !strings.HasPrefix(line, "| `") {
			continue
		}
		cells := strings.Split(line, "|")
		if len(cells) != 4 {
			t.Fatalf("not a two-column row: %s", line)
		}
		var prefixes []string
		for i, p := range strings.Split(cells[1], "`") {
			if i%2 == 1 {
				prefixes = append(prefixes, p)
			}
		}
		if len(prefixes) == 0 {
			t.Fatalf("a row names no prefix: %s", line)
		}
		cell := strings.TrimSpace(cells[2])
		if strings.HasPrefix(cell, "nothing") {
			for _, p := range prefixes {
				if allowed[p] != nil {
					t.Fatalf("%s is both granted and denied, in %s", p, line)
				}
				denied[p] = true
			}
			continue
		}
		verbs, _, _ := strings.Cut(cell, ";")
		for _, p := range prefixes {
			if denied[p] {
				t.Fatalf("%s is both denied and granted, in %s", p, line)
			}
			for _, v := range strings.Split(verbs, ",") {
				verb := Verb(strings.TrimSpace(v))
				if !slices.Contains([]Verb{Put, Get, List, Delete}, verb) {
					t.Fatalf("%q is no verb, in %s", verb, line)
				}
				allowed.add(p, verb)
			}
		}
	}
	return allowed, denied
}

// stringOrList is an IAM policy's string or list of strings.
type stringOrList []string

func (s *stringOrList) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var one string
		if err := json.Unmarshal(b, &one); err != nil {
			return err
		}
		*s = stringOrList{one}
		return nil
	}
	return json.Unmarshal(b, (*[]string)(s))
}

// policyStatement is one statement of the section's AWS policy document.
type policyStatement struct {
	Effect    string
	Action    stringOrList
	Resource  stringOrList
	Condition struct {
		StringLike map[string][]string
	} `json:",omitzero"`
}

// jsonGrants reads the section's AWS policy document: allowed is what its
// Allow statements grant, by prefix, and denied is what its Deny statements
// refuse, by prefix. A Deny that names an object action is a prefix under the
// bucket; a Deny of s3:ListBucket is the s3:prefix condition's prefixes.
func jsonGrants(t *testing.T, section string) (allowed, denied granted) {
	t.Helper()
	_, rest, ok := strings.Cut(section, "\n```json\n")
	if !ok {
		t.Fatal("the section has no JSON policy")
	}
	body, _, _ := strings.Cut(rest, "\n```")
	var doc struct {
		Version   string
		Statement []policyStatement
	}
	if err := json.Unmarshal([]byte(body), &doc, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("the documented policy: %v", err)
	}
	const (
		objects = "arn:aws:s3:::BUCKET/"
		bucket  = "arn:aws:s3:::BUCKET"
	)
	objectPrefix := func(action, resource string) string {
		prefix, under := strings.CutPrefix(resource, objects)
		prefix, wild := strings.CutSuffix(prefix, "*")
		if !under || !wild || !strings.HasSuffix(prefix, "/") {
			t.Fatalf("%s on %q, which is no prefix of the bucket", action, resource)
		}
		return prefix
	}
	listPrefixes := func(st policyStatement, action string) []string {
		if !slices.Equal(st.Resource, stringOrList{bucket}) {
			t.Fatalf("%s on %q, not the bucket", action, st.Resource)
		}
		if len(st.Condition.StringLike) != 1 {
			t.Fatalf("%s has conditions %v, want only s3:prefix", action, slices.Sorted(maps.Keys(st.Condition.StringLike)))
		}
		prefixes := st.Condition.StringLike["s3:prefix"]
		if len(prefixes) == 0 {
			t.Fatalf("%s names no s3:prefix", action)
		}
		out := make([]string, 0, len(prefixes))
		for _, p := range prefixes {
			prefix, ok := strings.CutSuffix(p, "*")
			if !ok || !strings.HasSuffix(prefix, "/") {
				t.Fatalf("a listing of %q", p)
			}
			out = append(out, prefix)
		}
		return out
	}
	allowed, denied = granted{}, granted{}
	verbOf := map[string]Verb{"s3:PutObject": Put, "s3:GetObject": Get, "s3:DeleteObject": Delete}
	for _, st := range doc.Statement {
		var target granted
		switch st.Effect {
		case "Allow":
			target = allowed
		case "Deny":
			target = denied
		default:
			t.Fatalf("a statement's effect is %q", st.Effect)
		}
		for _, action := range st.Action {
			switch verb, ok := verbOf[action]; {
			case ok:
				for _, r := range st.Resource {
					target.add(objectPrefix(action, r), verb)
				}
			case action == "s3:ListBucket":
				for _, p := range listPrefixes(st, action) {
					target.add(p, List)
				}
			case action == "s3:AbortMultipartUpload" && st.Effect == "Allow":
				// An artifact's upload aborts the parts it leaves; it is
				// part of a put and grants no other.
				if !slices.Equal(st.Resource, stringOrList{objects + "orkflows/*"}) {
					t.Fatalf("%s on %q", action, st.Resource)
				}
			default:
				t.Fatalf("the documented policy %ss %s, which no table names", strings.ToLower(st.Effect), action)
			}
		}
	}
	return allowed, denied
}

// prefixesOverlap reports whether two slash-ended prefix names cover any key
// in common, including one prefix containing the other.
func prefixesOverlap(a, b string) bool {
	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}

// deniedProblems returns the ways the documented denials disagree with want
// (the tests' policy) and with the table's "nothing" rows: want grants no verb
// on a denied prefix, every JSON Deny lies under a table-denied prefix, no
// Deny denies a verb want allows, and the JSON policy denies put, get, delete
// and list on every table-denied prefix.
func deniedProblems(want granted, tableDenied map[string]bool, jsonDenied granted) []string {
	var out []string
	for denied := range tableDenied {
		for prefix, verbs := range want {
			if prefixesOverlap(prefix, denied) {
				out = append(out, fmt.Sprintf("want grants %v on %s, which the table marks denied (%s)", slices.Sorted(maps.Keys(verbs)), prefix, denied))
			}
		}
		for _, v := range []Verb{Put, Get, Delete, List} {
			covered := false
			for prefix, verbs := range jsonDenied {
				if strings.HasPrefix(prefix, denied) && verbs[v] {
					covered = true
					break
				}
			}
			if !covered {
				out = append(out, fmt.Sprintf("the JSON policy does not deny %s under %s", v, denied))
			}
		}
	}
	for prefix, verbs := range jsonDenied {
		under := false
		for denied := range tableDenied {
			if strings.HasPrefix(prefix, denied) {
				under = true
				break
			}
		}
		if !under {
			out = append(out, fmt.Sprintf("the JSON policy denies %v on %s, which the table does not mark denied", slices.Sorted(maps.Keys(verbs)), prefix))
		}
		for v := range verbs {
			for allowedPrefix, allowedVerbs := range want {
				if prefixesOverlap(prefix, allowedPrefix) && allowedVerbs[v] {
					out = append(out, fmt.Sprintf("the JSON policy denies %s on %s, which want allows on %s", v, prefix, allowedPrefix))
				}
			}
		}
	}
	return out
}

// TestOrkerPolicy_IsTheDocumentedOne holds the policy the tests run an Orker
// under to both of its statements in docs/DEPLOY.md, the table and the AWS
// document an operator copies, verb by verb, so none of the three can change
// alone; and holds the table's engine-only "nothing" row and the JSON
// policy's explicit Deny statements to the no-allow rule.
func TestOrkerPolicy_IsTheDocumentedOne(t *testing.T) {
	want := granted{}
	for _, rule := range OrkerPolicy() {
		for _, v := range rule.Verbs {
			if v != Head {
				want.add(rule.Prefix, v)
			}
		}
		if slices.Contains(rule.Verbs, Head) != slices.Contains(rule.Verbs, Get) {
			t.Errorf("%s: a HEAD is a GET to a store's policy", rule.Prefix)
		}
	}
	section := documentedSection(t)
	tableAllowed, tableDenied := tableGrants(t, section)
	jsonAllowed, jsonDenied := jsonGrants(t, section)
	for name, got := range map[string]granted{"table": tableAllowed, "JSON policy": jsonAllowed} {
		for prefix := range maps.Keys(want) {
			if !maps.Equal(got[prefix], want[prefix]) {
				t.Errorf("docs/DEPLOY.md's %s grants %v on %s; the tests' policy grants %v", name, slices.Sorted(maps.Keys(got[prefix])), prefix, slices.Sorted(maps.Keys(want[prefix])))
			}
		}
		for prefix := range got {
			if want[prefix] == nil {
				t.Errorf("docs/DEPLOY.md's %s grants %s, which the tests' policy does not name", name, prefix)
			}
		}
	}
	if !tableDenied["metadata/idempotency/"] {
		t.Error(`docs/DEPLOY.md's table does not mark metadata/idempotency/ as "nothing"`)
	}
	for _, problem := range deniedProblems(want, tableDenied, jsonDenied) {
		t.Error(problem)
	}
}

// TestTableGrants_ReadsNothing: a row whose verb cell starts "nothing" is a
// denied prefix, not a parse error, and grants no verb.
func TestTableGrants_ReadsNothing(t *testing.T) {
	section := "| Prefix | An Orker needs |\n| --- | --- |\n" +
		"| `orkflows/`, `manifests/` | put, get, list; an artifact's upload may be multipart |\n" +
		"| `metadata/idempotency/` (claim heads) | nothing: engine credential only |\n"
	allowed, denied := tableGrants(t, section)
	wantAllowed := map[Verb]bool{Put: true, Get: true, List: true}
	if !maps.Equal(allowed["orkflows/"], wantAllowed) || !maps.Equal(allowed["manifests/"], wantAllowed) {
		t.Errorf("allowed = %v, want put, get, list on orkflows/ and manifests/", allowed)
	}
	if len(allowed["metadata/idempotency/"]) != 0 {
		t.Errorf("a denied row granted %v", allowed["metadata/idempotency/"])
	}
	if !denied["metadata/idempotency/"] || len(denied) != 1 {
		t.Errorf("denied = %v, want only metadata/idempotency/", denied)
	}
}

// TestJSONGrants_ReadsDeny: the JSON policy's Deny statements are read as
// denials, object actions by resource prefix and ListBucket by its s3:prefix
// condition, beside the Allow statements' grants.
func TestJSONGrants_ReadsDenyAndListCondition(t *testing.T) {
	section := "On AWS S3:\n```json\n" + `{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject"],
     "Resource": ["arn:aws:s3:::BUCKET/orkflows/*"]},
    {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::BUCKET",
     "Condition": {"StringLike": {"s3:prefix": ["orkflows/*"]}}},
    {"Effect": "Deny", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
     "Resource": "arn:aws:s3:::BUCKET/metadata/idempotency/*"},
    {"Effect": "Deny", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::BUCKET",
     "Condition": {"StringLike": {"s3:prefix": ["metadata/idempotency/*"]}}}
  ]
}` + "\n```"
	allowed, denied := jsonGrants(t, section)
	if want := map[Verb]bool{Put: true, Get: true, List: true}; !maps.Equal(allowed["orkflows/"], want) {
		t.Errorf("allowed on orkflows/ = %v, want %v", allowed["orkflows/"], want)
	}
	if want := map[Verb]bool{Put: true, Get: true, Delete: true, List: true}; !maps.Equal(denied["metadata/idempotency/"], want) {
		t.Errorf("denied on metadata/idempotency/ = %v, want %v", denied["metadata/idempotency/"], want)
	}
}

// TestDeniedProblems: the deny checks catch a policy that grants a denied
// prefix, a JSON Deny outside the denied prefixes, a Deny of an allowed prefix
// or verb, and a table-denied prefix the JSON policy does not deny for every
// verb.
func TestDeniedProblems(t *testing.T) {
	allDenied := func() granted {
		return granted{"metadata/idempotency/": {Put: true, Get: true, Delete: true, List: true}}
	}
	allowed := func() granted {
		return granted{"metadata/commits/": {Put: true, Get: true, List: true}}
	}
	tableDenied := func() map[string]bool { return map[string]bool{"metadata/idempotency/": true} }
	cases := []struct {
		name        string
		want        granted
		tableDenied map[string]bool
		jsonDenied  granted
		problem     string
	}{
		{name: "consistent", want: allowed(), tableDenied: tableDenied(), jsonDenied: allDenied()},
		{name: "want grants the denied prefix", want: granted{"metadata/idempotency/": {Get: true}},
			tableDenied: tableDenied(), jsonDenied: allDenied(), problem: "which the table marks denied"},
		{name: "want grants a parent of the denied prefix", want: granted{"metadata/": {Get: true}},
			tableDenied: tableDenied(), jsonDenied: allDenied(), problem: "which the table marks denied"},
		{name: "JSON denies a prefix not marked denied", want: allowed(),
			tableDenied: map[string]bool{}, jsonDenied: allDenied(), problem: "which the table does not mark denied"},
		{name: "JSON denies an allowed prefix and verb", want: allowed(), tableDenied: tableDenied(),
			jsonDenied: granted{
				"metadata/idempotency/": {Put: true, Get: true, Delete: true, List: true},
				"metadata/commits/":     {Put: true},
			}, problem: "which want allows"},
		{name: "JSON does not deny every verb of a denied prefix", want: allowed(), tableDenied: tableDenied(),
			jsonDenied: granted{"metadata/idempotency/": {Put: true, Get: true, Delete: true}},
			problem:    "does not deny list"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := deniedProblems(tc.want, tc.tableDenied, tc.jsonDenied)
			if tc.problem == "" {
				if len(got) != 0 {
					t.Fatalf("deniedProblems = %v, want none", got)
				}
				return
			}
			if !slices.ContainsFunc(got, func(s string) bool { return strings.Contains(s, tc.problem) }) {
				t.Fatalf("deniedProblems = %v, want one naming %q", got, tc.problem)
			}
		})
	}
}
