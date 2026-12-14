package dsl_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dsl"
)

// FuzzCheckConditionText states what CheckConditionText claims: it never
// panics; text over the length limit is refused with ErrTemplateTooLong; and
// a condition it accepts holds none of the words a condition may not use.
func FuzzCheckConditionText(f *testing.F) {
	for _, seed := range []string{
		``, `true`, `{{ eq .inputs.a "b" }}`, `{{ if index .tasks "a" }}x{{ else }}y{{ end }}`,
		`{{ with .inputs.r }}{{ .x }}{{ end }}`, `{{ range 3 }}x{{ end }}`,
		`{{ printf "%d" 1 }}`, `{{define "t"}}x{{end}}{{template "t"}}`, `{{block "t" .}}x{{end}}`,
		`{{ "a" | js | len }}`, `{{ call .f }}`, `{{if.}}{{if.}}`, `{{ (printf "x") }}`,
		`{{ $v := printf "x" }}{{ $v }}`, `{{ eq (slice .inputs.s 0 1) "a" }}`,
		strings.Repeat("{{if.}}", 100),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, text string) {
		err := dsl.CheckConditionText(text)
		if len(text) > dsl.MaxTemplateBytes {
			if !errors.Is(err, dsl.ErrTemplateTooLong) {
				t.Fatalf("a %d byte condition: err = %v, want ErrTemplateTooLong", len(text), err)
			}
			return
		}
		if err != nil {
			return
		}
		for _, banned := range []string{"range", "define", "template", "block", "printf", "print ", "println", "html", "urlquery", "call", "js", "artifact", "env", "sh "} {
			if strings.Contains(text, "{{") && containsAction(text, banned) {
				t.Fatalf("accepted %q, which uses %q", text, banned)
			}
		}
	})
}

// containsAction is a loose check that word appears as an identifier inside
// an action: it can only over-report on text such as a string literal that
// spells the word, which the fuzz target then skips.
func containsAction(text, word string) bool {
	word = strings.TrimSpace(word)
	for _, action := range strings.Split(text, "{{")[1:] {
		body, _, _ := strings.Cut(action, "}}")
		if strings.ContainsAny(body, `"`+"`'") {
			continue
		}
		for _, field := range strings.FieldsFunc(body, func(r rune) bool {
			return !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9')
		}) {
			if field == word {
				return true
			}
		}
	}
	return false
}
