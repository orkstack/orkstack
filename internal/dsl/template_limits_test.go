package dsl_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"text/template"

	"github.com/orkstack/orkstack/internal/dsl"
)

func limitsDoc(field, text string) []byte {
	return []byte("apiVersion: orkstack/v1\nkind: Orkflow\nname: x\nversion: \"1\"\ntasks:\n  - id: a\n    uses: shell\n" +
		"    " + field + ": |-\n      " + strings.ReplaceAll(text, "\n", "\n      ") + "\n")
}

// A template over the length limit is refused before it is parsed, in the
// condition and in a with: value alike. 600,000 unclosed openers overflow the
// parser's stack and end the process if they are ever parsed.
func TestCompile_RefusesATemplateOverTheLengthLimitBeforeParsingIt(t *testing.T) {
	for _, tc := range []struct{ name, field, text string }{
		{"unclosed if in a condition", "condition", strings.Repeat("{{if.}}", 600000)},
		{"nested if in a condition", "condition", strings.Repeat("{{if true}}", 600000) + strings.Repeat("{{end}}", 600000)},
		{"just over the limit", "condition", "{{ true }}" + strings.Repeat(" ", dsl.MaxTemplateBytes)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := dsl.Compile(limitsDoc(tc.field, tc.text))
			if err == nil || !strings.Contains(err.Error(), "too long") {
				t.Fatalf("Compile err = %v, want a template too long refusal", err)
			}
		})
	}
	t.Run("unclosed if in a with value", func(t *testing.T) {
		doc := "apiVersion: orkstack/v1\nkind: Orkflow\nname: x\nversion: \"1\"\ntasks:\n  - id: a\n    uses: shell\n    with:\n      command: |-\n        " +
			strings.Repeat("{{if.}}", 600000) + "\n"
		if _, err := dsl.Compile([]byte(doc)); err == nil || !strings.Contains(err.Error(), "too long") {
			t.Fatalf("Compile err = %v, want a template too long refusal", err)
		}
	})
}

// The five documents CR1 measured, each refused by the validator.
func TestCompile_RefusesTheConditionsThatCostWithoutBound(t *testing.T) {
	var noLoop strings.Builder
	noLoop.WriteString(`{{$v0 := printf "%100000d" 1}}`)
	for i := 1; i <= 4; i++ {
		fmt.Fprintf(&noLoop, "{{$v%d := printf \"%%s%%s%%s%%s%%s%%s%%s%%s%%s%%s\" %s}}", i, strings.TrimSpace(strings.Repeat(fmt.Sprintf("$v%d ", i-1), 10)))
	}
	noLoop.WriteString("{{len $v4}}")
	cases := map[string]string{
		"range loop":     `{{ range 200 }}{{ printf "%999999d" 1 }}{{ end }}`,
		"empty range":    `{{ range 100000000 }}{{ end }}`,
		"printf no loop": noLoop.String(),
		"js doubling":    `{{ "\\" | js | js | js | len }}`,
		"define":         `{{define "t0"}}{{template "t1"}}{{end}}{{define "t1"}}x{{end}}{{template "t0"}}`,
		"block":          `{{block "t" .}}x{{end}}`,
		"template":       `{{template "t"}}`,
		"print":          `{{ print "a" }}`,
		"html":           `{{ html "a" }}`,
		"urlquery":       `{{ urlquery "a" }}`,
		"call":           `{{ call .inputs.f }}`,
		"helper":         `{{ env "X" }}`,
	}
	for name, text := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := dsl.Compile(limitsDoc("condition", text)); err == nil {
				t.Fatalf("Compile accepted %q", text)
			}
		})
	}
}

func TestCompile_AcceptsTheConditionsTheDocsAndExamplesUse(t *testing.T) {
	for _, text := range []string{
		`{{ eq .tasks.a.output.status 200.0 }}`,
		`{{ and (ne .inputs.r "hold") .inputs.notify }}`,
		`{{ or (lt .inputs.count 3.0) (le .inputs.count 3.0) (gt .inputs.count 1.0) (ge .inputs.count 1.0) }}`,
		`{{ not .inputs.dry_run }}`,
		`{{ if index .tasks "a" }}{{ .tasks.a.output.approved }}{{ else }}true{{ end }}`,
		`{{ with .inputs.region }}{{ eq .name "eu" }}{{ end }}`,
		`{{ gt (len .inputs.items) 0 }}`,
		`{{ eq (slice .inputs.s 0 2) "ab" }}`,
		`{{ if true }}{{ "yes" }}{{ end }}`,
		`{{ $x := .inputs.v }}{{ $x }}`,
	} {
		if _, err := dsl.Compile(limitsDocWithNeeds(text)); err != nil {
			t.Errorf("Compile(%q): %v", text, err)
		}
	}
}

// limitsDocWithNeeds is a two-task document so a condition may read .tasks.a.
func limitsDocWithNeeds(text string) []byte {
	return []byte("apiVersion: orkstack/v1\nkind: Orkflow\nname: x\nversion: \"1\"\ninputs:\n  r: {type: string}\n  count: {type: number}\n  notify: {type: boolean}\n  dry_run: {type: boolean}\n  region: {type: object}\n  items: {type: array}\n  s: {type: string}\n  v: {type: string}\n  f: {type: string}\ntasks:\n  - id: a\n    uses: shell\n  - id: b\n    uses: shell\n    needs: [a]\n    condition: |-\n      " + text + "\n")
}

func TestExecuteChecked_StopsAtTheOutputCapAndTheLengthLimit(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	big := strings.Repeat("x", dsl.MaxRenderedBytes/2+1)
	_, err := dsl.ExecuteChecked(`{{ .a }}{{ .a }}`, map[string]any{"a": big}, parse)
	if !errors.Is(err, dsl.ErrRenderTooLarge) {
		t.Errorf("a render past the cap: err = %v, want ErrRenderTooLarge", err)
	}
	_, err = dsl.ExecuteChecked("{{ 1 }}"+strings.Repeat(" ", dsl.MaxTemplateBytes), nil, parse)
	if !errors.Is(err, dsl.ErrTemplateTooLong) {
		t.Errorf("an over-long template: err = %v, want ErrTemplateTooLong", err)
	}
}

// The checks that run before the per-field one: each.over and outputs: are
// parsed by earlier rules, so a long one must be refused up front.
func TestCompile_RefusesALongTemplateInEveryField(t *testing.T) {
	long := strings.Repeat("{{if.}}", 600000)
	for name, doc := range map[string]string{
		"outputs":   "apiVersion: orkstack/v1\nkind: Orkflow\nname: x\nversion: \"1\"\noutputs:\n  o: |-\n    " + long + "\ntasks:\n  - id: a\n    uses: shell\n",
		"each.over": "apiVersion: orkstack/v1\nkind: Orkflow\nname: x\nversion: \"1\"\ntasks:\n  - id: a\n    uses: shell\n    each:\n      over: |-\n        " + long + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := dsl.Compile([]byte(doc)); err == nil {
				t.Fatal("Compile accepted it")
			}
		})
	}
}

// Parse itself refuses an over-long text, so the parses that run in workflow
// code on a stored composed with: or outputs: are bounded too.
func TestParseAndReferencedUpstreamIn_RefuseAnOverLongTemplate(t *testing.T) {
	long := "{{ 1 }}" + strings.Repeat(" ", dsl.MaxTemplateBytes)
	if _, err := dsl.Parse("t", long); !errors.Is(err, dsl.ErrTemplateTooLong) {
		t.Errorf("Parse err = %v, want ErrTemplateTooLong", err)
	}
	if _, err := dsl.ReferencedUpstreamIn(map[string]any{"k": long}); err == nil {
		t.Error("ReferencedUpstreamIn accepted an over-long template")
	}
	if dsl.ReadsRunRoot(map[string]any{"k": "{{ .run.origin.kind }}" + strings.Repeat(" ", dsl.MaxTemplateBytes)}) {
		t.Error("ReadsRunRoot parsed an over-long template")
	}
}

// A call may take at most dsl.MaxConditionOperands operands: eq compares its
// first operand with each of the others, so one call over many large strings
// costs workflow code time in proportion to their number.
func TestCheckConditionText_RefusesACallWithTooManyOperands(t *testing.T) {
	call := func(fn string, n int) string {
		return "{{ " + fn + strings.Repeat(` "a"`, n) + " }}"
	}
	for _, fn := range []string{"eq", "ne", "and", "or", "index"} {
		if err := dsl.CheckConditionText(call(fn, dsl.MaxConditionOperands)); err != nil {
			t.Errorf("%s with %d operands: %v", fn, dsl.MaxConditionOperands, err)
		}
		err := dsl.CheckConditionText(call(fn, dsl.MaxConditionOperands+1))
		if !errors.Is(err, dsl.ErrConditionRefused) {
			t.Errorf("%s with %d operands: err = %v, want ErrConditionRefused", fn, dsl.MaxConditionOperands+1, err)
		}
	}
	// A value piped in is an operand too.
	piped := `{{ "a" | eq` + strings.Repeat(` "a"`, dsl.MaxConditionOperands) + ` }}`
	if err := dsl.CheckConditionText(piped); !errors.Is(err, dsl.ErrConditionRefused) {
		t.Errorf("piped operand: err = %v, want ErrConditionRefused", err)
	}
	// The limit is per call: many calls of a few operands are fine.
	many := "{{ and" + strings.Repeat(` (eq "a" "b")`, dsl.MaxConditionOperands) + " }}"
	if err := dsl.CheckConditionText(many); err != nil {
		t.Errorf("many small calls: %v", err)
	}
}
