package dsl_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/orkstack/orkstack/internal/dsl"
)

// spinningTemplates print nothing, so the output cap never trips, and
// text/template cannot be cancelled: only a step budget ends them.
var spinningTemplates = map[string]string{
	"range over a huge integer":  `{{range 9223372036854775807}}{{end}}`,
	"nested integer ranges":      `{{range 3000}}{{range 3000}}{{range 3000}}{{end}}{{end}}{{end}}`,
	"define fanning out":         `{{define "a"}}{{template "b"}}{{template "b"}}{{end}}{{define "b"}}{{template "c"}}{{template "c"}}{{end}}{{define "c"}}{{range 100000}}{{end}}{{end}}{{range 1000}}{{template "a"}}{{end}}`,
	"a block in a long range":    `{{range 9223372036854775807}}{{block "b" .}}{{end}}{{end}}`,
	"a string doubled in a loop": `{{$x := "ab"}}{{range 40}}{{$x = printf "%s%s" $x $x}}{{end}}{{len $x}}`,
	"one printf of many widths":  `{{printf "` + strings.Repeat("%01000000d", 5000) + `" 0}}`,
	"printf building each step":  `{{range 9223372036854775807}}{{$x := printf "%01000000d" 0}}{{end}}`,
	"html over a big string":     `{{range 9223372036854775807}}{{$x := html (printf "%0100000d" 0)}}{{end}}`,
	"an else branch that loops":  `{{range 9223372036854775807}}{{if false}}x{{else}}{{end}}{{end}}`,
	"a with around a long range": `{{with 1}}{{range 9223372036854775807}}{{end}}{{end}}`,
}

func TestExecuteChecked_EndsATemplateThatPrintsNothingAndNeverStops(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	for name, text := range spinningTemplates {
		t.Run(name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := dsl.ExecuteChecked(text, map[string]any{}, parse)
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, dsl.ErrRenderBudget) {
					t.Fatalf("err = %v, want ErrRenderBudget", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the template was still running after 10s: nothing ends it")
			}
		})
	}
}

func TestExecuteChecked_StillRunsALoopWithinTheBudget(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	got, err := dsl.ExecuteChecked(`{{range 50000}}{{end}}{{range $i := 3}}{{$i}}{{end}}`, nil, parse)
	if err != nil || got != "012" {
		t.Fatalf("got %q, %v; want 012", got, err)
	}
}

// One document's strings share one budget: many cheap-looking leaves cannot
// each take a full one.
func TestRenderValues_ShareOneBudgetAcrossAllTheStrings(t *testing.T) {
	leaf := "{{range 120000}}{{end}}"
	doc := map[string]any{}
	for i := 0; i < 10; i++ {
		doc[fmt.Sprintf("k%d", i)] = leaf
	}
	_, err := dsl.RenderValues("with", doc, nil, nil)
	if !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderBudget once the leaves together pass the budget", err)
	}
	if _, err := dsl.RenderValues("with", map[string]any{"a": leaf, "b": leaf}, nil, nil); err != nil {
		t.Fatalf("two leaves within the budget: %v", err)
	}
}

func TestExecuteChecked_TheTextBuiltinsStillWork(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	got, err := dsl.ExecuteChecked(`{{printf "%05d|%s|%v" 42 "a" true}}{{print "x" 1}}{{println "z"}}{{html "<a>"}}{{js "'"}}{{urlquery "a b"}}`, nil, parse)
	want := "00042|a|truex1z\n&lt;a&gt;\\'a+b"
	if err != nil || got != want {
		t.Fatalf("got %q, %v; want %q", got, err, want)
	}
}

// Work the step count cannot price ends on the byte budget, deterministically.
func TestExecuteChecked_PricesTheWorkASingleStepDoes(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	big := make(map[string]any, 20000)
	for i := 0; i < 20000; i++ {
		big[fmt.Sprintf("k%d", i)] = i
	}
	arr := make([]any, 20000)
	for i := range arr {
		arr[i] = map[string]any{}
	}
	s1k := strings.Repeat("a", 1024)
	manyArgs := strings.Repeat(" $.arr", 2000)
	cases := map[string]string{
		"a map sorted on every pass":          `{{range 100000}}{{range $.m}}{{break}}{{end}}{{end}}`,
		"one large value passed many times":   `{{$x := printf "%#v` + strings.Repeat("%#v", 1999) + `"` + manyArgs + `}}`,
		"print of the same large value":       `{{range 100000}}{{$x := print $.arr}}{{end}}`,
		"an argument reused by every verb":    `{{$x := printf "` + strings.Repeat("%[1]s", 10000) + `" $.s}}`,
		"a format grown while the loop runs":  `{{$f := "%[1]s"}}{{range 30}}{{$f = print $f $f}}{{end}}{{$x := printf $f $.s}}`,
		"cheap actions in a long loop":        `{{range 100000}}` + strings.Repeat(`{{if 0}}{{end}}`, 4000) + `{{end}}`,
		"a float printed by every verb":       `{{$f := "%[1]f"}}{{range 18}}{{$f = print $f $f}}{{end}}{{$x := printf $f 1e308}}`,
		"a string built past the string cap":  `{{$x := printf "%01048575d" 0}}{{$y := printf "%[1]s%[1]s" $x}}`,
		"many large string comparisons":       `{{$a := printf "%01048575d" 1}}{{$b := printf "%01048575d" 2}}{{range 100}}{{if eq $a ` + strings.Repeat("$b ", 5000) + `}}x{{end}}{{end}}`,
		"stacked parenthesised comparisons":   `{{$a := printf "%01048575d" 1}}{{$b := printf "%01048575d" 2}}{{if and ` + strings.Repeat("(lt $a $b) ", 3000) + `}}x{{end}}`,
		"a width applied to every element":    `{{printf "%0999999v" $.floats}}`,
		"printf over many copies of an array": `{{printf ""` + strings.Repeat(" $.arr", 8000) + `}}`,
		"and with many arguments":             `{{range 100000}}{{if and ` + strings.Repeat("1 ", 30000) + `}}{{end}}{{end}}`,
		"a long pipe chain":                   `{{range 100000}}{{if 1` + strings.Repeat("|not", 14000) + `}}{{end}}{{end}}`,
		"js over a big value":                 `{{range 100000}}{{$x := js $.arr}}{{end}}`,
	}
	for name, text := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := dsl.ExecuteChecked(text, map[string]any{"m": big, "arr": arr, "s": s1k, "floats": make([]any, 300)}, parse)
			if !errors.Is(err, dsl.ErrRenderBudget) {
				t.Fatalf("err = %v, want ErrRenderBudget", err)
			}
		})
	}
}

// A range over a large array of one document stays within the step budget.
func TestExecuteChecked_ARangeOverALargeArrayStillRuns(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	arr := make([]any, 100000)
	if _, err := dsl.ExecuteChecked(`{{range .a}}{{end}}`, map[string]any{"a": arr}, parse); err != nil {
		t.Fatal(err)
	}
}

// The replaced comparisons and text builtins behave as text/template's own.
func TestExecuteChecked_TheGuardedBuiltinsMatchTextTemplate(t *testing.T) {
	data := map[string]any{"n": 3, "s": "abc", "f": 1.5, "b": true, "z": nil, "l": []any{1, "a"}}
	for _, text := range []string{
		`{{eq .n 3}}`, `{{eq .n 1 2 3}}`, `{{ne .s "x"}}`, `{{lt .n 4}}`, `{{le .f 1.5}}`, `{{gt .s "abb"}}`, `{{ge .n 4}}`,
		`{{eq .s 1}}`, `{{lt .s 1}}`, `{{eq .z nil}}`, `{{eq .l .l}}`, `{{eq}}`, `{{eq .n}}`, `{{and (lt .n 4) (gt .n 1)}}`,
		`{{printf "%d-%s-%v" .n .s .l}}`, `{{printf "%d" .s}}`, `{{printf}}`, `{{print .n .s}}`, `{{println .n}}`,
		`{{html "<a&b>"}}`, `{{js "it's"}}`, `{{urlquery "a b&c"}}`, `{{range .l}}{{.}}{{end}}`, `{{range $i, $e := .l}}{{$i}}{{$e}}{{else}}x{{end}}`,
		`{{with .s}}{{.}}{{end}}`, `{{define "a"}}{{.}}{{end}}{{template "a" .n}}`, `{{if .b}}y{{else}}n{{end}}`,
	} {
		plain, plainErr := func() (string, error) {
			tmpl, err := template.New("t").Option("missingkey=error").Parse(text)
			if err != nil {
				return "", err
			}
			var sb strings.Builder
			err = tmpl.Execute(&sb, data)
			return sb.String(), err
		}()
		guarded, guardedErr := dsl.ExecuteChecked(text, data, func(text string) (*template.Template, error) {
			return template.New("t").Option("missingkey=error").Parse(text)
		})
		if (plainErr == nil) != (guardedErr == nil) || (plainErr == nil && plain != guarded) {
			t.Errorf("%s: plain %q, %v; guarded %q, %v", text, plain, plainErr, guarded, guardedErr)
		}
	}
}

// What an author writes cannot grow the comparison cache: any number of
// operands uses the templates of arities 0 to 2.
func TestExecuteChecked_ManyOperandsLeaveTheComparisonCacheBounded(t *testing.T) {
	parse := func(text string) (*template.Template, error) { return dsl.Parse("t", text) }
	for n := 3; n < 60; n++ {
		text := "{{eq 1" + strings.Repeat(" 2", n) + " 1}}{{lt 1" + strings.Repeat(" 2", n) + "}}"
		if _, err := dsl.ExecuteChecked(text, nil, parse); err == nil {
			t.Fatalf("arity %d: lt with %d operands succeeded", n, n+1)
		}
	}
	if got := dsl.ComparisonTemplatesForTest(); got > 6*3 {
		t.Fatalf("the cache holds %d templates, want at most 18", got)
	}
}

// A comparison fails with the builtin's own message, not the helper's.
func TestExecuteChecked_ComparisonErrorsAreTextTemplates(t *testing.T) {
	data := map[string]any{"s": "a", "n": 1}
	for _, text := range []string{`{{eq .s 1}}`, `{{lt .s 1}}`, `{{lt 1 2 3}}`, `{{eq}}`, `{{lt .n}}`, `{{eq .n 1 "a"}}`, `{{eq .n 2 "a"}}`, `{{ne .s}}`} {
		plain := template.Must(template.New("t").Parse(text)).Execute(new(strings.Builder), data)
		_, guarded := dsl.ExecuteChecked(text, data, func(text string) (*template.Template, error) { return template.New("t").Parse(text) })
		if (plain == nil) != (guarded == nil) {
			t.Fatalf("%s: plain %v, guarded %v", text, plain, guarded)
		}
		if plain != nil {
			// The builtin's own message, with no helper template in it.
			want := plain.Error()
			want = want[strings.LastIndex(want, ": ")+2:]
			if want == "" || !strings.HasSuffix(guarded.Error(), want) || strings.Contains(guarded.Error(), "(index . 0)") {
				t.Errorf("%s:\n plain   %v\n guarded %v", text, plain, guarded)
			}
		}
	}
}

// Many strings of one document cannot each print the most: the allowance of
// printed text is the document's.
func TestRenderValues_TheDocumentsPrintedTextIsOneAllowance(t *testing.T) {
	big := strings.Repeat("x", 200<<10)
	doc := map[string]any{}
	for i := 0; i < 200; i++ {
		doc[fmt.Sprintf("k%d", i)] = "{{range 32}}{{$.inputs.big}}{{end}}"
	}
	_, err := dsl.RenderValues("with", doc, map[string]any{"big": big}, nil)
	if !errors.Is(err, dsl.ErrRenderTooLarge) && !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderTooLarge or ErrRenderBudget", err)
	}
	if _, err := dsl.RenderValues("with", map[string]any{"a": "{{.inputs.big}}", "b": "{{.inputs.big}}"}, map[string]any{"big": big}, nil); err != nil {
		t.Fatalf("two strings within the allowance: %v", err)
	}
}
