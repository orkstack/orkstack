package engine

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/dsl"
)

// The conditions CR1 measured cost gigabytes or minutes. Hardened, each is
// refused before it runs, quickly, with a typed error.
func TestEvaluateCondition_RefusesTheUnboundedShapes(t *testing.T) {
	for name, tc := range map[string]struct {
		expr string
		want error
	}{
		"range loop":     {`{{ range 200 }}{{ printf "%999999d" 1 }}{{ end }}`, dsl.ErrConditionRefused},
		"empty range":    {`{{ range 100000000 }}{{ end }}`, dsl.ErrConditionRefused},
		"printf":         {`{{$v := printf "%100000d" 1}}{{len $v}}`, dsl.ErrConditionRefused},
		"js":             {`{{ "\\" | js | js | len }}`, dsl.ErrConditionRefused},
		"define":         {`{{define "t"}}{{template "t"}}{{template "t"}}{{end}}{{template "t"}}`, dsl.ErrConditionRefused},
		"unclosed ifs":   {strings.Repeat("{{if.}}", 600000), dsl.ErrTemplateTooLong},
		"nested ifs":     {strings.Repeat("{{if true}}", 600000) + strings.Repeat("{{end}}", 600000), dsl.ErrTemplateTooLong},
		"over the limit": {"{{ true }}" + strings.Repeat(" ", dsl.MaxTemplateBytes), dsl.ErrTemplateTooLong},
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			_, err := evaluateCondition(tc.expr, nil, nil, nil)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if len(err.Error()) > 1024 {
				t.Errorf("the error carries the whole condition: %d bytes", len(err.Error()))
			}
			if d := time.Since(start); d > time.Second {
				t.Errorf("took %v", d)
			}
		})
	}
}

// A condition that only uses allowed functions can still print its input
// many times; the output cap stops it.
func TestEvaluateCondition_CapsWhatItPrints(t *testing.T) {
	big := strings.Repeat("x", 40<<10)
	_, err := evaluateCondition(`{{ .inputs.s }}{{ .inputs.s }}`, map[string]any{"s": big}, nil, nil)
	if !errors.Is(err, dsl.ErrRenderTooLarge) {
		t.Fatalf("err = %v, want ErrRenderTooLarge", err)
	}
	if got, err := evaluateCondition(`{{ .inputs.s }}`, map[string]any{"s": big}, nil, nil); err != nil || !got {
		t.Errorf("a printed value under the cap = %v, %v; want true, nil", got, err)
	}
}

// A condition's cost is the text its comparisons read, so it is budgeted by
// that, not by the operands of one call: the same work split over many calls of
// a few operands each, and over many actions, ends with the work budget.
func TestEvaluateCondition_EndsAConditionThatComparesTooMuchText(t *testing.T) {
	a := strings.Repeat("a", 200<<10) + "x"
	b := strings.Repeat("a", 200<<10) + "y"
	inputs := map[string]any{"a": a, "b": b}
	var calls strings.Builder
	for i := 0; i < 1000; i++ {
		calls.WriteString(`{{ if eq $a $b $b }}{{ end }}`)
	}
	for name, expr := range map[string]string{
		"many actions": `{{ $a := .inputs.a }}{{ $b := .inputs.b }}` + calls.String(),
		"or of calls":  `{{ $a := .inputs.a }}{{ $b := .inputs.b }}` + strings.Repeat(`{{ if or`+strings.Repeat(` (eq $a $b $b)`, 60)+` }}{{ end }}`, 50),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := evaluateCondition(expr, inputs, nil, nil)
			if !errors.Is(err, dsl.ErrRenderBudget) {
				t.Fatalf("err = %v, want ErrRenderBudget", err)
			}
		})
	}
	// An ordinary condition over the same strings is untouched.
	if _, err := evaluateCondition(`{{ eq .inputs.a .inputs.b }}`, inputs, nil, nil); err != nil {
		t.Errorf("one comparison: %v", err)
	}
}

// Looking up a long string key hashes all of it, and a pair of integers costs a
// helper template: both are charged, so neither can fill a condition.
func TestEvaluateCondition_ChargesIndexKeysAndIntegerComparisons(t *testing.T) {
	m := map[string]any{}
	for i := 0; i < 12; i++ {
		m[fmt.Sprint("k", i)] = i
	}
	key := strings.Repeat("k", 200<<10)
	m[key] = 1
	inputs := map[string]any{"m": m, "key": key}
	for name, expr := range map[string]string{
		"index with a long key": `{{ $m := .inputs.m }}{{ $k := .inputs.key }}` + strings.Repeat(`{{ if index $m $k }}{{ end }}`, 400),
		"integer pairs":         strings.Repeat(`{{ if eq 2`+strings.Repeat(" 1", 60)+` }}{{ end }}`, 400),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := evaluateCondition(expr, inputs, nil, nil); !errors.Is(err, dsl.ErrRenderBudget) {
				t.Fatalf("err = %v, want ErrRenderBudget", err)
			}
		})
	}
	// index keeps its own meaning.
	for expr, want := range map[string]bool{
		`{{ index .inputs.m "k3" }}`:            true,
		`{{ index .inputs.m "k3" | eq 3 }}`:     true,
		`{{ eq (index .inputs.l 1 0) "b" }}`:    true,
		`{{ index .inputs.m "missing" | not }}`: true,
	} {
		in := map[string]any{"m": m, "l": []any{[]any{"a"}, []any{"b"}}}
		got, err := evaluateCondition(expr, in, nil, nil)
		if err != nil || got != want {
			t.Errorf("%s = %v, %v; want %v", expr, got, err, want)
		}
	}
	if _, err := evaluateCondition(`{{ index .inputs.l 9 }}`, map[string]any{"l": []any{1}}, nil, nil); err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Errorf("index out of range: %v", err)
	}
}

// A map is formatted whole when it is printed or when a comparison refuses it,
// before any output cap sees it, so it is charged by its size.
func TestEvaluateCondition_ChargesAMapItFormats(t *testing.T) {
	big := map[string]any{}
	for i := 0; i < 60000; i++ {
		big[fmt.Sprintf("key-%d", i)] = i
	}
	tasks := map[string]map[string]any{"up": big}
	for name, expr := range map[string]string{
		"print":       `{{ .tasks }}`,
		"eq 64 maps":  `{{ $t := .tasks }}{{ eq $t` + strings.Repeat(" $t", 63) + ` }}`,
		"eq nil map":  `{{ eq .tasks nil .tasks }}`,
		"eq missing":  `{{ eq .tasks .nope .tasks }}`,
		"eq nil list": `{{ eq .tasks nil .inputs.list }}`,
		"eq same map": `{{ eq .tasks .tasks }}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := evaluateCondition(expr, map[string]any{"list": []any{1}}, tasks, nil)
			if err == nil {
				t.Fatal("no error")
			}
			// What is formatted is paid for either way: the condition ends at the
			// budget or output cap, or with the comparison's own error.
			if !dsl.IsBudgetError(err) && !strings.Contains(err.Error(), "non-comparable") {
				t.Fatalf("err = %.200v, want a budget, output-cap or comparison error", err)
			}
		})
	}
}

// index of nothing is an error, as text/template's is, never an empty value a
// condition would read as false.
func TestEvaluateCondition_IndexOfNilIsAnError(t *testing.T) {
	for _, expr := range []string{`{{ index nil }}`, `{{ index .inputs.missing }}`} {
		if _, err := evaluateCondition(expr, map[string]any{}, nil, nil); err == nil {
			t.Errorf("%s: no error", expr)
		}
	}
}

// The weight of a comparison operand in a condition is sixteen steps, and a
// document's is two: thirty actions of sixty operands fill a condition and are
// a small part of a document's budget.
func TestComparisonWeights_ConditionSixteenDocumentTwo(t *testing.T) {
	action := `{{ if eq 2` + strings.Repeat(" 1", 60) + ` }}{{ end }}`
	if _, err := evaluateCondition(strings.Repeat(action, 30), nil, nil, nil); !errors.Is(err, dsl.ErrRenderBudget) {
		t.Errorf("a condition of thirty such actions: err = %v, want ErrRenderBudget", err)
	}
	if _, err := evaluateCondition(strings.Repeat(action, 3), nil, nil, nil); err != nil {
		t.Errorf("a condition of three: %v", err)
	}
	// A document pays two steps an operand: 7,000 passes of sixty operands are
	// refused, and 2,000 are not (at one the first would pass, at sixteen the
	// second would be refused).
	loop := func(n int) string { return fmt.Sprintf("{{ range %d }}%s{{ end }}", n, action) }
	if _, err := dsl.RenderValues("with", map[string]any{"a": loop(7000)}, nil, nil); !errors.Is(err, dsl.ErrRenderBudget) {
		t.Errorf("a document of 7000 passes: err = %v, want ErrRenderBudget", err)
	}
	if _, err := dsl.RenderValues("with", map[string]any{"a": loop(2000)}, nil, nil); err != nil {
		t.Errorf("a document of 2000 passes: %v", err)
	}
}

// A comparison with nil formats nothing, so a large value is not charged for it.
func TestEvaluateCondition_ComparingALargeValueWithNilIsFree(t *testing.T) {
	ids := make([]any, 100000)
	for i := range ids {
		ids[i] = 1
	}
	tasks := map[string]map[string]any{"a": {"ids": ids}}
	for expr, want := range map[string]bool{
		`{{ ne .tasks.a.output.ids nil }}`: true,
		`{{ eq .tasks.a.output.ids nil }}`: false,
	} {
		if got, err := evaluateCondition(expr, nil, tasks, nil); err != nil || got != want {
			t.Errorf("%s = %v, %v; want %v", expr, got, err, want)
		}
	}
}

// renderEndsWithin is how much of the calling thread's CPU time a render that
// the budget refuses may take, and renderRaceFactor how many times more the
// race detector may add: the walk slows about tenfold under it, as the dsl
// package's raceSlowdown allows (the repository's 20 is for a gzip and SHA-256
// decode). It is CPU time (passClock), which a loaded host inflates less than
// the wall clock; it counts the calling thread only, and the budget runs on it.
const (
	renderEndsWithin = 2 * time.Second
	renderRaceFactor = 10
)

// renderBound is renderEndsWithin, scaled by renderRaceFactor under the race
// detector only.
func renderBound() time.Duration {
	if raceBuild {
		return renderEndsWithin * renderRaceFactor
	}
	return renderEndsWithin
}

// An operand is walked within what the budget has left, so a call of many large
// operands in a document ends as fast as one of few.
func TestRenderValues_ManyLargeOperandsEndQuickly(t *testing.T) {
	m := map[string]any{}
	for i := 0; i < 25000; i++ {
		m[fmt.Sprint("k", i)] = ""
	}
	text := `{{ $t := .inputs.m }}{{ if eq $t` + strings.Repeat(" $t", 20000) + ` }}{{ end }}`
	clock := newPassClock(t)
	start := clock.now()
	_, err := dsl.RenderValues("with", map[string]any{"a": text}, map[string]any{"m": m}, nil)
	if !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderBudget", err)
	}
	if took := clock.now() - start; took > renderBound() {
		t.Errorf("took %v of %s, bound %v", took, clock.kind(), renderBound())
	}
}

// A document that prints a map is charged for formatting it, as a condition
// is: printing one of realistic size over and over ends at the budget.
func TestRenderValues_PrintingALargeMapIsCharged(t *testing.T) {
	m := map[string]any{}
	for i := 0; i < 25000; i++ {
		m[fmt.Sprint("key-", i)] = i
	}
	clock := newPassClock(t)
	start := clock.now()
	_, err := dsl.RenderValues("with", map[string]any{"a": strings.Repeat(`{{ .inputs.m }}`, 200)}, map[string]any{"m": m}, nil)
	if !dsl.IsBudgetError(err) {
		t.Fatalf("err = %.200v, want a budget error", err)
	}
	if took := clock.now() - start; took > renderBound() {
		t.Errorf("took %v of %s, bound %v", took, clock.kind(), renderBound())
	}
}

// Printing a list to see that it is not empty is an idiom: a list of 15,000
// zeros prints 30,001 bytes and is charged about 555,000 of the 4 MiB, not the worst a
// printf verb could make of it.
func TestEvaluateCondition_PrintingAListIsChargedWhatItPrints(t *testing.T) {
	flags := make([]any, 15000)
	for i := range flags {
		flags[i] = float64(0)
	}
	tasks := map[string]map[string]any{"up": {"flags": flags}}
	if got, err := evaluateCondition(`{{ .tasks.up.output.flags }}`, nil, tasks, nil); err != nil || !got {
		t.Fatalf("= %v, %v; want true", got, err)
	}
}
