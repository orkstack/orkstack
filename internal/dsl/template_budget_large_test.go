package dsl_test

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/dsl"
)

// The bounds are sized so the templates a run's largest inputs call for pass:
// an input is at most 256 KiB, and these are the shapes it is used in.
func TestRenderValues_LargeDataTemplatesPass(t *testing.T) {
	ints := make([]any, 100000)
	for i := range ints {
		ints[i] = i
	}
	s := strings.Repeat("x", 250<<10)
	for name, tc := range map[string]struct {
		tpl string
		in  map[string]any
	}{
		"a comma-join of 100,000 numbers": {`{{range $i, $v := .inputs.a}}{{if $i}},{{end}}{{$v}}{{end}}`, map[string]any{"a": ints}},
		"two copies of a 250 KiB string":  {`{{printf "%s %s" .inputs.s .inputs.s}}`, map[string]any{"s": s}},
		"four copies of a 250 KiB string": {`{{printf "%s%s%s%s" .inputs.s .inputs.s .inputs.s .inputs.s}}`, map[string]any{"s": s}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := dsl.RenderValues("with", map[string]any{"a": tc.tpl}, tc.in, nil); err != nil {
				t.Fatalf("RenderValues: %v", err)
			}
		})
	}
}

// A key that spins past its budget is refused with the budget's reason, not the
// key rule's.
func TestRenderConcurrencyKey_OverTheBudgetIsTemplateBudgetExceeded(t *testing.T) {
	_, err := dsl.RenderConcurrencyKey(`{{ range 9223372036854775807 }}{{ end }}`, nil, dsl.ConcurrencyKeyRun{})
	if err == nil || !strings.HasPrefix(err.Error(), dsl.TemplateBudgetExceededCode) {
		t.Fatalf("err = %v, want the reason %s", err, dsl.TemplateBudgetExceededCode)
	}
}

func TestIsBudgetError(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"the work budget":  {dsl.ErrRenderBudget, true},
		"the print cap":    {dsl.ErrRenderTooLarge, true},
		"either, wrapped":  {&dsl.TemplateError{Stage: dsl.StageRender, Err: dsl.ErrRenderTooLarge}, true},
		"a template error": {&dsl.TemplateError{Stage: dsl.StageRender, Err: dsl.ErrNoValue}, false},
		"nothing":          {nil, false},
	} {
		if got := dsl.IsBudgetError(tc.err); got != tc.want {
			t.Errorf("%s: IsBudgetError = %v, want %v", name, got, tc.want)
		}
	}
}

// What a document may print is a budget failure too, not a template error.
func TestRenderValues_PrintingPastTheCapIsABudgetError(t *testing.T) {
	in := map[string]any{"s": strings.Repeat("x", 250<<10)}
	_, err := dsl.RenderValues("with", map[string]any{"a": strings.Repeat(`{{ .inputs.s }}`, 40)}, in, nil)
	if !dsl.IsBudgetError(err) {
		t.Fatalf("err = %v, want a budget error", err)
	}
}

// A string of exactly the cap is built; one byte more is refused.
func TestRenderValues_TheBuiltStringCapIsExact(t *testing.T) {
	ok := fmt.Sprintf(`{{ $x := printf "%%0%dd" 0 }}{{ len $x }}`, dsl.MaxBuiltStringBytes)
	if got, err := dsl.RenderValues("with", map[string]any{"a": ok}, nil, nil); err != nil || got.(map[string]any)["a"] != fmt.Sprint(dsl.MaxBuiltStringBytes) {
		t.Fatalf("a string of exactly the cap: %v, %v", got, err)
	}
	over := fmt.Sprintf(`{{ $x := printf "%%0%dd" 0 }}{{ len $x }}`, dsl.MaxBuiltStringBytes+1)
	if _, err := dsl.RenderValues("with", map[string]any{"a": over}, nil, nil); !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("a string one byte over the cap: err = %v, want ErrRenderBudget", err)
	}
}

// Looking a long key up in a map hashes all of it, so a document pays for the
// key as a condition does: filling a render with such lookups ends it early.
func TestRenderValues_ChargesAnIndexKey(t *testing.T) {
	m := map[string]any{}
	for i := 0; i < 12; i++ {
		m[fmt.Sprint("k", i)] = i
	}
	tpl := `{{$s := printf "%01048575s" ""}}{{$m := .inputs.m}}{{range 9223372036854775807}}{{if index $m $s}}{{end}}{{end}}`
	start := time.Now()
	_, err := dsl.RenderValues("with", map[string]any{"a": tpl}, map[string]any{"m": m}, nil)
	if !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderBudget", err)
	}
	if took := time.Since(start); took > 2*time.Second*time.Duration(raceSlowdown) {
		t.Errorf("took %v: the key is not charged", took)
	}
}

// A template that calls itself nests, and each level holds the process's stack:
// the calls are charged so the depth stays far from the stack limit.
func TestRenderValues_ARecursiveTemplateEndsEarly(t *testing.T) {
	tpl := `{{define "t"}}{{range 1}}{{range 1}}{{range 1}}{{range 1}}{{template "t" $}}{{end}}{{end}}{{end}}{{end}}{{end}}{{template "t" .}}`
	_, err := dsl.RenderValues("with", map[string]any{"a": tpl}, nil, nil)
	if !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderBudget", err)
	}
}

// Ordinary strings pay nothing for being templates: a list at the activity
// input bound renders.
func TestRenderValues_ManyTemplatedStringsPass(t *testing.T) {
	list := make([]any, 15000)
	for i := range list {
		list[i] = "{{.inputs.a}}"
	}
	if _, err := dsl.RenderValues("with", map[string]any{"l": list}, map[string]any{"a": "x"}, nil); err != nil {
		t.Fatal(err)
	}
}

// A body with many nested blocks around its call holds a lot of stack for each
// step, so the call pays for its depth. Without that charge this template
// needs more than 192 MiB of stack spans; with it, about 128 MiB.
// A large stack span freed while a GC is active stays counted in StackInuse
// until that GC ends, so the measurement disables automatic GC and clears
// cached stack spans first; otherwise a concurrent GC during the render adds
// the previous stack to the peak.
func TestRenderValues_ADeepRecursiveTemplateStaysShallow(t *testing.T) {
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.GC()
	const k = 3000
	tpl := `{{define "t"}}` + strings.Repeat("{{range 1}}", k) + `{{template "t" $}}` + strings.Repeat("{{end}}", k) + `{{end}}{{template "t" .}}`
	var peak atomic.Uint64
	done := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		var ms runtime.MemStats
		for {
			runtime.ReadMemStats(&ms)
			if ms.StackInuse > peak.Load() {
				peak.Store(ms.StackInuse)
			}
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	_, err := dsl.RenderValues("with", map[string]any{"a": tpl}, nil, nil)
	close(done)
	<-sampled
	if !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderBudget", err)
	}
	if got := peak.Load(); got > 192<<20 {
		t.Errorf("stack in use peaked at %d MiB, want at most 192", got>>20)
	}
}
