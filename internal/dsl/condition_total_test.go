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

// An Orkflow's conditions are held to a total, not only one by one: 4,000
// tasks that alias one 64 KiB condition are a small document that declares
// hundreds of MiB of template text, each of which every run would parse.
func TestCompile_TotalConditionTextIsBounded(t *testing.T) {
	cond := "{{ if true }}" + strings.Repeat(" ", 60<<10) + "{{ end }}"
	var b strings.Builder
	b.WriteString("apiVersion: orkstack/v1\nkind: Orkflow\nname: aliased\nversion: \"1\"\ntasks:\n")
	b.WriteString("  - id: t0\n    uses: shell\n    condition: &c |-\n      " + cond + "\n")
	for i := 1; i < 4000; i++ {
		fmt.Fprintf(&b, "  - id: t%d\n    uses: shell\n    condition: *c\n", i)
	}
	start := time.Now()
	_, err := dsl.Compile([]byte(b.String()))
	if err == nil || !strings.Contains(err.Error(), "conditions") || !strings.Contains(err.Error(), "KiB") {
		t.Fatalf("err = %v, want a refusal naming the total of the conditions", err)
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("took %v: the total is not checked before the conditions are parsed", took)
	}
}

func TestCompile_ConditionsUpToTheTotalPass(t *testing.T) {
	var b strings.Builder
	b.WriteString("apiVersion: orkstack/v1\nkind: Orkflow\nname: many\nversion: \"1\"\ntasks:\n")
	for i := 0; i < 200; i++ {
		fmt.Fprintf(&b, "  - id: t%d\n    uses: shell\n    condition: \"{{ eq 1 1 }}\"\n", i)
	}
	if _, err := dsl.Compile([]byte(b.String())); err != nil {
		t.Fatal(err)
	}
}

// The conditions of one run share a budget: each is within its own limits and
// the run's conditions together are within the pool's, so a wide stage of
// expensive conditions is bounded as one stretch of work.
func TestConditionPool_BoundsTheConditionsOfARunTogether(t *testing.T) {
	pool := dsl.NewConditionPool()
	run := func() error {
		b := pool.Budget()
		tmpl := template.Must(template.New("c").Parse(strings.Repeat("{{ eq 1 1 }}", 400)))
		_, err := dsl.ExecuteBudgeted(b, tmpl, map[string]any{}, dsl.MaxConditionOutputBytes)
		pool.Spend(b)
		return err
	}
	var failed int
	for i := 0; i < 2000; i++ {
		if err := run(); err != nil {
			if !errors.Is(err, dsl.ErrRenderBudget) {
				t.Fatalf("condition %d: %v", i, err)
			}
			failed = i
			break
		}
	}
	if failed == 0 {
		t.Fatal("2000 conditions of 400 comparisons each never exhausted the pool")
	}
	if failed < 10 {
		t.Errorf("the pool ran dry after %d conditions, want room for an ordinary run", failed)
	}
	if err := run(); !errors.Is(err, dsl.ErrRenderBudget) {
		t.Errorf("after the pool ran dry err = %v, want ErrRenderBudget", err)
	}
	if fresh := dsl.NewConditionPool(); fresh.Budget() == nil {
		t.Error("a fresh pool gave no budget")
	}
}
