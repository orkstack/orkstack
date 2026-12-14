package engine

import (
	"fmt"
	"strings"
	"text/template"

	"github.com/orkstack/orkstack/internal/dsl"
)

// falsyValues are the rendered condition results treated as "do not run".
var falsyValues = map[string]struct{}{
	"":            {},
	"false":       {},
	"0":           {},
	"no":          {},
	"off":         {},
	"null":        {},
	"<no value>":  {},
	"[]":          {},
	"map[]":       {},
	"<nil>":       {},
	"unspecified": {},
}

// evaluateCondition renders a task `condition` against the deterministic part
// of the template context (run inputs, already-completed upstream results and,
// for a condition that reads it, run — dsl.ConditionRunView, which holds only
// what a condition may read of .run) and reports whether the task should run.
//
// The engine deliberately renders nothing else: task `with` values and the
// `artifact`/`env` helpers are the Orker's job (see internal/task package doc),
// and resolving them here would require filesystem/network access inside
// deterministic workflow code. A condition that uses those helpers is
// therefore rejected rather than silently treated as empty.
//
// The condition must be within dsl.MaxTemplateBytes, call only the functions
// of dsl.CheckConditionText, print at most dsl.MaxConditionOutputBytes and stay
// within dsl.NewConditionBudget's steps and text work. A stored definition that
// predates the limits meets them here.
func evaluateCondition(expression string, inputs map[string]any, upstream map[string]map[string]any, run map[string]any) (bool, error) {
	return evaluateConditionIn(nil, expression, inputs, upstream, run)
}

// evaluateConditionIn is evaluateCondition drawing on the pool the run's
// conditions share (nil: this condition's own limits alone). A condition that
// meets the pool dry fails, explicitly, naming it.
func evaluateConditionIn(pool *dsl.ConditionPool, expression string, inputs map[string]any, upstream map[string]map[string]any, run map[string]any) (bool, error) {
	if strings.TrimSpace(expression) == "" {
		return true, nil
	}
	// shown is the condition as an error quotes it, built only when one does.
	// It is shortened: a stored definition may hold one far past
	// the limit.
	shown := func() string {
		if len(expression) > 256 {
			return fmt.Sprintf("%q", strings.ToValidUTF8(expression[:256], "")+"...")
		}
		return fmt.Sprintf("%q", expression)
	}
	// Before anything parses it.
	check := dsl.CheckConditionText
	if pool != nil {
		check = func(text string) error { _, err := pool.Check(text); return err }
	}
	if err := check(expression); err != nil {
		if pool != nil && dsl.IsBudgetError(err) {
			return false, fmt.Errorf("evaluate condition %s: the conditions evaluated together have used the work they share (%d steps, %d MiB of text work): shorten the conditions or move the logic into a task: %w",
				shown(), dsl.MaxRunConditionSteps, dsl.MaxRunConditionWorkBytes>>20, err)
		}
		return false, fmt.Errorf("condition %s: %w", shown(), err)
	}
	if pool != nil {
		if err := pool.ChargeParse(expression, 1); err != nil {
			return false, fmt.Errorf("evaluate condition %s: the conditions evaluated together have used the work they share (%d steps, %d MiB of text work): shorten the conditions or move the logic into a task: %w",
				shown(), dsl.MaxRunConditionSteps, dsl.MaxRunConditionWorkBytes>>20, err)
		}
	}

	funcs := template.FuncMap{
		"artifact": func(string) (string, error) {
			return "", fmt.Errorf("the artifact helper is not available in a condition: it resolves on the Orker")
		},
		"env": func(string) (string, error) {
			return "", fmt.Errorf("the env helper is not available in a condition: it resolves on the Orker")
		},
	}

	tmpl, err := template.New("condition").Option("missingkey=zero").Funcs(funcs).Parse(expression)
	if err != nil {
		return false, fmt.Errorf("parse condition %s: %w", shown(), err)
	}

	// A condition sees each completed ancestor's decoded values.json as
	// .tasks.<id>.output. It does NOT see .artifacts: an artifact is a
	// reference to bytes in the store, and a condition that branched on one
	// would be asking a question only the Orker can answer.
	tasks := make(map[string]any, len(upstream))
	for id, values := range upstream {
		tasks[id] = map[string]any{"output": values}
	}

	data := map[string]any{
		"inputs": inputs,
		"tasks":  tasks,
	}
	if run != nil {
		data["run"] = run
	}
	budget := dsl.NewConditionBudget()
	if pool != nil {
		budget = pool.Budget()
	}
	text, err := dsl.ExecuteBudgeted(budget, tmpl, data, dsl.MaxConditionOutputBytes)
	if pool != nil {
		pool.Spend(budget)
	}
	if err != nil && pool != nil && pool.Dry() && dsl.IsBudgetError(err) {
		return false, fmt.Errorf("evaluate condition %s: the conditions evaluated together have used the work they share (%d steps, %d MiB of text work): shorten the conditions or move the logic into a task: %w",
			shown(), dsl.MaxRunConditionSteps, dsl.MaxRunConditionWorkBytes>>20, err)
	}
	if err != nil {
		return false, fmt.Errorf("evaluate condition %s: %w", shown(), err)
	}

	value := strings.ToLower(strings.TrimSpace(text))
	_, falsy := falsyValues[value]
	return !falsy, nil
}

// skipReasonUpstream is the reason recorded when a direct need was skipped.
// classify and Simulate both spell it through this function, so a plan's
// skip_reason and the interpreter's "task skipped: " event cannot drift.
func skipReasonUpstream(need string) string {
	return fmt.Sprintf("upstream task %q was skipped", need)
}

// skipReasonCondition is the reason recorded when a condition rendered falsy.
func skipReasonCondition(expression string) string {
	return fmt.Sprintf("condition %q evaluated false", expression)
}
