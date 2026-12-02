package dsl_test

import (
	"reflect"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
)

// runRootsDoc is an Orkflow with one plain task "t" whose with: is with, an
// optional condition, and, when composed is set, a composed task "c" whose
// with: is composed and an outputs: entry out.
func runRootsDoc(with, condition, composed, out string) []byte {
	doc := `apiVersion: orkstack/v1
kind: Orkflow
name: roots
version: "0.1.0"
`
	if out != "" {
		doc += "outputs:\n  o: '" + out + "'\n"
	}
	doc += `tasks:
  - id: t
    uses: shell
    network: none
`
	if condition != "" {
		doc += "    condition: '" + condition + "'\n"
	}
	if with != "" {
		doc += "    with:\n      v: '" + with + "'\n"
	}
	if composed != "" {
		doc += `  - id: c
    uses: orkflow:child@1
    needs: [t]
    with:
      v: '` + composed + "'\n"
	}
	return []byte(doc)
}

// TestCheckTemplate_RunAndTaskRoots: .run and .task are template roots with a
// closed key set. An Orker-rendered with: reads every key of both; a composed
// task's with: and outputs: read .run but not .task; a key outside the set is
// refused at validate, naming the path.
func TestCheckTemplate_RunAndTaskRoots(t *testing.T) {
	cases := []struct {
		name                       string
		with, cond, composed, outs string
		wantErr                    string
	}{
		{name: "created at", with: `{{ .run.createdAt }}`},
		{name: "data interval start date", with: `{{ .run.origin.schedule.dataInterval.startDate }}`},
		{name: "with on the interval", with: `{{ with .run.origin.schedule.dataInterval }}{{ .start }}{{ end }}`},
		{name: "root origin principal", with: `{{ .run.root.origin.principal }}`},
		{name: "parent task", with: `{{ .run.parent.taskId }}`},
		{name: "deadline", with: `{{ .run.deadline }}`},
		{name: "own attempt", with: `{{ .task.ownAttempt }}`},
		{name: "index spelling", with: `{{ index .run "origin" "kind" }}`},
		{name: "root variable", with: `{{ $.task.maxAttempts }}`},
		{name: "root container index", with: `{{ index . "run" "createdAt" }}`},
		{name: "unknown run key", with: `{{ .run.createdat }}`, wantErr: `.run.createdat is not a key of .run`},
		{name: "unknown nested key", with: `{{ .run.origin.schedule.interval }}`,
			wantErr: `.run.origin.schedule.interval is not a key of .run.origin.schedule`},
		{name: "below a value", with: `{{ .run.createdAt.year }}`, wantErr: `.run.createdAt is a value`},
		{name: "unknown task key", with: `{{ .task.deadline }}`, wantErr: `.task.deadline is not a key of .task`},
		{name: "unknown index key", with: `{{ index .run "origin" "who" }}`, wantErr: `.run.origin.who is not a key of .run.origin`},
		{name: "composed reads run", composed: `{{ .run.origin.kind }}`},
		{name: "outputs read run", outs: `{{ .run.root.runId }}`},
		{name: "composed refuses task", composed: `{{ .task.attempt }}`, wantErr: `.task is not available here`},
		{name: "outputs refuse task", outs: `{{ .task.id }}`, wantErr: `.task is not available here`},
		{name: "condition reads kind", cond: `{{ eq .run.origin.kind "SCHEDULE" }}`},
		{name: "condition refuses task", cond: `{{ .task.attempt }}`, wantErr: `.task is not available in a condition`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := dsl.Compile(runRootsDoc(tc.with, tc.cond, tc.composed, tc.outs))
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.wantErr != "" && err == nil:
				t.Fatalf("accepted; want an error containing %q", tc.wantErr)
			case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
				t.Fatalf("error %q does not contain %q", err, tc.wantErr)
			}
		})
	}
}

// TestCheckTemplate_ConditionRefusesCallerText: a condition reads only the
// run's origin kind, its schedule fire and its two times. Caller-asserted
// text, ids and lineage are refused, so whoever starts a run can never steer
// which of its tasks run.
func TestCheckTemplate_ConditionRefusesCallerText(t *testing.T) {
	allowed := []string{
		`{{ eq .run.origin.kind "TRIGGER" }}`,
		`{{ .run.origin.schedule.kind }}`,
		`{{ with .run.origin.schedule }}{{ .dataInterval.startDate }}{{ end }}`,
		`{{ .run.createdAt }}`,
		`{{ .run.startedAt }}`,
	}
	for _, cond := range allowed {
		if _, err := dsl.Compile(runRootsDoc("", cond, "", "")); err != nil {
			t.Errorf("condition %s refused: %v", cond, err)
		}
	}
	refused := []string{
		`{{ .run.origin.reference }}`,
		`{{ .run.origin.description }}`,
		`{{ .run.origin.principal }}`,
		`{{ .run.origin.id }}`,
		`{{ .run.id }}`,
		`{{ .run.root.origin.kind }}`,
		`{{ .run.parent.taskId }}`,
		`{{ .run.deadline }}`,
		`{{ index .run "origin" "reference" }}`,
	}
	for _, cond := range refused {
		_, err := dsl.Compile(runRootsDoc("", cond, "", ""))
		if err == nil {
			t.Errorf("condition %s accepted; a condition must not read it", cond)
			continue
		}
		if !strings.Contains(err.Error(), "a condition reads only") {
			t.Errorf("condition %s: error %q does not say what a condition reads", cond, err)
		}
	}
}

// TestRunRootsUsed says where a definition's templates read the run context:
// in a with: the Orker renders, or in a template the engine renders
// (a condition, a composed task's with:, outputs:).
func TestRunRootsUsed(t *testing.T) {
	cases := []struct {
		name                       string
		with, cond, composed, outs string
		want                       dsl.RunRootUse
	}{
		{name: "none", with: `plain`},
		{name: "orker with", with: `{{ .task.attempt }}`, want: dsl.RunRootUse{Orker: true}},
		{name: "condition", cond: `{{ .run.createdAt }}`, want: dsl.RunRootUse{Engine: true}},
		{name: "composed", composed: `{{ .run.origin.kind }}`, want: dsl.RunRootUse{Engine: true}},
		{name: "outputs", outs: `{{ .run.id }}`, want: dsl.RunRootUse{Engine: true}},
		{name: "both", with: `{{ .run.id }}`, outs: `{{ .run.id }}`, want: dsl.RunRootUse{Orker: true, Engine: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wf, err := dsl.Compile(runRootsDoc(tc.with, tc.cond, tc.composed, tc.outs))
			if err != nil {
				t.Fatal(err)
			}
			if got := dsl.RunRootsUsed(wf); got != tc.want {
				t.Fatalf("RunRootsUsed = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestReadsRunRoot_EveryShape: the definition's outputs: are a map of
// strings, a with: a decoded map; both are read.
func TestReadsRunRoot_EveryShape(t *testing.T) {
	for _, v := range []any{
		"{{ .run.id }}",
		map[string]any{"a": []any{"{{ .task.attempt }}"}},
		map[string]string{"o": "{{ .run.origin.kind }}"},
	} {
		if !dsl.ReadsRunRoot(v) {
			t.Errorf("ReadsRunRoot(%#v) = false", v)
		}
	}
	if dsl.ReadsRunRoot(map[string]string{"o": "{{ .inputs.x }}"}) {
		t.Error("a template that reads no run context reads it")
	}
}

// TestRunTemplateView_HoldsEveryKey: the view holds the closed key set, nil
// where a key does not apply, so {{ with … }} works under missingkey=error;
// a key the source has outside the set is dropped.
func TestRunTemplateView_HoldsEveryKey(t *testing.T) {
	run := map[string]any{
		"id": "ork-1", "createdAt": "2026-11-11T05:00:00Z", "context": "available", "unknown": "x",
		"origin": map[string]any{"kind": "TRIGGER", "reference": "ref"},
	}
	view := dsl.RunTemplateView(run)
	if view["id"] != "ork-1" || view["createdAt"] != "2026-11-11T05:00:00Z" {
		t.Fatalf("view lost values: %v", view)
	}
	for _, dropped := range []string{"context", "unknown"} {
		if _, ok := view[dropped]; ok {
			t.Errorf("view holds %q, which is no key of .run", dropped)
		}
	}
	if v, ok := view["deadline"]; !ok || v != nil {
		t.Errorf("deadline = %v, %v; want present and nil", v, ok)
	}
	origin := view["origin"].(map[string]any)
	if v, ok := origin["schedule"]; !ok || v != nil {
		t.Errorf("origin.schedule = %v, %v; want present and nil", v, ok)
	}
	if v, ok := view["parent"]; !ok || v != nil {
		t.Errorf("parent = %v, %v; want present and nil", v, ok)
	}

	cond := dsl.ConditionRunView(run)
	want := map[string]any{
		"createdAt": "2026-11-11T05:00:00Z", "startedAt": nil,
		"origin": map[string]any{"kind": "TRIGGER", "schedule": nil},
	}
	if !reflect.DeepEqual(cond, want) {
		t.Fatalf("ConditionRunView = %v, want %v (no caller text)", cond, want)
	}

	task := dsl.TaskTemplateView(map[string]any{"id": "t", "attempt": 2, "pool": "main", "pin": map[string]any{}})
	if task["attempt"] != 2 || task["ownAttempt"] != nil {
		t.Fatalf("TaskTemplateView = %v", task)
	}
	if _, ok := task["pin"]; ok {
		t.Error("task view holds pin, which is no key of .task")
	}
}

// TestContextWarnings_CachedTaskNeverHits: a cached task whose with: reads a
// value of one run or one attempt can never hit; one that reads only the
// data interval is not warned.
func TestContextWarnings_CachedTaskNeverHits(t *testing.T) {
	for _, tc := range []struct {
		with string
		warn bool
	}{
		{`{{ .run.createdAt }}`, true},
		{`{{ .run.deadline }}`, true},
		{`{{ .run.origin.schedule.firedAt }}`, true},
		{`{{ .run.origin.reference }}`, true},
		{`{{ .task.attempt }}`, true},
		{`{{ .run.id }}`, true},
		{`{{ .run }}`, true},
		{`{{ .run.origin.schedule.dataInterval.startDate }}`, false},
		{`{{ .run.orkflow.version }}`, false},
		{`{{ .task.maxAttempts }}`, false},
		{`{{ .task }}`, true},
	} {
		issues := dsl.ContextWarnings(cachedDoc(t, tc.with, false))
		got := hasMessage(issues, "never hit")
		if got != tc.warn {
			t.Errorf("with %s: never-hits warning = %v, want %v (%v)", tc.with, got, tc.warn, issues)
		}
		for _, i := range issues {
			if i.GetSeverity() != orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING {
				t.Errorf("issue %v is not a warning", i)
			}
		}
	}
	// The same read in a task that is not cached is no concern of caching.
	if issues := dsl.ContextWarnings(compile(t, string(runRootsDoc(`{{ .run.createdAt }}`, "", "", "")))); hasMessage(issues, "never hit") {
		t.Errorf("an uncached task was warned: %v", issues)
	}
}

// TestContextWarnings_CachedTaskInScheduledOrkflow: in an Orkflow that reads
// its schedule fire, a cached task that does not template the data interval
// reuses another interval's result on a hit.
func TestContextWarnings_CachedTaskInScheduledOrkflow(t *testing.T) {
	if issues := dsl.ContextWarnings(cachedDoc(t, `{{ .inputs.x }}`, true)); !hasMessage(issues, "another interval") {
		t.Errorf("a cached task not templating the interval was not warned: %v", issues)
	}
	if issues := dsl.ContextWarnings(cachedDoc(t, `{{ .run.origin.schedule.dataInterval.start }}`, true)); hasMessage(issues, "another interval") {
		t.Errorf("a cached task templating the interval was warned: %v", issues)
	}
	if issues := dsl.ContextWarnings(cachedDoc(t, `{{ .inputs.x }}`, false)); hasMessage(issues, "another interval") {
		t.Errorf("an Orkflow that never reads its schedule fire was warned: %v", issues)
	}
}

// TestContextWarnings_CallerTextWithoutSh: a reference or principal a caller
// chose, interpolated without sh, is warned (AGENTS.md §6).
func TestContextWarnings_CallerTextWithoutSh(t *testing.T) {
	for _, tc := range []struct {
		with string
		warn bool
	}{
		{`echo {{ .run.origin.reference }}`, true},
		{`echo {{ .run.root.origin.principal }}`, true},
		{`echo {{ index .run "origin" "description" }}`, true},
		{`echo {{ .run.origin.reference | sh }}`, false},
		{`echo {{ sh .run.origin.principal }}`, false},
		{`echo {{ .run.origin.kind }}`, false},
	} {
		issues := dsl.ContextWarnings(compile(t, string(runRootsDoc(tc.with, "", "", ""))))
		if got := hasMessage(issues, "without sh"); got != tc.warn {
			t.Errorf("with %s: sh warning = %v, want %v (%v)", tc.with, got, tc.warn, issues)
		}
	}
}

func cachedDoc(t *testing.T, with string, readsSchedule bool) *orkstackv1.Orkflow {
	t.Helper()
	doc := `apiVersion: orkstack/v1
kind: Orkflow
name: cached
version: "0.1.0"
inputs:
  x:
    type: string
    default: a
tasks:
  - id: t
    uses: shell
    network: none
    cache:
      enabled: true
    with:
      v: '` + with + "'\n"
	if readsSchedule {
		doc += `  - id: s
    uses: shell
    network: none
    with:
      v: '{{ .run.origin.schedule.kind }}'
`
	}
	return compile(t, doc)
}

func hasMessage(issues []*orkstackv1.ValidationIssue, sub string) bool {
	for _, i := range issues {
		if strings.Contains(i.GetMessage(), sub) {
			return true
		}
	}
	return false
}
