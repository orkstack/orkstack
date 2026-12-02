package dsl_test

import (
	"bytes"
	"encoding/json/v2"
	"strings"
	"testing"
	"text/template"

	"github.com/orkstack/orkstack/internal/dsl"
)

// fuzzSecret is text a caller chose; no condition may ever print it.
const fuzzSecret = "CALLER-CHOSE-THIS"

// fuzzRun is a run whose every key holds a value, the caller's text among
// them.
func fuzzRun() map[string]any {
	origin := map[string]any{"kind": "TRIGGER", "id": fuzzSecret, "reference": fuzzSecret, "description": fuzzSecret,
		"principal": fuzzSecret, "principalVerified": true,
		"schedule": map[string]any{"kind": "SCHEDULED", "dataInterval": map[string]any{"startDate": "2026-11-10"}}}
	return map[string]any{"id": fuzzSecret, "namespace": "default", "createdAt": "2026-11-11T05:00:00Z",
		"startedAt": "2026-11-11T05:00:01Z", "deadline": "2026-11-11T06:00:00Z", "origin": origin,
		"orkflow": map[string]any{"name": "n", "version": "1", "definitionDigest": "d"},
		"parent":  map[string]any{"runId": fuzzSecret, "taskId": fuzzSecret},
		"root":    map[string]any{"runId": fuzzSecret, "origin": origin}}
}

// FuzzRunRoots states what the run context's template rules claim of a
// template an author writes (a parser of input OrkStack does not control):
// reading .run and .task never panics, the condition's view holds none of a
// caller's text, and a condition the validator accepts never prints any of
// it, whatever its spelling.
func FuzzRunRoots(f *testing.F) {
	for _, seed := range []string{
		`{{ eq .run.origin.kind "SCHEDULE" }}`,
		`{{ .run.origin.reference }}`,
		`{{ with .run.origin }}{{ .reference }}{{ end }}`,
		`{{ index .run "origin" "principal" }}`,
		`{{ index . "run" "id" }}`,
		`{{ $.run.root.origin.reference }}`,
		`{{ range $k, $v := .run }}{{ $v }}{{ end }}`,
		`{{ with .run.origin.schedule.dataInterval }}{{ .startDate }}{{ end }}`,
		`{{ .task.attempt }}`,
		`{{ .run.origin.reference | sh }}`,
		`{{ $x := .run }}{{ $x.id }}`,
		`{{ printf "%v" .run }}`,
	} {
		f.Add(seed)
	}
	view := dsl.ConditionRunView(fuzzRun())
	raw, err := json.Marshal(view)
	if err != nil {
		f.Fatal(err)
	}
	if bytes.Contains(raw, []byte(fuzzSecret)) {
		f.Fatalf("the condition's view holds a caller's text: %s", raw)
	}
	f.Fuzz(func(t *testing.T, text string) {
		_ = dsl.ReadsRunRoot(text)
		_ = dsl.ReadsRunRoot(map[string]any{"v": text, "l": []any{text}})
		doc := "apiVersion: orkstack/v1\nkind: Orkflow\nname: f\nversion: \"1\"\ntasks:\n  - id: t\n    uses: shell\n" +
			"    condition: |-\n      " + strings.ReplaceAll(text, "\n", "\n      ") + "\n"
		wf, err := dsl.Compile([]byte(doc))
		if err != nil || wf.GetTasks()[0].GetCondition() != text {
			return
		}
		_ = dsl.ContextWarnings(wf)
		_ = dsl.RunRootsUsed(wf)
		tmpl, err := dsl.Parse("condition", text)
		if err != nil {
			t.Fatalf("an accepted condition does not parse: %v", err)
		}
		var out bytes.Buffer
		_ = template.Must(tmpl.Clone()).Option("missingkey=zero").Execute(&out,
			map[string]any{"inputs": map[string]any{}, "tasks": map[string]any{}, "run": view})
		if strings.Contains(out.String(), fuzzSecret) {
			t.Fatalf("condition %q printed a caller's text: %q", text, out.String())
		}
	})
}
