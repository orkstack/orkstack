package main

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// advancedDemoPath is relative on purpose: the file-form header prints the
// path it was given, and a relative one keeps the golden machine-independent.
const advancedDemoPath = "../../internal/dsl/testdata/orkflows/advanced_demo.ork.yaml"

const planFailsDocument = `apiVersion: orkstack/v1
kind: Orkflow
name: plan_fails
version: "1.0.0"
inputs:
  a:
    type: string
    default: "x"
  b:
    type: number
    default: 1
tasks:
  - id: first
    uses: shell
    with: {command: "echo"}
  - id: broken
    uses: shell
    needs: [first]
    condition: "{{ eq .inputs.a .inputs.b }}"
    with: {command: "echo"}
  - id: after
    uses: shell
    needs: [broken]
    with: {command: "echo"}
`

func writePlanFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func applyAdvancedDemo(t *testing.T, f *fixture) {
	t.Helper()
	f.run("orkflow", "create", advancedDemoPath).requireExit(t, exitOK)
}

func TestRunPlanGolden(t *testing.T) {
	f := newFixture(t)
	applyAdvancedDemo(t, f)

	human := f.run("run", "plan", "advanced_demo", "--input", "enable_secret_check=false").requireExit(t, exitOK)
	requireGolden(t, "run-plan.golden", human.stdout)

	machine := f.run("run", "plan", "advanced_demo", "--input", "enable_secret_check=false", "--json").requireExit(t, exitOK)
	requireGolden(t, "run-plan.json.golden", machine.stdout)
	for _, fragment := range []string{`"outcome": "RUNS"`, `"outcome": "SKIPPED"`} {
		if !strings.Contains(machine.stdout, fragment) {
			t.Errorf("--json output lacks %s", fragment)
		}
	}
}

func TestRunPlanFileGolden(t *testing.T) {
	f := newFixture(t)
	out := f.run("run", "plan", "--file", advancedDemoPath).requireExit(t, exitOK)
	requireGolden(t, "run-plan-file.golden", out.stdout)
	if !strings.Contains(out.stdout, "(from "+advancedDemoPath+", not stored)") {
		t.Errorf("file-form header does not say it is not stored:\n%s", out.stdout)
	}
	f.run("orkflow", "get", "advanced_demo").requireExit(t, exitError)
}

// TestRunPlanFile_AnUnappliedDocumentHasNoVersionInItsHeader: the header names
// the Orkflow with no dangling "@" for a document that was never applied.
func TestRunPlanFile_AnUnappliedDocumentHasNoVersionInItsHeader(t *testing.T) {
	f := newFixture(t)
	path := writePlanFile(t, "unpinned.ork.yaml",
		"apiVersion: orkstack/v1\nkind: Orkflow\nname: unpinned_plan\ntasks:\n  - id: one\n    uses: busybox:latest\n")
	out := f.run("run", "plan", "--file", path).requireExit(t, exitOK)
	if !strings.Contains(out.stdout, "PLAN  unpinned_plan  namespace ") || strings.Contains(out.stdout, "unpinned_plan@") {
		t.Errorf("plan header:\n%s", out.stdout)
	}
	// The plan itself is whole: only the version and its digest are absent.
	machine := f.run("--json", "run", "plan", "--file", path).requireExit(t, exitOK)
	var plan struct {
		OrkflowName      string `json:"orkflowName"`
		OrkflowVersion   string `json:"orkflowVersion"`
		DefinitionDigest string `json:"definitionDigest"`
		WaveCount        int    `json:"waveCount"`
		Tasks            []struct {
			TaskID string `json:"taskId"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal([]byte(machine.stdout), &plan); err != nil {
		t.Fatalf("decode --json: %v\n%s", err, machine.stdout)
	}
	if plan.OrkflowName != "unpinned_plan" || plan.OrkflowVersion != "" || plan.DefinitionDigest != "" ||
		len(plan.Tasks) != 1 || plan.WaveCount != 1 {
		t.Errorf("plan = %+v, want one task in one wave and no version or digest\n%s", plan, machine.stdout)
	}
}

func TestRunPlanFailsGolden(t *testing.T) {
	f := newFixture(t)
	path := writePlanFile(t, "plan_fails.ork.yaml", planFailsDocument)
	f.run("orkflow", "create", path).requireExit(t, exitOK)
	out := f.run("run", "plan", "plan_fails").requireExit(t, exitOK)
	requireGolden(t, "run-plan-fails.golden", out.stdout)
}

func TestRunPlan_AssertionsSetTheExitCode(t *testing.T) {
	f := newFixture(t)
	applyAdvancedDemo(t, f)

	failed := f.run("run", "plan", "advanced_demo", "--assert-runs", "guarded").requireExit(t, exitPlanAssertionFailed)
	requireGolden(t, "run-plan-assert-failed.golden", failed.stdout)
	wantLine := `assert-runs guarded: planned SKIPPED (condition "{{ .inputs.enable_secret_check }}" evaluated false)`
	if !strings.Contains(failed.stderr, wantLine+"\n") {
		t.Fatalf("stderr does not carry the assertion line %q:\n%s", wantLine, failed.stderr)
	}

	f.run("run", "plan", "advanced_demo", "--assert-skipped", "warmup").requireExit(t, exitPlanAssertionFailed)
	f.run("run", "plan", "advanced_demo", "--assert-runs", "warmup", "--assert-skipped", "guarded").requireExit(t, exitOK)
	unknown := f.run("run", "plan", "advanced_demo", "--assert-runs", "nope").requireExit(t, exitError)
	if !strings.Contains(unknown.stderr, `task "nope" is not in this orkflow`) {
		t.Fatalf("unknown assertion stderr:\n%s", unknown.stderr)
	}
	// Assertions apply under --json too, with nothing but JSON on stdout.
	jsonFailed := f.run("run", "plan", "advanced_demo", "--json", "--assert-runs", "guarded").requireExit(t, exitPlanAssertionFailed)
	if !strings.HasPrefix(jsonFailed.stdout, "{") || strings.Contains(jsonFailed.stdout, "assert-runs") {
		t.Fatalf("--json stdout carries more than the response:\n%s", jsonFailed.stdout)
	}
}

func TestRunPlan_OutputFlagsBuildAssumedOutputs(t *testing.T) {
	file := writePlanFile(t, "outputs.json", `{"flaky": {"exit_code": 1}, "warmup": {"ok": true}}`)
	got, err := buildAssumedOutputs([]string{`flaky={"exit_code": 0}`}, file)
	if err != nil {
		t.Fatalf("buildAssumedOutputs: %v", err)
	}
	if code := got["flaky"].GetData().GetFields()["exit_code"].GetNumberValue(); code != 0 {
		t.Errorf("flaky exit_code = %v, want the --output pair's 0", code)
	}
	if !got["warmup"].GetData().GetFields()["ok"].GetBoolValue() {
		t.Errorf("warmup from the file lost: %v", got["warmup"])
	}
	if len(got) != 2 {
		t.Errorf("assumed outputs = %v, want two", got)
	}

	if _, err := buildAssumedOutputs([]string{`flaky=[1]`}, ""); err == nil ||
		err.Error() != `invalid --output "flaky=[1]": value must be a JSON object` {
		t.Errorf("non-object pair = %v", err)
	}
	if _, err := buildAssumedOutputs([]string{`flaky`}, ""); err == nil {
		t.Error("a pair without = was accepted")
	}
	malformed := writePlanFile(t, "bad.json", `{"flaky": `)
	if _, err := buildAssumedOutputs(nil, malformed); err == nil || !strings.Contains(err.Error(), malformed) {
		t.Errorf("malformed file = %v, want an error naming %s", err, malformed)
	}
	nonObject := writePlanFile(t, "list.json", `{"flaky": 3}`)
	if _, err := buildAssumedOutputs(nil, nonObject); err == nil || !strings.Contains(err.Error(), `"flaky"`) {
		t.Errorf("non-object file value = %v", err)
	}
	if none, err := buildAssumedOutputs(nil, ""); err != nil || none != nil {
		t.Errorf("no flags = %v, %v, want nil, nil", none, err)
	}
}

func TestRunPlan_FileAndNameAreExclusive(t *testing.T) {
	f := newFixture(t)
	both := f.run("run", "plan", "advanced_demo", "--file", advancedDemoPath).requireExit(t, exitError)
	neither := f.run("run", "plan").requireExit(t, exitError)
	withVersion := f.run("run", "plan", "--file", advancedDemoPath, "--version", "1").requireExit(t, exitError)
	if !strings.Contains(both.stderr, "exactly one of <orkflow> and --file") ||
		!strings.Contains(neither.stderr, "exactly one of <orkflow> and --file") {
		t.Errorf("exclusivity stderr: %q / %q", both.stderr, neither.stderr)
	}
	if !strings.Contains(withVersion.stderr, "orkflow_version cannot be set with yaml") {
		t.Errorf("--version with --file stderr: %q", withVersion.stderr)
	}
	if got := f.requests(); len(got) != 0 {
		t.Fatalf("requests crossed the wire before the refusal: %v", got)
	}
}

func TestRunPlan_NeverSubmits(t *testing.T) {
	f := newFixture(t)
	applyAdvancedDemo(t, f)
	outputs := writePlanFile(t, "outputs.json", `{"flaky": {"exit_code": 0}}`)
	f.run("run", "plan", "advanced_demo", "--version", "1.0.1",
		"--input", "enable_secret_check=true", "--input-json", `{"log_lines": 3}`,
		"--output", `warmup={"ok": true}`, "--outputs-file", outputs,
		"--assert-runs", "summarize", "--assert-skipped", "guarded").requireExit(t, exitPlanAssertionFailed)
	f.run("run", "plan", "--file", advancedDemoPath, "--json").requireExit(t, exitOK)

	if started := f.starter.startedRuns(); len(started) != 0 {
		t.Fatalf("a plan started runs: %v", started)
	}
	t.Logf("C7 stubStarter.started after every plan flag: %v", f.starter.startedRuns())
	list := f.run("run", "list", "--json").requireExit(t, exitOK)
	if strings.Contains(list.stdout, `"id"`) {
		t.Fatalf("run list shows a run after plans:\n%s", list.stdout)
	}
	for _, path := range f.requests() {
		if strings.Contains(path, "SubmitRun") {
			t.Fatalf("a plan reached SubmitRun: %v", f.requests())
		}
	}
}

// planRows puts wave-0 rows last and otherwise keeps wave, then declaration, order.
func TestRunPlan_RowsOrderWaveThenDeclarationWithWaveZeroLast(t *testing.T) {
	plan := &orkstackv1.PlanRunResponse{Tasks: []*orkstackv1.PlanTask{
		{TaskId: "late", Wave: 2},
		{TaskId: "failed", Wave: 0, Outcome: orkstackv1.PlanOutcome_PLAN_OUTCOME_FAILS},
		{TaskId: "early", Wave: 1},
		{TaskId: "also-late", Wave: 2},
		{TaskId: "gone", Wave: 0, Outcome: orkstackv1.PlanOutcome_PLAN_OUTCOME_UNREACHED},
	}}
	var got []string
	for _, row := range planRows(plan) {
		got = append(got, row.GetTaskId())
	}
	want := []string{"early", "late", "also-late", "failed", "gone"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("planRows = %v, want %v", got, want)
	}
}

// TestPlanFollowsLines: a plan names what each task follows, for a run whose
// tree holds a task identity, and nothing for a task that follows none.
func TestPlanFollowsLines(t *testing.T) {
	plan := &orkstackv1.PlanRunResponse{Tasks: []*orkstackv1.PlanTask{
		{TaskId: "approve"}, {TaskId: "deploy", Follows: []string{"approve"}}, {TaskId: "report", Follows: []string{"deploy", "approve"}},
	}}
	got := planFollowsLines(plan)
	want := []string{"  deploy follows approve", "  report follows deploy, approve"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("planFollowsLines = %q; want %q", got, want)
	}
	if lines := planFollowsLines(&orkstackv1.PlanRunResponse{Tasks: []*orkstackv1.PlanTask{{TaskId: "a"}}}); len(lines) != 0 {
		t.Fatalf("a plan with no follows printed %q", lines)
	}
}

// TestRunPlanFile_PrintsTheDocumentsWarnings: the plan response carries no
// warnings, so a plan of a file prints the ones validate gives it on stderr
// (here a cached task that can never hit); the plan itself is unchanged.
func TestRunPlanFile_PrintsTheDocumentsWarnings(t *testing.T) {
	f := newFixture(t)
	path := writePlanFile(t, "warns.ork.yaml", `apiVersion: orkstack/v1
kind: Orkflow
name: warns_plan
tasks:
  - id: t
    uses: busybox:latest
    cache:
      enabled: true
    with:
      v: '{{ .run.id }}'
`)
	out := f.run("run", "plan", "--file", path).requireExit(t, exitOK)
	if !strings.Contains(out.stderr, "warning") || !strings.Contains(out.stderr, "never hit") {
		t.Errorf("stderr lacks the document's warning:\n%s", out.stderr)
	}
	if strings.Contains(out.stdout, "never hit") {
		t.Errorf("a warning reached stdout:\n%s", out.stdout)
	}
}
