package dist_test

import (
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

var (
	smokeExampleCase = regexp.MustCompile(`(?m)^\t\t([a-z][a-z0-9_]*)\)`)
	smokeExampleTask = regexp.MustCompile(`([a-z][a-z0-9_]*)=(?:\$S|[A-Z]+(?:/[A-Z][A-Z0-9_]*)?)`)
	exampleTaskID    = regexp.MustCompile(`(?m)^  - id: ([a-z][a-z0-9_]*)\s*$`)
)

// TestQuickstartSmoke_StatesEveryExamplesResult: the example run of
// scripts/quickstart-smoke.sh states a result for every shipped example, for
// no other, and names only tasks that example has. No proof runs that part of
// the script (it reaches the network), so without this a new example is found
// missing only by the nightly.
func TestQuickstartSmoke_StatesEveryExamplesResult(t *testing.T) {
	smoke := string(readRepoFile(t, "scripts/quickstart-smoke.sh"))
	_, rest, found := strings.Cut(smoke, "\t\tcase \"$name\" in\n")
	body, _, closed := strings.Cut(rest, "\n\t\tesac\n")
	if !found || !closed {
		t.Fatal("scripts/quickstart-smoke.sh: no example case block")
	}
	stated := map[string]string{} // example -> the text of its case
	starts := smokeExampleCase.FindAllStringSubmatchIndex(body, -1)
	if len(starts) == 0 {
		t.Fatal("scripts/quickstart-smoke.sh: no example case matches the snake_case name rule")
	}
	for i, m := range starts {
		end := len(body)
		if i+1 < len(starts) {
			end = starts[i+1][0]
		}
		// The last case's text runs on into the refusal of an unknown name.
		text, _, _ := strings.Cut(body[m[1]:end], "\n\t\t*)")
		stated[body[m[2]:m[3]]] = text
	}

	files, err := filepath.Glob(filepath.Join(repoRoot(t), "examples", "*.ork.yaml"))
	must.OK(t, err)
	if len(files) == 0 {
		t.Fatal("no examples found")
	}
	var shipped []string
	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".ork.yaml")
		shipped = append(shipped, name)
		text, ok := stated[name]
		if !ok {
			t.Errorf("scripts/quickstart-smoke.sh states no result for examples/%s.ork.yaml", name)
			continue
		}
		var ids []string
		for _, m := range exampleTaskID.FindAllStringSubmatch(string(readRepoFile(t, "examples/"+name+".ork.yaml")), -1) {
			ids = append(ids, m[1])
		}
		if len(ids) == 0 {
			t.Errorf("examples/%s.ork.yaml: no task id matches the snake_case name rule", name)
		}
		tasks := smokeExampleTask.FindAllStringSubmatch(text, -1)
		// A block with an artifact input runs only through its composer: its
		// case states the refusal of a submit, and no task.
		if len(tasks) == 0 && strings.Contains(text, "ARTIFACT_INPUT_UNSUPPORTED") {
			continue
		}
		if len(tasks) == 0 {
			t.Errorf("scripts/quickstart-smoke.sh states no task of %s", name)
		}
		for _, m := range tasks {
			if !slices.Contains(ids, m[1]) {
				t.Errorf("scripts/quickstart-smoke.sh states a result for task %q, which examples/%s.ork.yaml does not have (%v)", m[1], name, ids)
			}
		}
	}
	for name := range stated {
		if !slices.Contains(shipped, name) {
			t.Errorf("scripts/quickstart-smoke.sh states a result for %q, which is no example", name)
		}
	}
}

// TestQuickstartSmoke_OomKilledAssertsItsReason: the OOM example's documented
// result is CONTAINER_OOM_KILLED, not merely a failed task, so its smoke case
// checks the error code too and check_example knows that syntax.
func TestQuickstartSmoke_OomKilledAssertsItsReason(t *testing.T) {
	smoke := string(readRepoFile(t, "scripts/quickstart-smoke.sh"))
	if !strings.Contains(smoke, `oom_killed) check_example "$name" FAILED "allocate=FAILED/CONTAINER_OOM_KILLED" ;;`) {
		t.Error("the oom_killed case does not require allocate's error code to be CONTAINER_OOM_KILLED")
	}
	_, check, found := strings.Cut(smoke, "\tcheck_example() {\n")
	check, _, closed := strings.Cut(check, "\n\t}\n")
	if !found || !closed {
		t.Fatal("scripts/quickstart-smoke.sh: no check_example")
	}
	for _, want := range []string{
		`want_status, _, want_code = expected.partition("/")`,
		`got_code = (got.get("error") or {}).get("code", "")`,
		`if got_code != want_code:`,
	} {
		if !strings.Contains(check, want) {
			t.Errorf("check_example does not check a task's error code (%q missing):\n%s", want, check)
		}
	}
}

// TestQuickstartSmoke_RunsTheEncryptedExampleEncrypted: the quickstart has
// payload encryption in force with one key on Moto (compose.yaml), so the
// smoke runs examples/encrypted_run.ork.yaml as its header says: in the
// namespace examples/automation/encrypted.ork.yaml declares, and holds the run
// to being encrypted, not only to succeeding.
func TestQuickstartSmoke_RunsTheEncryptedExampleEncrypted(t *testing.T) {
	smoke := string(readRepoFile(t, "scripts/quickstart-smoke.sh"))
	_, rest, found := strings.Cut(smoke, "\t\tencrypted_run)\n")
	text, _, closed := strings.Cut(rest, "\n\t\t\t;;\n")
	if !found || !closed {
		t.Fatal("scripts/quickstart-smoke.sh: no encrypted_run case")
	}
	for _, want := range []string{
		"orkctl automation apply examples/automation/encrypted.ork.yaml",
		"orkctl -n encrypted orkflow create examples/encrypted_run.ork.yaml",
		"ns=encrypted check_example \"$name\"",
		"payloadEncrypted",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the encrypted_run case lacks %q:\n%s", want, text)
		}
	}
	if !strings.Contains(smoke, `orkctl ${ns:+-n "$ns"} run submit`) || !strings.Contains(smoke, `orkctl ${ns:+-n "$ns"} -j run get`) {
		t.Error("check_example does not submit and read its run in the namespace ns names")
	}
}

// TestQuickstartSmoke_ReadsEachExamplesAttemptsInItsNamespace: the usage step
// reads the attempts of every example's run in the namespace check_example
// ran it in, never in default alone: examples/encrypted_run.ork.yaml runs in
// its own namespace, and an attempt read elsewhere is not found (nightly
// 48233995269).
func TestQuickstartSmoke_ReadsEachExamplesAttemptsInItsNamespace(t *testing.T) {
	smoke := string(readRepoFile(t, "scripts/quickstart-smoke.sh"))
	_, check, found := strings.Cut(smoke, "\tcheck_example() {\n")
	check, _, closed := strings.Cut(check, "\n\t}\n")
	if !found || !closed {
		t.Fatal("scripts/quickstart-smoke.sh: no check_example")
	}
	if !strings.Contains(check, `printf '%s\n' "${ns:-default}" >"$WORK/example-$name.ns"`) {
		t.Errorf("check_example does not record the namespace it ran its run in:\n%s", check)
	}
	_, usage, found := strings.Cut(smoke, "\tsay \"== usage\"\n")
	usage, _, closed = strings.Cut(usage, "\tmeasured=")
	if !found || !closed {
		t.Fatal("scripts/quickstart-smoke.sh: no usage step")
	}
	for _, want := range []string{
		`run_ns="$(cat "${log%.log}.ns" 2>/dev/null || echo default)"`,
		`orkctl -n "$run_ns" -j run attempts "$run"`,
	} {
		if !strings.Contains(usage, want) {
			t.Errorf("the usage step lacks %q:\n%s", want, usage)
		}
	}
	if strings.Contains(usage, `orkctl -j run attempts`) {
		t.Errorf("the usage step reads a run's attempts in no namespace of its own:\n%s", usage)
	}
}
