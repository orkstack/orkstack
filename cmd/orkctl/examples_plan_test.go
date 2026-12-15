package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/types"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/names"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// stackProviders is the providers document the local stack and the
// quickstart declare (scripts/stack.sh, compose.yaml), which the examples'
// namespaces name grants at.
const stackProviders = `providers:
  aws:
    type: aws
    region: us-east-1
    sts_endpoint: http://127.0.0.1:4566
    endpoint: http://127.0.0.1:4566
  vault:
    type: vault
    address: https://127.0.0.1:8200
    audience: vault.orkstack.invalid
    ca_file: /vault-tls/vault-ca.pem
    kv2_mounts:
      - secret
`

// planLine is a documented plan line: `orkctl [-n <namespace>] run plan -f …`.
// The namespace is read with the namespace rule (it may hold dots), from
// pkg/names without its anchors.
var planLine = regexp.MustCompile(`^orkctl (-n ` + strings.TrimSuffix(strings.TrimPrefix(names.NamespacePattern, "^"), "$") + ` )?run plan -f `)

// examplesFixture is a fixture as a reader's stack is for the examples: it
// declares the stack's providers and keeps identity policies, and holds each
// namespace an example's documented plan lines name, applied from the
// automation document of that name under examples/automation/, so an example
// planned there (`orkctl -n providers run plan …`) meets the grants a
// reader's would.
func examplesFixture(t *testing.T, paths []string) *fixture {
	t.Helper()
	policies, err := artifacts.NewIncarnationStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	must.OK(t, err)
	providers, err := provider.ParseWith([]byte(stackProviders), types.All())
	must.OK(t, err)
	f := newFixtureWith(t, func(c *api.Config) {
		c.NamespacePolicies, c.Providers = policies, providers
		// An automation plan reads every service it can write.
		c.Schedules = &cliSchedules{records: map[string]*orkstackv1.ScheduleRecord{}}
		c.Webhooks = webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	})
	applied := map[string]bool{}
	for _, path := range paths {
		ns := planNamespace(t, path)
		if ns == "" || applied[ns] {
			continue
		}
		applied[ns] = true
		f.run("automation", "apply", filepath.Join("..", "..", "examples", "automation", ns+".ork.yaml")).requireExit(t, exitOK)
	}
	return f
}

// planNamespace is the namespace an example's documented plan lines name, or
// "" for the default.
func planNamespace(t *testing.T, path string) string {
	t.Helper()
	for _, line := range examplePlanLines(t, path) {
		if m := planLine.FindStringSubmatch(line); m != nil && m[1] != "" {
			return strings.TrimSpace(strings.TrimPrefix(m[1], "-n "))
		}
	}
	return ""
}

// planLineArgs tokenizes one documented plan line the way a POSIX shell does
// for the only quoting the examples use: words split on spaces outside single
// quotes, and single quotes stripped. Anything else — an unbalanced quote, a
// double quote outside single quotes — is an error, so a header line that a
// shell would read differently from this test can never pass as a CI check.
func planLineArgs(line string) ([]string, error) {
	var args []string
	var word strings.Builder
	inWord, quoted := false, false
	for _, r := range line {
		switch {
		case quoted && r == '\'':
			quoted = false
		case quoted:
			word.WriteRune(r)
		case r == '\'':
			quoted, inWord = true, true
		case r == '"':
			return nil, errors.New(`a double quote outside single quotes`)
		case r == ' ':
			if inWord {
				args = append(args, word.String())
				word.Reset()
				inWord = false
			}
		default:
			word.WriteRune(r)
			inWord = true
		}
	}
	if quoted {
		return nil, errors.New("an unbalanced single quote")
	}
	if inWord {
		args = append(args, word.String())
	}
	return args, nil
}

func TestPlanLineArgs(t *testing.T) {
	cases := []struct {
		name    string
		line    string
		want    []string
		wantErr string
	}{
		{"inputs and asserts",
			"orkctl run plan --file examples/x.ork.yaml --input release=1.4.2 --assert-runs regional",
			[]string{"orkctl", "run", "plan", "--file", "examples/x.ork.yaml", "--input", "release=1.4.2", "--assert-runs", "regional"}, ""},
		{"a quoted JSON output",
			`orkctl run plan --file examples/x.ork.yaml --output decide='{"result":{"route":"canary","notify":true}}' --assert-skipped hold`,
			[]string{"orkctl", "run", "plan", "--file", "examples/x.ork.yaml", "--output", `decide={"result":{"route":"canary","notify":true}}`, "--assert-skipped", "hold"}, ""},
		{"an assumed failure",
			"orkctl run plan --file examples/x.ork.yaml --assume-failed shipped --assert-runs release",
			[]string{"orkctl", "run", "plan", "--file", "examples/x.ork.yaml", "--assume-failed", "shipped", "--assert-runs", "release"}, ""},
		{"a quoted value with spaces",
			"--output approval='{\"approved\":false, \"approver\":\"dana\"}'",
			[]string{"--output", `approval={"approved":false, "approver":"dana"}`}, ""},
		{"an unbalanced quote", "--output a='{", nil, "unbalanced"},
		{"a double quote", `--input note="x y"`, nil, "double quote"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := planLineArgs(tc.line)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("planLineArgs(%q) = %v, %v; want an error containing %q", tc.line, got, err, tc.wantErr)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("planLineArgs(%q) = %q, %v; want %q", tc.line, got, err, tc.want)
			}
		})
	}
}

// examplePlanLines returns every plan line of one example's header: the
// leading comment block's lines of the form `#   orkctl run plan -f …`, or
// `#   orkctl -n <namespace> run plan -f …`, with the comment marker
// stripped.
func examplePlanLines(t *testing.T, path string) []string {
	t.Helper()
	source, err := os.ReadFile(path)
	must.OK(t, err)
	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(source))
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "#") {
			break // the header is the leading comment block
		}
		text := strings.TrimSpace(strings.TrimPrefix(line, "#"))
		if planLine.MatchString(text) {
			lines = append(lines, text)
		}
	}
	return lines
}

// createComposedExamples stores every example another example composes, as a
// reader must first (examples/README.md, "Composing examples").
func createComposedExamples(t *testing.T, f *fixture, paths []string) {
	t.Helper()
	byName := map[string]string{}
	composed := map[string]bool{}
	for _, path := range paths {
		wf, err := dsl.CompileFile(path)
		must.OKf(t, err, "compile %s", path)
		byName[wf.GetName()] = path
		for _, task := range wf.GetTasks() {
			if ref := task.GetOrkflow(); ref != nil {
				composed[ref.GetName()] = true
			}
		}
	}
	children := make([]string, 0, len(composed))
	for name := range composed {
		children = append(children, name)
	}
	sort.Strings(children)
	for _, name := range children {
		path, ok := byName[name]
		if !ok {
			t.Fatalf("an example composes %q, which no shipped example defines", name)
		}
		f.run("orkflow", "create", path).requireExit(t, exitOK)
	}
}

// TestExamples_PlanWithNoInputs: a reader's first plan of an example needs
// nothing they would have to supply. Each is planned through the real CLI with
// no --input, with only the blocks the examples compose stored first; a
// condition that reads a task's output has no value yet, so it stays open.
func TestExamples_PlanWithNoInputs(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "examples", "*.ork.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob examples: %v (%d found)", err, len(paths))
	}
	sort.Strings(paths)
	f := examplesFixture(t, paths)
	createComposedExamples(t, f, paths)
	named := 0
	for _, path := range paths {
		args := []string{"run", "plan", "--file", path}
		if ns := planNamespace(t, path); ns != "" {
			named++
			args = append([]string{"-n", ns}, args...)
		}
		if out := f.run(args...); out.code != exitOK {
			t.Errorf("%s: a plan with no inputs exits %d\nstdout:\n%s\nstderr:\n%s", filepath.Base(path), out.code, out.stdout, out.stderr)
		}
	}
	if named == 0 {
		t.Error("no example header has a `-n <namespace>` plan line; planLine matches none")
	}
}

// TestExamples_DocumentedPlansHold: every `orkctl run plan -f` line
// in an example's header is a CI check. Each runs through the real CLI
// against the real Connect service, exactly as a reader would type it, and
// must exit 0 — its --assert-runs and --assert-skipped hold.
func TestExamples_DocumentedPlansHold(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "examples", "*.ork.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob examples: %v (%d found)", err, len(paths))
	}
	sort.Strings(paths)
	f := examplesFixture(t, paths)

	createComposedExamples(t, f, paths)

	perExample := map[string]int{}
	for _, path := range paths {
		file := filepath.Base(path)
		for _, line := range examplePlanLines(t, path) {
			args, err := planLineArgs(line)
			if err != nil {
				t.Errorf("%s: plan line %q: %v", file, line, err)
				continue
			}
			args = args[1:] // drop "orkctl"
			for i, a := range args {
				if strings.HasPrefix(a, "examples/") {
					args[i] = filepath.Join("..", "..", a)
				}
			}
			out := f.run(args...)
			if out.code != exitOK {
				t.Errorf("%s: %s\nexit %d\nstdout:\n%s\nstderr:\n%s", file, line, out.code, out.stdout, out.stderr)
				continue
			}
			perExample[strings.TrimSuffix(file, ".ork.yaml")]++
		}
	}
	for _, name := range []string{"decide_and_route", "inputs_and_escaping", "order_saga", "approval_gate"} {
		if perExample[name] == 0 {
			t.Errorf("%s has no plan line that held; want at least one", name)
		}
	}
	t.Logf("plan lines held per example: %v", perExample)
}

// A plan line names a dotted namespace with the namespace rule, and a name
// with a dot elsewhere is no namespace.
func TestPlanLine_ReadsADottedNamespace(t *testing.T) {
	m := planLine.FindStringSubmatch("orkctl -n team_a.prod run plan -f examples/x.ork.yaml")
	if m == nil || strings.TrimSpace(strings.TrimPrefix(m[1], "-n ")) != "team_a.prod" {
		t.Fatalf("a dotted namespace in a plan line = %q", m)
	}
	if planLine.MatchString("orkctl -n team_a..prod run plan -f x") {
		t.Error("an empty segment is no namespace")
	}
}
