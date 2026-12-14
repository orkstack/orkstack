package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

// The daily full-tier proof of develop lives in a workflow of its own. Two calls
// of proof.yml in one caller run share a run id, so their artifacts, merger
// job keys and `cancel` job would collide; the nightly (and the release's
// check of it) would be hurt first.

type wfJob struct {
	If          string            `yaml:"if"`
	Uses        string            `yaml:"uses"`
	With        map[string]any    `yaml:"with"`
	Secrets     any               `yaml:"secrets"`
	Permissions map[string]string `yaml:"permissions"`
}

type wf struct {
	On          map[string]any    `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Concurrency any               `yaml:"concurrency"`
	Jobs        map[string]wfJob  `yaml:"jobs"`
}

func readWorkflow(t *testing.T, name string) wf {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "..", ".github", "workflows", name))
	if err != nil {
		t.Fatal(err)
	}
	var w wf
	if err := yaml.Unmarshal(b, &w); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return w
}

func proofCalls(w wf) []wfJob {
	var out []wfJob
	for _, j := range w.Jobs {
		if strings.HasSuffix(j.Uses, "/proof.yml") {
			out = append(out, j)
		}
	}
	return out
}

func TestWorkflows_TheNightlyCallsProofOnce(t *testing.T) {
	if n := len(proofCalls(readWorkflow(t, "nightly.yml"))); n != 1 {
		t.Fatalf("nightly.yml calls proof.yml %d times, want 1", n)
	}
}

func TestWorkflows_FullDevelopIsOneFullTierCallOnDevelop(t *testing.T) {
	if _, err := os.Stat(filepath.Join("..", "..", "..", ".github", "workflows", "full-main.yml")); err == nil {
		t.Error("full-main.yml still exists: the daily full proof is of develop (full-develop.yml)")
	}
	w := readWorkflow(t, "full-develop.yml")
	calls := proofCalls(w)
	if len(calls) != 1 {
		t.Fatalf("full-develop.yml calls proof.yml %d times, want 1", len(calls))
	}
	c := calls[0]
	if c.With["tier"] != "full" || c.With["base"] != "${{ github.sha }}" {
		t.Errorf("with = %v, want tier full and base the run's own commit", c.With)
	}
	if c.Secrets != nil {
		t.Error("full-develop.yml passes secrets to the proof")
	}
	if !strings.Contains(c.If, "github.ref == 'refs/heads/develop'") {
		t.Errorf("the call is not guarded to develop: %q", c.If)
	}
	want := map[string]string{"contents": "read", "actions": "write", "checks": "read"}
	for k, v := range want {
		if c.Permissions[k] != v {
			t.Errorf("permission %s = %q, want %q", k, c.Permissions[k], v)
		}
	}
	if len(c.Permissions) != len(want) {
		t.Errorf("permissions = %v, want exactly %v", c.Permissions, want)
	}
	if w.Concurrency != nil {
		t.Error("a workflow-level concurrency group would deadlock with the called workflow's")
	}
	if _, ok := w.On["schedule"]; !ok {
		t.Error("no schedule")
	}
	if _, ok := w.On["workflow_dispatch"]; !ok {
		t.Error("no workflow_dispatch")
	}
}

// The schedule stays out of the nightly's window (05:17 for about three
// hours) and off the hour.
func TestWorkflows_FullDevelopIsScheduledOutsideTheNightly(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "..", ".github", "workflows", "full-develop.yml"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`cron:\s*"(\d+) (\d+) \* \* \*"`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("no daily cron")
	}
	if m[1] == "0" {
		t.Error("scheduled on the hour")
	}
	if h := m[2]; h == "5" || h == "6" || h == "7" || h == "8" {
		t.Errorf("hour %s is inside the nightly's window", h)
	}
}

// The read audit is a report: it runs only from develop, holds no secret and no
// write permission, and is pinned like every workflow.
func TestWorkflows_ReadAuditIsAReadOnlyReportOnDevelop(t *testing.T) {
	w := readWorkflow(t, "read-audit.yml")
	j, ok := w.Jobs["audit"]
	if !ok || len(w.Jobs) != 1 {
		t.Fatalf("jobs = %v, want exactly audit", w.Jobs)
	}
	if !strings.Contains(j.If, "github.ref == 'refs/heads/develop'") {
		t.Errorf("not guarded to develop: %q", j.If)
	}
	for _, perms := range []map[string]string{w.Permissions, j.Permissions} {
		if len(perms) != 1 || perms["contents"] != "read" {
			t.Errorf("permissions = %v, want contents: read only", perms)
		}
	}
	b, err := os.ReadFile(filepath.Join("..", "..", "..", ".github", "workflows", "read-audit.yml"))
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	if strings.Contains(src, "secrets.") || strings.Contains(src, "GH_TOKEN") || strings.Contains(src, "sudo") {
		t.Error("read-audit.yml reads a secret, holds a token or uses sudo")
	}
	if !strings.Contains(src, "persist-credentials: false") {
		t.Error("the checkout keeps its credentials")
	}
	for _, m := range regexp.MustCompile(`uses:\s+(\S+)`).FindAllStringSubmatch(src, -1) {
		if !regexp.MustCompile(`@[0-9a-f]{40}$`).MatchString(m[1]) {
			t.Errorf("%s is not pinned by a full commit SHA", m[1])
		}
	}
}
