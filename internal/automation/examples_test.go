package automation_test

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/automation"
	"github.com/orkstack/orkstack/internal/dsl"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestParse_TheShippedAutomationExample: the automation document under
// examples/automation parses with no issue, declares what its header says,
// and names only Orkflows that are shipped examples.
func TestParse_TheShippedAutomationExample(t *testing.T) {
	source, err := os.ReadFile("../../examples/automation/examples.ork.yaml")
	must.OK(t, err)
	doc, issues := automation.Parse(source)
	if len(issues) != 0 {
		t.Fatalf("Parse issues = %v, want none", issues)
	}
	if doc.Namespace != "default" {
		t.Errorf("namespace = %q, want default, which a reader need not create", doc.Namespace)
	}
	if bytes.Contains(source, []byte("example.com")) {
		t.Error("the document names an example.com URL, which a reader would have to replace")
	}
	schedule, ok := doc.Schedules["poll-exports"]
	if !ok {
		t.Fatalf("schedules = %v, want poll-exports", doc.Schedules)
	}
	if schedule.Orkflow != "poll-until-ready" {
		t.Errorf("poll-exports orkflow = %q, want poll-until-ready", schedule.Orkflow)
	}
	if got := schedule.Spec.GetCron(); !reflect.DeepEqual(got, []string{"0 6 * * *"}) {
		t.Errorf("poll-exports cron = %v, want 0 6 * * *", got)
	}
	if !schedule.Spec.GetPauseOnFailure() {
		t.Error("poll-exports does not pause on failure, so it would keep firing at a service that is down")
	}
	if got := schedule.Spec.GetOverlap(); got != orkstackv1.OverlapPolicy_OVERLAP_POLICY_SKIP {
		t.Errorf("poll-exports overlap = %v, want skip", got)
	}
	trigger, ok := doc.Triggers["change-from-ci"]
	if !ok {
		t.Fatalf("triggers = %v, want change-from-ci", doc.Triggers)
	}
	if trigger.Orkflow != "approval-gate" {
		t.Errorf("change-from-ci orkflow = %q, want approval-gate", trigger.Orkflow)
	}

	shipped := map[string]bool{}
	paths, err := filepath.Glob("../../examples/*.ork.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob examples: %v (%d found)", err, len(paths))
	}
	for _, path := range paths {
		wf, err := dsl.CompileFile(path)
		must.OKf(t, err, "compile %s", path)
		shipped[wf.GetName()] = true
	}
	for name, s := range doc.Schedules {
		if !shipped[s.Orkflow] {
			t.Errorf("schedule %s names %q, which is no shipped example", name, s.Orkflow)
		}
	}
	for name, tr := range doc.Triggers {
		if !shipped[tr.Orkflow] {
			t.Errorf("trigger %s names %q, which is no shipped example", name, tr.Orkflow)
		}
	}
	for name, w := range doc.Webhooks {
		if w.Orkflow != "" && !shipped[w.Orkflow] {
			t.Errorf("webhook %s names %q, which is no shipped example", name, w.Orkflow)
		}
	}
}

// TestParse_TheShippedWebhooksSeeOnlyPlaintextRuns: the quickstart and `make
// up` allow one payload key, and only a shipped automation document selects
// it, for its own namespace. No shipped webhook is scoped to a namespace a
// shipped document encrypts, so each delivers its runs without
// acknowledge_plaintext_runs, and the quickstart smoke's delivery is of a
// plaintext run (scripts/quickstart-smoke.sh). A webhook added to such a
// namespace must say whether it accepts encrypted runs in plaintext.
func TestParse_TheShippedWebhooksSeeOnlyPlaintextRuns(t *testing.T) {
	paths, err := filepath.Glob("../../examples/automation/*.ork.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob examples/automation: %v (%d found)", err, len(paths))
	}
	encrypted := map[string]string{}
	docs := map[string]*automation.Document{}
	for _, path := range paths {
		source, err := os.ReadFile(path)
		must.OK(t, err)
		doc, issues := automation.Parse(source)
		if len(issues) != 0 {
			t.Fatalf("%s: Parse issues = %v, want none", path, issues)
		}
		docs[path] = doc
		if doc.Settings != nil && doc.Settings.Values.GetIdentity().GetPayloadEncryption() != nil {
			encrypted[doc.Namespace] = path
		}
	}
	if len(encrypted) == 0 {
		t.Fatal("no shipped automation document selects a payload key; the encrypted-run example needs one")
	}
	webhooks := 0
	for path, doc := range docs {
		for name, w := range doc.Webhooks {
			webhooks++
			if by, ok := encrypted[doc.Namespace]; ok && !w.AcknowledgePlaintextRuns {
				t.Errorf("%s: webhook %s is scoped to namespace %q, whose runs %s encrypts, and does not set acknowledge_plaintext_runs",
					path, name, doc.Namespace, by)
			}
		}
	}
	if webhooks == 0 {
		t.Fatal("no shipped automation document declares a webhook; the quickstart smoke expects one")
	}
}
