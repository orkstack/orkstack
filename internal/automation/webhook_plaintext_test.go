package automation

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// withAck is the summary document with its webhook's acknowledge_plaintext_runs
// set to value.
func withAck(value string) string {
	return strings.Replace(summaryDoc, "    secret_env: ETL_WEBHOOK_SECRET\n",
		"    secret_env: ETL_WEBHOOK_SECRET\n    acknowledge_plaintext_runs: "+value+"\n", 1)
}

// acknowledge_plaintext_runs is a YAML bool, true or false, and nothing that
// a reader might resolve to one.
func TestParse_AcknowledgePlaintextRunsIsABool(t *testing.T) {
	for value, want := range map[string]bool{"true": true, "false": false} {
		doc := mustParse(t, withAck(value))
		if got := doc.Webhooks["etl-loader"].AcknowledgePlaintextRuns; got != want {
			t.Errorf("%s: parsed %v", value, got)
		}
	}
	if mustParse(t, summaryDoc).Webhooks["etl-loader"].AcknowledgePlaintextRuns {
		t.Error("an entry without the key is acknowledged")
	}
	for _, value := range []string{"yes", "1", `"true"`, "[true]"} {
		_, issues := Parse([]byte(withAck(value)))
		requireIssue(t, issues, "webhooks.etl-loader.acknowledge_plaintext_runs", "true or false")
	}
}

// The key is read declaratively: a document that says true grants it, one
// that says false or leaves it out withdraws it, and either is a change the
// plan shows. An update always says it, so a moved URL or scope gives it
// again for the new ones, or withdraws it. (control: a document that says
// what the subscription holds plans nothing.)
func TestPlan_AcknowledgePlaintextRuns(t *testing.T) {
	acknowledged := identicalLive()
	acknowledged.Webhooks[0].PlaintextRunsAcknowledged = true

	steps, issues := plan(t, withAck("true"), identicalLive(), false)
	requireNoErrors(t, issues)
	step := stepFor(t, steps, kindWebhook, "etl-loader")
	if step.GetAction() != actionUpdate || step.GetUpdateWebhook().AcknowledgePlaintextRuns == nil || !step.GetUpdateWebhook().GetAcknowledgePlaintextRuns() {
		t.Fatalf("granting = %v", step)
	}
	if c := changeOf(step, "acknowledge_plaintext_runs"); c == nil || c.GetBefore() != "false" || c.GetAfter() != "true" {
		t.Errorf("the grant's change = %v", step.GetChanges())
	}

	for name, doc := range map[string]string{"false": withAck("false"), "left out": summaryDoc} {
		steps, issues = plan(t, doc, acknowledged, false)
		requireNoErrors(t, issues)
		step = stepFor(t, steps, kindWebhook, "etl-loader")
		if step.GetAction() != actionUpdate || step.GetUpdateWebhook().AcknowledgePlaintextRuns == nil || step.GetUpdateWebhook().GetAcknowledgePlaintextRuns() {
			t.Errorf("%s: withdrawing = %v", name, step)
		}
		if c := changeOf(step, "acknowledge_plaintext_runs"); c == nil || c.GetBefore() != "true" || c.GetAfter() != "false" {
			t.Errorf("%s: the withdrawal's change = %v", name, step.GetChanges())
		}
	}

	steps, issues = plan(t, withAck("true"), acknowledged, false)
	requireNoErrors(t, issues)
	if step = stepFor(t, steps, kindWebhook, "etl-loader"); step.GetAction() != actionUnchanged {
		t.Errorf("a document that says what is held = %v", step)
	}

	moved := strings.Replace(withAck("true"), "https://hooks.acme.dev/etl", "https://hooks.acme.dev/etl-v2", 1)
	steps, issues = plan(t, moved, acknowledged, false)
	requireNoErrors(t, issues)
	step = stepFor(t, steps, kindWebhook, "etl-loader")
	if req := step.GetUpdateWebhook(); step.GetAction() != actionUpdate || req.AcknowledgePlaintextRuns == nil || !req.GetAcknowledgePlaintextRuns() || req.GetUrl() != "https://hooks.acme.dev/etl-v2" {
		t.Errorf("a moved URL that says true = %v; want it given again, explicitly", step)
	}

	fresh := identicalLive()
	fresh.Webhooks = nil
	created, issues := plan(t, withAck("true"), fresh, false)
	requireNoErrors(t, issues)
	if step = stepFor(t, created, kindWebhook, "etl-loader"); !step.GetRegisterWebhook().GetAcknowledgePlaintextRuns() {
		t.Errorf("a created subscription = %v; want it registered acknowledged", step)
	}
}

// Export writes the key for a subscription that holds it, so a round trip
// keeps it and plans nothing.
func TestExport_KeepsAnAcknowledgmentOfPlaintext(t *testing.T) {
	live := identicalLive()
	live.Webhooks[0].PlaintextRunsAcknowledged = true
	out, _, err := Export("payments", live)
	must.OKf(t, err, "Export")
	if !strings.Contains(out, "acknowledge_plaintext_runs: true") {
		t.Fatalf("export lacks the key:\n%s", out)
	}
	doc, issues := Parse([]byte(out))
	requireNoErrors(t, issues)
	steps, issues := Plan(doc, live, Options{})
	requireNoErrors(t, issues)
	if step := stepFor(t, steps, kindWebhook, "etl-loader"); step.GetAction() != actionUnchanged {
		t.Errorf("the round trip plans %v", step)
	}
	plain, _, err := Export("payments", identicalLive())
	must.OKf(t, err, "Export")
	if strings.Contains(plain, "acknowledge_plaintext_runs") {
		t.Errorf("export writes the key for a subscription without it:\n%s", plain)
	}
}
