//go:build integration

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/stablejson"

	"github.com/orkstack/orkstack/internal/enumname"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The shipped-examples scenarios (examples/README.md): every example this repository ships runs end to end, as a reader
// would run it — the shipped file, applied under its own name, submitted with
// the inputs its header names — against a real engine, Orker, Temporal and
// MinIO. Each scenario is a test of its own, on a stack of its own, so a
// proof runs them side by side; each writes its transcript to
// <ORK_PROOF_DIR>/orkctl/examples-<E>.txt.

// scenario runs one named scenario as a subtest on the test's stack: the
// stack's helpers report to the subtest, and the transcript is written when
// it ends, pass or fail.
func (x *examplesStack) scenario(t *testing.T, name string, body func(t *testing.T)) {
	t.Run(name, func(t *testing.T) {
		parent := x.t
		x.t = t
		defer func() { x.t = parent }()
		defer x.finish(t, name)
		body(t)
	})
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	encoded, err := stablejson.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func mustJSON(t *testing.T, text string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatalf("parse %q: %v", text, err)
	}
	return v
}

func requireStatuses(t *testing.T, run *orkstackv1.Run, want orkstackv1.Status, ids ...string) {
	t.Helper()
	for _, id := range ids {
		requireTaskStatus(t, run, id, want)
	}
}

// requireRunFailedAt holds a FAILED run to the task whose failure it carries
// (Run.error.details is `task "<id>"`), and returns that task's own error.
func requireRunFailedAt(t *testing.T, run *orkstackv1.Run, id string) *orkstackv1.Error {
	t.Helper()
	requireRunStatus(t, run, orkstackv1.Status_STATUS_FAILED)
	if got, want := run.GetError().GetDetails(), fmt.Sprintf("task %q", id); got != want {
		t.Fatalf("run %s failed at %s (%v), want at %q", run.GetId(), got, run.GetError(), id)
	}
	return taskRunOf(t, run, id).GetError()
}

func TestIntegration_EveryExampleValidatesClean(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "E1")
	ensureExampleImages(ctx, t, x.orkctlPath, x.root)
	x.apply(orkflowFixtures + "/release_block.ork.yaml")
	x.apply("examples/notify_block.ork.yaml")
	x.apply("examples/checksum_block.ork.yaml")

	// The whole of the documented exceptions: cached_pipeline's train sets
	// no TTL on purpose (TestCompile_CacheCompiles asserts it).
	expectedWarnings := map[string]string{orkflowFixtures + "/cached_pipeline.ork.yaml": "tasks[2].cache.ttl_seconds"}
	for _, file := range append(append(exampleFiles(t, x.root), customImageRecipe), fixtureFiles(t, x.root)...) {
		// An example that reads a provider through a grant validates only in
		// the namespace its header names, whose automation document grants
		// it: the test providerExamplesProven names validates it there.
		if proven, ok := providerExamplesProven[filepath.Base(file)]; ok && filepath.Dir(file) == "examples" {
			x.note("%s: reads a provider, not validated here; %s validates it in the namespace providers", file, proven)
			continue
		}
		wf, err := dsl.CompileFile(filepath.Join(x.root, file))
		must.OKf(t, err, "compile %s", file)
		path := file
		if file == customImageRecipe {
			// The shipped document names the `:dev` tags; this process
			// pushed its own (exampleImageTag).
			path = x.variantFile("custom-image.ork.yaml", customImageDocument(t, x.root))
		}
		out := x.in("orkflow", "validate", path)
		valid := fmt.Sprintf("Valid orkflow %s (version %s)", wf.GetName(), wf.GetVersion())
		if field, ok := expectedWarnings[file]; ok {
			if !strings.Contains(out, valid+", 1 warning\n") || !strings.Contains(out, field) {
				t.Errorf("%s: validate printed\n%s\nwant exactly one warning, at %s", file, out, field)
			}
			continue
		}
		if out != valid+"\n" {
			t.Errorf("%s: validate printed\n%s\nwant exactly %q (no warning)", file, out, valid)
		}
	}

	// The automation document, planned with the two Orkflows it names.
	shipped, err := os.ReadFile(filepath.Join(x.root, "examples", "automation", "examples.ork.yaml"))
	must.OK(t, err)
	variant := x.variantFile("examples.ork.yaml", automationVariant(t, shipped, x.ns, x.services.base))
	x.in("orkflow", "create", "examples/poll_until_ready.ork.yaml", "examples/approval_gate.ork.yaml")
	out := x.in("--json", "automation", "apply", variant, "--dry-run")
	var report orkstackv1.ApplyReport
	if err := api.UnmarshalJSON([]byte(out), &report); err != nil {
		t.Fatalf("decode ApplyReport: %v\n%s", err, out)
	}
	for _, doc := range report.GetOrkflows() {
		if issues := doc.GetValidated().GetIssues(); len(issues) != 0 {
			t.Errorf("%s: issues %v", doc.GetFile(), issues)
		}
	}
	if len(report.GetAutomation()) != 1 {
		t.Fatalf("automation reports = %d, want 1", len(report.GetAutomation()))
	}
	plan := report.GetAutomation()[0].GetPlan()
	if len(plan.GetIssues()) != 0 {
		t.Fatalf("automation plan issues: %v", plan.GetIssues())
	}
	planned := map[string]orkstackv1.AutomationAction{}
	for _, step := range plan.GetSteps() {
		planned[step.GetKind().String()+"/"+step.GetName()] = step.GetAction()
	}
	want := map[string]orkstackv1.AutomationAction{
		"AUTOMATION_OBJECT_KIND_NAMESPACE/" + x.ns:      orkstackv1.AutomationAction_AUTOMATION_ACTION_UPDATE,
		"AUTOMATION_OBJECT_KIND_SCHEDULE/poll_exports":  orkstackv1.AutomationAction_AUTOMATION_ACTION_CREATE,
		"AUTOMATION_OBJECT_KIND_TRIGGER/change_from_ci": orkstackv1.AutomationAction_AUTOMATION_ACTION_CREATE,
		"AUTOMATION_OBJECT_KIND_WEBHOOK/run_succeeded":  orkstackv1.AutomationAction_AUTOMATION_ACTION_CREATE,
	}
	if !reflect.DeepEqual(planned, want) {
		t.Fatalf("automation plan = %v, want %v", planned, want)
	}
	x.note("every example and fixture validated with no warning but cached_pipeline's documented one; the automation plan is %v", planned)
}

// E2: the decide_and_route example.
func TestIntegration_DecideAndRouteExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	x.scenario(t, "E2", func(t *testing.T) {
		x.apply("examples/decide_and_route.ork.yaml")
		cases := []struct {
			name    string
			flags   []string
			decide  string
			ran     []string
			skipped []string
			plan    string
		}{
			{"default input", nil, `{"result":{"route":"direct","notify":false}}`,
				[]string{"direct"}, []string{"canary", "hold", "notify_owner"}, "direct: all traffic at once"},
			{"a risky change", []string{"--input-json", `{"change":{"service":"payments","risk":"high","files_changed":40}}`},
				`{"result":{"route":"canary","notify":true}}`,
				[]string{"canary", "notify_owner"}, []string{"direct", "hold"}, "canary: 5%, then 50%, then 100% of traffic"},
			{"a freeze", []string{"--input", "freeze=true"}, `{"result":{"route":"hold","notify":false}}`,
				[]string{"hold"}, []string{"canary", "direct", "notify_owner"}, "hold: a change freeze is on, nothing rolls out"},
		}
		for _, c := range cases {
			run := x.runToEnd("decide_and_route", c.flags...)
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, append([]string{"decide", "report"}, c.ran...)...)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SKIPPED, c.skipped...)
			if got := taskOutput(t, run, "decide"); !reflect.DeepEqual(got, mustJSON(t, c.decide)) {
				t.Fatalf("%s: decide = %v, want %s", c.name, got, c.decide)
			}
			if got, want := taskOutput(t, run, "report"), map[string]any{"result": map[string]any{"plan": c.plan}}; !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: report = %v, want %v", c.name, got, want)
			}
			// The plan, given the decision the run made, plans exactly what ran.
			plan := x.plan(append(append([]string{"decide_and_route"}, c.flags...), "--output", "decide="+c.decide)...)
			requirePlanMatchesRun(t, plan, run)
		}
		stdout, stderr, code := x.taskRun("--json", "--file", "examples/decide_and_route.ork.yaml", "--task", "decide",
			"--input-json", `{"change":{"risk":"high","files_changed":3}}`)
		if code != 0 {
			t.Fatalf("task run decide exit %d\n%s\n%s", code, stdout, stderr)
		}
		if got := taskRunValues(t, stdout); !reflect.DeepEqual(got, mustJSON(t, `{"result":{"route":"canary","notify":true}}`)) {
			t.Fatalf("task run decide values = %v", got)
		}
	})
}

// E3: the each_fan_out example.
func TestIntegration_EachFanOutExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	x.scenario(t, "E3", func(t *testing.T) {
		x.apply("examples/each_fan_out.ork.yaml")
		run := x.runToEnd("each_fan_out")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		if got, want := taskOutput(t, run, "list"), mustJSON(t, `{"result":[{"name":"a"},{"name":"b"},{"name":"c"},{"name":"d"}]}`); !reflect.DeepEqual(got, want) {
			t.Fatalf("list = %v, want %v", got, want)
		}
		items := taskRunOf(t, run, "convert").GetItems()
		if len(items) != 4 {
			t.Fatalf("convert has %d items, want 4", len(items))
		}
		for _, item := range items {
			if item.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
				t.Fatalf("convert item %d = %s", item.GetItem(), item.GetStatus())
			}
		}
		if got := string(x.download(run.GetId(), "merge", "merged.txt", -1)); got != "a\nb\nc\nd\n" {
			t.Fatalf("merged.txt = %q", got)
		}
	})
}

// E4: the inputs_and_escaping example.
func TestIntegration_InputsAndEscapingExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	x.scenario(t, "E4", func(t *testing.T) {
		x.apply("examples/inputs_and_escaping.ork.yaml")
		x.apply(x.variantFile("inputs_required.ork.yaml", requiredReleaseVariant(t, x.root)))
		run := x.runToEnd("inputs_and_escaping", "--input", "release=1.4.2")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		const note = "it's a test; echo unsafe"
		if got := string(x.download(run.GetId(), "positional", "note.txt", -1)); got != "note="+note+"\n" {
			t.Fatalf("note.txt = %q", got)
		}
		logs := x.in("run", "logs", run.GetId(), "--task", "quoted")
		if !strings.Contains(logs, "note="+note) {
			t.Fatalf("quoted's log lacks the quoted note:\n%s", logs)
		}
		for _, line := range strings.Split(logs, "\n") {
			if strings.TrimSpace(line) == "unsafe" || strings.HasSuffix(line, "] unsafe") {
				t.Fatalf("quoted ran `echo unsafe`: the sh helper did not quote the note:\n%s", logs)
			}
		}
		var inputs any
		if err := json.Unmarshal(x.download(run.GetId(), "as_json", "inputs.json", -1), &inputs); err != nil {
			t.Fatalf("inputs.json: %v", err)
		}
		if want := mustJSON(t, `{"note":"it's a test; echo unsafe","release":"1.4.2","retries":3}`); !reflect.DeepEqual(inputs, want) {
			t.Fatalf("inputs.json = %v, want %v", inputs, want)
		}
		if got := string(x.download(run.GetId(), "stamp", "stamp.txt", -1)); got != "release: 1.4.2\nstage: build of 1.4.2\nstage: test of 1.4.2\nstage: package of 1.4.2\n" {
			t.Fatalf("stamp.txt = %q", got)
		}
		requireTaskStatus(t, run, "regional", orkstackv1.Status_STATUS_SUCCEEDED)
		requireTaskStatus(t, run, "publish", orkstackv1.Status_STATUS_SKIPPED)

		// Without a required input (the shipped example declares a default,
		// so this variant declares none), the first task that renders it fails
		// RENDER_FAILED, a ContractViolation, and nothing that renders it ran.
		run = x.runToEnd("inputs_required")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_FAILED)
		failedAt := strings.Trim(strings.TrimPrefix(run.GetError().GetDetails(), "task "), `"`)
		taskErr := taskRunOf(t, run, failedAt).GetError()
		if taskErr.GetCode() != "RENDER_FAILED" || taskErr.GetCategory() != orkstackv1.FailureCategory_FAILURE_CATEGORY_CONTRACT_VIOLATION {
			t.Fatalf("the run failed at %s with %v, want RENDER_FAILED (ContractViolation)", failedAt, taskErr)
		}
		for _, id := range []string{"as_json", "publish", "stamp", "archive"} {
			if got := taskRunOf(t, run, id).GetStatus(); got == orkstackv1.Status_STATUS_SUCCEEDED {
				t.Fatalf("%s, which renders .inputs.release, succeeded without it", id)
			}
		}
	})
}

// E5: the order_saga example.
func TestIntegration_OrderSagaExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	base := x.services.base
	x.scenario(t, "E5", func(t *testing.T) {
		x.apply("examples/notify_block.ork.yaml")
		x.apply("examples/order_saga.ork.yaml")
		saga := func(order string) *orkstackv1.Run {
			return x.runToEnd("order_saga", "--input", "api="+base, "--input", "shipping_api="+base, "--input", "notify_url="+base+"/notify",
				"--input-json", `{"order":`+order+`}`)
		}

		// (a) every step succeeds.
		mark := len(x.services.Notifications(t, 0))
		run := saga(`{"id":"o-1001","sku":"kb-01","quantity":2,"amount":49.9,"address":"1 Main St"}`)
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		requireStatuses(t, run, orkstackv1.Status_STATUS_SKIPPED, "release", "refund")
		prepared := taskOutput(t, run, "prepare")["result"].(map[string]any)
		requests := x.services.Requests("/orders/o-1001/")
		var seen []string
		for _, r := range requests {
			seen = append(seen, r.Method+" "+r.Path)
		}
		wantSeen := []string{"PUT /orders/o-1001/reservation", "PUT /orders/o-1001/payment", "PUT /orders/o-1001/shipment"}
		if !reflect.DeepEqual(seen, wantSeen) {
			t.Fatalf("the order service saw %v, want %v", seen, wantSeen)
		}
		// The http image sends a string `body:` verbatim, with no newline
		// added (images/activity-http/entry.sh writes it with `jq -j`): the
		// bytes are exactly the text prepare built.
		for i, key := range []string{"reservation", "payment", "shipment"} {
			if string(requests[i].Body) != fmt.Sprint(prepared[key]) {
				t.Fatalf("%s body = %q, want what prepare built: %q", key, requests[i].Body, prepared[key])
			}
		}
		notes := x.services.Notifications(t, mark)
		if len(notes) != 1 || notes[0] != (notification{Subject: "order saga", Text: "order o-1001: reserved, charged and shipped"}) {
			t.Fatalf("notifications = %+v", notes)
		}
		if got := taskOutput(t, run, "notify"); !reflect.DeepEqual(got, map[string]any{"status": "200"}) {
			t.Fatalf("notify = %v, want {status: \"200\"}", got)
		}
		x.note("(a) notification: %s", notes[0].Text)

		// (b) the shipment is refused: compensate, report, and still fail.
		x.services.SetStatus("/orders/o-1002/shipment", http.StatusServiceUnavailable)
		mark = len(x.services.Notifications(t, 0))
		run = saga(`{"id":"o-1002","sku":"kb-01","quantity":1,"amount":19.9,"address":"2 Main St"}`)
		requireRunFailedAt(t, run, "shipped")
		requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "release", "refund", "report", "notify")
		var deletes []string
		for _, r := range x.services.Requests("/orders/o-1002/") {
			if r.Method == http.MethodDelete {
				deletes = append(deletes, r.Path)
			}
		}
		if !reflect.DeepEqual(deletes, []string{"/orders/o-1002/reservation", "/orders/o-1002/payment"}) &&
			!reflect.DeepEqual(deletes, []string{"/orders/o-1002/payment", "/orders/o-1002/reservation"}) {
			t.Fatalf("the compensations sent DELETE %v, want the reservation and the payment once each", deletes)
		}
		notes = x.services.Notifications(t, mark)
		if len(notes) != 1 || !strings.HasPrefix(notes[0].Text, "order o-1002 failed at shipped (") ||
			!strings.HasSuffix(notes[0].Text, "release succeeded, refund succeeded") {
			t.Fatalf("notifications = %+v", notes)
		}
		x.note("(b) notification: %s", notes[0].Text)

		// (c) the order is refused before any request.
		before := len(x.services.Requests("/orders/"))
		mark = len(x.services.Notifications(t, 0))
		run = saga(`{"id":"Bad Id","sku":"kb-01","quantity":1,"amount":1,"address":"3 Main St"}`)
		requireRunFailedAt(t, run, "prepare")
		if after := len(x.services.Requests("/orders/")); after != before {
			t.Fatalf("a refused order reached the order service (%d requests)", after-before)
		}
		requireStatuses(t, run, orkstackv1.Status_STATUS_SKIPPED, "release", "refund")
		requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "report", "notify")
		notes = x.services.Notifications(t, mark)
		if len(notes) != 1 || !strings.HasPrefix(notes[0].Text, "order Bad Id failed at prepare (") {
			t.Fatalf("notifications = %+v", notes)
		}
		x.note("(c) notification: %s", notes[0].Text)
	})
}

// E6: the approval_gate example.
func TestIntegration_ApprovalGateExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	base := x.services.base
	x.scenario(t, "E6", func(t *testing.T) {
		x.apply("examples/notify_block.ork.yaml")
		x.apply("examples/approval_gate.ork.yaml")
		const payments = `{"changes":[{"service":"payments","setting":"limit","value":"10"}]}`
		awaitApproval := func(extra ...string) string {
			runID := x.submit("approval_gate", append([]string{"--input", "notify_url=" + base + "/notify"}, extra...)...)
			x.await(runID, func(run *orkstackv1.Run) bool {
				for _, tr := range run.GetTaskRuns() {
					if tr.GetTaskId() == "approval" && tr.GetStatus() == orkstackv1.Status_STATUS_AWAITING {
						return true
					}
				}
				return terminal(run)
			})
			return runID
		}
		finish := func(runID string) *orkstackv1.Run {
			run := x.await(runID, terminal)
			x.note("run %s: %s", runID, summarizeRun(run))
			return run
		}

		// (a) a low-risk change needs no approval.
		mark := len(x.services.Notifications(t, 0))
		run := x.runToEnd("approval_gate", "--input", "notify_url="+base+"/notify")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		requireTaskStatus(t, run, "approval", orkstackv1.Status_STATUS_SKIPPED)
		requireTaskStatus(t, run, "apply", orkstackv1.Status_STATUS_SUCCEEDED)
		if notes := x.services.Notifications(t, mark); len(notes) != 1 || notes[0].Text != "applied: web: replicas = 3" {
			t.Fatalf("(a) notifications = %+v", notes)
		}

		// (b) a risky change, declined: a completion, so the run succeeds.
		mark = len(x.services.Notifications(t, 0))
		runID := awaitApproval("--input-json", payments)
		x.in("run", "resolve", runID, "--task", "approval", "--values", `{"approved":false,"approver":"dana"}`)
		run = finish(runID)
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		requireTaskStatus(t, run, "apply", orkstackv1.Status_STATUS_SKIPPED)
		if notes := x.services.Notifications(t, mark); len(notes) != 1 || notes[0].Text != "declined: payments: limit = 10 (approver: dana)" {
			t.Fatalf("(b) notifications = %+v", notes)
		}

		// (c) approved.
		mark = len(x.services.Notifications(t, 0))
		runID = awaitApproval("--input-json", payments)
		x.in("run", "resolve", runID, "--task", "approval", "--values", `{"approved":true,"approver":"dana"}`)
		run = finish(runID)
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		requireTaskStatus(t, run, "apply", orkstackv1.Status_STATUS_SUCCEEDED)
		if notes := x.services.Notifications(t, mark); len(notes) != 1 || notes[0].Text != "applied: payments: limit = 10 (approver: dana)" {
			t.Fatalf("(c) notifications = %+v", notes)
		}

		// (d) rejected: a failure, which the failure handler reports.
		mark = len(x.services.Notifications(t, 0))
		runID = awaitApproval("--input-json", payments)
		x.in("run", "resolve", runID, "--task", "approval", "--reject", "--reason", "not during the freeze")
		run = finish(runID)
		if code := requireRunFailedAt(t, run, "approval").GetCode(); code != "AWAIT_REJECTED" {
			t.Fatalf("approval failed with %s, want AWAIT_REJECTED", code)
		}
		requireTaskStatus(t, run, "tell_requester", orkstackv1.Status_STATUS_SUCCEEDED)
		if got := taskRunOf(t, run, "announce").GetStatus(); got == orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatal("announce succeeded in a rejected run")
		}
		if notes := x.services.Notifications(t, mark); len(notes) != 1 || notes[0].Text != "not applied: the approval was rejected or expired (payments: limit = 10)" {
			t.Fatalf("(d) notifications = %+v", notes)
		}
		x.note("(a) applied, (b) declined, (c) applied by dana, (d) rejected and the requester told")
	})
}

// E7: the poll_until_ready example.
func TestIntegration_PollUntilReadyExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	base := x.services.base
	x.scenario(t, "E7", func(t *testing.T) {
		x.services.SetNotReady(2)
		x.apply("examples/poll_until_ready.ork.yaml")
		run := x.runToEnd("poll_until_ready", "--input", "status_url="+base+"/exports/status",
			"--input", "export_url="+base+"/exports/latest.json")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		var resp orkstackv1.ListTaskAttemptsResponse
		must.OKf(t, api.UnmarshalJSON([]byte(x.in("--json", "run", "attempts", run.GetId(), "--task", "wait_ready")), &resp), "decode run attempts")
		var outcomes []orkstackv1.AttemptOutcome
		for _, a := range resp.GetAttempts() {
			outcomes = append(outcomes, a.GetOutcome())
		}
		wantOutcomes := []orkstackv1.AttemptOutcome{
			orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_FAILED,
			orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_FAILED,
			orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED,
		}
		if !reflect.DeepEqual(outcomes, wantOutcomes) {
			t.Fatalf("wait_ready attempts = %v, want two failed polls and one that saw ready", outcomes)
		}
		// 04:04 is Berlin time in January: the task's env: {TZ: Europe/Berlin}
		// reached jq.
		if got, want := taskOutput(t, run, "summarize"), mustJSON(t, `{"result":{"rows":2,"total":12.5,"generated_local":"2026-01-02 04:04"}}`); !reflect.DeepEqual(got, want) {
			t.Fatalf("summarize = %v, want %v", got, want)
		}
		x.note("wait_ready: %v; summarize: %s", outcomes, asJSON(t, taskOutput(t, run, "summarize")))
	})
}

// E12: the http_post example, and the file_read, shell_eval and pinned_build fixtures.
func TestIntegration_SmallExamplesRunAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	base := x.services.base
	x.scenario(t, "E12", func(t *testing.T) {
		for _, file := range []string{orkflowFixtures + "/file_read", orkflowFixtures + "/shell_eval", "examples/http_post", orkflowFixtures + "/pinned_build"} {
			x.apply(file + ".ork.yaml")
		}
		run := x.runToEnd("file_read")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)

		run = x.runToEnd("shell_eval")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		if got := string(x.download(run.GetId(), "report", "report.txt", -1)); got != "text=orkstack bytes=8 probe_exit=1\n" {
			t.Fatalf("shell_eval report.txt = %q", got)
		}

		run = x.runToEnd("http_post", "--input", "url="+base+"/post")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		requireTaskStatus(t, run, "summarize", orkstackv1.Status_STATUS_SUCCEEDED)

		// The body is a YAML mapping, so a quote, a backslash and a newline
		// in the message stay inside its string: the bytes sent are exactly
		// the compact JSON of the rendered mapping.
		posted := len(x.services.Requests("/post"))
		run = x.runToEnd("http_post", "--input-json", `{"url":"`+base+`/post","message":"say \"hi\" \\ bye\nnext"}`)
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		requireTaskStatus(t, run, "summarize", orkstackv1.Status_STATUS_SUCCEEDED)
		requests := x.services.Requests("/post")
		if len(requests) != posted+1 {
			t.Fatalf("POST /post requests = %d, want %d", len(requests), posted+1)
		}
		received := requests[len(requests)-1]
		if want := `{"message":"say \"hi\" \\ bye\nnext"}`; string(received.Body) != want || received.ContentType != "application/json" {
			t.Fatalf("http_post sent %q with Content-Type %q, want %q as application/json", received.Body, received.ContentType, want)
		}
		x.note("http_post with a quote, a backslash and a newline sent %s (Content-Type %s)", received.Body, received.ContentType)

		run = x.runToEnd("pinned_build")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		if got := string(x.download(run.GetId(), "read", "version.txt", -1)); got != "release: 1.4.2\nhost-local handoff: this file never leaves the pin\n" {
			t.Fatalf("pinned_build version.txt = %q", got)
		}
	})
}

// newGitExamplesStack starts a stack with a TLS git server serving the
// examples' repository, and returns it with the repository's URL and its
// seeded commit. Each git scenario has a server of its own, so one that
// pushes a commit never moves another's.
func newGitExamplesStack(ctx context.Context, t *testing.T) (*examplesStack, string, string) {
	t.Helper()
	x := newExamplesStack(ctx, t, examplesOptions{git: true})
	return x, x.git.URL("private/examples.git"), x.git.AddRepository(t, "private/examples.git", examplesRepoFiles)
}

// gitVariant is the shipped file with the test git server's CA and token added
// and nothing else changed: the shipped example reads a public repository, and
// the scenarios that use this also prove a private one works as its header says.
func (x *examplesStack) gitVariant(t *testing.T, file string) string {
	t.Helper()
	shipped, err := os.ReadFile(filepath.Join(x.root, "examples", file))
	must.OK(t, err)
	withAccess := withExampleGitToken(t, withExampleGitCA(t, shipped))
	requireOnlyGitAccessAdded(t, shipped, withAccess)
	return x.variantFile(file, withAccess)
}

// E9: the pinned_checkout example.
func TestIntegration_PinnedCheckoutExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x, repo, first := newGitExamplesStack(ctx, t)
	x.scenario(t, "E9", func(t *testing.T) {
		x.apply(x.gitVariant(t, "pinned_checkout.ork.yaml"))
		run := x.runToEnd("pinned_checkout", "--input", "repo="+repo, "--input", "ref=main", "--input", "environment=prod")
		requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
		checkout := taskRunOf(t, run, "checkout")
		if checkout.GetPin() == "" || checkout.GetOrkerId() == "" {
			t.Fatalf("checkout carries pin %q and orker %q", checkout.GetPin(), checkout.GetOrkerId())
		}
		for _, id := range []string{"validate", "merge", "package"} {
			member := taskRunOf(t, run, id)
			if member.GetPin() != checkout.GetPin() || member.GetOrkerId() != checkout.GetOrkerId() {
				t.Fatalf("%s ran in pin %q on %q, want checkout's %q on %q", id, member.GetPin(), member.GetOrkerId(), checkout.GetPin(), checkout.GetOrkerId())
			}
		}
		if got := taskOutput(t, run, "checkout")["path"]; got != "/orkstack/shared/src" {
			t.Fatalf("checkout path = %v", got)
		}
		bundle := x.download(run.GetId(), "package", "bundle.tar.gz", -1)
		members := untarGz(t, bundle)
		if len(members) != 3 || members["COMMIT"] != first+"\n" || members["README"] != "Hello World!\n" {
			t.Fatalf("bundle.tar.gz members = %v, want COMMIT %s, README and config.json", members, first)
		}
		if got, want := mustJSON(t, members["config.json"]), mustJSON(t, `{"log":{"level":"info","format":"text"},"replicas":3}`); !reflect.DeepEqual(got, want) {
			t.Fatalf("config.json = %v, want %v", got, want)
		}
		if got := taskOutput(t, run, "checksum")["sha256"]; got != sha256Hex(bundle) {
			t.Fatalf("checksum sha256 = %v, want the downloaded bundle's %s", got, sha256Hex(bundle))
		}
		x.note("pin %s on %s; bundle %s", checkout.GetPin(), checkout.GetOrkerId(), sha256Hex(bundle))
	})
}

// E8: the config_from_git example.
func TestIntegration_ConfigFromGitExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x, repo, first := newGitExamplesStack(ctx, t)
	x.scenario(t, "E8", func(t *testing.T) {
		x.apply(x.gitVariant(t, "config_from_git.ork.yaml"))
		input := []string{"--input", "repo=" + repo, "--input", "ref=main", "--input", "environment=prod"}
		cached := []string{"readme", "tmpl", "prepare", "manifest"}
		outcomes := func(label string, run *orkstackv1.Run) {
			var parts []string
			for _, tr := range run.GetTaskRuns() {
				outcome := "uncached"
				if c := tr.GetCache(); c != nil {
					outcome = enumname.Of(c.GetOutcome())
				}
				parts = append(parts, tr.GetTaskId()+"="+outcome)
				for _, item := range tr.GetItems() {
					parts = append(parts, fmt.Sprintf("%s[%d]=%s", tr.GetTaskId(), item.GetItem(),
						enumname.Of(item.GetCache().GetOutcome())))
				}
			}
			x.note("%s cache outcomes: %s", label, strings.Join(parts, " "))
		}
		apiConf := func(commit string) string {
			return "# api, rendered from commit " + commit[:12] + "\n# Hello World!\nservice api {\n  listen   8080;\n  replicas 4;\n  env      prod;\n}\n"
		}

		// Run 1.
		run1 := x.runToEnd("config_from_git", input...)
		requireRunStatus(t, run1, orkstackv1.Status_STATUS_SUCCEEDED)
		if got := taskOutput(t, run1, "resolve"); got["commit"] != first || got["ref"] != "refs/heads/main" {
			t.Fatalf("resolve = %v, want commit %s ref refs/heads/main", got, first)
		}
		if items := taskRunOf(t, run1, "render").GetItems(); len(items) != 2 {
			t.Fatalf("render has %d items, want 2", len(items))
		}
		manifest, _ := taskOutput(t, run1, "manifest")["result"].([]any)
		var files []string
		for _, entry := range manifest {
			m, _ := entry.(map[string]any)
			if sha, _ := m["sha256"].(string); len(sha) != 64 {
				t.Fatalf("manifest entry %v has no sha256", m)
			}
			files = append(files, fmt.Sprint(m["file"]))
		}
		if !reflect.DeepEqual(files, []string{"api.conf", "web.conf"}) {
			t.Fatalf("manifest files = %v, want api.conf and web.conf", files)
		}
		if got := string(x.download(run1.GetId(), "render", "api.conf", 0)); got != apiConf(first) {
			t.Fatalf("api.conf = %q, want %q", got, apiConf(first))
		}
		outcomes("run 1", run1)

		// Run 2, same commit: the fetches run again, everything after them hits.
		before := x.git.AuthenticatedRequests("private/examples.git")
		run2 := x.runToEnd("config_from_git", input...)
		requireRunStatus(t, run2, orkstackv1.Status_STATUS_SUCCEEDED)
		for _, id := range []string{"resolve", "clone"} {
			requireTaskStatus(t, run2, id, orkstackv1.Status_STATUS_SUCCEEDED)
			if c := taskRunOf(t, run2, id).GetCache(); c != nil {
				t.Fatalf("run 2's %s carries a cache result %v: a task with a secret is never cached", id, c)
			}
		}
		if x.git.AuthenticatedRequests("private/examples.git") <= before {
			t.Fatal("run 2 made no authenticated request: the token was not exercised")
		}
		for _, id := range cached {
			requireCacheOutcome(t, run2, id, orkstackv1.CacheOutcome_CACHE_OUTCOME_HIT)
			if src := taskRunOf(t, run2, id).GetCache().GetSource().GetRunId(); src != run1.GetId() {
				t.Fatalf("run 2's %s hit a memo of %s, want run 1 (%s)", id, src, run1.GetId())
			}
		}
		for _, item := range taskRunOf(t, run2, "render").GetItems() {
			if c := item.GetCache(); c.GetOutcome() != orkstackv1.CacheOutcome_CACHE_OUTCOME_HIT || c.GetSource().GetRunId() != run1.GetId() {
				t.Fatalf("run 2's render item %d cache = %v, want a hit of run 1", item.GetItem(), c)
			}
		}
		outcomes("run 2", run2)

		// Run 3, after a push changing only VERSION: a new commit, so the
		// derived files miss and name it.
		second := x.git.PushCommit(t, "private/examples.git", map[string]string{"VERSION": "1.4.3\n"})
		run3 := x.runToEnd("config_from_git", input...)
		requireRunStatus(t, run3, orkstackv1.Status_STATUS_SUCCEEDED)
		if got := taskOutput(t, run3, "resolve")["commit"]; got != second {
			t.Fatalf("run 3 resolved %v, want the pushed commit %s", got, second)
		}
		requireCacheOutcome(t, run3, "prepare", orkstackv1.CacheOutcome_CACHE_OUTCOME_MISS)
		for _, item := range taskRunOf(t, run3, "render").GetItems() {
			if got := item.GetCache().GetOutcome(); got != orkstackv1.CacheOutcome_CACHE_OUTCOME_MISS {
				t.Fatalf("run 3's render item %d cache = %s, want MISS", item.GetItem(), got)
			}
		}
		if got := string(x.download(run3.GetId(), "render", "api.conf", 0)); got != apiConf(second) {
			t.Fatalf("run 3 api.conf = %q, want %q", got, apiConf(second))
		}
		outcomes("run 3", run3)
	})
}

// E13: every example of the gallery, run the way a reader runs it: applied,
// submitted with no --input, and holding the result examples/README.md states.
// The one thing changed is where its defaults point: the suite's services stand
// in for httpbin.org and the suite's git server for GitHub, so a proof never
// depends on them (scripts/quickstart-smoke.sh --examples runs the same with the
// real ones). The custom-image recipe is not in the gallery: a reader builds its
// images first, and E10 runs it.
func TestIntegration_ExamplesRunWithNoInputs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{git: true})
	x.git.AddRepository(t, helloWorldRepo, map[string]string{"README": "Hello World!\n"})
	x.git.inWork(helloWorldRepo, "push", "--quiet", "origin", "main:refs/heads/master")
	commit := x.git.Commit(helloWorldRepo, "refs/heads/master")
	base := x.services.base
	posted := func(t *testing.T, mark int) []notification {
		t.Helper()
		var out []notification
		for _, r := range x.services.Requests("/post")[mark:] {
			var n notification
			if err := json.Unmarshal(r.Body, &n); err != nil {
				t.Fatalf("a posted body is not JSON: %v\n%s", err, r.Body)
			}
			out = append(out, n)
		}
		return out
	}

	results := map[string]func(t *testing.T){
		"idempotent_submit": func(t *testing.T) {
			// The header submits twice under one key: one run starts and the
			// second submission is answered with it.
			const key = "examples_idempotent_submit"
			first := x.submit("idempotent_submit", "--idempotency-key", key)
			second := x.submit("idempotent_submit", "--idempotency-key", key)
			if second != first {
				t.Fatalf("second keyed submit started run %q, want the first run %q", second, first)
			}
			run := x.await(first, terminal)
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "mark")
		},
		"approval_gate": func(t *testing.T) {
			mark := len(x.services.Requests("/post"))
			run := x.runToEnd("approval_gate")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SKIPPED, "approval", "tell_requester")
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "apply", "announce")
			if notes := posted(t, mark); len(notes) != 1 || notes[0] != (notification{Subject: "change", Text: "applied: web: replicas = 3"}) {
				t.Fatalf("notifications = %+v", notes)
			}
		},
		"checksum_block": func(t *testing.T) {
			// A block with an artifact input: no submit can hand it a file, so
			// a reader runs it only through hand_off_artifacts.
			stdout, stderr, code := x.run("run", "submit", "checksum_block", "-n", x.ns)
			if code == 0 || !strings.Contains(stderr, "ARTIFACT_INPUT_UNSUPPORTED") {
				t.Fatalf("submit checksum_block exit %d, want a refusal naming ARTIFACT_INPUT_UNSUPPORTED\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
		},
		"concurrency_limit": func(t *testing.T) {
			// Two runs for one environment: the second waits for the first.
			first := x.submit("concurrency_limit")
			second := x.submit("concurrency_limit")
			a, b := x.await(first, terminal), x.await(second, terminal)
			for _, run := range []*orkstackv1.Run{a, b} {
				requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
				requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "deploy", "notify")
			}
			if started, ended := taskRunOf(t, b, "deploy").GetStartedAt().AsTime(), a.GetFinishedAt().AsTime(); started.Before(ended) {
				t.Fatalf("the second deploy started at %v, before the first run ended at %v", started, ended)
			}
		},
		"hand_off_artifacts": func(t *testing.T) {
			run := x.runToEnd("hand_off_artifacts")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "build", "checksum", "verify")
			sum := sha256.Sum256([]byte("id,name\n1,alpha\n2,beta\n"))
			if got, want := string(x.download(run.GetId(), "checksum", "report", -1)), hex.EncodeToString(sum[:])+" 3\n"; got != want {
				t.Fatalf("the child's report = %q, want %q", got, want)
			}
		},
		"run_context": func(t *testing.T) {
			run := x.runToEnd("run_context")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "describe", "last_attempt")
			requireTaskStatus(t, run, "only_scheduled", orkstackv1.Status_STATUS_SKIPPED)
			if got, want := taskOutput(t, run, "describe"), mustJSON(t, `{"value":"run_context 0.1.0, started by SUBMIT","exit_code":0}`); !reflect.DeepEqual(got, want) {
				t.Fatalf("describe = %v, want %v", got, want)
			}
			var resp orkstackv1.ListTaskAttemptsResponse
			must.OKf(t, api.UnmarshalJSON([]byte(x.in("--json", "run", "attempts", run.GetId(), "--task", "last_attempt")), &resp), "decode run attempts")
			if got := len(resp.GetAttempts()); got != 3 {
				t.Fatalf("last_attempt made %d attempts, want two that failed and the last that took its fallback", got)
			}
		},
		"resume_after_failure": func(t *testing.T) {
			run := x.runToEnd("resume_after_failure")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_FAILED)
			requireTaskStatus(t, run, "build", orkstackv1.Status_STATUS_SUCCEEDED)
			requireTaskStatus(t, run, "deploy", orkstackv1.Status_STATUS_FAILED)

			// The step its header names: the same run, resumed. A run whose
			// ending is recorded may still be closing on the cluster, and a
			// resume then answers STILL_STOPPING with exit 75, "try again"
			// (docs/RESUME.md); the caller tries again, as a person would, and
			// any other answer fails the test.
			resumeArgs := []string{"run", "resume", run.GetId(), "--reason", "deploy fixed", "--yes", "--wait", "-n", x.ns}
			start := time.Now()
			deadline := start.Add(2 * time.Minute)
			for attempt := 1; ; attempt++ {
				stdout, stderr, code := x.run(resumeArgs...)
				if code == 0 {
					break
				}
				if code != exitResumeWait || !strings.Contains(stderr, "STILL_STOPPING") || time.Now().After(deadline) {
					t.Fatalf("orkctl %s exit = %d, want 0 (attempt %d, %s after the first)\nstdout:\n%s\nstderr:\n%s",
						strings.Join(resumeArgs, " "), code, attempt, time.Since(start).Round(time.Millisecond), stdout, stderr)
				}
				t.Logf("resume attempt %d refused STILL_STOPPING %s after the first; trying again: %s",
					attempt, time.Since(start).Round(time.Millisecond), strings.TrimSpace(stderr))
				x.note("resume attempt %d: still stopping, tried again", attempt)
				select {
				case <-x.ctx.Done():
					t.Fatalf("resume run %s: %v", run.GetId(), x.ctx.Err())
				case <-time.After(time.Second):
				}
			}
			resumed := x.await(run.GetId(), terminal)
			x.note("run %s resumed: %s", resumed.GetId(), summarizeRun(resumed))
			requireRunStatus(t, resumed, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, resumed, orkstackv1.Status_STATUS_SUCCEEDED, "build", "deploy", "verify")
			for task, want := range map[string]int{"build": 1, "deploy": 2} {
				var resp orkstackv1.ListTaskAttemptsResponse
				must.OKf(t, api.UnmarshalJSON([]byte(x.in("--json", "run", "attempts", run.GetId(), "--task", task)), &resp), "decode run attempts")
				if got := len(resp.GetAttempts()); got != want {
					t.Fatalf("%s made %d attempts, want %d: build's result is kept, deploy runs again", task, got, want)
				}
			}
		},
		"secret_on_memory": func(t *testing.T) {
			run := x.runToEnd("secret_on_memory")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "check")
			logs := x.in("run", "logs", run.GetId(), "--task", "check")
			if !strings.Contains(logs, "its value, masked: ***") || strings.Contains(logs, exampleSecretValue) {
				t.Fatalf("check's log does not show the secret masked:\n%s", logs)
			}
			if !strings.Contains(logs, "the secret is on tmpfs") && !strings.Contains(logs, "the secret is on ramfs") {
				t.Fatalf("check's log does not say the secret is on memory:\n%s", logs)
			}
			if !strings.Contains(logs, "an identifier, unmasked: test") {
				t.Fatalf("check's log masks the identifier it reads with mask: false:\n%s", logs)
			}
		},
		"concurrency_latest": func(t *testing.T) {
			run := x.runToEnd("concurrency_latest")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "build")
		},
		"run_retention": func(t *testing.T) {
			// Retirement needs cleanup on, which this stack leaves off: the
			// quickstart smoke runs the header's steps.
			run := x.runToEnd("run_retention")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "report")
		},
		"run_timeout": func(t *testing.T) {
			run := x.runToEnd("run_timeout")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "work", "tidy")

			// The path its header names: more work than the run allows.
			run = x.runToEnd("run_timeout", "--input", "work_seconds=300")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_FAILED)
			if code := run.GetError().GetCode(); code != "RUN_TIMED_OUT" {
				t.Fatalf("the run failed with %s, want RUN_TIMED_OUT", code)
			}
			if code := taskRunOf(t, run, "work").GetError().GetCode(); code != "TASK_STOPPED_BY_RUN_TIMEOUT" {
				t.Fatalf("work failed with %s, want TASK_STOPPED_BY_RUN_TIMEOUT", code)
			}
			requireTaskStatus(t, run, "tidy", orkstackv1.Status_STATUS_SUCCEEDED)
		},
		"config_from_git": func(t *testing.T) {
			run := x.runToEnd("config_from_git")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			if got := taskOutput(t, run, "resolve"); got["commit"] != commit || got["ref"] != "refs/heads/master" {
				t.Fatalf("resolve = %v, want commit %s ref refs/heads/master", got, commit)
			}
			wantConf := "# api, rendered from commit " + commit[:12] + "\n# Hello World!\nservice api {\n  listen   8080;\n  replicas 2;\n  env      staging;\n}\n"
			if got := string(x.download(run.GetId(), "render", "api.conf", 0)); got != wantConf {
				t.Fatalf("api.conf = %q, want %q", got, wantConf)
			}
			again := x.runToEnd("config_from_git")
			requireRunStatus(t, again, orkstackv1.Status_STATUS_SUCCEEDED)
			for _, id := range []string{"readme", "tmpl", "prepare", "manifest"} {
				requireCacheOutcome(t, again, id, orkstackv1.CacheOutcome_CACHE_OUTCOME_HIT)
			}
			for _, item := range taskRunOf(t, again, "render").GetItems() {
				if got := item.GetCache().GetOutcome(); got != orkstackv1.CacheOutcome_CACHE_OUTCOME_HIT {
					t.Fatalf("the second run's render item %d cache = %s, want HIT", item.GetItem(), got)
				}
			}
		},
		"orders_nats": func(t *testing.T) {
			// With no inputs it runs for its default order; its event source
			// is run as shipped elsewhere (sourceExamplesProven).
			run := x.runToEnd("orders_nats")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "receive")
		},
		"encrypted_run": func(t *testing.T) {
			// Run in plaintext here, by name: this suite runs no KMS, so its
			// namespace selects no payload key and the run is not encrypted.
			// Its encryption is proven on make up IDENTITY=1, which runs Moto,
			// and through a namespace that selects a key by
			// TestIntegration_AnEncryptedRunThroughTheRealEngine.
			run := x.runToEnd("encrypted_run")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "card", "receipt")
			if run.GetPayloadEncrypted() {
				t.Fatal("the run is encrypted in a namespace that selects no key")
			}
			if got, want := taskOutput(t, run, "card"), mustJSON(t, `{"value":"4242","exit_code":0}`); !reflect.DeepEqual(got, want) {
				t.Fatalf("card = %v, want %v", got, want)
			}
		},
		"orders_sqs": func(t *testing.T) {
			// With no inputs it runs for its default order; its event source
			// is run as shipped elsewhere (sourceExamplesProven).
			run := x.runToEnd("orders_sqs")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "echo")
		},
		"orders_identity": func(t *testing.T) {
			// As orders_nats: its event source, which holds an identity, is
			// run as shipped elsewhere (sourceExamplesProven).
			run := x.runToEnd("orders_identity")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "receive")
		},
		"bake_then_verify": func(t *testing.T) {
			run := x.runToEnd("bake_then_verify")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "change", "bake", "verify")
			bake, verify := taskRunOf(t, run, "bake"), taskRunOf(t, run, "verify")
			if slept := bake.GetFinishedAt().AsTime().Sub(bake.GetStartedAt().AsTime()); slept < 5*time.Second {
				t.Fatalf("bake slept %v, want at least its 5 s", slept)
			}
			if bake.GetPool() != "" || bake.GetOrkerId() != "" || bake.GetValuesRef() != nil {
				t.Fatalf("bake reached an Orker or recorded values: %v", bake)
			}
			if verify.GetScheduledAt().AsTime().Before(bake.GetFinishedAt().AsTime()) {
				t.Fatalf("verify was scheduled at %v, before the bake ended at %v",
					verify.GetScheduledAt().AsTime(), bake.GetFinishedAt().AsTime())
			}
			if got, want := taskOutput(t, run, "change"), mustJSON(t, `{"value":"release 1.4.2 is live","exit_code":0}`); !reflect.DeepEqual(got, want) {
				t.Fatalf("change = %v, want %v", got, want)
			}
		},
		"decide_and_route": func(t *testing.T) {
			run := x.runToEnd("decide_and_route")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SKIPPED, "canary", "hold", "notify_owner")
			if got, want := taskOutput(t, run, "report"), mustJSON(t, `{"result":{"plan":"direct: all traffic at once"}}`); !reflect.DeepEqual(got, want) {
				t.Fatalf("report = %v, want %v", got, want)
			}
		},
		"each_fan_out": func(t *testing.T) {
			run := x.runToEnd("each_fan_out")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			if got := string(x.download(run.GetId(), "merge", "merged.txt", -1)); got != "a\nb\nc\nd\n" {
				t.Fatalf("merged.txt = %q", got)
			}
		},
		"each_lines": func(t *testing.T) {
			run := x.runToEnd("each_lines")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "rows", "per_row", "per_batch", "report")
			// Seven lines: one item per line, and ceil(7/3) = 3 batches.
			for id, want := range map[string]int{"per_row": 7, "per_batch": 3} {
				items := taskRunOf(t, run, id).GetItems()
				if len(items) != want {
					t.Fatalf("%s ran %d items, want %d", id, len(items), want)
				}
				for _, item := range items {
					if item.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
						t.Fatalf("%s item %d = %s, want SUCCEEDED", id, item.GetItem(), item.GetStatus())
					}
				}
			}
		},
		"http_authenticated": func(t *testing.T) {
			beforeRedirects := len(x.services.Requests("/redirect-to"))
			beforeBearer := len(x.services.Requests("/bearer"))
			before404 := len(x.services.Requests("/status/404"))
			run := x.runToEnd("http_authenticated")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "whoami", "gone")
			if got := asJSON(t, taskOutput(t, run, "whoami")["status"]); got != "200" {
				t.Fatalf("whoami status = %s, want 200", got)
			}
			if got := asJSON(t, taskOutput(t, run, "gone")["status"]); got != "404" {
				t.Fatalf("gone status = %s, want 404", got)
			}
			redirects := x.services.Requests("/redirect-to")
			if len(redirects) != beforeRedirects+1 || redirects[len(redirects)-1].Method != http.MethodHead {
				t.Fatalf("whoami's redirect requests = %v, want one HEAD", redirects[beforeRedirects:])
			}
			bearers := x.services.Requests("/bearer")
			if len(bearers) != beforeBearer+1 {
				t.Fatalf("/bearer requests = %d, want %d", len(bearers), beforeBearer+1)
			}
			last := bearers[len(bearers)-1]
			if last.Method != http.MethodHead || last.Headers.Get("Authorization") != "Bearer "+exampleSecretValue {
				t.Fatalf("whoami reached /bearer as %s with Authorization %q, want HEAD with Bearer EXAMPLE_SECRET",
					last.Method, last.Headers.Get("Authorization"))
			}
			got404 := x.services.Requests("/status/404")
			if len(got404) != before404+1 || got404[len(got404)-1].Method != http.MethodGet {
				t.Fatalf("gone's /status/404 requests = %v, want one GET", got404[before404:])
			}
			x.note("whoami followed the same-origin 307 to /bearer with the bearer secret; gone accepted 404")
		},
		"http_post": func(t *testing.T) {
			run := x.runToEnd("http_post")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireTaskStatus(t, run, "summarize", orkstackv1.Status_STATUS_SUCCEEDED)
		},
		"inputs_and_escaping": func(t *testing.T) {
			run := x.runToEnd("inputs_and_escaping")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireTaskStatus(t, run, "regional", orkstackv1.Status_STATUS_SUCCEEDED)
			requireTaskStatus(t, run, "publish", orkstackv1.Status_STATUS_SKIPPED)
			if got := string(x.download(run.GetId(), "stamp", "stamp.txt", -1)); !strings.HasPrefix(got, "release: 1.4.2\n") {
				t.Fatalf("stamp.txt = %q", got)
			}
		},
		"notify_block": func(t *testing.T) {
			mark := len(x.services.Requests("/post"))
			run := x.runToEnd("notify_block")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			if notes := posted(t, mark); len(notes) != 1 || notes[0] != (notification{Text: "hello from notify_block"}) {
				t.Fatalf("notifications = %+v", notes)
			}
		},
		"order_saga": func(t *testing.T) {
			mark := len(x.services.Requests("/post"))
			run := x.runToEnd("order_saga")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_SKIPPED, "release", "refund")
			var seen []string
			for _, r := range x.services.Requests("/anything/orders/ord-1001/") {
				seen = append(seen, r.Method+" "+r.Path)
			}
			want := []string{"PUT /anything/orders/ord-1001/reservation", "PUT /anything/orders/ord-1001/payment", "PUT /anything/orders/ord-1001/shipment"}
			if !reflect.DeepEqual(seen, want) {
				t.Fatalf("the order service saw %v, want %v", seen, want)
			}
			if notes := posted(t, mark); len(notes) != 1 || notes[0].Text != "order ord-1001: reserved, charged and shipped" {
				t.Fatalf("notifications = %+v", notes)
			}

			// The failure path its header names: the shipping service refuses.
			mark = len(x.services.Requests("/post"))
			run = x.runToEnd("order_saga", "--input", "shipping_api="+base+"/absent")
			requireRunFailedAt(t, run, "shipped")
			requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "release", "refund", "report", "notify")
			if notes := posted(t, mark); len(notes) != 1 || !strings.HasPrefix(notes[0].Text, "order ord-1001 failed at shipped (") {
				t.Fatalf("notifications = %+v", notes)
			}
		},
		"pinned_checkout": func(t *testing.T) {
			run := x.runToEnd("pinned_checkout")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			checkout := taskRunOf(t, run, "checkout")
			for _, id := range []string{"validate", "merge", "package"} {
				member := taskRunOf(t, run, id)
				if member.GetPin() == "" || member.GetPin() != checkout.GetPin() || member.GetOrkerId() != checkout.GetOrkerId() {
					t.Fatalf("%s ran in pin %q on %q, want checkout's %q on %q", id, member.GetPin(), member.GetOrkerId(), checkout.GetPin(), checkout.GetOrkerId())
				}
			}
			members := untarGz(t, x.download(run.GetId(), "package", "bundle.tar.gz", -1))
			if len(members) != 3 || members["COMMIT"] != commit+"\n" || members["README"] != "Hello World!\n" {
				t.Fatalf("bundle.tar.gz members = %v, want COMMIT %s, README and config.json", members, commit)
			}
			if got, want := mustJSON(t, members["config.json"]), mustJSON(t, `{"log":{"level":"debug","format":"json"},"replicas":1}`); !reflect.DeepEqual(got, want) {
				t.Fatalf("config.json = %v, want %v", got, want)
			}
		},
		"oom_killed": func(t *testing.T) {
			run := x.runToEnd("oom_killed")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_FAILED)
			requireStatuses(t, run, orkstackv1.Status_STATUS_FAILED, "allocate")
			if code := taskRunOf(t, run, "allocate").GetError().GetCode(); code != "CONTAINER_OOM_KILLED" {
				t.Fatalf("allocate failed with %s, want CONTAINER_OOM_KILLED (%s)", code, taskRunOf(t, run, "allocate").GetError().GetMessage())
			}
		},
		"poll_until_ready": func(t *testing.T) {
			// httpbin answers 503 or 200 at random; the stand-in answers 503
			// twice, so the run's polling is observed rather than likely.
			x.services.SetNotReady(2)
			run := x.runToEnd("poll_until_ready")
			requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
			var resp orkstackv1.ListTaskAttemptsResponse
			must.OKf(t, api.UnmarshalJSON([]byte(x.in("--json", "run", "attempts", run.GetId(), "--task", "wait_ready")), &resp), "decode run attempts")
			if got := len(resp.GetAttempts()); got != 3 {
				t.Fatalf("wait_ready made %d attempts, want two failed polls and one that succeeded", got)
			}
			if got, want := taskOutput(t, run, "summarize"), mustJSON(t, `{"result":{"rows":2,"total":12.5,"generated_local":"2026-01-02 04:04"}}`); !reflect.DeepEqual(got, want) {
				t.Fatalf("summarize = %v, want %v", got, want)
			}
		},
	}

	x.scenario(t, "E13", func(t *testing.T) {
		x.apply(x.noInputVariant(t, "notify_block.ork.yaml"))
		for _, path := range exampleFiles(t, x.root) {
			file := filepath.Base(path)
			name := strings.TrimSuffix(file, ".ork.yaml")
			// An example that reads a provider through a grant needs a stack
			// that declares the providers and seeds them: the test
			// providerExamplesProven names runs it as shipped.
			if proven, ok := providerExamplesProven[file]; ok {
				x.note("examples/%s: reads a provider, not run here; %s runs it as shipped", file, proven)
				continue
			}
			result, ok := results[name]
			if !ok {
				t.Fatalf("%s has no stated result here: add it, so a new example is run with no inputs too", file)
			}
			if name != "notify_block" {
				x.apply(x.noInputVariant(t, file))
			}
			result(t)
		}
		// A shipped event source (examples/*.source.yaml) is no Orkflow to
		// submit, and this stack hosts no source: each is run as shipped by
		// the test sourceExamplesProven names, and its Orkflow ran above.
		for _, path := range eventSourceExampleFiles(t, x.root) {
			file := filepath.Base(path)
			proven, ok := sourceExamplesProven[file]
			if !ok {
				t.Fatalf("examples/%s is an event source no test runs: run it as shipped, and name that test in sourceExamplesProven", file)
			}
			x.note("examples/%s: an event source, not run here; %s runs it as shipped", file, proven)
		}
	})
}

func untarGz(t *testing.T, body []byte) map[string]string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(body))
	must.OKf(t, err, "gunzip")
	reader := tar.NewReader(gz)
	members := map[string]string{}
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return members
		}
		must.OKf(t, err, "untar")
		content, err := io.ReadAll(reader)
		must.OKf(t, err, "read %s", header.Name)
		members[strings.TrimPrefix(header.Name, "./")] = string(content)
	}
}

func TestIntegration_CustomImageExampleRunsAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "E10")
	refs := ensureExampleImages(ctx, t, x.orkctlPath, x.root)
	x.note("orkctl activity build pinned %v", refs)
	if len(refs) != 2 {
		t.Fatalf("pinned references = %v, want both images", refs)
	}
	for _, ref := range refs {
		out := x.in("activity", "inspect", ref)
		if !strings.Contains(out, "schema 1 · 3 keys") {
			t.Fatalf("activity inspect %s does not head its interface `schema 1 · 3 keys`:\n%s", ref, out)
		}
		for _, field := range []string{"label", "src", "as"} {
			if !strings.Contains(out, field) {
				t.Fatalf("activity inspect %s does not list %s:\n%s", ref, field, out)
			}
		}
	}

	document := x.variantFile("custom-image.ork.yaml", customImageDocument(t, x.root))
	x.apply(document)
	run := x.runToEnd("custom_image")
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	report := taskOutput(t, run, "report")
	if report["label"] != "no sdk required" {
		t.Fatalf("report label = %v", report["label"])
	}
	if got := asJSON(t, report["argv"]); got != `["{{ .inputs.label }}","is-not-rendered"]` {
		t.Fatalf("report argv = %s: command: must reach the image unrendered", got)
	}
	if want := x.ns + "/" + run.GetId() + "/report"; report["idempotencyKey"] != want {
		t.Fatalf("report idempotencyKey = %v, want %s", report["idempotencyKey"], want)
	}
	if _, ok := report["stats"].(map[string]any); !ok {
		t.Fatalf("report has no stats: %v", report)
	}
	goReport := x.download(run.GetId(), "report", "report.txt", -1)
	shReport := x.download(run.GetId(), "report_shell", "report_shell.txt", -1)
	if !bytes.Equal(goReport, shReport) {
		t.Fatalf("the two images' reports differ:\n--- go\n%s--- shell\n%s", goReport, shReport)
	}
	x.note("report.txt and report_shell.txt are byte-identical, sha256 %s", sha256Hex(goReport))
	if items := taskRunOf(t, run, "per_label").GetItems(); len(items) != 3 {
		t.Fatalf("per_label has %d items, want 3", len(items))
	}
	var want []any
	for i, label := range []string{"alpha", "beta", "gamma"} {
		want = append(want, map[string]any{"index": float64(i), "label": label,
			"idempotencyKey": fmt.Sprintf("%s/%s/per_label/%d", x.ns, run.GetId(), i)})
	}
	if got := taskOutput(t, run, "summary")["result"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("summary = %v, want %v", got, want)
	}
	requireTaskStatus(t, run, "collate", orkstackv1.Status_STATUS_SUCCEEDED)

	stdout, stderr, code := x.taskRun("--json", "--file", document, "--task", "report",
		"--output", `probe={"idempotencyKey":"x","attempt":1,"taskId":"probe","argv":[]}`)
	if code != 0 {
		t.Fatalf("task run report exit %d\n%s\n%s", code, stdout, stderr)
	}
	if got := taskRunValues(t, stdout)["label"]; got != "no sdk required" {
		t.Fatalf("task run report label = %v", got)
	}
}

func TestIntegration_AutomationExampleAppliesAndFires(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "E11")
	base := x.services.base
	x.apply("examples/notify_block.ork.yaml")

	shipped, err := os.ReadFile(filepath.Join(x.root, "examples", "automation", "examples.ork.yaml"))
	must.OK(t, err)
	variant := x.variantFile("examples.ork.yaml", automationVariant(t, shipped, x.ns, base))
	x.in("orkflow", "create", "examples/poll_until_ready.ork.yaml", "examples/approval_gate.ork.yaml")
	out := x.in("--json", "automation", "apply", variant)
	var report orkstackv1.ApplyReport
	if err := api.UnmarshalJSON([]byte(out), &report); err != nil {
		t.Fatalf("decode ApplyReport: %v\n%s", err, out)
	}
	triggerID, token := disclosed(t, &report, "change_from_ci")
	scheduleID := ""
	for _, doc := range report.GetAutomation() {
		for _, result := range doc.GetResults() {
			if step := doc.GetPlan().GetSteps()[result.GetStep()]; step.GetName() == "poll_exports" {
				scheduleID = result.GetId()
			}
		}
	}
	if scheduleID == "" {
		t.Fatalf("the apply created no schedule poll_exports:\n%s", out)
	}
	x.mustRun(0, "automation", "apply", variant, "--check")

	// One fire of the schedule, as if its time had come.
	x.in("schedule", "fire", "poll_exports")
	var scheduled string
	deadline := time.Now().Add(2 * time.Minute)
	for scheduled == "" && time.Now().Before(deadline) {
		if ids := listedIDs(t, x.in("--json", "run", "list", "--filter", "origin.kind=SCHEDULE", "--filter", "origin.id="+scheduleID)); len(ids) == 1 {
			scheduled = ids[0]
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if scheduled == "" {
		t.Fatalf("no run listed under --filter origin.kind=SCHEDULE --filter origin.id=%s", scheduleID)
	}
	run := x.await(scheduled, terminal)
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	if got := run.GetOrigin().GetKind(); got != orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE {
		t.Fatalf("scheduled run origin = %s", got)
	}
	x.note("scheduled run %s: origin %s, %s", scheduled, run.GetOrigin().GetKind(), summarizeRun(run))

	// One invoke of the trigger, as CI would.
	mark := len(x.services.Notifications(t, 0))
	url := "http://" + x.replicas[0].addr + strings.Replace(api.TriggerInvokePath, "{id}", triggerID, 1)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(`{"notify_url":"`+base+`/notify"}`))
	must.OK(t, err)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	must.OKf(t, err, "POST %s", url)
	body, _ := io.ReadAll(response.Body)
	_ = response.Body.Close()
	fmt.Fprintf(&x.transcript, "$ curl -X POST %s -H 'Authorization: Bearer <token>' -d '{\"notify_url\":\"%s/notify\"}'\n%s(HTTP %d)\n\n",
		url, base, body, response.StatusCode)
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("trigger invoke answered %d: %s", response.StatusCode, body)
	}
	var submitted orkstackv1.SubmitRunResponse
	if err := api.UnmarshalJSON(body, &submitted); err != nil {
		t.Fatalf("decode the trigger's response: %v\n%s", err, body)
	}
	run = x.await(submitted.GetRun().GetId(), terminal)
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	if got := run.GetOrigin().GetKind(); got != orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER {
		t.Fatalf("triggered run origin = %s", got)
	}
	if notes := x.services.Notifications(t, mark); len(notes) != 1 || notes[0].Text != "applied: web: replicas = 3" {
		t.Fatalf("notifications = %+v", notes)
	}
	x.note("triggered run %s: origin %s, notification applied: web: replicas = 3", run.GetId(), run.GetOrigin().GetKind())
}
