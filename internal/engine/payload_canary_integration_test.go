//go:build integration

package engine_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_PayloadEncryption_PlaintextCanary (payload-encryption.md
// section 2): a sealed run whose input, with: values, task outputs, an
// artifact name its container chose, a template that fails to render, an
// approval's values and a rejection's reason each hold the canary, run through
// a fan-out, awaits, failure handlers that fail and a switch to a new
// history, leaves
// none of it in plaintext in any of its histories, read raw with their memos
// and search attributes. A replica holding the engines' key reads it back.
// The control is the same run unsealed, which also carries on, and in which
// the scan finds the canary.
//
// It covers the execution cluster only. The bucket (artifacts, logs,
// snapshots, the run archive) is plaintext by design (payload-encryption.md
// section 7, O46), so the canary is expected there, and nothing here reads it.
func TestIntegration_PayloadEncryption_PlaintextCanary(t *testing.T) {
	s := startSealedE2E(t)
	for _, sealed := range []bool{true, false} {
		t.Run(fmt.Sprintf("sealed %v", sealed), func(t *testing.T) {
			runID, scope, run := s.startCanaryRun(sealed)
			// The approval is resolved once the run has carried on, so its
			// values and the rejection land in a later history.
			s.awaitSwitch(runID, run.GetRunID())
			approve := completion("approve", `{"said":"`+engine.Canary+`"}`, "user:ada")
			must.OKf(t, s.temporal.SignalWorkflow(s.ctx, runID, "", engine.ResolveAwaitSignal, payloadcrypt.Seal(scope, approve)), "approve")
			deny := &orkstackv1.AwaitSignal{TaskId: "deny", Reject: true, Reason: "no, " + engine.Canary,
				Via: orkstackv1.AwaitResolvedVia_AWAIT_RESOLVED_VIA_API, Principal: "user:ada"}
			must.OKf(t, s.temporal.SignalWorkflow(s.ctx, runID, "", engine.ResolveAwaitSignal, payloadcrypt.Seal(scope, deny)), "deny")
			if err := run.Get(s.ctx, nil); err == nil {
				t.Fatal("the run did not fail")
			}
			found := s.quotesOfChain(runID)
			switch {
			case sealed && len(found) > 0:
				t.Errorf("the cluster holds the run's data in plaintext at %v", found)
			case !sealed && len(found) == 0:
				t.Fatal("the scan found nothing in an unsealed run: it proves nothing of a sealed one")
			}
			got, err := s.reader().GetRun(s.ctx, runID)
			must.OKf(t, err, "read the run back")
			if got.GetStatus() != orkstackv1.Status_STATUS_FAILED || got.GetInput().GetData().AsMap()["who"] != engine.Canary {
				t.Fatalf("read back %v", got)
			}
			if row := taskRunNamed(got, "deny"); !strings.Contains(row.GetError().GetMessage(), engine.Canary) {
				t.Fatalf("the rejection reads back as %v, not its reason", row.GetError())
			}
			for _, handler := range []string{"render", "fails"} {
				if row := taskRunNamed(got, handler); row.GetStatus() != orkstackv1.Status_STATUS_FAILED {
					t.Fatalf("failure handler %s ended %v, want FAILED after the switch", handler, row.GetStatus())
				}
			}
		})
	}
}

// startCanaryRun starts the canary run and returns its id, its scope and its
// execution, which ends when the run does.
func (s *sealedE2E) startCanaryRun(sealed bool) (string, *payloadcrypt.Scope, client.WorkflowRun) {
	t := s.t
	t.Helper()
	with, err := structpb.NewStruct(map[string]any{"said": engine.Canary})
	must.OK(t, err)
	broken, err := structpb.NewStruct(map[string]any{"said": "{{ ." + engine.Canary})
	must.OK(t, err)
	item, err := structpb.NewStruct(map[string]any{"n": "{{ .each.item.n }}"})
	must.OK(t, err)
	rows := fmt.Sprintf(`printf '%%s\n' '{"n":"%s-1"}' '{"n":"%s-2"}' > /orkstack/output/artifacts/rows.jsonl`, engine.Canary, engine.Canary)
	list := s.shell("list", rows+` && printf x > /orkstack/output/artifacts/`+engine.Canary+`.txt`+sealedValues)
	list.With = with
	convert := s.shell("convert", `cat /orkstack/input/config.json`+sealedValues, "list")
	convert.With = item
	convert.Each = &orkstackv1.EachSpec{OverArtifact: "list/rows.jsonl", Format: orkstackv1.EachLineFormat_EACH_LINE_FORMAT_JSONL,
		As: "item", MaxItems: 10, MaxParallel: 2,
		Source: &orkstackv1.EachSource{Artifact: &orkstackv1.EachArtifactSource{Producer: "list", Name: "rows.jsonl"}}}
	// The failures come after the switch, as failure handlers of the
	// rejection: a run that failed first would end before it carried on.
	render := s.shell("render", `true`, "deny")
	render.With = broken
	fails := s.shell("fails", `echo `+engine.Canary+` >&2; exit 3`, "deny")
	for _, handler := range []*orkstackv1.Task{render, fails} {
		handler.Join = orkstackv1.JoinPolicy_JOIN_POLICY_ANY_FAILED
	}
	wf := &orkstackv1.Orkflow{Name: "canary", Version: "1", Description: engine.Canary, Tasks: []*orkstackv1.Task{
		{Id: "approve", Await: &orkstackv1.AwaitSpec{TimeoutSeconds: 600}},
		{Id: "deny", Await: &orkstackv1.AwaitSpec{TimeoutSeconds: 600}},
		list, convert, render, fails,
	}}
	plan := s.plan()
	plan.EachLines = engine.DefaultEachLinesPolicy()
	budget := engine.DefaultContinuationBudget(60, 1<<20, time.Minute)
	plan.History = &engine.HistoryLimit{MaxEvents: 10000, MaxBytes: engine.DefaultHistoryMaxBytes, Reserve: engine.DefaultHistoryReserve}
	plan.Continuation = &budget
	limit := engine.DefaultInFlightLimit(16)
	plan.InFlight = &limit
	return s.startRunAsync(wf, plan, sealed)
}

// startRunAsync is startRun that returns at once: the run's id, its scope and
// its execution.
func (s *sealedE2E) startRunAsync(wf *orkstackv1.Orkflow, plan engine.RunPlan, sealed bool) (string, *payloadcrypt.Scope, client.WorkflowRun) {
	t := s.t
	t.Helper()
	runID := engine.NewRunID()
	wf.Namespace = "default"
	input, err := structpbStruct(map[string]any{"who": engine.Canary})
	must.OK(t, err)
	memo := engine.RunStartMemo(wf, plan)
	scope := payloadcrypt.Unsealed()
	if sealed {
		tree, field, err := payloadcrypt.NewRunTree(s.ctx, s.data, s.ek, "default", "ns_default", runID)
		must.OK(t, err)
		memo[payloadcrypt.MemoField] = field
		scope = payloadcrypt.NewScope(tree, payloadcrypt.RunContext(runID))
		s.tasks.mu.Lock()
		s.tasks.byID[runID] = tree
		s.tasks.mu.Unlock()
	}
	terminateAll(t, s.plain, runID)
	run, err := s.temporal.ExecuteWorkflow(s.ctx, client.StartWorkflowOptions{ID: runID, TaskQueue: s.runQueue, Memo: memo},
		engine.RunWorkflowType, payloadcrypt.Seal(scope, runID), payloadcrypt.Seal(scope, wf),
		payloadcrypt.Seal(scope, &orkstackv1.Payload{Data: input}), payloadcrypt.Seal(scope, plan))
	must.OKf(t, err, "start run %s", runID)
	return runID, scope, run
}

// awaitSwitch waits until runID has carried on from its first execution,
// first, into a new history.
func (s *sealedE2E) awaitSwitch(runID, first string) {
	t := s.t
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		info := s.describe(runID).GetWorkflowExecutionInfo()
		if info.GetExecution().GetRunId() != first {
			return
		}
		if info.GetCloseTime() != nil {
			t.Fatalf("run %s ended %v before it carried on", runID, info.GetStatus())
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s never carried on", runID)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// quotesOfChain is quotes over every execution of runID, the earlier ones
// found from each start's predecessor.
func (s *sealedE2E) quotesOfChain(runID string) []string {
	t := s.t
	t.Helper()
	found := s.quotes(runID)
	execution := s.describe(runID).GetWorkflowExecutionInfo().GetExecution().GetRunId()
	for hops := 0; execution != ""; hops++ {
		if hops > 16 {
			t.Fatalf("run %s: more executions than this test makes", runID)
		}
		events := s.plain.GetWorkflowHistory(s.ctx, runID, execution, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		if !events.HasNext() {
			break
		}
		start, err := events.Next()
		must.OKf(t, err, "start of %s/%s", runID, execution)
		previous := start.GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId()
		if previous == "" {
			break
		}
		found = append(found, s.quotesOf(runID, previous)...)
		execution = previous
	}
	return found
}
