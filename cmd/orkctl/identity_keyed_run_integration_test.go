//go:build integration

package main

import (
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// keyedTTL is the stack's claim TTL: seconds, so each run below outlives it.
const keyedTTL = 10 * time.Second

// TestIntegration_AKeyedRunNoClockEnds is AGENTS.md §11's run submitted under
// a key that carries on into a new history, or that is reset on the cluster,
// and completes: nothing in a run reads a clock against its submission
// (proof-plan "the false-positive twin"). Each run outlives its key's TTL,
// set to seconds, and holds an identity after that. (controls: the switch to
// a new execution, and the reset's new execution, are each observed before
// the identity task runs; while the key is bound it answers with the run.)
//
// The plan's third case, a run whose first workflow task is held back for
// minutes, is not here: every engine that can take a submission runs
// workers, so nothing on main holds that task back reliably.
func TestIntegration_AKeyedRunNoClockEnds(t *testing.T) {
	s := newIdentityStack(t, "ORK_IDEMPOTENCY_TTL="+keyedTTL.String(), "ORK_CONTINUATION_EVENTS=300")
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	// The closures fail the subtest that calls them: s.t is set to it.
	execution := func(id string) string {
		d, err := describeExecution(s.temporal, s.ctx, id, "")
		must.OK(s.t, err)
		return d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	}
	submit := func(name, key string) string {
		return parseRunID(s.t, s.cli("-n", "default", "run", "submit", name, "--idempotency-key", key))
	}
	// answered: a retry under key while it is bound (within its TTL) is
	// answered with its run. Past the TTL a key is free (docs/LIMITATIONS.md).
	answered := func(name, key, id string) {
		if again := submit(name, key); again != id {
			s.t.Fatalf("a retry under %s within its TTL was answered with %s, not its run %s", key, again, id)
		}
	}

	t.Run("it carries on into a new history", func(t *testing.T) {
		s.t = t
		// A fan-out of 60 items fills a generation of 300 events, and the
		// run carries on while it sleeps, before its identity task.
		s.create("default", "carried", orkflowHeader("carried", "")+`  - id: list
    uses: json
    network: none
    with:
      op: query
      null_input: true
      filter: '[range(60) | tostring]'
  - id: spread
    uses: json
    network: none
    needs:
      - list
    each:
      over: '{{ .tasks.list.output.result }}'
      as: part
      max_items: 60
    with:
      op: query
      null_input: true
      filter: '1'
  - id: pause
    needs:
      - spread
    sleep:
      seconds: 20
`+holdsToken("held", "    needs:\n      - pause\n"))
		started := time.Now()
		id := submit("carried", "keyed-carried")
		answered("carried", "keyed-carried", id)
		first := execution(id)
		s.await("the keyed run to carry on while it sleeps", func() (bool, string) {
			run := s.get("default", id)
			if got := rowIn(run, "held").GetStatus(); got != orkstackv1.Status_STATUS_PENDING && got != orkstackv1.Status_STATUS_UNSPECIFIED {
				t.Fatalf("the identity task is %v before the run carried on", got)
			}
			pause := rowIn(run, "pause").GetStatus()
			return pause == orkstackv1.Status_STATUS_SLEEPING && execution(id) != first, pause.String()
		})
		s.try("-n", "default", "run", "watch", id)
		s.succeeded(s.get("default", id))
		if elapsed := time.Since(started); elapsed <= keyedTTL {
			t.Fatalf("the run took %v, within its key's TTL %v: the TTL never passed", elapsed, keyedTTL)
		}
		if c := s.claims("default", id, "held", "claims.txt"); c["ork_run_id"] != id {
			t.Fatalf("the identity task used a token of %v", c["ork_run_id"])
		}
	})

	t.Run("it is reset on the cluster to its first task", func(t *testing.T) {
		s.t = t
		s.create("default", "reset", orkflowHeader("reset", "")+`  - id: pause
    sleep:
      seconds: 30
`+holdsToken("held", "    needs:\n      - pause\n"))
		started := time.Now()
		id := submit("reset", "keyed-reset")
		answered("reset", "keyed-reset", id)
		s.await("the keyed run to sleep", func() (bool, string) {
			got := rowIn(s.get("default", id), "pause").GetStatus()
			return got == orkstackv1.Status_STATUS_SLEEPING, got.String()
		})
		// Reset to the first workflow task, while the identity task has not
		// run: a reset gains no identity slot, so it must be the task's
		// first attempt that holds one.
		first := execution(id)
		var finish int64
		for _, e := range s.historyOf(id) {
			if e.GetEventType() == enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
				finish = e.GetEventId()
				break
			}
		}
		if finish == 0 {
			t.Fatal("the run's history holds no completed workflow task")
		}
		_, err := s.temporal.WorkflowService().ResetWorkflowExecution(s.ctx, &workflowservice.ResetWorkflowExecutionRequest{
			Namespace:                 s.namespace,
			WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: id, RunId: first},
			Reason:                    "AGENTS.md §11: a keyed run reset on the cluster to its first task",
			WorkflowTaskFinishEventId: finish,
			RequestId:                 "keyed-reset-" + first,
		})
		must.OKf(t, err, "reset %s to its first workflow task", id)
		s.await("the reset run's new execution", func() (bool, string) {
			got := execution(id)
			return got != first, got
		})
		s.try("-n", "default", "run", "watch", id)
		run := s.get("default", id)
		s.succeeded(run)
		if elapsed := time.Since(started); elapsed <= keyedTTL {
			t.Fatalf("the run took %v, within its key's TTL %v: the TTL never passed", elapsed, keyedTTL)
		}
		if c := s.claims("default", id, "held", "claims.txt"); c["ork_run_id"] != id {
			t.Fatalf("the identity task used a token of %v", c["ork_run_id"])
		}
		if issued := s.issued("default", id); len(issued) != 1 || !strings.EqualFold(issued[0].GetTaskId(), "held") {
			t.Fatalf("the engine issued %v; want one token, to held", issued)
		}
	})
}
