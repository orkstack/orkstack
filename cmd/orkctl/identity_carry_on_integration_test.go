//go:build integration

package main

import (
	"slices"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_IdentityRunCarriesOnBetweenItsIdentityTasks is AGENTS.md
// §11's run that carries on between two tasks that hold identities: the
// first task's token and result are taken in one generation, the run carries
// on while it sleeps, and the second task's in the next. Each attempt gets a
// token of its own naming the one run, both results are the engine's, and
// the run's events are one contiguous stream. The positive control is the
// switch itself, observed before the second task starts.
func TestIntegration_IdentityRunCarriesOnBetweenItsIdentityTasks(t *testing.T) {
	// A generation is short enough that a fan-out of 60 items fills one.
	s := newIdentityStack(t, "ORK_CONTINUATION_EVENTS=300")
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "relay", orkflowHeader("relay", "")+holdsToken("first", "")+`  - id: list
    uses: json
    network: none
    needs:
      - first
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
`+holdsToken("second", "    needs:\n      - pause\n"))

	id := parseRunID(t, s.cli("-n", "default", "run", "submit", "relay"))
	execution := func() string {
		d, err := describeExecution(s.temporal, s.ctx, id, "")
		must.OK(t, err)
		return d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	}
	first := execution()
	// The run carries on after the first identity task and before the
	// second: while it sleeps, nothing of it is in flight.
	s.await("the run to carry on while it sleeps, after its first identity task", func() (bool, string) {
		run := s.get("default", id)
		got := rowIn(run, "first").GetStatus()
		pause, second := rowIn(run, "pause").GetStatus(), rowIn(run, "second").GetStatus()
		if second != orkstackv1.Status_STATUS_PENDING && second != orkstackv1.Status_STATUS_UNSPECIFIED {
			t.Fatalf("the second identity task is %v before the run carried on", second)
		}
		return got == orkstackv1.Status_STATUS_SUCCEEDED && pause == orkstackv1.Status_STATUS_SLEEPING && execution() != first,
			got.String() + " " + pause.String()
	})
	s.try("-n", "default", "run", "watch", id)
	s.succeeded(s.get("default", id))

	a, b := s.claims("default", id, "first", "claims.txt"), s.claims("default", id, "second", "claims.txt")
	if a["ork_run_id"] != id || b["ork_run_id"] != id || a["jti"] == b["jti"] {
		t.Fatalf("the tokens claim %v and %v; want two tokens of run %s", a, b, id)
	}
	tasks := map[string]bool{}
	for _, rec := range s.issued("default", id) {
		if len(rec.GetTokens()) != 1 {
			t.Fatalf("issued %v; want one token an attempt", rec)
		}
		tasks[rec.GetTaskId()] = true
	}
	if len(tasks) != 2 || !tasks["first"] || !tasks["second"] {
		t.Fatalf("tokens were issued to %v; want first and second, once each", tasks)
	}
	got := s.recorded(artifacts.AttestedPrefix, "default", id)
	for _, want := range []string{"first/commit.json", "second/commit.json"} {
		if !slices.Contains(got, want) {
			t.Fatalf("the engine recorded %v; want %s among them", got, want)
		}
	}
	for i, seq := range jsonSequences(t, s.events(id)) {
		if seq != int64(i+1) {
			t.Fatalf("event %d of the run is numbered %d", i+1, seq)
		}
	}
}
