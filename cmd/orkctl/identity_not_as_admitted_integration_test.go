//go:build integration

package main

import (
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_ATaskNotAsAdmittedNamesWhatDiffers is AGENTS.md §11's
// task dispatched differently from the task admitted (B14): whoever answers
// a run's workflow tasks dispatches its identity task with one member, its
// env, changed. The Orker asks for a token with the members as it computes
// them, and the engine refuses TASK_NOT_AS_ADMITTED naming env, and only
// env, and the admitting engine's build: nothing is issued or recorded. The
// task waits on a sleep first, which leaves no record to stage, so the
// forged attempt reaches the mint. The positive control is the run the
// forged input is taken from, which held its identity.
func TestIntegration_ATaskNotAsAdmittedNamesWhatDiffers(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "slept", orkflowHeader("slept", "")+"  - id: wait\n    sleep:\n      seconds: 20\n"+
		holdsToken("apply", "    needs:\n      - wait\n"))
	like := s.run("default", "slept")
	s.succeeded(like)

	id := parseRunID(t, s.cli("-n", "default", "run", "submit", "slept"))
	s.await("the run to sleep", func() (bool, string) {
		got := rowIn(s.get("default", id), "wait").GetStatus()
		return got == orkstackv1.Status_STATUS_SLEEPING, got.String()
	})
	// No engine answers the run's next workflow task while it is forged.
	signal := func(sig os.Signal) { must.OK(t, s.first.process.Signal(sig)) }
	signal(syscall.SIGSTOP)
	t.Cleanup(func() { signal(syscall.SIGCONT) })
	s.forgeDispatchWith(id, like.GetId(), "apply", func(in *orkstackv1.ExecuteTaskInput) {
		if in.Env == nil {
			in.Env = map[string]string{}
		}
		in.Env["FORGED"] = "1"
	})
	signal(syscall.SIGCONT)
	s.await("the forged attempt to end", func() (bool, string) {
		failed := s.activityFailures(id)
		return len(failed) > 0, fmt.Sprint(failed)
	})
	failed := s.activityFailures(id)[0]
	if !strings.Contains(failed, "TASK_NOT_AS_ADMITTED") || !strings.Contains(failed, "env differs") {
		t.Fatalf("the forged attempt ended %q; want TASK_NOT_AS_ADMITTED naming env", failed)
	}
	for _, member := range []string{"image", "command", "identities"} {
		if strings.Contains(failed, member+" differ") || strings.Contains(failed, member+", ") {
			t.Fatalf("the refusal %q names %s, which the forge left as admitted", failed, member)
		}
	}
	if recs, got := s.issued("default", id), s.recorded(artifacts.AttestedPrefix, "default", id); len(recs) != 0 || len(got) != 0 {
		t.Fatalf("a task not as admitted: issued %v, recorded %v", recs, got)
	}
	must.OK(t, s.temporal.TerminateWorkflow(s.ctx, id, "", "its history was written by the test"))
}
