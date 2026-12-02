//go:build integration

package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// TestIntegration_IdentityRecordsVisibilityDelay is the proof plan's "One rule
// for a miss" (§3.6, architect MEDIUM-6), its first half, on real ork, orker
// and the store: the store keeps each record the engine wrote out of sight of
// a reader's first ask for less than the reader's two seconds, at each reader
// in turn, and each misses on its first ask, finds the record on a later one
// and ends nothing.
//
// The plan's six readers, as the code has them:
//   - "an adoption": the run's read of an await's resolution when told;
//   - "a deadline's read": the same read, at the await's deadline;
//   - "a collect" and "a child's outputs": one reader, the parent's read of
//     its child's outputs record (outputs.json) when it records the composed
//     task's values;
//   - "a mint" and "a commit": the follows check's read of a needed task's
//     record, at the attempt's token and at its commit; a mint of a composed
//     task's values is read too.
//
// No reader reads a container task's own record when the task ends: the run
// takes its result from the attempt's answer.
func TestIntegration_IdentityRecordsVisibilityDelay(t *testing.T) {
	s := newIdentityStack(t)
	faults := newRecordFaults(s.store)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	gate := "  - id: approval\n    await:\n      timeout_seconds: 900\n"
	// build's record is read by apply's mint and apply's commit, each its own
	// episode: apply runs long enough for its commit's read to come long
	// after its mint's.
	s.create("default", "readers", orkflowHeader("readers", "")+
		"  - id: build\n    uses: shell\n    with:\n      op: script\n      interpreter: sh\n      script: |\n        true\n"+
		"  - id: approval\n    needs:\n      - build\n    await:\n      timeout_seconds: 900\n"+
		holdsToken("apply", "    needs:\n      - build\n      - approval\n", `sleep 15`))
	s.create("default", "inner", orkflowHeader("inner", "outputs:\n  who: '{{ .tasks.approval.output.approver }}'\n")+gate)
	s.create("default", "outer", orkflowHeader("outer", "")+"  - id: ask\n    uses: orkflow:inner@1\n"+
		holdsToken("apply", "    needs:\n      - ask\n", `true`))
	s.guarded("soon", 150)
	// saw fails unless a reader's episodes each missed their first ask, the
	// store's hiding, and then read the record: a store that hid nothing
	// passes no reader.
	saw := func(t *testing.T, reader, run, prefix string, want int) {
		t.Helper()
		missed, found := faults.episodes(run, prefix)
		if missed < want || found < missed {
			t.Fatalf("%s: %d episodes missed their first ask and %d then read the record; want at least %d, each read", reader, missed, found, want)
		}
		t.Logf("%s: %d episodes missed their first ask, and each then read the record", reader, missed)
	}
	quiet := func(id string, run *orkstackv1.Run) {
		t.Helper()
		said := fmt.Sprint(run.GetError(), run.GetTaskRuns())
		if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || strings.Contains(said, "NOT_RECORDED") ||
			strings.Contains(said, "not on record") || strings.Contains(said, "AWAIT_TIMED_OUT") || strings.Contains(said, "UNAVAILABLE") {
			t.Fatalf("run %s ended %v: %s", id, run.GetStatus(), said)
		}
	}

	// The deadline's read: the run's own reads are refused until it gives
	// them up, so the record is first read at the deadline.
	late := s.awaiting("soon")
	faults.set(func() { faults.armed[late] = true })
	s.approve(late, "late")
	refused := faults.refusedReads(late)
	s.await("the run told to give its own read up", func() (bool, string) { return faults.quietPast(late, refused) })
	deadline := rowIn(s.get("default", late), "approval").GetAwait().GetDeadline().AsTime()
	if !time.Now().Before(deadline.Add(-10 * time.Second)) {
		t.Fatalf("the deadline is at %s, too near for the test: this host is too slow for what it proves", deadline)
	}
	faults.set(func() {
		delete(faults.armed, late)
		delete(faults.down, late)
		faults.hide, faults.hideQuiet = 1500*time.Millisecond, 5*time.Second
	})

	readers := parseRunID(t, s.cli("-n", "default", "run", "submit", "readers"))
	s.await("readers' approval to be awaited", func() (bool, string) {
		got := rowIn(s.get("default", readers), "approval").GetStatus()
		return got == orkstackv1.Status_STATUS_AWAITING, got.String()
	})
	s.approve(readers, "readers")

	outer := parseRunID(t, s.cli("-n", "default", "run", "submit", "outer"))
	var child string
	s.await("the child's approval to be awaited", func() (bool, string) {
		if child = rowIn(s.get("default", outer), "ask").GetChild().GetRunId(); child == "" {
			return false, "no child run"
		}
		got := rowIn(s.get("default", child), "approval").GetStatus()
		return got == orkstackv1.Status_STATUS_AWAITING, got.String()
	})
	s.approve(child, "dana")

	t.Run("a mint and a commit of one record, and an adoption", func(t *testing.T) {
		s.t = t
		quiet(readers, s.ended(readers))
		saw(t, "the mint and the commit of build's record", readers, "build/", 2)
		saw(t, "the adoption", readers, "approval/", 1)
	})
	t.Run("the collect of a composed task, and a mint of its values", func(t *testing.T) {
		s.t = t
		quiet(outer, s.ended(outer))
		saw(t, "the parent's read of its child's outputs", child, "outputs.json", 1)
		saw(t, "apply's mint of the composed task's values", outer, "ask/", 1)
	})
	t.Run("a deadline's read", func(t *testing.T) {
		s.t = t
		s.approvedBy(late, "late")
		saw(t, "the deadline's read", late, "approval/", 1)
		s.onlyTimers(late, 150*time.Second)
	})
}

// TestIntegration_IdentityRecordsVisibilityPastTheSecondAsk is "One rule for
// a miss", its second half: the store keeps one reader's record out of sight
// for six seconds, longer than the reader's second ask two seconds after its
// first, in a run of that reader alone, and the reader ends as its table
// says: a mint or a commit refuses REQUIRED_RESULT_NOT_RECORDED, an adoption
// leaves the await open with RESOLUTION_NOT_RECORDED, a deadline's read times
// the await out, the collect of a composed task fails
// CHILD_VALUES_NOT_RECORDED, and a mint of its values refuses
// REQUIRED_RESULT_NOT_RECORDED.
func TestIntegration_IdentityRecordsVisibilityPastTheSecondAsk(t *testing.T) {
	const long = 6 * time.Second
	s := newIdentityStack(t)
	faults := newRecordFaults(s.store)
	faults.set(func() { faults.hideQuiet = 5 * time.Second })
	hideLong := func(run, prefix string) {
		faults.set(func() { faults.hideRules[run] = map[string]time.Duration{prefix: long} })
	}
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	build := "  - id: build\n    uses: shell\n    with:\n      op: script\n      interpreter: sh\n      script: |\n        true\n"
	s.create("default", "minted", orkflowHeader("minted", "")+build+holdsToken("apply", "    needs:\n      - build\n", `true`))
	s.create("default", "committed", orkflowHeader("committed", "")+build+holdsToken("apply", "    needs:\n      - build\n", `sleep 20`))
	s.create("default", "inner", orkflowHeader("inner", "outputs:\n  who: '{{ .tasks.approval.output.approver }}'\n")+
		"  - id: approval\n    await:\n      timeout_seconds: 900\n")
	s.create("default", "outer", orkflowHeader("outer", "")+"  - id: ask\n    uses: orkflow:inner@1\n"+
		holdsToken("apply", "    needs:\n      - ask\n", `true`))
	s.guarded("soon", 150)
	failedWith := func(t *testing.T, id, task, code string) {
		t.Helper()
		run := s.ended(id)
		if got := rowIn(run, task).GetError().GetCode(); run.GetStatus() != orkstackv1.Status_STATUS_FAILED || got != code {
			t.Fatalf("run %s ended %v, its task %s %q; want failed %s", id, run.GetStatus(), task, got, code)
		}
	}
	childOf := func(outer string) string {
		var child string
		s.await("the child's approval to be awaited", func() (bool, string) {
			if child = rowIn(s.get("default", outer), "ask").GetChild().GetRunId(); child == "" {
				return false, "no child run"
			}
			got := rowIn(s.get("default", child), "approval").GetStatus()
			return got == orkstackv1.Status_STATUS_AWAITING, got.String()
		})
		return child
	}

	// The await's runs first: its deadline runs while the rest of the test does.
	late := s.awaiting("soon")
	hideLong(late, "approval/")
	s.approve(late, "late")
	// The adoption, while the run is open: the run told reads the record,
	// the store hides it past the second ask two seconds on, and the run
	// answers RESOLUTION_NOT_RECORDED and leaves the await open. The run's
	// events are read as far as they go, never waiting for its end.
	v := newViewer(t, s)
	s.await("the run to answer that the adoption found no record", func() (bool, string) {
		events, err := v.eventsSoFar(s.ctx, late)
		if err != nil {
			return false, err.Error()
		}
		return strings.Contains(events, "RESOLUTION_NOT_RECORDED"), "no RESOLUTION_NOT_RECORDED event yet"
	})
	if missed, _ := faults.episodes(late, "approval/"); missed < 1 {
		t.Fatal("the run said it found no record, and the store hid none from it")
	}
	if got := rowIn(s.get("default", late), "approval").GetStatus(); got != orkstackv1.Status_STATUS_AWAITING {
		t.Fatalf("after an adoption that found no record, the approval is %v", got)
	}

	minted := parseRunID(t, s.cli("-n", "default", "run", "submit", "minted"))
	hideLong(minted, "build/")
	committed := parseRunID(t, s.cli("-n", "default", "run", "submit", "committed"))
	s.await("committed's apply to be running, past its mint", func() (bool, string) {
		got := rowIn(s.get("default", committed), "apply").GetStatus()
		return got == orkstackv1.Status_STATUS_RUNNING, got.String()
	})
	hideLong(committed, "build/")

	t.Run("a mint", func(t *testing.T) {
		s.t = t
		failedWith(t, minted, "apply", "REQUIRED_RESULT_NOT_RECORDED")
	})
	t.Run("a commit", func(t *testing.T) {
		s.t = t
		failedWith(t, committed, "apply", "REQUIRED_RESULT_NOT_RECORDED")
	})
	t.Run("the collect of a composed task", func(t *testing.T) {
		s.t = t
		outer := parseRunID(t, s.cli("-n", "default", "run", "submit", "outer"))
		child := childOf(outer)
		// The hide is armed before the child ends: a child writes its
		// outputs record create-only and reads it back only on a repeat
		// (identity.RecordOutputs), so the only reader it meets is the
		// parent's collect, which reads as soon as the child closes.
		hideLong(child, "outputs.json")
		s.approve(child, "dana")
		failedWith(t, outer, "ask", engine.ChildValuesNotRecordedCode)
		// The ending is the parent's: the child recorded its outputs and
		// succeeded.
		if got := s.ended(child).GetStatus(); got != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("the child ended %v; the case proves the parent's collect only over a child that succeeded", got)
		}
	})
	t.Run("a mint of a composed task's values", func(t *testing.T) {
		s.t = t
		outer := parseRunID(t, s.cli("-n", "default", "run", "submit", "outer"))
		child := childOf(outer)
		hideLong(outer, "ask/")
		s.approve(child, "dana")
		failedWith(t, outer, "apply", "REQUIRED_RESULT_NOT_RECORDED")
	})
	t.Run("an adoption, and then the deadline's read", func(t *testing.T) {
		s.t = t
		failedWith(t, late, "approval", "AWAIT_TIMED_OUT")
		if !strings.Contains(s.events(late), "RESOLUTION_NOT_RECORDED") {
			t.Fatal("the adoption that found no record left no RESOLUTION_NOT_RECORDED event")
		}
	})
}

// eventsSoFar is run's events from its first, as far as the stream has
// them within two seconds: the replay of what is recorded, never a wait
// for the run's end.
func (v *viewer) eventsSoFar(ctx context.Context, run string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req := connect.NewRequest(&orkstackv1.StreamEventsRequest{Namespace: "default", RunId: run})
	req.Header().Set("Authorization", "Bearer "+v.token)
	stream, err := v.runs.StreamEvents(ctx, req)
	if err != nil {
		return "", err
	}
	defer stream.Close()
	var b strings.Builder
	for stream.Receive() {
		e := stream.Msg()
		fmt.Fprintf(&b, "%s %s %s\n", e.GetType(), e.GetTaskId(), e.GetMessage())
	}
	if err := stream.Err(); err != nil && ctx.Err() == nil {
		return "", err
	}
	return b.String(), nil
}
