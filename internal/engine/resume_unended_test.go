package engine

import (
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// unended makes f's base one that closed FAILED with no ending of its own
// (E85-14, E85-17): its close's code is whatever the close said, and it is
// resumed with the header's Resume, no task chosen.
func unended(f *planFixture, code string) {
	f.in.Class = ResumeBaseUnended
	f.in.Base.Status = sFail
	f.in.Base.Error = &orkstackv1.Error{Code: code}
	f.in.Facts.OpenPins = map[string]bool{}
	f.in.Action, f.in.FromTask = ResumeActionResume, ""
}

// TestResumePlan_UnendedRows: a base that could not store its last state
// stopped mid-run. A row it had not ended is judged by its commit when the
// base dispatched it (adopted when one verifies, run again when not), a
// pin open at its end runs again whole, and what follows them runs again;
// an await waits again. No task need be chosen, whatever its close's code.
func TestResumePlan_UnendedRows(t *testing.T) {
	a, b := ptask("a"), ptask("b")
	a.Pin, b.Pin = "p", "p"
	f := newPlan([]*orkstackv1.Task{
		ptask("late"), ptask("lost"), ptask("queued"), a, b, awaitTask("w"), ptask("tail", "late"), ptask("next", "lost"),
	}, prow("late", sRun), prow("lost", sRun), prow("queued", sPend),
		prow("a", sOK), prow("b", sRun), prow("w", sWait), prow("tail", sPend), prow("next", sPend))
	unended(f, "RUN_STATE_UNWRITABLE")
	f.in.Facts.Dispatched = map[ResumeUnit]bool{
		nodeUnit("late"): true, nodeUnit("lost"): true, nodeUnit("b"): true,
	}
	f.in.Facts.OpenPins = map[string]bool{"p": true}
	f.in.Evidence.Kept[nodeUnit("late")] = KeptValid
	f.in.Evidence.Kept[nodeUnit("lost")] = KeptGone
	f.in.Evidence.Kept[nodeUnit("b")] = KeptValid
	p := f.plan(t)
	if u := unitOf(t, p, "late", -1); u.InRerunSet || u.Disposition != DispositionAdopt || u.Detail != lateCommitDetail {
		t.Errorf("late = %+v, want adopted by its commit", u)
	}
	for _, id := range []string{"lost", "queued", "tail", "next"} {
		if u := unitOf(t, p, id, -1); !u.InRerunSet {
			t.Errorf("%s = %+v, want run again", id, u)
		}
	}
	for _, m := range []string{"a", "b"} {
		if u := unitOf(t, p, m, -1); !u.InRerunSet {
			t.Errorf("open pin member %s = %+v, want run again", m, u)
		}
	}
	if u := unitOf(t, p, "w", -1); u.Disposition != DispositionWait {
		t.Errorf("w = %+v, want waiting again", u)
	}
}

// TestResumePlan_UnendedWhileFailing: a base that was already failing when
// its state could not be stored runs its failed task again, and what had
// not ended with it.
func TestResumePlan_UnendedWhileFailing(t *testing.T) {
	f := newPlan([]*orkstackv1.Task{ptask("x"), ptask("handler", "x"), ptask("ok")},
		prow("x", sFail), prow("handler", sPend), prow("ok", sOK))
	unended(f, "RUN_FAILED")
	p := f.plan(t)
	if u := unitOf(t, p, "x", -1); !u.InRerunSet || u.Category != CategoryRerunFailed {
		t.Errorf("x = %+v, want run again as failed", u)
	}
	if u := unitOf(t, p, "handler", -1); !u.InRerunSet {
		t.Errorf("handler = %+v, want run again", u)
	}
	if u := unitOf(t, p, "ok", -1); u.InRerunSet {
		t.Errorf("ok = %+v, want kept", u)
	}
}

// TestResumePlan_UnendedWithNothingLeftToRun: a base whose every task had
// ended, and none failed, failed only to save its state: nothing reruns, and
// it is refused for good, saying so.
func TestResumePlan_UnendedWithNothingLeftToRun(t *testing.T) {
	f := newPlan([]*orkstackv1.Task{ptask("a"), ptask("b", "a")}, prow("a", sOK), prow("b", sOK))
	unended(f, "RUN_STATE_UNWRITABLE")
	r := f.refusal(t)
	if r.Code != RefuseNothingToResume || r.Class != RefusalPermanent {
		t.Fatalf("refusal = %+v, want NOTHING_TO_RESUME, permanent", r)
	}
}

// TestResumePlan_UnendedComposedTaskRunningAtItsEnd: a composed task whose
// child was open when the base ended is refused, naming why.
func TestResumePlan_UnendedComposedTaskRunningAtItsEnd(t *testing.T) {
	f := newPlan([]*orkstackv1.Task{composedTask("c"), ptask("x")}, prow("c", sRun), prow("x", sOK))
	unended(f, "RUN_STATE_UNWRITABLE")
	f.in.Evidence.Kept[nodeUnit("c")] = KeptGone
	r := f.refusal(t)
	if r.Code != RefuseComposedTask || r.Cause != string(ComposedRunningAtRunEnd) {
		t.Fatalf("refusal = %+v, want COMPOSED_TASK %s", r, ComposedRunningAtRunEnd)
	}
}

// TestRefuseResumeState_Unended: only a failed base can have ended with no
// ending of its own; the cluster closed it failed.
func TestRefuseResumeState_Unended(t *testing.T) {
	if r := RefuseResumeState(&orkstackv1.Run{Id: "r", Status: sFail}, ResumeBaseUnended); r != nil {
		t.Fatalf("a failed base was refused: %+v", r)
	}
	for _, s := range []orkstackv1.Status{sOK, sCanc, sRun} {
		if r := RefuseResumeState(&orkstackv1.Run{Id: "r", Status: s}, ResumeBaseUnended); r == nil || r.Code != RefuseStateNotResumable {
			t.Errorf("%s: refusal = %+v, want STATE_NOT_RESUMABLE", s, r)
		}
	}
	if ResumeBaseUnended.ClosedAs() != ResumeBaseFailed.ClosedAs() {
		t.Error("an unended base is not closed failed")
	}
}

// TestScanResumeBase_SaysWhetherItEndedItself: a base whose history
// schedules the publish of its terminal event ended itself; one that closed
// failed with none, because its last state could not be stored, did not.
func TestScanResumeBase_SaysWhetherItEndedItself(t *testing.T) {
	for name, tc := range map[string]struct {
		ending orkstackv1.EventType
		want   bool
	}{
		"its own ending":       {ending: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, want: true},
		"no ending of its own": {},
	} {
		t.Run(name, func(t *testing.T) {
			b := &historyBuilder{t: t}
			gen0Prefix(b)
			a := b.task("a", -1)
			b.publish(orkstackv1.EventType_EVENT_TYPE_TASK_STARTED, 3, "a")
			b.failed(a)
			b.publish(orkstackv1.EventType_EVENT_TYPE_TASK_FAILED, 4, "a")
			if tc.ending != orkstackv1.EventType_EVENT_TYPE_UNSPECIFIED {
				b.publish(tc.ending, 5, "")
			}
			b.closed()
			h, err := ScanResumeBase(b.events, nil)
			if err != nil {
				t.Fatal(err)
			}
			if h.EndedOwn != tc.want {
				t.Errorf("EndedOwn = %v, want %v", h.EndedOwn, tc.want)
			}
		})
	}
}

// TestResumePlan_UnendedAwaitAnsweredOnTime: an await of a base that ended
// with no ending of its own (its answer's record could not be read at its
// deadline, during the outage) is settled from the record when the answer
// was on record in time, and waits again when nobody answered.
func TestResumePlan_UnendedAwaitAnsweredOnTime(t *testing.T) {
	unread := &orkstackv1.Error{Code: ResolutionRecordUnavailableCode}
	f := newPlan([]*orkstackv1.Task{awaitTask("yes"), awaitTask("none"), ptask("after", "yes")},
		&orkstackv1.TaskRun{TaskId: "yes", Status: sFail, Error: unread},
		&orkstackv1.TaskRun{TaskId: "none", Status: sFail, Error: unread}, prow("after", sPend))
	unended(f, "RUN_FAILED")
	f.in.Evidence.Kept[nodeUnit("yes")] = KeptValid
	f.in.Evidence.Resolutions = map[string]ResolutionAnswer{"yes": {Completed: true}}
	// It never started: the base ended before the await it needs.
	delete(f.in.Facts.Dispatched, nodeUnit("after"))
	delete(f.in.Evidence.Kept, nodeUnit("after"))
	p := f.plan(t)
	if u := unitOf(t, p, "yes", -1); u.Disposition != DispositionSettle {
		t.Errorf("yes = %+v, want settled from its record", u)
	}
	if u := unitOf(t, p, "none", -1); u.Disposition != DispositionWait {
		t.Errorf("none = %+v, want waiting again", u)
	}
	if u := unitOf(t, p, "after", -1); !u.InRerunSet {
		t.Errorf("after = %+v, want run again", u)
	}
}

// TestResumePlan_UnendedWithNoOpenSetIsAnError: the API names the pins open
// at the base's end; a plan without them is the caller's mistake.
func TestResumePlan_UnendedWithNoOpenSetIsAnError(t *testing.T) {
	f := newPlan([]*orkstackv1.Task{ptask("a")}, prow("a", sRun))
	unended(f, "RUN_FAILED")
	f.in.Facts.OpenPins = nil
	if _, err := PlanResume(f.in); err == nil {
		t.Fatal("planned with no open pins")
	}
}
