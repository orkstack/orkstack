//go:build integration

package main

import (
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// TestIntegration_EventSources_CreateUpdateResumeAndRoom is slice 8's second
// batch of events spec 11 §4's rows on one eventSourceStack (two source hosts
// of two instances each, pool main; a third may serve the spare pool):
// CreateWaitsAndShowsTheFirstCheck, UpdateToABrokenConfigKeepsTheSourceRunning,
// ResumeAlwaysStartsInstances, NoSourceHostIsStartingNotAnError and
// HostFullSaysFull, in that order, each source deleted when its row is done so
// the next has the pool's room.
func TestIntegration_EventSources_CreateUpdateResumeAndRoom(t *testing.T) {
	s := newEventSourceStack(t, "batch2", sourceStackSpec{})
	s.ApplyEcho("on-message")
	accepted := func(id string) func(*orkstackv1.Receipt) bool {
		return func(r *orkstackv1.Receipt) bool {
			return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED && r.GetMessageId() == "dir:"+id
		}
	}

	t.Run("CreateWaitsAndShowsTheFirstCheck", func(t *testing.T) {
		stdout, stderr, code := s.SourceCLI("create", "steady", "on-message", "instances: 1\n")
		if code != 0 || !strings.Contains(stdout, "revision 1 runs: 1 instance ready.") {
			t.Fatalf("create: exit %d\n%s%s; want it to wait and say revision 1 runs", code, stdout, stderr)
		}
	})

	t.Run("UpdateToABrokenConfigKeepsTheSourceRunning", func(t *testing.T) {
		id := s.Source("steady").GetEventSource().GetId()
		old := s.AwaitContainers(id, 1)[0]
		stdout, stderr, code := s.SourceCLI("update", "steady", "on-message", sourcestack.BehaviourKeys(1, "fatal"))
		if code == 0 || !strings.Contains(stdout+stderr, "revision 2 could not be applied") || !strings.Contains(stdout+stderr, "revision 1 is still running") {
			t.Fatalf("update: exit %d\n%s%s; want revision 2 refused and revision 1 running", code, stdout, stderr)
		}
		st := s.Source("steady").GetStatus()
		if st.GetFailedRevision().GetRevision() != 2 || st.GetAppliedRevision() != 1 || st.GetFailedRevision().GetReason() == "" {
			t.Fatalf("status %v; want revision 2 failed with its reason and revision 1 applied", st)
		}
		// What was running consumes still: the old container, the one that
		// takes the message, starts its run.
		if rows := s.AwaitContainers(id, 1); rows[0].ID != old.ID {
			t.Fatalf("the container that runs is %s, not the old %s", rows[0].ID, old.ID)
		}
		s.Publish(old, "u1", "still here")
		s.AwaitReceipt("steady", "u1 accepted by the old revision", accepted("u1"))
	})

	t.Run("ResumeAlwaysStartsInstances", func(t *testing.T) {
		stdout, stderr, code := s.SourceCLI("create", "broken", "on-message", sourcestack.BehaviourKeys(1, "fatal"))
		if code != 0 {
			t.Fatalf("create: exit %d\n%s%s", code, stdout, stderr)
		}
		id := s.Source("broken").GetEventSource().GetId()
		paused := s.AwaitState("broken", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED).GetEventSource().GetPause()
		if paused.GetCause() != orkstackv1.PauseCause_PAUSE_CAUSE_ENGINE || paused.GetCode() != "EVENT_SOURCE_INSTANCE_FAILED" {
			t.Fatalf("pause %v; want the engine's, EVENT_SOURCE_INSTANCE_FAILED", paused)
		}
		s.AwaitContainers(id, 0)
		// A resume starts the instances whatever paused it: here they fail
		// again, but only after a container was started for them. That
		// container says it is fatal right after its first ready status and
		// may be gone before a poll of the running ones sees it, so the
		// runtime's own record of the start is what is read.
		resumed := time.Now()
		s.MustCLI("event-source", "resume", "broken")
		s.AwaitContainerStarted(id, resumed)
		s.MustCLI("event-source", "delete", "broken")
		s.MustCLI("event-source", "delete", "steady")
		s.AwaitContainers(id, 0)
	})

	t.Run("NoSourceHostIsStartingNotAnError", func(t *testing.T) {
		stdout, stderr, code := s.SourceCLI("create", "spare", "on-message", sourcestack.PoolKeys(1, sourcestack.SparePool), "--no-wait")
		if code != 0 {
			t.Fatalf("a source on a pool with no source host is accepted: exit %d\n%s%s", code, stdout, stderr)
		}
		id := s.Source("spare").GetEventSource().GetId()
		s.Await("spare reads STARTING, SOURCE_HOST_UNAVAILABLE", func() (bool, string) {
			st := s.Source("spare").GetStatus()
			return st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING && st.GetReason() == "SOURCE_HOST_UNAVAILABLE", st.String()
		})
		if n := len(s.Containers(id)); n != 0 {
			t.Fatalf("a source with no host has %d containers", n)
		}
		// A host that starts in that pool picks it up.
		s.AddOrker(sourcestack.OrkerSpec{Name: "orker-spare", Pool: sourcestack.SparePool})
		s.AwaitContainers(id, 1)
		s.AwaitState("spare", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
	})

	t.Run("HostFullSaysFull", func(t *testing.T) {
		wide := s.CreateSource("wide", "on-message", "instances: 4\n")
		s.AwaitContainers(wide, 4)
		stdout, stderr, code := s.SourceCLI("create", "extra", "on-message", "instances: 1\n", "--no-wait")
		if code != 0 {
			t.Fatalf("a source on a full pool is accepted: exit %d\n%s%s", code, stdout, stderr)
		}
		extra := s.Source("extra").GetEventSource().GetId()
		s.Await("extra reads STARTING, SOURCE_HOST_FULL", func() (bool, string) {
			st := s.Source("extra").GetStatus()
			return st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING && st.GetReason() == "SOURCE_HOST_FULL", st.String()
		})
		if n := len(s.Containers(extra)); n != 0 {
			t.Fatalf("a source on a full pool has %d containers", n)
		}
		// Room made is taken.
		s.MustCLI("event-source", "delete", "wide")
		s.AwaitContainers(extra, 1)
	})
}
