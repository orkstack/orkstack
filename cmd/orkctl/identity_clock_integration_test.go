//go:build integration

package main

import (
	"strings"
	"testing"
	"time"
)

// TestIntegration_IdentityRecordsStoreClock is the proof plan's "The clock is
// the store's" (§3.6), its store half, on real ork and the store: an await's
// door judges by the time the store dates its answers with, falls back on its
// own clock only while the store's offset from it has lately agreed, and
// answers unavailable, recording nothing, when the store dates nothing and
// its last offset was over auth.clock_skew. Its two-door half, replicas whose
// own clocks disagree, is TestRecordedDoor_TheClockIsTheStores.
func TestIntegration_IdentityRecordsStoreClock(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.guarded("guarded", 900)
	agrees, undated, ahead, refused := s.awaiting("guarded"), s.awaiting("guarded"), s.awaiting("guarded"), s.awaiting("guarded")
	// Three minutes is over the default clock_skew of a minute, and short
	// of where a store client corrects its own clock by the store's Date.
	shift := func(at time.Time) (time.Time, bool) { return at.Add(3 * time.Minute), true }
	none := func(time.Time) (time.Time, bool) { return time.Time{}, false }

	t.Run("the store dates its answers as this host does", func(t *testing.T) {
		s.t = t
		s.approve(agrees, "agrees")
		s.approvedBy(agrees, "agrees")
	})

	t.Run("the store dates nothing, and its offset has lately agreed", func(t *testing.T) {
		s.t = t
		s.store.Dates(none)
		defer s.store.Dates(nil)
		s.approve(undated, "undated")
		s.approvedBy(undated, "undated")
	})

	t.Run("the store's clock three minutes ahead is the one the door judges by", func(t *testing.T) {
		s.t = t
		s.store.Dates(shift)
		defer s.store.Dates(nil)
		s.approve(ahead, "ahead")
		s.approvedBy(ahead, "ahead")
	})

	// The door measured the store three minutes ahead of this host above, and
	// keeps that measure: with no Date it has no time to judge by.
	t.Run("the store dates nothing, and its last offset was over clock_skew", func(t *testing.T) {
		s.t = t
		s.store.Dates(none)
		out, code := s.resolve(refused, "--values", `{"approver":"refused"}`)
		s.store.Dates(nil)
		if code == 0 || !strings.Contains(out, "the store gave no time") {
			t.Fatalf("an answer with no time to judge it by: exit %d: %s", code, out)
		}
		if got := rowIn(s.get("default", refused), "approval").GetStatus(); got.String() != "STATUS_AWAITING" {
			t.Fatalf("the approval is %v after a refusal that recorded nothing", got)
		}
		// Once the store dates its answers again, the same answer is taken.
		s.approve(refused, "refused")
		s.approvedBy(refused, "refused")
	})
}
