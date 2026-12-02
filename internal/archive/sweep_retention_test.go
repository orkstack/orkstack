package archive

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The archive sweep checks the cluster's retention against what OrkStack
// needs on every pass: whoever administers the cluster can lower it at any
// time, and a run it deletes before OrkStack retires it disappears.

func needs(d time.Duration, err error) RetentionNeed {
	return func(context.Context) (time.Duration, error) { return d, err }
}

func TestSweeper_RetentionCheckConfirms(t *testing.T) {
	f := newSweepFixture()
	f.sweeper.WithRetentionCheck(needs(sweepTTL, nil))

	result, err := f.sweeper.RunOnce(context.Background())
	must.OKf(t, err, "RunOnce")
	check := result.RetentionCheck
	if check == nil || check.Outcome != RetentionConfirmed || check.Found != sweepTTL || check.Needed != sweepTTL {
		t.Fatalf("check = %+v, want confirmed at %s", check, sweepTTL)
	}
	if !check.LastConfirmed.Equal(sweepNow) || check.Warning() != "" {
		t.Fatalf("check = %+v (warning %q), want confirmed now and no warning", check, check.Warning())
	}
	if last, ok := f.sweeper.LastRetentionCheck(); !ok || last != *check {
		t.Fatalf("LastRetentionCheck = %+v, %v; want the pass's", last, ok)
	}
}

// A retention below what is needed is said with both numbers, the runs at
// risk and when the first of them would be deleted, on every pass it holds.
// A run with an archive is not at risk: the archive holds it.
func TestSweeper_RetentionCheckShort(t *testing.T) {
	f := newSweepFixture()
	f.runs.add("ork-old", 10*time.Hour)
	f.runs.add("ork-new", 2*time.Hour)
	f.runs.add("ork-archived", 20*time.Hour)
	f.store.bodies["ork-archived"] = true
	f.store.writeErr = map[string]error{"ork-old": errInjected, "ork-new": errInjected}
	f.sweeper.WithRetentionCheck(needs(120*time.Hour, nil))

	for pass := 0; pass < 2; pass++ {
		result, _ := f.sweeper.RunOnce(context.Background())
		check := result.RetentionCheck
		if check == nil || check.Outcome != RetentionShort || check.Found != sweepTTL || check.Needed != 120*time.Hour {
			t.Fatalf("pass %d: check = %+v, want short, 96h of 120h", pass, check)
		}
		if check.AtRisk != 2 || !check.EarliestDeletion.Equal(sweepNow.Add(-10*time.Hour).Add(sweepTTL)) {
			t.Fatalf("pass %d: check = %+v, want the 2 unarchived runs at risk, the first deleted 86h from now", pass, check)
		}
		for _, part := range []string{"96h", "120h", "2 finished runs"} {
			if !strings.Contains(check.Warning(), part) {
				t.Errorf("warning %q does not name %q", check.Warning(), part)
			}
		}
	}
}

// Short with every run archived: the retention is still short, and no run
// is at risk now.
func TestSweeper_RetentionCheckShortWithEverythingArchived(t *testing.T) {
	f := newSweepFixture()
	f.runs.add("ork-a", 10*time.Hour)
	f.store.bodies["ork-a"] = true
	f.sweeper.WithRetentionCheck(needs(120*time.Hour, nil))

	result, _ := f.sweeper.RunOnce(context.Background())
	check := result.RetentionCheck
	if check.Outcome != RetentionShort || check.AtRisk != 0 || !check.EarliestDeletion.IsZero() {
		t.Fatalf("check = %+v, want short with none at risk", check)
	}
	if strings.Contains(check.Warning(), "at risk") || !strings.Contains(check.Warning(), "96h") {
		t.Fatalf("warning %q", check.Warning())
	}
}

// A listing that failed gives a lower bound, and says so.
func TestSweeper_RetentionCheckShortAfterAFailedListing(t *testing.T) {
	f := newSweepFixture()
	f.runs.err = errInjected
	f.sweeper.WithRetentionCheck(needs(120*time.Hour, nil))
	result, _ := f.sweeper.RunOnce(context.Background())
	check := result.RetentionCheck
	if check.Outcome != RetentionShort || !check.AtRiskLowerBound || !strings.Contains(check.Warning(), "at least") {
		t.Fatalf("check = %+v, warning %q; want short with a lower bound", check, check.Warning())
	}
}

// A pass whose engine is stopping makes no check: shutdown is not a failure.
func TestSweeper_RetentionCheckSkippedWhenStopping(t *testing.T) {
	f := newSweepFixture()
	f.sweeper.WithRetentionCheck(needs(sweepTTL, nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, _ := f.sweeper.RunOnce(ctx)
	if result.RetentionCheck != nil {
		t.Fatalf("check = %+v, want none on a stopping pass", result.RetentionCheck)
	}
	if _, ok := f.sweeper.LastRetentionCheck(); ok {
		t.Fatal("a stopping pass recorded a check")
	}
}

// A short retention stays said while it cannot be checked again: an
// unreadable cluster never clears a warning.
func TestSweeper_RetentionCheckShortThenFailedKeepsTheWarning(t *testing.T) {
	f := newSweepFixture()
	f.sweeper.WithRetentionCheck(needs(120*time.Hour, nil))
	_, _ = f.sweeper.RunOnce(context.Background())
	f.cluster.retentionErr = errInjected
	result, _ := f.sweeper.RunOnce(context.Background())
	check := result.RetentionCheck
	if check.Outcome != RetentionCheckFailed || check.Failures != 1 {
		t.Fatalf("check = %+v", check)
	}
	for _, part := range []string{"96h", "120h", "could not be checked"} {
		if !strings.Contains(check.Warning(), part) {
			t.Errorf("warning %q does not hold %q", check.Warning(), part)
		}
	}
}

// A cluster that reports no retention is a failed check that says so.
func TestSweeper_RetentionCheckZeroIsSaid(t *testing.T) {
	f := newSweepFixture()
	f.cluster.retention = 0
	f.sweeper.WithRetentionCheck(needs(sweepTTL, nil))
	for i := 0; i < 3; i++ {
		_, _ = f.sweeper.RunOnce(context.Background())
	}
	check, _ := f.sweeper.LastRetentionCheck()
	if check.Outcome != RetentionCheckFailed || !strings.Contains(check.Warning(), "reported no retention") {
		t.Fatalf("check = %+v, warning %q", check, check.Warning())
	}
}

// A check older than three intervals is stale, and the warning says so even
// when it last confirmed: a stalled sweep checks nothing.
func TestRetentionCheck_StaleIsSaid(t *testing.T) {
	at := sweepNow
	c := RetentionCheck{Outcome: RetentionConfirmed, At: at, LastConfirmed: at}
	if w := c.WarningAt(at.Add(2*time.Hour), time.Hour); w != "" {
		t.Fatalf("fresh: warning %q", w)
	}
	if w := c.WarningAt(at.Add(4*time.Hour), time.Hour); !strings.Contains(w, "has not been checked since") {
		t.Fatalf("stale: warning %q", w)
	}
}

// A check that could not be made is not a pass: counted failed each time, and
// after three in a row the warning says since when the retention is
// unconfirmed. A confirmed pass clears it.
func TestSweeper_RetentionCheckFailuresAreNotAPass(t *testing.T) {
	f := newSweepFixture()
	now := sweepNow
	f.sweeper.WithClock(func() time.Time { return now })
	f.sweeper.WithRetentionCheck(needs(sweepTTL, nil))
	_, err := f.sweeper.RunOnce(context.Background())
	must.OKf(t, err, "RunOnce")
	confirmed := now

	f.cluster.retentionErr = errInjected
	for i := 1; i <= 3; i++ {
		now = now.Add(time.Hour)
		result, _ := f.sweeper.RunOnce(context.Background())
		check := result.RetentionCheck
		if check == nil || check.Outcome != RetentionCheckFailed || check.Failures != i || !check.LastConfirmed.Equal(confirmed) {
			t.Fatalf("failure %d: check = %+v", i, check)
		}
		if got := check.Warning() != ""; got != (i >= 3) {
			t.Fatalf("failure %d: warning %q, want one only from the third", i, check.Warning())
		}
	}
	last, _ := f.sweeper.LastRetentionCheck()
	if !strings.Contains(last.Warning(), confirmed.UTC().Format(time.RFC3339)) {
		t.Fatalf("warning %q does not say since when", last.Warning())
	}

	f.cluster.retentionErr = nil
	result, _ := f.sweeper.RunOnce(context.Background())
	if result.RetentionCheck.Outcome != RetentionConfirmed || result.RetentionCheck.Failures != 0 || result.RetentionCheck.Warning() != "" {
		t.Fatalf("after recovery: %+v", result.RetentionCheck)
	}
}

// What is needed could not be read: failed too, not a pass.
func TestSweeper_RetentionCheckNeedUnreadable(t *testing.T) {
	f := newSweepFixture()
	f.sweeper.WithRetentionCheck(needs(0, errors.New("store down")))

	result, _ := f.sweeper.RunOnce(context.Background())
	if result.RetentionCheck == nil || result.RetentionCheck.Outcome != RetentionCheckFailed {
		t.Fatalf("check = %+v, want failed", result.RetentionCheck)
	}
}

// Without a check wired the pass reports none.
func TestSweeper_NoRetentionCheckWired(t *testing.T) {
	f := newSweepFixture()
	result, _ := f.sweeper.RunOnce(context.Background())
	if result.RetentionCheck != nil {
		t.Fatalf("check = %+v, want none", result.RetentionCheck)
	}
	if _, ok := f.sweeper.LastRetentionCheck(); ok {
		t.Fatal("LastRetentionCheck reports one with none wired")
	}
}
