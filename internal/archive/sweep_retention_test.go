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
func TestSweeper_RetentionCheckShort(t *testing.T) {
	f := newSweepFixture()
	f.runs.add("ork-old", 10*time.Hour)
	f.runs.add("ork-new", 2*time.Hour)
	f.store.bodies["ork-old"], f.store.bodies["ork-new"] = true, true
	f.sweeper.WithRetentionCheck(needs(120*time.Hour, nil))

	for pass := 0; pass < 2; pass++ {
		result, err := f.sweeper.RunOnce(context.Background())
		must.OKf(t, err, "RunOnce")
		check := result.RetentionCheck
		if check == nil || check.Outcome != RetentionShort || check.Found != sweepTTL || check.Needed != 120*time.Hour {
			t.Fatalf("pass %d: check = %+v, want short, 96h of 120h", pass, check)
		}
		if check.AtRisk != 2 || !check.EarliestDeletion.Equal(sweepNow.Add(-10*time.Hour).Add(sweepTTL)) {
			t.Fatalf("pass %d: check = %+v, want 2 at risk, the first deleted 86h from now", pass, check)
		}
		for _, part := range []string{"96h", "120h"} {
			if !strings.Contains(check.Warning(), part) {
				t.Errorf("warning %q does not name %q", check.Warning(), part)
			}
		}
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
