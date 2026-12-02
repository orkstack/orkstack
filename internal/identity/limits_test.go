package identity

import (
	"testing"
	"time"
)

// TestMintLimits: a principal's bucket admits its burst and then refuses;
// an attempt's budget admits 4 granted mints a minute; a refunded mint
// spends nothing; time refills both.
func TestMintLimits(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	m := NewMintLimits(func() time.Time { return now })
	for i := range principalBurst {
		if _, ok := m.TakePrincipal("p"); !ok {
			t.Fatalf("principal refused at %d of its burst", i)
		}
	}
	if _, ok := m.TakePrincipal("p"); ok {
		t.Fatal("past its burst a principal was admitted")
	}
	if _, ok := m.TakePrincipal("q"); !ok {
		t.Fatal("one principal's flood refused another")
	}
	for range attemptBudget {
		s, ok := m.TakeAttempt("a")
		if !ok {
			t.Fatal("attempt refused within its budget")
		}
		_ = s
	}
	if _, ok := m.TakeAttempt("a"); ok {
		t.Fatal("a fifth granted mint in a minute was admitted")
	}
	now = now.Add(attemptWindow / attemptBudget)
	s, ok := m.TakeAttempt("a")
	if !ok {
		t.Fatal("the budget did not refill")
	}
	s.Refund()
	if _, ok := m.TakeAttempt("a"); !ok {
		t.Fatal("a refunded mint spent its token")
	}
}

// TestCommitLimits: the commit's principal bucket is 512, refilled 128 a
// second, and its attempt budget is the mint's.
func TestCommitLimits(t *testing.T) {
	now := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	m := NewCommitLimits(func() time.Time { return now })
	for i := range commitPrincipalBurst {
		if _, ok := m.TakePrincipal("p"); !ok {
			t.Fatalf("principal refused at %d of its burst", i)
		}
	}
	if _, ok := m.TakePrincipal("p"); ok {
		t.Fatal("past its burst a principal was admitted")
	}
	now = now.Add(time.Second)
	for i := range commitPrincipalRate {
		if _, ok := m.TakePrincipal("p"); !ok {
			t.Fatalf("a second refilled %d, not %d", i, commitPrincipalRate)
		}
	}
	for range attemptBudget {
		if _, ok := m.TakeAttempt("a"); !ok {
			t.Fatal("attempt refused within its budget")
		}
	}
	if _, ok := m.TakeAttempt("a"); ok {
		t.Fatal("a fifth granted call in a minute was admitted")
	}
}

// TestInstanceCeiling: an instance's mints are held, before anything is
// read, to its caller's Orker bucket (64, 4 a second) and its own (8, one
// a second); one instance's flood starves neither its Orker's other
// instances nor another Orker's; a credential that names no Orker is keyed
// by its principal alone, whatever Orker and instance it presents; and the
// instance map stays within its bound.
func TestInstanceCeiling(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	m := NewMintLimits(func() time.Time { return now })
	for i := range instanceBurst {
		if !m.TakeInstance("orker:o1", "o1", 0, 1) {
			t.Fatalf("instance refused at %d of its burst", i)
		}
	}
	if m.TakeInstance("orker:o1", "o1", 0, 1) {
		t.Fatal("past its burst an instance was admitted")
	}
	if !m.TakeInstance("orker:o1", "o1", 1, 1) {
		t.Fatal("one instance's flood refused another of its Orker")
	}
	now = now.Add(time.Second)
	if !m.TakeInstance("orker:o1", "o1", 0, 1) {
		t.Fatal("the instance's bucket did not refill")
	}

	// The Orker's bucket bounds all its instances together.
	now = now.Add(time.Hour)
	spent := 0
	for i := range 4 * instanceOrkerBurst {
		if m.TakeInstance("orker:o2", "o2", int32(i), 1) {
			spent++
		}
	}
	if spent != instanceOrkerBurst {
		t.Fatalf("an Orker's instances were admitted %d times at once, want its burst %d", spent, instanceOrkerBurst)
	}
	if !m.TakeInstance("orker:o3", "o3", 0, 1) {
		t.Fatal("one Orker's flood refused another Orker")
	}

	// No Orker named: one bucket for the principal, whatever it presents.
	now = now.Add(time.Hour)
	spent = 0
	for i := range 4 * instanceOrkerBurst {
		if m.TakeInstance("orker:any", "", int32(i%5), int64(i)) {
			spent++
		}
	}
	if spent > instanceOrkerBurst {
		t.Fatalf("a credential naming no Orker was admitted %d times, past its one bucket's %d", spent, instanceOrkerBurst)
	}

	m.mu.Lock()
	n := len(m.instances)
	m.mu.Unlock()
	if n > maxInstanceKeys {
		t.Fatalf("%d instance buckets, past the bound %d", n, maxInstanceKeys)
	}
}
