package artifacts

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// TestNamespacePolicy_HistoryChainsBackFromTheHead: each generation names
// the revision it replaced and its incarnation's id, so history read from
// the head is exactly what the record held, newest first, and a write that
// lost its swap is never part of it.
func TestNamespacePolicy_HistoryChainsBackFromTheHead(t *testing.T) {
	ctx := context.Background()
	s, b := policyStore(t)
	id, err := s.EnsureNamespaceID(ctx, "payments", policyEpoch)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.NamespacePolicyHead(ctx, "payments", policyEpoch); err != nil || ok {
		t.Fatalf("a head before any write = %v, %v", ok, err)
	}
	for gen := int64(0); gen < 3; gen++ {
		p := testPolicy()
		p.Audiences = []string{fmt.Sprintf("https://gen%d.example", gen+1)}
		if _, err := s.SetNamespacePolicy(ctx, "payments", policyEpoch, p, gen, PolicyWriter{Principal: "alice", Verified: true}); err != nil {
			t.Fatal(err)
		}
	}
	// A write whose swap fails leaves an orphan revision at generation 4.
	s.b = failingReplace{b}
	if _, err := s.SetNamespacePolicy(ctx, "payments", policyEpoch, testPolicy(), 3, PolicyWriter{Principal: "mallory"}); err == nil {
		t.Fatal("a failed swap succeeded")
	}
	s.b = b

	head, ok, err := s.NamespacePolicyHead(ctx, "payments", policyEpoch)
	if err != nil || !ok || head.Policy.Generation != 3 || head.Policy.NamespaceID != id || len(head.SHA256) != 64 {
		t.Fatalf("head = %+v, %v, %v", head, ok, err)
	}
	var seen []string
	rev := head
	for {
		seen = append(seen, rev.Policy.Audiences[0])
		if rev.Policy.Previous == "" {
			break
		}
		next, ok, err := s.NamespacePolicyRevision(ctx, "payments", rev.Policy.Generation-1, rev.Policy.Previous, id)
		if err != nil || !ok {
			t.Fatalf("revision %d %s = %v, %v", rev.Policy.Generation-1, rev.Policy.Previous, ok, err)
		}
		if next.Policy.NamespaceID != id || next.Policy.ChangedBy != "alice" || !next.Policy.ChangedByVerified {
			t.Fatalf("revision %d = %+v", next.Policy.Generation, next.Policy)
		}
		rev = next
	}
	if want := "https://gen3.example https://gen2.example https://gen1.example"; fmt.Sprint(seen) != "["+want+"]" {
		t.Fatalf("history = %v, want %s", seen, want)
	}
	if rev.Policy.Generation != 1 {
		t.Fatalf("history ends at generation %d, want 1", rev.Policy.Generation)
	}
}

// TestNamespacePolicy_HistoryBelongsToOneIncarnation: a namespace made
// again starts a history of its own, and a revision of the earlier one is
// not in it, even named by its digest.
func TestNamespacePolicy_HistoryBelongsToOneIncarnation(t *testing.T) {
	ctx := context.Background()
	s, _ := policyStore(t)
	if _, err := s.SetNamespacePolicy(ctx, "payments", policyEpoch, testPolicy(), 0, PolicyWriter{Principal: "alice"}); err != nil {
		t.Fatal(err)
	}
	old, _, err := s.NamespacePolicyHead(ctx, "payments", policyEpoch)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClearNamespacePolicy(ctx, "payments", policyEpoch); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteNamespaceID(ctx, "payments", policyEpoch); err != nil {
		t.Fatal(err)
	}
	again := policyEpoch.Add(time.Hour)
	if _, err := s.SetNamespacePolicy(ctx, "payments", again, testPolicy(), 0, PolicyWriter{Principal: "bob"}); err != nil {
		t.Fatal(err)
	}
	head, ok, err := s.NamespacePolicyHead(ctx, "payments", again)
	if err != nil || !ok || head.Policy.Previous != "" || head.Policy.NamespaceID == old.Policy.NamespaceID {
		t.Fatalf("the new incarnation's head = %+v, %v, %v; the old id was %q", head.Policy, ok, err, old.Policy.NamespaceID)
	}
	if _, ok, err := s.NamespacePolicyHead(ctx, "payments", policyEpoch); err != nil || ok {
		t.Fatalf("the old incarnation's head = %v, %v", ok, err)
	}
	if _, ok, err := s.NamespacePolicyRevision(ctx, "payments", 1, old.SHA256, head.Policy.NamespaceID); err != nil || ok {
		t.Fatalf("the old incarnation's revision read for the new one = %v, %v", ok, err)
	}
}

// TestNamespacePolicy_ARevisionIsHeldToItsName: a revision whose bytes are
// not the digest it is named by, or of another generation, is unreadable,
// never another revision; a missing one is not found; a malformed name is
// refused before any read.
func TestNamespacePolicy_ARevisionIsHeldToItsName(t *testing.T) {
	ctx := context.Background()
	s, b := policyStore(t)
	written, err := s.SetNamespacePolicy(ctx, "payments", policyEpoch, testPolicy(), 0, PolicyWriter{Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	head, _, err := s.NamespacePolicyHead(ctx, "payments", policyEpoch)
	if err != nil {
		t.Fatal(err)
	}
	id := written.NamespaceID
	if _, ok, err := s.NamespacePolicyRevision(ctx, "payments", 1, head.SHA256, id); err != nil || !ok {
		t.Fatalf("the head's own revision = %v, %v", ok, err)
	}
	if _, ok, err := s.NamespacePolicyRevision(ctx, "payments", 2, head.SHA256, id); err != nil || ok {
		t.Fatalf("a generation with no such revision = %v, %v", ok, err)
	}
	key := policyRevisionKey("payments", 1, head.SHA256)
	if _, err := b.put(ctx, key, "application/json", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.NamespacePolicyRevision(ctx, "payments", 1, head.SHA256, id); !errors.Is(err, ErrPolicyUnreadable) {
		t.Fatalf("a revision whose bytes are not its digest = %v", err)
	}
	for _, bad := range []struct {
		gen int64
		sha string
	}{{0, head.SHA256}, {1, "nothex"}, {1, head.SHA256[:63]}} {
		if _, ok, err := s.NamespacePolicyRevision(ctx, "payments", bad.gen, bad.sha, id); err != nil || ok {
			t.Fatalf("revision %d %q = %v, %v; want not found", bad.gen, bad.sha, ok, err)
		}
	}
}
