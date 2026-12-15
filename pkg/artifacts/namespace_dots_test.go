package artifacts

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/names"
)

// T-NS-4, storage keys: a dotted namespace is a namespace (AGENTS.md §7), and
// the dotted rule reaches no Orkflow, task or grant slug.
func TestDottedNamespace_StorageKeysRoundTrip(t *testing.T) {
	for _, ns := range []string{"team_a.prod", "a.json", "a.b.c"} {
		if err := validNamespaceName(ns); err != nil {
			t.Fatalf("%q: %v", ns, err)
		}
		key, err := NamespaceKey(ns)
		if err != nil {
			t.Fatalf("%q: %v", ns, err)
		}
		if got, ok := ParseNamespaceKey(key); !ok || got != ns {
			t.Fatalf("%q round-trips as %q, %v", ns, got, ok)
		}
		commit, err := CommitKey(ns, "ork-run", "build")
		if err != nil {
			t.Fatalf("%q: commit key: %v", ns, err)
		}
		if got, err := NamespaceOf(commit); err != nil || got != ns {
			t.Fatalf("%q: NamespaceOf(commit) = %q, %v", ns, got, err)
		}
		memo, err := MemoKey(MemoRef{MemoScopeRef: MemoScopeRef{Namespace: ns, Orkflow: "deploy", TaskID: "build"}, Key: strings.Repeat("a", 64)})
		if err != nil {
			t.Fatalf("%q: memo key: %v", ns, err)
		}
		if got, err := NamespaceOf(memo); err != nil || got != ns {
			t.Fatalf("%q: NamespaceOf(memo) = %q, %v", ns, got, err)
		}
		if _, err := PayloadKeyRotateAfterKey(ns); err != nil {
			t.Fatalf("%q: payload key: %v", ns, err)
		}
		if _, err := eventSourceKey(ns, "orders"); err != nil {
			t.Fatalf("%q: event source key: %v", ns, err)
		}
		if _, err := claimStem(ClaimScope{Namespace: ns, Source: "orders", Orkflow: "deploy"}, "m1"); err != nil {
			t.Fatalf("%q: claim stem: %v", ns, err)
		}
		if _, err := ReceiptSourcePrefix(ns, "evs-0123456789abcdef"); err != nil {
			t.Fatalf("%q: receipt prefix: %v", ns, err)
		}
		if _, err := StagingKey(ns, "evs-0123456789abcdef", "m1", strings.Repeat("b", 64)); err != nil {
			t.Fatalf("%q: staging key: %v", ns, err)
		}
	}
}

func TestDottedNamespace_RefusedWhereNotANamespace(t *testing.T) {
	for _, bad := range []string{"a..b", ".a", "a.", "a/b", "a-b", "A.b", "a._b"} {
		if validNamespaceName(bad) == nil {
			t.Errorf("namespace %q must be refused", bad)
		}
	}
	if err := validNamespaceName("a..b"); err == nil || !strings.Contains(err.Error(), names.NamespacePattern) {
		t.Errorf("the refusal states the dotted rule: %v", err)
	}
	// Orkflow, task, source and pool names never take a dot.
	if _, err := CommitKey("team_a", "ork-run", "bu.ild"); !errors.Is(err, ErrInvalidCommitKey) {
		t.Errorf("a dotted task id in a commit key = %v", err)
	}
	if _, err := MemoScopePrefix(MemoScopeRef{Namespace: "team_a", Orkflow: "de.ploy"}); !errors.Is(err, ErrInvalidMemoKey) {
		t.Errorf("a dotted Orkflow in a memo scope = %v", err)
	}
	if _, err := MemoScopePrefix(MemoScopeRef{Namespace: "team_a", Orkflow: "deploy", TaskID: "bu.ild"}); !errors.Is(err, ErrInvalidMemoKey) {
		t.Errorf("a dotted task in a memo scope = %v", err)
	}
	if _, err := eventSourceKey("team_a", "or.ders"); err == nil {
		t.Error("a dotted source name is refused")
	}
	if _, err := claimStem(ClaimScope{Namespace: "team_a", Source: "or.ders", Orkflow: "deploy"}, "m1"); err == nil {
		t.Error("a dotted source name in a claim is refused")
	}
	if _, err := claimStem(ClaimScope{Namespace: "team_a", Source: "orders", Orkflow: "de.ploy"}, "m1"); err == nil {
		t.Error("a dotted Orkflow in a claim is refused")
	}
}

// M1: namespaces `a` and `a.json` both hold an identity record and policy.
func TestDottedNamespace_AAndADotJSONBothStoreIdentity(t *testing.T) {
	ctx := context.Background()
	s, _ := policyStore(t)
	ids := map[string]string{}
	for _, ns := range []string{"a", "a.json", "team_a.prod"} {
		id, err := s.EnsureNamespaceID(ctx, ns, policyEpoch)
		if err != nil {
			t.Fatalf("%q: id: %v", ns, err)
		}
		ids[ns] = id
		if _, err := s.SetNamespacePolicy(ctx, ns, policyEpoch, testPolicy(), 0, PolicyWriter{Principal: "alice"}); err != nil {
			t.Fatalf("%q: policy: %v", ns, err)
		}
	}
	for ns, id := range ids {
		got, ok, err := s.NamespaceID(ctx, ns, policyEpoch)
		if err != nil || !ok || got != id {
			t.Fatalf("%q: id read back %q, %v, %v; stored %q", ns, got, ok, err, id)
		}
		pol, ok, err := s.NamespacePolicy(ctx, ns, policyEpoch)
		if err != nil || !ok || pol.Generation != 1 {
			t.Fatalf("%q: policy read back %+v, %v, %v", ns, pol, ok, err)
		}
		if _, _, err := s.b.get(ctx, namespaceRecordKey(ns), incarnationMaxBytes); err != nil {
			t.Fatalf("%q: the record is one object at .../{ns}/record.json: %v", ns, err)
		}
	}
	if ids["a"] == ids["a.json"] {
		t.Fatal("two namespaces share one id")
	}
}

// N1: a grant lists a shared Orkflow whose owner is dotted; the name never is.
func TestDottedNamespace_GrantListsADottedOwner(t *testing.T) {
	ctx := context.Background()
	s, _ := policyStore(t)
	p := testPolicy()
	p.Grants["reader"] = Grant{Provider: "aws", Principal: "arn:aws:iam::1:role/read",
		Orkflows:     []string{"team_a.prod/notify_block", "*"},
		EventSources: []GrantEventSource{{Source: "orders", Orkflow: "team_a.prod/notify_block"}}}
	if _, err := s.SetNamespacePolicy(ctx, "payments", policyEpoch, p, 0, PolicyWriter{Principal: "alice"}); err != nil {
		t.Fatalf("a dotted owner in a grant: %v", err)
	}
	got, ok, err := s.NamespacePolicy(ctx, "payments", policyEpoch)
	if err != nil || !ok || got.Grants["reader"].Orkflows[0] != "team_a.prod/notify_block" {
		t.Fatalf("read back %+v, %v, %v", got, ok, err)
	}
	for _, bad := range []string{"team_a.prod/notify.block", "team_a.prod", "team_a..prod/x", "a.b/c/d"} {
		q := testPolicy()
		q.Grants["reader"] = Grant{Provider: "aws", Principal: "arn:aws:iam::1:role/read", Orkflows: []string{bad}}
		if _, err := s.SetNamespacePolicy(ctx, "payments", policyEpoch, q, got.Generation, PolicyWriter{Principal: "alice"}); !errors.Is(err, ErrInvalidPolicy) {
			t.Errorf("grant Orkflow %q = %v, want ErrInvalidPolicy", bad, err)
		}
	}
}

func TestDottedNamespace_OrkerNamespacesList(t *testing.T) {
	served, err := ParseNamespaces([]string{"team_a.prod", "payments"})
	if err != nil {
		t.Fatalf("a dotted namespace in orker.namespaces: %v", err)
	}
	if !served.Serves("team_a.prod") || served.Serves("team_a") {
		t.Errorf("an Orker serving team_a.prod serves exactly it: %+v", served)
	}
	if _, err := ParseNamespaces([]string{"team_a..prod"}); err == nil {
		t.Error("an empty segment is refused")
	}
}
