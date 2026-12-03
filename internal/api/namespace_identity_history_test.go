package api

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
)

// writePolicies writes n policies to payments, the k-th naming audience
// https://genk.example, each as alice verified.
func writePolicies(t *testing.T, s *Service, n int) {
	t.Helper()
	ctx := authn.WithPrincipal(authn.WithMode(context.Background(), authn.ModeEnforce),
		&authn.Principal{Kind: authn.KindUser, ID: "user:corp:alice", Method: authn.MethodOIDC})
	for k := 1; k <= n; k++ {
		ns := getNS(t, s, "payments")
		next := withPolicy(ns, func(id *orkstackv1.NamespaceIdentity) {
			id.Audiences = []string{fmt.Sprintf("https://gen%d.example", k)}
		})
		if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: next})); err != nil {
			t.Fatalf("write %d: %v", k, err)
		}
	}
}

func listRevisions(t *testing.T, s *Service, req *orkstackv1.ListNamespaceIdentityRevisionsRequest) *orkstackv1.ListNamespaceIdentityRevisionsResponse {
	t.Helper()
	got, err := s.ListNamespaceIdentityRevisions(context.Background(), connect.NewRequest(req))
	if err != nil {
		t.Fatalf("list %v: %v", req, err)
	}
	return got.Msg
}

// TestNamespaceIdentityRevisions_ListNewestFirstInPages: the history is the
// policy's generations newest first, each with who wrote it and its digest
// and no policy, paged by a token that reads on from where a page ended.
func TestNamespaceIdentityRevisions_ListNewestFirstInPages(t *testing.T) {
	s, _, _ := policyService(t)
	if got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments"}); len(got.GetRevisions()) != 0 || got.GetNextPageToken() != "" {
		t.Fatalf("a namespace with no policy has history %v", got)
	}
	writePolicies(t, s, 3)
	page := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments", PageSize: 2})
	if len(page.GetRevisions()) != 2 || page.GetRevisions()[0].GetRevision() != 3 || page.GetRevisions()[1].GetRevision() != 2 || page.GetNextPageToken() == "" {
		t.Fatalf("first page = %v", page)
	}
	for _, r := range page.GetRevisions() {
		if r.GetWrittenBy() != "user:corp:alice" || !r.GetWrittenByVerified() || len(r.GetSha256()) != 64 || r.GetWrittenAt() == nil || r.GetIdentity() != nil {
			t.Fatalf("a listed revision = %v", r)
		}
	}
	rest := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments", PageToken: page.GetNextPageToken()})
	if len(rest.GetRevisions()) != 1 || rest.GetRevisions()[0].GetRevision() != 1 || rest.GetNextPageToken() != "" {
		t.Fatalf("second page = %v", rest)
	}
	for _, bad := range []*orkstackv1.ListNamespaceIdentityRevisionsRequest{
		{Namespace: "payments", PageToken: "nonsense"},
		{Namespace: "payments", PageSize: -1},
		{Namespace: "payments", PageSize: 501},
	} {
		if _, err := s.ListNamespaceIdentityRevisions(context.Background(), connect.NewRequest(bad)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("%v = %v, want invalid_argument", bad, err)
		}
	}
	if _, err := s.ListNamespaceIdentityRevisions(context.Background(), connect.NewRequest(&orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "nowhere"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("an unknown namespace = %v", err)
	}
}

// TestNamespaceIdentityRevisions_GetReadsOneWithItsPolicy: one revision is
// read with the policy it held; a revision outside the history is not
// found, and 0 is not a revision.
func TestNamespaceIdentityRevisions_GetReadsOneWithItsPolicy(t *testing.T) {
	s, _, _ := policyService(t)
	writePolicies(t, s, 3)
	for want := int64(1); want <= 3; want++ {
		got, err := s.GetNamespaceIdentityRevision(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: "payments", Revision: want}))
		if err != nil {
			t.Fatalf("get %d: %v", want, err)
		}
		r := got.Msg.GetRevision()
		if r.GetRevision() != want || r.GetIdentity().GetAudiences()[0] != fmt.Sprintf("https://gen%d.example", want) ||
			r.GetIdentity().GetRevision() != want || r.GetIdentity().GetEtag() != "" || r.GetIdentity().GetNamespaceId() == "" {
			t.Fatalf("revision %d = %v", want, r)
		}
	}
	for want, code := range map[int64]connect.Code{0: connect.CodeInvalidArgument, 4: connect.CodeNotFound} {
		if _, err := s.GetNamespaceIdentityRevision(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: "payments", Revision: want})); connect.CodeOf(err) != code {
			t.Fatalf("get %d = %v, want %v", want, err, code)
		}
	}
}

// TestNamespaceIdentityRevisions_ANamespaceMadeAgainHasItsOwn: a namespace
// deleted and made again under its name shows none of the earlier one's
// history, and a page token of the earlier one reads nothing of it.
func TestNamespaceIdentityRevisions_ANamespaceMadeAgainHasItsOwn(t *testing.T) {
	s, reg, _ := policyService(t)
	writePolicies(t, s, 3)
	old := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments", PageSize: 1})
	if _, err := s.DeleteNamespace(context.Background(), connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"})); err != nil {
		t.Fatal(err)
	}
	reg.make("payments")
	if got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments"}); len(got.GetRevisions()) != 0 {
		t.Fatalf("the namespace made again has history %v", got.GetRevisions())
	}
	writePolicies(t, s, 1)
	if got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments", PageToken: old.GetNextPageToken()}); len(got.GetRevisions()) != 0 {
		t.Fatalf("the earlier namespace's token read %v", got.GetRevisions())
	}
	if _, err := s.GetNamespaceIdentityRevision(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: "payments", Revision: 2})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("the earlier namespace's revision 2 = %v", err)
	}
}

// TestNamespaceIdentityRevisions_ATokenMustBeOnTheChain: a page token names
// where to read on and is followed to from the policy held now, so one
// naming a revision that is not on the history reads nothing.
func TestNamespaceIdentityRevisions_ATokenMustBeOnTheChain(t *testing.T) {
	s, _, _ := policyService(t)
	writePolicies(t, s, 3)
	forged := "2:" + strings.Repeat("ab", 32)
	if got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments", PageToken: forged}); len(got.GetRevisions()) != 0 {
		t.Fatalf("a token off the chain read %v", got.GetRevisions())
	}
	if got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments", PageToken: "9:" + strings.Repeat("ab", 32)}); len(got.GetRevisions()) != 0 {
		t.Fatalf("a token past the head read %v", got.GetRevisions())
	}
}

// TestNamespaceIdentityRevisions_ARefusedDeleteKeepsTheHistory: a delete
// clears the policy as a generation of its own and puts it back when the
// namespace is not deleted, and the history runs through both.
func TestNamespaceIdentityRevisions_ARefusedDeleteKeepsTheHistory(t *testing.T) {
	s, reg, _ := policyService(t)
	writePolicies(t, s, 2)
	reg.refuseDelete = true
	if _, err := s.DeleteNamespace(context.Background(), connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"})); err == nil {
		t.Fatal("a refused delete succeeded")
	}
	got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments"})
	var gens []int64
	for _, r := range got.GetRevisions() {
		gens = append(gens, r.GetRevision())
	}
	if fmt.Sprint(gens) != "[4 3 2 1]" {
		t.Fatalf("history after a refused delete = %v, want 4 3 2 1", gens)
	}
	cleared, err := s.GetNamespaceIdentityRevision(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: "payments", Revision: 3}))
	if err != nil || len(cleared.Msg.GetRevision().GetIdentity().GetAudiences()) != 0 {
		t.Fatalf("the cleared generation = %v, %v", cleared, err)
	}
	restored, err := s.GetNamespaceIdentityRevision(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: "payments", Revision: 4}))
	if err != nil || restored.Msg.GetRevision().GetIdentity().GetAudiences()[0] != "https://gen2.example" {
		t.Fatalf("the restored generation = %v, %v", restored, err)
	}
}

// TestNamespaceIdentityRevisions_AGapEndsTheHistory: a revision a
// lifecycle rule removed ends the list there, and a revision behind it is
// a gap, never "not found".
func TestNamespaceIdentityRevisions_AGapEndsTheHistory(t *testing.T) {
	dir := t.TempDir()
	s, _, _ := policyServiceAt(t, dir)
	writePolicies(t, s, 3)
	removed, err := filepath.Glob(filepath.Join(dir, "metadata", "identity", "namespaces", "payments", "revisions", "000000000002-*.json"))
	if err != nil || len(removed) != 1 {
		t.Fatalf("revision 2 = %v, %v", removed, err)
	}
	if err := os.Remove(removed[0]); err != nil {
		t.Fatal(err)
	}
	got := listRevisions(t, s, &orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: "payments"})
	if len(got.GetRevisions()) != 1 || got.GetRevisions()[0].GetRevision() != 3 || got.GetNextPageToken() != "" {
		t.Fatalf("a history with a gap lists %v", got)
	}
	if _, err := s.GetNamespaceIdentityRevision(context.Background(), connect.NewRequest(&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: "payments", Revision: 1})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("a revision behind a gap = %v, want failed_precondition", err)
	}
}
