package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// TestRenderProviders_ShowsEachPoolsDeclarations: each pool's providers,
// with their type, how many Orkers declare them and whether they differ,
// then the Orkers that did not answer; text an Orker sent is made inert.
func TestRenderProviders_ShowsEachPoolsDeclarations(t *testing.T) {
	var out bytes.Buffer
	renderProviders(&out, []*orkstackv1.PoolProviders{
		{Pool: "build", Providers: []*orkstackv1.DeclaredProvider{
			{Name: "aws", Type: "aws", Orkers: []*orkstackv1.OrkerProvider{{OrkerId: "orker-b1"}, {OrkerId: "orker-b2"}}},
			{Name: "certs\x1b[2J", Type: "image", Differs: true, Orkers: []*orkstackv1.OrkerProvider{{OrkerId: "orker-b1"}}},
		}, UnansweredOrkers: []string{"orker-zz"}},
		{Pool: "gpu"},
	})
	got := out.String()
	for _, want := range []string{"POOL", "PROVIDER", "TYPE", "ORKERS", "DIFFERS", "build", "aws", "orker-b1, orker-b2", "image", "yes", "gpu", "orker-zz"} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q:\n%s", want, got)
		}
	}
	if strings.ContainsRune(got, '\x1b') {
		t.Fatalf("a terminal escape reached the output: %q", got)
	}
	var empty bytes.Buffer
	renderProviders(&empty, nil)
	if !strings.Contains(empty.String(), "No live Orker") {
		t.Fatalf("an empty answer = %q", empty.String())
	}
}

// TestRenderIdentityHistory_ListsRevisionsNewestFirst: each revision with
// who wrote it, verified or asserted, and when; a history that ends before
// the first revision says so.
func TestRenderIdentityHistory_ListsRevisionsNewestFirst(t *testing.T) {
	at := timestamppb.New(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC))
	var out bytes.Buffer
	renderIdentityHistory(&out, []*orkstackv1.NamespaceIdentityRevision{
		{Revision: 3, Sha256: strings.Repeat("a", 64), WrittenAt: at, WrittenBy: "user:corp:alice", WrittenByVerified: true},
		{Revision: 2, Sha256: strings.Repeat("b", 64), WrittenAt: at, WrittenBy: "gw-bob"},
	})
	got := out.String()
	for _, want := range []string{"REVISION", "WRITTEN AT", "WRITTEN BY", "user:corp:alice (verified)", "gw-bob (asserted)", "aaaaaaaaaaaa", "2026-12-02T10:00:00Z", "history ends at revision 2"} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q:\n%s", want, got)
		}
	}
	var whole bytes.Buffer
	renderIdentityHistory(&whole, []*orkstackv1.NamespaceIdentityRevision{{Revision: 1, Sha256: strings.Repeat("c", 64), WrittenAt: at}})
	if strings.Contains(whole.String(), "history ends") {
		t.Fatalf("a history down to revision 1 says it ends early:\n%s", whole.String())
	}
	var none bytes.Buffer
	renderIdentityHistory(&none, nil)
	if !strings.Contains(none.String(), "no identity policy history") {
		t.Fatalf("no history = %q", none.String())
	}
}

// TestRenderIdentityRevision_ShowsThePolicyItHeld: one revision with the
// policy it held; a cleared one says so.
func TestRenderIdentityRevision_ShowsThePolicyItHeld(t *testing.T) {
	var out bytes.Buffer
	renderIdentityRevision(&out, &orkstackv1.NamespaceIdentityRevision{Revision: 2, Sha256: strings.Repeat("a", 64), WrittenBy: "user:corp:alice", WrittenByVerified: true,
		Identity: &orkstackv1.NamespaceIdentity{Audiences: []string{"https://vault.example"}}})
	for _, want := range []string{"Revision:", "2", "user:corp:alice (verified)", "https://vault.example"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output lacks %q:\n%s", want, out.String())
		}
	}
	var cleared bytes.Buffer
	renderIdentityRevision(&cleared, &orkstackv1.NamespaceIdentityRevision{Revision: 3, Sha256: strings.Repeat("b", 64), Identity: &orkstackv1.NamespaceIdentity{}})
	if !strings.Contains(cleared.String(), "cleared") {
		t.Fatalf("a cleared revision = %q", cleared.String())
	}
}

// TestRenderIdentityPolicy_MakesTextInert: a policy someone else wrote
// cannot write a terminal escape through namespace get or a revision.
func TestRenderIdentityPolicy_MakesTextInert(t *testing.T) {
	var out bytes.Buffer
	renderIdentityRevision(&out, &orkstackv1.NamespaceIdentityRevision{Revision: 1, Sha256: "\x1b[2J",
		Identity: &orkstackv1.NamespaceIdentity{Audiences: []string{"aud\x1b[31m"},
			Grants: map[string]*orkstackv1.Grant{"g\x1b[1m": {Provider: "aws", Principal: "p\x1b]0;x\x07", Orkflows: []string{"o"}}}}})
	if strings.ContainsRune(out.String(), '\x1b') || strings.ContainsRune(out.String(), '\x07') {
		t.Fatalf("a terminal escape reached the output: %q", out.String())
	}
}
