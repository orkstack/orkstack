//go:build integration

package main

import (
	"slices"
	"testing"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_AComposedChildHoldsAnIdentityItsParentDoesNot is AGENTS.md
// §11's composed child that holds an identity, under a parent that holds
// none: the parent declares no identity anywhere of its own, composes an
// Orkflow whose one task holds one, and the child's task is issued its token,
// naming the child run, while the parent's own tasks are issued none. The
// parent belongs to a tree that holds an identity, so its results are the
// engine's too. (control: the child's token is there, read from its own
// artifact, and the engine says it issued exactly that one.)
func TestIntegration_AComposedChildHoldsAnIdentityItsParentDoesNot(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "issuer", orkflowHeader("issuer", "")+holdsToken("sign", ""))
	s.create("default", "plain", orkflowHeader("plain", "")+
		"  - id: build\n    uses: shell\n    network: none\n    with:\n      op: script\n      interpreter: sh\n      script: printf built\n"+
		"  - id: child\n    uses: orkflow:issuer@1\n    needs:\n      - build\n")

	run := s.run("default", "plain")
	s.succeeded(run)
	child := taskOf(t, run, "child").GetChild().GetRunId()
	if child == "" {
		t.Fatalf("the composed task names no child run: %v", taskOf(t, run, "child"))
	}

	// The child's task held its token, which names the child run.
	if c := s.claims("default", child, "sign", "claims.txt"); c["ork_run_id"] != child {
		t.Fatalf("the child's task used a token of %v, want %s's", c["ork_run_id"], child)
	}
	issued := s.issued("default", child)
	if len(issued) != 1 || issued[0].GetTaskId() != "sign" || len(issued[0].GetTokens()) != 1 {
		t.Fatalf("the engine issued %v to the child; want one token, to sign", issued)
	}
	// The parent holds none of its own.
	if got := s.issued("default", run.GetId()); len(got) != 0 {
		t.Fatalf("the parent, which declares no identity, was issued %v", got)
	}
	// Its tree holds an identity, so its results, and the child's, are the
	// engine's.
	if got := s.recorded(artifacts.AttestedPrefix, "default", run.GetId()); !slices.Equal(got, []string{"build/commit.json", "child/composed.json"}) {
		t.Fatalf("the engine recorded %v of the parent", got)
	}
	if got := s.recorded(artifacts.AttestedPrefix, "default", child); !slices.Equal(got, []string{"outputs.json", "sign/commit.json"}) {
		t.Fatalf("the engine recorded %v of the child", got)
	}
}
