//go:build integration

package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// TestIntegration_AnIdempotencyKeyIsItsPrincipals is AGENTS.md §11's key
// isolation under enforce: one principal's idempotency key is never answered
// with, taken by, or acted on for another's submission, on the replica that
// claimed it or on another. Two principals submit an Orkflow that holds an
// identity under the same key; each gets a run of its own, each repeat is
// answered with its own run on either replica, and both runs end on their
// own. The positive control is each principal's repeat answering its run.
func TestIntegration_AnIdempotencyKeyIsItsPrincipals(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))
	a := s.addr
	s.replica("ork-b")
	b := s.addr

	other := filepath.Join(filepath.Dir(s.token), "pipeline.token")
	if _, stderr, code := runBinary(s.ctx, t, testbin.Path(t, "./test/tools/devtoken"), s.root, "sign", "-dir", filepath.Dir(s.token),
		"-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "pipeline", "-ttl", "1h", "-out", other); code != 0 {
		t.Fatalf("devtoken: exit %d: %s", code, stderr)
	}
	s.cli("admin", "binding", "create", "pipeline-admin", "--role", "admin", "--scope", "deployment", "--subject", "claims:dev:sub=pipeline")
	submit := func(addr, token string) string {
		t.Helper()
		args := []string{"-n", "default", "run", "submit", "deploy", "--idempotency-key", "nightly-2026-12-02", "--server", "http://" + addr}
		stdout, stderr, code := runBinaryWithEnv(s.ctx, t, s.orkctl, s.root, []string{"ORK_TOKEN_FILE=" + token}, args...)
		fmt.Fprintf(&s.log, "$ orkctl %s  [as %s]\n%s(exit %d)\n\n", strings.Join(args, " "), filepath.Base(token), stdout+stderr, code)
		if code != 0 {
			t.Fatalf("submit as %s on %s: exit %d: %s", filepath.Base(token), addr, code, stderr)
		}
		return parseRunID(t, stdout)
	}
	s.await("the pipeline's binding to hold on both replicas", func() (bool, string) {
		for _, addr := range []string{a, b} {
			args := []string{"-n", "default", "orkflow", "get", "deploy", "--server", "http://" + addr}
			if _, stderr, code := runBinaryWithEnv(s.ctx, t, s.orkctl, s.root, []string{"ORK_TOKEN_FILE=" + other}, args...); code != 0 {
				return false, stderr
			}
		}
		return true, ""
	})

	admins := submit(a, s.token)
	theirs := submit(b, other)
	if theirs == admins {
		t.Fatalf("the pipeline's submission under the admin's key was answered with the admin's run %s", admins)
	}
	// Each repeat, on either replica, is answered with its own principal's run.
	for _, addr := range []string{a, b} {
		if got := submit(addr, s.token); got != admins {
			t.Fatalf("the admin's repeat on %s answered %s, want %s", addr, got, admins)
		}
		if got := submit(addr, other); got != theirs {
			t.Fatalf("the pipeline's repeat on %s answered %s, want %s", addr, got, theirs)
		}
	}
	for _, id := range []string{admins, theirs} {
		s.try("-n", "default", "run", "watch", id)
		run := s.get("default", id)
		s.succeeded(run)
		if c := s.claims("default", id, "apply", "claims.txt"); c["ork_run_id"] != id {
			t.Fatalf("run %s used a token of %v", id, c["ork_run_id"])
		}
	}
}
