//go:build integration

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/toxiproxytest"
)

// background runs orkctl args against the stack's replica, as its admin, and
// leaves it running.
func (s *identityStack) background(args ...string) *watcher {
	s.t.Helper()
	w := &watcher{done: make(chan struct{})}
	cmd := exec.CommandContext(s.ctx, s.orkctl, append(append([]string{}, args...), "--server", "http://"+s.addr)...)
	cmd.Dir, cmd.Env = s.root, append(os.Environ(), "ORK_TOKEN_FILE="+s.token)
	cmd.Stdout, cmd.Stderr = &w.out, &w.err
	if err := cmd.Start(); err != nil {
		s.t.Fatalf("start orkctl %v: %v", args, err)
	}
	go func() { w.exit = cmd.Wait(); close(w.done) }()
	s.t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		<-w.done
	})
	return w
}

// TestIntegration_IdentitySubmitAnswerLost is AGENTS.md §11's submission
// whose claim's answer, or whose start's answer, is lost: the engine reaches
// the cluster through a proxy that holds every answer for a while, and the
// test takes the link down once the request it is about has landed, so that
// answer, and that one alone, is lost, and keeps it down until the
// submission gives up. The submission ends with no answer; the cluster holds
// what it was asked; and a later submission under the same key starts, or
// answers, that very run id, and no other. The positive controls are the
// claim or the run seen in the cluster when the link went down, and the
// submission that ended without an answer.
func TestIntegration_IdentitySubmitAnswerLost(t *testing.T) {
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "test-" + strconv.Itoa(os.Getpid())
	}
	tp, err := toxiproxytest.Start(ctx, root, id, dextest.ProcessOwner())
	if errors.Is(err, toxiproxytest.ErrAbsent) {
		if required, _ := strconv.ParseBool(os.Getenv("ORK_REQUIRE_INFRA")); required {
			t.Fatalf("ORK_REQUIRE_INFRA is set, so an absent prerequisite is a failure: %v", err)
		}
		t.Skip(err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = tp.Stop(ctx)
	})
	const link = "frontend"
	frontend, err := tp.Proxy(ctx, link, temporalAddress())
	must.OK(t, err)

	s := newIdentityStack(t, "ORK_TEMPORAL_ADDRESS="+frontend)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))
	runsOf := func() []string {
		return listedIDs(t, s.cli("-n", "default", "--json", "run", "list", "--filter", "orkflow_name=deploy"))
	}

	// lose submits under key, waits for landed to see the request in the
	// cluster, and loses its answer: the link goes down and stays down until
	// the submission has given up.
	lose := func(key string, landed func() (bool, string)) {
		t.Helper()
		const held = 8 * time.Second
		must.OK(t, tp.Slow(s.ctx, link, held))
		sub := s.background("-n", "default", "--timeout", "40s", "run", "submit", "deploy", "--idempotency-key", key)
		deadline := time.Now().Add(3 * time.Minute)
		for {
			ok, saw := landed()
			if ok {
				break
			}
			if time.Now().After(deadline) || !sub.running() {
				t.Fatalf("the request never landed in the cluster (%s); the submission: %v\n%s%s", saw, sub.exit, sub.out.String(), sub.err.String())
			}
			time.Sleep(50 * time.Millisecond)
		}
		must.OK(t, tp.Down(s.ctx, link))
		select {
		case <-sub.done:
		case <-time.After(2 * time.Minute):
			t.Fatal("the submission did not give up")
		}
		if sub.exit == nil {
			t.Fatalf("the submission whose answer was lost was answered:\n%s", sub.out.String())
		}
		must.OK(t, tp.Up(s.ctx, link))
		must.OK(t, tp.Fast(s.ctx, link))
		s.await("the engine to reach the cluster again", func() (bool, string) {
			out, errOut, code := s.try("-n", "default", "orkflow", "get", "deploy")
			return code == 0, out + errOut
		})
	}
	claimOf := func(key string) func() (bool, string) {
		return func() (bool, string) {
			_, err := describeExecution(s.temporal, s.ctx, engine.ClaimWorkflowID(key), "")
			if err != nil {
				return false, err.Error()
			}
			return true, ""
		}
	}
	// claimed is the run id the cluster's claim of key names.
	claimed := func(key string) string {
		v, err := s.temporal.QueryWorkflow(s.ctx, engine.ClaimWorkflowID(key), "", engine.ClaimQueryName)
		must.OKf(t, err, "query the claim of %s", key)
		var c engine.Claim
		must.OK(t, v.Get(&c))
		return c.RunID
	}
	// again submits under key twice, answers the run id, and waits for the
	// run to succeed holding its own token.
	again := func(key string) string {
		t.Helper()
		first := parseRunID(t, s.cli("-n", "default", "run", "submit", "deploy", "--idempotency-key", key))
		if second := parseRunID(t, s.cli("-n", "default", "run", "submit", "deploy", "--idempotency-key", key)); second != first {
			t.Fatalf("the key answered %s, then %s", first, second)
		}
		s.try("-n", "default", "run", "watch", first)
		s.succeeded(s.get("default", first))
		if c := s.claims("default", first, "apply", "claims.txt"); c["ork_run_id"] != first {
			t.Fatalf("run %s used a token of %v", first, c["ork_run_id"])
		}
		return first
	}

	t.Run("the claim's answer", func(t *testing.T) {
		s.t = t
		const key = "lost-claim-answer"
		lose(key, claimOf(key))
		if ids := runsOf(); len(ids) != 0 {
			t.Fatalf("a submission that never heard its claim started %v", ids)
		}
		want := claimed(key)
		if got := again(key); got != want {
			t.Fatalf("the key's claim names %s, and the next submission ran %s", want, got)
		}
		if ids := runsOf(); !slices.Equal(ids, []string{want}) {
			t.Fatalf("runs %v; want exactly %s", ids, want)
		}
	})

	t.Run("the start's answer", func(t *testing.T) {
		s.t = t
		const key = "lost-start-answer"
		before := runsOf()
		lose(key, func() (bool, string) {
			if ok, saw := claimOf(key)(); !ok {
				return false, saw
			}
			// The start has landed once the claim's run is in the cluster.
			list, err := s.temporal.ListWorkflow(s.ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: s.namespace,
				Query: "WorkflowType = 'RunWorkflow'"})
			if err != nil {
				return false, err.Error()
			}
			for _, e := range list.GetExecutions() {
				if !slices.Contains(before, e.GetExecution().GetWorkflowId()) {
					return true, ""
				}
			}
			return false, "no new run in the cluster"
		})
		want := claimed(key)
		if got := again(key); got != want {
			t.Fatalf("the key's claim names %s, and the next submission answered %s", want, got)
		}
		if ids := runsOf(); !slices.Equal(ids, append([]string{want}, before...)) && !slices.Equal(ids, append(slices.Clone(before), want)) {
			t.Fatalf("runs %v; want %v and exactly %s", ids, before, want)
		}
	})
}
