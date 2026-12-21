//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/internal/testsupport/toxiproxytest"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// background runs orkctl args against the stack's replica, as its admin, and
// leaves it running.
func (s *identityStack) background(args ...string) *watcher {
	s.t.Helper()
	w := &watcher{done: make(chan struct{})}
	cmd := exec.CommandContext(s.ctx, s.orkctl, append(append([]string{}, args...), "--server", "http://"+s.addr)...)
	cmd.Dir, cmd.Env = s.root, append(testbin.StackEnv(os.Environ()), "ORK_TOKEN_FILE="+s.token)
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
//
// An engine whose link was just restored may refuse the next submission
// under the key as unavailable, "submit again under the same key", while
// its workers reconnect (the cluster answers the claim's query "no poller
// seen for task queue recently"): the key still names its one run, and the
// test submits again as told, within two minutes, and logs how often.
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
		infraAbsent(t, "%v", err)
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

	// slotOf reads key's durable claim-head slot from the bucket as the
	// stack's admin wrote it: under enforce a key is its caller's, so its slot
	// is the owner slot derived from the canonical JSON of its namespace,
	// principal and key (internal/api/claim_key.go, ownedClaim). The head CAS
	// is the claim-head protocol's linearization point: it names the one claim
	// workflow execution and run ID that hold the key.
	slotOf := func(key string) (*artifacts.ClaimSlot, bool) {
		coord, err := stablejson.Marshal(struct {
			V         int    `json:"v"`
			Namespace string `json:"namespace"`
			Principal string `json:"principal,omitempty"`
			Key       string `json:"key"`
		}{V: 1, Namespace: "default", Principal: "service:dev:admin", Key: key})
		must.OK(t, err)
		headKey, err := artifacts.ClaimHeadKey(task.DeploymentFromEnv().Name, s.namespace,
			artifacts.DefaultNamespaceID, "default/"+key)
		must.OKf(t, err, "claim head key for %s", key)
		body, ok := s.objectIfPresent(headKey)
		if !ok {
			return nil, false
		}
		head, err := artifacts.DecodeClaimHead([]byte(body))
		must.OKf(t, err, "decode claim head for %s", key)
		sum := sha256.Sum256([]byte(coord))
		slot := head.Slot(artifacts.ClaimSlotOwner(hex.EncodeToString(sum[:])))
		if slot == nil || slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" || slot.RunID == "" {
			return nil, false
		}
		return slot, true
	}
	// lose submits under key, waits for landed to see the request in the
	// cluster, and loses its answer: the link goes down and stays down until
	// the submission has given up.
	lose := func(t *testing.T, key string, landed func() (bool, string)) {
		t.Helper()
		// Below the deadlines a submission gives the reads it makes before
		// its claim, through the same link, and still a window the describe
		// below, every 50 ms, sees a landing in.
		const held = time.Second
		must.OK(t, tp.Slow(s.ctx, link, held))
		// However this ends, the link is up and fast for what follows.
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = tp.Up(ctx, link)
			_ = tp.Fast(ctx, link)
		})
		sub := s.background("-n", "default", "--timeout", "40s", "run", "submit", "deploy", "--idempotency-key", key)
		deadline := time.Now().Add(3 * time.Minute)
		for {
			ok, saw := landed()
			if ok {
				break
			}
			if time.Now().After(deadline) || !sub.running() {
				state := "still running"
				if !sub.running() {
					state = fmt.Sprint(sub.exit)
				}
				t.Fatalf("the request never landed in the cluster (%s); the submission: %s\n%s%s", saw, state, sub.out.String(), sub.err.String())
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
		// The engine's own workers are back once one answers a query of the
		// key's claim, which exists by now: a read of the cluster made
		// through them, never a submission made again. Until then the only
		// error allowed is that no worker answers yet; within two minutes.
		back := time.Now().Add(2 * time.Minute)
		for {
			slot, ok := slotOf(key)
			if !ok {
				t.Fatalf("the claim head of %s has no slot", key)
			}
			call, cancel := context.WithTimeout(s.ctx, 10*time.Second)
			_, err := s.temporal.QueryWorkflow(call, slot.ClaimWorkflowID, slot.ClaimExecution, engine.ClaimQueryName)
			cancel()
			if err == nil {
				break
			}
			if !workersNotBack(err) || time.Now().After(back) || s.ctx.Err() != nil {
				t.Fatalf("the engine's workers did not answer the claim of %s again: %v", key, err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	claimOf := func(key string) func() (bool, string) {
		return func() (bool, string) {
			slot, ok := slotOf(key)
			if !ok {
				return false, "the claim head has no slot yet"
			}
			// The head slot is written before Attach; wait until the claim's
			// history records the Attach update before losing the answer, or
			// the unattached execution's deadline could poison a slot whose
			// answer never arrived. Reading history from the cluster itself
			// (not a worker query) sees that update before the engine's delayed
			// Attach answer can let it move on to AdmitStart or StartRun.
			call, cancel := context.WithTimeout(s.ctx, 10*time.Second)
			defer cancel()
			iter := s.temporal.GetWorkflowHistory(call, slot.ClaimWorkflowID, slot.ClaimExecution, false,
				enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for iter.HasNext() {
				event, err := iter.Next()
				if err != nil {
					return false, err.Error()
				}
				if event.GetEventType() != enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED {
					continue
				}
				accepted := event.GetWorkflowExecutionUpdateAcceptedEventAttributes()
				if accepted.GetAcceptedRequest().GetInput().GetName() == engine.ClaimAttachUpdateName {
					return true, ""
				}
			}
			return false, "the claim is not attached yet"
		}
	}
	// claimed is the run id the cluster's claim of key names.
	// A claim's query is answered by an engine's worker, whose link has just
	// come back. One answered query does not mean the next finds a worker:
	// while the engine's pollers reconnect, the cluster can answer "no poller
	// seen" right after it answered a query of the same claim (proof run
	// 47346021443). So an answer lost on the way (the call
	// cut, cancelled or out of its own time) and "no poller seen" are asked
	// again, within two minutes, and counted; any other error, and a claim
	// that names no run, fails at once.
	claimed := func(t *testing.T, key string) string {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for asked := 0; ; asked++ {
			slot, ok := slotOf(key)
			if !ok {
				t.Fatalf("the claim head of %s has no slot", key)
			}
			call, cancel := context.WithTimeout(s.ctx, 10*time.Second)
			v, err := s.temporal.QueryWorkflow(call, slot.ClaimWorkflowID, slot.ClaimExecution, engine.ClaimQueryName)
			cancel()
			if err == nil {
				if asked > 0 {
					t.Logf("the claim of %s was answered after %d queries no worker answered", key, asked)
				}
				var c engine.Claim
				must.OK(t, v.Get(&c))
				if c.RunID == "" {
					t.Fatalf("the claim of %s names no run", key)
				}
				if c.RunID != slot.RunID {
					t.Fatalf("the claim of %s names run %s, head slot names %s", key, c.RunID, slot.RunID)
				}
				return c.RunID
			}
			if !workersNotBack(err) || time.Now().After(deadline) || s.ctx.Err() != nil {
				t.Fatalf("query the claim of %s: %v", key, err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	// again submits under key twice, answers the run id, and waits for the
	// run to succeed holding its own token.
	// submitKeyed submits under key as a client that follows the engine's
	// refusal does: an unavailable answer that ends "submit again under the
	// same key", or the INTERNAL CLAIM_LIFE_UNREADABLE reading a reconnecting
	// engine's claim life cannot get from the cluster yet, is submitted again,
	// within two minutes, and counted. Any other answer that is not a run
	// fails at once.
	submitKeyed := func(t *testing.T, key string) string {
		t.Helper()
		const instruction = "submit again under the same key"
		deadline := time.Now().Add(2 * time.Minute)
		for refused := 0; ; refused++ {
			out, errOut, code := s.try("-n", "default", "run", "submit", "deploy", "--idempotency-key", key)
			if code == 0 {
				if refused > 0 {
					t.Logf("the submission under %s was refused %d times with %q, as an engine reconnecting answers", key, refused, instruction)
				}
				return parseRunID(t, out)
			}
			told := strings.TrimSpace(errOut)
			transient := strings.Contains(told, "submit run: unavailable:") ||
				(strings.Contains(told, "submit run: internal:") && strings.Contains(told, "CLAIM_LIFE_UNREADABLE"))
			if !transient || !strings.HasSuffix(told, instruction) || time.Now().After(deadline) {
				t.Fatalf("submit under %s: exit %d: %s", key, code, errOut)
			}
			time.Sleep(time.Second)
		}
	}
	again := func(t *testing.T, key string) string {
		t.Helper()
		first := submitKeyed(t, key)
		if second := submitKeyed(t, key); second != first {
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
		lose(t, key, claimOf(key))
		if ids := runsOf(); len(ids) != 0 {
			t.Fatalf("a submission that never heard its claim started %v", ids)
		}
		want := claimed(t, key)
		if got := again(t, key); got != want {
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
		lose(t, key, func() (bool, string) {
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
		want := claimed(t, key)
		if got := again(t, key); got != want {
			t.Fatalf("the key's claim names %s, and the next submission answered %s", want, got)
		}
		if ids := runsOf(); !slices.Equal(ids, append([]string{want}, before...)) && !slices.Equal(ids, append(slices.Clone(before), want)) {
			t.Fatalf("runs %v; want %v and exactly %s", ids, before, want)
		}
	})

	// AGENTS.md §11's run id an engine admitted, started by something else
	// before its real start: the key's claim names an id no engine started,
	// and whoever may write to the cluster's namespace starts it, with
	// another run's start made this id's. It holds no identity; the records
	// the engine wrote for the id stay; and the next submission under the key
	// moves it to an id of its own, which does.
	t.Run("an admitted id started by something else first", func(t *testing.T) {
		s.t = t
		// A start to make the admitted id's from: a run of this subtest's
		// own, so it depends on no other subtest.
		finished := parseRunID(t, s.cli("-n", "default", "run", "submit", "deploy"))
		s.try("-n", "default", "run", "watch", finished)
		s.succeeded(s.get("default", finished))
		const key = "admitted-then-forged"
		// Crash the engine after the head slot is written and before any start:
		// a link loss that ended the submission would delete the candidate's
		// admission record, as any submission that ends before a start is
		// attempted does. The head slot and its admission stay in the store
		// while no run exists, which is the state the forged start meets.
		// Holding downstream answers keeps the engine from hearing Attach and
		// moving on to AdmitStart before the test has seen the slot and killed
		// it.
		liveAddr := s.addr
		t.Cleanup(func() { s.addr = liveAddr })
		doomed := s.replica("ork-admitted-then-forged")
		doomedAddr := s.addr
		s.addr = liveAddr
		must.OK(t, tp.Slow(s.ctx, link, 2*time.Second))
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = tp.Fast(cleanup, link)
		})
		s.addr = doomedAddr
		sub := s.background("-n", "default", "--timeout", "40s", "run", "submit", "deploy", "--idempotency-key", key)
		s.addr = liveAddr
		deadline := time.Now().Add(2 * time.Minute)
		for {
			if _, ok := slotOf(key); ok {
				break
			}
			if time.Now().After(deadline) || !sub.running() {
				t.Fatalf("the admitted claim of %s never wrote its head slot (running=%v exit=%v)\n%s%s",
					key, sub.running(), sub.exit, sub.out.String(), sub.err.String())
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err := doomed.process.Kill(); err != nil {
			t.Fatalf("kill the admitting engine: %v", err)
		}
		<-doomed.exited
		select {
		case <-sub.done:
		case <-time.After(30 * time.Second):
			t.Fatal("the submission to the killed engine did not end")
		}
		if sub.exit == nil {
			t.Fatalf("the submission to the killed engine was answered:\n%s", sub.out.String())
		}
		must.OK(t, tp.Fast(s.ctx, link))
		admitted := claimed(t, key)
		records := func(id string) []string {
			var out []string
			for _, k := range s.recorded("metadata/snapshots", "default", id) {
				if strings.HasPrefix(k, "identity/") {
					out = append(out, k)
				}
			}
			return out
		}
		kept := records(admitted)
		if len(kept) == 0 {
			t.Fatalf("the engine wrote no identity records for %s before its claim", admitted)
		}
		first := s.historyOf(finished)[0].GetWorkflowExecutionStartedEventAttributes()
		input := &commonpb.Payloads{}
		for _, p := range first.GetInput().GetPayloads() {
			input.Payloads = append(input.Payloads, &commonpb.Payload{Metadata: p.GetMetadata(),
				Data: bytes.ReplaceAll(p.GetData(), []byte(finished), []byte(admitted))})
		}
		started, err := s.temporal.WorkflowService().StartWorkflowExecution(s.ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: s.namespace, WorkflowId: admitted, WorkflowType: first.GetWorkflowType(), TaskQueue: first.GetTaskQueue(),
			Input: input, WorkflowRunTimeout: first.GetWorkflowRunTimeout(), Identity: "cluster-writer",
			RequestId: fmt.Sprintf("forged-%s", admitted)})
		must.OKf(t, err, "start %s from the cluster", admitted)
		s.await("the forged execution to end", func() (bool, string) {
			d, err := describeExecution(s.temporal, s.ctx, admitted, started.GetRunId())
			if err != nil {
				return false, err.Error()
			}
			status := d.GetWorkflowExecutionInfo().GetStatus()
			return status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING, status.String()
		})
		if got := s.issued("default", admitted); len(got) != 0 {
			t.Fatalf("the id started by something else was issued %v", got)
		}
		if got := s.recorded(artifacts.AttestedPrefix, "default", admitted); len(got) != 0 {
			t.Fatalf("the engine recorded %v for the id started by something else", got)
		}
		if got := records(admitted); !slices.Equal(got, kept) {
			t.Fatalf("the admitted id's records are %v, were %v", got, kept)
		}
		// The key moves to an id of its own, whose run holds its identity.
		if got := again(t, key); got == admitted {
			t.Fatalf("the key answered the id something else started, %s", admitted)
		}
	})
}

// workersNotBack is a query of a claim that no engine worker answered yet:
// the call lost its way, or the cluster saw no poller of the claim's channel.
func workersNotBack(err error) bool {
	return transportError(err) || strings.Contains(err.Error(), "no poller seen")
}

// transportError is a call that lost its way, not an answer: unavailable,
// cancelled (a stream reset) or out of its own time.
func transportError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded:
		return true
	}
	var unavailable *serviceerror.Unavailable
	var canceled *serviceerror.Canceled
	var deadline *serviceerror.DeadlineExceeded
	return errors.As(err, &unavailable) || errors.As(err, &canceled) || errors.As(err, &deadline) ||
		errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "RST_STREAM")
}
