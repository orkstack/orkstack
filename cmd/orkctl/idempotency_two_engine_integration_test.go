//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/bootwait"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// idempotencyKey is the key both replicas submit under, and submittedInto is
// the ork namespace they submit it into: neither request names one, and an
// unnamed namespace means the default. Together they are the coordinate whose
// digest addresses the durable claim head, so the test can read the slot that
// holds the key without asking the implementation what the claim execution was
// called.
const (
	idempotencyKey = "two-engine-key"
	submittedInto  = artifacts.DefaultNamespace
)

// TestIntegration_TwoEnginesDedupeOneIdempotencyKey proves two engine replicas
// dedupe one idempotency key. Two real `ork` processes share one Temporal
// namespace, one Orker queue and one MinIO bucket — the production topology
// behind a load balancer — and receive the same idempotency key at the same
// moment.
//
// A process-local dedupe map cannot survive this: the replicas hold two maps
// and two run stores, so each one believes it is the first to see the key and
// starts its own run. The assertions below are what a server-side authority
// makes true and a process-local one cannot.
//
// Isolation (AGENTS.md §11.1): the namespace is unique per test run, because the
// central assertion counts every RunWorkflow execution in the namespace. That
// count is only a statement about this test if nothing else shares it.
func TestIntegration_TwoEnginesDedupeOneIdempotencyKey(t *testing.T) {
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()

	artifactCfg := artifacts.ConfigFromEnv()
	artifactCfg.Backend = artifacts.BackendS3
	requireObjectStoreForIdempotency(t, artifactCfg)

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	namespace := isolatedNamespace()
	t.Logf("namespace %s", namespace)
	temporalClient := dialIsolatedNamespace(ctx, t, address, namespace)
	// A claim is held for its TTL by design, so the test terminates its own
	// running claim workflows rather than leaving a 24-hour execution behind
	// on the dev cluster.
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		terminateClaimWorkflows(cleanup, t, temporalClient, namespace)
	})

	enginePath := testbin.Path(t, "./cmd/ork")
	orkerPath := testbin.Path(t, "./cmd/orker")

	queue := idempotencyTaskQueue()
	startIdempotencyOrker(ctx, t, temporalClient, orkerPath, address, namespace, queue)
	replicaA := startReplica(ctx, t, "ork-A", enginePath, address, namespace, queue)
	replicaB := startReplica(ctx, t, "ork-B", enginePath, address, namespace, queue)
	replicaA.awaitReady(ctx, t)
	replicaB.awaitReady(ctx, t)

	// The orkflow is applied through A only. B answers for it because both
	// replicas read the same durable store, which is what makes them replicas
	// rather than two independent engines.
	orkflowName := fmt.Sprintf("idem_%d_%d", os.Getpid(), time.Now().UnixNano())
	if _, err := replicaA.flows.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{
		Yaml: idempotencyOrkflowYAML(orkflowName),
	})); err != nil {
		t.Fatalf("ApplyOrkflow on replica A: %v", err)
	}
	awaitOrkflowVisible(ctx, t, replicaB.flows, orkflowName)

	// ---- the race: one key, two replicas, released together ------------------
	type submission struct {
		replica string
		run     *orkstackv1.Run
		err     error
	}
	results := make([]submission, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, replica := range []*engineReplica{replicaA, replicaB} {
		wg.Add(1)
		go func(i int, replica *engineReplica) {
			defer wg.Done()
			<-start
			response, err := replica.runs.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
				OrkflowName:    orkflowName,
				IdempotencyKey: idempotencyKey,
			}))
			results[i] = submission{replica: replica.name, err: err}
			if err == nil {
				results[i].run = response.Msg.GetRun()
			}
		}(i, replica)
	}
	close(start)
	wg.Wait()

	for _, got := range results {
		if got.err != nil {
			t.Fatalf("SubmitRun on %s: %v", got.replica, got.err)
		}
	}

	// ---- both callers see one run -------------------------------------------
	a, b := results[0].run, results[1].run
	t.Logf("%s returned run %s", results[0].replica, a.GetId())
	t.Logf("%s returned run %s", results[1].replica, b.GetId())
	if a.GetId() != b.GetId() {
		t.Fatalf("one idempotency key produced two runs: %s returned %q, %s returned %q",
			results[0].replica, a.GetId(), results[1].replica, b.GetId())
	}
	runID := a.GetId()

	// Both descriptions have to be of the same run. The loser answers from the
	// claim, so the orkflow it reports is the one the winner claimed under.
	for i, run := range []*orkstackv1.Run{a, b} {
		if run.GetOrkflowName() != orkflowName || run.GetOrkflowVersion() != "0.1.0" {
			t.Errorf("%s described the run as %s@%s, want %s@0.1.0",
				results[i].replica, run.GetOrkflowName(), run.GetOrkflowVersion(), orkflowName)
		}
	}

	// ---- the server's own count: exactly one run execution ------------------
	// Held over a settle window so an eventually consistent visibility index
	// cannot report "one" merely because the second run has not landed yet.
	assertSingleRunExecution(ctx, t, temporalClient, namespace, runID)

	// ---- the claim head: one slot naming one claim execution ----------------
	// The head record is the server-side authority both replicas race to CAS:
	// one slot must bind the key to the winning run and to exactly one claim
	// workflow execution. The claim workflow id is unique per attempt and
	// token, so the head names it rather than deriving it from the key alone;
	// the head key itself is scoped by the shared namespace/key coordinate.
	heads, err := artifacts.NewS3ClaimHeadStore(ctx, artifactCfg)
	must.OKf(t, err, "NewS3ClaimHeadStore")
	headKey := claimHeadKeyFor(t, task.DeploymentFromEnv().Name, namespace, submittedInto+"/"+idempotencyKey)
	head, _, err := heads.GetHead(ctx, headKey)
	must.OKf(t, err, "GetHead(%s)", headKey)
	if head == nil {
		t.Fatalf("no claim head at %s", headKey)
	}
	if head.State != artifacts.ClaimHeadStateActive || len(head.Slots) != 1 {
		t.Fatalf("claim head = %+v, want active with one slot", head)
	}
	slot := &head.Slots[0]
	if slot.Slot != artifacts.ClaimSlotShared || slot.SlotState != artifacts.ClaimSlotStateActive ||
		slot.BindingState != artifacts.ClaimBindingSynced || slot.RunID != runID ||
		slot.Fingerprint == "" || slot.Identity.OrkflowName != orkflowName ||
		slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" {
		t.Fatalf("claim slot = %+v, want one active synced shared slot binding %s", slot, runID)
	}
	if !strings.HasPrefix(slot.ClaimWorkflowID, engine.ClaimWorkflowIDPrefix) ||
		len(slot.ClaimWorkflowID) != len(engine.ClaimWorkflowIDPrefix)+32 {
		t.Fatalf("claim workflow id = %q, want %s + 32 hex", slot.ClaimWorkflowID, engine.ClaimWorkflowIDPrefix)
	}
	assertSingleClaimExecution(ctx, t, temporalClient, namespace, slot)
	claimID := slot.ClaimWorkflowID

	// ---- the claimed run is real, and it executes ---------------------------
	// Asked of the server, not of a replica: which replica's projection worker
	// executed a given lifecycle event is arbitrary, so a run's live status in
	// one process's read model is not a fact about the run. What both replicas
	// must do here is resolve the claimed id to the claimed orkflow.
	awaitWorkflowCompleted(ctx, t, temporalClient, runID)
	for _, replica := range []*engineReplica{replicaA, replicaB} {
		got, err := replica.runs.GetRun(ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: runID}))
		must.OKf(t, err, "GetRun(%s) on %s", runID, replica.name)
		if got.Msg.GetRun().GetId() != runID ||
			got.Msg.GetRun().GetOrkflowName() != orkflowName {
			t.Errorf("%s answers GetRun(%s) with %s@%s", replica.name, runID,
				got.Msg.GetRun().GetId(), got.Msg.GetRun().GetOrkflowName())
		}
	}

	// ---- the binding outlives the run: a later repeat still dedupes ---------
	for _, replica := range []*engineReplica{replicaA, replicaB} {
		repeat, err := replica.runs.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
			OrkflowName:    orkflowName,
			IdempotencyKey: idempotencyKey,
		}))
		must.OKf(t, err, "repeat SubmitRun on %s", replica.name)
		if got := repeat.Msg.GetRun().GetId(); got != runID {
			t.Errorf("repeat submission on %s returned %q, want the claimed run %q",
				replica.name, got, runID)
		}
	}
	assertSingleRunExecution(ctx, t, temporalClient, namespace, runID)
	writeIdempotencyTranscript(t, namespace, runID, claimID, results[0].replica, results[1].replica)
}

// claimHeadKeyFor restates the documented claim-head object key:
// metadata/idempotency/keys/<sha256(deploymentID || 0x1F || temporalNamespace ||
// 0x1F || namespaceIncarnationID || 0x1F || shared coordinate)>.json.
// Restating it here rather than calling artifacts.ClaimHeadKey is deliberate:
// this test has to be able to disagree with the implementation about where the
// head lives. The coordinate is namespace/key, scoped by the namespace's
// incarnation, deployment and Temporal namespace, so one unscoped or
// un-incarnated key would be shared by the whole deployment.
func claimHeadKeyFor(t *testing.T, deployment, temporalNamespace, shared string) string {
	t.Helper()
	h := sha256.New()
	h.Write([]byte(deployment))
	h.Write([]byte{0x1f})
	h.Write([]byte(temporalNamespace))
	h.Write([]byte{0x1f})
	h.Write([]byte(artifacts.DefaultNamespaceID))
	h.Write([]byte{0x1f})
	h.Write([]byte(shared))
	return "metadata/idempotency/keys/" + hex.EncodeToString(h.Sum(nil)) + ".json"
}

// assertSingleRunExecution asserts the namespace holds exactly one RunWorkflow
// execution, and that it is the run both callers were told about.
//
// The count is polled over a settle window rather than read once: standard
// visibility is updated asynchronously, so a single read taken immediately
// after the submissions could report one execution while a second one is still
// in flight — the exact failure this test exists to catch.
func assertSingleRunExecution(
	ctx context.Context,
	t *testing.T,
	c client.Client,
	namespace, runID string,
) {
	t.Helper()
	const settle = 8 * time.Second
	deadline := time.Now().Add(settle)
	var ids []string
	for {
		ids = listExecutions(ctx, t, c, namespace,
			fmt.Sprintf("WorkflowType = %q", engine.RunWorkflowType))
		if len(ids) > 1 {
			t.Fatalf("namespace %s holds %d RunWorkflow executions %v, want exactly one: "+
				"the idempotency key started a run on each replica", namespace, len(ids), ids)
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if len(ids) != 1 {
		t.Fatalf("namespace %s holds %d RunWorkflow executions %v, want exactly one",
			namespace, len(ids), ids)
	}
	if ids[0] != runID {
		t.Fatalf("the only run execution is %q, but both callers were told %q", ids[0], runID)
	}
}

// assertSingleClaimExecution asserts the namespace holds exactly one
// ClaimHeadWorkflow execution, it is the one the head slot names, and its
// binding names the same run.
func assertSingleClaimExecution(
	ctx context.Context,
	t *testing.T,
	c client.Client,
	namespace string,
	slot *artifacts.ClaimSlot,
) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ids := listExecutions(ctx, t, c, namespace,
			fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = \"Running\"", engine.ClaimHeadWorkflowType))
		switch {
		case len(ids) == 1 && ids[0] == slot.ClaimWorkflowID:
			t.Logf("claim workflow %s holds the key", ids[0])
			described, err := describeExecution(c, ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
			must.OKf(t, err, "describe claim %s/%s", slot.ClaimWorkflowID, slot.ClaimExecution)
			if got := described.GetWorkflowExecutionInfo().GetExecution().GetRunId(); got != slot.ClaimExecution {
				t.Fatalf("claim workflow %s is execution %q, head slot names %q",
					slot.ClaimWorkflowID, got, slot.ClaimExecution)
			}
			value, err := c.QueryWorkflow(ctx, slot.ClaimWorkflowID, slot.ClaimExecution, engine.ClaimQueryName)
			must.OKf(t, err, "query claim %s/%s", slot.ClaimWorkflowID, slot.ClaimExecution)
			var claim engine.Claim
			must.OKf(t, value.Get(&claim), "decode claim %s/%s", slot.ClaimWorkflowID, slot.ClaimExecution)
			if claim.RunID != slot.RunID {
				t.Fatalf("claim workflow %s/%s names run %q, head slot names %q",
					slot.ClaimWorkflowID, slot.ClaimExecution, claim.RunID, slot.RunID)
			}
			return
		case len(ids) > 0:
			t.Fatalf("namespace %s holds running claim executions %v, want exactly [%s]",
				namespace, ids, slot.ClaimWorkflowID)
		}
		if time.Now().After(deadline) {
			t.Fatalf("namespace %s holds no running claim workflow, want [%s]",
				namespace, slot.ClaimWorkflowID)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// terminateClaimWorkflows terminates every running claim execution in one
// test's private Temporal namespace. It never touches another test: the
// namespace is the stack's own.
func terminateClaimWorkflows(ctx context.Context, t *testing.T, c client.Client, namespace string) {
	t.Helper()
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: namespace,
		Query:     fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = \"Running\"", engine.ClaimHeadWorkflowType),
	})
	if err != nil {
		t.Logf("cleanup: list claim executions in %s: %v", namespace, err)
		return
	}
	for _, execution := range resp.GetExecutions() {
		id := execution.GetExecution().GetWorkflowId()
		run := execution.GetExecution().GetRunId()
		if err := c.TerminateWorkflow(ctx, id, run, "integration test cleanup"); err != nil {
			t.Logf("cleanup: terminate claim %s/%s: %v", id, run, err)
		}
	}
}

// listExecutions runs a visibility query and returns the matching workflow ids.
func listExecutions(
	ctx context.Context,
	t *testing.T,
	c client.Client,
	namespace, query string,
) []string {
	t.Helper()
	var ids []string
	var token []byte
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace:     namespace,
			Query:         query,
			NextPageToken: token,
		})
		must.OKf(t, err, "ListWorkflow(%s)", query)
		for _, execution := range resp.GetExecutions() {
			ids = append(ids, execution.GetExecution().GetWorkflowId())
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			return ids
		}
	}
}

// awaitWorkflowCompleted waits for the claimed run's Temporal execution to
// close successfully. The status comes from the server, so it is the same
// answer whichever replica started the run and whichever executed its events.
func awaitWorkflowCompleted(ctx context.Context, t *testing.T, c client.Client, runID string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	var last enumspb.WorkflowExecutionStatus
	for time.Now().Before(deadline) {
		described, err := describeExecution(c, ctx, runID, "")
		if err == nil {
			last = described.GetWorkflowExecutionInfo().GetStatus()
			switch last {
			case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
				t.Logf("run %s completed on the cluster", runID)
				return
			case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
			default:
				t.Fatalf("run %s closed as %s, want COMPLETED", runID, last)
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("run %s did not complete within the deadline (last status %s)", runID, last)
}

// engineReplica is one running `ork` process and the Connect clients aimed at
// it.
type engineReplica struct {
	name  string
	addr  string
	runs  orkstackv1connect.RunServiceClient
	flows orkstackv1connect.OrkflowServiceClient
	// exited closes when the process exits; awaitReady ends its wait on it.
	// Nil means the replica's process is not tracked, and the wait runs to its
	// deadline.
	exited <-chan struct{}
}

// awaitReady waits for the replica's API to answer. A slow boot is tolerated up
// to bootwait.Deadline and recorded past bootwait.WarnAfter, and a replica
// whose process has exited fails the wait at once.
func (r *engineReplica) awaitReady(ctx context.Context, t *testing.T) {
	t.Helper()
	_, err := bootwait.Wait{What: fmt.Sprintf("%s at %s", r.name, r.addr), Exited: r.exited, Logf: t.Logf}.Until(ctx,
		func(ctx context.Context) error {
			_, err := r.flows.ListOrkflows(ctx, connect.NewRequest(&orkstackv1.ListOrkflowsRequest{}))
			return err
		})
	must.OK(t, err)
}

// startReplica boots one real `ork` process on its own port, sharing the
// namespace, the Orker queue and the MinIO bucket with its sibling. extraEnv
// is appended to its environment.
func startReplica(
	ctx context.Context,
	t *testing.T,
	name, enginePath, temporalAddr, namespace, queue string,
	extraEnv ...string,
) *engineReplica {
	t.Helper()
	p := launch(ctx, t, name, enginePath, append([]string{
		"ORK_HTTP_ADDR=" + listenaddr.Loopback,
		"ORK_TEMPORAL_ADDRESS=" + temporalAddr,
		"ORK_TEMPORAL_NAMESPACE=" + namespace,
		"ORK_ORKER_QUEUE=" + queue,
		"ORK_ARTIFACT_BACKEND=s3",
	}, extraEnv...)...)
	// The address the replica bound, from its own log: it reaches this replica
	// and no other process, so awaitReady's probe can only be answered by it.
	addr, exited := p.api(ctx, t), p.exited
	httpClient := h2cClient(t)
	baseURL := "http://" + addr
	return &engineReplica{
		name:   name,
		addr:   addr,
		runs:   orkstackv1connect.NewRunServiceClient(httpClient, baseURL),
		flows:  orkstackv1connect.NewOrkflowServiceClient(httpClient, baseURL),
		exited: exited,
	}
}

// startIdempotencyOrker boots the one Orker both replicas dispatch to.
func startIdempotencyOrker(
	ctx context.Context,
	t *testing.T,
	temporalClient client.Client,
	orkerPath, temporalAddr, namespace, queue string,
) {
	t.Helper()
	startProcess(ctx, t, "orker", orkerPath,
		"ORK_TEMPORAL_ADDRESS="+temporalAddr,
		"ORK_TEMPORAL_NAMESPACE="+namespace,
		"ORK_ORKER_QUEUE="+queue,
		"ORK_ORKER_WORKDIR="+bindableOrkerWorkRoot(t),
		"ORK_ARTIFACT_BACKEND=s3",
	)
	awaitActivityPoller(ctx, t, temporalClient, queue)
}

// awaitActivityPoller waits for Temporal's cluster-visible readiness fact.
// Process startup alone is insufficient: submit deliberately refuses a pool
// until its activity poller is registered.
func awaitActivityPoller(ctx context.Context, t *testing.T, temporalClient client.Client, queue string) {
	t.Helper()
	deadline := time.NewTimer(90 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error
	for {
		description, err := temporalClient.DescribeTaskQueueEnhanced(ctx, client.DescribeTaskQueueEnhancedOptions{
			TaskQueue:      queue,
			TaskQueueTypes: []client.TaskQueueType{client.TaskQueueTypeActivity},
			ReportPollers:  true,
			Versions:       &client.TaskQueueVersionSelection{AllActive: true, Unversioned: true},
		})
		lastErr = err
		if err == nil {
			//lint:ignore SA1019 the SDK's VersioningInfo is the routing state and holds no pollers; VersionsInfo is the only field the SDK has for a channel's poller records
			for _, version := range description.VersionsInfo {
				if len(version.TypesInfo[client.TaskQueueTypeActivity].Pollers) > 0 {
					t.Logf("Orker activity poller ready on %s", queue)
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for Orker activity poller on %s: %v", queue, ctx.Err())
		case <-deadline.C:
			t.Fatalf("Orker activity poller on %s did not become ready: %v", queue, lastErr)
		case <-ticker.C:
		}
	}
}

// h2cClient dials the engine's h2c Connect server.
func h2cClient(t *testing.T) *http.Client {
	t.Helper()
	transport := &http.Transport{}
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetUnencryptedHTTP2(true)
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}

// awaitOrkflowVisible waits until a replica that never applied the orkflow can
// read it, which is the durable store propagating rather than a cache warming.
func awaitOrkflowVisible(
	ctx context.Context,
	t *testing.T,
	flows orkstackv1connect.OrkflowServiceClient,
	name string,
) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := flows.GetOrkflow(ctx,
			connect.NewRequest(&orkstackv1.GetOrkflowRequest{Name: name})); err == nil {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("the second replica never saw orkflow %q in the durable store", name)
}

// idempotencyOrkflowYAML is a one-task orkflow whose work is trivial: this
// test is about which run starts, not about what it does. The task names no
// queue, so the engine binds it to the Orker queue both replicas dispatch to.
func idempotencyOrkflowYAML(name string) string {
	return fmt.Sprintf(`apiVersion: orkstack/v1
kind: Orkflow
name: %s
version: "0.1.0"
description: two-replica idempotency probe.
tasks:
  - id: echo
    uses: shell
    with:
      op: exec
      command: ["sh", "-c", "echo idempotent"]
`, name)
}

// isolatedNamespace names a Temporal namespace this test run alone uses. The
// operator's ORK_TEMPORAL_NAMESPACE is kept as the prefix so the isolation
// choice from AGENTS.md §11.1 stays visible in `temporal workflow list`.
func isolatedNamespace() string {
	base := os.Getenv("ORK_TEMPORAL_NAMESPACE")
	if base == "" {
		base = "ork-idempotency"
	}
	return fmt.Sprintf("%s-%d-%d", base, os.Getpid(), time.Now().UnixNano()%1_000_000_000)
}

// dialIsolatedNamespace provisions the test's namespace and returns a client
// bound to it, retrying the first dial because a freshly registered namespace
// is not immediately in the frontend's cache.
func dialIsolatedNamespace(
	ctx context.Context,
	t *testing.T,
	address, namespace string,
) client.Client {
	t.Helper()
	bootstrap, err := client.DialContext(ctx, client.Options{
		HostPort:  address,
		Namespace: client.DefaultNamespace,
	})
	if err != nil {
		infraAbsent(t, "cannot dial temporal at %s: %v", address, err)
	}
	if err := task.EnsureNamespace(ctx, bootstrap, namespace); err != nil {
		bootstrap.Close()
		t.Fatalf("provision namespace %q: %v", namespace, err)
	}
	bootstrap.Close()

	deadline := time.Now().Add(60 * time.Second)
	for {
		c, err := client.DialContext(ctx, client.Options{HostPort: address, Namespace: namespace})
		if err == nil {
			if _, probe := c.DescribeTaskQueue(ctx, idempotencyTaskQueue(), 0); probe == nil {
				t.Cleanup(c.Close)
				return c
			}
			c.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("namespace %q did not become usable: %v", namespace, err)
		}
		time.Sleep(time.Second)
	}
}

// idempotencyTaskQueue names the Orker queue for this test process.
func idempotencyTaskQueue() string {
	return fmt.Sprintf("ork-idem-%d", os.Getpid())
}

// requireObjectStoreForIdempotency skips when the dev object store is absent, so the
// suite reports "skipped", never a false failure, without infrastructure — and
// fails instead under ORK_REQUIRE_INFRA, where the absence IS the failure
// (see infraAbsent).
func requireObjectStoreForIdempotency(t *testing.T, cfg artifacts.Config) {
	t.Helper()
	if _, err := url.Parse(cfg.S3Endpoint); err != nil {
		infraAbsent(t, "object store endpoint %q is unusable: %v", cfg.S3Endpoint, err)
	}
	health := strings.TrimRight(cfg.S3Endpoint, "/") + "/"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, health, nil)
	if err != nil {
		infraAbsent(t, "object store health request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		infraAbsent(t, "object store (SeaweedFS) not reachable at %s (%v); run `make infra-up`", health, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusForbidden {
		infraAbsent(t, "object store health %s returned %d; run `make infra-up`", health, resp.StatusCode)
	}
	t.Logf("object store health %s -> %d", health, resp.StatusCode)
}

// writeIdempotencyTranscript records the transcript under ORK_PROOF_DIR when
// it is set.
func writeIdempotencyTranscript(t *testing.T, namespace, runID, claimID, replicaA, replicaB string) {
	t.Helper()
	var out strings.Builder
	fmt.Fprintf(&out, "# two engine replicas, one idempotency key (%s)\n",
		time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&out, "namespace           %s\n", namespace)
	fmt.Fprintf(&out, "idempotency key     %s\n", idempotencyKey)
	fmt.Fprintf(&out, "claim coordinate    %s/%s\n", submittedInto, idempotencyKey)
	fmt.Fprintf(&out, "claim workflow id   %s\n", claimID)
	fmt.Fprintf(&out, "%s returned run    %s\n", replicaA, runID)
	fmt.Fprintf(&out, "%s returned run    %s\n", replicaB, runID)
	fmt.Fprintf(&out, "RunWorkflow executions in the namespace: 1\n")
	proof.Write(t, "orkctl", "idempotency-two-replicas.txt", []byte(out.String()))
}
