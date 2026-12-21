//go:build integration

package api_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect"
	"errors"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// idemStack is one API replica over real Temporal (claims, starts and reads),
// a real object store (Orkflow definitions and archives), and the namespace
// registry test double for create/hold edits.
type idemStack struct {
	svc        *api.Service
	client     client.Client
	claimer    *engine.TemporalIdempotency
	archiver   *engine.RunArchiver
	namespace  string
	temporalNS string
	heads      *artifacts.ClaimHeadStore
	deployment string
	nsID       string
}

// idemTemporalClient provisions namespace on the real cluster and waits until
// the cluster can describe it as a usable namespace (a dial can succeed before
// the namespace is visible to every frontend).
func idemTemporalClient(ctx context.Context, t *testing.T, namespace string) client.Client {
	t.Helper()
	address := os.Getenv("ORK_TEMPORAL_ADDRESS")
	if address == "" {
		address = client.DefaultHostPort
	}
	bootstrap, err := client.DialContext(ctx, engine.ClientOptions(client.Options{HostPort: address, Namespace: client.DefaultNamespace}, nil))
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
		c, err := client.DialContext(ctx, engine.ClientOptions(client.Options{HostPort: address, Namespace: namespace}, nil))
		if err == nil {
			_, derr := c.DescribeWorkflow(ctx, "idempotency-namespace-probe", "")
			var missing *serviceerror.NotFound
			if errors.As(derr, &missing) {
				t.Cleanup(c.Close)
				return c
			}
			c.Close()
			if derr == nil {
				derr = errors.New("an execution no test started was described")
			}
			err = derr
		}
		if time.Now().After(deadline) {
			t.Fatalf("namespace %q did not become usable: %v", namespace, err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func startIdemClaimWorker(t *testing.T, c client.Client, queue string, heads *artifacts.ClaimHeadStore) {
	t.Helper()
	w := worker.New(c, queue, worker.Options{
		DisableRegistrationAliasing: true,
		LocalActivityWorkerOnly:     true,
	})
	engine.RegisterWorkflows(w)
	engine.RegisterClaimActivities(w, heads)
	must.OKf(t, w.Start(), "start idempotency claim worker")
	t.Cleanup(w.Stop)
}

func newIdemStack(t *testing.T, ctx context.Context, ttl time.Duration, wrap func(*engine.TemporalStarter) api.RunStarter) *idemStack {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireAuditMinIO(t, cfg)

	stamp := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	namespace := "idem_" + strings.ReplaceAll(stamp, "-", "_")
	temporalNamespace := "ork-idem-" + stamp
	c := idemTemporalClient(ctx, t, temporalNamespace)

	orkflows, err := artifacts.NewS3OrkflowStore(ctx, cfg)
	must.OKf(t, err, "NewS3OrkflowStore")
	archiveStore, err := artifacts.NewS3RunArchive(ctx, cfg)
	must.OKf(t, err, "NewS3RunArchive")
	archiver := engine.NewRunArchiver(archiveStore)

	now := time.Now().UTC()
	registry := newFakeRegistry(&orkstackv1.Namespace{Name: namespace, CreatedAt: timestamppb.New(now)})
	queue := "ork-idem-claims-" + stamp
	heads, err := artifacts.NewS3ClaimHeadStore(ctx, cfg)
	must.OKf(t, err, "NewS3ClaimHeadStore")
	deployment := "idem-dep-" + stamp
	protoKey, err := artifacts.ClaimProtocolKey(deployment, temporalNamespace)
	must.OKf(t, err, "ClaimProtocolKey")
	_, err = heads.PutProtocol(ctx, protoKey, &artifacts.ClaimProtocol{
		FormatVersion: artifacts.ClaimProtocolFormatVersion,
		MinProtocol:   artifacts.ClaimProtocolMin,
		State:         artifacts.ClaimProtocolStateActive,
	}, artifacts.PutConditions{IfAbsent: true})
	must.OKf(t, err, "seed claim protocol record")
	incarnations, err := artifacts.NewIncarnationStore(ctx, cfg)
	must.OKf(t, err, "NewIncarnationStore")
	nsID, err := incarnations.EnsureNamespaceID(ctx, namespace, now)
	must.OKf(t, err, "EnsureNamespaceID")
	startIdemClaimWorker(t, c, queue, heads)
	claimer := engine.NewTemporalIdempotency(c, queue, ttl)
	temporalStarter := engine.NewTemporalStarter(c, task.DefaultQueue)
	var starter api.RunStarter = temporalStarter
	if wrap != nil {
		starter = wrap(temporalStarter)
	}
	svc := api.NewService(api.Config{
		Orkflows:          orkflows,
		Namespaces:        registry,
		Runs:              engine.NewRunStore(),
		Bus:               engine.NewEventBus(),
		Reader:            engine.NewTemporalRunReader(c),
		Starter:           starter,
		Idempotency:       claimer,
		ClaimHeads:        heads,
		DeploymentID:      deployment,
		TemporalNamespace: temporalNamespace,
		Incarnations:      incarnations,
		Capabilities:      &fakeCapabilities{},
		Archive:           archiver,
		ClockSkew:         time.Minute,
	})
	_, err = svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{
		Yaml: helloYAML(t), Namespace: namespace,
	}))
	must.OKf(t, err, "ApplyOrkflow in %s", namespace)
	return &idemStack{svc: svc, client: c, claimer: claimer, archiver: archiver,
		namespace: namespace, temporalNS: temporalNamespace,
		heads: heads, deployment: deployment, nsID: nsID}
}

// cleanupClaim terminates the claim execution behind key when the test ends,
// so the test namespace does not keep a timer running for the claim's whole
// life.
func (s *idemStack) cleanupClaim(t *testing.T, key string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		headKey, err := artifacts.ClaimHeadKey(s.deployment, s.temporalNS, s.nsID, s.namespace+"/"+key)
		if err != nil {
			return
		}
		head, _, err := s.heads.GetHead(ctx, headKey)
		if err != nil || head == nil {
			return
		}
		for i := range head.Slots {
			slot := &head.Slots[i]
			if slot.ClaimWorkflowID != "" {
				_ = s.client.TerminateWorkflow(ctx, slot.ClaimWorkflowID, slot.ClaimExecution, "integration test cleanup")
			}
		}
	})
}

func (s *idemStack) setHold(t *testing.T, ctx context.Context, reason string) {
	t.Helper()
	got, err := s.svc.GetNamespace(ctx, connect.NewRequest(&orkstackv1.GetNamespaceRequest{Name: s.namespace}))
	must.OKf(t, err, "GetNamespace(%s)", s.namespace)
	doc := got.Msg.GetNamespace()
	if reason == "" {
		doc.Hold = nil
	} else {
		doc.Hold = &orkstackv1.NamespaceHold{Reason: reason}
	}
	_, err = s.svc.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: doc}))
	must.OKf(t, err, "UpdateNamespace(%s)", s.namespace)
}

func (s *idemStack) submit(ctx context.Context, msg *orkstackv1.SubmitRunRequest) (*orkstackv1.SubmitRunResponse, error) {
	msg.Namespace = s.namespace
	resp, err := s.svc.SubmitRun(ctx, connect.NewRequest(msg))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// countIdemRuns polls standard visibility until the namespace holds want run
// workflows, returning at once if a second one appears.
func (s *idemStack) countIdemRuns(ctx context.Context, t *testing.T, want int64) int64 {
	t.Helper()
	query := fmt.Sprintf("WorkflowType = %q", engine.RunWorkflowType)
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := s.client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
			Namespace: s.temporalNS,
			Query:     query,
		})
		must.OKf(t, err, "CountWorkflow(%s)", query)
		if resp.GetCount() > want {
			t.Fatalf("namespace holds %d run workflows, want %d", resp.GetCount(), want)
		}
		if resp.GetCount() == want {
			return resp.GetCount()
		}
		if time.Now().After(deadline) {
			t.Fatalf("namespace holds %d run workflows, want %d within %s", resp.GetCount(), want, 30*time.Second)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func archiveReducedSource(t *testing.T, ctx context.Context, archiver *engine.RunArchiver, namespace, id, orkflow, version string) {
	t.Helper()
	big, err := structpb.NewStruct(map[string]any{"blob": strings.Repeat("x", 4096)})
	must.OKf(t, err, "NewStruct")
	full := &orkstackv1.Run{
		Id: id, Namespace: namespace, OrkflowName: orkflow, OrkflowVersion: version,
		Status:   orkstackv1.Status_STATUS_SUCCEEDED,
		Origin:   &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT},
		Input:    &orkstackv1.Payload{Data: big},
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "a", Status: orkstackv1.Status_STATUS_SUCCEEDED}},
	}
	bare := proto.Clone(full).(*orkstackv1.Run)
	bare.TaskRuns, bare.Input, bare.Output = nil, nil, nil
	fits, err := engine.MarshalRunArchiveStating(bare, nil,
		[]string{engine.RunRowsTooLargeSentence, engine.RunPayloadsTooLargeSentence})
	must.OKf(t, err, "MarshalRunArchiveStating")
	must.OKf(t, archiver.WithBodyLimit(int64(len(fits))).Archive(ctx, full, nil), "archive reduced source")
	loaded, err := archiver.LoadRun(ctx, id)
	must.OKf(t, err, "load reduced source")
	if !engine.ArchiveDroppedPayloads(loaded) {
		t.Fatalf("archived source %s did not drop its input; archive_losses=%v", id, loaded.GetArchiveLosses())
	}
}

// TestIntegration_Idempotency_ARetryUnderAHoldIsAnswered: one keyed submit
// starts a run on real Temporal; a namespace hold then refuses a new key, but
// the identical retry is answered with its run and starts none.
func TestIntegration_Idempotency_ARetryUnderAHoldIsAnswered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	stack := newIdemStack(t, ctx, time.Hour, nil)

	stack.cleanupClaim(t, "hold-key")
	req := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", Input: inputURL(t, "https://a.example"), IdempotencyKey: "hold-key"}
	first, err := stack.submit(ctx, req)
	must.OKf(t, err, "first keyed submit")
	firstID := first.GetRun().GetId()
	stack.countIdemRuns(ctx, t, 1)

	stack.setHold(t, ctx, "partner CI loop")
	if _, err := stack.submit(ctx, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", Input: inputURL(t, "https://a.example"), IdempotencyKey: "another-key"}); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("a new key under the hold = %v, want FAILED_PRECONDITION", err)
	}
	repeat, err := stack.submit(ctx, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", Input: inputURL(t, "https://a.example"), IdempotencyKey: "hold-key"})
	must.OKf(t, err, "keyed retry under the hold")
	if repeat.GetRun().GetId() != firstID {
		t.Fatalf("retry answered %s, want %s", repeat.GetRun().GetId(), firstID)
	}
	stack.countIdemRuns(ctx, t, 1)
}

// TestIntegration_Idempotency_ARunAgainRetryAfterItsSourceWasArchivedReduced:
// after the source lost its input in a real archive, a run again sent with its
// own input starts a run, and the shipped clients' key-only retry is answered
// with that run by its claim's snapshot; a no-key request with no input is
// refused by the source check.
func TestIntegration_Idempotency_ARunAgainRetryAfterItsSourceWasArchivedReduced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	stack := newIdemStack(t, ctx, time.Hour, nil)
	const sourceID = "ork-source"
	archiveReducedSource(t, ctx, stack.archiver, stack.namespace, sourceID, "hello_ork", "0.2.0")

	stack.cleanupClaim(t, "again-key")
	if _, err := stack.submit(ctx, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: sourceID}); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("no-input run again of a reduced source = %v, want FAILED_PRECONDITION", err)
	}
	first, err := stack.submit(ctx, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", OrkflowVersion: "0.2.0",
		SourceRunId: sourceID, Input: inputURL(t, "https://a.example"), IdempotencyKey: "again-key"})
	must.OKf(t, err, "first run again with input")
	firstID := first.GetRun().GetId()
	stack.countIdemRuns(ctx, t, 1)

	for _, msg := range []*orkstackv1.SubmitRunRequest{
		{OrkflowName: "hello_ork", OrkflowVersion: "0.2.0", SourceRunId: sourceID, IdempotencyKey: "again-key"},
		{SourceRunId: sourceID, IdempotencyKey: "again-key"},
	} {
		got, err := stack.submit(ctx, msg)
		must.OKf(t, err, "key-only retry %+v", msg)
		if got.GetRun().GetId() != firstID {
			t.Fatalf("retry answered %s, want %s", got.GetRun().GetId(), firstID)
		}
	}
	stack.countIdemRuns(ctx, t, 1)
}

// failFirstStart is a real Temporal starter whose first start fails
// transiently, leaving a real claim bound to an unstarted run id so the fence
// can be tested against real Temporal. It fakes a start failure on demand,
// which a real cluster cannot be made to produce at a chosen instant.
type failFirstStart struct {
	*engine.TemporalStarter
	mu     sync.Mutex
	fail   bool
	failed bool
}

func (s *failFirstStart) StartRun(ctx context.Context, runID string, wf *orkstackv1.Orkflow, input *orkstackv1.Payload, plan engine.RunPlan) error {
	s.mu.Lock()
	if s.fail {
		s.fail = false
		s.failed = true
		s.mu.Unlock()
		return serviceerror.NewInvalidArgument("injected definite start refusal after the claim landed")
	}
	s.mu.Unlock()
	return s.TemporalStarter.StartRun(ctx, runID, wf, input, plan)
}

// TestIntegration_Idempotency_NoClaimedIdStartsAfterItsKeyIsReclaimed: a
// keyed submit whose StartRun is definitely refused records the failure and
// clears its admitted attempt token; the claim stays held until its TTL, then
// its release activity removes the head slot. A later submit under the same
// key creates a fresh claim and starts a new run id; the refused claimed id
// never becomes a Temporal run.
func TestIntegration_Idempotency_NoClaimedIdStartsAfterItsKeyIsReclaimed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const ttl = 3 * time.Second
	var flaky *failFirstStart
	stack := newIdemStack(t, ctx, ttl, func(s *engine.TemporalStarter) api.RunStarter {
		flaky = &failFirstStart{TemporalStarter: s, fail: true}
		return flaky
	})
	const key = "reclaimed-key"
	stack.cleanupClaim(t, key)
	req := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", Input: inputURL(t, "https://a.example"), IdempotencyKey: key}
	if _, err := stack.submit(ctx, req); err == nil {
		t.Fatal("submit succeeded despite the injected definite start refusal")
	}
	if !flaky.failed {
		t.Fatal("the injected start failure was not used")
	}
	headKey, err := artifacts.ClaimHeadKey(stack.deployment, stack.temporalNS, stack.nsID, stack.namespace+"/"+key)
	must.OKf(t, err, "ClaimHeadKey")
	head, _, err := stack.heads.GetHead(ctx, headKey)
	must.OKf(t, err, "GetHead after refused start")
	slot := head.Slot(artifacts.ClaimSlotShared)
	if slot == nil || slot.RunID == "" || slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" {
		t.Fatalf("head after refused start = %+v, want an active slot naming the claimed run", head)
	}
	claimedID := slot.RunID

	// Wait for the claim's TTL: its refused attempt token was withdrawn, so
	// the workflow seals, releases its slot and completes.
	deadline := time.Now().Add(45 * time.Second)
	for {
		head, _, err = stack.heads.GetHead(ctx, headKey)
		must.OKf(t, err, "GetHead waiting for TTL release")
		desc, derr := stack.claimer.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
		if head != nil && head.Slot(artifacts.ClaimSlotShared) == nil && derr == nil &&
			desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("claim did not release at its TTL within 45s: head=%+v desc=%+v err=%v", head, desc, derr)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}

	// The key is free normally: a fresh claim and run start, and the refused
	// claimed id never exists in the cluster.
	resp, err := stack.submit(ctx, req)
	must.OKf(t, err, "submit after the claim released")
	if resp.GetRun().GetId() == claimedID {
		t.Fatalf("the refused claimed id %s was started after the key was reclaimed", claimedID)
	}
	if _, derr := stack.client.DescribeWorkflow(ctx, claimedID, ""); derr == nil {
		t.Fatalf("the refused claimed id %s exists in the cluster", claimedID)
	} else {
		var missing *serviceerror.NotFound
		if !errors.As(derr, &missing) {
			t.Fatalf("describing the refused claimed id %s = %v, want NotFound", claimedID, derr)
		}
	}
	stack.countIdemRuns(ctx, t, 1)
}
