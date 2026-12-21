//go:build integration

package api_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// protocolStack is one API replica over real Temporal and real SeaweedFS claim
// heads: the claim worker runs ClaimHeadWorkflow and its release local
// activity against the same S3 bucket the service CASes. The namespace is the
// built-in default, whose incarnation id is fixed, so each stack needs no
// namespace registry document; the deployment and Temporal namespace are
// unique per stack so every claim head and protocol record is its own.
type protocolStack struct {
	*idemStack
	heads      *artifacts.ClaimHeadStore
	cfg        artifacts.Config
	deployment string
	queue      string
	registry   *fakeRegistry
}

type protocolOptions struct {
	ttl          time.Duration
	protocol     *artifacts.ClaimProtocol
	omitProtocol bool
	capabilities engine.CapabilityChecker
	wrap         func(*engine.TemporalIdempotency) api.IdempotencyClaimer
}

// newProtocolStack builds a protocol-active stack unless the test asks for an
// absent, pre_protocol, activating or reserved record.
func newProtocolStack(t *testing.T, ctx context.Context, opts protocolOptions) *protocolStack {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireAuditMinIO(t, cfg)

	stamp := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	temporalNamespace := "ork-prot-" + stamp
	deployment := "prot-dep-" + stamp
	c := idemTemporalClient(ctx, t, temporalNamespace)

	orkflows, err := artifacts.NewS3OrkflowStore(ctx, cfg)
	must.OKf(t, err, "NewS3OrkflowStore")
	archiveStore, err := artifacts.NewS3RunArchive(ctx, cfg)
	must.OKf(t, err, "NewS3RunArchive")
	archiver := engine.NewRunArchiver(archiveStore)
	heads, err := artifacts.NewS3ClaimHeadStore(ctx, cfg)
	must.OKf(t, err, "NewS3ClaimHeadStore")
	if !opts.omitProtocol {
		p := opts.protocol
		if p == nil {
			p = &artifacts.ClaimProtocol{
				FormatVersion: artifacts.ClaimProtocolFormatVersion,
				MinProtocol:   artifacts.ClaimProtocolMin,
				State:         artifacts.ClaimProtocolStateActive,
			}
		}
		key, kerr := artifacts.ClaimProtocolKey(deployment, temporalNamespace)
		must.OKf(t, kerr, "ClaimProtocolKey")
		_, err := heads.PutProtocol(ctx, key, p, artifacts.PutConditions{IfAbsent: true})
		must.OKf(t, err, "seed claim protocol record")
	}

	registry := newFakeRegistry(&orkstackv1.Namespace{Name: artifacts.DefaultNamespace})
	queue := "ork-prot-claims-" + stamp
	ttl := opts.ttl
	if ttl <= 0 {
		ttl = time.Hour
	}
	claimer := engine.NewTemporalIdempotency(c, queue, ttl)
	var idem api.IdempotencyClaimer = claimer
	if opts.wrap != nil {
		idem = opts.wrap(claimer)
	}
	// The claim workflow's release activity is a local activity registered
	// with the real head store, so a TTL release really CASes the bucket.
	w := worker.New(c, queue, worker.Options{
		DisableRegistrationAliasing: true,
		LocalActivityWorkerOnly:     true,
	})
	engine.RegisterWorkflows(w)
	engine.RegisterClaimActivities(w, heads)
	must.OKf(t, w.Start(), "start protocol claim worker")
	t.Cleanup(w.Stop)

	caps := opts.capabilities
	if caps == nil {
		caps = &fakeCapabilities{}
	}
	svc := api.NewService(api.Config{
		Orkflows:          orkflows,
		Namespaces:        registry,
		Runs:              engine.NewRunStore(),
		Bus:               engine.NewEventBus(),
		Reader:            engine.NewTemporalRunReader(c),
		Starter:           engine.NewTemporalStarter(c, task.DefaultQueue),
		Idempotency:       idem,
		ClaimHeads:        heads,
		DeploymentID:      deployment,
		TemporalNamespace: temporalNamespace,
		Capabilities:      caps,
		Archive:           archiver,
		ClockSkew:         time.Minute,
	})
	_, err = svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{
		Yaml: helloYAML(t), Namespace: artifacts.DefaultNamespace,
	}))
	must.OKf(t, err, "ApplyOrkflow")

	s := &protocolStack{
		idemStack: &idemStack{
			svc: svc, client: c, claimer: claimer, archiver: archiver,
			namespace: artifacts.DefaultNamespace, temporalNS: temporalNamespace,
		},
		heads: heads, cfg: cfg, deployment: deployment, queue: queue, registry: registry,
	}
	t.Cleanup(func() {
		// Private name every execution in this stack's Temporal namespace; stop
		// any claim still timing down its TTL so the test namespace does not
		// hold timers after the test.
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		terminateProtocolClaims(t, cleanup, c, temporalNamespace)
	})
	return s
}

// terminateProtocolClaims terminates every running claim execution in one
// test's private Temporal namespace. It never touches another test: the
// namespace is the stack's own.
func terminateProtocolClaims(t *testing.T, ctx context.Context, c client.Client, temporalNamespace string) {
	t.Helper()
	var token []byte
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace:     temporalNamespace,
			Query:         fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = \"Running\"", engine.ClaimHeadWorkflowType),
			NextPageToken: token,
		})
		if err != nil {
			t.Logf("cleanup: list claim executions in %s: %v", temporalNamespace, err)
			return
		}
		for _, info := range resp.GetExecutions() {
			if err := c.TerminateWorkflow(ctx, info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId(), "integration test cleanup"); err != nil {
				t.Logf("cleanup: terminate claim %s/%s: %v", info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId(), err)
			}
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			return
		}
	}
}

func (s *protocolStack) headKey(t *testing.T, key string) string {
	t.Helper()
	k, err := artifacts.ClaimHeadKey(s.deployment, s.temporalNS, artifacts.DefaultNamespaceID, s.namespace+"/"+key)
	must.OKf(t, err, "ClaimHeadKey")
	return k
}

func (s *protocolStack) readHead(ctx context.Context, t *testing.T, key string) *artifacts.ClaimHead {
	t.Helper()
	head, _, err := s.heads.GetHead(ctx, s.headKey(t, key))
	must.OKf(t, err, "GetHead(%s)", key)
	if head == nil {
		t.Fatalf("claim head for key %q is absent", key)
	}
	return head
}

// submitHello submits hello_ork under key with one input URL.
func (s *protocolStack) submitHello(ctx context.Context, t *testing.T, key, url string) (*orkstackv1.SubmitRunResponse, error) {
	t.Helper()
	return s.submit(ctx, &orkstackv1.SubmitRunRequest{
		OrkflowName: "hello_ork", Input: inputURL(t, url), IdempotencyKey: key,
	})
}

func (s *protocolStack) helloRequest(t *testing.T, key, url string) *orkstackv1.SubmitRunRequest {
	t.Helper()
	return &orkstackv1.SubmitRunRequest{
		OrkflowName: "hello_ork", Input: inputURL(t, url), IdempotencyKey: key,
	}
}

// TestIntegration_ClaimHead_TerminateRetiresKeyAndAnswersExistingRun: an
// operator terminating the claim execution behind a started key leaves its
// active head slot in place. The next retry observes the terminated execution,
// CASes the slot poisoned and the shared key retired before refusing or
// answering, answers the matching retry with its one existing run (never a
// second start), and refuses a different submission under that key. A reset
// claim is observed through the latest-execution RunID mismatch the same way.
func TestIntegration_ClaimHead_TerminateRetiresKeyAndAnswersExistingRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	s := newProtocolStack(t, ctx, protocolOptions{})

	const key = "terminated-key"
	req := s.helloRequest(t, key, "https://a.example")
	first, err := s.submit(ctx, req)
	must.OKf(t, err, "first keyed submit")
	runID := first.GetRun().GetId()
	s.countIdemRuns(ctx, t, 1)

	head := s.readHead(ctx, t, key)
	slot := head.Slot(artifacts.ClaimSlotShared)
	if slot == nil || slot.SlotState != artifacts.ClaimSlotStateActive || slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" {
		t.Fatalf("head slot after start = %+v, want one active shared slot with a claim execution", slot)
	}
	// The operator terminates the claim execution through Temporal tooling;
	// no release activity runs, so the head slot stays active.
	must.OKf(t, s.client.TerminateWorkflow(ctx, slot.ClaimWorkflowID, slot.ClaimExecution, "operator terminate"), "terminate claim")

	repeat, err := s.submit(ctx, req)
	must.OKf(t, err, "matching retry after terminate")
	if repeat.GetRun().GetId() != runID {
		t.Fatalf("retry after terminate answered run %q, want the existing run %q", repeat.GetRun().GetId(), runID)
	}
	s.countIdemRuns(ctx, t, 1)
	head = s.readHead(ctx, t, key)
	if head.State != artifacts.ClaimHeadStateRetired {
		t.Fatalf("head state after observing terminated claim = %q, want retired", head.State)
	}
	if got := head.Slot(artifacts.ClaimSlotShared); got == nil || got.SlotState != artifacts.ClaimSlotStatePoisoned || got.PoisonReason != "terminated" {
		t.Fatalf("slot after observing terminated claim = %+v, want poisoned reason terminated preserving metadata", got)
	}

	_, err = s.submitHello(ctx, t, key, "https://b.example")
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "IDEMPOTENCY_KEY_RETIRED") {
		t.Fatalf("different submission under the retired key = %v, want FailedPrecondition IDEMPOTENCY_KEY_RETIRED", err)
	}
	s.countIdemRuns(ctx, t, 1)
}

// TestIntegration_ClaimHead_RetryAfterHeadCASBeforeAttachRecoversSameExecution:
// a crash after the head CAS won but before Attach left the active slot and a
// running unattached claim execution, with no run started. A retry finds the
// slot, re-inspects the exact execution, sends Attach(token, execution) for the
// same claim, and starts the same run ID: one claim execution, one run.
func TestIntegration_ClaimHead_RetryAfterHeadCASBeforeAttachRecoversSameExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var crash *failAttachOnce
	s := newProtocolStack(t, ctx, protocolOptions{
		wrap: func(ti *engine.TemporalIdempotency) api.IdempotencyClaimer {
			crash = &failAttachOnce{TemporalIdempotency: ti}
			return crash
		},
	})

	const key = "attach-crash-key"
	req := s.helloRequest(t, key, "https://a.example")
	_, err := s.submit(ctx, req)
	if err == nil {
		t.Fatal("first submit succeeded despite the injected Attach failure")
	}
	if !crash.failed.Load() {
		t.Fatal("the injected Attach failure was not used")
	}
	if !strings.Contains(err.Error(), "CLUSTER_REFUSED") {
		t.Fatalf("submit with failed Attach = %v, want CLUSTER_REFUSED", err)
	}

	// The head CAS already won: active slot present, no run started, claim
	// execution alive but unattached.
	head := s.readHead(ctx, t, key)
	slot := head.Slot(artifacts.ClaimSlotShared)
	if slot == nil || slot.SlotState != artifacts.ClaimSlotStateActive || slot.ClaimWorkflowID == "" || slot.ClaimExecution == "" || slot.RunID == "" {
		t.Fatalf("head after Attach failure = %+v, want active slot with claim and run id", head)
	}
	s.countIdemRuns(ctx, t, 0)
	life, err := s.claimer.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	must.OKf(t, err, "QueryClaimLife before retry")
	if life.Attached {
		t.Fatal("claim is attached after Attach failed")
	}
	desc, err := s.claimer.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	must.OKf(t, err, "DescribeClaimHead")
	if desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("unattached claim status = %v, want running", desc.Status)
	}

	reply, err := s.submit(ctx, req)
	must.OKf(t, err, "retry after head CAS before Attach")
	if got := reply.GetRun().GetId(); got != slot.RunID {
		t.Fatalf("retry started/answered run %q, want the slot's claimed run %q", got, slot.RunID)
	}
	s.countIdemRuns(ctx, t, 1)
	head = s.readHead(ctx, t, key)
	got := head.Slot(artifacts.ClaimSlotShared)
	if got == nil || got.Token != slot.Token || got.ClaimWorkflowID != slot.ClaimWorkflowID || got.ClaimExecution != slot.ClaimExecution || got.RunID != slot.RunID {
		t.Fatalf("head slot changed across the unattached retry: before %+v after %+v", slot, got)
	}
	life, err = s.claimer.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	must.OKf(t, err, "QueryClaimLife after retry")
	if !life.Attached || life.AttachedAt == nil || life.AttachedAt.IsZero() {
		t.Fatalf("claim life after retry = %+v, want attached at a workflow instant", life)
	}
}

// failAttachOnce fails the first AttachClaimHead after the head CAS, standing
// for an API process that crashed between the CAS and the Attach handshake. A
// real cluster and real store cannot be made to lose that exact request on
// demand, so the test wraps the seam.
type failAttachOnce struct {
	*engine.TemporalIdempotency
	failed atomic.Bool
}

func (f *failAttachOnce) AttachClaimHead(ctx context.Context, workflowID, execution, token string) error {
	if f.failed.CompareAndSwap(false, true) {
		return errors.New("injected crash after the head CAS and before Attach")
	}
	return f.TemporalIdempotency.AttachClaimHead(ctx, workflowID, execution, token)
}

// TestIntegration_ClaimHead_ReleaseStoreOutageHoldsKeyUntilRecovered: at the
// claim's TTL the workflow seals and its release local activity cannot write
// the head while the real store denies PutObject under the head prefix. The
// workflow stays RUNNING, the slot stays active and the key stays held (a
// matching retry answers the one run; a different input is refused, never
// starting a second run). Once the policy is removed the release CAS removes
// the slot, the workflow completes, and the key is reusable normally.
func TestIntegration_ClaimHead_ReleaseStoreOutageHoldsKeyUntilRecovered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	const ttl = 5 * time.Second
	s := newProtocolStack(t, ctx, protocolOptions{ttl: ttl})

	const key = "release-outage-key"
	req := s.helloRequest(t, key, "https://a.example")
	first, err := s.submit(ctx, req)
	must.OKf(t, err, "first keyed submit")
	runID := first.GetRun().GetId()
	s.countIdemRuns(ctx, t, 1)
	head := s.readHead(ctx, t, key)
	slot := head.Slot(artifacts.ClaimSlotShared)
	if slot == nil || slot.ClaimExecution == "" {
		t.Fatalf("head after start = %+v, want a shared slot", head)
	}

	removePolicy := denyClaimHeadPuts(t, ctx, s.cfg)

	// Wait for the TTL timer to fire and the workflow to seal. The release
	// activity is now retrying against the denied store write.
	deadline := time.Now().Add(45 * time.Second)
	var life engine.ClaimLife
	for {
		life, err = s.claimer.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
		if err == nil && life.Sealing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("claim did not reach Sealing within 45s: life=%+v err=%v", life, err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
	// It must still be running (held by the failing release) and the slot
	// must still be active in the store.
	desc, err := s.claimer.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	must.OKf(t, err, "DescribeClaimHead while store denies release")
	if desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("claim with denied release status = %v, want running (held until the store answers)", desc.Status)
	}
	head = s.readHead(ctx, t, key)
	if got := head.Slot(artifacts.ClaimSlotShared); got == nil || got.SlotState != artifacts.ClaimSlotStateActive || got.Token != slot.Token {
		t.Fatalf("head slot during store outage = %+v, want the active slot", got)
	}

	// Matching retry answers its existing run without a new claim or start.
	repeat, err := s.submit(ctx, req)
	must.OKf(t, err, "matching retry while sealing and store denies release")
	if repeat.GetRun().GetId() != runID {
		t.Fatalf("matching retry answered run %q, want %q", repeat.GetRun().GetId(), runID)
	}
	// A different input under the held key is refused, not started.
	_, err = s.submitHello(ctx, t, key, "https://b.example")
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "IDEMPOTENCY_KEY_HELD") {
		t.Fatalf("different input while key is sealing = %v, want Unavailable IDEMPOTENCY_KEY_HELD", err)
	}
	s.countIdemRuns(ctx, t, 1)

	// The store recovers: release retries succeed, removes the slot and the
	// workflow completes normally.
	removePolicy()
	deadline = time.Now().Add(90 * time.Second)
	for {
		head, _, err = s.heads.GetHead(ctx, s.headKey(t, key))
		must.OKf(t, err, "GetHead waiting for release")
		desc, derr := s.claimer.DescribeClaimHead(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
		if head != nil && head.Slot(artifacts.ClaimSlotShared) == nil && derr == nil && desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("release did not complete within 90s after store recovery: head=%+v desc=%+v err=%v", head, desc, derr)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	// With the slot released the key is free again: a different input now
	// starts a fresh run, and the matching retry answers the original.
	second, err := s.submitHello(ctx, t, key, "https://b.example")
	must.OKf(t, err, "new submission after normal release")
	if second.GetRun().GetId() == runID {
		t.Fatalf("new submission after release reused the old run id %q", runID)
	}
	s.countIdemRuns(ctx, t, 2)
}

// denyClaimHeadPuts applies a real bucket policy denying s3:PutObject under
// the claim head prefix. It proves the store enforces the policy with a probe
// write that must be refused, and a write beside it that must succeed.
func denyClaimHeadPuts(t *testing.T, ctx context.Context, cfg artifacts.Config) func() {
	t.Helper()
	raw, err := s3bucket.Client(ctx, cfg)
	must.OKf(t, err, "s3bucket.Client")
	prefix := artifacts.ClaimHeadPathPrefix() + "/"
	policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Sid":"DenyClaimHeadWrites",`+
		`"Effect":"Deny","Principal":"*","Action":["s3:PutObject"],`+
		`"Resource":["arn:aws:s3:::%s/%s*"]}]}`, cfg.S3Bucket, prefix)
	if _, err := raw.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(cfg.S3Bucket), Policy: aws.String(policy)}); err != nil {
		t.Fatalf("put bucket policy denying %s: %v", prefix, err)
	}
	var once atomic.Bool
	remove := func() {
		if !once.CompareAndSwap(false, true) {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := raw.DeleteBucketPolicy(cleanup, &s3.DeleteBucketPolicyInput{Bucket: aws.String(cfg.S3Bucket)}); err != nil {
			t.Errorf("delete bucket policy: %v", err)
		}
	}
	t.Cleanup(remove)
	if _, err := raw.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(cfg.S3Bucket), Key: aws.String(prefix + "policy-probe"), Body: bytes.NewReader([]byte("{}")),
	}); err == nil {
		t.Fatalf("the store accepted a write under the denied prefix %s: it cannot make the fault", prefix)
	} else {
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "AccessDenied" {
			t.Fatalf("probe write under the denied prefix failed with %v, want AccessDenied", err)
		}
	}
	if _, err := raw.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(cfg.S3Bucket), Key: aws.String("metadata/idempotency/beside-policy-probe"), Body: bytes.NewReader([]byte("{}")),
	}); err != nil {
		t.Fatalf("a write beside the denied prefix failed under the policy: %v", err)
	}
	return remove
}

// TestIntegration_ClaimHead_ProtocolGateCapabilityAndReservation: over the
// real protocol record in S3, keyed submissions are refused before any claim
// or start while the record is absent/pre_protocol, while a live engine lacks
// idempotency-head-1, or while a routing reservation is pending; completing
// the reservation clears it and advances routing_epoch, and the keyed
// submission then proceeds. Unkeyed submissions work even when the keyed gate
// refuses.
func TestIntegration_ClaimHead_ProtocolGateCapabilityAndReservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	t.Run("absent protocol record refuses keyed before a head or run; unkeyed proceeds", func(t *testing.T) {
		s := newProtocolStack(t, ctx, protocolOptions{omitProtocol: true})
		_, err := s.submitHello(ctx, t, "gate-key", "https://a.example")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") {
			t.Fatalf("keyed submit without protocol record = %v, want Unavailable CLAIM_PROTOCOL_UNAVAILABLE", err)
		}
		if _, _, herr := s.heads.GetHead(ctx, s.headKey(t, "gate-key")); !errors.Is(herr, artifacts.ErrNotFound) {
			t.Fatalf("a claim head was written before the protocol gate: %v", herr)
		}
		s.countIdemRuns(ctx, t, 0)
		_, err = s.submit(ctx, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", Input: inputURL(t, "https://a.example")})
		must.OKf(t, err, "unkeyed submit without protocol record")
		s.countIdemRuns(ctx, t, 1)
	})

	t.Run("capability guard refuses keyed only", func(t *testing.T) {
		caps := &fakeCapabilities{lackingBy: map[string][]string{
			engine.CapabilityIdempotencyHead: {"old-engine"},
		}}
		s := newProtocolStack(t, ctx, protocolOptions{capabilities: caps})
		_, err := s.submitHello(ctx, t, "cap-key", "https://a.example")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") ||
			!strings.Contains(err.Error(), "idempotency-head-1") {
			t.Fatalf("keyed submit with an incapable live engine = %v, want CLAIM_PROTOCOL_UNAVAILABLE naming idempotency-head-1", err)
		}
		s.countIdemRuns(ctx, t, 0)
		if _, _, herr := s.heads.GetHead(ctx, s.headKey(t, "cap-key")); !errors.Is(herr, artifacts.ErrNotFound) {
			t.Fatalf("a claim head was written before the capability guard: %v", herr)
		}
		// The same capability guard is a keyed gate: unkeyed work still starts.
		_, err = s.submit(ctx, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", Input: inputURL(t, "https://a.example")})
		must.OKf(t, err, "unkeyed submit with an incapable engine")
		s.countIdemRuns(ctx, t, 1)

		caps.mu.Lock()
		caps.lackingBy = nil
		caps.mu.Unlock()
		_, err = s.submitHello(ctx, t, "cap-key", "https://a.example")
		must.OKf(t, err, "keyed submit after the engine is capable")
		s.countIdemRuns(ctx, t, 2)
	})

	t.Run("routing reservation persists across store replicas and clears on completion", func(t *testing.T) {
		s := newProtocolStack(t, ctx, protocolOptions{})
		protoStore := engine.ClaimProtocolStore{Heads: s.heads, DeploymentID: s.deployment, TemporalNamespace: s.temporalNS}
		obs := engine.ReleaseObservation{
			DeploymentName: s.deployment, Routing: engine.Routing{Current: "v1"},
			RoutingRevision: 7, RoutingConflictToken: "tok-7",
		}
		token, err := protoStore.AcquireRoutingReservation(ctx, obs, engine.Routing{Current: "v2", RampPercent: 25},
			artifacts.ClaimRoutingOpPromote, "v2", nil)
		must.OKf(t, err, "AcquireRoutingReservation")
		// A second operation and a fresh store instance both see the pending
		// reservation from S3.
		fresh, err := artifacts.NewS3ClaimHeadStore(ctx, s.cfg)
		must.OKf(t, err, "fresh S3 claim head store")
		key, err := artifacts.ClaimProtocolKey(s.deployment, s.temporalNS)
		must.OKf(t, err, "ClaimProtocolKey")
		p, _, err := fresh.GetProtocol(ctx, key)
		must.OKf(t, err, "GetProtocol from fresh store")
		if p == nil || p.RoutingReservation == nil || p.RoutingReservation.Token != token ||
			p.RoutingReservation.TargetBuild != "v2" || p.RoutingReservation.PriorRoutingConflictToken != "tok-7" {
			t.Fatalf("protocol record read from a fresh store = %+v, want the pending reservation for v2 with baseline tok-7", p)
		}
		_, err = protoStore.AcquireRoutingReservation(ctx, obs, engine.Routing{Current: "v3"},
			artifacts.ClaimRoutingOpRamp, "v3", nil)
		if !errors.Is(err, engine.ErrClaimProtocolReservationPending) {
			t.Fatalf("second AcquireRoutingReservation while pending = %v, want ErrClaimProtocolReservationPending", err)
		}
		_, err = s.submitHello(ctx, t, "reserved-key", "https://a.example")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "CLAIM_PROTOCOL_UNAVAILABLE") ||
			!strings.Contains(err.Error(), "routing reservation is pending") {
			t.Fatalf("keyed submit with pending routing reservation = %v, want CLAIM_PROTOCOL_UNAVAILABLE pending reservation", err)
		}
		if _, _, herr := s.heads.GetHead(ctx, s.headKey(t, "reserved-key")); !errors.Is(herr, artifacts.ErrNotFound) {
			t.Fatalf("a claim head was written while a routing reservation was pending: %v", herr)
		}
		must.OKf(t, protoStore.CompleteRoutingReservation(ctx, token, true), "CompleteRoutingReservation")
		p, _, err = fresh.GetProtocol(ctx, key)
		must.OKf(t, err, "GetProtocol after completion")
		if p == nil || p.RoutingReservation != nil || p.RoutingEpoch != 1 {
			t.Fatalf("protocol record after completion = %+v, want no reservation and routing_epoch 1", p)
		}
		_, err = s.submitHello(ctx, t, "reserved-key", "https://a.example")
		must.OKf(t, err, "keyed submit after the reservation cleared")
		s.countIdemRuns(ctx, t, 1)
	})
}
