//go:build integration

package engine_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// openProtocolHeads opens the process's real SeaweedFS claim-head store. The
// engine integration TestMain gives the process its own bucket; a missing
// bucket means the object store prerequisite is absent and ORK_REQUIRE_INFRA
// decides skip versus failure.
func openProtocolHeads(t *testing.T, ctx context.Context) (*artifacts.ClaimHeadStore, artifacts.Config) {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	if cfg.S3Bucket == "" {
		infraAbsent(t, "no object-storage bucket in ORK_S3_BUCKET")
	}
	heads, err := artifacts.NewS3ClaimHeadStore(ctx, cfg)
	if err != nil {
		infraAbsent(t, "cannot open the S3 claim head store: %v", err)
	}
	return heads, cfg
}

// dialOwnNamespace connects to the real cluster in a fresh namespace owned by
// this test, provisioning it and waiting for it to be usable.
func dialOwnNamespace(t *testing.T, ctx context.Context, label string) (client.Client, string) {
	t.Helper()
	address := temporalAddress()
	base := os.Getenv("ORK_TEMPORAL_NAMESPACE")
	if base == "" {
		base = "ork"
	}
	namespace := fmt.Sprintf("%s-%s-%d-%d", base, label, os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	bootstrap, err := client.DialContext(ctx, engine.ClientOptions(client.Options{
		HostPort: address, Namespace: client.DefaultNamespace,
	}, nil))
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
			if _, derr := c.DescribeTaskQueue(ctx, "protocol-probe-"+namespace, 0); derr == nil {
				t.Cleanup(c.Close)
				return c, namespace
			}
			c.Close()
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

func startProtocolWorker(t *testing.T, c client.Client, queue string, heads *artifacts.ClaimHeadStore) {
	t.Helper()
	w := worker.New(c, queue, worker.Options{
		DisableRegistrationAliasing: true,
		LocalActivityWorkerOnly:     true,
	})
	engine.RegisterWorkflows(w)
	engine.RegisterClaimActivities(w, heads)
	must.OKf(t, w.Start(), "start protocol claim worker")
	t.Cleanup(w.Stop)
}

func seedProtocolHeadSlot(t *testing.T, heads *artifacts.ClaimHeadStore, key string, slot artifacts.ClaimSlot) {
	t.Helper()
	head := artifacts.NormalizeClaimHead(&artifacts.ClaimHead{
		FormatVersion: artifacts.ClaimHeadFormatVersion,
		State:         artifacts.ClaimHeadStateActive,
		Slots:         []artifacts.ClaimSlot{slot},
	})
	if _, err := heads.PutHead(context.Background(), key, head, artifacts.PutConditions{IfAbsent: true}); err != nil {
		t.Fatalf("seed claim head %s: %v", key, err)
	}
}

// waitLegacyListed waits until the started legacy claim execution appears in
// Temporal's visibility listing with the wanted status. Activation determines
// readiness from that listing, and visibility is eventually consistent, so an
// unpolled execution started just before Activate can otherwise be missing and
// read as absent. The deadline bounds the wait on a genuinely missing execution.
func waitLegacyListed(ctx context.Context, t *testing.T, c client.Client, namespace, workflowID, runID string, want enumspb.WorkflowExecutionStatus) {
	t.Helper()
	query := fmt.Sprintf("WorkflowType = %q", engine.LegacyClaimWorkflowType)
	deadline := time.Now().Add(time.Minute)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		resp, err := c.WorkflowService().ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace: namespace,
			PageSize:  100,
			Query:     query,
		})
		if err == nil {
			for _, info := range resp.GetExecutions() {
				if info.GetExecution().GetWorkflowId() == workflowID &&
					info.GetExecution().GetRunId() == runID &&
					info.GetStatus() == want {
					return
				}
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("legacy claim %s/%s was not listed with status %v within a minute (last error: %v)", workflowID, runID, want, lastErr)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for legacy claim %s/%s to be listed: %v (last error: %v)", workflowID, runID, ctx.Err(), lastErr)
		}
	}
}

func waitClaimHeadStatus(ctx context.Context, t *testing.T, c client.Client, workflowID, runID string, want enumspb.WorkflowExecutionStatus) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		desc, err := describeExecution(c, ctx, workflowID, runID)
		if err == nil && desc.GetWorkflowExecutionInfo().GetStatus() == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("claim %s/%s did not reach %v within 90s: desc=%+v err=%v", workflowID, runID, want, desc, err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(150 * time.Millisecond):
		}
	}
}

// TestIntegration_ClaimHeadProtocol_ReleaseDeadlineAndLease proves the
// new-protocol claim execution's real lifecycle over real Temporal and a real
// S3 head store:
//
//   - an unattached claim promises no free-by; Attach anchors the life to
//     AttachedAt, and after the TTL the workflow's release local activity
//     removes its own head slot and completes normally;
//   - an unresolved pending start holds past TTL until the internal deadline,
//     then the workflow FAILS without releasing its head slot (the slot stays
//     for the next observation to poison/retire);
//   - a lease-only resume claim starts with its TTL from start, binds, reports
//     its life, and completes without reading or writing any head object.
func TestIntegration_ClaimHeadProtocol_ReleaseDeadlineAndLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c, temporalNS := dialOwnNamespace(t, ctx, "claim-life")
	heads, _ := openProtocolHeads(t, ctx)
	queue := claimQueue()
	startProtocolWorker(t, c, queue, heads)

	deployment := "life-dep-" + temporalNS
	headKey := func(key string) string {
		k, err := artifacts.ClaimHeadKey(deployment, temporalNS, artifacts.DefaultNamespaceID, "default/"+key)
		must.OKf(t, err, "ClaimHeadKey")
		return k
	}
	digestFor := func(key string) string {
		d, err := artifacts.ClaimHeadDigest(deployment, temporalNS, artifacts.DefaultNamespaceID, "default/"+key)
		must.OKf(t, err, "ClaimHeadDigest")
		return d
	}
	freshClaim := func(t *testing.T, key string, ttl, grace time.Duration) (string, string, string, engine.Claim) {
		t.Helper()
		digest := digestFor(key)
		token := fmt.Sprintf("token-%s-%d", key, time.Now().UnixNano())
		runID := engine.NewRunID()
		workflowID := engine.ClaimHeadWorkflowID(digest, artifacts.ClaimSlotShared, token)
		if workflowID == "" {
			t.Fatal("ClaimHeadWorkflowID returned empty")
		}
		claimer := engine.NewTemporalIdempotency(c, queue, ttl)
		in := engine.ClaimWorkflowInput{
			Key:         "default/" + key,
			Token:       token,
			TTL:         ttl,
			ClaimGrace:  grace,
			Protocol:    engine.ClaimHeadProtocol,
			HeadRelease: &engine.HeadRelease{RawDigest: digest, Slot: artifacts.ClaimSlotShared, Token: token},
		}
		execution, binding, err := claimer.StartClaimHead(ctx, workflowID, in, engine.Claim{RunID: runID, Fingerprint: "fp-" + key})
		must.OKf(t, err, "StartClaimHead(%s)", key)
		if binding.RunID != runID {
			t.Fatalf("binding run = %q, want %q", binding.RunID, runID)
		}
		seedProtocolHeadSlot(t, heads, headKey(key), artifacts.ClaimSlot{
			Slot:            artifacts.ClaimSlotShared,
			Token:           token,
			ClaimWorkflowID: workflowID,
			ClaimExecution:  execution,
			RunID:           runID,
			BindingState:    artifacts.ClaimBindingSynced,
			Fingerprint:     "fp-" + key,
			SlotState:       artifacts.ClaimSlotStateActive,
		})
		return workflowID, execution, token, binding
	}

	t.Run("attached claim releases its slot at TTL", func(t *testing.T) {
		const key = "lifecycle-release"
		const ttl = 3 * time.Second
		const grace = 5 * time.Second
		workflowID, execution, token, binding := freshClaim(t, key, ttl, grace)
		claimer := engine.NewTemporalIdempotency(c, queue, ttl)

		life, err := claimer.QueryClaimLife(ctx, workflowID, execution)
		must.OKf(t, err, "QueryClaimLife before Attach")
		if life.Attached || life.AttachedAt != nil {
			t.Fatalf("unattached claim life = %+v, want not attached", life)
		}
		// ClaimHeadLife rejects unattached claims for a free-by promise.
		got, err := claimer.ClaimHeadLife(ctx, workflowID, execution)
		must.OKf(t, err, "ClaimHeadLife unattached")
		if !got.ClaimedAt.IsZero() || !got.EarliestFree.IsZero() || !got.FreeBy.IsZero() {
			t.Fatalf("unattached life promised times: %+v, want all zero", got)
		}

		must.OKf(t, claimer.AttachClaimHead(ctx, workflowID, execution, token), "Attach")
		got, err = claimer.ClaimHeadLife(ctx, workflowID, execution)
		must.OKf(t, err, "ClaimHeadLife attached")
		if !got.Attached || got.AttachedAt == nil || got.AttachedAt.IsZero() {
			t.Fatalf("attached life = %+v, want AttachedAt set", got)
		}
		if !got.ClaimedAt.Equal(*got.AttachedAt) {
			t.Errorf("ClaimedAt = %v, want AttachedAt %v", got.ClaimedAt, *got.AttachedAt)
		}
		if want := got.AttachedAt.Add(ttl); !got.EarliestFree.Equal(want) {
			t.Errorf("EarliestFree = %v, want AttachedAt+ttl %v", got.EarliestFree, want)
		}
		if want := got.EarliestFree.Add(got.ClaimGrace); !got.FreeBy.Equal(want) {
			t.Errorf("FreeBy = %v, want EarliestFree+claimGrace %v", got.FreeBy, want)
		}
		if got.ClaimGrace <= 0 {
			t.Errorf("ClaimGrace = %v, want the pinned grace", got.ClaimGrace)
		}

		res, err := claimer.AdmitClaimStart(ctx, workflowID, execution, binding.RunID, "attempt-1")
		must.OKf(t, err, "AdmitClaimStart")
		if res.Outcome != engine.AdmitStartOutcomeAdmitted {
			t.Fatalf("AdmitClaimStart = %+v, want admitted", res)
		}
		must.OKf(t, claimer.ConfirmClaimStarted(ctx, workflowID, execution, binding.RunID), "ConfirmClaimStarted")
		life, err = claimer.QueryClaimLife(ctx, workflowID, execution)
		must.OKf(t, err, "QueryClaimLife after confirm")
		if !life.Started || life.PendingCount != 0 {
			t.Fatalf("life after confirm = %+v, want started with no pending starts", life)
		}

		waitClaimHeadStatus(ctx, t, c, workflowID, execution, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
		head, _, err := heads.GetHead(ctx, headKey(key))
		must.OKf(t, err, "GetHead after TTL release")
		if head != nil && head.Slot(artifacts.ClaimSlotShared) != nil {
			t.Fatalf("head still carries the released slot after TTL: %+v", head)
		}
	})

	t.Run("unresolved pending start fails at the internal deadline without release", func(t *testing.T) {
		const key = "lifecycle-deadline"
		const ttl = time.Second
		const grace = 2 * time.Second
		workflowID, execution, token, binding := freshClaim(t, key, ttl, grace)
		claimer := engine.NewTemporalIdempotency(c, queue, ttl)
		must.OKf(t, claimer.AttachClaimHead(ctx, workflowID, execution, token), "Attach")
		res, err := claimer.AdmitClaimStart(ctx, workflowID, execution, binding.RunID, "attempt-unresolved")
		must.OKf(t, err, "AdmitClaimStart unresolved")
		if res.Outcome != engine.AdmitStartOutcomeAdmitted {
			t.Fatalf("AdmitClaimStart = %+v, want admitted", res)
		}
		// Never confirm this attempt. Past TTL the workflow waits for its
		// resolution; at AttachedAt+ttl+grace it fails without releasing.
		waitClaimHeadStatus(ctx, t, c, workflowID, execution, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED)
		head, _, err := heads.GetHead(ctx, headKey(key))
		must.OKf(t, err, "GetHead after deadline failure")
		if head == nil {
			t.Fatal("head disappeared when the claim failed at its internal deadline")
		}
		slot := head.Slot(artifacts.ClaimSlotShared)
		if slot == nil || slot.SlotState != artifacts.ClaimSlotStateActive || slot.Token != token || slot.ClaimExecution != execution {
			t.Fatalf("slot after internal-deadline failure = %+v, want the active slot preserved for poisoning", slot)
		}
		if head.State != artifacts.ClaimHeadStateActive {
			t.Fatalf("head state after internal-deadline failure = %q, want active", head.State)
		}
	})

	t.Run("lease-only resume claim binds, reports life, and touches no head", func(t *testing.T) {
		key := fmt.Sprintf("resume-reset:%s/10", temporalNS)
		digest, err := artifacts.ClaimHeadDigest(deployment, temporalNS, artifacts.DefaultNamespaceID, "default/"+key)
		must.OKf(t, err, "ClaimHeadDigest lease")
		headKeyForLease, err := artifacts.ClaimHeadKeyFromDigest(digest)
		must.OKf(t, err, "ClaimHeadKeyFromDigest")
		runID := engine.NewRunID()
		claimer := engine.NewTemporalIdempotency(c, queue, 2*time.Second)
		bound, err := claimer.Claim(ctx, key, engine.Claim{RunID: runID, Snapshot: []byte("lease-snapshot")})
		must.OKf(t, err, "lease Claim")
		if bound.RunID != runID {
			t.Fatalf("lease binding run = %q, want %q", bound.RunID, runID)
		}
		looked, ok, err := claimer.Lookup(ctx, key)
		must.OKf(t, err, "lease Lookup")
		if !ok || looked.RunID != runID || looked.Execution == "" {
			t.Fatalf("lease Lookup = %+v bound=%v, want the claim execution and %q", looked, ok, runID)
		}
		life, err := claimer.ClaimHeadLife(ctx, engine.ClaimWorkflowID(key), looked.Execution)
		must.OKf(t, err, "lease ClaimHeadLife")
		if !life.Attached || life.EarliestFree.IsZero() || life.FreeBy.IsZero() {
			t.Fatalf("lease life = %+v, want attached from start with finite free-by", life)
		}
		waitClaimHeadStatus(ctx, t, c, engine.ClaimWorkflowID(key), looked.Execution, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
		resp, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
			Namespace: temporalNS,
			Query:     fmt.Sprintf("WorkflowType = %q", engine.ClaimHeadWorkflowType),
		})
		must.OKf(t, err, "CountWorkflow ClaimHeadWorkflow")
		if resp.GetCount() == 0 {
			t.Fatal("lease-only claim ran no ClaimHeadWorkflow execution")
		}
		if _, _, herr := heads.GetHead(ctx, headKeyForLease); !errors.Is(herr, artifacts.ErrNotFound) {
			t.Fatalf("lease-only resume claim touched a claim head: %v", herr)
		}
	})
}

// Real-cluster seams for activation: the test cluster is unversioned, so the
// activation tool's routing observation is supplied here while the Temporal
// client, legacy executions and object store are real.
type intActivationCluster struct {
	mu       sync.Mutex
	obs      engine.ReleaseObservation
	fenceErr error
	fences   []engine.RoutingBaseline
}

func (c *intActivationCluster) ObserveReleases(context.Context) (engine.ReleaseObservation, error) {
	return c.obs, nil
}

func (c *intActivationCluster) MissingEngineCapability(context.Context, string) ([]string, error) {
	return nil, nil
}

func (c *intActivationCluster) FenceRouting(ctx context.Context, prior engine.RoutingBaseline, choose func(engine.Routing) (engine.Routing, bool)) (engine.RoutingBaseline, error) {
	if c.fenceErr != nil {
		return engine.RoutingBaseline{}, c.fenceErr
	}
	c.mu.Lock()
	c.fences = append(c.fences, prior)
	c.mu.Unlock()
	if _, ok := choose(c.obs.Routing); !ok {
		return engine.RoutingBaseline{}, errors.New("no safe routing target")
	}
	return engine.RoutingBaseline{Revision: prior.Revision + 1, ConflictToken: prior.ConflictToken + "-fenced"}, nil
}

type intPresence struct {
	engines []engine.EnginePresence
}

func (p intPresence) ObserveEngines(context.Context) ([]engine.EnginePresence, error) {
	return p.engines, nil
}

func intActivation(
	store engine.ClaimProtocolStore,
	c client.Client,
	cluster *intActivationCluster,
	presence intPresence,
	path engine.ClaimProtocolActivationPath,
) *engine.ClaimProtocolActivation {
	return &engine.ClaimProtocolActivation{
		Store:           store,
		Client:          c,
		Cluster:         cluster,
		Presence:        presence,
		Path:            path,
		OperatorDrained: true,
		NamespaceID: func(context.Context, string) (string, error) {
			return artifacts.DefaultNamespaceID, nil
		},
		Coverage: func(context.Context, string, time.Time) error { return nil },
	}
}

// TestIntegration_ClaimProtocolActivation_LegacyCensusNaturalDrainAndFence
// exercises activation over real legacy ClaimWorkflow executions, a real
// Temporal client and the real S3 protocol/head records:
//
//   - legacy-census migrates a terminated legacy claim into a retired head with
//     its legacy slot poisoned and its claim metadata preserved;
//   - natural-drain refuses while a non-lease legacy claim is RUNNING, and
//     proceeds when only a resume-reset lease is RUNNING (leases are skipped);
//   - a pending routing reservation fails closed until the Temporal-side fence
//     confirms, then activation completes it (advancing routing_epoch).
func TestIntegration_ClaimProtocolActivation_LegacyCensusNaturalDrainAndFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	newWorld := func(t *testing.T, label string) (client.Client, string, engine.ClaimProtocolStore, *artifacts.ClaimHeadStore) {
		t.Helper()
		c, ns := dialOwnNamespace(t, ctx, label)
		heads, _ := openProtocolHeads(t, ctx)
		store := engine.ClaimProtocolStore{
			Heads:             heads,
			DeploymentID:      "act-dep-" + label + "-" + ns,
			TemporalNamespace: ns,
		}
		return c, ns, store, heads
	}
	clusterFor := func() (*intActivationCluster, intPresence) {
		cluster := &intActivationCluster{obs: engine.ReleaseObservation{
			DeploymentName:       "act",
			Routing:              engine.Routing{Current: "v2"},
			RoutingRevision:      11,
			RoutingConflictToken: "tok-11",
		}}
		presence := intPresence{engines: []engine.EnginePresence{{
			Identity:    engine.EngineIdentity("1@test@"),
			Description: engine.EngineDescription{BuildID: "v2"},
		}}}
		return cluster, presence
	}
	protocolOf := func(t *testing.T, store engine.ClaimProtocolStore) *artifacts.ClaimProtocol {
		t.Helper()
		p, _, exists, err := store.Get(ctx)
		must.OKf(t, err, "read protocol record")
		if !exists {
			return nil
		}
		return p
	}

	t.Run("legacy census migrates a terminated legacy claim into a retired head", func(t *testing.T) {
		c, ns, store, heads := newWorld(t, "census")
		legacyQueue := "legacy-claims-" + ns
		w := worker.New(c, legacyQueue, worker.Options{DisableRegistrationAliasing: true})
		w.RegisterWorkflowWithOptions(engine.IdempotencyClaimWorkflow, workflow.RegisterOptions{Name: engine.LegacyClaimWorkflowType})
		must.OKf(t, w.Start(), "start legacy claim worker")
		t.Cleanup(w.Stop)

		legacyKey := "default/census-" + ns
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                       engine.ClaimWorkflowID(legacyKey),
			TaskQueue:                legacyQueue,
			WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			WorkflowExecutionTimeout: time.Hour,
		}, engine.LegacyClaimWorkflowType, engine.ClaimWorkflowInput{Key: legacyKey, TTL: time.Hour})
		must.OKf(t, err, "start legacy claim")
		legacyRunID := run.GetRunID()
		candidateRun := engine.NewRunID()
		handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID:   engine.ClaimWorkflowID(legacyKey),
			RunID:        legacyRunID,
			UpdateName:   engine.ClaimUpdateName,
			Args:         []any{engine.ClaimRequest{Candidate: engine.Claim{RunID: candidateRun, Fingerprint: "legacy-fp"}}},
			WaitForStage: client.WorkflowUpdateStageCompleted,
		})
		must.OKf(t, err, "claim update on legacy execution")
		var bound engine.Claim
		must.OKf(t, handle.Get(ctx, &bound), "legacy claim update result")
		if bound.RunID != candidateRun {
			t.Fatalf("legacy binding run = %q, want %q", bound.RunID, candidateRun)
		}
		must.OKf(t, c.TerminateWorkflow(ctx, engine.ClaimWorkflowID(legacyKey), legacyRunID, "operator terminated legacy claim"), "terminate legacy claim")
		waitClaimHeadStatus(ctx, t, c, engine.ClaimWorkflowID(legacyKey), legacyRunID, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED)
		// The census reads Temporal's eventually consistent listing.
		waitLegacyListed(ctx, t, c, ns, engine.ClaimWorkflowID(legacyKey), legacyRunID, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED)

		cluster, presence := clusterFor()
		act := intActivation(store, c, cluster, presence, engine.ClaimProtocolPathLegacyCensus)
		p, err := act.Activate(ctx)
		must.OKf(t, err, "Activate legacy-census")
		if p.State != artifacts.ClaimProtocolStateActive || p.MinProtocol != artifacts.ClaimProtocolMin {
			t.Fatalf("activated protocol = %+v, want active claim-head-1", p)
		}
		headKey, err := artifacts.ClaimHeadKey(store.DeploymentID, ns, artifacts.DefaultNamespaceID, legacyKey)
		must.OKf(t, err, "ClaimHeadKey")
		head, _, err := heads.GetHead(ctx, headKey)
		must.OKf(t, err, "GetHead migrated legacy claim")
		if head == nil || head.State != artifacts.ClaimHeadStateRetired {
			t.Fatalf("migrated head = %+v, want a retired head for the terminated shared legacy claim", head)
		}
		slot := head.Slot(artifacts.ClaimSlotShared)
		if slot == nil {
			t.Fatalf("migrated head has no shared slot: %+v", head)
		}
		if !slot.Legacy || slot.SlotState != artifacts.ClaimSlotStatePoisoned || slot.PoisonReason != "terminated" {
			t.Fatalf("migrated slot = %+v, want legacy poisoned reason terminated", slot)
		}
		if slot.ClaimWorkflowID != engine.ClaimWorkflowID(legacyKey) || slot.ClaimExecution != legacyRunID ||
			slot.RunID != candidateRun || slot.Fingerprint != "legacy-fp" {
			t.Fatalf("migrated slot metadata = %+v, want legacy workflow/execution/run/fingerprint preserved", slot)
		}
	})

	t.Run("natural drain refuses a RUNNING non-lease legacy claim and allows a resume lease", func(t *testing.T) {
		c, ns, store, _ := newWorld(t, "drain")
		nonLease := "default/drain-" + ns
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: engine.ClaimWorkflowID(nonLease), TaskQueue: "legacy-unpolled-" + ns,
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		}, engine.LegacyClaimWorkflowType, engine.ClaimWorkflowInput{Key: nonLease, TTL: time.Hour})
		must.OKf(t, err, "start RUNNING legacy claim")
		// Natural drain decides from Temporal's eventually consistent listing;
		// wait for this started execution to be listed RUNNING before Activate.
		waitLegacyListed(ctx, t, c, ns, engine.ClaimWorkflowID(nonLease), run.GetRunID(), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
		cluster, presence := clusterFor()
		act := intActivation(store, c, cluster, presence, engine.ClaimProtocolPathNaturalDrain)
		if _, err := act.Activate(ctx); !errors.Is(err, engine.ErrClaimProtocolNotReady) || !strings.Contains(err.Error(), "still running") {
			t.Fatalf("natural-drain activation with a RUNNING non-lease legacy claim = %v, want ErrClaimProtocolNotReady still running", err)
		}
		if p := protocolOf(t, store); p != nil && p.State == artifacts.ClaimProtocolStateActive {
			t.Fatalf("protocol became active despite a RUNNING legacy claim: %+v", p)
		}

		// A fresh namespace with only a RUNNING resume-reset legacy lease is
		// allowed: the lease is skipped, never migrated or blocking.
		c2, ns2, store2, heads2 := newWorld(t, "drain-lease")
		leaseKey := "resume-reset:plan/10.000"
		leaseRun, err := c2.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: engine.ClaimWorkflowID(leaseKey), TaskQueue: "legacy-unpolled-" + ns2,
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		}, engine.LegacyClaimWorkflowType, engine.ClaimWorkflowInput{Key: leaseKey, LeaseOnly: true, TTL: time.Hour})
		must.OKf(t, err, "start RUNNING resume-reset legacy lease")
		// Wait for the lease to be listed RUNNING so Activate takes the real
		// resume-reset skip path rather than seeing an empty listing.
		waitLegacyListed(ctx, t, c2, ns2, engine.ClaimWorkflowID(leaseKey), leaseRun.GetRunID(), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
		cluster2, presence2 := clusterFor()
		act2 := intActivation(store2, c2, cluster2, presence2, engine.ClaimProtocolPathNaturalDrain)
		p, err := act2.Activate(ctx)
		must.OKf(t, err, "natural-drain activation with only a RUNNING resume lease")
		if p.State != artifacts.ClaimProtocolStateActive {
			t.Fatalf("activated protocol = %+v, want active", p)
		}
		headKey, err := artifacts.ClaimHeadKey(store2.DeploymentID, ns2, artifacts.DefaultNamespaceID, "default/"+leaseKey)
		must.OKf(t, err, "ClaimHeadKey lease")
		if _, _, herr := heads2.GetHead(ctx, headKey); !errors.Is(herr, artifacts.ErrNotFound) {
			t.Fatalf("natural-drain wrote a head for a resume lease: %v", herr)
		}
	})

	t.Run("pending routing reservation fails closed until the fence confirms then activation completes it", func(t *testing.T) {
		c, _, store, _ := newWorld(t, "fence")
		cluster, presence := clusterFor()
		// Acquire a reservation on a absent record: creates pre_protocol with
		// the reservation and its prior routing baseline.
		obs := cluster.obs
		token, err := store.AcquireRoutingReservation(ctx, obs, engine.Routing{Current: "v2"}, artifacts.ClaimRoutingOpPromote, "v2", nil)
		must.OKf(t, err, "AcquireRoutingReservation")
		cluster.fenceErr = errors.New("routing baseline did not advance")
		act := intActivation(store, c, cluster, presence, engine.ClaimProtocolPathFresh)
		if _, err := act.Activate(ctx); !errors.Is(err, engine.ErrClaimProtocolNotReady) {
			t.Fatalf("activation with a fence that did not confirm = %v, want ErrClaimProtocolNotReady", err)
		}
		pending := protocolOf(t, store)
		if pending == nil || pending.RoutingReservation == nil || pending.RoutingReservation.Token != token || pending.State == artifacts.ClaimProtocolStateActive {
			t.Fatalf("protocol after unconfirmed fence = %+v, want the pending reservation and not active", pending)
		}
		// The fence now confirms: activation completes the reservation
		// (advancing routing_epoch) and transitions to active.
		cluster.fenceErr = nil
		act = intActivation(store, c, cluster, presence, engine.ClaimProtocolPathFresh)
		p, err := act.Activate(ctx)
		must.OKf(t, err, "Activate after fence confirmed")
		if p.State != artifacts.ClaimProtocolStateActive || p.RoutingReservation != nil || p.RoutingEpoch != 1 || p.ActivatedAt == nil {
			t.Fatalf("protocol after fenced activation = %+v, want active, no reservation, epoch 1 and activated_at", p)
		}
		if len(cluster.fences) != 1 || cluster.fences[0].Revision != 11 || cluster.fences[0].ConflictToken != "tok-11" {
			t.Fatalf("fence calls = %+v, want one with the reservation baseline (rev 11, tok-11)", cluster.fences)
		}
	})
}
