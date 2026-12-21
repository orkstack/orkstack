//go:build integration

package engine_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_RecordClaimHeadHistories records ClaimHeadWorkflow's
// replay fixtures (replay_claim_head_test.go's claimHeadFixtures) from real
// executions on a real cluster, through the updates the API sends:
//
//   - release: start, claim binding, Attach, TTL, Sealing, the ClaimHeadRelease
//     local activity against the in-memory head store, COMPLETED;
//   - deadline: the same handshake plus an unresolved AdmitStart; TTL passes
//     and the internal grace deadline fails the workflow without releasing;
//   - unattached: start with no Attach; the 30s attachment deadline fails the
//     workflow without releasing;
//   - lease-only: LeaseOnly's fixed-key TTL Sleep, COMPLETED;
//   - legacy: an old input shape (no protocol fields), proving the legacy
//     Sleep/COMPLETED branch records no version marker.
//
// It never skips. By default the recordings land under ORK_PROOF_DIR and any
// committed fixture is kept; with ORK_RECORD_GOLDEN_HISTORY=1 it also writes
// missing fixtures. Every recorded history must replay against current code
// and satisfy validateClaimHeadFixture before it is written.
func TestIntegration_RecordClaimHeadHistories(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	c := dialClaimCluster(t, ctx)
	queue := claimQueue()
	startClaimWorker(t, c, queue)

	base := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	type scenario struct {
		name string
		run  func() (*historypb.History, error)
	}
	scenarios := []scenario{
		{name: filepath.Base(claimHeadReleaseFixture), run: func() (*historypb.History, error) {
			return recordClaimHeadRelease(ctx, c, queue, base)
		}},
		{name: filepath.Base(claimHeadDeadlineFixture), run: func() (*historypb.History, error) {
			return recordClaimHeadDeadline(ctx, c, queue, base)
		}},
		{name: filepath.Base(claimHeadUnattachedFixture), run: func() (*historypb.History, error) {
			return recordClaimHeadUnattached(ctx, c, queue, base)
		}},
		{name: filepath.Base(claimHeadLeaseOnlyFixture), run: func() (*historypb.History, error) {
			return recordClaimHeadLeaseOnly(ctx, c, queue, base)
		}},
		{name: filepath.Base(claimHeadLegacyFixture), run: func() (*historypb.History, error) {
			return recordClaimHeadLegacy(ctx, c, queue, base)
		}},
	}
	listed := map[string]bool{}
	for _, tc := range claimHeadFixtures {
		listed[filepath.Base(tc.path)] = true
	}
	for _, sc := range scenarios {
		if !listed[sc.name] {
			t.Fatalf("the recorder writes %s, which claimHeadFixtures does not list", sc.name)
		}
	}
	if len(scenarios) != len(claimHeadFixtures) {
		t.Fatalf("the recorder writes %d scenarios; claimHeadFixtures lists %d", len(scenarios), len(claimHeadFixtures))
	}

	type recorded struct {
		name    string
		history *historypb.History
		err     error
	}
	results := make([]recorded, len(scenarios))
	var wg sync.WaitGroup
	for i, sc := range scenarios {
		wg.Add(1)
		go func(i int, sc scenario) {
			defer wg.Done()
			h, err := sc.run()
			results[i] = recorded{name: sc.name, history: h, err: err}
		}(i, sc)
	}
	wg.Wait()

	failed := false
	for _, r := range results {
		if r.err != nil {
			t.Errorf("%s: %v", r.name, r.err)
			failed = true
			continue
		}
		var spec claimHeadFixtureCase
		for _, tc := range claimHeadFixtures {
			if filepath.Base(tc.path) == r.name {
				spec = tc
				spec.path = r.name
				break
			}
		}
		if !t.Run(r.name, func(t *testing.T) {
			validateClaimHeadFixture(t, spec, r.history)
			replayerErr := replayClaimHeadHistoryForRecorder(r.history)
			must.OKf(t, replayerErr, "%s does not replay against current code", r.name)
			encoded := encodeHistory(t, r.history)
			proof.Write(t, "claim-head-fixtures", r.name, encoded)
			written := "the proof directory only (ORK_RECORD_GOLDEN_HISTORY unset)"
			if os.Getenv("ORK_RECORD_GOLDEN_HISTORY") != "" {
				path := filepath.Join("testdata", "history", r.name)
				if _, err := os.Stat(path); err == nil {
					written = "the proof directory only (" + path + " is committed and kept)"
				} else {
					must.OKf(t, os.WriteFile(path, encoded, 0o644), "write %s", path)
					written = path
				}
			}
			t.Logf("recorded %d events into %s, replayed clean", len(r.history.GetEvents()), written)
		}) {
			failed = true
		}
	}
	if failed {
		t.Fatal("one or more claim-head histories were not recorded")
	}
}

func claimFixtureDigest(name, base string) string {
	sum := sha256.Sum256([]byte(name + ":" + base))
	return hex.EncodeToString(sum[:])
}

func startClaimFixture(
	ctx context.Context,
	c client.Client,
	queue, workflowID string,
	in engine.ClaimWorkflowInput,
) (string, error) {
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                queue,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionTimeout: 0,
	}, engine.ClaimHeadWorkflowType, in)
	if err != nil {
		return "", fmt.Errorf("start %s: %w", workflowID, err)
	}
	return run.GetRunID(), nil
}

func claimFixtureUpdate(
	ctx context.Context,
	c client.Client,
	workflowID, runID, updateName string,
	arg any,
	out any,
) error {
	handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		RunID:        runID,
		UpdateName:   updateName,
		Args:         []any{arg},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("update %s on %s: %w", updateName, workflowID, err)
	}
	if out != nil {
		if err := handle.Get(ctx, out); err != nil {
			return fmt.Errorf("update %s result on %s: %w", updateName, workflowID, err)
		}
	}
	return nil
}

func waitClaimFixtureClosed(
	ctx context.Context,
	c client.Client,
	workflowID, runID string,
	want enumspb.WorkflowExecutionStatus,
) error {
	deadline := time.Now().Add(60 * time.Second)
	for {
		desc, err := c.DescribeWorkflow(ctx, workflowID, runID)
		if err != nil {
			return fmt.Errorf("describe %s: %w", workflowID, err)
		}
		status := desc.RawResponse.GetWorkflowExecutionInfo().GetStatus()
		if status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			if status != want {
				return fmt.Errorf("%s closed %s, want %s", workflowID, status, want)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s did not close within 60s", workflowID)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func claimFixtureHistory(ctx context.Context, c client.Client, workflowID, runID string) (*historypb.History, error) {
	iter := c.GetWorkflowHistory(ctx, workflowID, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	history := &historypb.History{}
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			return nil, fmt.Errorf("history of %s: %w", workflowID, err)
		}
		history.Events = append(history.Events, event)
	}
	return history, nil
}

func recordClaimHeadRelease(ctx context.Context, c client.Client, queue, base string) (*historypb.History, error) {
	name := "release"
	digest := claimFixtureDigest(name, base)
	token := "tok-" + name
	key := "fixture-" + name
	in := engine.ClaimWorkflowInput{
		Key:         key,
		TTL:         claimHeadFixtureTTL,
		ClaimGrace:  claimHeadFixtureGrace,
		Token:       token,
		HeadRelease: &engine.HeadRelease{RawDigest: digest, Slot: artifacts.ClaimSlotShared, Token: token},
		Protocol:    engine.ClaimHeadProtocol,
	}
	workflowID := engine.ClaimHeadWorkflowID(digest, artifacts.ClaimSlotShared, token)
	runID, err := startClaimFixture(ctx, c, queue, workflowID, in)
	if err != nil {
		return nil, err
	}
	var binding engine.Claim
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimUpdateName,
		engine.ClaimRequest{Candidate: engine.Claim{RunID: "ork-fixture-" + name, Fingerprint: "fp-" + name}}, &binding); err != nil {
		return nil, err
	}
	var attached engine.Claim
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimAttachUpdateName,
		engine.ClaimAttachRequest{Token: token, Execution: runID}, &attached); err != nil {
		return nil, err
	}
	if err := waitClaimFixtureClosed(ctx, c, workflowID, runID, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED); err != nil {
		return nil, err
	}
	return claimFixtureHistory(ctx, c, workflowID, runID)
}

func recordClaimHeadDeadline(ctx context.Context, c client.Client, queue, base string) (*historypb.History, error) {
	name := "deadline"
	digest := claimFixtureDigest(name, base)
	token := "tok-" + name
	key := "fixture-" + name
	in := engine.ClaimWorkflowInput{
		Key:         key,
		TTL:         claimHeadFixtureTTL,
		ClaimGrace:  claimHeadFixtureGrace,
		Token:       token,
		HeadRelease: &engine.HeadRelease{RawDigest: digest, Slot: artifacts.ClaimSlotShared, Token: token},
		Protocol:    engine.ClaimHeadProtocol,
	}
	workflowID := engine.ClaimHeadWorkflowID(digest, artifacts.ClaimSlotShared, token)
	runID, err := startClaimFixture(ctx, c, queue, workflowID, in)
	if err != nil {
		return nil, err
	}
	runIDClaimed := "ork-fixture-" + name
	var binding engine.Claim
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimUpdateName,
		engine.ClaimRequest{Candidate: engine.Claim{RunID: runIDClaimed, Fingerprint: "fp-" + name}}, &binding); err != nil {
		return nil, err
	}
	var attached engine.Claim
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimAttachUpdateName,
		engine.ClaimAttachRequest{Token: token, Execution: runID}, &attached); err != nil {
		return nil, err
	}
	var admitted engine.AdmitStartResult
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimAdmitStartUpdateName,
		engine.ClaimAdmitStartRequest{RunID: runIDClaimed, AttemptToken: "attempt-1"}, &admitted); err != nil {
		return nil, err
	}
	if admitted.Outcome != engine.AdmitStartOutcomeAdmitted {
		return nil, fmt.Errorf("%s admit_start = %+v, want admitted", workflowID, admitted)
	}
	if err := waitClaimFixtureClosed(ctx, c, workflowID, runID, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED); err != nil {
		return nil, err
	}
	return claimFixtureHistory(ctx, c, workflowID, runID)
}

func recordClaimHeadUnattached(ctx context.Context, c client.Client, queue, base string) (*historypb.History, error) {
	name := "unattached"
	digest := claimFixtureDigest(name, base)
	token := "tok-" + name
	key := "fixture-" + name
	in := engine.ClaimWorkflowInput{
		Key:         key,
		TTL:         claimHeadFixtureTTL,
		ClaimGrace:  claimHeadFixtureGrace,
		Token:       token,
		HeadRelease: &engine.HeadRelease{RawDigest: digest, Slot: artifacts.ClaimSlotShared, Token: token},
		Protocol:    engine.ClaimHeadProtocol,
	}
	workflowID := engine.ClaimHeadWorkflowID(digest, artifacts.ClaimSlotShared, token)
	runID, err := startClaimFixture(ctx, c, queue, workflowID, in)
	if err != nil {
		return nil, err
	}
	if err := waitClaimFixtureClosed(ctx, c, workflowID, runID, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED); err != nil {
		return nil, err
	}
	return claimFixtureHistory(ctx, c, workflowID, runID)
}

func recordClaimHeadLeaseOnly(ctx context.Context, c client.Client, queue, base string) (*historypb.History, error) {
	name := "lease"
	key := "resume-reset:fixture-" + name + "-" + base
	in := engine.ClaimWorkflowInput{
		Key:        key,
		TTL:        claimHeadFixtureTTL,
		ClaimGrace: claimHeadFixtureGrace,
		LeaseOnly:  true,
		Protocol:   engine.ClaimHeadProtocol,
	}
	workflowID := engine.ClaimWorkflowID(key)
	runID, err := startClaimFixture(ctx, c, queue, workflowID, in)
	if err != nil {
		return nil, err
	}
	var binding engine.Claim
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimUpdateName,
		engine.ClaimRequest{Candidate: engine.Claim{RunID: "ork-fixture-" + name}}, &binding); err != nil {
		return nil, err
	}
	if err := waitClaimFixtureClosed(ctx, c, workflowID, runID, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED); err != nil {
		return nil, err
	}
	return claimFixtureHistory(ctx, c, workflowID, runID)
}

func recordClaimHeadLegacy(ctx context.Context, c client.Client, queue, base string) (*historypb.History, error) {
	name := "legacy"
	key := "fixture-" + name + "-" + base
	in := engine.ClaimWorkflowInput{
		Key: key,
		TTL: claimHeadFixtureTTL,
	}
	workflowID := engine.ClaimWorkflowID(key)
	runID, err := startClaimFixture(ctx, c, queue, workflowID, in)
	if err != nil {
		return nil, err
	}
	var binding engine.Claim
	if err := claimFixtureUpdate(ctx, c, workflowID, runID, engine.ClaimUpdateName,
		engine.ClaimRequest{Candidate: engine.Claim{RunID: "ork-fixture-" + name}}, &binding); err != nil {
		return nil, err
	}
	if err := waitClaimFixtureClosed(ctx, c, workflowID, runID, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED); err != nil {
		return nil, err
	}
	return claimFixtureHistory(ctx, c, workflowID, runID)
}
