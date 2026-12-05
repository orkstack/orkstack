//go:build integration

package engine_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_EncryptedRunsAreCountedByThePresenceOfTheEngineKey asks a
// real cluster the count `orkctl release status` takes of the open runs with
// encrypted payloads. The count's `IS NOT NULL` term is the only one of its
// kind in the codebase, so it is proven here, not assumed.
//
// The attribute is registered as an engine with payload encryption on
// registers it. Two open runs start with OrkflowPayloadEngineKey stamped as
// submit stamps it (engine.RunStartSearchAttributes, from a plan whose
// PayloadKey is indexed) and two without. No worker polls, so every run stays
// open. RunningEncryptedRuns must count exactly the stamped two, and a
// release's count must be a valid query that matches none of them: they
// belong to no release.
func TestIntegration_EncryptedRunsAreCountedByThePresenceOfTheEngineKey(t *testing.T) {
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	temporalNamespace := fmt.Sprintf("%s-encrypted-%d-%d", baseNamespace(), os.Getpid(),
		time.Now().UnixNano()%1_000_000_000)
	temporalClient := dialRoutingCluster(t, ctx, address, temporalNamespace)

	answers, err := task.EnsureSearchAttributes(ctx, temporalClient, temporalNamespace, slog.Default(),
		task.IndexOptions{PayloadEncryption: true})
	if err != nil || !answers.PayloadEngineKey || !answers.Namespace {
		t.Fatalf("provision the indexes: %v (%+v)", err, answers)
	}

	wf := &orkstackv1.Orkflow{
		Name: "deploy-service", Version: "0.1.0", Namespace: "alpha",
		Tasks: []*orkstackv1.Task{{Id: "settle", Uses: "shell", Pool: task.DefaultPool}},
	}
	stamp := time.Now().UnixNano()
	start := func(runID string, sealed bool) {
		t.Helper()
		plan := engine.RunPlan{Namespace: "alpha", Routes: map[string]string{task.DefaultPool: task.DefaultQueue}}
		if sealed {
			plan.PayloadKey = &engine.PayloadKeyPlan{DataKeyID: "dk-1", EngineKeyID: "ek-1", Indexed: true}
		}
		attrs := engine.RunStartSearchAttributes(wf, plan, answers.Namespace, answers.Origin)
		stamped := temporal.NewSearchAttributes(attrs...)
		if _, found := stamped.GetKeyword(task.SearchKeyOrkflowPayloadEngineKey); found != sealed {
			t.Fatalf("the start's attributes stamp %s = %t; want %t", task.SearchAttrOrkflowPayloadEngineKey, found, sealed)
		}
		_, err := temporalClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                    runID,
			TaskQueue:             task.DefaultQueue,
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			TypedSearchAttributes: stamped,
		}, engine.RunWorkflowType, runID, wf, nil, plan)
		must.OKf(t, err, "start %s", runID)
	}
	start(fmt.Sprintf("ork-enc-a-%d", stamp), true)
	start(fmt.Sprintf("ork-enc-b-%d", stamp), true)
	start(fmt.Sprintf("ork-enc-c-%d", stamp), false)
	start(fmt.Sprintf("ork-enc-d-%d", stamp), false)

	reader := engine.NewTemporalRunReader(temporalClient).WithPayloadEngineKeyIndex(true)
	deadline := time.Now().Add(90 * time.Second)
	for {
		n, ok, err := reader.RunningEncryptedRuns(ctx)
		must.OKf(t, err, "RunningEncryptedRuns")
		if ok && n == 2 {
			t.Logf("EVIDENCE running_encrypted_runs=%d of 4 open runs", n)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("RunningEncryptedRuns = %d, ok %t; want exactly the 2 stamped runs", n, ok)
		}
		time.Sleep(time.Second)
	}

	// A release's count is the same predicate behind the release's version
	// term: it must be a query the cluster accepts, and no stamped run is on
	// a release.
	n, ok, err := reader.ReleaseEncryptedRuns(ctx, "orkstack", "v1")
	if err != nil || !ok || n != 0 {
		t.Fatalf("ReleaseEncryptedRuns = %d, %t, %v; want 0, true, nil", n, ok, err)
	}

	// An engine with payload encryption off asks the cluster itself and, the
	// attribute being there, counts the same two.
	off := engine.NewTemporalRunReader(temporalClient).WithPayloadEngineKeyProbe(func(ctx context.Context) (bool, error) {
		return task.PayloadEngineKeyPresent(ctx, temporalClient, temporalNamespace)
	})
	if n, ok, err := off.RunningEncryptedRuns(ctx); err != nil || !ok || n != 2 {
		t.Fatalf("RunningEncryptedRuns through the probe = %d, %t, %v; want 2, true, nil", n, ok, err)
	}
}
