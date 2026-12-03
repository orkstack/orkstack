package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// TestCheckPayloadEncryptionSupport: an encrypted run is refused on the
// first pool one of whose Orkers cannot run a task of an encrypted run,
// naming the Orker and its build; a pool whose every Orker can passes; a
// task that runs no container asks nothing; a pool none of whose Orkers
// answers is not refused.
func TestCheckPayloadEncryptionSupport(t *testing.T) {
	planned := &orkstackv1.Orkflow{Name: "deploy", Tasks: []*orkstackv1.Task{
		{Id: "build", Pool: "cpu"}, {Id: "approve", Pool: "idle", Await: &orkstackv1.AwaitSpec{}}, {Id: "push", Pool: "gpu"},
	}}
	ns := &orkstackv1.Namespace{Name: "ml"}
	fleet := func(gpuServes bool) *fakeFleet {
		cpu := currentOrker("cpu-1", "cpu", 0)
		cpu.PayloadEncryptionSupported = true
		gpu := currentOrker("gpu-3", "gpu", 0)
		gpu.BuildId, gpu.PayloadEncryptionSupported = "2026.11.18", gpuServes
		return fleetOf(cpu, gpu)
	}
	if err := cachePoolsResolver(fleet(true)).CheckPayloadEncryptionSupport(context.Background(), ns, planned); err != nil {
		t.Fatalf("every Orker serves it: %v", err)
	}
	err := cachePoolsResolver(fleet(false)).CheckPayloadEncryptionSupport(context.Background(), ns, planned)
	var refused *engine.PoolNoPayloadEncryptionError
	if !errors.As(err, &refused) || refused.Pool != "gpu" || refused.OrkerID != "gpu-3" || refused.BuildID != "2026.11.18" ||
		!strings.Contains(err.Error(), engine.ReasonPoolNoPayloadEncryption) || !strings.Contains(err.Error(), "push") {
		t.Fatalf("err = %v", err)
	}
	if err := cachePoolsResolver(&fakeFleet{silent: []string{"cpu-1", "gpu-3"}}).CheckPayloadEncryptionSupport(context.Background(), ns, planned); err != nil {
		t.Fatalf("no Orker answering is refused: %v", err)
	}
}
