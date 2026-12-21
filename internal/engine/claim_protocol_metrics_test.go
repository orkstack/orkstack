package engine

import (
	"context"
	"testing"
	"time"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

func TestCensusMigrationMetrics_CreatePoisonRetireOnce(t *testing.T) {
	ctx := context.Background()
	store := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
	key, err := artifacts.ClaimHeadKey("dep", "tn", artifacts.DefaultNamespaceID, "ns/census")
	if err != nil {
		t.Fatal(err)
	}
	log := &claimHookLogEngine{}
	act := &ClaimProtocolActivation{
		Store:          ClaimProtocolStore{Heads: store, DeploymentID: "dep", TemporalNamespace: "tn"},
		OnHeadCAS:      func(_ context.Context, r string) { log.cas = append(log.cas, r) },
		OnHeadCreated:  func(_ context.Context, n int) { log.created = append(log.created, n) },
		OnPoisonedSlot: func(_ context.Context, c string) { log.poisoned = append(log.poisoned, c) },
		OnRetiredHead:  func(_ context.Context, c string) { log.retired = append(log.retired, c) },
	}
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	slots := []artifacts.ClaimSlot{{
		Slot: "shared", Legacy: true, SlotState: artifacts.ClaimSlotStatePoisoned,
		PoisonReason: "reset", PoisonedAt: &now, BindingState: artifacts.ClaimBindingSynced,
	}}
	if err := act.mergeLegacyHead(ctx, key, slots, true, "reset", false); err != nil {
		t.Fatalf("mergeLegacyHead: %v", err)
	}
	if len(log.cas) != 1 || log.cas[0] != "applied" || len(log.created) != 1 || log.created[0] <= 0 {
		t.Fatalf("head CAS/created = %v / %v, want one applied and positive bytes", log.cas, log.created)
	}
	if len(log.poisoned) != 1 || log.poisoned[0] != "reset" || len(log.retired) != 1 || log.retired[0] != "reset" {
		t.Fatalf("poison/retire = %v / %v, want one reset each", log.poisoned, log.retired)
	}
	// Re-running the idempotent census merge must not count the same head,
	// poison or retirement again.
	if err := act.mergeLegacyHead(ctx, key, slots, true, "reset", false); err != nil {
		t.Fatalf("repeat mergeLegacyHead: %v", err)
	}
	if len(log.created) != 1 || len(log.poisoned) != 1 || len(log.retired) != 1 {
		t.Fatalf("repeat census counted create/poison/retire again: %v / %v / %v", log.created, log.poisoned, log.retired)
	}
}

type claimHookLogEngine struct {
	cas      []string
	created  []int
	poisoned []string
	retired  []string
}
