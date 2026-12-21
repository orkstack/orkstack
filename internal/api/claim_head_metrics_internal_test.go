package api

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

type claimHookLog struct {
	headCAS      []string
	poisoned     []string
	retired      []string
	created      []int
	headUnscoped int
	stale        []int64
}

func (l *claimHookLog) hooks() ClaimMetricHooks {
	return ClaimMetricHooks{
		HeadCAS:      func(_ context.Context, result string) { l.headCAS = append(l.headCAS, result) },
		PoisonedSlot: func(_ context.Context, cause string) { l.poisoned = append(l.poisoned, cause) },
		RetiredHead:  func(_ context.Context, cause string) { l.retired = append(l.retired, cause) },
		HeadCreated:  func(_ context.Context, bytes int) { l.created = append(l.created, bytes) },
		HeadUnscoped: func(context.Context) { l.headUnscoped++ },
		StaleSlots:   func(_ context.Context, n int64) { l.stale = append(l.stale, n) },
	}
}

func testClaimHead(t *testing.T, slots ...artifacts.ClaimSlot) *artifacts.ClaimHead {
	t.Helper()
	h := &artifacts.ClaimHead{FormatVersion: artifacts.ClaimHeadFormatVersion,
		State: artifacts.ClaimHeadStateActive, Slots: slots}
	if err := artifacts.ValidateClaimHead(h); err != nil {
		t.Fatalf("test claim head invalid: %v", err)
	}
	return h
}

func testClaimSlot(slot, wf, exec string) artifacts.ClaimSlot {
	tail := slot
	if len(tail) > 8 {
		tail = tail[len(tail)-8:]
	}
	return artifacts.ClaimSlot{
		Slot: slot, Token: "tok-" + tail, ClaimWorkflowID: wf, ClaimExecution: exec,
		RunID: "run-1", BindingState: artifacts.ClaimBindingSynced,
		SlotState: artifacts.ClaimSlotStateActive,
	}
}

func TestClaimHeadMetrics_CreateBytesCASAndNoDoubleCount(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	log := &claimHookLog{}
	s := &Service{claimHeads: store, claimMetrics: log.hooks()}
	key, err := artifacts.ClaimHeadKey("dep", "tn", artifacts.DefaultNamespaceID, "ns/key")
	if err != nil {
		t.Fatal(err)
	}
	c := claimCoords{key: "secret-key", headKey: key}
	head := testClaimHead(t, testClaimSlot(artifacts.ClaimSlotShared, "wf-1", "exec-1"))
	wantBytes, err := artifacts.EncodeClaimHead(head)
	if err != nil {
		t.Fatal(err)
	}
	etag, applied, err := s.writeClaimHeadCAS(ctx, c, head, false, "")
	if err != nil || !applied {
		t.Fatalf("create CAS = %v, %v; want applied", applied, err)
	}
	if len(log.created) != 1 || log.created[0] != len(wantBytes) {
		t.Fatalf("created bytes = %v, want [%d]", log.created, len(wantBytes))
	}
	if len(log.headCAS) != 1 || log.headCAS[0] != "applied" {
		t.Fatalf("CAS results = %v, want [applied]", log.headCAS)
	}
	// Updating an existing head is an applied CAS but never another creation.
	if _, applied, err := s.writeClaimHeadCAS(ctx, c, head, true, etag); err != nil || !applied {
		t.Fatalf("update CAS = %v, %v; want applied", applied, err)
	}
	if len(log.created) != 1 {
		t.Fatalf("update counted a creation: %v", log.created)
	}
	// A stale etag loses the CAS once and is recorded as conflict, not applied.
	if _, applied, err := s.writeClaimHeadCAS(ctx, c, head, true, etag); err != nil || applied {
		t.Fatalf("stale-etag CAS = %v, %v; want clean lost CAS", applied, err)
	}
	if got := strings.Join(log.headCAS, ","); got != "applied,applied,conflict" {
		t.Fatalf("CAS results = %q, want applied,applied,conflict", got)
	}
	if len(log.created) != 1 {
		t.Fatalf("creation bytes counted on updates: %v", log.created)
	}
}

func TestClaimHeadMetrics_PoisonRetireCausesOnce(t *testing.T) {
	ctx := context.Background()
	store := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
	log := &claimHookLog{}
	s := &Service{claimHeads: store, claimMetrics: log.hooks()}
	key, _ := artifacts.ClaimHeadKey("dep", "tn", artifacts.DefaultNamespaceID, "ns/shared")
	c := claimCoords{key: "secret", headKey: key}
	head := testClaimHead(t, testClaimSlot(artifacts.ClaimSlotShared, "wf", "exec"))
	etag, applied, err := s.writeClaimHeadCAS(ctx, c, head, false, "")
	if err != nil || !applied {
		t.Fatalf("create CAS = %v, %v", applied, err)
	}
	next, applied, err := s.poisonSlotCAS(ctx, c, head, etag, true, artifacts.ClaimSlotShared, "reset")
	if err != nil || !applied || next == nil {
		t.Fatalf("poison slot CAS = %v, %v, %v", next, applied, err)
	}
	if next.State != artifacts.ClaimHeadStateRetired || next.RetiredReason != "reset" {
		t.Fatalf("poisoned shared head = %s/%s, want retired/reset", next.State, next.RetiredReason)
	}
	if strings.Join(log.poisoned, ",") != "reset" || strings.Join(log.retired, ",") != "reset" {
		t.Fatalf("poison/retire = %v / %v, want one reset each", log.poisoned, log.retired)
	}
	// Poisoning/retiring an already poisoned shared slot again is a no-op.
	_, etag2, err := store.GetHead(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, applied, err := s.poisonSlotCAS(ctx, c, next, etag2, true, artifacts.ClaimSlotShared, "terminated"); err != nil || !applied {
		t.Fatalf("repeat poison = %v, %v", applied, err)
	}
	if len(log.poisoned) != 1 || len(log.retired) != 1 {
		t.Fatalf("repeat poison counted: %v / %v", log.poisoned, log.retired)
	}
}

func TestClaimHeadMetrics_OwnerPoisonDoesNotRetireHead(t *testing.T) {
	ctx := context.Background()
	store := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
	log := &claimHookLog{}
	s := &Service{claimHeads: store, claimMetrics: log.hooks()}
	key, _ := artifacts.ClaimHeadKey("dep", "tn", artifacts.DefaultNamespaceID, "ns/owner")
	c := claimCoords{key: "secret", headKey: key}
	owner := artifacts.ClaimSlotOwner(strings.Repeat("a", 64))
	head := testClaimHead(t, testClaimSlot(owner, "wf-o", "exec-o"))
	etag, applied, err := s.writeClaimHeadCAS(ctx, c, head, false, "")
	if err != nil || !applied {
		t.Fatalf("create CAS = %v, %v", applied, err)
	}
	next, applied, err := s.poisonSlotCAS(ctx, c, head, etag, true, owner, "terminated")
	if err != nil || !applied || next == nil {
		t.Fatalf("poison owner = %v, %v, %v", next, applied, err)
	}
	if next.State == artifacts.ClaimHeadStateRetired || len(log.retired) != 0 {
		t.Fatalf("owner poison retired head/counted %v: state=%s", log.retired, next.State)
	}
	if strings.Join(log.poisoned, ",") != "terminated" {
		t.Fatalf("poisoned = %v, want [terminated]", log.poisoned)
	}
	_, etag2, err := store.GetHead(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.retireHeadCAS(ctx, c, next, etag2, true, "legacy_overlap"); err != nil {
		t.Fatalf("retire head: %v", err)
	}
	if strings.Join(log.retired, ",") != "legacy_overlap" {
		t.Fatalf("retired = %v, want [legacy_overlap]", log.retired)
	}
}

func TestKeyedGate_HeadUnscopedMetricOnce(t *testing.T) {
	log := &claimHookLog{}
	s := &Service{claimMetrics: log.hooks()}
	for i := 0; i < 3; i++ {
		if err := s.checkHeadStoreScoped(context.Background()); err != nil {
			t.Fatalf("identity-off check: %v", err)
		}
	}
	if log.headUnscoped != 1 {
		t.Fatalf("head_unscoped count = %d, want the one-time 1", log.headUnscoped)
	}
}

type sweepIdemStub struct {
	IdempotencyClaimer
	describe func(ctx context.Context, workflowID, execution string) (engine.ClaimDescription, error)
}

func (s *sweepIdemStub) DescribeClaimHead(ctx context.Context, workflowID, execution string) (engine.ClaimDescription, error) {
	return s.describe(ctx, workflowID, execution)
}

func TestRefreshStaleClaimSlots_ReadOnlyInventory(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	key, _ := artifacts.ClaimHeadKey("dep", "tn", artifacts.DefaultNamespaceID, "ns/stale")
	owner := func(c byte) string { return artifacts.ClaimSlotOwner(strings.Repeat(string(c), 64)) }
	slots := []artifacts.ClaimSlot{
		testClaimSlot(owner('1'), "wf-legacy", "e-legacy"),
		testClaimSlot(owner('2'), "wf-mis", "e-mis"),
		testClaimSlot(owner('3'), "wf-missing", "e-missing"),
		testClaimSlot(owner('4'), "wf-run", "e-run"),
		testClaimSlot(owner('5'), "wf-abn", "e-abn"),
		testClaimSlot(owner('6'), "wf-reset", "e-reset"),
		testClaimSlot(owner('7'), "wf-poisoned", "e-p"),
	}
	slots[0].Legacy = true
	slots[6].SlotState = artifacts.ClaimSlotStatePoisoned
	slots[6].PoisonReason = "terminated"
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	slots[6].PoisonedAt = &now
	head := testClaimHead(t, slots...)
	if _, err := store.PutHead(ctx, key, head, artifacts.PutConditions{IfAbsent: true}); err != nil {
		t.Fatal(err)
	}
	before, beforeETag, err := store.GetHead(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	beforeBytes, _ := artifacts.EncodeClaimHead(before)
	desc := func(wf, exec string) engine.ClaimDescription {
		return engine.ClaimDescription{WorkflowID: wf, Execution: exec, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			FirstRunID: exec}
	}
	stub := &sweepIdemStub{describe: func(_ context.Context, wf, exec string) (engine.ClaimDescription, error) {
		switch wf {
		case "wf-missing":
			return engine.ClaimDescription{}, engine.ErrClaimNotFound
		case "wf-mis":
			return desc(wf, "e-other"), nil
		case "wf-abn":
			if exec == "" {
				return desc(wf, "e-abn"), nil
			}
			d := desc(wf, "e-abn")
			d.Status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
			return d, nil
		case "wf-reset":
			return engine.ClaimDescription{WorkflowID: wf, Execution: "e-reset", Reset: true}, nil
		default:
			return desc(wf, strings.TrimPrefix(exec+"", "")), nil
		}
	}}
	// Ensure the normal running slot gets its own execution on both reads.
	base := stub.describe
	stub.describe = func(ctx context.Context, wf, exec string) (engine.ClaimDescription, error) {
		if wf == "wf-run" {
			return desc(wf, "e-run"), nil
		}
		if wf == "wf-legacy" {
			return desc(wf, "e-legacy"), nil
		}
		return base(ctx, wf, exec)
	}
	log := &claimHookLog{}
	s := &Service{claimHeads: store, idempotency: stub, claimMetrics: log.hooks()}
	n, err := s.RefreshStaleClaimSlots(ctx)
	if err != nil {
		t.Fatalf("RefreshStaleClaimSlots: %v", err)
	}
	if n != 5 {
		t.Fatalf("stale count = %d, want 5 (legacy, mismatch, missing, abnormal, reset)", n)
	}
	if len(log.stale) != 1 || log.stale[0] != 5 {
		t.Fatalf("gauge records = %v, want [5]", log.stale)
	}
	after, afterETag, err := store.GetHead(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	afterBytes, _ := artifacts.EncodeClaimHead(after)
	if string(beforeBytes) != string(afterBytes) || beforeETag != afterETag {
		t.Fatalf("sweep mutated the head: bytes/etag changed (etag %q -> %q)", beforeETag, afterETag)
	}

	// A cluster read failure records nothing and leaves the gauge unchanged.
	failStore := artifacts.NewClaimHeadStoreOn(artifacts.NewMemoryCAS())
	failKey, _ := artifacts.ClaimHeadKey("dep", "tn", artifacts.DefaultNamespaceID, "ns/fail")
	if _, err := failStore.PutHead(ctx, failKey, testClaimHead(t, testClaimSlot(owner('8'), "wf-fail", "e-fail")), artifacts.PutConditions{IfAbsent: true}); err != nil {
		t.Fatal(err)
	}
	failLog := &claimHookLog{}
	failSvc := &Service{claimHeads: failStore, claimMetrics: failLog.hooks(), idempotency: &sweepIdemStub{
		describe: func(context.Context, string, string) (engine.ClaimDescription, error) {
			return engine.ClaimDescription{}, errors.New("cluster down")
		}}}
	if _, err := failSvc.RefreshStaleClaimSlots(ctx); err == nil {
		t.Fatal("sweep with unreadable cluster succeeded, want error")
	}
	if len(failLog.stale) != 0 {
		t.Fatalf("failed sweep recorded gauge %v, want nothing", failLog.stale)
	}
}
