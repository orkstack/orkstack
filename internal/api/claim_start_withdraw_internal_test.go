package api

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"go.temporal.io/api/serviceerror"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// toggledInputs lets a test fail claimReceived after AdmitClaimStart has
// already admitted the attempt token. A store failure cannot be injected on
// demand into a real artifact claimer, so this wraps the real one.
type toggledInputs struct {
	inputClaimer
	err error
}

func (f *toggledInputs) StatAndClaimChildInputs(ctx context.Context, req engine.ArtifactClaimRequest) error {
	if f.err != nil {
		return f.err
	}
	return f.inputClaimer.StatAndClaimChildInputs(ctx, req)
}

// failingRunContexts fails writeRunObjects at the run-context object.
type failingRunContexts struct{ err error }

func (f failingRunContexts) WriteRunContext(context.Context, string, string, []byte) error {
	return f.err
}

// claimOfTheWorld reads the one claim head and the life of its one slot, for
// assertions about PendingStarts and Started.
func claimOfTheWorld(t *testing.T, s *Service) (artifacts.ClaimSlot, engine.ClaimLife) {
	t.Helper()
	ctx := context.Background()
	keys, err := s.claimHeads.ListHeads(ctx)
	if err != nil {
		t.Fatalf("ListHeads: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("claim heads = %v, want one", keys)
	}
	head, _, err := s.claimHeads.GetHead(ctx, keys[0])
	if err != nil {
		t.Fatalf("GetHead: %v", err)
	}
	if len(head.Slots) != 1 {
		t.Fatalf("head slots = %+v, want one", head.Slots)
	}
	slot := head.Slots[0]
	life, err := s.idempotency.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
	if err != nil {
		t.Fatalf("QueryClaimLife: %v", err)
	}
	return slot, life
}

// newKeyedAgainWorld starts one message run of deploy, whose received
// artifact gives a keyed run-again something to claim before it starts.
func newKeyedAgainWorld(t *testing.T) *startWorld {
	t.Helper()
	w := newStartWorld(t)
	w.s.artifactStore = w.objects
	w.s.inputClaims = engine.NewArtifactClaimActivities(w.objects, &claimedInputs{})
	if got := w.start(t, w.startRequest()); got.GetDisposition() != orkstackv1.Disposition_DISPOSITION_ACCEPTED {
		t.Fatalf("message start = %v, want ACCEPTED", got)
	}
	// A keyed submit that holds no identity is the asserted-mode shape a
	// unit test can exercise without credentials.
	w.s.access = nil
	return w
}

func keyedRunAgainRequest(w *startWorld, key string) *orkstackv1.SubmitRunRequest {
	return &orkstackv1.SubmitRunRequest{
		Namespace:      "default",
		OrkflowName:    "deploy",
		SourceRunId:    mintedID,
		Input:          w.starter.inputs[mintedID],
		IdempotencyKey: key,
	}
}

// A start that fails before the starter is invoked must withdraw its
// admitted attempt token, so repeated pre-start failures cannot fill the
// 32-pending-attempt bound and the same key can still start its run once.
func TestSubmitRun_KeyedStartWithdrawsTokenWhenClaimReceivedFails(t *testing.T) {
	ctx := context.Background()
	const againID = "ork-01kyz0000000000000000000cc"
	w := newKeyedAgainWorld(t)
	inputs := &toggledInputs{inputClaimer: w.s.inputClaims, err: errors.New("claim store unavailable")}
	w.s.inputClaims = inputs
	w.s.newRunID = func() string { return againID }
	req := keyedRunAgainRequest(w, "key")

	_, err := w.s.SubmitRun(ctx, connect.NewRequest(req))
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "claim the run's input artifacts") {
		t.Fatalf("submit with failed claimReceived = %v, want Unavailable naming the claim", err)
	}
	if len(w.starter.plans) != 1 {
		t.Fatalf("failed pre-start submission started %d runs, want only the message run", len(w.starter.plans))
	}
	slot, life := claimOfTheWorld(t, w.s)
	if slot.RunID != againID {
		t.Fatalf("claim names run %q, want %q", slot.RunID, againID)
	}
	if life.Started || len(life.PendingStarts) != 0 || life.PendingCount != 0 {
		t.Fatalf("after a failed pre-start claimReceived: started=%v pending=%v count=%d; want no pending attempt",
			life.Started, life.PendingStarts, life.PendingCount)
	}

	inputs.err = nil
	resp, err := w.s.SubmitRun(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatalf("retry after cleared claimReceived failure: %v", err)
	}
	if got := resp.Msg.GetRun().GetId(); got != againID {
		t.Fatalf("retry started/answered run %q, want the claimed %q", got, againID)
	}
	if len(w.starter.plans) != 2 {
		t.Fatalf("retry started %d runs in total, want the message run plus %s once", len(w.starter.plans), againID)
	}
	_, life = claimOfTheWorld(t, w.s)
	if !life.Started || len(life.PendingStarts) != 0 || life.PendingCount != 0 {
		t.Fatalf("after the retry started: started=%v pending=%v count=%d; want started with no pending attempt",
			life.Started, life.PendingStarts, life.PendingCount)
	}
}

// The same for a writeRunObjects failure before the starter runs.
func TestSubmitRun_KeyedStartWithdrawsTokenWhenWriteRunObjectsFails(t *testing.T) {
	ctx := context.Background()
	const againID = "ork-01kyz0000000000000000000dd"
	w := newKeyedAgainWorld(t)
	w.s.runContexts = failingRunContexts{err: errors.New("run context store unavailable")}
	w.s.newRunID = func() string { return againID }
	req := keyedRunAgainRequest(w, "key")

	_, err := w.s.SubmitRun(ctx, connect.NewRequest(req))
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "store the run's context") {
		t.Fatalf("submit with failed writeRunObjects = %v, want Unavailable naming the run context", err)
	}
	if len(w.starter.plans) != 1 {
		t.Fatalf("failed pre-start submission started %d runs, want only the message run", len(w.starter.plans))
	}
	slot, life := claimOfTheWorld(t, w.s)
	if slot.RunID != againID {
		t.Fatalf("claim names run %q, want %q", slot.RunID, againID)
	}
	if life.Started || len(life.PendingStarts) != 0 || life.PendingCount != 0 {
		t.Fatalf("after a failed pre-start writeRunObjects: started=%v pending=%v count=%d; want no pending attempt",
			life.Started, life.PendingStarts, life.PendingCount)
	}

	store, err := artifacts.NewLocalRunContextStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalRunContextStore: %v", err)
	}
	w.s.runContexts = store
	resp, err := w.s.SubmitRun(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatalf("retry after cleared writeRunObjects failure: %v", err)
	}
	if got := resp.Msg.GetRun().GetId(); got != againID {
		t.Fatalf("retry started/answered run %q, want the claimed %q", got, againID)
	}
	if len(w.starter.plans) != 2 {
		t.Fatalf("retry started %d runs in total, want the message run plus %s once", len(w.starter.plans), againID)
	}
	_, life = claimOfTheWorld(t, w.s)
	if !life.Started || len(life.PendingStarts) != 0 || life.PendingCount != 0 {
		t.Fatalf("after the retry started: started=%v pending=%v count=%d; want started with no pending attempt",
			life.Started, life.PendingStarts, life.PendingCount)
	}
}

// Directly at startRun: every error known to happen before the starter is
// invoked withdraws the attempt token, including unadmittedPlan.
func TestStartRun_WithdrawsTokenOnPreStarterFailures(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		setup func(*Service, *submission)
	}{
		"writeRunObjects": {
			setup: func(_ *Service, sub *submission) {
				sub.runContextObject = []byte(`{}`)
			},
		},
		"claimReceived": {
			setup: func(s *Service, sub *submission) {
				s.inputClaims = &toggledInputs{err: errors.New("claim store unavailable")}
				sub.plan.InputArtifacts = []engine.NamedArtifactPlan{{Name: "dataset"}}
			},
		},
		"unadmittedPlan": {
			setup: func(_ *Service, sub *submission) {
				sub.plan.Identity = &engine.IdentityPlan{AdmissionSHA256: placeholderAdmission()}
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			starter := &startingCluster{starts: &startsOf{runs: map[string]*engine.RunStartRecord{}},
				plans: map[string]engine.RunPlan{}, inputs: map[string]*orkstackv1.Payload{}}
			s := quietService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Starter: starter, Capabilities: testHeadCaps{}})
			const runID = "ork-01kyz0000000000000000000ee"
			slot, attemptToken := admittedClaimForTest(t, s, runID)
			sub := submission{
				key: "k", namespace: "default",
				wf:           &orkstackv1.Orkflow{Name: "hello_ork", Version: "1.0.0"},
				claimSlot:    &slot,
				attemptToken: attemptToken,
				origin:       &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT},
			}
			tc.setup(s, &sub)
			run := &orkstackv1.Run{Id: runID, Namespace: "default", OrkflowName: "hello_ork", OrkflowVersion: "1.0.0"}
			if _, err := s.startRun(ctx, run, sub, false, false); err == nil {
				t.Fatal("startRun succeeded before the starter could run")
			}
			if len(starter.plans) != 0 {
				t.Fatalf("starter was invoked for %v", starter.plans)
			}
			life, err := s.idempotency.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
			if err != nil {
				t.Fatalf("QueryClaimLife: %v", err)
			}
			if len(life.PendingStarts) != 0 || life.PendingCount != 0 {
				t.Fatalf("pre-starter failure left pending starts %v (count %d), want none", life.PendingStarts, life.PendingCount)
			}
		})
	}
}

// admittedClaimForTest starts an attached claim execution with one admitted
// attempt token, returning its slot and token.
func admittedClaimForTest(t *testing.T, s *Service, runID string) (artifacts.ClaimSlot, string) {
	t.Helper()
	ctx := context.Background()
	cl, ok := s.idempotency.(*inMemoryClaimer)
	if !ok {
		t.Fatalf("service claimer = %T, want *inMemoryClaimer", s.idempotency)
	}
	const claimToken = "claim-token"
	wfID := "ork-idem-test-" + runID
	exec, _, err := cl.StartClaimHead(ctx, wfID, engine.ClaimWorkflowInput{
		Key: "default/k", Token: claimToken, TTL: engine.DefaultClaimTTL, Protocol: engine.ClaimHeadProtocol,
	}, engine.Claim{RunID: runID, Fingerprint: "fp"})
	if err != nil {
		t.Fatalf("StartClaimHead: %v", err)
	}
	if err := cl.AttachClaimHead(ctx, wfID, exec, claimToken); err != nil {
		t.Fatalf("AttachClaimHead: %v", err)
	}
	const attemptToken = "attempt-token"
	res, err := cl.AdmitClaimStart(ctx, wfID, exec, runID, attemptToken)
	if err != nil {
		t.Fatalf("AdmitClaimStart: %v", err)
	}
	if res.Outcome != engine.AdmitStartOutcomeAdmitted {
		t.Fatalf("AdmitClaimStart = %+v, want admitted", res)
	}
	return artifacts.ClaimSlot{
		Slot:            artifacts.ClaimSlotShared,
		Token:           claimToken,
		ClaimWorkflowID: wfID,
		ClaimExecution:  exec,
		RunID:           runID,
		BindingState:    artifacts.ClaimBindingSynced,
		Fingerprint:     "fp",
		SlotState:       artifacts.ClaimSlotStateActive,
	}, attemptToken
}

// An unknown start outcome happens after the starter was invoked, so its
// attempt token stays pending for the retry and is not over-refused.
func TestSubmitRun_KeyedUnknownStartLeavesTokenPending(t *testing.T) {
	ctx := context.Background()
	const againID = "ork-01kyz0000000000000000000ff"
	w := newKeyedAgainWorld(t)
	w.s.newRunID = func() string { return againID }
	w.starter.err = serviceerror.NewUnavailable("frontend gone")
	req := keyedRunAgainRequest(w, "key")

	_, err := w.s.SubmitRun(ctx, connect.NewRequest(req))
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "it may still start") {
		t.Fatalf("submit with unknown start = %v, want Unavailable unknown-outcome wording", err)
	}
	if len(w.starter.plans) != 1 {
		t.Fatalf("unknown start recorded %d runs, want only the message run", len(w.starter.plans))
	}
	_, life := claimOfTheWorld(t, w.s)
	if life.Started || len(life.PendingStarts) != 1 || life.PendingCount != 1 {
		t.Fatalf("after an unknown start: started=%v pending=%v count=%d; want one pending attempt kept",
			life.Started, life.PendingStarts, life.PendingCount)
	}

	w.starter.err = nil
	resp, err := w.s.SubmitRun(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatalf("retry after the cluster recovered: %v", err)
	}
	if got := resp.Msg.GetRun().GetId(); got != againID {
		t.Fatalf("retry started/answered run %q, want %q", got, againID)
	}
	if len(w.starter.plans) != 2 {
		t.Fatalf("retry started %d runs in total, want the message run plus %s once", len(w.starter.plans), againID)
	}
	_, life = claimOfTheWorld(t, w.s)
	if !life.Started || len(life.PendingStarts) != 0 || life.PendingCount != 0 {
		t.Fatalf("after the retry started: started=%v pending=%v count=%d; want started with no pending attempt",
			life.Started, life.PendingStarts, life.PendingCount)
	}
}
