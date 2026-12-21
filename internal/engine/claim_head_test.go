package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

const (
	chTestRunID = "default-test-run-id"
	chTestToken = "tok-1"
	chTestSlot  = artifacts.ClaimSlotShared
	chTestRun   = "ork-1-1"
	chSecondRun = "ork-2-2"
	chThirdRun  = "ork-3-3"
)

// chTestDigest is a 64 lowercase hex claim head digest used by workflow tests
// that do not need the store.
var chTestDigest = strings.Repeat("ab", 32)

func chHeadInput(ttl, grace time.Duration) ClaimWorkflowInput {
	return ClaimWorkflowInput{
		Key:         "order-42",
		TTL:         ttl,
		ClaimGrace:  grace,
		Token:       chTestToken,
		HeadRelease: &HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken},
		Protocol:    ClaimHeadProtocol,
	}
}

func chLeaseInput(ttl, grace time.Duration) ClaimWorkflowInput {
	return ClaimWorkflowInput{
		Key:        "resume-reset:plan-1",
		TTL:        ttl,
		ClaimGrace: grace,
		LeaseOnly:  true,
		Protocol:   ClaimHeadProtocol,
	}
}

// chActivityRecorder stands in for the engine's release activity in workflow
// unit tests, where the test environment executes activities in-process and a
// real store cannot be told to fail a chosen number of times deterministically.
type chActivityRecorder struct {
	mu        sync.Mutex
	calls     []HeadRelease
	failFirst int
	failErr   error
}

func (r *chActivityRecorder) release(_ context.Context, rel HeadRelease) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, rel)
	if len(r.calls) <= r.failFirst {
		return r.failErr
	}
	return nil
}

func (r *chActivityRecorder) snapshot() []HeadRelease {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]HeadRelease(nil), r.calls...)
}

// chUpdate collects the outcome of one update callback.
type chUpdate struct {
	mu     sync.Mutex
	kind   int // 0 Claim, 1 AdmitStartResult
	claim  Claim
	admit  AdmitStartResult
	err    error
	reject error
	done   bool
}

func (u *chUpdate) Accept() {}

func (u *chUpdate) Reject(err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.reject = err
	u.done = true
}

func (u *chUpdate) Complete(success any, err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.done = true
	if err != nil {
		u.err = err
		return
	}
	switch u.kind {
	case 1:
		switch v := success.(type) {
		case AdmitStartResult:
			u.admit = v
		case *AdmitStartResult:
			u.admit = *v
		case converter.EncodedValue:
			if decodeErr := v.Get(&u.admit); decodeErr != nil {
				u.err = decodeErr
			}
		default:
			u.err = fmt.Errorf("admit update returned %T, want AdmitStartResult", success)
		}
	default:
		switch v := success.(type) {
		case Claim:
			u.claim = v
		case *Claim:
			u.claim = *v
		case converter.EncodedValue:
			if decodeErr := v.Get(&u.claim); decodeErr != nil {
				u.err = decodeErr
			}
		default:
			u.err = fmt.Errorf("claim update returned %T, want Claim", success)
		}
	}
}

func (u *chUpdate) failure() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	return errors.Join(u.err, u.reject)
}

func (u *chUpdate) claimResult() Claim {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.claim
}

func (u *chUpdate) admitResult() AdmitStartResult {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.admit
}

type chEnv struct {
	env      *testsuite.TestWorkflowEnvironment
	activity *chActivityRecorder
	start    time.Time
}

func newChEnv(t *testing.T) *chEnv {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env.SetTestTimeout(30 * time.Second)
	env.RegisterWorkflowWithOptions(ClaimHeadWorkflow, workflow.RegisterOptions{Name: ClaimHeadWorkflowType})
	rec := &chActivityRecorder{}
	env.RegisterActivityWithOptions(rec.release, activity.RegisterOptions{Name: ClaimHeadReleaseActivity})
	return &chEnv{env: env, activity: rec}
}

func (e *chEnv) schedule(delay time.Duration, fn func()) {
	e.env.RegisterDelayedCallback(fn, delay)
}

func (e *chEnv) update(delay time.Duration, name string, kind int, arg any) *chUpdate {
	u := &chUpdate{kind: kind}
	e.schedule(delay, func() {
		e.env.UpdateWorkflow(name, "", u, arg)
	})
	return u
}

func (e *chEnv) claim(delay time.Duration, candidate Claim) *chUpdate {
	return e.update(delay, ClaimUpdateName, 0, ClaimRequest{Candidate: candidate})
}

func (e *chEnv) attach(delay time.Duration, token, execution string) *chUpdate {
	return e.update(delay, ClaimAttachUpdateName, 0, ClaimAttachRequest{Token: token, Execution: execution})
}

func (e *chEnv) admit(delay time.Duration, runID, token string) *chUpdate {
	return e.update(delay, ClaimAdmitStartUpdateName, 1, ClaimAdmitStartRequest{RunID: runID, AttemptToken: token})
}

func (e *chEnv) confirm(delay time.Duration, runID string) *chUpdate {
	return e.update(delay, ClaimConfirmStartedUpdateName, 0, ClaimConfirmStartedRequest{RunID: runID})
}

func (e *chEnv) refuse(delay time.Duration, runID, token string) *chUpdate {
	return e.update(delay, ClaimRefuseStartUpdateName, 0, ClaimRefuseStartRequest{RunID: runID, AttemptToken: token})
}

func (e *chEnv) rebind(delay time.Duration, next Claim, supersedes string) *chUpdate {
	return e.update(delay, ClaimRebindUpdateName, 0, ClaimRequest{Candidate: next, Supersedes: supersedes})
}

func (e *chEnv) query(delay time.Duration, name string, into any, errOut *error) {
	e.schedule(delay, func() {
		value, err := e.env.QueryWorkflow(name)
		if err != nil {
			if errOut != nil {
				*errOut = err
			}
			return
		}
		if err := value.Get(into); err != nil && errOut != nil {
			*errOut = err
		}
	})
}

func (e *chEnv) run(input ClaimWorkflowInput) error {
	e.start = e.env.Now()
	e.env.ExecuteWorkflow(ClaimHeadWorkflowType, input)
	if !e.env.IsWorkflowCompleted() {
		return errors.New("claim workflow did not complete")
	}
	return e.env.GetWorkflowError()
}

func chClaim(runID string) Claim {
	return Claim{RunID: runID, Snapshot: []byte("snapshot of " + runID), Fingerprint: "fp-" + runID}
}

func chMustOK(t *testing.T, u *chUpdate, what string) {
	t.Helper()
	if err := u.failure(); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func chMustFail(t *testing.T, u *chUpdate, what string) {
	t.Helper()
	if u.failure() == nil {
		t.Fatalf("%s: update was accepted, want a rejection", what)
	}
}

func TestClaimAttachDeadline_IsSubmitWorkBound(t *testing.T) {
	if ClaimAttachDeadline != 30*time.Second {
		t.Fatalf("ClaimAttachDeadline = %v, want API submitWorkBound (30s)", ClaimAttachDeadline)
	}
}

func TestClaimHeadWorkflowID_IsPerTokenUniqueAndOpaque(t *testing.T) {
	a := ClaimHeadWorkflowID(chTestDigest, artifacts.ClaimSlotShared, "tok-a")
	b := ClaimHeadWorkflowID(chTestDigest, artifacts.ClaimSlotShared, "tok-b")
	if a == "" || b == "" || a == b {
		t.Fatalf("ids = %q, %q; want two nonempty distinct ids", a, b)
	}
	if !strings.HasPrefix(a, ClaimWorkflowIDPrefix) || len(a) != len(ClaimWorkflowIDPrefix)+32 {
		t.Fatalf("id %q is not %s + 32 hex", a, ClaimWorkflowIDPrefix)
	}
	if strings.Contains(a, "tok-a") || strings.Contains(a, chTestDigest) {
		t.Fatalf("id %q leaks its inputs", a)
	}
	// The id is exactly prefix + first 32 hex of the documented digest.
	sum := sha256.Sum256([]byte(chTestDigest + "\x1f" + artifacts.ClaimSlotShared + "\x1f" + "tok-a"))
	if want := ClaimWorkflowIDPrefix + hex.EncodeToString(sum[:])[:32]; a != want {
		t.Errorf("ClaimHeadWorkflowID = %q, want %q", a, want)
	}
	// Slot participates in the digest.
	owner := artifacts.ClaimSlotOwner(strings.Repeat("cd", 32))
	if c := ClaimHeadWorkflowID(chTestDigest, owner, "tok-a"); c == "" || c == a {
		t.Fatalf("owner slot id = %q, want distinct from shared %q", c, a)
	}
	for _, tc := range []struct{ digest, slot, token string }{
		{"", artifacts.ClaimSlotShared, "tok"},
		{chTestDigest, "", "tok"},
		{chTestDigest, artifacts.ClaimSlotShared, ""},
		{strings.ToUpper(chTestDigest), artifacts.ClaimSlotShared, "tok"},
		{strings.Repeat("a", 63), artifacts.ClaimSlotShared, "tok"},
	} {
		if got := ClaimHeadWorkflowID(tc.digest, tc.slot, tc.token); got != "" {
			t.Errorf("ClaimHeadWorkflowID(%+v) = %q, want empty on invalid input", tc, got)
		}
	}
}

func TestClaimHeadWorkflow_AttachAnchorsTTLAndReleases(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := time.Second, 2*time.Second
	claim := e.claim(time.Millisecond, chClaim(chTestRun))
	attach := e.attach(5*time.Second, chTestToken, chTestRunID)
	var binding Claim
	var bindingErr error
	e.query(100*time.Millisecond, ClaimQueryName, &binding, &bindingErr)
	var life ClaimLife
	var lifeErr error
	e.query(5500*time.Millisecond, ClaimLifeQueryName, &life, &lifeErr)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	chMustOK(t, claim, "claim")
	chMustOK(t, attach, "attach")
	if bindingErr != nil || binding.RunID != chTestRun || binding.Fingerprint != "fp-"+chTestRun {
		t.Fatalf("binding = %+v, err=%v; want %s", binding, bindingErr, chTestRun)
	}
	if lifeErr != nil {
		t.Fatalf("claim_life query: %v", lifeErr)
	}
	if !life.Attached || life.AttachedAt == nil || !life.AttachedAt.Equal(e.start.Add(5*time.Second)) {
		t.Errorf("life attached=%v attachedAt=%v; want attached at start+5s (%v)", life.Attached, life.AttachedAt, e.start.Add(5*time.Second))
	}
	if life.TTL != ttl || life.ClaimGrace != grace || life.Sealing || life.Started || life.PendingCount != 0 || len(life.PendingStarts) != 0 {
		t.Errorf("life = %+v; want attached, ttl %v grace %v, not sealing", life, ttl, grace)
	}
	if got := e.env.Now().Sub(e.start); got != 5*time.Second+ttl {
		t.Errorf("workflow took %v, want attach 5s + ttl %v; the TTL timer must start only at Attach", got, ttl)
	}
	calls := e.activity.snapshot()
	if len(calls) != 1 {
		t.Fatalf("release activity calls = %d, want 1", len(calls))
	}
	if want := (HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}); calls[0] != want {
		t.Errorf("release input = %+v, want %+v", calls[0], want)
	}
}

func TestClaimHeadWorkflow_UnattachedDeadlineFailsWithoutRelease(t *testing.T) {
	e := newChEnv(t)
	var life ClaimLife
	var lifeErr error
	e.query(10*time.Second, ClaimLifeQueryName, &life, &lifeErr)
	// A mismatched Attach before the deadline is refused and does not attach.
	bad := e.attach(time.Second, "wrong-token", chTestRunID)

	err := e.run(chHeadInput(time.Hour, time.Minute))
	if err == nil {
		t.Fatal("an unattached claim completed successfully; want a deliberate deadline error")
	}
	var canceled *temporal.CanceledError
	if errors.As(err, &canceled) {
		t.Fatalf("unattached claim ended canceled (%v); want a deliberate failure", err)
	}
	if !strings.Contains(err.Error(), "not attached") {
		t.Errorf("unattached deadline error = %q, want it to name attachment", err)
	}
	if got := e.env.Now().Sub(e.start); got != ClaimAttachDeadline {
		t.Errorf("unattached claim exited after %v, want exactly the attachment deadline %v", got, ClaimAttachDeadline)
	}
	if len(e.activity.snapshot()) != 0 {
		t.Errorf("an unattached claim ran release activity %d times, want none", len(e.activity.snapshot()))
	}
	chMustFail(t, bad, "mismatched attach")
	if lifeErr != nil {
		t.Fatalf("claim_life query: %v", lifeErr)
	}
	if life.Attached || life.AttachedAt != nil || life.Sealing || life.PendingCount != 0 {
		t.Errorf("unattached life = %+v; want attached=false, attachedAt=nil, not sealing", life)
	}
}

func TestClaimHeadWorkflow_AttachMismatchAndIdempotence(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 10*time.Second, 5*time.Second
	claim := e.claim(time.Millisecond, chClaim(chTestRun))
	wrongToken := e.attach(100*time.Millisecond, "other-token", chTestRunID)
	wrongExec := e.attach(200*time.Millisecond, chTestToken, "other-run")
	admitBefore := e.admit(300*time.Millisecond, chTestRun, "pre-attach")
	rebindBefore := e.rebind(400*time.Millisecond, chClaim(chSecondRun), chTestRun)
	attach := e.attach(600*time.Millisecond, chTestToken, chTestRunID)
	repeat := e.attach(2*time.Second, chTestToken, chTestRunID)
	wrongAfter := e.attach(2500*time.Millisecond, chTestToken, "other-run")
	var life ClaimLife
	var lifeErr error
	e.query(3*time.Second, ClaimLifeQueryName, &life, &lifeErr)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	chMustOK(t, claim, "claim")
	chMustFail(t, wrongToken, "attach with wrong token")
	chMustFail(t, wrongExec, "attach with wrong execution")
	if got := admitBefore.admitResult(); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonUnattached {
		t.Errorf("admit before attach = %+v, want refused unattached", got)
	}
	chMustFail(t, rebindBefore, "rebind before attach")
	chMustOK(t, attach, "attach")
	chMustOK(t, repeat, "repeated attach")
	chMustFail(t, wrongAfter, "mismatched attach after attach")
	if lifeErr != nil {
		t.Fatalf("claim_life query: %v", lifeErr)
	}
	if !life.Attached || life.AttachedAt == nil || !life.AttachedAt.Equal(e.start.Add(600*time.Millisecond)) {
		t.Errorf("life attached=%v attachedAt=%v; want attached at start+600ms", life.Attached, life.AttachedAt)
	}
	if got := e.env.Now().Sub(e.start); got != 600*time.Millisecond+ttl {
		t.Errorf("claim completed at %v, want attach at 600ms + ttl %v", got, ttl)
	}
}

func TestClaimHeadWorkflow_AdmitConfirmRefuseLifecycle(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 10*time.Second, 5*time.Second
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	admitA := e.admit(2*time.Second, chTestRun, "a")
	admitARepeat := e.admit(2050*time.Millisecond, chTestRun, "a")
	admitB := e.admit(2100*time.Millisecond, chTestRun, "b")
	admitWrongRun := e.admit(2150*time.Millisecond, "other-run", "c")
	admitEmpty := e.admit(2200*time.Millisecond, chTestRun, "")
	admitEmptyRun := e.admit(2250*time.Millisecond, "", "c")
	var lifeAB ClaimLife
	var lifeABErr error
	e.query(2300*time.Millisecond, ClaimLifeQueryName, &lifeAB, &lifeABErr)
	refuseA := e.refuse(3*time.Second, chTestRun, "a")
	refuseAAgain := e.refuse(3050*time.Millisecond, chTestRun, "a")
	refuseOther := e.refuse(3100*time.Millisecond, chTestRun, "nope")
	var lifeB ClaimLife
	var lifeBErr error
	e.query(3150*time.Millisecond, ClaimLifeQueryName, &lifeB, &lifeBErr)
	confirmWrong := e.confirm(3200*time.Millisecond, "other-run")
	confirm := e.confirm(3300*time.Millisecond, chTestRun)
	confirmAgain := e.confirm(3350*time.Millisecond, chTestRun)
	var lifeStarted ClaimLife
	var lifeStartedErr error
	e.query(3400*time.Millisecond, ClaimLifeQueryName, &lifeStarted, &lifeStartedErr)
	admitAfterStarted := e.admit(3450*time.Millisecond, chTestRun, "c")
	refuseAfterStarted := e.refuse(3500*time.Millisecond, chTestRun, "c")
	var lifeFinal ClaimLife
	var lifeFinalErr error
	e.query(3550*time.Millisecond, ClaimLifeQueryName, &lifeFinal, &lifeFinalErr)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	for name, u := range map[string]*chUpdate{
		"admit a": admitA, "admit a repeat": admitARepeat, "admit b": admitB,
	} {
		if got := u.admitResult(); got.Outcome != AdmitStartOutcomeAdmitted {
			t.Errorf("%s = %+v, want admitted", name, got)
		}
		chMustOK(t, u, name)
	}
	if got := admitWrongRun.admitResult(); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonBindingMismatch {
		t.Errorf("admit wrong run = %+v, want refused binding_mismatch", got)
	}
	if got := admitEmpty.admitResult(); got != (AdmitStartResult{Outcome: AdmitStartOutcomeRefused, Reason: AdmitStartReasonInvalid}) {
		t.Errorf("admit empty token = %+v, want refused invalid", got)
	}
	if got := admitEmptyRun.admitResult(); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonInvalid {
		t.Errorf("admit empty run = %+v, want refused invalid", got)
	}
	if lifeABErr != nil {
		t.Fatalf("claim_life pending query: %v", lifeABErr)
	}
	if got, want := lifeAB.PendingStarts, []string{"a", "b"}; len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("pending starts = %v, want sorted [a b]", got)
	}
	if lifeAB.PendingCount != 2 || lifeAB.Started || lifeAB.Sealing {
		t.Errorf("life after admits = %+v; want pending count 2", lifeAB)
	}
	for name, u := range map[string]*chUpdate{
		"refuse a": refuseA, "refuse a repeat": refuseAAgain, "refuse absent": refuseOther,
	} {
		chMustOK(t, u, name)
	}
	if lifeBErr != nil {
		t.Fatalf("claim_life after refusals: %v", lifeBErr)
	}
	if len(lifeB.PendingStarts) != 1 || lifeB.PendingStarts[0] != "b" || lifeB.PendingCount != 1 {
		t.Errorf("pending after refusing a = %v (count %d), want only [b]", lifeB.PendingStarts, lifeB.PendingCount)
	}
	chMustFail(t, confirmWrong, "confirm wrong run")
	chMustOK(t, confirm, "confirm")
	chMustOK(t, confirmAgain, "confirm again")
	if lifeStartedErr != nil {
		t.Fatalf("claim_life after confirm: %v", lifeStartedErr)
	}
	if !lifeStarted.Started || lifeStarted.PendingCount != 0 || len(lifeStarted.PendingStarts) != 0 {
		t.Errorf("life after confirm = %+v; want started with no pending", lifeStarted)
	}
	if got := admitAfterStarted.admitResult(); got.Outcome != AdmitStartOutcomeStarted {
		t.Errorf("admit after started = %+v, want started", got)
	}
	chMustOK(t, admitAfterStarted, "admit after started")
	chMustOK(t, refuseAfterStarted, "refuse after started")
	if lifeFinalErr != nil {
		t.Fatalf("claim_life final: %v", lifeFinalErr)
	}
	if !lifeFinal.Started || lifeFinal.PendingCount != 0 {
		t.Errorf("final life = %+v; want started with no pending", lifeFinal)
	}
}

func TestClaimHeadWorkflow_PendingLimitIs32(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 10*time.Second, 5*time.Second
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	const limit = artifacts.ClaimHeadMaxPendingStarts
	admits := make([]*chUpdate, 0, limit+1)
	for i := 0; i < limit+1; i++ {
		token := fmt.Sprintf("t%02d", i)
		admits = append(admits, e.admit(2*time.Second+time.Duration(i)*2*time.Millisecond, chTestRun, token))
	}
	var life ClaimLife
	var lifeErr error
	e.query(2500*time.Millisecond, ClaimLifeQueryName, &life, &lifeErr)
	confirm := e.confirm(3*time.Second, chTestRun)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	for i := 0; i < limit; i++ {
		if got := admits[i].admitResult(); got.Outcome != AdmitStartOutcomeAdmitted {
			t.Errorf("admit %d = %+v, want admitted", i, got)
		}
		chMustOK(t, admits[i], fmt.Sprintf("admit %d", i))
	}
	if got := admits[limit].admitResult(); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonLimit {
		t.Errorf("admit %d = %+v, want refused limit", limit, got)
	}
	if lifeErr != nil {
		t.Fatalf("claim_life query: %v", lifeErr)
	}
	if life.PendingCount != limit || len(life.PendingStarts) != limit {
		t.Errorf("pending count = %d / %d, want %d", life.PendingCount, len(life.PendingStarts), limit)
	}
	chMustOK(t, confirm, "confirm after limit")
}

func TestClaimHeadWorkflow_SealingAtTTLRejectsUpdatesAndConfirmStaysIdempotent(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 5*time.Second, 3*time.Second
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	e.admit(2*time.Second, chTestRun, "a")
	var lifeAfterTTL ClaimLife
	var lifeAfterTTLErr error
	e.query(6200*time.Millisecond, ClaimLifeQueryName, &lifeAfterTTL, &lifeAfterTTLErr)
	admitAfterTTL := e.admit(6400*time.Millisecond, chTestRun, "b")
	rebindAfterTTL := e.rebind(6500*time.Millisecond, chClaim(chSecondRun), chTestRun)
	confirmSealing := e.confirm(6600*time.Millisecond, chTestRun)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	if lifeAfterTTLErr != nil {
		t.Fatalf("claim_life after TTL: %v", lifeAfterTTLErr)
	}
	if !lifeAfterTTL.Sealing {
		t.Errorf("life at/after TTL with pending starts = %+v; want Sealing=true", lifeAfterTTL)
	}
	if got := admitAfterTTL.admitResult(); got.Outcome != AdmitStartOutcomeRefused || (got.Reason != AdmitStartReasonSealed && got.Reason != AdmitStartReasonTTL) {
		t.Errorf("admit after TTL = %+v, want refused sealed/ttl", got)
	}
	chMustFail(t, rebindAfterTTL, "rebind at/after TTL")
	chMustOK(t, confirmSealing, "confirm while sealing")
	if got := e.env.Now().Sub(e.start); got >= 8*time.Second {
		t.Errorf("claim completed at %v, want normal release after confirm before internal deadline 8s", got)
	}
	if got := len(e.activity.snapshot()); got != 1 {
		t.Errorf("release activity calls = %d, want 1", got)
	}
}

func TestClaimHeadWorkflow_InternalDeadlineWithPendingFailsWithoutRelease(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 5*time.Second, 2*time.Second
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	e.admit(2*time.Second, chTestRun, "a")
	var life ClaimLife
	var lifeErr error
	e.query(6500*time.Millisecond, ClaimLifeQueryName, &life, &lifeErr)

	err := e.run(chHeadInput(ttl, grace))
	if err == nil {
		t.Fatal("claim with unresolved pending starts completed normally at its internal deadline")
	}
	var canceled *temporal.CanceledError
	if errors.As(err, &canceled) {
		t.Fatalf("internal deadline ended canceled: %v", err)
	}
	if !strings.Contains(err.Error(), "unresolved start") && !strings.Contains(err.Error(), "internal deadline") {
		t.Errorf("internal deadline error = %q, want it to name unresolved starts", err)
	}
	if got, want := e.env.Now().Sub(e.start), time.Second+ttl+grace; got != want {
		t.Errorf("claim ended at %v, want attach 1s + ttl %v + grace %v = %v", got, ttl, grace, want)
	}
	if len(e.activity.snapshot()) != 0 {
		t.Errorf("release ran %d times at the internal deadline, want none", len(e.activity.snapshot()))
	}
	if lifeErr != nil || !life.Sealing || life.PendingCount != 1 {
		t.Errorf("life at TTL+ = %+v, err=%v; want sealing with one pending", life, lifeErr)
	}
}

func TestClaimHeadWorkflow_PreSealPendingPreventsReleaseAndResolutionReleases(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 5*time.Second, 5*time.Second
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	e.admit(5900*time.Millisecond, chTestRun, "a")
	refuse := e.refuse(7*time.Second, chTestRun, "a")
	var life ClaimLife
	var lifeErr error
	e.query(6500*time.Millisecond, ClaimLifeQueryName, &life, &lifeErr)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	chMustOK(t, refuse, "refuse after TTL")
	if lifeErr != nil || !life.Sealing || life.PendingCount != 1 {
		t.Errorf("life at TTL+ = %+v, err=%v; want sealing with one pending", life, lifeErr)
	}
	if got := e.env.Now().Sub(e.start); got != 7*time.Second {
		t.Errorf("claim completed at %v, want at the refuse (7s), not at TTL 6s", got)
	}
	if len(e.activity.snapshot()) != 1 {
		t.Errorf("release activity calls = %d, want exactly one after pending resolved", len(e.activity.snapshot()))
	}
}

func TestClaimHeadWorkflow_Rebind(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 10*time.Second, 5*time.Second
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	e.admit(2*time.Second, chTestRun, "a")
	wrong := e.rebind(2500*time.Millisecond, chClaim(chSecondRun), "another-run")
	empty := e.rebind(2600*time.Millisecond, Claim{}, chTestRun)
	rebind := e.rebind(3*time.Second, chClaim(chSecondRun), chTestRun)
	rebindAgain := e.rebind(3100*time.Millisecond, chClaim(chSecondRun), chTestRun)
	var binding Claim
	var bindingErr error
	e.query(3200*time.Millisecond, ClaimQueryName, &binding, &bindingErr)
	var life ClaimLife
	var lifeErr error
	e.query(3300*time.Millisecond, ClaimLifeQueryName, &life, &lifeErr)
	oldAdmit := e.admit(3400*time.Millisecond, chTestRun, "b")
	newAdmit := e.admit(3500*time.Millisecond, chSecondRun, "b")
	confirm := e.confirm(3600*time.Millisecond, chSecondRun)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	chMustFail(t, wrong, "rebind wrong supersedes")
	chMustFail(t, empty, "rebind empty candidate")
	chMustOK(t, rebind, "rebind")
	if got := rebind.claimResult(); got.RunID != chSecondRun {
		t.Errorf("rebind result = %+v, want run %s", got, chSecondRun)
	}
	// The second rebind names chTestRun as superseded, but the binding moved.
	chMustFail(t, rebindAgain, "rebind after move")
	if bindingErr != nil || binding.RunID != chSecondRun {
		t.Fatalf("binding after rebind = %+v, err=%v; want %s", binding, bindingErr, chSecondRun)
	}
	if lifeErr != nil || life.Started || life.PendingCount != 0 {
		t.Errorf("life after rebind = %+v, err=%v; want not started with no pending", life, lifeErr)
	}
	if got := oldAdmit.admitResult(); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonBindingMismatch {
		t.Errorf("admit old run after rebind = %+v, want refused binding_mismatch", got)
	}
	if got := newAdmit.admitResult(); got.Outcome != AdmitStartOutcomeAdmitted {
		t.Errorf("admit new run after rebind = %+v, want admitted", got)
	}
	chMustOK(t, confirm, "confirm new run")
}

func TestClaimHeadWorkflow_LeaseOnlyMode(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 5*time.Second, 2*time.Second
	first := e.claim(time.Millisecond, chClaim(chTestRun))
	second := e.claim(100*time.Millisecond, chClaim(chSecondRun))
	var binding Claim
	var bindingErr error
	e.query(200*time.Millisecond, ClaimQueryName, &binding, &bindingErr)
	var life ClaimLife
	var lifeErr error
	e.query(time.Second, ClaimLifeQueryName, &life, &lifeErr)
	reissue := e.update(2*time.Second, ClaimUpdateName, 0, ClaimRequest{Candidate: chClaim(chThirdRun), Supersedes: chTestRun})
	var bindingAfter Claim
	var bindingAfterErr error
	e.query(2500*time.Millisecond, ClaimQueryName, &bindingAfter, &bindingAfterErr)

	in := chLeaseInput(ttl, grace)
	// A lease ignores a HeadRelease and attaches nothing; set one to prove no
	// release activity runs.
	in.HeadRelease = &HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}
	err := e.run(in)
	if err != nil {
		t.Fatalf("lease workflow: %v", err)
	}
	chMustOK(t, first, "first claim")
	chMustOK(t, second, "second claim")
	if got := second.claimResult(); got.RunID != chTestRun {
		t.Errorf("second claim got %q, want first winner %q", got.RunID, chTestRun)
	}
	if got := first.claimResult(); got.RunID != chTestRun {
		t.Errorf("first claim got %q, want %q", got.RunID, chTestRun)
	}
	if bindingErr != nil || binding.RunID != chTestRun {
		t.Fatalf("lease binding = %+v, err=%v; want %s", binding, bindingErr, chTestRun)
	}
	if lifeErr != nil {
		t.Fatalf("lease claim_life: %v", lifeErr)
	}
	if !life.Attached || life.AttachedAt == nil || !life.AttachedAt.Equal(e.start) {
		t.Errorf("lease life attached=%v attachedAt=%v; want attached at workflow start %v", life.Attached, life.AttachedAt, e.start)
	}
	if life.TTL != ttl || life.ClaimGrace != grace || life.Sealing || life.Started || life.PendingCount != 0 {
		t.Errorf("lease life = %+v; want ttl %v grace %v, not sealing", life, ttl, grace)
	}
	if got := e.env.Now().Sub(e.start); got != ttl {
		t.Errorf("lease took %v, want its own start TTL %v", got, ttl)
	}
	if len(e.activity.snapshot()) != 0 {
		t.Errorf("lease ran release activity %d times, want none", len(e.activity.snapshot()))
	}
	chMustOK(t, reissue, "lease reissue")
	if bindingAfterErr != nil || bindingAfter.RunID != chThirdRun {
		t.Fatalf("lease binding after reissue = %+v, err=%v; want %s", bindingAfter, bindingAfterErr, chThirdRun)
	}
}

func TestClaimHeadWorkflow_LegacyInputRunsOldPath(t *testing.T) {
	e := newChEnv(t)
	claim := e.claim(time.Millisecond, chClaim(chTestRun))
	var binding Claim
	var bindingErr error
	e.query(500*time.Millisecond, ClaimQueryName, &binding, &bindingErr)

	err := e.run(ClaimWorkflowInput{Key: "legacy-key", TTL: 2 * time.Second})
	if err != nil {
		t.Fatalf("legacy input under ClaimHeadWorkflow: %v", err)
	}
	chMustOK(t, claim, "legacy claim")
	if bindingErr != nil || binding.RunID != chTestRun {
		t.Fatalf("legacy binding = %+v, err=%v; want %s", binding, bindingErr, chTestRun)
	}
	if got := e.env.Now().Sub(e.start); got != 2*time.Second {
		t.Errorf("legacy input took %v, want the TTL 2s", got)
	}
	if len(e.activity.snapshot()) != 0 {
		t.Errorf("legacy input ran release %d times, want none", len(e.activity.snapshot()))
	}
}

func TestClaimHeadWorkflow_UnknownProtocolFails(t *testing.T) {
	e := newChEnv(t)
	in := chHeadInput(time.Hour, time.Minute)
	in.Protocol = "claim-head-99"
	err := e.run(in)
	if err == nil || !strings.Contains(err.Error(), "unsupported protocol") {
		t.Fatalf("unknown protocol error = %v, want unsupported protocol", err)
	}
}

func TestClaimHeadWorkflow_ReleaseActivityRetriesStoreFailure(t *testing.T) {
	e := newChEnv(t)
	e.activity.failFirst = 2
	e.activity.failErr = errors.New("store down")
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)

	err := e.run(chHeadInput(5*time.Second, time.Minute))
	if err != nil {
		t.Fatalf("claim workflow with retrying release: %v", err)
	}
	if got := len(e.activity.snapshot()); got != 3 {
		t.Errorf("release attempts = %d, want 3 (two failures then success)", got)
	}
}

func TestClaimHeadWorkflow_NonRetryableReleaseErrorFails(t *testing.T) {
	e := newChEnv(t)
	e.activity.failFirst = 10
	e.activity.failErr = temporal.NewNonRetryableApplicationError("corrupt head", "IDEMPOTENCY_HEAD_UNREADABLE", nil)
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)

	err := e.run(chHeadInput(5*time.Second, time.Minute))
	if err == nil {
		t.Fatal("non-retryable release error did not fail the claim workflow")
	}
	if got := len(e.activity.snapshot()); got != 1 {
		t.Errorf("release attempts = %d, want 1 (non-retryable error must not retry)", got)
	}
}

// --- claim head release activity unit tests ---------------------------------

func chHeadKey(t *testing.T) string {
	t.Helper()
	key, err := artifacts.ClaimHeadKeyFromDigest(chTestDigest)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func chValidHead(slots ...artifacts.ClaimSlot) *artifacts.ClaimHead {
	return &artifacts.ClaimHead{
		FormatVersion: artifacts.ClaimHeadFormatVersion,
		State:         artifacts.ClaimHeadStateActive,
		Slots:         slots,
	}
}

func chSlot(slot, token, workflowID, execution, runID string) artifacts.ClaimSlot {
	return artifacts.ClaimSlot{
		Slot:            slot,
		Token:           token,
		ClaimWorkflowID: workflowID,
		ClaimExecution:  execution,
		RunID:           runID,
		BindingState:    artifacts.ClaimBindingSynced,
		SlotState:       artifacts.ClaimSlotStateActive,
	}
}

func chPutHead(t *testing.T, store *artifacts.ClaimHeadStore, head *artifacts.ClaimHead) string {
	t.Helper()
	etag, err := store.PutHead(context.Background(), chHeadKey(t), head, artifacts.PutConditions{IfAbsent: true})
	if err != nil {
		t.Fatalf("PutHead: %v", err)
	}
	return etag
}

func TestClaimHeadRelease_RemovesOnlyMatchingOwnSlot(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	ownerSlot := artifacts.ClaimSlotOwner(strings.Repeat("cd", 32))
	head := chValidHead(
		chSlot(chTestSlot, chTestToken, "wf-claim", chTestRunID, chTestRun),
		chSlot(ownerSlot, "other-token", "wf-claim-2", "other-exec", chSecondRun),
	)
	chPutHead(t, store, head)

	rel := HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}
	if err := releaseClaimHead(ctx, store, rel, chTestRunID); err != nil {
		t.Fatalf("release matching slot: %v", err)
	}
	got, _, err := store.GetHead(ctx, chHeadKey(t))
	if err != nil {
		t.Fatalf("GetHead after release: %v", err)
	}
	if got.Slot(chTestSlot) != nil {
		t.Errorf("matched slot still present after release")
	}
	if got.Slot(ownerSlot) == nil {
		t.Errorf("release removed another slot; owner slot should remain")
	}
	// The head object remains (permanent), and a second release is a no-op.
	raw, ok := cas.Raw(chHeadKey(t))
	if !ok || len(raw) == 0 {
		t.Fatal("release deleted the head object; it must remain permanent")
	}
	if err := releaseClaimHead(ctx, store, rel, chTestRunID); err != nil {
		t.Fatalf("second release: %v", err)
	}
}

func TestClaimHeadRelease_NoOps(t *testing.T) {
	ctx := context.Background()
	base := chSlot(chTestSlot, chTestToken, "wf-claim", chTestRunID, chTestRun)
	ownerSlot := artifacts.ClaimSlotOwner(strings.Repeat("cd", 32))

	cases := []struct {
		name   string
		head   *artifacts.ClaimHead
		rel    HeadRelease
		runID  string
		absent bool
	}{
		{
			name:   "absent head",
			absent: true,
			rel:    HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken},
			runID:  chTestRunID,
		},
		{
			name:  "wrong token",
			head:  chValidHead(base),
			rel:   HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: "other"},
			runID: chTestRunID,
		},
		{
			name:  "reset execution new run id",
			head:  chValidHead(base),
			rel:   HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken},
			runID: "new-reset-run-id",
		},
		{
			name:  "absent slot",
			head:  chValidHead(chSlot(ownerSlot, chTestToken, "wf-claim", chTestRunID, chTestRun)),
			rel:   HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken},
			runID: chTestRunID,
		},
		{
			name: "poisoned slot",
			head: chValidHead(func() artifacts.ClaimSlot {
				s := base
				s.SlotState = artifacts.ClaimSlotStatePoisoned
				s.PoisonReason = "terminated"
				at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
				s.PoisonedAt = &at
				return s
			}()),
			rel:   HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken},
			runID: chTestRunID,
		},
		{
			name: "retired head",
			head: &artifacts.ClaimHead{
				FormatVersion: artifacts.ClaimHeadFormatVersion,
				State:         artifacts.ClaimHeadStateRetired,
				RetiredReason: "poisoned",
				Slots:         []artifacts.ClaimSlot{base},
			},
			rel:   HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken},
			runID: chTestRunID,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cas := artifacts.NewMemoryCAS()
			store := artifacts.NewClaimHeadStoreOn(cas)
			if !tc.absent {
				chPutHead(t, store, tc.head)
			}
			before, _ := cas.Raw(chHeadKey(t))
			if err := releaseClaimHead(ctx, store, tc.rel, tc.runID); err != nil {
				t.Fatalf("release no-op returned error: %v", err)
			}
			after, _ := cas.Raw(chHeadKey(t))
			if string(before) != string(after) {
				t.Errorf("no-op release changed the head bytes")
			}
			if !tc.absent && after != nil {
				got, _, err := store.GetHead(ctx, chHeadKey(t))
				if err != nil || got.Slot(tc.head.Slots[0].Slot) == nil {
					t.Errorf("no-op release lost the slot: %+v, %v", got, err)
				}
			}
		})
	}
}

func TestClaimHeadRelease_CorruptHeadNonRetryableAndUnchanged(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	raw := []byte(`{"format_version":1,"state":"bogus","slots":[]}`)
	cas.PutRaw(chHeadKey(t), raw)
	err := releaseClaimHead(ctx, store, HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}, chTestRunID)
	if err == nil {
		t.Fatal("release of corrupt head succeeded")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || !appErr.NonRetryable() {
		t.Fatalf("corrupt head error = %v, want a non-retryable application error", err)
	}
	if now, _ := cas.Raw(chHeadKey(t)); string(now) != string(raw) {
		t.Fatalf("release overwrote a corrupt head: %q", now)
	}
}

func TestClaimHeadRelease_StoreErrorIsRetryable(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	chPutHead(t, store, chValidHead(chSlot(chTestSlot, chTestToken, "wf-claim", chTestRunID, chTestRun)))
	cas.SetFailure(errors.New("object store unavailable"))
	err := releaseClaimHead(ctx, store, HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}, chTestRunID)
	if err == nil {
		t.Fatal("release succeeded on a store outage")
	}
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) && appErr.NonRetryable() {
		t.Fatalf("store outage error = %v; want retryable, not non-retryable", err)
	}
	cas.SetFailure(nil)
	if err := releaseClaimHead(ctx, store, HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}, chTestRunID); err != nil {
		t.Fatalf("release after store recovery: %v", err)
	}
}

// chConflictStore returns scripted GetHead/PutHead answers to test CAS
// conflict retries and stale re-evaluation: a deterministic store conflict
// between GetHead and PutHead cannot be produced on demand by MemoryCAS or a
// real object store.
type chConflictStore struct {
	mu       sync.Mutex
	heads    []*artifacts.ClaimHead
	etags    []string
	getErrs  []error
	putErrs  []error
	gets     int
	puts     int
	putHeads []*artifacts.ClaimHead
	lastPut  *artifacts.ClaimHead
}

func (s *chConflictStore) GetHead(context.Context, string) (*artifacts.ClaimHead, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.gets
	s.gets++
	if i < len(s.getErrs) && s.getErrs[i] != nil {
		return nil, "", s.getErrs[i]
	}
	if i >= len(s.heads) {
		i = len(s.heads) - 1
	}
	return s.heads[i], s.etags[i], nil
}

func (s *chConflictStore) PutHead(_ context.Context, _ string, h *artifacts.ClaimHead, _ artifacts.PutConditions) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.puts
	s.puts++
	s.putHeads = append(s.putHeads, h)
	if i < len(s.putErrs) && s.putErrs[i] != nil {
		return "", s.putErrs[i]
	}
	s.lastPut = h
	return "new-etag", nil
}

func TestClaimHeadRelease_CASConflictRereadsAndRemoves(t *testing.T) {
	ctx := context.Background()
	head := chValidHead(chSlot(chTestSlot, chTestToken, "wf-claim", chTestRunID, chTestRun))
	store := &chConflictStore{
		heads:   []*artifacts.ClaimHead{head, head},
		etags:   []string{"e1", "e2"},
		putErrs: []error{fmt.Errorf("%w: head moved", artifacts.ErrPreconditionFailed), nil},
	}
	err := releaseClaimHead(ctx, store, HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}, chTestRunID)
	if err != nil {
		t.Fatalf("release with CAS conflict: %v", err)
	}
	if store.gets != 2 || store.puts != 2 {
		t.Fatalf("gets=%d puts=%d, want 2 and 2 after one CAS conflict", store.gets, store.puts)
	}
	if store.lastPut == nil || store.lastPut.Slot(chTestSlot) != nil {
		t.Fatalf("final put did not remove the slot: %+v", store.lastPut)
	}
}

func TestClaimHeadRelease_CASConflictWithNewSlotLeavesIt(t *testing.T) {
	ctx := context.Background()
	oldHead := chValidHead(chSlot(chTestSlot, chTestToken, "wf-old", chTestRunID, chTestRun))
	newHead := chValidHead(chSlot(chTestSlot, "new-token", "wf-new", "new-exec", chSecondRun))
	store := &chConflictStore{
		heads:   []*artifacts.ClaimHead{oldHead, newHead},
		etags:   []string{"e1", "e2"},
		putErrs: []error{fmt.Errorf("%w: head moved", artifacts.ErrPreconditionFailed), nil},
	}
	err := releaseClaimHead(ctx, store, HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken}, chTestRunID)
	if err != nil {
		t.Fatalf("stale release after conflict: %v", err)
	}
	if store.puts != 1 {
		t.Fatalf("stale release wrote again after re-read; puts = %d, want 1", store.puts)
	}
	if store.lastPut != nil {
		t.Fatalf("stale release succeeded a PUT after re-reading the new slot: %+v", store.lastPut)
	}
	if got := newHead.Slot(chTestSlot); got == nil || got.Token != "new-token" {
		t.Fatalf("stale release mutated the new slot: %+v", got)
	}
}

func chReleaseWorkflow(ctx workflow.Context, rel HeadRelease) error {
	ctx = workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{StartToCloseTimeout: 30 * time.Second})
	return workflow.ExecuteLocalActivity(ctx, ClaimHeadReleaseActivity, rel).Get(ctx, nil)
}

func TestClaimHeadActivities_ReleaseDerivesCurrentExecutionRunID(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	store := artifacts.NewClaimHeadStoreOn(cas)
	chPutHead(t, store, chValidHead(chSlot(chTestSlot, chTestToken, "wf-claim", chTestRunID, chTestRun)))

	var suite testsuite.WorkflowTestSuite
	env := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env.SetTestTimeout(30 * time.Second)
	env.RegisterWorkflowWithOptions(chReleaseWorkflow, workflow.RegisterOptions{Name: "chReleaseWorkflow"})
	RegisterClaimActivities(env, store)
	env.ExecuteWorkflow("chReleaseWorkflow", HeadRelease{RawDigest: chTestDigest, Slot: chTestSlot, Token: chTestToken})
	if !env.IsWorkflowCompleted() || env.GetWorkflowError() != nil {
		t.Fatalf("release workflow: completed=%v err=%v", env.IsWorkflowCompleted(), env.GetWorkflowError())
	}
	head, _, err := store.GetHead(ctx, chHeadKey(t))
	if err != nil {
		t.Fatalf("GetHead: %v", err)
	}
	if head.Slot(chTestSlot) != nil {
		t.Fatalf("activity with current execution RunID %s did not remove slot", chTestRunID)
	}

	// A stale slot stored with another execution RunID must not be removed:
	// the activity derives its current RunID (default-test-run-id), not a
	// value from start input.
	otherDigest := strings.Repeat("ef", 32)
	otherKey, err := artifacts.ClaimHeadKeyFromDigest(otherDigest)
	if err != nil {
		t.Fatal(err)
	}
	otherHead := chValidHead(chSlot(chTestSlot, chTestToken, "wf-claim", "stale-execution", chTestRun))
	if _, err := store.PutHead(ctx, otherKey, otherHead, artifacts.PutConditions{IfAbsent: true}); err != nil {
		t.Fatalf("PutHead other: %v", err)
	}
	env2 := generousDeadlock(suite.NewTestWorkflowEnvironment())
	env2.SetTestTimeout(30 * time.Second)
	env2.RegisterWorkflowWithOptions(chReleaseWorkflow, workflow.RegisterOptions{Name: "chReleaseWorkflow"})
	RegisterClaimActivities(env2, store)
	env2.ExecuteWorkflow("chReleaseWorkflow", HeadRelease{RawDigest: otherDigest, Slot: chTestSlot, Token: chTestToken})
	if env2.GetWorkflowError() != nil {
		t.Fatalf("stale release workflow: %v", env2.GetWorkflowError())
	}
	after, _, err := store.GetHead(ctx, otherKey)
	if err != nil {
		t.Fatalf("GetHead other: %v", err)
	}
	if after.Slot(chTestSlot) == nil {
		t.Fatal("a release under another execution RunID removed the stored slot")
	}
}

type chActivityNameRegistrar struct{ names []string }

func (r *chActivityNameRegistrar) RegisterActivityWithOptions(_ any, o activity.RegisterOptions) {
	r.names = append(r.names, o.Name)
}

func TestRegisterClaimActivities_RegistersReleaseName(t *testing.T) {
	r := &chActivityNameRegistrar{}
	RegisterClaimActivities(r, nil)
	if len(r.names) != 1 || r.names[0] != ClaimHeadReleaseActivity {
		t.Fatalf("registered names = %v, want [%s]", r.names, ClaimHeadReleaseActivity)
	}
}

type chWorkflowRegistrar struct {
	names map[string]workflow.VersioningBehavior
}

func (r *chWorkflowRegistrar) RegisterWorkflowWithOptions(_ any, o workflow.RegisterOptions) {
	if r.names == nil {
		r.names = map[string]workflow.VersioningBehavior{}
	}
	r.names[o.Name] = o.VersioningBehavior
}

func TestRegisterWorkflows_RegistersClaimHeadNotLegacy(t *testing.T) {
	r := &chWorkflowRegistrar{}
	RegisterWorkflows(r)
	if got, ok := r.names[ClaimHeadWorkflowType]; !ok || got != workflow.VersioningBehaviorAutoUpgrade {
		t.Fatalf("ClaimHeadWorkflow registration = %v, present=%v; want AutoUpgrade", got, ok)
	}
	if _, ok := r.names[LegacyClaimWorkflowType]; ok {
		t.Fatalf("RegisterWorkflows still registers legacy %q; this release must not register or poll it", LegacyClaimWorkflowType)
	}
}

func TestClaimWorkflowInput_JSONShape(t *testing.T) {
	// The SDK's converter writes this input with v1's omitempty and duration
	// representations, exactly as recorded histories hold it.
	encode := func(v any) []byte {
		t.Helper()
		payload, err := converter.GetDefaultDataConverter().ToPayload(v)
		if err != nil {
			t.Fatal(err)
		}
		return payload.GetData()
	}
	legacy := encode(ClaimWorkflowInput{Key: "k", TTL: time.Hour})
	var legacyMap map[string]any
	if err := json.Unmarshal(legacy, &legacyMap); err != nil {
		t.Fatal(err)
	}
	if len(legacyMap) != 2 || legacyMap["key"] != "k" || legacyMap["ttl"] == nil {
		t.Fatalf("legacy input JSON = %s; want only key and ttl so old bytes are unchanged", legacy)
	}
	in := chHeadInput(time.Hour, time.Minute)
	body := encode(in)
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"key", "ttl", "claim_grace", "token", "head_release", "protocol"} {
		if _, ok := m[key]; !ok {
			t.Errorf("new input JSON %s lacks %q", body, key)
		}
	}
	if _, ok := m["lease_only"]; ok {
		t.Errorf("zero lease_only was encoded: %s", body)
	}
	if _, ok := m["claim_execution"]; ok {
		t.Errorf("start input carries claim_execution; it must derive its execution at runtime: %s", body)
	}
	rel := m["head_release"].(map[string]any)
	for _, key := range []string{"raw_digest", "slot", "token"} {
		if _, ok := rel[key]; !ok {
			t.Errorf("head_release JSON lacks %q: %v", key, rel)
		}
	}
	if _, ok := rel["claim_execution"]; ok {
		t.Errorf("head_release carries claim_execution; the activity derives its RunID at runtime: %v", rel)
	}
}

func TestClaimHeadState_AdmitStartReasons(t *testing.T) {
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := &claimHeadState{ttl: time.Hour, grace: 5 * time.Minute, pending: map[string]struct{}{}}
	// Invalid inputs.
	if got := s.admitStart(base, ClaimAdmitStartRequest{}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonInvalid {
		t.Errorf("empty admit = %+v, want refused invalid", got)
	}
	if got := s.admitStart(base, ClaimAdmitStartRequest{RunID: "r1", AttemptToken: ""}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonInvalid {
		t.Errorf("empty token admit = %+v, want refused invalid", got)
	}
	if got := s.admitStart(base, ClaimAdmitStartRequest{RunID: "", AttemptToken: "a"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonInvalid {
		t.Errorf("empty run admit = %+v, want refused invalid", got)
	}
	// No binding / mismatch.
	if got := s.admitStart(base, ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "a"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonBindingMismatch {
		t.Errorf("unbound admit = %+v, want refused binding_mismatch", got)
	}
	s.binding = Claim{RunID: "r1"}
	if got := s.admitStart(base, ClaimAdmitStartRequest{RunID: "r2", AttemptToken: "a"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonBindingMismatch {
		t.Errorf("wrong-run admit = %+v, want refused binding_mismatch", got)
	}
	// Unattached.
	if got := s.admitStart(base, ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "a"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonUnattached {
		t.Errorf("unattached admit = %+v, want refused unattached", got)
	}
	// Attach deadline.
	if err := s.attach(base, "exec-1", "tok-1", base, ClaimAttachRequest{Token: "tok-1", Execution: "exec-1"}); err == nil {
		t.Error("attach at its deadline was accepted; want refused at/past deadline")
	}
	if err := s.attach(base, "exec-1", "tok-1", base.Add(time.Second), ClaimAttachRequest{Token: "tok-1", Execution: "exec-1"}); err != nil {
		t.Fatalf("attach before deadline: %v", err)
	}
	// Sealed before TTL.
	s.sealing = true
	if got := s.admitStart(base.Add(time.Second), ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "a"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonSealed {
		t.Errorf("sealed admit = %+v, want refused sealed", got)
	}
	s.sealing = false
	// At/past TTL: reason ttl and state becomes sealing.
	atTTL := s.attachedAt.Add(s.ttl)
	if got := s.admitStart(atTTL, ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "a"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonTTL {
		t.Errorf("at-TTL admit = %+v, want refused ttl", got)
	}
	if !s.sealing {
		t.Error("at-TTL refusal did not set Sealing")
	}
	// Limit of 32, after resetting sealing and filling pending.
	s.sealing = false
	s.attachedAt = base
	for i := 0; i < artifacts.ClaimHeadMaxPendingStarts; i++ {
		tok := fmt.Sprintf("p%02d", i)
		if got := s.admitStart(base.Add(time.Second), ClaimAdmitStartRequest{RunID: "r1", AttemptToken: tok}); got.Outcome != AdmitStartOutcomeAdmitted {
			t.Fatalf("admit %d = %+v, want admitted", i, got)
		}
	}
	if got := s.admitStart(base.Add(time.Second), ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "overflow"}); got.Outcome != AdmitStartOutcomeRefused || got.Reason != AdmitStartReasonLimit {
		t.Errorf("33rd admit = %+v, want refused limit", got)
	}
	// Started returns started; duplicate pending returns admitted.
	if got := s.admitStart(base.Add(time.Second), ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "p00"}); got.Outcome != AdmitStartOutcomeAdmitted {
		t.Errorf("duplicate pending admit = %+v, want admitted", got)
	}
	s.started = true
	if got := s.admitStart(base.Add(time.Second), ClaimAdmitStartRequest{RunID: "r1", AttemptToken: "new"}); got.Outcome != AdmitStartOutcomeStarted {
		t.Errorf("admit after started = %+v, want started", got)
	}
}

func TestClaimHeadState_AttachAndLife(t *testing.T) {
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := &claimHeadState{ttl: time.Hour, grace: 5 * time.Minute, pending: map[string]struct{}{}}
	deadline := base.Add(ClaimAttachDeadline)
	deadlineReq := ClaimAttachRequest{Token: "tok", Execution: "exec-1"}
	if err := s.attach(base, "exec-1", "tok", deadline, deadlineReq); err != nil {
		t.Fatalf("matching attach: %v", err)
	}
	if err := s.attach(base.Add(time.Second), "exec-1", "tok", deadline, deadlineReq); err != nil {
		t.Fatalf("idempotent attach: %v", err)
	}
	if !s.attached || !s.attachedAt.Equal(base) {
		t.Errorf("state attached=%v attachedAt=%v; want attached at first attach %v", s.attached, s.attachedAt, base)
	}
	if err := s.attach(base.Add(time.Second), "exec-1", "tok", deadline, ClaimAttachRequest{Token: "tok", Execution: "exec-2"}); err == nil {
		t.Error("attach with wrong execution succeeded after attach")
	}
	if err := s.attach(base.Add(time.Second), "exec-1", "tok", deadline, ClaimAttachRequest{Token: "other", Execution: "exec-1"}); err == nil {
		t.Error("attach with wrong token succeeded after attach")
	}
	// Effective sealing at/past TTL without mutating the state in a query.
	life := s.life(base.Add(s.ttl))
	if !life.Sealing || life.TTL != s.ttl || life.ClaimGrace != s.grace || life.AttachedAt == nil {
		t.Errorf("life at TTL = %+v; want effective Sealing and normalized ttl/grace", life)
	}
	if s.sealing {
		t.Error("life query mutated state.sealing; queries must not change state")
	}
	// Lease life never reports effective sealing.
	lease := &claimHeadState{ttl: time.Hour, grace: time.Minute, leaseOnly: true, attached: true, attachedAt: base, pending: map[string]struct{}{}}
	if l := lease.life(base.Add(2 * time.Hour)); l.Sealing {
		t.Errorf("lease life at/after TTL = %+v; want Sealing=false", l)
	}
}

func TestClaimHeadWorkflow_CancellationDoesNotRelease(t *testing.T) {
	e := newChEnv(t)
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.attach(time.Second, chTestToken, chTestRunID)
	e.schedule(2*time.Second, func() { e.env.CancelWorkflow() })
	var binding Claim
	var bindingErr error
	e.query(1500*time.Millisecond, ClaimQueryName, &binding, &bindingErr)

	err := e.run(chHeadInput(time.Hour, time.Minute))
	if err == nil {
		t.Fatal("cancelled claim workflow completed normally")
	}
	var canceled *temporal.CanceledError
	if !errors.As(err, &canceled) {
		t.Fatalf("cancelled claim error = %v, want *temporal.CanceledError", err)
	}
	if bindingErr != nil || binding.RunID != chTestRun {
		t.Errorf("binding before cancel = %+v, err=%v; want %s", binding, bindingErr, chTestRun)
	}
	if got := len(e.activity.snapshot()); got != 0 {
		t.Errorf("a cancelled claim ran release activity %d times, want none", got)
	}
}

func TestClaimHeadWorkflow_LeaseCancellationReturnsBindingAndError(t *testing.T) {
	e := newChEnv(t)
	e.claim(time.Millisecond, chClaim(chTestRun))
	e.schedule(time.Second, func() { e.env.CancelWorkflow() })
	var binding Claim
	var bindingErr error
	e.query(500*time.Millisecond, ClaimQueryName, &binding, &bindingErr)

	err := e.run(chLeaseInput(time.Hour, time.Minute))
	if err == nil {
		t.Fatal("cancelled lease workflow completed normally")
	}
	var canceled *temporal.CanceledError
	if !errors.As(err, &canceled) {
		t.Fatalf("cancelled lease error = %v, want *temporal.CanceledError", err)
	}
	if bindingErr != nil || binding.RunID != chTestRun {
		t.Errorf("lease binding before cancel = %+v, err=%v; want %s", binding, bindingErr, chTestRun)
	}
	if got := e.env.Now().Sub(e.start); got >= time.Hour {
		t.Errorf("lease cancelled at %v, want at the cancel 1s", got)
	}
	if got := len(e.activity.snapshot()); got != 0 {
		t.Errorf("a cancelled lease ran release activity %d times, want none", got)
	}
}

func TestClaimHeadWorkflow_FirstClaimWinsAndBareRebindIsIgnored(t *testing.T) {
	e := newChEnv(t)
	ttl, grace := 2*time.Second, time.Minute
	first := e.claim(time.Millisecond, chClaim(chTestRun))
	second := e.claim(100*time.Millisecond, chClaim(chSecondRun))
	stale := e.update(200*time.Millisecond, ClaimUpdateName, 0, ClaimRequest{Candidate: chClaim(chThirdRun), Supersedes: chTestRun})
	attach := e.attach(500*time.Millisecond, chTestToken, chTestRunID)
	var binding Claim
	var bindingErr error
	e.query(700*time.Millisecond, ClaimQueryName, &binding, &bindingErr)

	err := e.run(chHeadInput(ttl, grace))
	if err != nil {
		t.Fatalf("claim workflow: %v", err)
	}
	for name, u := range map[string]*chUpdate{"first": first, "second": second, "stale supersede": stale} {
		chMustOK(t, u, name)
		if got := u.claimResult().RunID; got != chTestRun {
			t.Errorf("%s claim answer = %q, want first winner %s", name, got, chTestRun)
		}
	}
	chMustOK(t, attach, "attach")
	if bindingErr != nil || binding.RunID != chTestRun {
		t.Fatalf("binding = %+v, err=%v; want first winner %s", binding, bindingErr, chTestRun)
	}
	if len(e.activity.snapshot()) != 1 {
		t.Errorf("release activity calls = %d, want 1", len(e.activity.snapshot()))
	}
}
