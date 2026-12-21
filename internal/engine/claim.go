package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"
)

// Names and defaults for the idempotency claim. The workflow is engine
// internal: nothing outside this package should need to spell these.
const (
	// ClaimHeadWorkflowType is the registered type of ClaimHeadWorkflow, the
	// per-execution claim workflow this release runs for new claims and for
	// lease-only resume claims.
	ClaimHeadWorkflowType = "ClaimHeadWorkflow"

	// LegacyClaimWorkflowType is the type of IdempotencyClaimWorkflow, which
	// this release keeps exported for old histories and tests but neither
	// registers nor polls.
	LegacyClaimWorkflowType = "IdempotencyClaimWorkflow"

	// ClaimWorkflowType is the claim workflow type this release registers:
	// ClaimHeadWorkflow. The name remains for callers that log or assert the
	// registered claim type.
	ClaimWorkflowType = ClaimHeadWorkflowType

	// ClaimUpdateName is the update that binds a key to a run (and, in the
	// lease-only mode, preserves the legacy claim/reissue semantics).
	ClaimUpdateName = "claim"

	// ClaimQueryName is the query that reads a key's binding without
	// recording anything. A binding of no run (RunID "") is no binding.
	ClaimQueryName = "binding"

	// ClaimAttachUpdateName is the update that attaches a new-protocol claim
	// execution to its TTL and admits starts only after the head slot exists.
	ClaimAttachUpdateName = "attach"

	// ClaimAdmitStartUpdateName admits one per-attempt start token.
	ClaimAdmitStartUpdateName = "admit_start"

	// ClaimConfirmStartedUpdateName records that the claimed run started and
	// clears pending start attempts.
	ClaimConfirmStartedUpdateName = "confirm_started"

	// ClaimRefuseStartUpdateName records a definite refusal of one attempt
	// token, removing only that token.
	ClaimRefuseStartUpdateName = "refuse_start"

	// ClaimRebindUpdateName moves an attached claim binding to a new run id.
	ClaimRebindUpdateName = "rebind"

	// ClaimLifeQueryName reads a claim's deterministic lifecycle state.
	ClaimLifeQueryName = "claim_life"

	// ClaimWorkflowIDPrefix marks a workflow id as a claim rather than a run.
	// A run id is `ork-{timestamp}-{sequence}` (AGENTS.md §7) and can never
	// collide with this.
	ClaimWorkflowIDPrefix = "ork-idem-"

	// claimWorkflowIDHexLen is how much of the key's digest the id carries.
	// 128 bits is far beyond what an accidental collision could reach, and it
	// keeps the id short enough to read in `temporal workflow list`.
	claimWorkflowIDHexLen = 32

	// DefaultClaimTTL is how long a key stays bound to its run. A claim is
	// never released early — see the compare-and-swap in claimState.apply and
	// the durable head slot protocol — so this is the only thing that ever
	// frees a key.
	DefaultClaimTTL = 24 * time.Hour

	// ClaimAttachDeadline bounds an unattached new-protocol claim execution.
	// It equals internal/api's submitWorkBound (30 s): after the head CAS the
	// API sends Attach before this deadline, and an unattached orphan exits
	// with a deliberate error without releasing the head or starting a run.
	ClaimAttachDeadline = 30 * time.Second

	// ClaimHeadProtocol is the protocol token new-protocol claim start inputs
	// carry. A claim workflow started with no protocol/token/lease marker
	// replays the legacy path unchanged.
	ClaimHeadProtocol = "claim-head-1"

	// Version change ids guarding the new claim command paths. They are asked
	// deterministically by ClaimHeadWorkflow so a later release can gate a
	// further divergence; old inputs return before the first gate and replay
	// the legacy Sleep/COMPLETED history unchanged.
	ClaimHeadAttachChange   = "claim-head-attach"
	ClaimHeadDeadlineChange = "claim-head-deadline"
	ClaimHeadReleaseChange  = "claim-head-release"
)

// ErrInvalidClaim reports a claim that names no run. It is a programming
// error in the caller, not a race, so the update rejects it rather than
// storing a binding that resolves to nothing.
var ErrInvalidClaim = errors.New("claim names no run")

// Claim is a binding of an idempotency key to one run.
//
// Snapshot carries the winner's pending run, marshalled by the replica that
// created it. It exists because the replica that loses a claim has to answer
// its caller with a run it never started and, while the run is still
// executing, has not archived either. Carrying it in the claim keeps the
// answer the *winner's* run rather than a plausible reconstruction from the
// loser's own request, which could differ in orkflow version or input.
//
// Fingerprint is the fingerprint of the submission the key was used for
// (internal/api, submissionFingerprint). A submission whose fingerprint is
// not the binding's is refused, never answered with the key's run. A binding
// with none is a legacy claim: one v0.3.0 made, or one a v0.3.0 worker
// answered for (it drops the field), and it is answered as v0.3.0 answered.
type Claim struct {
	RunID       string `json:"run_id"`
	Snapshot    []byte `json:"snapshot,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
	// Execution is the claim execution that returned this binding, so a
	// caller can read that execution's life even after the key has been
	// claimed afresh. It is never stored: the update's candidate and the
	// query's answer carry it json:"-", and a binding read back from a claim
	// has it filled from the describe and update handle that answered.
	Execution string `json:"-"`
}

// ClaimRequest is one candidate offered for a key.
//
// Supersedes, when set, asks to replace an existing binding, and is honoured
// only when it names the current holder. That is the reissue path: Temporal
// refused the winner's run id (ErrRunIDTaken) and the winner is moving its own
// claim onto the fresh id. A caller that never held the key cannot use it to
// steal one, because it does not know the current holder's id until the claim
// tells it — at which point it is the loser and has nothing to move.
//
// In the new claim head protocol a Rebind is coordinated through the durable
// head record and sent as the `rebind` update; this field remains for the
// lease-only mode and the legacy workflow.
type ClaimRequest struct {
	Candidate  Claim  `json:"candidate"`
	Supersedes string `json:"supersedes,omitempty"`
}

// HeadRelease is the small input the new claim workflow passes to its release
// activity. It names the head digest, slot and token only; it deliberately
// carries no claim execution id because the activity derives its *current*
// execution RunID at runtime from its own ActivityInfo, never from start
// input. A reset execution therefore cannot remove an earlier execution's
// slot.
type HeadRelease struct {
	RawDigest string `json:"raw_digest"`
	Slot      string `json:"slot"`
	Token     string `json:"token"`
}

// ClaimWorkflowInput starts a claim. The key is carried for operators reading
// history — the workflow id is a digest and cannot be read back.
//
// The fields added for the claim head protocol are omitempty so a legacy
// input's encoded bytes are unchanged.
type ClaimWorkflowInput struct {
	Key         string        `json:"key"`
	TTL         time.Duration `json:"ttl"` // int nanoseconds, as the SDK's encoding/json writes it; never encoded with v2
	ClaimGrace  time.Duration `json:"claim_grace,omitempty"`
	Token       string        `json:"token,omitempty"`
	HeadRelease *HeadRelease  `json:"head_release,omitempty"`
	LeaseOnly   bool          `json:"lease_only,omitempty"`
	Protocol    string        `json:"protocol,omitempty"`
}

// ClaimWorkflowID is the fixed workflow id that holds a key's lease-only claim
// binding and, before this protocol, its legacy claim.
//
// The key is hashed rather than used directly for three reasons: a key is
// caller-supplied and need not satisfy Temporal's workflow-id rules; it may
// carry information a workflow listing should not show; and a digest is fixed
// length, so no key can be long enough to be truncated into another key's id.
func ClaimWorkflowID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return ClaimWorkflowIDPrefix + hex.EncodeToString(sum[:])[:claimWorkflowIDHexLen]
}

// ClaimHeadWorkflowID is the unique workflow id of one new-protocol claim
// attempt: `ork-idem-` plus the first 32 hex digits of
// sha256(headDigest || 0x1F || slot || 0x1F || token).
//
// headDigest must be 64 lowercase hex digits (the claim head's digest) and
// slot and token must be nonempty; any other input returns "". The caller
// validates its inputs (the API does), so "" is never started. No raw key,
// slot or token appears in the id and a token is never reused.
func ClaimHeadWorkflowID(headDigest, slot, token string) string {
	if !claimHeadHex64(headDigest) || slot == "" || token == "" {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(headDigest))
	h.Write([]byte{0x1f})
	h.Write([]byte(slot))
	h.Write([]byte{0x1f})
	h.Write([]byte(token))
	sum := h.Sum(nil)
	return ClaimWorkflowIDPrefix + hex.EncodeToString(sum)[:claimWorkflowIDHexLen]
}

// claimHeadHex64 reports whether s is 64 lowercase hexadecimal digits.
func claimHeadHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// IdempotencyClaimWorkflow is the legacy claim workflow, kept exported for
// old-history code and tests. This release does not register or poll it: new
// claims run ClaimHeadWorkflow and lease-only resume claims use its LeaseOnly
// mode.
//
// It holds one idempotency key's binding to a run, and its body sets an update
// handler, sleeps, and returns. No clock is read, no IO is done, nothing
// iterates a map, and the key's digest is computed by the caller and arrives
// as the workflow id.
func IdempotencyClaimWorkflow(ctx workflow.Context, in ClaimWorkflowInput) (Claim, error) {
	state := &claimState{}
	if err := workflow.SetUpdateHandler(ctx, ClaimUpdateName, state.apply); err != nil {
		return Claim{}, fmt.Errorf("register %s handler: %w", ClaimUpdateName, err)
	}
	// The lookup a submission makes before it mints anything. A query
	// records no event, so a claim's history is the same with or without it,
	// and a history recorded before the handler existed replays unchanged.
	if err := workflow.SetQueryHandler(ctx, ClaimQueryName, func() (Claim, error) {
		return state.winner, nil
	}); err != nil {
		return Claim{}, fmt.Errorf("register %s query: %w", ClaimQueryName, err)
	}

	ttl := in.TTL
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	// The claim is held for its whole life and then the workflow completes,
	// which frees the key: a later submission finds no running execution and
	// starts a fresh claim. Sleeping is what holds it — there is no release
	// path, because a released key is a key that can start a second run.
	if err := workflow.Sleep(ctx, ttl); err != nil {
		// Cancellation is the operator terminating a claim by hand. Report the
		// binding as it stands so history records who held the key.
		return state.winner, err
	}
	return state.winner, nil
}

// claimState is the binding, and the compare-and-swap that maintains it.
type claimState struct {
	winner Claim
}

// apply is the claim update handler: first candidate wins, everyone else is
// told the winner.
//
// Update handlers run one at a time on the workflow goroutine, so this is a
// serialized compare-and-swap without a mutex — and the serialization point is
// the server, not any replica, which is the entire reason for the workflow.
func (s *claimState) apply(_ workflow.Context, req ClaimRequest) (Claim, error) {
	if req.Candidate.RunID == "" {
		return Claim{}, ErrInvalidClaim
	}
	switch {
	case s.winner.RunID == "":
		// Unbound: this candidate is the winner, for good.
		s.winner = req.Candidate
	case req.Supersedes != "" && req.Supersedes == s.winner.RunID:
		// The holder's run id was refused by Temporal and it reissued. Moving
		// the binding is the only way the key keeps naming a run that exists.
		s.winner = req.Candidate
	}
	return s.winner, nil
}
