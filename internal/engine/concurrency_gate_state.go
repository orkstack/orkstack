package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// The concurrency gate's state and decisions (E88 §5.1.2–§5.1.5), as pure
// functions of the state and the instant they are given. Nothing here reads
// a clock, issues a command or touches the workflow API:
// ConcurrencyGateWorkflow passes workflow.Now and turns what these return
// into signals, timers and local activities, so every rule is unit-tested and
// fuzzed apart from Temporal.

// gateProto is the protocol of what the gate writes: its answers and the
// entries it adopts (§5.1.3). An acquire may speak any protocol up to
// gateProtoOrdinal; a newer one is refused.
const gateProto = gateProtoLegacy

// The acquire protocols (§22.14.1): an acquire whose slot ordinal n is 0 is
// sent as protocol 1, unchanged; one with n above 0 as protocol 2, which a
// gate that predates the ordinal refuses in its validator, explicitly.
const (
	gateProtoLegacy  = 1
	gateProtoOrdinal = 2
)

// gateOrdinalWire is the largest ordinal modulus the carry's encoding and
// the wire take (E88 P3, decision D11): a slot ordinal is below it, so it
// costs a full gate's carry at most ten digits an entry and a tombstone.
// The modulus a gate decides with is its tunables' OrdinalModulus, pinned
// when it starts and carried; this bounds what one may be set to.
const gateOrdinalWire = 1 << 32

// The strategies a limit declares (§3). cancel_oldest and replace are a
// run's alone: the gate supersedes for them (§6, E88 P8).
const (
	gateStrategyQueue        = "queue"
	gateStrategyRefuse       = "refuse"
	gateStrategySkip         = "skip"
	gateStrategyCancelOldest = "cancel_oldest"
	gateStrategyReplace      = "replace"
)

// The answers to an acquire (§5.1.4).
const (
	gateAnswerGranted     = "granted"
	gateAnswerQueued      = "queued"
	gateAnswerFenced      = "fenced"
	gateAnswerSuperseded  = "superseded"
	gateAnswerUnavailable = "unavailable"
	gateAnswerFull        = "full"
	gateAnswerFullBound   = "full_bound"
)

// gateRunLevel is a run-level entry's task index.
const gateRunLevel = -1

// The gate's rebuild states (§5.1.6).
const (
	gateRebuildNone     = ""         // no rebuild: a clean start, or one finished
	gateRebuildListing  = "listing"  // ListConcurrencyEntries is being read
	gateRebuildSettling = "settling" // restored; grants wait out rebuild_settle
	gateRebuildFailing  = "failing"  // past rebuild_timeout, still retrying
)

// The gate's phases, as its OrkflowGatePhase attribute says them.
const (
	gatePhaseActive    = "active"
	gatePhaseLingering = "lingering"
)

// gateCarryBound is the most a gate's encoded state may take (§5.1.9): the
// boot refuses tunables whose worst case is larger, so a continue-as-new
// carry stays inside the 256 KiB payload bound with room for its envelope
// (GateStart's other fields, under 1 KiB). 240 KiB since slot ordinals
// (E88 P3, decision D11). It decides no workflow command, only whether the
// boot accepts the tunables, so it is a code constant (AGENTS.md §7.2).
const gateCarryBound = 240 << 10

// GateTunables are the gate's own input (§5.1.8, §9.6 "gate input"): decided
// by the acquire that starts it and carried by every continue-as-new, so a
// gate never reads configuration.
type GateTunables struct {
	MaxEntries      int           `json:"max_entries"`
	MaxTombstones   int           `json:"max_tombstones"`
	MaxLabels       int           `json:"max_labels"`
	AcquireTimeout  time.Duration `json:"acquire_timeout"`
	ClockGrace      time.Duration `json:"clock_grace"`
	TombstoneMargin time.Duration `json:"tombstone_margin"`
	VerifyMinAge    time.Duration `json:"verify_min_age"`
	VerifyDebounce  time.Duration `json:"verify_debounce"`
	VerifyAwait     time.Duration `json:"verify_await"`
	VerifyParallel  int           `json:"verify_parallel"`
	VerifyBatch     int           `json:"verify_batch"`
	// SupersedeBatch is how many supersedes the gate delivers at once (§6.2).
	SupersedeBatch      int           `json:"supersede_batch,omitempty"`
	VerifyTimeout       time.Duration `json:"verify_timeout"`
	TaskAckGrace        time.Duration `json:"task_ack_grace"`
	TaskConfirmBatch    int           `json:"task_confirm_batch"`
	StalledAfter        time.Duration `json:"stalled_after"`
	HolderSweepInterval time.Duration `json:"holder_sweep_interval"`
	GrantBackoffMin     time.Duration `json:"grant_backoff_min"`
	GrantBackoffMax     time.Duration `json:"grant_backoff_max"`
	RebuildPageTimeout  time.Duration `json:"rebuild_page_timeout"`
	RebuildSettle       time.Duration `json:"rebuild_settle"`
	RebuildBackoffMin   time.Duration `json:"rebuild_backoff_min"`
	RebuildBackoffMax   time.Duration `json:"rebuild_backoff_max"`
	RebuildTimeout      time.Duration `json:"rebuild_timeout"`
	FreezeTimeout       time.Duration `json:"freeze_timeout"`
	ResetWindow         time.Duration `json:"reset_window"`
	RecordTimeout       time.Duration `json:"record_timeout"`
	DrainMargin         time.Duration `json:"drain_margin"`
	ContinueEvents      int           `json:"gate_continue_events"`
	ContinueUpdates     int           `json:"gate_continue_updates"`
	Linger              time.Duration `json:"gate_linger"`
	// OrdinalModulus is what a slot's ordinal n wraps at (§22.14.1, decision
	// D11). n counts a run's give-backs of one slot, one per pause, and
	// nothing bounds how often a run is paused, so it wraps rather than
	// running into a cap that would refuse a legitimate run. Ordinals are
	// compared in serial-number arithmetic (RFC 1982): a is newer than b
	// when (a − b) mod OrdinalModulus is in [1, OrdinalModulus/2). The gate
	// keeps at most one entry and one tombstone per slot, so only their
	// order against the next acquire matters, and the default modulus is
	// 2^32: a comparison goes wrong only after 2^31 give-backs of one slot
	// within one tombstone's life. Each give-back is a pause, an unpause and
	// an acquire Update the gate answers, seconds apart at the least: at one
	// a second, 2^31 of them take 68 years, longer than any tombstone life a
	// deployment could configure, so no timing bound needs enforcing. Half the modulus apart is neither
	// newer nor older, and is fenced. Zero, as a gate started before
	// ordinals carries it, accepts only n = 0.
	OrdinalModulus int64 `json:"ordinal_modulus,omitempty"`
}

// ordinalNewer reports that ordinal a is newer than b, in serial-number
// arithmetic modulo OrdinalModulus. Without a modulus only 0 exists, and
// nothing is newer.
func (t GateTunables) ordinalNewer(a, b int64) bool {
	m := t.OrdinalModulus
	if m <= 0 {
		return false
	}
	d := ((a-b)%m + m) % m
	return d >= 1 && d < m/2
}

// DefaultGateTunables are §9.6's defaults.
func DefaultGateTunables() GateTunables {
	return GateTunables{
		MaxEntries:          500,
		MaxTombstones:       1000,
		MaxLabels:           32,
		AcquireTimeout:      2 * time.Minute,
		ClockGrace:          time.Minute,
		TombstoneMargin:     time.Minute,
		VerifyMinAge:        10 * time.Second,
		VerifyDebounce:      5 * time.Second,
		VerifyAwait:         10 * time.Second,
		VerifyParallel:      16,
		VerifyBatch:         64,
		SupersedeBatch:      50,
		VerifyTimeout:       30 * time.Second,
		TaskAckGrace:        2 * time.Minute,
		TaskConfirmBatch:    8,
		StalledAfter:        10 * time.Minute,
		HolderSweepInterval: 10 * time.Minute,
		GrantBackoffMin:     time.Second,
		GrantBackoffMax:     30 * time.Second,
		RebuildPageTimeout:  30 * time.Second,
		RebuildSettle:       30 * time.Second,
		RebuildBackoffMin:   time.Second,
		RebuildBackoffMax:   5 * time.Minute,
		RebuildTimeout:      10 * time.Minute,
		FreezeTimeout:       time.Minute,
		ResetWindow:         24 * time.Hour,
		RecordTimeout:       10 * time.Second,
		DrainMargin:         5 * time.Second,
		ContinueEvents:      2000,
		ContinueUpdates:     500,
		Linger:              5 * time.Minute,
		OrdinalModulus:      gateOrdinalWire,
	}
}

// tombstoneLife is how long a tombstone fences a late acquire (§5.1.4).
func (t GateTunables) tombstoneLife() time.Duration {
	return t.AcquireTimeout + t.ClockGrace + t.TombstoneMargin
}

// drainBound is how long a drain waits for its handlers (§5.1.7, G2).
func (t GateTunables) drainBound() time.Duration { return t.VerifyAwait + t.DrainMargin }

// gateDigest is the lowercase hex SHA-256 of parts joined by a NUL byte
// (decision G6), so no part can run into the next.
func gateDigest(parts ...string) string {
	h := sha256.New()
	for i, p := range parts {
		if i > 0 {
			h.Write([]byte{0})
		}
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// GateID is the workflow id of one namespace incarnation's gate for key
// (§5.1.1). incarnation is the namespace's created_at in RFC 3339 UTC, empty
// for default, so a namespace deleted and created again starts with fresh
// gates.
func GateID(namespace, incarnation, key string) string {
	return "ork-conc-" + gateDigest(namespace, incarnation, key)[:32]
}

// slotTombKey and runTombKey are a tombstone's identity (§5.1.2).
func slotTombKey(run string, seqBase int64, taskIx int) string {
	return gateDigest(run, strconv.FormatInt(seqBase, 10), strconv.Itoa(taskIx))[:16]
}

func runTombKey(run string) string { return gateDigest(run)[:16] }

// gateEntry is one run's or task's place at a key: a holder or a queued
// entry (§5.1.2).
type gateEntry struct {
	Run       string    `json:"run"`
	TaskIx    int       `json:"task_ix"`
	SeqBase   int64     `json:"seq_base"`
	Limit     int       `json:"limit"`
	Strategy  string    `json:"strategy"`
	Proto     int       `json:"proto"`
	LabelIx   int       `json:"label_ix"`
	ArrivedAt time.Time `json:"arrived_at"`
	Seq       int64     `json:"seq"`
	// Queued entries only.
	WaitUntil time.Time `json:"wait_until,omitzero"`
	// Holders only.
	GrantedAt     time.Time `json:"granted_at,omitzero"`
	VerifyPending bool      `json:"verify_pending,omitempty"`
	Adopted       bool      `json:"adopted,omitempty"`
	// GrantPending: granted from the line, and the run not yet signalled.
	GrantPending bool `json:"grant_pending,omitempty"`
	// Liveness marks (§5.1.5): when its memo key was first seen missing,
	// and whether a pass found it stalled.
	MissingSince time.Time `json:"missing_since,omitzero"`
	Stalled      bool      `json:"stalled,omitempty"`
	// N is the slot's ordinal (§22.14.1): how many times the run gave this
	// slot back and took it again. The gate keeps at most one entry per
	// (run, seq_base, task_ix), of one ordinal.
	N int64 `json:"n,omitempty"`
	// Targeted: a holder a cancel_oldest arrival has superseded (§6.1); it
	// holds its slot until it ends, and is never targeted again.
	Targeted bool `json:"targeted,omitempty"`
	// Superseding: a queued cancel_oldest entry that has a victim, so it
	// waits in the line's superseding group (§6.1).
	Superseding bool `json:"superseding,omitempty"`
}

func (e gateEntry) same(run string, seqBase int64, taskIx int) bool {
	return e.Run == run && e.SeqBase == seqBase && e.TaskIx == taskIx
}

// before orders the line: by arrival, then by the gate's own sequence.
func (e gateEntry) before(arrivedAt time.Time, seq int64) bool {
	if !e.ArrivedAt.Equal(arrivedAt) {
		return e.ArrivedAt.Before(arrivedAt)
	}
	return e.Seq < seq
}

// gateTomb fences a released slot, or (RunLevel) a run's incarnations below
// Below (§5.1.2).
type gateTomb struct {
	Key       string    `json:"key"`
	RunLevel  bool      `json:"run,omitempty"`
	Below     int64     `json:"below,omitempty"`
	Until     time.Time `json:"until"`
	RemovedBy string    `json:"removed_by,omitempty"`
	// N is the highest ordinal a slot tombstone fences (§22.15): an acquire
	// of its slot whose n is at most N is fenced. A tombstone written before
	// ordinals has none, which is 0.
	N int64 `json:"n,omitempty"`
}

// gateRebuild is the rebuild's progress (§5.1.6).
type gateRebuild struct {
	State    string    `json:"state,omitempty"`
	Since    time.Time `json:"since,omitzero"`
	Attempts int       `json:"attempts,omitempty"`
}

// gateState is everything a gate carries across continue-as-new (§5.1.2).
type gateState struct {
	Labels             []string    `json:"labels,omitempty"`
	Holders            []gateEntry `json:"holders,omitempty"`
	Queue              []gateEntry `json:"queue,omitempty"`
	Tombstones         []gateTomb  `json:"tombstones,omitempty"`
	Seq                int64       `json:"seq"`
	Epoch              int64       `json:"epoch"`
	Phase              string      `json:"phase,omitempty"`
	Draining           bool        `json:"draining,omitempty"`
	FrozenUntil        time.Time   `json:"frozen_until,omitzero"`
	Rebuild            gateRebuild `json:"rebuild,omitzero"`
	FenceDegradedUntil time.Time   `json:"fence_degraded_until,omitzero"`
	// Frozen is the reset the gate is frozen for, while FrozenUntil holds.
	Frozen gateReset `json:"frozen,omitzero"`
	// Resets are the applied reset requests the gate still remembers, each
	// until its window has passed (gateResetMemory).
	Resets []gateReset `json:"resets,omitempty"`
	// ResetsUnknownUntil: until then this gate cannot know which resets an
	// earlier record applied, so it takes none. Acquires are unaffected.
	ResetsUnknownUntil time.Time `json:"resets_unknown_until,omitzero"`
	// ResetID is the reset this record began with, "" for none, and ResetAt
	// when the cluster started the gate it began.
	ResetID string `json:"reset_id,omitempty"`
	// ResetHeldUntil is until when the start that began it may be repeated.
	ResetHeldUntil time.Time    `json:"reset_held_until,omitzero"`
	ResetAt        time.Time    `json:"reset_at,omitzero"`
	LastPassAt     time.Time    `json:"last_pass_at,omitzero"`
	Tunables       GateTunables `json:"tunables"`
	// Supersedes are the supersedes the gate has still to deliver (§6): a
	// cancel_oldest victim, which still holds its slot, and a replace
	// victim, which left the line. Holders, the line and these together
	// are at most max_entries, so the carry stays within its bound.
	Supersedes []gateSupersede `json:"supersedes,omitempty"`
}

// gateSupersede is one supersede the gate has still to deliver to Run's
// slot (run, seq_base, task_ix at ordinal n, its seq): from SupersededBy,
// under the victim's Strategy.
type gateSupersede struct {
	Run          string `json:"run"`
	SeqBase      int64  `json:"seq_base"`
	TaskIx       int    `json:"task_ix"`
	Seq          int64  `json:"seq"`
	N            int64  `json:"n,omitempty"`
	SupersededBy string `json:"by"`
	Strategy     string `json:"strategy"`
}

func supersedeOf(e gateEntry, by, strategy string) gateSupersede {
	return gateSupersede{Run: e.Run, SeqBase: e.SeqBase, TaskIx: e.TaskIx, Seq: e.Seq, N: e.N, SupersededBy: by, Strategy: strategy}
}

// gateAcquire is an acquire's payload (§5.1.4). ArrivedAt and Seq are set
// only on a re-assert, from the answer the run was given first.
type gateAcquire struct {
	Proto     int       `json:"proto"`
	Run       string    `json:"run"`
	SeqBase   int64     `json:"seq_base"`
	TaskIx    int       `json:"task_ix"`
	Limit     int       `json:"limit"`
	Strategy  string    `json:"strategy"`
	Label     string    `json:"label"`
	WaitUntil time.Time `json:"wait_until"`
	IssuedAt  time.Time `json:"issued_at"`
	ArrivedAt time.Time `json:"arrived_at,omitzero"`
	Seq       int64     `json:"seq,omitempty"`
	// N is the slot's ordinal (§22.14.1), 0 unless the run gave the slot back
	// and asks for it again; sent only with protocol 2.
	N int64 `json:"n,omitempty"`
	// Requeue marks an acquire made again after a give-back (§22.5). The
	// gate never enforces max_queued (decision D9), so it decides nothing
	// here; it is carried so the run's record says why it asked.
	Requeue bool `json:"requeue,omitempty"`
}

// gateAnswer is an acquire's reply.
type gateAnswer struct {
	Proto        int       `json:"proto"`
	Answer       string    `json:"answer"`
	Seq          int64     `json:"seq,omitempty"`
	ArrivedAt    time.Time `json:"arrived_at,omitzero"`
	Position     int       `json:"position,omitempty"`
	HoldersAhead int       `json:"holders_ahead,omitempty"`
	By           string    `json:"by,omitempty"`
	Strategy     string    `json:"strategy,omitempty"`
	Epoch        int64     `json:"epoch"`
	// Rebuilding: a queued answer from a gate still rebuilding or settling,
	// so a wait that ends now ends unavailable, not timed out (§5.2.3).
	Rebuilding bool `json:"rebuilding,omitempty"`
}

// gateStrategyDecided reports a strategy this gate decides.
func gateStrategyDecided(s string) bool {
	return s == gateStrategyQueue || s == gateStrategyRefuse || s == gateStrategySkip || gateStrategySupersedes(s)
}

// gateStrategySupersedes reports a strategy that supersedes other runs, a
// run's alone (§6).
func gateStrategySupersedes(s string) bool {
	return s == gateStrategyCancelOldest || s == gateStrategyReplace
}

// gateRejection is a validator's refusal: Protocol is never retried,
// Retryable is retried by the caller's backoff.
type gateRejection struct {
	Protocol  bool
	Retryable bool
	Reason    string
}

func (r *gateRejection) Error() string { return r.Reason }

// validateAcquire is the update validator's rule (§5.1.3): it rejects before
// anything is written to history.
func (g *gateState) validateAcquire(req gateAcquire, now time.Time) error {
	switch {
	case req.Proto > gateProtoOrdinal:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire speaks protocol %d; this gate speaks up to %d", req.Proto, gateProtoOrdinal)}
	case req.N < 0 || (req.N > 0 && req.N >= g.Tunables.OrdinalModulus):
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire's slot ordinal is %d; this gate takes 0 to %d", req.N, max(0, g.Tunables.OrdinalModulus-1))}
	case req.N > 0 && req.Proto < gateProtoOrdinal:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire carries slot ordinal %d with protocol %d; an ordinal needs protocol %d", req.N, req.Proto, gateProtoOrdinal)}
	case req.Proto < 1:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire names no protocol (%d)", req.Proto)}
	case !gateStrategyDecided(req.Strategy):
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("strategy %q is not decided by this gate", req.Strategy)}
	case gateStrategySupersedes(req.Strategy) && req.TaskIx != gateRunLevel:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("strategy %q is a run's; task %d may not ask for it", req.Strategy, req.TaskIx)}
	case len(req.Run) > gateWorstRunIDBytes:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire's run id is %d bytes; at most %d are carried", len(req.Run), gateWorstRunIDBytes)}
	case gateEncodedLen(req.Label) > gateWorstLabelBytes:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire's limit template takes %d bytes encoded; at most %d are carried", gateEncodedLen(req.Label), gateWorstLabelBytes)}
	case req.Run == "" || req.SeqBase < 1 || req.Limit < 1 || req.TaskIx < gateRunLevel:
		return &gateRejection{Protocol: true, Reason: fmt.Sprintf("acquire for run %q, seq_base %d, task %d, limit %d is malformed", req.Run, req.SeqBase, req.TaskIx, req.Limit)}
	case g.Draining:
		return &gateRejection{Retryable: true, Reason: "the gate is carrying its state on"}
	case g.frozen(now):
		return &gateRejection{Retryable: true, Reason: "the gate is frozen for a reset"}
	}
	return nil
}

func (g *gateState) frozen(now time.Time) bool {
	return !g.FrozenUntil.IsZero() && now.Before(g.FrozenUntil)
}

func (g *gateState) rebuilding() bool {
	return g.Rebuild.State == gateRebuildListing || g.Rebuild.State == gateRebuildFailing
}

// settling reports that grants wait out rebuild_settle (§5.1.6).
func (g *gateState) settling(now time.Time) bool {
	return g.Rebuild.State == gateRebuildSettling && now.Before(g.Rebuild.Since.Add(g.Tunables.RebuildSettle))
}

// grantsOff reports that nothing may be granted now.
func (g *gateState) grantsOff(now time.Time) bool {
	return g.rebuilding() || g.settling(now) || g.frozen(now)
}

// capacity is how many holders the key admits for an entry declaring limit:
// the strictest of its own and every holder's (§5.1.4 step 7).
func (g *gateState) capacity(limit int) int {
	c := limit
	for _, h := range g.Holders {
		c = min(c, h.Limit)
	}
	return c
}

func (g *gateState) holderIx(run string, seqBase int64, taskIx int) int {
	return slices.IndexFunc(g.Holders, func(e gateEntry) bool { return e.same(run, seqBase, taskIx) })
}

func (g *gateState) queueIx(run string, seqBase int64, taskIx int) int {
	return slices.IndexFunc(g.Queue, func(e gateEntry) bool { return e.same(run, seqBase, taskIx) })
}

// tombFor is the live tombstone that fences (run, seqBase, taskIx) at
// ordinal n, if any.
func (g *gateState) tombFor(run string, seqBase int64, taskIx int, n int64, now time.Time) (gateTomb, bool) {
	slot, whole := slotTombKey(run, seqBase, taskIx), runTombKey(run)
	for _, t := range g.Tombstones {
		if !now.Before(t.Until) {
			continue
		}
		if (!t.RunLevel && t.Key == slot && !g.Tunables.ordinalNewer(n, t.N)) || (t.RunLevel && t.Key == whole && t.Below > seqBase) {
			return t, true
		}
	}
	return gateTomb{}, false
}

// checkDue reports that a check pass is due (§5.1.4 step 8).
func (g *gateState) checkDue(now time.Time) bool {
	if !g.LastPassAt.IsZero() && now.Sub(g.LastPassAt) < g.Tunables.VerifyDebounce {
		return false
	}
	for _, h := range g.Holders {
		if h.VerifyPending || now.Sub(h.GrantedAt) > g.Tunables.VerifyMinAge {
			return true
		}
	}
	return false
}

// labelIx is label's index, adding it while there is room; past max_labels
// it is _other's, the index after the last (§5.1.2).
func (g *gateState) labelIx(label string) int {
	if i := slices.Index(g.Labels, label); i >= 0 {
		return i
	}
	if len(g.Labels) < g.Tunables.MaxLabels {
		g.Labels = append(g.Labels, label)
		return len(g.Labels) - 1
	}
	return g.Tunables.MaxLabels
}

// gateDecision is decideAcquire's outcome: an answer, or a check pass the
// gate runs before deciding again with afterPass set.
type gateDecision struct {
	Answer    gateAnswer
	WantsPass bool
	// Granted: this decision moved the acquirer into the holders. The run
	// learns it from the answer, not from a grant signal.
	Granted bool
	// Admitted are the entries this decision moved from the line into the
	// holders when it replaced the acquirer's older ordinal (§22.15): the
	// gate signals them as it signals any grant.
	Admitted []gateEntry
	// Replaced: this decision replaced the acquirer's older ordinal, so a
	// decision after a pass treats it as a new arrival, never at the place
	// it re-asserts.
	Replaced bool
}

// decideAcquire is §5.1.4's order, with §22.14.1's ordinal rules. A pass
// request leaves g unchanged but for a replacement it made, whose Admitted
// entries it returns with the request; the gate runs the pass and decides
// again with afterPass set.
func (g *gateState) decideAcquire(req gateAcquire, now time.Time, afterPass bool) gateDecision {
	answer := func(a string) gateDecision {
		return gateDecision{Answer: gateAnswer{Proto: gateProto, Answer: a, Epoch: g.Epoch}}
	}
	// 1. Stale.
	if now.Sub(req.IssuedAt) > g.Tunables.AcquireTimeout+g.Tunables.ClockGrace {
		return answer(gateAnswerFenced)
	}
	// 2. Tombstoned.
	if t, ok := g.tombFor(req.Run, req.SeqBase, req.TaskIx, req.N, now); ok {
		if t.RemovedBy != "" {
			d := answer(gateAnswerSuperseded)
			d.Answer.By, d.Answer.Strategy = t.RemovedBy, req.Strategy
			return d
		}
		return answer(gateAnswerFenced)
	}
	// 3. Already a holder, and 4. already queued: the same ordinal is this
	// acquire's own entry; a newer one fences it; an older one is replaced
	// (§22.14.1, §22.15): removed and fenced at its ordinal, the holders it
	// freed admitted from the line, and this acquire decided as a new
	// arrival at the tail.
	var admitted []gateEntry
	replaced := false
	if i := g.holderIx(req.Run, req.SeqBase, req.TaskIx); i >= 0 {
		switch h := g.Holders[i]; {
		case h.N == req.N || gateOrdinalNotReplacing:
			d := answer(gateAnswerGranted)
			d.Answer.Seq, d.Answer.ArrivedAt = h.Seq, h.ArrivedAt
			return d
		case !g.Tunables.ordinalNewer(req.N, h.N):
			// Older, or half the modulus away and so neither: fenced.
			return answer(gateAnswerFenced)
		}
		g.release(req.Run, req.SeqBase, req.TaskIx, g.Holders[i].N, now)
		admitted, replaced = g.admitHeads(now), true
	} else if i := g.queueIx(req.Run, req.SeqBase, req.TaskIx); i >= 0 {
		switch q := g.Queue[i]; {
		case q.N == req.N:
			d := g.queuedAnswer(i)
			d.WantsPass = !afterPass && g.checkDue(now)
			return d
		case !g.Tunables.ordinalNewer(req.N, q.N):
			return answer(gateAnswerFenced)
		}
		g.release(req.Run, req.SeqBase, req.TaskIx, g.Queue[i].N, now)
		admitted, replaced = g.admitHeads(now), true
	}
	// A replacement joins the tail as a new arrival, never at a re-asserted
	// place: a paused run gives up its place in the line (§22.15). It is
	// decided at once, as after a pass, so its entry is in the line before
	// the handler could wait on one: an Update that then timed out would
	// otherwise have taken the old entry and left none, and the retry would
	// arrive behind every run that came in meanwhile. Its retry carries the
	// same n and finds its own entry. A pass a full key is due is still
	// asked for (WantsPass), and runs on its own. Only a strategy that
	// queues is decided at once: refuse and skip are never in the line, so
	// they have no place to lose, and a pass first may free the slot they
	// would otherwise be refused.
	queues := req.Strategy == gateStrategyQueue
	d := g.decideArrival(req, now, afterPass || (replaced && queues), !replaced && !req.ArrivedAt.IsZero() && req.Seq > 0)
	if replaced && queues && !afterPass && g.checkDue(now) {
		d.WantsPass = true
	}
	d.Admitted, d.Replaced = append(admitted, d.Admitted...), replaced
	return d
}

// decideArrival is §5.1.4 from step 5: an acquire the gate holds no entry
// for. reassert is whether it takes the place it re-asserts.
func (g *gateState) decideArrival(req gateAcquire, now time.Time, afterPass, reassert bool) gateDecision {
	answer := func(a string) gateDecision {
		return gateDecision{Answer: gateAnswer{Proto: gateProto, Answer: a, Epoch: g.Epoch}}
	}
	// 5. Rebuilding, or settling after one: refuse and skip cannot be told
	// the key is full when the gate does not yet know.
	if g.rebuilding() || g.settling(now) {
		if req.Strategy == gateStrategyRefuse || req.Strategy == gateStrategySkip {
			return answer(gateAnswerUnavailable)
		}
		return g.enqueue(req, now, reassert)
	}
	admissible := len(g.Holders) < g.capacity(req.Limit) && !g.grantsOff(now)
	// 6. A re-assert takes its place in the line, then step 7.
	if reassert {
		if admissible && g.placeFor(req.ArrivedAt, req.Seq) == 0 {
			return g.grant(req, now, req.ArrivedAt, req.Seq)
		}
		return g.enqueue(req, now, true)
	}
	// 7. Admissible, with nobody ahead.
	if admissible && len(g.Queue) == 0 {
		return g.grant(req, now, gateArrival(now), g.Seq+1)
	}
	// 8. Full, with a check due.
	if !afterPass && len(g.Holders) >= g.capacity(req.Limit) && g.checkDue(now) {
		return gateDecision{WantsPass: true}
	}
	// 9. Still full. A replace arrival removes the queued replace entries
	// first (§6.2).
	if req.Strategy == gateStrategyRefuse || req.Strategy == gateStrategySkip {
		return answer(gateAnswerFull)
	}
	if req.Strategy == gateStrategyReplace {
		g.removeReplaced(req.Run, now)
	}
	return g.enqueue(req, now, false)
}

// removeReplaced removes every queued replace entry, in line order, for a
// replace arrival by: each is fenced as removed by it and left to deliver
// (§6.2). Holders are never its targets.
func (g *gateState) removeReplaced(by string, now time.Time) {
	var removed []gateEntry
	g.Queue = slices.DeleteFunc(g.Queue, func(q gateEntry) bool {
		if q.Strategy != gateStrategyReplace || q.Run == by {
			return false
		}
		removed = append(removed, q)
		return true
	})
	for _, q := range removed {
		g.addTomb(gateTomb{Key: slotTombKey(q.Run, q.SeqBase, q.TaskIx), Until: now.Add(g.Tunables.tombstoneLife()), RemovedBy: by, N: q.N}, now)
		g.Supersedes = append(g.Supersedes, supersedeOf(q, by, gateStrategyReplace))
	}
}

// entries is how many of max_entries the gate uses.
func (g *gateState) entries() int { return len(g.Holders) + len(g.Queue) + len(g.Supersedes) }

// victimFor is the index of the holder a cancel_oldest entry of run would
// target: the oldest that arrived with cancel_oldest, is not targeted yet and
// was not adopted unknown (§6.1), by granted_at, then seq, then run id; -1
// for none, and while the supersede it would need has no room in
// max_entries.
func (g *gateState) victimFor(run string) int {
	if g.entries() >= g.Tunables.MaxEntries {
		return -1
	}
	best := -1
	for i, h := range g.Holders {
		if h.Strategy != gateStrategyCancelOldest || h.Targeted || h.Adopted || h.Run == run {
			continue
		}
		if best < 0 {
			best = i
			continue
		}
		b := g.Holders[best]
		switch {
		case !h.GrantedAt.Equal(b.GrantedAt):
			if h.GrantedAt.Before(b.GrantedAt) {
				best = i
			}
		case h.Seq != b.Seq:
			if h.Seq < b.Seq {
				best = i
			}
		case h.Run < b.Run:
			best = i
		}
	}
	return best
}

// supersedingEnd is where the line's superseding group ends: the first
// entry that targets no victim.
func (g *gateState) supersedingEnd() int {
	for i, q := range g.Queue {
		if !q.Superseding {
			return i
		}
	}
	return len(g.Queue)
}

// target makes the queued cancel_oldest entry at i supersede the holder at
// h, and moves it to the end of the superseding group. It answers the
// entry's new index.
func (g *gateState) target(i, h int) int {
	e := g.Queue[i]
	e.Superseding = true
	g.Holders[h].Targeted = true
	g.Supersedes = append(g.Supersedes, supersedeOf(g.Holders[h], e.Run, gateStrategyCancelOldest))
	g.Queue = slices.Delete(g.Queue, i, i+1)
	at := g.supersedingEnd()
	g.Queue = slices.Insert(g.Queue, at, e)
	return at
}

// retarget gives each victimless cancel_oldest entry, oldest first, the
// oldest untargeted holder, while there is one (D15). The gate calls it at
// each grant.
func (g *gateState) retarget() {
	// target moves the entry it targets, so each pass starts again from the
	// head of the line.
	for {
		i := slices.IndexFunc(g.Queue, func(q gateEntry) bool { return q.Strategy == gateStrategyCancelOldest && !q.Superseding })
		if i < 0 {
			return
		}
		h := g.victimFor(g.Queue[i].Run)
		if h < 0 {
			return
		}
		g.target(i, h)
	}
}

// pruneSupersedes forgets the supersedes still to deliver to an entry that
// left the gate on its own (drop reports one): telling a run that has
// released its slot would only record it not applied.
func (g *gateState) pruneSupersedes(drop func(run string, seqBase int64, taskIx int) bool) {
	g.Supersedes = slices.DeleteFunc(g.Supersedes, func(s gateSupersede) bool { return drop(s.Run, s.SeqBase, s.TaskIx) })
}

// placeFor is where an entry with no victim arriving at (arrivedAt, seq)
// goes: by arrival, behind the superseding group (§6.1).
func (g *gateState) placeFor(arrivedAt time.Time, seq int64) int {
	end := g.supersedingEnd()
	for i, q := range g.Queue[end:] {
		if !q.before(arrivedAt, seq) {
			return end + i
		}
	}
	return len(g.Queue)
}

func (g *gateState) grant(req gateAcquire, now, arrivedAt time.Time, seq int64) gateDecision {
	g.Holders = append(g.Holders, gateEntry{
		Run: req.Run, TaskIx: req.TaskIx, SeqBase: req.SeqBase, Limit: req.Limit,
		Strategy: req.Strategy, Proto: req.Proto, LabelIx: g.labelIx(req.Label),
		ArrivedAt: arrivedAt, Seq: seq, GrantedAt: now,
		VerifyPending: now.Before(g.FenceDegradedUntil), N: req.N,
	})
	g.Seq = max(g.Seq, seq)
	return gateDecision{
		Answer:  gateAnswer{Proto: gateProto, Answer: gateAnswerGranted, Seq: seq, ArrivedAt: arrivedAt, Epoch: g.Epoch},
		Granted: true,
	}
}

// enqueue puts req in the line: a new arrival at the back, bounded by
// max_entries; a re-assert at its place, unbounded (§5.1.4 steps 6, 9).
func (g *gateState) enqueue(req gateAcquire, now time.Time, reassert bool) gateDecision {
	arrivedAt, seq := req.ArrivedAt, req.Seq
	if !reassert {
		if g.entries() >= g.Tunables.MaxEntries {
			return gateDecision{Answer: gateAnswer{Proto: gateProto, Answer: gateAnswerFullBound, Epoch: g.Epoch}}
		}
		arrivedAt, seq = gateArrival(now), g.Seq+1
	}
	at := g.placeFor(arrivedAt, seq)
	g.Queue = slices.Insert(g.Queue, at, gateEntry{
		Run: req.Run, TaskIx: req.TaskIx, SeqBase: req.SeqBase, Limit: req.Limit,
		Strategy: req.Strategy, Proto: req.Proto, LabelIx: g.labelIx(req.Label),
		ArrivedAt: arrivedAt, Seq: seq, WaitUntil: req.WaitUntil, N: req.N,
	})
	g.Seq = max(g.Seq, seq)
	// A cancel_oldest arrival takes its victim now. One that re-inserts a
	// lost entry is a new arrival to this rule: the victim it had is still
	// targeted, and it takes another while there is one (§6.1).
	if req.Strategy == gateStrategyCancelOldest {
		if h := g.victimFor(req.Run); h >= 0 {
			at = g.target(at, h)
		}
	}
	return g.queuedAnswer(at)
}

func (g *gateState) queuedAnswer(i int) gateDecision {
	e := g.Queue[i]
	return gateDecision{Answer: gateAnswer{
		Proto: gateProto, Answer: gateAnswerQueued, Seq: e.Seq, ArrivedAt: e.ArrivedAt,
		Position: i + 1, HoldersAhead: len(g.Holders), Epoch: g.Epoch, Rebuilding: g.rebuilding(),
	}}
}

// admitHeads moves every admissible head of the line into the holders
// (§5.1.4 "Grant") and returns them, for the gate to signal.
func (g *gateState) admitHeads(now time.Time) []gateEntry {
	if g.grantsOff(now) {
		return nil
	}
	var granted []gateEntry
	for len(g.Queue) > 0 && len(g.Holders) < g.capacity(g.Queue[0].Limit) {
		h := g.Queue[0]
		g.Queue = g.Queue[1:]
		h.WaitUntil, h.GrantedAt, h.GrantPending = time.Time{}, now, true
		h.VerifyPending = now.Before(g.FenceDegradedUntil)
		g.Holders = append(g.Holders, h)
		granted = append(granted, h)
	}
	if len(granted) > 0 {
		g.retarget()
	}
	return granted
}

// release removes the entry of (run, seqBase, taskIx) at ordinal n, or at
// an older one, and fences the slot up to n (§5.1.4, §22.14.1). It reports
// whether it freed an entry, and it is idempotent: a second release only
// refreshes the tombstone.
//
// An entry of a newer ordinal than n is the run's later acquire, and a late
// release(n) leaves it, and fences nothing. An entry of an older ordinal is
// one the run already gave back and moved past: it sends release(n) only for
// an n it asked for, after releasing every earlier one, so an older entry
// still here means that release, or the acquire n replaced it with, was
// lost. Leaving it would hold a slot no run will release; it is freed.
// Half the modulus away is neither newer nor older: left, and fenced
// nothing, like a newer one, and reported not freed.
func (g *gateState) release(run string, seqBase int64, taskIx int, n int64, now time.Time) bool {
	for _, e := range slices.Concat(g.Holders, g.Queue) {
		if e.same(run, seqBase, taskIx) && e.N != n && !g.Tunables.ordinalNewer(n, e.N) {
			return false
		}
	}
	freed := false
	match := func(e gateEntry) bool {
		if e.same(run, seqBase, taskIx) {
			freed = true
			return true
		}
		return false
	}
	g.Holders = slices.DeleteFunc(g.Holders, match)
	g.Queue = slices.DeleteFunc(g.Queue, match)
	g.pruneSupersedes(func(r string, sb int64, ix int) bool { return r == run && sb == seqBase && ix == taskIx })
	g.addTomb(gateTomb{Key: slotTombKey(run, seqBase, taskIx), Until: now.Add(g.Tunables.tombstoneLife()), N: n}, now)
	return freed
}

// checkOrdinals refuses a state whose entries or tombstones carry an
// ordinal this gate's modulus cannot hold: a carry the gate could only
// misorder (decision D11).
func (g *gateState) checkOrdinals() error {
	bad := func(n int64) bool { return n < 0 || (n > 0 && n >= g.Tunables.OrdinalModulus) }
	for _, e := range slices.Concat(g.Holders, g.Queue) {
		if bad(e.N) {
			return fmt.Errorf("a gate's carried entry of run %s has ordinal %d; its modulus is %d", e.Run, e.N, g.Tunables.OrdinalModulus)
		}
	}
	for _, t := range g.Tombstones {
		if bad(t.N) {
			return fmt.Errorf("a gate's carried tombstone %s has ordinal %d; its modulus is %d", t.Key, t.N, g.Tunables.OrdinalModulus)
		}
	}
	return nil
}

// releaseAll removes every entry of run whose seq_base is below below, and
// writes or raises the run's tombstone, keeping the largest below.
func (g *gateState) releaseAll(run string, below int64, now time.Time) {
	drop := func(e gateEntry) bool { return e.Run == run && e.SeqBase < below }
	g.Holders = slices.DeleteFunc(g.Holders, drop)
	g.Queue = slices.DeleteFunc(g.Queue, drop)
	g.pruneSupersedes(func(r string, sb int64, _ int) bool { return r == run && sb < below })
	key := runTombKey(run)
	if i := slices.IndexFunc(g.Tombstones, func(t gateTomb) bool { return t.RunLevel && t.Key == key && now.Before(t.Until) }); i >= 0 {
		below = max(below, g.Tombstones[i].Below)
	}
	g.addTomb(gateTomb{Key: key, RunLevel: true, Below: below, Until: now.Add(g.Tunables.tombstoneLife())}, now)
}

// addTomb writes t in place of any tombstone of the same identity, dropping
// expired ones first and then the oldest while over max_tombstones;
// evicting a live one degrades the fence until it would have expired
// (§5.1.4).
func (g *gateState) addTomb(t gateTomb, now time.Time) {
	g.Tombstones = slices.DeleteFunc(g.Tombstones, func(o gateTomb) bool {
		if !now.Before(o.Until) {
			return true
		}
		if o.Key == t.Key && o.RunLevel == t.RunLevel {
			// One tombstone per identity, whose fenced ordinal only moves
			// forward.
			if g.Tunables.ordinalNewer(o.N, t.N) {
				t.N = o.N
			}
			return true
		}
		return false
	})
	g.Tombstones = append(g.Tombstones, t)
	for len(g.Tombstones) > g.Tunables.MaxTombstones {
		evicted := g.Tombstones[0]
		g.Tombstones = g.Tombstones[1:]
		if evicted.Until.After(g.FenceDegradedUntil) {
			g.FenceDegradedUntil = evicted.Until
		}
	}
}

// empty reports nothing held or queued.
func (g *gateState) empty() bool {
	return len(g.Holders) == 0 && len(g.Queue) == 0 && len(g.Supersedes) == 0
}

// dropSupersede forgets a supersede once delivered, or found not to apply.
func (g *gateState) dropSupersede(s gateSupersede) {
	g.Supersedes = slices.DeleteFunc(g.Supersedes, func(o gateSupersede) bool { return o == s })
}

// phaseNow is the phase the gate's attribute should say.
func (g *gateState) phaseNow() string {
	if g.empty() {
		return gatePhaseLingering
	}
	return gatePhaseActive
}

// dropExpiredQueued removes queued entries whose wait_until has passed
// (§5.1.5); their runs learn it from their own deadline, not from the gate.
// It returns what it removed, by limit.
func (g *gateState) dropExpiredQueued(now time.Time) map[gateReclaimKey]int {
	var dropped map[gateReclaimKey]int
	g.Queue = slices.DeleteFunc(g.Queue, func(e gateEntry) bool {
		if e.WaitUntil.IsZero() || now.Before(e.WaitUntil) {
			return false
		}
		if dropped == nil {
			dropped = map[gateReclaimKey]int{}
		}
		dropped[gateReclaimKey{gateLabel(g, e.LabelIx), gateReclaimExpired}]++
		return true
	})
	return dropped
}

// gatePassEvents is what one check pass costs a gate's history (§5.1.10),
// the marker of its report included:
// the boot refuses a continuation threshold below four of them.
const gatePassEvents = 13

// gateWorstRunIDBytes and gateWorstLabelBytes size the worst-case carry and
// are what the acquire validator holds a run id and a template to: a run id
// at its longest (a new one is 30 bytes, child runs included; one an earlier
// release minted, ork-{timestamp}-{sequence}, a little more) and a declared
// template's JSON encoding at its longest, escapes included.
const (
	gateWorstRunIDBytes = 48
	gateWorstLabelBytes = 512
)

// Check is the boot's refusal of tunables a gate could not run on (§5.1.8,
// §5.1.9, G13), each naming its setting: a bound below one, a threshold a
// pass would cross, a linger within a tombstone's life (a clean start would
// then grant past a live fence), and a worst-case carry over the bound.
func (t GateTunables) Check() error {
	for _, c := range []struct {
		name string
		v    int
	}{
		{"max_entries", t.MaxEntries}, {"max_tombstones", t.MaxTombstones}, {"max_labels", t.MaxLabels},
		{"verify_parallel", t.VerifyParallel}, {"verify_batch", t.VerifyBatch}, {"task_confirm_batch", t.TaskConfirmBatch},
		{"supersede_batch", t.SupersedeBatch},
	} {
		if c.v < 1 {
			return fmt.Errorf("engine.concurrency.%s is %d; it must be at least 1", c.name, c.v)
		}
	}
	durations := map[string]time.Duration{
		"acquire_timeout": t.AcquireTimeout, "clock_grace": t.ClockGrace, "tombstone_margin": t.TombstoneMargin,
		"verify_min_age": t.VerifyMinAge, "verify_debounce": t.VerifyDebounce, "verify_await": t.VerifyAwait,
		"verify_timeout": t.VerifyTimeout, "task_ack_grace": t.TaskAckGrace, "stalled_after": t.StalledAfter,
		"holder_sweep_interval": t.HolderSweepInterval, "grant_backoff_min": t.GrantBackoffMin,
		"grant_backoff_max": t.GrantBackoffMax, "rebuild_page_timeout": t.RebuildPageTimeout,
		"rebuild_settle": t.RebuildSettle, "rebuild_backoff_min": t.RebuildBackoffMin,
		"rebuild_backoff_max": t.RebuildBackoffMax, "rebuild_timeout": t.RebuildTimeout,
		"freeze_timeout": t.FreezeTimeout, "reset_audit_window": t.ResetWindow, "record_timeout": t.RecordTimeout, "drain_margin": t.DrainMargin, "gate_linger": t.Linger,
	}
	for _, name := range slices.Sorted(maps.Keys(durations)) {
		if v := durations[name]; v <= 0 {
			return fmt.Errorf("engine.concurrency.%s is %s; it must be above zero", name, v)
		}
	}
	switch {
	case t.GrantBackoffMax < t.GrantBackoffMin:
		return fmt.Errorf("engine.concurrency.grant_backoff_max (%s) is below grant_backoff_min (%s)", t.GrantBackoffMax, t.GrantBackoffMin)
	case t.RebuildBackoffMax < t.RebuildBackoffMin:
		return fmt.Errorf("engine.concurrency.rebuild_backoff_max (%s) is below rebuild_backoff_min (%s)", t.RebuildBackoffMax, t.RebuildBackoffMin)
	case t.ContinueEvents < 4*gatePassEvents:
		return fmt.Errorf("engine.concurrency.gate_continue_events is %d; it must be at least %d, four check passes", t.ContinueEvents, 4*gatePassEvents)
	case t.ContinueUpdates < 4:
		return fmt.Errorf("engine.concurrency.gate_continue_updates is %d; it must be at least 4", t.ContinueUpdates)
	case t.OrdinalModulus < 2 || t.OrdinalModulus > gateOrdinalWire || t.OrdinalModulus%2 != 0:
		return fmt.Errorf("the gate's ordinal modulus is %d; it must be even, from 2 to %d", t.OrdinalModulus, gateOrdinalWire)
	case t.ResetWindow <= t.FreezeTimeout+2*resetClockAhead:
		return fmt.Errorf("engine.concurrency.reset_audit_window (%s) must be above freeze_timeout and ten minutes (%s): "+
			"a reset could otherwise be too old before it was made", t.ResetWindow, t.FreezeTimeout+2*resetClockAhead)
	case t.Linger <= t.tombstoneLife():
		return fmt.Errorf("engine.concurrency.gate_linger (%s) must be above acquire_timeout + clock_grace + tombstone_margin (%s): "+
			"a gate closed sooner could reopen clean while a release's fence still stands", t.Linger, t.tombstoneLife())
	}
	size, err := worstCaseGateBytes(t)
	if err != nil {
		return err
	}
	if size > gateCarryBound {
		return fmt.Errorf("a gate full at these settings would carry %d bytes, above the %d-byte bound: "+
			"lower engine.concurrency.max_entries, max_tombstones or max_labels", size, gateCarryBound)
	}
	return nil
}

// worstCaseGateBytes is the encoded size of a gate full at every bound of t:
// max_entries entries with the longest run ids, max_tombstones tombstones and
// max_labels labels at their longest.
//
// It encodes a gate with one of each and multiplies, never building the
// whole state, so a setting far too large is refused rather than allocated.
func worstCaseGateBytes(t GateTunables) (int, error) {
	one := t
	one.MaxEntries, one.MaxTombstones, one.MaxLabels = 1, 1, 1
	base, err := stablejson.Marshal(worstCaseGateState(one))
	if err != nil {
		return 0, fmt.Errorf("encode the worst-case gate state: %w", err)
	}
	g := worstCaseGateState(one)
	entry, err := stablejson.Marshal(g.Holders[0])
	if err != nil {
		return 0, fmt.Errorf("encode the worst-case gate entry: %w", err)
	}
	entryOrSupersede := len(entry)
	tomb, err := stablejson.Marshal(g.Tombstones[0])
	if err != nil {
		return 0, fmt.Errorf("encode the worst-case gate tombstone: %w", err)
	}
	label, err := stablejson.Marshal(g.Labels[0])
	if err != nil {
		return 0, fmt.Errorf("encode the worst-case gate label: %w", err)
	}
	supersede, err := stablejson.Marshal(g.Supersedes[0])
	if err != nil {
		return 0, fmt.Errorf("encode the worst-case gate supersede: %w", err)
	}
	// Entries and supersedes share max_entries: the larger of the two
	// stands for each further one.
	entryOrSupersede = max(entryOrSupersede, len(supersede))
	// Each further element adds itself and a comma; the one queued entry
	// of the base state stands for a queue that may be empty.
	extra := func(n, size int) int64 { return int64(max(0, n-1)) * int64(size+1) }
	total := int64(len(base)) + extra(t.MaxEntries, entryOrSupersede) + extra(t.MaxTombstones, len(tomb)) + extra(t.MaxLabels, len(label))
	if total > 1<<31 {
		return 1 << 31, nil
	}
	return int(total), nil
}

// worstCaseGateState is a gate full at every bound of t, every field set.
func worstCaseGateState(t GateTunables) gateState {
	at := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	runID := strings.Repeat("r", gateWorstRunIDBytes)
	// The label is sized by its encoding, so it is measured with characters
	// JSON escapes: the validator holds a template's encoding to this bound.
	reset := gateReset{ID: strings.Repeat("x", ResetRequestIDMax), IssuedAt: at, Body: strings.Repeat("x", resetBodyMax), Done: true}
	g := gateState{Tunables: t, Seq: 1 << 62, Epoch: 1 << 62, Phase: gatePhaseActive,
		FenceDegradedUntil: at, LastPassAt: at, FrozenUntil: at, Frozen: reset, Resets: slices.Repeat([]gateReset{reset}, gateResetMemory), ResetsUnknownUntil: at,
		ResetID: reset.ID, ResetAt: at, ResetHeldUntil: at,
		Rebuild: gateRebuild{State: gateRebuildSettling, Since: at, Attempts: 1 << 30}}
	for range t.MaxLabels {
		g.Labels = append(g.Labels, strings.Repeat("<", gateWorstLabelBytes/len(`\u003c`)))
	}
	full := gateEntry{Run: runID, TaskIx: 1 << 20, SeqBase: 1 << 62, Limit: 1 << 30, Strategy: gateStrategyCancelOldest,
		Proto: gateProto, LabelIx: t.MaxLabels, ArrivedAt: at, Seq: 1 << 62, WaitUntil: at, GrantedAt: at,
		VerifyPending: true, Adopted: true, GrantPending: true, MissingSince: at, Stalled: true, N: gateOrdinalWire - 1,
		Targeted: true, Superseding: true}
	g.Holders = append(g.Holders, full)
	for range max(1, t.MaxEntries-1) {
		g.Queue = append(g.Queue, full)
	}
	for range max(1, t.MaxEntries-len(g.Queue)-1) {
		g.Supersedes = append(g.Supersedes, gateSupersede{Run: runID, SeqBase: 1 << 62, TaskIx: 1 << 20, Seq: 1 << 62, N: gateOrdinalWire - 1,
			SupersededBy: runID, Strategy: gateStrategyCancelOldest})
	}
	for range t.MaxTombstones {
		g.Tombstones = append(g.Tombstones, gateTomb{Key: strings.Repeat("k", 16), RunLevel: true, Below: 1 << 62, Until: at, RemovedBy: runID, N: gateOrdinalWire - 1})
	}
	g.Draining = true
	return g
}

// gateEncodedLen is how many bytes s takes inside a JSON string, escapes
// included and its quotes not.
func gateEncodedLen(s string) int {
	b, err := stablejson.Marshal(s)
	if err != nil {
		return len(s) * 6
	}
	return len(b) - 2
}

// gateArrival is the instant an entry arrives, as the gate records it and
// answers it: to the millisecond its carry keeps, so the line's order is the
// same before and after a continue-as-new and in every run's own record.
func gateArrival(now time.Time) time.Time { return now.Truncate(time.Millisecond) }

// gateOrdinalNotReplacing makes a holder's newer ordinal read as its own
// entry, as a gate that predates ordinals did. It is false in every build
// and set only by TestGateOrdinalHistory_CatchesAGateThatDoesNotReplace,
// which flips it to prove the committed ordinal fixture sees the
// replacement's commands: sleepTimerAfterEmit's precedent.
var gateOrdinalNotReplacing = false
