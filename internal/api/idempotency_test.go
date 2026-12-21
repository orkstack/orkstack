package api_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"go.temporal.io/api/serviceerror"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// claimKeyIn is the coordinate one idempotency key occupies at the claim
// authority where a key is shared (api.sharedClaimKey): the caller's key,
// scoped by the namespace the submission resolved to. Two tenants use the same
// words for their own submissions, so the key alone names no single run.
//
// Every replica below submits without naming a namespace, which resolves to
// the default one. A binding another replica made is therefore written under
// that coordinate: writing it under the bare key would bind something the
// service never asks about, and the test would pass while proving nothing.
func claimKeyIn(namespace, key string) string {
	return namespace + "/" + key
}

// sharedClaimer stands in for the cluster: one binding per key, visible to
// every Service wired to it. Two Services sharing one of these are two engine
// replicas sharing one Temporal namespace.
type sharedClaimer struct {
	mu       sync.Mutex
	claims   map[string]engine.Claim
	proposed int
	rebinds  []string
	err      error

	// lookupErr fails every Lookup; claimFailures fails that many Claims,
	// each after binding the candidate when claimFailuresLand is set (an
	// answer lost after the claim landed); claimedAt is what ClaimedAt
	// reports, now when zero.
	lookupErr         error
	lookupErrAt       map[string]error // fails the Lookup of one coordinate
	claimFailures     int
	claimFailuresLand bool
	claimedAt         time.Time
	claimedAtErr      error
	// lifeOf, when set, is ClaimLifeOf's answer for a bound key; nil gives a
	// claim an hour long that is not near its end.
	lifeOf func(key string, at time.Time) (claimedAt, earliestFree, freeBy time.Time, err error)

	// moveFirst, when set, is a move another submission makes just before
	// this one's Rebind: the key goes there, and this Rebind loses.
	moveFirst *engine.Claim

	// cluster is the run ids the replicas sharing this claimer have
	// started: the cluster they share, as the claimer stands for its
	// claims.
	cluster fakeCluster

	initOnce    sync.Once
	mem         *api.TestMemoryClaimer
	headStore   *artifacts.ClaimHeadStore
	cas         *artifacts.MemoryCAS
	workflowKey map[string]string
}

func newSharedClaimer() *sharedClaimer {
	return &sharedClaimer{claims: map[string]engine.Claim{}}
}

func (c *sharedClaimer) init() {
	c.initOnce.Do(func() {
		c.mem = api.NewTestMemoryClaimer()
		c.cas = artifacts.NewMemoryCAS()
		c.headStore = artifacts.NewClaimHeadStoreOn(c.cas)
		key, err := artifacts.ClaimProtocolKey(task.DefaultDeploymentName, task.DefaultNamespace)
		if err == nil {
			_, _ = c.headStore.PutProtocol(context.Background(), key, &artifacts.ClaimProtocol{
				FormatVersion: artifacts.ClaimProtocolFormatVersion,
				MinProtocol:   artifacts.ClaimProtocolMin,
				State:         artifacts.ClaimProtocolStateActive,
			}, artifacts.PutConditions{IfAbsent: true})
		}
	})
}

// ClaimHeadStore shares the test claim head store across replicas wired to
// this claimer, as production shares the bucket's.
func (c *sharedClaimer) ClaimHeadStore() *artifacts.ClaimHeadStore {
	c.init()
	return c.headStore
}

// setHeadPrefixFailure makes reads and writes of claim heads fail with err
// while the protocol record stays readable, standing for a store policy that
// denies the head prefix.
func (c *sharedClaimer) setHeadPrefixFailure(err error) {
	c.init()
	c.cas.SetPrefixFailure(artifacts.IdempotencyPrefix+"/keys/", err)
}

// bindCoord splits a bind key (a shared coordinate "ns/key", or a caller's
// owned coordinate JSON) into its shared coordinate and slot name, so a seed
// lands on the same head and slot a real submission would use.
func bindCoord(key string) (coord, slot string) {
	if strings.HasPrefix(key, "{") {
		var oc struct {
			V         int    `json:"v"`
			Namespace string `json:"namespace"`
			Principal string `json:"principal,omitempty"`
			Trigger   string `json:"trigger,omitempty"`
			Key       string `json:"key"`
		}
		if err := json.Unmarshal([]byte(key), &oc); err == nil && oc.Namespace != "" && oc.Key != "" {
			sum := sha256.Sum256([]byte(key))
			if s := artifacts.ClaimSlotOwner(hex.EncodeToString(sum[:])); s != "" {
				return oc.Namespace + "/" + oc.Key, s
			}
		}
	}
	return key, artifacts.ClaimSlotShared
}

func (c *sharedClaimer) StartClaimHead(ctx context.Context, workflowID string, in engine.ClaimWorkflowInput, candidate engine.Claim) (string, engine.Claim, error) {
	c.init()
	c.mu.Lock()
	if c.claimFailures > 0 {
		c.claimFailures--
		land := c.claimFailuresLand
		c.mu.Unlock()
		if land {
			_, binding, err := c.mem.StartClaimHead(ctx, workflowID, in, candidate)
			if err == nil {
				c.mu.Lock()
				c.claims[in.Key] = binding
				c.mu.Unlock()
			}
		}
		return "", engine.Claim{}, errors.New("claim answer lost")
	}
	err := c.err
	c.mu.Unlock()
	if err != nil {
		return "", engine.Claim{}, err
	}
	exec, binding, err := c.mem.StartClaimHead(ctx, workflowID, in, candidate)
	if err == nil {
		c.mu.Lock()
		c.proposed++
		c.claims[in.Key] = binding
		if c.workflowKey == nil {
			c.workflowKey = map[string]string{}
		}
		c.workflowKey[workflowID] = in.Key
		c.mu.Unlock()
	}
	return exec, binding, err
}

func (c *sharedClaimer) DescribeClaimHead(ctx context.Context, workflowID, execution string) (engine.ClaimDescription, error) {
	c.init()
	return c.mem.DescribeClaimHead(ctx, workflowID, execution)
}

func (c *sharedClaimer) QueryClaimBinding(ctx context.Context, workflowID, execution string) (engine.Claim, error) {
	c.init()
	return c.mem.QueryClaimBinding(ctx, workflowID, execution)
}

func (c *sharedClaimer) QueryClaimLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error) {
	c.init()
	return c.mem.QueryClaimLife(ctx, workflowID, execution)
}

func (c *sharedClaimer) AttachClaimHead(ctx context.Context, workflowID, execution, token string) error {
	c.init()
	return c.mem.AttachClaimHead(ctx, workflowID, execution, token)
}

func (c *sharedClaimer) AdmitClaimStart(ctx context.Context, workflowID, execution, runID, attemptToken string) (engine.AdmitStartResult, error) {
	c.init()
	return c.mem.AdmitClaimStart(ctx, workflowID, execution, runID, attemptToken)
}

func (c *sharedClaimer) ConfirmClaimStarted(ctx context.Context, workflowID, execution, runID string) error {
	c.init()
	return c.mem.ConfirmClaimStarted(ctx, workflowID, execution, runID)
}

func (c *sharedClaimer) RefuseClaimStart(ctx context.Context, workflowID, execution, runID, attemptToken string) error {
	c.init()
	return c.mem.RefuseClaimStart(ctx, workflowID, execution, runID, attemptToken)
}

func (c *sharedClaimer) RebindClaimHead(ctx context.Context, workflowID, execution string, next engine.Claim, supersedes string) error {
	c.init()
	c.mu.Lock()
	key := c.workflowKey[workflowID]
	move := c.moveFirst
	c.moveFirst = nil
	c.mu.Unlock()
	moved := move != nil
	if moved {
		next = *move
	}
	if err := c.mem.RebindClaimHead(ctx, workflowID, execution, next, supersedes); err != nil {
		return err
	}
	if moved && key != "" {
		// Stand for another submission moving the head slot to its own run
		// with the same claim execution: the API's next CAS loses and it
		// re-reads, finding the moved slot accepted for the key.
		coord, _ := bindCoord(key)
		digest, err := artifacts.ClaimHeadDigest(task.DefaultDeploymentName, task.DefaultNamespace, artifacts.DefaultNamespaceID, coord)
		if err == nil {
			headKey, kerr := artifacts.ClaimHeadKeyFromDigest(digest)
			if kerr == nil {
				head, etag, gerr := c.headStore.GetHead(ctx, headKey)
				if gerr == nil {
					updated := artifacts.NormalizeClaimHead(head)
					for i := range updated.Slots {
						s := &updated.Slots[i]
						if s.ClaimWorkflowID == workflowID && s.ClaimExecution == execution {
							s.RunID = next.RunID
							s.Fingerprint = next.Fingerprint
							s.BindingState = artifacts.ClaimBindingSynced
						}
					}
					_, _ = c.headStore.PutHead(ctx, headKey, updated, artifacts.PutConditions{IfMatch: etag})
				}
			}
		}
	}
	c.mu.Lock()
	if key == "" {
		for k, b := range c.claims {
			if b.Execution == execution {
				key = k
				break
			}
		}
	}
	c.rebinds = append(c.rebinds, fmt.Sprintf("%s:%s->%s", key, supersedes, next.RunID))
	if key != "" {
		next.Execution = execution
		c.claims[key] = next
	}
	c.mu.Unlock()
	return nil
}

func (c *sharedClaimer) AbandonClaimHead(ctx context.Context, workflowID, execution string) error {
	c.init()
	return c.mem.AbandonClaimHead(ctx, workflowID, execution)
}

func (c *sharedClaimer) ClaimHeadLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error) {
	c.init()
	life, err := c.mem.ClaimHeadLife(ctx, workflowID, execution)
	if err != nil && !errors.Is(err, engine.ErrClaimReset) {
		return life, err
	}
	c.mu.Lock()
	claimedAt := c.claimedAt
	lifeOf := c.lifeOf
	key := c.workflowKey[workflowID]
	c.mu.Unlock()
	if !claimedAt.IsZero() && err == nil {
		life.ClaimedAt = claimedAt
		if life.AttachedAt != nil {
			life.EarliestFree = life.AttachedAt.Add(life.TTL)
			life.FreeBy = life.AttachedAt.Add(life.TTL + life.ClaimGrace)
		}
	}
	if lifeOf != nil && key != "" {
		if life.ClaimedAt.IsZero() && life.AttachedAt != nil {
			life.ClaimedAt = *life.AttachedAt
		}
		claimAt := life.ClaimedAt
		if claimAt.IsZero() {
			claimAt = time.Now()
		}
		ca, ef, fb, lerr := lifeOf(key, claimAt)
		if lerr != nil {
			return engine.ClaimLife{}, lerr
		}
		life.ClaimedAt, life.EarliestFree, life.FreeBy = ca, ef, fb
	}
	return life, err
}

func (c *sharedClaimer) Lookup(_ context.Context, key string) (engine.Claim, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lookupErr != nil {
		return engine.Claim{}, false, c.lookupErr
	}
	if err := c.lookupErrAt[key]; err != nil {
		return engine.Claim{}, false, err
	}
	held, seen := c.claims[key]
	return held, seen, nil
}

func (c *sharedClaimer) Claim(
	_ context.Context,
	key string,
	candidate engine.Claim,
) (engine.Claim, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.claimFailures > 0 {
		c.claimFailures--
		if c.claimFailuresLand {
			if _, seen := c.claims[key]; !seen {
				c.claims[key] = candidate
			}
		}
		return engine.Claim{}, errors.New("claim answer lost")
	}
	if c.err != nil {
		return engine.Claim{}, c.err
	}
	c.proposed++
	if existing, seen := c.claims[key]; seen {
		return existing, nil
	}
	if candidate.Execution == "" {
		candidate.Execution = "claim-exec-" + candidate.RunID
	}
	c.claims[key] = candidate
	return candidate, nil
}

func (c *sharedClaimer) ClaimedAt(_ context.Context, key, _ string) (time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.claimedAtErr != nil {
		return time.Time{}, c.claimedAtErr
	}
	if _, seen := c.claims[key]; !seen {
		return time.Time{}, engine.ErrClaimEnded
	}
	if c.claimedAt.IsZero() {
		return time.Now(), nil
	}
	return c.claimedAt, nil
}

func (c *sharedClaimer) ClaimLifeOf(_ context.Context, key, _ string) (time.Time, time.Time, time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, seen := c.claims[key]; !seen {
		return time.Time{}, time.Time{}, time.Time{}, engine.ErrClaimEnded
	}
	at := c.claimedAt
	if at.IsZero() {
		at = time.Now()
	}
	if c.lifeOf != nil {
		return c.lifeOf(key, at)
	}
	return at, at.Add(engine.DefaultClaimTTL), at.Add(engine.DefaultClaimTTL + 5*time.Minute), nil
}

func (c *sharedClaimer) Rebind(
	_ context.Context,
	key string,
	next engine.Claim,
	supersedes string,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rebinds = append(c.rebinds, fmt.Sprintf("%s:%s->%s", key, supersedes, next.RunID))
	if c.moveFirst != nil {
		c.claims[key] = *c.moveFirst
		c.moveFirst = nil
	}
	if current, seen := c.claims[key]; seen && current.RunID != supersedes {
		return fmt.Errorf("rebind idempotency key to run %s: the key names run %s", next.RunID, current.RunID)
	}
	c.claims[key] = next
	return nil
}

// bind writes a claim directly, standing for a binding another replica made:
// an attached shared claim execution and its head slot with no fingerprint
// (v0.3.0's legacy shape).
func (c *sharedClaimer) bind(key string, run *orkstackv1.Run) {
	c.bindWithFingerprint(key, run, "")
}

// bindWithFingerprint writes a binding with an explicit fingerprint.
func (c *sharedClaimer) bindWithFingerprint(key string, run *orkstackv1.Run, fingerprint string) {
	c.init()
	ctx := context.Background()
	snapshot, err := proto.Marshal(run)
	if err != nil {
		panic(err)
	}
	coord, slotName := bindCoord(key)
	digest, err := artifacts.ClaimHeadDigest(task.DefaultDeploymentName, task.DefaultNamespace, artifacts.DefaultNamespaceID, coord)
	if err != nil {
		panic(err)
	}
	headKey, err := artifacts.ClaimHeadKeyFromDigest(digest)
	if err != nil {
		panic(err)
	}
	token := "bind-" + run.GetId()
	workflowID := engine.ClaimHeadWorkflowID(digest, slotName, token)
	candidate := engine.Claim{RunID: run.GetId(), Snapshot: snapshot, Fingerprint: fingerprint}
	execution, binding, err := c.mem.StartClaimHead(ctx, workflowID, engine.ClaimWorkflowInput{
		Key: coord, Token: token, TTL: engine.DefaultClaimTTL, Protocol: engine.ClaimHeadProtocol,
	}, candidate)
	if err != nil {
		panic(err)
	}
	if err := c.mem.AttachClaimHead(ctx, workflowID, execution, token); err != nil {
		panic(err)
	}
	binding.Execution = execution
	c.mu.Lock()
	c.claims[key] = binding
	c.claims[coord] = binding
	if c.workflowKey == nil {
		c.workflowKey = map[string]string{}
	}
	c.workflowKey[workflowID] = coord
	c.mu.Unlock()
	identity := artifacts.ClaimIdentity{OrkflowName: run.GetOrkflowName(), OrkflowVersion: run.GetOrkflowVersion()}
	if origin := run.GetOrigin(); origin != nil {
		identity.OriginKind = artifacts.OriginWord(origin.GetKind())
		identity.OriginID = origin.GetId()
	}
	if ts := run.GetCreatedAt(); ts != nil && ts.IsValid() {
		at := ts.AsTime().UTC()
		identity.CreatedAt = &at
	}
	head, etag, err := c.headStore.GetHead(ctx, headKey)
	exists := err == nil
	if err != nil && !errors.Is(err, artifacts.ErrNotFound) {
		panic(err)
	}
	if !exists {
		head = &artifacts.ClaimHead{FormatVersion: artifacts.ClaimHeadFormatVersion, State: artifacts.ClaimHeadStateActive, Slots: []artifacts.ClaimSlot{}}
	}
	next := artifacts.NormalizeClaimHead(head)
	slot := artifacts.ClaimSlot{
		Slot: slotName, Token: token, ClaimWorkflowID: workflowID,
		ClaimExecution: execution, RunID: run.GetId(), BindingState: artifacts.ClaimBindingSynced,
		Legacy: fingerprint == "", Fingerprint: fingerprint, Identity: identity, SlotState: artifacts.ClaimSlotStateActive,
	}
	replaced := false
	for i := range next.Slots {
		if next.Slots[i].Slot == slotName {
			next.Slots[i] = slot
			replaced = true
		}
	}
	if !replaced {
		next.Slots = append(next.Slots, slot)
	}
	cond := artifacts.PutConditions{}
	if exists {
		cond.IfMatch = etag
	} else {
		cond.IfAbsent = true
	}
	if _, err := c.headStore.PutHead(ctx, headKey, next, cond); err != nil {
		panic(err)
	}
}

// clearPendingStarts refuses every unresolved per-attempt start token of a
// key's active claim execution, leaving an attached claim with no pending
// starts (a definite start refusal or a crash after Attach and before
// AdmitStart). Tests of age, hold and source answers use it to stand for an
// unstarted claimed run without an unresolved start attempt.
func (c *sharedClaimer) clearPendingStarts(key string) {
	c.init()
	ctx := context.Background()
	coord, _ := bindCoord(key)
	digest, err := artifacts.ClaimHeadDigest(task.DefaultDeploymentName, task.DefaultNamespace, artifacts.DefaultNamespaceID, coord)
	if err != nil {
		panic(err)
	}
	headKey, err := artifacts.ClaimHeadKeyFromDigest(digest)
	if err != nil {
		panic(err)
	}
	head, _, err := c.headStore.GetHead(ctx, headKey)
	if err != nil {
		return
	}
	for _, slot := range head.Slots {
		life, err := c.mem.QueryClaimLife(ctx, slot.ClaimWorkflowID, slot.ClaimExecution)
		if err != nil {
			continue
		}
		for _, token := range life.PendingStarts {
			_ = c.mem.RefuseClaimStart(ctx, slot.ClaimWorkflowID, slot.ClaimExecution, slot.RunID, token)
		}
	}
}

// release removes a key's shared head slot as the workflow's normal release
// activity would, so a test can move past a claim's life and reuse its key.
func (c *sharedClaimer) release(key string) {
	c.init()
	ctx := context.Background()
	coord, _ := bindCoord(key)
	digest, err := artifacts.ClaimHeadDigest(task.DefaultDeploymentName, task.DefaultNamespace, artifacts.DefaultNamespaceID, coord)
	if err != nil {
		panic(err)
	}
	headKey, err := artifacts.ClaimHeadKeyFromDigest(digest)
	if err != nil {
		panic(err)
	}
	head, etag, err := c.headStore.GetHead(ctx, headKey)
	if err != nil {
		return
	}
	next := artifacts.NormalizeClaimHead(head)
	next.Slots = []artifacts.ClaimSlot{}
	if _, err := c.headStore.PutHead(ctx, headKey, next, artifacts.PutConditions{IfMatch: etag}); err != nil {
		panic(err)
	}
}

func (c *sharedClaimer) counts() (proposed int, rebinds []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.proposed, append([]string(nil), c.rebinds...)
}

// replica builds one engine replica: its own read model and starter, sharing
// whatever claimer and archive it is given.
type replica struct {
	svc     *api.Service
	runs    *engine.RunStore
	starter *fakeStarter
}

func newReplica(
	t *testing.T,
	claimer api.IdempotencyClaimer,
	archive api.RunArchive,
	starter *fakeStarter,
) *replica {
	t.Helper()
	if shared, ok := claimer.(*sharedClaimer); ok && starter.cluster == nil {
		starter.cluster = &shared.cluster
	}
	runs := engine.NewRunStore()
	svc := api.NewService(api.Config{
		Orkflows:     engine.NewMemoryOrkflowStore(),
		Runs:         runs,
		Bus:          engine.NewEventBus(),
		Starter:      starter,
		Archive:      archive,
		Idempotency:  claimer,
		Capabilities: &fakeCapabilities{},
		Incarnations: testIncarnationStore(t),
	})
	if _, err := svc.ApplyOrkflow(context.Background(),
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	return &replica{svc: svc, runs: runs, starter: starter}
}

func (r *replica) submit(t *testing.T, key string) (*orkstackv1.Run, error) {
	t.Helper()
	resp, err := r.svc.SubmitRun(context.Background(),
		connect.NewRequest(&orkstackv1.SubmitRunRequest{
			OrkflowName:    "hello_ork",
			IdempotencyKey: key,
		}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetRun(), nil
}

// TestSubmitRun_TwoReplicasSharingAClaimerConverseOnOneRun is the headline
// property at the unit level, and the shape the two-engine integration test proves
// against a real cluster: two Services with nothing in common but the claimer
// — separate run stores, separate buses, separate starters — must still answer
// one key with one run.
func TestSubmitRun_TwoReplicasSharingAClaimerConverseOnOneRun(t *testing.T) {
	claimer := newSharedClaimer()
	a := newReplica(t, claimer, nil, &fakeStarter{})
	b := newReplica(t, claimer, nil, &fakeStarter{})

	first, err := a.submit(t, "order-42")
	must.OKf(t, err, "submit on A")
	second, err := b.submit(t, "order-42")
	must.OKf(t, err, "submit on B")

	if first.GetId() != second.GetId() {
		t.Fatalf("one key produced two runs: A %q, B %q", first.GetId(), second.GetId())
	}
	if started := b.starter.startedRuns(); len(started) != 0 {
		t.Errorf("replica B started %v; the key was already claimed", started)
	}
	if started := a.starter.startedRuns(); len(started) != 1 {
		t.Errorf("replica A started %v, want exactly one run", started)
	}
	// B never saw the run, so its answer can only have come from the claim.
	if _, local := b.runs.Get(first.GetId()); local {
		t.Fatal("replica B's read model holds the run; the test proves nothing")
	}
}

// TestSubmitRun_LosingReplicaReportsTheWinnersRunNotItsOwnRequest: the loser
// discards its candidate, so everything it reports has to describe the run
// that exists. Rebuilding a plausible run from its own request would be a
// different orkflow version under the winner's id.
func TestSubmitRun_LosingReplicaReportsTheWinnersRunNotItsOwnRequest(t *testing.T) {
	claimer := newSharedClaimer()
	winner := &orkstackv1.Run{
		Id:             "ork-1-1",
		OrkflowName:    "hello_ork",
		OrkflowVersion: "9.9.9-claimed-elsewhere",
		Status:         orkstackv1.Status_STATUS_PENDING,
	}
	claimer.bind(claimKeyIn(artifacts.DefaultNamespace, "order-42"), winner)

	loser := newReplica(t, claimer, nil, &fakeStarter{})
	got, err := loser.submit(t, "order-42")
	must.OKf(t, err, "submit")

	if got.GetId() != winner.GetId() {
		t.Errorf("run id = %q, want the claimed %q", got.GetId(), winner.GetId())
	}
	if got.GetOrkflowVersion() != winner.GetOrkflowVersion() {
		t.Errorf("run version = %q, want the winner's %q: the loser described its own request",
			got.GetOrkflowVersion(), winner.GetOrkflowVersion())
	}
	if started := loser.starter.startedRuns(); len(started) != 0 {
		t.Errorf("the loser started %v", started)
	}
}

// TestSubmitRun_FailedStartStaysDeduplicatedToItsFailedRun: a start the
// cluster refused is recorded in the archive, so a repeat submission is told
// the run that failed rather than being allowed to start a second one.
func TestSubmitRun_FailedStartStaysDeduplicatedToItsFailedRun(t *testing.T) {
	claimer := newSharedClaimer()
	starter := &fakeStarter{err: serviceerror.NewFailedPrecondition("temporal refused the start")}
	engineA := newReplica(t, claimer, newArchiver(t), starter)

	if _, err := engineA.submit(t, "order-42"); err == nil {
		t.Fatal("submit succeeded, want the start failure reported")
	}

	repeat, err := engineA.submit(t, "order-42")
	must.OKf(t, err, "repeat submit")
	if repeat.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Errorf("repeat submission reports %s, want the recorded FAILED run", repeat.GetStatus())
	}
	if got := repeat.GetError().GetCode(); got != "RUN_START_FAILED" {
		t.Errorf("repeat submission error code = %q, want RUN_START_FAILED", got)
	}
	// The repeat looked the key up first and minted nothing.
	if proposed, _ := claimer.counts(); proposed != 1 {
		t.Errorf("the claimer saw %d candidates, want 1: a repeat costs a lookup", proposed)
	}
}

// TestSubmitRun_FailedStartStaysDeduplicatedOnAnotherReplica is the same
// property where a process-local map could never reach: the replica that failed the
// start is not the one that receives the repeat. The claim names the run and
// the shared archive holds it, so the second replica reports the same failure
// instead of starting a run the caller already has.
func TestSubmitRun_FailedStartStaysDeduplicatedOnAnotherReplica(t *testing.T) {
	claimer := newSharedClaimer()
	archive := newArchiver(t)
	a := newReplica(t, claimer, archive, &fakeStarter{err: serviceerror.NewFailedPrecondition("temporal is down")})
	b := newReplica(t, claimer, archive, &fakeStarter{})

	if _, err := a.submit(t, "order-42"); err == nil {
		t.Fatal("submit on A succeeded, want the start failure reported")
	}

	got, err := b.submit(t, "order-42")
	must.OKf(t, err, "submit on B")
	if got.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Errorf("replica B reports %s, want the FAILED run replica A recorded", got.GetStatus())
	}
	if started := b.starter.startedRuns(); len(started) != 0 {
		t.Errorf("replica B started %v after a failed start elsewhere", started)
	}
}

// TestSubmitRun_AClaimWhoseWinnerDiedHoldsTheKeyUntilItsTTL pins the ONE case
// the failed-start tests above do not cover, and the liveness price the
// durable claim charges for "never two runs for one key".
//
// A replica can win a claim and die before its StartRun reaches the cluster.
// The claim survives the replica, so the key stays bound to a run that nobody
// will ever execute, and every later submission is answered from the claim's
// own PENDING snapshot — no error, no second run — until the claim workflow
// completes at ORK_IDEMPOTENCY_TTL or an operator terminates it by hand
// (internal/engine/claim.go, docs/DEPLOY.md §5). A process-local map has no
// such window; it also lets two replicas start two runs.
//
// It is written down as a test so the shape of the window cannot drift
// unnoticed: if some later change decided to start a fresh run here, that is
// two runs for one key and the claim's headline property is gone; if it
// decided to fail the submission instead, the runbook's advice would be
// wrong. Both are visible from here.
func TestSubmitRun_AClaimWhoseWinnerDiedHoldsTheKeyUntilItsTTL(t *testing.T) {
	claimer := newSharedClaimer()
	// The binding a dead replica left behind: a PENDING run, in no read model
	// and in no archive, because it never reached Temporal.
	stranded := &orkstackv1.Run{
		Id:          "ork-20260817000000-0001",
		OrkflowName: "hello_ork",
		Status:      orkstackv1.Status_STATUS_PENDING,
	}
	claimer.bind(claimKeyIn(artifacts.DefaultNamespace, "order-42"), stranded)

	survivor := newReplica(t, claimer, newArchiver(t), &fakeStarter{})
	got, err := survivor.submit(t, "order-42")
	must.OKf(t, err, "submit against a stranded claim")

	if got.GetId() != stranded.GetId() {
		t.Errorf("submission answered with run %q, want the claim's stranded run %q: "+
			"a different id means a second run was started for one key",
			got.GetId(), stranded.GetId())
	}
	if got.GetStatus() != orkstackv1.Status_STATUS_PENDING {
		t.Errorf("stranded claim answered %s, want PENDING — the snapshot the winner recorded",
			got.GetStatus())
	}
	if started := survivor.starter.startedRuns(); len(started) != 0 {
		t.Errorf("started %v for a key already bound; the dedupe guarantee is the point of the claim",
			started)
	}

	// The TTL is the only thing that ends the window, so the engine must never
	// hold a claim forever by default. DefaultClaimTTL is what an unset
	// ORK_IDEMPOTENCY_TTL resolves to (cmd/ork, loadConfig).
	if engine.DefaultClaimTTL <= 0 {
		t.Fatalf("DefaultClaimTTL = %v: a non-positive default would strand a crashed "+
			"replica's key for the life of the cluster", engine.DefaultClaimTTL)
	}
}

// TestSubmitRun_AnUnreachableClaimerFailsTheSubmission: without the authority
// there is no way to know whether the key is already bound, and guessing is
// exactly the duplicate the claim exists to prevent. The submission fails
// closed CLUSTER_REFUSED (Internal) and nothing starts.
func TestSubmitRun_AnUnreachableClaimerFailsTheSubmission(t *testing.T) {
	claimer := newSharedClaimer()
	claimer.err = errors.New("temporal frontend unreachable")
	r := newReplica(t, claimer, nil, &fakeStarter{})

	_, err := r.submit(t, "order-42")
	if err == nil {
		t.Fatal("submit succeeded with no reachable claim authority")
	}
	if code := connect.CodeOf(err); code != connect.CodeInternal {
		t.Errorf("code = %v, want Internal (CLUSTER_REFUSED)", code)
	}
	if !strings.Contains(err.Error(), "CLUSTER_REFUSED") {
		t.Errorf("error %q does not name CLUSTER_REFUSED", err)
	}
	if started := r.starter.startedRuns(); len(started) != 0 {
		t.Errorf("started %v without a claim", started)
	}
}

// TestSubmitRun_ReissueMovesTheClaimToTheRunThatStarted keeps the binding
// honest across the reissue retry: when Temporal refuses the claimed run id, the
// key has to follow the id that actually started, and it has to move by
// naming the id it replaces so no other caller can take the binding over.
func TestSubmitRun_ReissueMovesTheClaimToTheRunThatStarted(t *testing.T) {
	claimer := newSharedClaimer()
	starter := &takenIDStarter{rejections: 1}

	// newReplica takes a *fakeStarter; this case needs the rejecting starter,
	// so the Service is built directly.
	runs := engine.NewRunStore()
	svc := api.NewService(api.Config{
		Orkflows:     engine.NewMemoryOrkflowStore(),
		Runs:         runs,
		Bus:          engine.NewEventBus(),
		Starter:      starter,
		Idempotency:  claimer,
		Capabilities: &fakeCapabilities{},
		Incarnations: testIncarnationStore(t),
	})
	if _, err := svc.ApplyOrkflow(context.Background(),
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	submit := func() (*orkstackv1.Run, error) {
		resp, err := svc.SubmitRun(context.Background(),
			connect.NewRequest(&orkstackv1.SubmitRunRequest{
				OrkflowName:    "hello_ork",
				IdempotencyKey: "order-42",
			}))
		if err != nil {
			return nil, err
		}
		return resp.Msg.GetRun(), nil
	}

	first, err := submit()
	must.OKf(t, err, "submit")
	rejected, started := starter.attempts()
	if len(rejected) != 1 || len(started) != 1 {
		t.Fatalf("attempts: rejected %v started %v, want one of each", rejected, started)
	}
	if first.GetId() != started[0] {
		t.Errorf("submit returned %q, want the id that started, %q", first.GetId(), started[0])
	}

	_, rebinds := claimer.counts()
	want := fmt.Sprintf("%s:%s->%s",
		claimKeyIn(artifacts.DefaultNamespace, "order-42"), rejected[0], started[0])
	if len(rebinds) != 1 || rebinds[0] != want {
		t.Errorf("claim moves = %v, want exactly [%s]", rebinds, want)
	}

	repeat, err := submit()
	must.OKf(t, err, "repeat submit")
	if repeat.GetId() != started[0] {
		t.Errorf("repeat submission returned %q, want the started run %q", repeat.GetId(), started[0])
	}
}

// TestSubmitRun_AnUnkeyedSubmissionNeverTouchesTheClaimer: dedupe is opt-in.
// A submission with no key must not create a claim, or every submission would
// pay a round trip to the authority.
func TestSubmitRun_AnUnkeyedSubmissionNeverTouchesTheClaimer(t *testing.T) {
	claimer := newSharedClaimer()
	r := newReplica(t, claimer, nil, &fakeStarter{})

	if _, err := r.submit(t, ""); err != nil {
		t.Fatalf("submit: %v", err)
	}
	if proposed, rebinds := claimer.counts(); proposed != 0 || len(rebinds) != 0 {
		t.Errorf("an unkeyed submission reached the claimer: %d candidates, %v moves",
			proposed, rebinds)
	}
}
