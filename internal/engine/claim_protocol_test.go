package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

const (
	fpDeployment = "fp-dep"
	fpTemporalNS = "fp-tn"
	fpNamespace  = "nsid-1"
)

var fpNow = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func fpNewProtocolStore(t *testing.T) (*ClaimProtocolStore, *artifacts.ClaimHeadStore, *artifacts.MemoryCAS) {
	t.Helper()
	cas := artifacts.NewMemoryCAS()
	heads := artifacts.NewClaimHeadStoreOn(cas)
	return &ClaimProtocolStore{
		Heads:             heads,
		DeploymentID:      fpDeployment,
		TemporalNamespace: fpTemporalNS,
		Now:               func() time.Time { return fpNow },
	}, heads, cas
}

func fpProtocolKey(t *testing.T) string {
	t.Helper()
	key, err := artifacts.ClaimProtocolKey(fpDeployment, fpTemporalNS)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func fpSeedProtocol(t *testing.T, store *ClaimProtocolStore, p *artifacts.ClaimProtocol) string {
	t.Helper()
	key := fpProtocolKey(t)
	if _, err := store.Heads.PutProtocol(context.Background(), key, p, artifacts.PutConditions{IfAbsent: true}); err != nil {
		t.Fatalf("PutProtocol: %v", err)
	}
	_, etag, err := store.Heads.GetProtocol(context.Background(), key)
	if err != nil {
		t.Fatalf("GetProtocol: %v", err)
	}
	return etag
}

func fpProtocol(state string) *artifacts.ClaimProtocol {
	return &artifacts.ClaimProtocol{
		FormatVersion: artifacts.ClaimProtocolFormatVersion,
		MinProtocol:   artifacts.ClaimProtocolMin,
		State:         state,
	}
}

func fpReservation(token, operation, target string, baseline RoutingBaseline) *artifacts.ClaimRoutingReservation {
	return &artifacts.ClaimRoutingReservation{
		Token:                     token,
		Operation:                 operation,
		TargetBuild:               target,
		PriorRoutingFingerprint:   "prior-fp",
		TargetRoutingFingerprint:  "target-fp",
		PriorRoutingRevision:      baseline.Revision,
		PriorRoutingConflictToken: baseline.ConflictToken,
		StartedAt:                 fpNow.Add(-time.Minute),
	}
}

type fpPresenceReader struct {
	engines []EnginePresence
	err     error
}

func (p *fpPresenceReader) ObserveEngines(context.Context) ([]EnginePresence, error) {
	return p.engines, p.err
}

func fpEngine(build string, capable bool) EnginePresence {
	identity := EngineIdentity("1@test@")
	if !capable {
		identity = "1@test@ ork-caps=each-items-10k,definition-ref"
	}
	return EnginePresence{Identity: identity, Description: EngineDescription{BuildID: build}}
}

type fpFenceCall struct {
	prior RoutingBaseline
	next  Routing
	chose bool
}

type fpActivationCluster struct {
	mu          sync.Mutex
	obs         ReleaseObservation
	obsErr      error
	obsFn       func(call int) (ReleaseObservation, error)
	obsCalls    int
	missing     []string
	missingErr  error
	fenceErr    error
	fenceResult *RoutingBaseline
	fences      []fpFenceCall
}

func (c *fpActivationCluster) ObserveReleases(context.Context) (ReleaseObservation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.obsCalls++
	if c.obsFn != nil {
		return c.obsFn(c.obsCalls)
	}
	return c.obs, c.obsErr
}

func (c *fpActivationCluster) MissingEngineCapability(context.Context, string) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.missing, c.missingErr
}

func (c *fpActivationCluster) FenceRouting(_ context.Context, prior RoutingBaseline, choose func(Routing) (Routing, bool)) (RoutingBaseline, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, ok := choose(c.obs.Routing)
	c.fences = append(c.fences, fpFenceCall{prior: prior, next: next, chose: ok})
	if c.fenceErr != nil {
		return RoutingBaseline{}, c.fenceErr
	}
	if !ok {
		return RoutingBaseline{}, errors.New("no safe routing target")
	}
	if c.fenceResult != nil {
		return *c.fenceResult, nil
	}
	return RoutingBaseline{Revision: prior.Revision + 1, ConflictToken: "fenced-token"}, nil
}

func fpObs(r Routing) ReleaseObservation {
	return ReleaseObservation{
		DeploymentName:       "orkstack",
		Routing:              r,
		RoutingRevision:      11,
		RoutingConflictToken: "tok-11",
	}
}

type fpActivationService struct {
	workflowservice.WorkflowServiceClient
	mu        sync.Mutex
	execs     []*workflowpb.WorkflowExecutionInfo
	histories map[string]*historypb.History
	listErr   error
}

func (s *fpActivationService) ListWorkflowExecutions(_ context.Context, _ *workflowservice.ListWorkflowExecutionsRequest, _ ...grpc.CallOption) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: s.execs}, nil
}

func (s *fpActivationService) GetWorkflowExecutionHistory(_ context.Context, in *workflowservice.GetWorkflowExecutionHistoryRequest, _ ...grpc.CallOption) (*workflowservice.GetWorkflowExecutionHistoryResponse, error) {
	key := in.GetExecution().GetWorkflowId() + "/" + in.GetExecution().GetRunId()
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.histories[key]
	if !ok {
		return nil, serviceerror.NewNotFound("no legacy history for " + key)
	}
	return &workflowservice.GetWorkflowExecutionHistoryResponse{History: &historypb.History{Events: h.Events}}, nil
}

type fpActivationClient struct {
	client.Client
	svc     workflowservice.WorkflowServiceClient
	mu      sync.Mutex
	desc    map[string]*workflowservice.DescribeWorkflowExecutionResponse
	descErr map[string]error
}

func (c *fpActivationClient) WorkflowService() workflowservice.WorkflowServiceClient { return c.svc }

func (c *fpActivationClient) DescribeWorkflowExecution(_ context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return c.describeLegacyExecution(workflowID, runID)
}

func (c *fpActivationClient) DescribeWorkflow(_ context.Context, workflowID, runID string) (*client.WorkflowExecutionDescription, error) {
	resp, err := c.describeLegacyExecution(workflowID, runID)
	if err != nil {
		return nil, err
	}
	return &client.WorkflowExecutionDescription{RawResponse: resp}, nil
}

func (c *fpActivationClient) describeLegacyExecution(workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	key := workflowID + "/" + runID
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.descErr[key]; err != nil {
		return nil, err
	}
	if resp, ok := c.desc[key]; ok {
		return resp, nil
	}
	return nil, serviceerror.NewNotFound("no legacy execution " + key)
}

func fpNewActivationWorld(t *testing.T) (*ClaimProtocolStore, *artifacts.ClaimHeadStore, *artifacts.MemoryCAS, *fpActivationService, *fpActivationClient, *fpActivationCluster, *fpPresenceReader) {
	t.Helper()
	store, heads, cas := fpNewProtocolStore(t)
	svc := &fpActivationService{histories: map[string]*historypb.History{}}
	cli := &fpActivationClient{svc: svc, desc: map[string]*workflowservice.DescribeWorkflowExecutionResponse{}, descErr: map[string]error{}}
	cluster := &fpActivationCluster{obs: fpObs(Routing{Current: "v2"})}
	presence := &fpPresenceReader{engines: []EnginePresence{fpEngine("v2", true)}}
	return store, heads, cas, svc, cli, cluster, presence
}

func fpActivation(store *ClaimProtocolStore, svc *fpActivationService, cli *fpActivationClient, cluster *fpActivationCluster, presence *fpPresenceReader, path ClaimProtocolActivationPath) *ClaimProtocolActivation {
	return &ClaimProtocolActivation{
		Store:           *store,
		Client:          cli,
		Cluster:         cluster,
		Presence:        presence,
		Path:            path,
		OperatorDrained: true,
		NamespaceID:     func(context.Context, string) (string, error) { return fpNamespace, nil },
		Coverage:        func(context.Context, string, time.Time) error { return nil },
	}
}

func fpLegacyHistory(t *testing.T, inputKey string, claim Claim) *historypb.History {
	t.Helper()
	in, err := DataConverter().ToPayloads(ClaimWorkflowInput{Key: inputKey})
	if err != nil {
		t.Fatal(err)
	}
	events := []*historypb.HistoryEvent{{
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{Input: in},
		},
	}}
	if claim.RunID != "" {
		out, err := DataConverter().ToPayloads(claim)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, &historypb.HistoryEvent{
			Attributes: &historypb.HistoryEvent_WorkflowExecutionUpdateCompletedEventAttributes{
				WorkflowExecutionUpdateCompletedEventAttributes: &historypb.WorkflowExecutionUpdateCompletedEventAttributes{
					Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: out}},
				},
			},
		})
	}
	return &historypb.History{Events: events}
}

func fpAddLegacy(t *testing.T, svc *fpActivationService, cli *fpActivationClient, workflowID, runID, inputKey string,
	status enumspb.WorkflowExecutionStatus, firstRunID string, lastReset *time.Time, claim Claim) {
	t.Helper()
	start := fpNow.Add(-time.Hour)
	svc.mu.Lock()
	svc.execs = append(svc.execs, &workflowpb.WorkflowExecutionInfo{
		Execution:  &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		Status:     status,
		StartTime:  timestamppb.New(start),
		FirstRunId: firstRunID,
	})
	svc.histories[workflowID+"/"+runID] = fpLegacyHistory(t, inputKey, claim)
	svc.mu.Unlock()
	info := &workflowpb.WorkflowExecutionInfo{
		Execution:  &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		Status:     status,
		StartTime:  timestamppb.New(start),
		FirstRunId: firstRunID,
	}
	resp := &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: info}
	if lastReset != nil {
		resp.WorkflowExtendedInfo = &workflowpb.WorkflowExecutionExtendedInfo{LastResetTime: timestamppb.New(*lastReset)}
	}
	cli.mu.Lock()
	cli.desc[workflowID+"/"+runID] = resp
	cli.mu.Unlock()
}

func fpHeadKey(t *testing.T, sharedCoord string) string {
	t.Helper()
	digest, err := artifacts.ClaimHeadDigest(fpDeployment, fpTemporalNS, fpNamespace, sharedCoord)
	if err != nil {
		t.Fatal(err)
	}
	key, err := artifacts.ClaimHeadKeyFromDigest(digest)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func fpSnapshotRun(t *testing.T) []byte {
	t.Helper()
	raw, err := proto.Marshal(&orkstackv1.Run{
		OrkflowName:    "hello",
		OrkflowVersion: "1",
		Origin: &orkstackv1.RunOrigin{
			Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT,
			Id:   "sub-1",
		},
		CreatedAt: timestamppb.New(fpNow.Add(-2 * time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestClaimProtocolStore_GetPutAndCheckActive(t *testing.T) {
	ctx := context.Background()
	store, _, cas := fpNewProtocolStore(t)

	if _, _, _, err := store.Get(ctx); err != nil {
		t.Fatalf("Get absent: %v", err)
	}
	if err := store.CheckActive(ctx); !errors.Is(err, ErrClaimProtocolNotReady) {
		t.Fatalf("CheckActive absent = %v, want ErrClaimProtocolNotReady", err)
	}
	empty := ClaimProtocolStore{}
	if err := empty.CheckActive(ctx); !errors.Is(err, ErrClaimProtocolUnreadable) {
		t.Fatalf("CheckActive with no store = %v, want ErrClaimProtocolUnreadable", err)
	}
	if _, err := empty.Put(ctx, fpProtocol(artifacts.ClaimProtocolStateActive), false, ""); !errors.Is(err, ErrClaimProtocolUnreadable) {
		t.Fatalf("Put with no store = %v, want ErrClaimProtocolUnreadable", err)
	}

	// Create, stale condition and wrong version/min_protocol.
	etag, err := store.Put(ctx, fpProtocol(artifacts.ClaimProtocolStatePreProtocol), false, "")
	if err != nil {
		t.Fatalf("Put create: %v", err)
	}
	if _, err := store.Put(ctx, fpProtocol(artifacts.ClaimProtocolStateActivating), false, ""); !errors.Is(err, ErrClaimProtocolConflict) {
		t.Fatalf("Put duplicate create = %v, want ErrClaimProtocolConflict", err)
	}
	if _, err := store.Put(ctx, fpProtocol(artifacts.ClaimProtocolStateActivating), true, "wrong-etag"); !errors.Is(err, ErrClaimProtocolConflict) {
		t.Fatalf("Put stale etag = %v, want ErrClaimProtocolConflict", err)
	}

	cases := []struct {
		name string
		edit func(*artifacts.ClaimProtocol)
		want error
	}{
		{"pre_protocol", func(p *artifacts.ClaimProtocol) { p.State = artifacts.ClaimProtocolStatePreProtocol }, ErrClaimProtocolNotReady},
		{"activating", func(p *artifacts.ClaimProtocol) { p.State = artifacts.ClaimProtocolStateActivating }, ErrClaimProtocolNotReady},
		{"pending reservation", func(p *artifacts.ClaimProtocol) {
			p.RoutingReservation = fpReservation("t", artifacts.ClaimRoutingOpPromote, "v2", RoutingBaseline{Revision: 1})
		}, ErrClaimProtocolReservationPending},
		{"active clean", nil, nil},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := fpProtocol(artifacts.ClaimProtocolStateActive)
			if tc.edit != nil {
				tc.edit(p)
			}
			next, err := store.Put(ctx, p, true, etag)
			if err != nil {
				t.Fatalf("Put: %v", err)
			}
			got := store.CheckActive(ctx)
			switch {
			case tc.want == nil && got != nil:
				t.Fatalf("CheckActive = %v, want nil", got)
			case tc.want != nil && !errors.Is(got, tc.want):
				t.Fatalf("CheckActive = %v, want %v", got, tc.want)
			}
			etag = next
			_ = i
		})
	}

	// Corrupt record fails closed with ErrClaimProtocolUnreadable.
	corruptKey := fpProtocolKey(t)
	cas.PutRaw(corruptKey, []byte(`{"format_version":1,"state":"bogus"}`))
	if _, _, _, err := store.Get(ctx); !errors.Is(err, ErrClaimProtocolUnreadable) {
		t.Fatalf("Get corrupt = %v, want ErrClaimProtocolUnreadable", err)
	}
	if err := store.CheckActive(ctx); !errors.Is(err, ErrClaimProtocolUnreadable) {
		t.Fatalf("CheckActive corrupt = %v, want ErrClaimProtocolUnreadable", err)
	}
}

func TestClaimProtocolStore_RoutingReservationLifecycle(t *testing.T) {
	ctx := context.Background()
	store, heads, _ := fpNewProtocolStore(t)
	obs := fpObs(Routing{Current: "v1", Ramping: "v2", RampPercent: 10})
	target := Routing{Current: "v2", Ramping: "v1", RampPercent: 25}

	// Missing baseline fails closed before any write.
	if _, err := store.AcquireRoutingReservation(ctx, ReleaseObservation{Routing: Routing{Current: "v1"}}, target, "promote", "v2", nil); !errors.Is(err, ErrClaimProtocolBaselineUnavailable) {
		t.Fatalf("Acquire without baseline = %v, want ErrClaimProtocolBaselineUnavailable", err)
	}
	if _, _, err := heads.GetProtocol(ctx, fpProtocolKey(t)); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("Acquire without baseline wrote a record: %v", err)
	}

	// A refusing check leaves the record absent.
	checkErr := errors.New("target not capable")
	if _, err := store.AcquireRoutingReservation(ctx, obs, target, "promote", "v2", func(*artifacts.ClaimProtocol) error { return checkErr }); !errors.Is(err, checkErr) {
		t.Fatalf("Acquire with refusing check = %v, want %v", err, checkErr)
	}

	// A missing record is created pre_protocol with the captured reservation
	// baseline and target.
	token, err := store.AcquireRoutingReservation(ctx, obs, target, "promote", "v2", func(p *artifacts.ClaimProtocol) error {
		if p.State != artifacts.ClaimProtocolStatePreProtocol || p.FormatVersion != artifacts.ClaimProtocolFormatVersion || p.MinProtocol != artifacts.ClaimProtocolMin {
			t.Errorf("check saw %+v, want a fresh pre_protocol claim-head-1 record", p)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	p, _, exists, err := store.Get(ctx)
	if err != nil || !exists || p == nil || p.State != artifacts.ClaimProtocolStatePreProtocol {
		t.Fatalf("record after Acquire = %+v exists=%v err=%v", p, exists, err)
	}
	res := p.RoutingReservation
	if res == nil || res.Token != token || res.Operation != "promote" || res.TargetBuild != "v2" {
		t.Fatalf("reservation = %+v, want token %q operation promote target v2", res, token)
	}
	if res.PriorRoutingFingerprint != RoutingFingerprint(obs.Routing) || res.TargetRoutingFingerprint != RoutingFingerprint(target) {
		t.Errorf("fingerprints = %q/%q, want %q/%q", res.PriorRoutingFingerprint, res.TargetRoutingFingerprint,
			RoutingFingerprint(obs.Routing), RoutingFingerprint(target))
	}
	if res.PriorRoutingRevision != obs.RoutingRevision || res.PriorRoutingConflictToken != obs.RoutingConflictToken || !res.StartedAt.Equal(fpNow) {
		t.Errorf("baseline = rev %d token %q started %v, want rev %d token %q started %v",
			res.PriorRoutingRevision, res.PriorRoutingConflictToken, res.StartedAt,
			obs.RoutingRevision, obs.RoutingConflictToken, fpNow)
	}
	if p.RoutingEpoch != 0 {
		t.Errorf("routing_epoch = %d after acquire, want 0", p.RoutingEpoch)
	}

	// A pending reservation blocks another acquire.
	if _, err := store.AcquireRoutingReservation(ctx, obs, target, "ramp", "v2", nil); !errors.Is(err, ErrClaimProtocolReservationPending) {
		t.Fatalf("second Acquire = %v, want ErrClaimProtocolReservationPending", err)
	}
	// Completing with another token fails closed and changes nothing.
	if err := store.CompleteRoutingReservation(ctx, "other-token", true); !errors.Is(err, ErrClaimProtocolConflict) {
		t.Fatalf("Complete wrong token = %v, want ErrClaimProtocolConflict", err)
	}
	// Successful completion clears the reservation and advances the epoch.
	if err := store.CompleteRoutingReservation(ctx, token, true); err != nil {
		t.Fatalf("Complete success: %v", err)
	}
	p, _, _, err = store.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if p.RoutingReservation != nil || p.RoutingEpoch != 1 {
		t.Fatalf("record after success = %+v, want no reservation and epoch 1", p)
	}
	if err := store.CompleteRoutingReservation(ctx, token, true); !errors.Is(err, ErrClaimProtocolConflict) {
		t.Fatalf("Complete when none held = %v, want ErrClaimProtocolConflict", err)
	}

	// A definite failure clears without advancing the epoch.
	token2, err := store.AcquireRoutingReservation(ctx, obs, target, "promote", "v2", nil)
	if err != nil {
		t.Fatalf("Acquire 2: %v", err)
	}
	if err := store.CompleteRoutingReservation(ctx, token2, false); err != nil {
		t.Fatalf("Complete failure: %v", err)
	}
	p, _, _, _ = store.Get(ctx)
	if p.RoutingReservation != nil || p.RoutingEpoch != 1 {
		t.Fatalf("record after failure = %+v, want cleared reservation and epoch still 1", p)
	}
	// Completion needs the record to exist.
	emptyStore, _, _ := fpNewProtocolStore(t)
	if err := emptyStore.CompleteRoutingReservation(ctx, "tok", true); !errors.Is(err, ErrClaimProtocolConflict) {
		t.Fatalf("Complete absent = %v, want ErrClaimProtocolConflict", err)
	}
}

func TestClaimProtocolStore_ConcurrentAcquireGrabsOneReservation(t *testing.T) {
	ctx := context.Background()
	store, _, _ := fpNewProtocolStore(t)
	obs := fpObs(Routing{Current: "v1"})
	target := Routing{Current: "v2"}
	const workers = 8
	var wg sync.WaitGroup
	tokens := make(chan string, workers)
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			tok, err := store.AcquireRoutingReservation(ctx, obs, target, fmt.Sprintf("op-%d", n), "v2", nil)
			if err != nil {
				errs <- err
				return
			}
			tokens <- tok
		}(i)
	}
	wg.Wait()
	close(tokens)
	close(errs)
	var won []string
	for tok := range tokens {
		won = append(won, tok)
	}
	if len(won) != 1 {
		t.Fatalf("acquire winners = %d (%v), want exactly 1", len(won), won)
	}
	var pending int
	for err := range errs {
		if !errors.Is(err, ErrClaimProtocolReservationPending) {
			t.Errorf("losing acquire = %v, want ErrClaimProtocolReservationPending", err)
		}
		pending++
	}
	if pending != workers-1 {
		t.Fatalf("losing acquires = %d, want %d", pending, workers-1)
	}
	p, _, _, err := store.Get(ctx)
	if err != nil || p == nil || p.RoutingReservation == nil || p.RoutingReservation.Token != won[0] {
		t.Fatalf("record = %+v err=%v, want reservation %q", p, err, won[0])
	}
}

func TestBuildAdvertisesCapability(t *testing.T) {
	ctx := context.Background()
	const build = "v2"
	cases := []struct {
		name       string
		presence   *fpPresenceReader
		wantOK     bool
		wantErr    bool
		wantInText string
	}{
		{"nil presence", nil, false, false, "cannot list"},
		{"presence error", &fpPresenceReader{err: errors.New("frontend down")}, false, true, "frontend down"},
		{"no engine listed", &fpPresenceReader{}, false, false, "no engine process of it is listed"},
		{"another build only", &fpPresenceReader{engines: []EnginePresence{fpEngine("v1", true)}}, false, false, "no engine process of it is listed"},
		{"all capable", &fpPresenceReader{engines: []EnginePresence{fpEngine(build, true), fpEngine(build, true)}}, true, false, ""},
		{"one lacks capability", &fpPresenceReader{engines: []EnginePresence{fpEngine(build, true), fpEngine(build, false)}}, false, false, "1 of its 2 engine process(es) lack"},
		{"other build lacking ignored", &fpPresenceReader{engines: []EnginePresence{fpEngine(build, true), fpEngine("v1", false)}}, true, false, ""},
		{"old identity without suffix", &fpPresenceReader{engines: []EnginePresence{{Identity: "1@host@", Description: EngineDescription{BuildID: build}}}}, false, false, "1 of its 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, why, err := func() (bool, string, error) {
				var reader EnginePresenceReader
				if tc.presence != nil {
					reader = tc.presence
				}
				return BuildAdvertisesCapability(ctx, reader, build, CapabilityIdempotencyHead)
			}()
			if tc.wantErr && err == nil {
				t.Fatalf("err = nil, want error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if ok != tc.wantOK {
				t.Fatalf("ok = %v (%q), want %v", ok, why, tc.wantOK)
			}
			text := why
			if err != nil {
				text = err.Error()
			}
			if tc.wantInText != "" && !strings.Contains(text, tc.wantInText) {
				t.Errorf("text = %q, want it to contain %q", text, tc.wantInText)
			}
		})
	}
}

func TestClaimProtocolActivation_FreshPath(t *testing.T) {
	ctx := context.Background()
	store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
	act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
	p, err := act.Activate(ctx)
	if err != nil {
		t.Fatalf("Activate fresh: %v", err)
	}
	if p.State != artifacts.ClaimProtocolStateActive || p.FormatVersion != artifacts.ClaimProtocolFormatVersion || p.MinProtocol != artifacts.ClaimProtocolMin {
		t.Fatalf("protocol = %+v, want active claim-head-1 v1", p)
	}
	if p.ActivatedAt == nil || !p.ActivatedAt.Equal(fpNow) {
		t.Errorf("activated_at = %v, want %v", p.ActivatedAt, fpNow)
	}
	if p.LegacyCensusAt != nil || p.RoutingEpoch != 0 || p.RoutingReservation != nil {
		t.Errorf("protocol = %+v, want no legacy_census_at, epoch 0, no reservation", p)
	}
	if len(cluster.fences) != 0 {
		t.Errorf("fresh activation fenced %d times, want none", len(cluster.fences))
	}

	// Activating an already active record with no reservation is idempotent.
	again, err := act.Activate(ctx)
	if err != nil || again.State != artifacts.ClaimProtocolStateActive || len(cluster.fences) != 0 {
		t.Fatalf("second Activate = %+v, %v, fences=%d; want idempotent active", again, err, len(cluster.fences))
	}
}

func TestClaimProtocolActivation_FreshRefusalsLeaveNoActiveRecord(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		mutate func(t *testing.T, act *ClaimProtocolActivation, store *ClaimProtocolStore, svc *fpActivationService, cluster *fpActivationCluster, presence *fpPresenceReader)
	}{
		{"operator has not drained", func(_ *testing.T, act *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			act.OperatorDrained = false
		}},
		{"unknown path", func(_ *testing.T, act *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			act.Path = "bogus"
		}},
		{"no client", func(_ *testing.T, act *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			act.Client = nil
		}},
		{"no cluster", func(_ *testing.T, act *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			act.Cluster = nil
		}},
		{"no presence reader", func(_ *testing.T, act *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			act.Presence = nil
		}},
		{"no live pollers", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, presence *fpPresenceReader) {
			presence.engines = nil
		}},
		{"old poller remains", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, cluster *fpActivationCluster, _ *fpPresenceReader) {
			cluster.missing = []string{"old@host"}
		}},
		{"routing target cannot carry protocol", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, cluster *fpActivationCluster, presence *fpPresenceReader) {
			cluster.obs.Routing = Routing{Current: "v1"}
			presence.engines = []EnginePresence{fpEngine("v1", false)}
		}},
		{"presence unreadable", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, presence *fpPresenceReader) {
			presence.err = errors.New("presence down")
		}},
		{"routing unreadable", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, cluster *fpActivationCluster, _ *fpPresenceReader) {
			cluster.obsErr = errors.New("frontend down")
		}},
		{"routing baseline missing", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, cluster *fpActivationCluster, _ *fpPresenceReader) {
			cluster.obs.RoutingRevision = 0
			cluster.obs.RoutingConflictToken = ""
		}},
		{"legacy execution present", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
		}},
		{"legacy listing fails", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, svc *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			svc.listErr = errors.New("visibility down")
		}},
		{"protocol record corrupt", func(_ *testing.T, _ *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
		}},
		{"no store", func(_ *testing.T, act *ClaimProtocolActivation, _ *ClaimProtocolStore, _ *fpActivationService, _ *fpActivationCluster, _ *fpPresenceReader) {
			act.Store.Heads = nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, _, cas, svc, cli, cluster, presence := fpNewActivationWorld(t)
			// fpAddLegacy needs the client; nil is handled below by helper wrapper.
			act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
			if tc.name == "legacy execution present" {
				fpAddLegacy(t, svc, cli, "legacy-1", "run-1", "default/k", enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, "run-1", nil, Claim{})
			} else if tc.name == "protocol record corrupt" {
				cas.PutRaw(fpProtocolKey(t), []byte(`{"format_version":1,"state":"bogus"}`))
			}
			tc.mutate(t, act, store, svc, cluster, presence)
			if _, err := act.Activate(ctx); err == nil {
				t.Fatal("Activate succeeded, want a refusal")
			}
			p, _, exists, gerr := store.Get(ctx)
			if gerr == nil && exists && p != nil && p.State == artifacts.ClaimProtocolStateActive {
				t.Fatalf("refused activation left an active protocol record: %+v", p)
			}
		})
	}
}

func TestClaimProtocolActivation_NaturalDrain(t *testing.T) {
	ctx := context.Background()
	store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
	fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
	fpAddLegacy(t, svc, cli, "legacy-done", "run-done", "default/done", enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, "run-done", nil, Claim{})
	fpAddLegacy(t, svc, cli, "legacy-lease", "run-lease", "resume-reset:plan-1", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-lease", nil, Claim{})
	act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathNaturalDrain)
	p, err := act.Activate(ctx)
	if err != nil {
		t.Fatalf("Activate natural drain: %v", err)
	}
	if p.State != artifacts.ClaimProtocolStateActive || p.LegacyCensusAt == nil || !p.LegacyCensusAt.Equal(fpNow) {
		t.Fatalf("protocol = %+v, want active with legacy_census_at %v", p, fpNow)
	}
	// Natural drain migrates nothing; the completed key's head space stays empty.
	if _, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, "default/done")); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("natural drain wrote a head for a completed legacy claim: %v", err)
	}

	// A non-lease RUNNING legacy execution blocks natural drain before the
	// record leaves pre_protocol.
	store2, _, _, svc2, cli2, cluster2, presence2 := fpNewActivationWorld(t)
	fpSeedProtocol(t, store2, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
	fpAddLegacy(t, svc2, cli2, "legacy-running", "run-running", "default/live", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-running", nil,
		Claim{RunID: "ork-live", Fingerprint: "fp"})
	act2 := fpActivation(store2, svc2, cli2, cluster2, presence2, ClaimProtocolPathNaturalDrain)
	if _, err := act2.Activate(ctx); err == nil || !strings.Contains(err.Error(), "still running") {
		t.Fatalf("natural drain with running legacy = %v, want refusal naming the running claim", err)
	}
	p2, _, _, err := store2.Get(ctx)
	if err != nil || p2.State != artifacts.ClaimProtocolStatePreProtocol || p2.RoutingReservation != nil {
		t.Fatalf("record after refused natural drain = %+v err=%v, want pre_protocol", p2, err)
	}
}

func TestClaimProtocolActivation_LegacyCensusMigratesByStatus(t *testing.T) {
	ctx := context.Background()
	store, _, cas, svc, cli, cluster, presence := fpNewActivationWorld(t)
	fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
	snap := fpSnapshotRun(t)
	start := fpNow.Add(-time.Hour)
	resetAt := fpNow.Add(-30 * time.Minute)
	fpAddLegacy(t, svc, cli, "legacy-running", "run-1", "default/run-key", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-1", nil,
		Claim{RunID: "ork-run-1", Fingerprint: "fp-1", Snapshot: snap})
	fpAddLegacy(t, svc, cli, "legacy-term", "run-2", "default/term-key", enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, "run-2", nil,
		Claim{RunID: "ork-run-2", Fingerprint: "fp-2"})
	fpAddLegacy(t, svc, cli, "legacy-reset", "run-3", "default/reset-key", enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, "run-3", &resetAt,
		Claim{RunID: "ork-run-3", Fingerprint: "fp-3"})
	fpAddLegacy(t, svc, cli, "legacy-done", "run-4", "default/done-key", enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, "run-4", nil, Claim{})
	fpAddLegacy(t, svc, cli, "legacy-lease", "run-5", "resume-reset:plan-1", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-5", nil, Claim{})

	act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathLegacyCensus)
	var covered []string
	var nsCalls []string
	act.Coverage = func(_ context.Context, namespace string, startedAt time.Time) error {
		covered = append(covered, fmt.Sprintf("%s@%s", namespace, startedAt.UTC().Format(time.RFC3339)))
		return nil
	}
	act.NamespaceID = func(_ context.Context, namespace string) (string, error) {
		nsCalls = append(nsCalls, namespace)
		return fpNamespace, nil
	}
	p, err := act.Activate(ctx)
	if err != nil {
		t.Fatalf("Activate legacy census: %v", err)
	}
	if p.State != artifacts.ClaimProtocolStateActive || p.LegacyCensusAt == nil {
		t.Fatalf("protocol = %+v, want active with legacy_census_at", p)
	}
	if len(nsCalls) != 4 { // the four non-lease executions
		t.Errorf("namespace id resolved %d times (%v), want 4", len(nsCalls), nsCalls)
	}
	wantCover := "default@" + start.UTC().Format(time.RFC3339)
	for i, got := range covered {
		if got != wantCover {
			t.Errorf("coverage call %d = %q, want %q", i, got, wantCover)
		}
	}

	// RUNNING -> active legacy=true slot preserving metadata.
	runHead, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, "default/run-key"))
	if err != nil {
		t.Fatalf("GetHead running: %v", err)
	}
	if runHead.State != artifacts.ClaimHeadStateActive {
		t.Errorf("running legacy head state = %q, want active", runHead.State)
	}
	runSlot := runHead.Slot(artifacts.ClaimSlotShared)
	if runSlot == nil || !runSlot.Legacy || runSlot.SlotState != artifacts.ClaimSlotStateActive ||
		runSlot.Token != "legacy-running" || runSlot.ClaimWorkflowID != "legacy-running" || runSlot.ClaimExecution != "run-1" ||
		runSlot.RunID != "ork-run-1" || runSlot.Fingerprint != "fp-1" || runSlot.BindingState != artifacts.ClaimBindingSynced {
		t.Fatalf("running legacy slot = %+v", runSlot)
	}
	if runSlot.Identity.OrkflowName != "hello" || runSlot.Identity.OrkflowVersion != "1" || runSlot.Identity.OriginID != "sub-1" ||
		runSlot.Identity.CreatedAt == nil || !runSlot.Identity.CreatedAt.Equal(fpNow.Add(-2*time.Hour)) {
		t.Errorf("running legacy slot identity = %+v, want snapshot metadata", runSlot.Identity)
	}
	raw, _ := cas.Raw(fpHeadKey(t, "default/run-key"))
	if strings.Contains(string(raw), "run-key") || strings.Contains(string(raw), "default/") {
		t.Errorf("head bytes leak the raw key: %s", raw)
	}

	// TERMINATED -> poisoned slot and retired head preserving metadata.
	termHead, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, "default/term-key"))
	if err != nil {
		t.Fatalf("GetHead terminated: %v", err)
	}
	termSlot := termHead.Slot(artifacts.ClaimSlotShared)
	if termHead.State != artifacts.ClaimHeadStateRetired || termHead.RetiredReason != "terminated" {
		t.Errorf("terminated legacy head = %+v, want retired/terminated", termHead)
	}
	if termSlot == nil || !termSlot.Legacy || termSlot.SlotState != artifacts.ClaimSlotStatePoisoned || termSlot.PoisonReason != "terminated" ||
		termSlot.PoisonedAt == nil || termSlot.RunID != "ork-run-2" || termSlot.Fingerprint != "fp-2" {
		t.Errorf("terminated legacy slot = %+v, want poisoned preserving metadata", termSlot)
	}

	// RESET -> poisoned/retired with reason reset.
	resetHead, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, "default/reset-key"))
	if err != nil {
		t.Fatalf("GetHead reset: %v", err)
	}
	if resetHead.State != artifacts.ClaimHeadStateRetired || resetHead.RetiredReason != "reset" {
		t.Errorf("reset legacy head = %+v, want retired/reset", resetHead)
	}
	if s := resetHead.Slot(artifacts.ClaimSlotShared); s == nil || s.PoisonReason != "reset" || s.RunID != "ork-run-3" {
		t.Errorf("reset legacy slot = %+v", s)
	}

	// COMPLETED normally and resume-reset -> no head at all.
	for _, coord := range []string{"default/done-key"} {
		if _, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, coord)); !errors.Is(err, artifacts.ErrNotFound) {
			t.Errorf("completed normal legacy key %q has a head (%v), want none", coord, err)
		}
	}
	if _, ok := cas.Raw(fpHeadKey(t, "resume-reset:plan-1")); ok {
		t.Error("resume-reset lease was migrated into a head")
	}
}

func TestClaimProtocolActivation_LegacyCensusOverlapAndFailures(t *testing.T) {
	ctx := context.Background()
	// Dual-coordinate overlap: both slots captured, head retired legacy_overlap.
	store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
	fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
	owned := `{"v":1,"namespace":"default","key":"dup"}`
	fpAddLegacy(t, svc, cli, "legacy-shared", "run-s", "default/dup", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-s", nil,
		Claim{RunID: "ork-s", Fingerprint: "fp-s"})
	fpAddLegacy(t, svc, cli, "legacy-owner", "run-o", owned, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-o", nil,
		Claim{RunID: "ork-o", Fingerprint: "fp-o"})
	act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathLegacyCensus)
	if _, err := act.Activate(ctx); err != nil {
		t.Fatalf("Activate overlap census: %v", err)
	}
	head, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, "default/dup"))
	if err != nil {
		t.Fatalf("GetHead overlap: %v", err)
	}
	if head.State != artifacts.ClaimHeadStateRetired || head.RetiredReason != "legacy_overlap" {
		t.Fatalf("overlap head = %+v, want retired/legacy_overlap", head)
	}
	if len(head.Slots) != 2 {
		t.Fatalf("overlap slots = %d, want 2: %+v", len(head.Slots), head.Slots)
	}
	bySlot := map[string]artifacts.ClaimSlot{}
	for _, s := range head.Slots {
		bySlot[s.Slot] = s
	}
	if s, ok := bySlot[artifacts.ClaimSlotShared]; !ok || !s.Legacy || s.RunID != "ork-s" || s.SlotState != artifacts.ClaimSlotStateActive {
		t.Errorf("overlap shared slot = %+v", s)
	}
	ownerSlot := artifacts.ClaimSlotOwner(sha256Hex64(owned))
	if s, ok := bySlot[ownerSlot]; !ok || !s.Legacy || s.RunID != "ork-o" || s.SlotState != artifacts.ClaimSlotStateActive {
		t.Errorf("overlap owner slot = %+v", s)
	}

	// Coverage refusal leaves the record activating and no migrated head.
	t.Run("coverage refusal", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
		fpAddLegacy(t, svc, cli, "legacy-term", "run-2", "default/term-key", enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, "run-2", nil, Claim{})
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathLegacyCensus)
		act.Coverage = func(context.Context, string, time.Time) error { return errors.New("retention not proven") }
		if _, err := act.Activate(ctx); err == nil || !strings.Contains(err.Error(), "retention coverage") {
			t.Fatalf("Activate with unproven coverage = %v", err)
		}
		p, _, _, _ := store.Get(ctx)
		if p == nil || p.State != artifacts.ClaimProtocolStateActivating {
			t.Fatalf("record = %+v, want activating after census failure", p)
		}
		if _, _, err := store.Heads.GetHead(ctx, fpHeadKey(t, "default/term-key")); !errors.Is(err, artifacts.ErrNotFound) {
			t.Errorf("census failure still wrote a head: %v", err)
		}
	})

	// An unreadable legacy execution fails the census.
	t.Run("unreadable legacy", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
		fpAddLegacy(t, svc, cli, "legacy-x", "run-x", "default/x", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-x", nil, Claim{RunID: "ork-x"})
		cli.descErr["legacy-x/run-x"] = serviceerror.NewUnavailable("down")
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathLegacyCensus)
		if _, err := act.Activate(ctx); err == nil || !strings.Contains(err.Error(), "unreadable") {
			t.Fatalf("Activate with unreadable legacy = %v", err)
		}
	})

	// Missing namespace resolver or coverage with a non-lease legacy fails.
	t.Run("no resolver", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
		fpAddLegacy(t, svc, cli, "legacy-r", "run-r", "default/r", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-r", nil, Claim{RunID: "ork-r"})
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathLegacyCensus)
		act.Coverage = nil
		if _, err := act.Activate(ctx); err == nil || !strings.Contains(err.Error(), "coverage") {
			t.Fatalf("Activate without coverage = %v", err)
		}
	})

	// Only resume-reset leases need neither resolver nor coverage.
	t.Run("lease only skips callbacks", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		fpSeedProtocol(t, store, fpProtocol(artifacts.ClaimProtocolStatePreProtocol))
		fpAddLegacy(t, svc, cli, "legacy-lease", "run-l", "resume-reset:plan-9", enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, "run-l", nil, Claim{})
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathLegacyCensus)
		act.NamespaceID = nil
		act.Coverage = nil
		p, err := act.Activate(ctx)
		if err != nil || p.State != artifacts.ClaimProtocolStateActive {
			t.Fatalf("Activate lease-only census = %+v, %v", p, err)
		}
	})
}

func TestClaimProtocolActivation_PendingReservationFence(t *testing.T) {
	ctx := context.Background()
	base := RoutingBaseline{Revision: 4, ConflictToken: "tok-4"}
	seed := fpProtocol(artifacts.ClaimProtocolStateActive)
	seed.RoutingReservation = fpReservation("res-token", artifacts.ClaimRoutingOpPromote, "v2", base)

	// Recovery fences to a safe target, clears, advances epoch; active without
	// reservation is then returned idempotently.
	t.Run("fence clears pending reservation", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		fpSeedProtocol(t, store, seed)
		cluster.obs = fpObs(Routing{Current: "old"})
		presence.engines = []EnginePresence{fpEngine("old", false), fpEngine("v2", true)}
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
		p, err := act.Activate(ctx)
		if err != nil {
			t.Fatalf("Activate with pending reservation: %v", err)
		}
		if p.State != artifacts.ClaimProtocolStateActive || p.RoutingReservation != nil || p.RoutingEpoch != 1 {
			t.Fatalf("protocol = %+v, want active with reservation cleared and epoch 1", p)
		}
		if len(cluster.fences) != 1 {
			t.Fatalf("fences = %d, want 1", len(cluster.fences))
		}
		f := cluster.fences[0]
		if f.prior != base || !f.chose || (f.next != Routing{Current: "v2"}) {
			t.Errorf("fence = %+v, want prior %+v choosing Current=v2", f, base)
		}
	})

	// A failed fence leaves the reservation pending and the state blocked.
	t.Run("failed fence stays pending", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		fpSeedProtocol(t, store, seed)
		cluster.fenceErr = errors.New("cluster refused fence write")
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
		if _, err := act.Activate(ctx); err == nil {
			t.Fatal("Activate succeeded despite failed fence")
		}
		p, _, _, _ := store.Get(ctx)
		if p.RoutingReservation == nil || p.RoutingReservation.Token != "res-token" || p.RoutingEpoch != 0 {
			t.Fatalf("record after failed fence = %+v, want reservation kept and epoch 0", p)
		}
	})

	// A reservation without a usable baseline cannot be stored (validation
	// requires one); a direct fence call on one fails closed before any
	// fence write.
	t.Run("no baseline fails closed", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
		bad := fpProtocol(artifacts.ClaimProtocolStateActive)
		bad.RoutingReservation = fpReservation("res-token", artifacts.ClaimRoutingOpPromote, "v2", RoutingBaseline{})
		if _, err := store.Heads.PutProtocol(ctx, fpProtocolKey(t), bad, artifacts.PutConditions{}); err == nil {
			t.Fatal("PutProtocol stored a reservation without a baseline; want validation refusal")
		}
		// Exercise the engine-side defensive check directly.
		if err := act.fencePendingReservation(ctx); err != nil {
			t.Fatalf("fencePendingReservation with no stored record: %v", err)
		}
		if len(cluster.fences) != 0 {
			t.Errorf("fence ran %d times without a stored reservation, want 0", len(cluster.fences))
		}
	})

	// No safe target (old build current, old build target, capability
	// required by active state) fails closed.
	t.Run("no safe target fails closed", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		noSafe := fpProtocol(artifacts.ClaimProtocolStateActive)
		noSafe.RoutingReservation = fpReservation("res-token", artifacts.ClaimRoutingOpPromote, "old", base)
		fpSeedProtocol(t, store, noSafe)
		cluster.obs = fpObs(Routing{Current: "old"})
		presence.engines = []EnginePresence{fpEngine("old", false)}
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
		if _, err := act.Activate(ctx); err == nil {
			t.Fatal("Activate succeeded with no safe routing target")
		}
		p, _, _, _ := store.Get(ctx)
		if p.RoutingReservation == nil || p.RoutingReservation.Token != "res-token" {
			t.Fatalf("record changed without safe target: %+v", p)
		}
	})

	// Under pre_protocol, an old build remains an allowed target for a
	// non-activation reservation and is kept as the safe routing.
	t.Run("pre_protocol promote keeps old target", func(t *testing.T) {
		store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
		pre := fpProtocol(artifacts.ClaimProtocolStatePreProtocol)
		pre.RoutingReservation = fpReservation("res-token", artifacts.ClaimRoutingOpPromote, "old", base)
		fpSeedProtocol(t, store, pre)
		cluster.obs = fpObs(Routing{Current: "old"})
		presence.engines = []EnginePresence{fpEngine("old", false)}
		act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
		if err := act.fencePendingReservation(ctx); err != nil {
			t.Fatalf("fencePendingReservation: %v", err)
		}
		if len(cluster.fences) != 1 || !cluster.fences[0].chose || cluster.fences[0].next != (Routing{Current: "old"}) {
			t.Fatalf("fence = %+v, want old target kept under pre_protocol", cluster.fences)
		}
		p, _, _, _ := store.Get(ctx)
		if p.RoutingReservation != nil || p.RoutingEpoch != 1 {
			t.Fatalf("record after fence = %+v, want cleared and epoch 1", p)
		}
	})
}

func TestClaimProtocolActivation_RoutingChangeRefused(t *testing.T) {
	ctx := context.Background()
	store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
	cluster.obsFn = func(call int) (ReleaseObservation, error) {
		if call >= 3 {
			return fpObs(Routing{Current: "v3"}), nil
		}
		return fpObs(Routing{Current: "v2"}), nil
	}
	presence.engines = []EnginePresence{fpEngine("v2", true), fpEngine("v3", true)}
	act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
	if _, err := act.Activate(ctx); err == nil || !strings.Contains(err.Error(), "routing changed") {
		t.Fatalf("Activate across routing change = %v, want routing changed refusal", err)
	}
	p, _, _, _ := store.Get(ctx)
	if p == nil || p.State != artifacts.ClaimProtocolStateActivating {
		t.Fatalf("record = %+v, want activating", p)
	}
}

func TestClaimProtocolActivation_UnversionedFreshSucceeds(t *testing.T) {
	ctx := context.Background()
	store, _, _, svc, cli, cluster, presence := fpNewActivationWorld(t)
	cluster.obsErr = ErrNotVersioned
	presence.engines = []EnginePresence{{Identity: "old@host@"}}
	act := fpActivation(store, svc, cli, cluster, presence, ClaimProtocolPathFresh)
	p, err := act.Activate(ctx)
	if err != nil {
		t.Fatalf("Activate unversioned: %v", err)
	}
	if p.State != artifacts.ClaimProtocolStateActive {
		t.Fatalf("protocol = %+v, want active", p)
	}
}

func TestRoutingFingerprint_ChangesWithEveryField(t *testing.T) {
	base := Routing{Current: "v1", Ramping: "v2", RampPercent: 10}
	first, second := RoutingFingerprint(base), RoutingFingerprint(base)
	if first != second {
		t.Fatal("fingerprint is not deterministic")
	}
	seen := map[string]string{first: "base"}
	for name, r := range map[string]Routing{
		"current":    {Current: "v3", Ramping: "v2", RampPercent: 10},
		"ramping":    {Current: "v1", Ramping: "v3", RampPercent: 10},
		"percentage": {Current: "v1", Ramping: "v2", RampPercent: 11},
	} {
		fp := RoutingFingerprint(r)
		if other, ok := seen[fp]; ok {
			t.Errorf("%s fingerprint collides with %s", name, other)
		}
		seen[fp] = name
	}
	if len(RoutingFingerprint(base)) != 64 {
		t.Errorf("fingerprint = %q, want 64 hex", RoutingFingerprint(base))
	}
}
