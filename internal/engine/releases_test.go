package engine

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/task"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// --- fakes ------------------------------------------------------------------

// asksDefaultMode reports whether a describe request leaves the api mode unset,
// which is the default mode every release read must use: it is the only mode
// that answers versioning_info and the one that lists every poller whatever
// release it registered with.
func asksDefaultMode(req *workflowservice.DescribeTaskQueueRequest) bool {
	//lint:ignore SA1019 asserting the deprecated enhanced-mode switch stays unset is the point
	return req.GetApiMode() == enumspb.DESCRIBE_TASK_QUEUE_MODE_UNSPECIFIED
}

type fakeDeploymentHandle struct {
	client.WorkerDeploymentHandle

	mu            sync.Mutex
	desc          client.WorkerDeploymentDescribeResponse
	descErr       error
	describeFn    func(call int) (client.WorkerDeploymentDescribeResponse, error) // when set, answers by 1-based call
	describeCalls int
	versions      map[string]client.WorkerDeploymentVersionDescription
	versionErr    map[string]error
	setCurrent    []client.WorkerDeploymentSetCurrentVersionOptions
	setRamping    []client.WorkerDeploymentSetRampingVersionOptions
	setCurrentErr error
	setRampingErr error
}

func (h *fakeDeploymentHandle) Describe(context.Context, client.WorkerDeploymentDescribeOptions) (client.WorkerDeploymentDescribeResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.describeCalls++
	if h.describeFn != nil {
		return h.describeFn(h.describeCalls)
	}
	return h.desc, h.descErr
}

func (h *fakeDeploymentHandle) DescribeVersion(_ context.Context, o client.WorkerDeploymentDescribeVersionOptions) (client.WorkerDeploymentVersionDescription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.versionErr[o.BuildID]; err != nil {
		return client.WorkerDeploymentVersionDescription{}, err
	}
	return h.versions[o.BuildID], nil
}

func (h *fakeDeploymentHandle) SetCurrentVersion(_ context.Context, o client.WorkerDeploymentSetCurrentVersionOptions) (client.WorkerDeploymentSetCurrentVersionResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.setCurrent = append(h.setCurrent, o)
	if h.setCurrentErr != nil {
		return client.WorkerDeploymentSetCurrentVersionResponse{}, h.setCurrentErr
	}
	return client.WorkerDeploymentSetCurrentVersionResponse{}, nil
}

func (h *fakeDeploymentHandle) SetRampingVersion(_ context.Context, o client.WorkerDeploymentSetRampingVersionOptions) (client.WorkerDeploymentSetRampingVersionResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.setRamping = append(h.setRamping, o)
	if h.setRampingErr != nil {
		return client.WorkerDeploymentSetRampingVersionResponse{}, h.setRampingErr
	}
	return client.WorkerDeploymentSetRampingVersionResponse{}, nil
}

type fakeDeploymentClient struct {
	client.WorkerDeploymentClient
	handle *fakeDeploymentHandle
	names  []string
}

func (c *fakeDeploymentClient) GetHandle(name string) client.WorkerDeploymentHandle {
	c.names = append(c.names, name)
	return c.handle
}

type fakeReleaseClient struct {
	deployments *fakeDeploymentClient

	mu          sync.Mutex
	channels    map[string]*workflowservice.DescribeTaskQueueResponse // by queue name
	channelErr  map[string]error
	routing     []*workflowservice.DescribeTaskQueueResponse // when set: consumed one per call; the last repeats
	channelReqs []*workflowservice.DescribeTaskQueueRequest
}

func (c *fakeReleaseClient) WorkerDeploymentClient() client.WorkerDeploymentClient {
	return c.deployments
}

func (c *fakeReleaseClient) DescribeTaskQueue(_ context.Context, in *workflowservice.DescribeTaskQueueRequest) (*workflowservice.DescribeTaskQueueResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.channelReqs = append(c.channelReqs, in)
	if len(c.routing) > 0 {
		answer := c.routing[0]
		if len(c.routing) > 1 {
			c.routing = c.routing[1:]
		}
		return answer, nil
	}
	name := in.GetTaskQueue().GetName()
	if err := c.channelErr[name]; err != nil {
		return nil, err
	}
	if answer, ok := c.channels[name]; ok {
		return answer, nil
	}
	return &workflowservice.DescribeTaskQueueResponse{}, nil
}

var releaseNow = time.Date(2026, 9, 24, 9, 15, 0, 0, time.UTC)

func newFakeReleaseCluster(t *testing.T, orkerQueue string) (*TemporalReleaseCluster, *fakeReleaseClient, *fakeDeploymentHandle) {
	t.Helper()
	handle := &fakeDeploymentHandle{
		versions:   map[string]client.WorkerDeploymentVersionDescription{},
		versionErr: map[string]error{},
	}
	fake := &fakeReleaseClient{
		deployments: &fakeDeploymentClient{handle: handle},
		channels:    map[string]*workflowservice.DescribeTaskQueueResponse{},
		channelErr:  map[string]error{},
	}
	cluster, err := newReleaseCluster(fake, nil, "orkstack", task.DefaultQueue, orkerQueue)
	must.OKf(t, err, "newReleaseCluster")
	cluster.Now = func() time.Time { return releaseNow }
	cluster.routingPoll = time.Millisecond
	return cluster, fake, handle
}

func version(build string) worker.WorkerDeploymentVersion {
	return worker.WorkerDeploymentVersion{DeploymentName: "orkstack", BuildID: build}
}

func versionPtr(build string) *worker.WorkerDeploymentVersion {
	v := version(build)
	return &v
}

// --- ObserveReleases --------------------------------------------------------

func TestObserveReleases_RolesAndDrainFromTheClustersRouting(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	currentSince := releaseNow.Add(-2 * time.Hour)
	rampingSince := releaseNow.Add(-10 * time.Minute)
	handle.desc = client.WorkerDeploymentDescribeResponse{
		ConflictToken: []byte("token-1"),
		Info: client.WorkerDeploymentInfo{
			Name: "orkstack",
			RoutingConfig: client.WorkerDeploymentRoutingConfig{
				CurrentVersion:           versionPtr("v2"),
				RampingVersion:           versionPtr("v3"),
				RampingVersionPercentage: 10,
			},
			VersionSummaries: []client.WorkerDeploymentVersionSummary{
				{Version: version("v0"), CreateTime: releaseNow.Add(-72 * time.Hour), DrainageStatus: client.WorkerDeploymentVersionDrainageStatusDrained},
				{Version: version("v1"), CreateTime: releaseNow.Add(-48 * time.Hour), DrainageStatus: client.WorkerDeploymentVersionDrainageStatusDraining},
				{Version: version("v2"), CreateTime: releaseNow.Add(-24 * time.Hour)},
				{Version: version("v3"), CreateTime: releaseNow.Add(-1 * time.Hour)},
				{Version: version("v4"), CreateTime: releaseNow.Add(-30 * time.Minute)},
				{Version: version("v5"), CreateTime: releaseNow.Add(-90 * time.Hour)},
			},
		},
	}
	checked := releaseNow.Add(-3 * time.Minute)
	handle.versions["v1"] = client.WorkerDeploymentVersionDescription{Info: client.WorkerDeploymentVersionInfo{
		RoutingChangedTime: releaseNow.Add(-2 * time.Hour),
		DrainageInfo:       &client.WorkerDeploymentVersionDrainageInfo{LastCheckedTime: checked},
	}}
	handle.versions["v2"] = client.WorkerDeploymentVersionDescription{Info: client.WorkerDeploymentVersionInfo{
		RoutingChangedTime: currentSince, CurrentSinceTime: currentSince,
	}}
	handle.versions["v3"] = client.WorkerDeploymentVersionDescription{Info: client.WorkerDeploymentVersionInfo{
		RoutingChangedTime: rampingSince, RampingSinceTime: rampingSince,
	}}
	handle.versions["v5"] = client.WorkerDeploymentVersionDescription{Info: client.WorkerDeploymentVersionInfo{
		RoutingChangedTime: releaseNow.Add(-5 * time.Minute),
	}}

	obs, err := cluster.ObserveReleases(context.Background())
	must.OKf(t, err, "ObserveReleases")
	if want := (Routing{Current: "v2", Ramping: "v3", RampPercent: 10}); obs.Routing != want {
		t.Fatalf("routing = %+v, want %+v", obs.Routing, want)
	}
	if string(obs.conflictToken) != "token-1" {
		t.Fatalf("conflict token = %q", obs.conflictToken)
	}
	if want := encodedRoutingToken("token-1"); obs.RoutingConflictToken != want || obs.RoutingRevision != 0 {
		t.Fatalf("routing baseline = revision %d, token %q; want revision 0, token %q",
			obs.RoutingRevision, obs.RoutingConflictToken, want)
	}
	if got, want := obs.RoutingBaseline(), (RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}); got != want {
		t.Fatalf("RoutingBaseline() = %+v, want %+v", got, want)
	}
	if !obs.RoutingBaseline().Valid() {
		t.Fatal("the observed routing baseline is not valid")
	}
	if !obs.CurrentSince.Equal(currentSince) || !obs.RampingSince.Equal(rampingSince) {
		t.Fatalf("since = %v / %v", obs.CurrentSince, obs.RampingSince)
	}
	byBuild := map[string]ObservedRelease{}
	for _, r := range obs.Releases {
		byBuild[r.BuildID] = r
	}
	wantDrain := map[string]orkstackv1.ReleaseDrainState{
		"v0": orkstackv1.ReleaseDrainState_RELEASE_DRAIN_STATE_DRAINED,
		"v1": orkstackv1.ReleaseDrainState_RELEASE_DRAIN_STATE_DRAINING,
		"v4": orkstackv1.ReleaseDrainState_RELEASE_DRAIN_STATE_UNSPECIFIED,
	}
	for build, want := range wantDrain {
		if got := byBuild[build].DrainState; got != want {
			t.Errorf("%s drain = %v, want %v", build, got, want)
		}
	}
	// v2 and v3 have changed routing too (they are current/ramping); what this
	// asserts is the PREVIOUS/CANDIDATE split among the others.
	for build, want := range map[string]bool{"v0": true, "v1": true, "v4": false, "v5": true} {
		if got := byBuild[build].HasServed; got != want {
			t.Errorf("%s HasServed = %v, want %v", build, got, want)
		}
	}
	if !byBuild["v1"].DrainCheckedAt.Equal(checked) {
		t.Errorf("v1 drain checked at %v, want %v", byBuild["v1"].DrainCheckedAt, checked)
	}
}

func TestObserveReleases_UnknownDeploymentIsNotVersioned(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	handle.descErr = serviceerror.NewNotFound("worker deployment orkstack not found")
	obs, err := cluster.ObserveReleases(context.Background())
	if !errors.Is(err, ErrNotVersioned) {
		t.Fatalf("err = %v, want ErrNotVersioned", err)
	}
	if obs.DeploymentName != "orkstack" {
		t.Fatalf("deployment name = %q", obs.DeploymentName)
	}
}

func TestObserveReleases_ADescribeVersionFailureKeepsTheRelease(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	handle.desc = client.WorkerDeploymentDescribeResponse{Info: client.WorkerDeploymentInfo{
		RoutingConfig: client.WorkerDeploymentRoutingConfig{CurrentVersion: versionPtr("v1")},
		VersionSummaries: []client.WorkerDeploymentVersionSummary{
			{Version: version("v1")}, {Version: version("v2")},
		},
	}}
	handle.versions["v1"] = client.WorkerDeploymentVersionDescription{Info: client.WorkerDeploymentVersionInfo{
		TaskQueuesInfos: []client.WorkerDeploymentTaskQueueInfo{{Name: "ork-tasks", Type: client.TaskQueueTypeActivity}},
	}}
	handle.versionErr["v2"] = serviceerror.NewUnavailable("frontend down")
	obs, err := cluster.ObserveReleases(context.Background())
	must.OKf(t, err, "ObserveReleases")
	if len(obs.Releases) != 2 {
		t.Fatalf("releases = %+v", obs.Releases)
	}
	for _, r := range obs.Releases {
		switch r.BuildID {
		case "v1":
			if r.DescribeErr != nil || !reflect.DeepEqual(r.RegisteredPools, []string{"main"}) {
				t.Errorf("v1 = %+v", r)
			}
		case "v2":
			if r.DescribeErr == nil {
				t.Errorf("v2 has no DescribeErr")
			}
		}
	}
}

// --- engine replicas --------------------------------------------------------

func TestEngineReplicas_CountFreshWorkflowPollersByRelease(t *testing.T) {
	cluster, fake, _ := newFakeReleaseCluster(t, "")
	fresh := timestamppb.New(releaseNow.Add(-5 * time.Second))
	stale := timestamppb.New(releaseNow.Add(-5 * time.Minute))
	poller := func(identity string, at *timestamppb.Timestamp, deployment, build string) *taskqueuepb.PollerInfo {
		info := &taskqueuepb.PollerInfo{Identity: identity, LastAccessTime: at}
		if build != "" {
			info.DeploymentOptions = &deploymentpb.WorkerDeploymentOptions{DeploymentName: deployment, BuildId: build,
				WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED}
		}
		return info
	}
	fake.channels[task.DefaultQueue] = &workflowservice.DescribeTaskQueueResponse{Pollers: []*taskqueuepb.PollerInfo{
		poller("1@a", fresh, "orkstack", "v1"),
		poller("2@b", fresh, "orkstack", "v1"),
		poller("9@x", fresh, "other", "v1"),
		poller("1@a", fresh, "orkstack", "v1"), // one process, two records
		poller("3@c", fresh, "orkstack", "v2"),
		poller("4@d", stale, "orkstack", "v2"),
		poller("5@e", fresh, "", ""),
	}}
	got, err := cluster.engineReplicas(context.Background())
	must.OKf(t, err, "engineReplicas")
	if want := map[string]int{"v1": 2, "v2": 1, "": 1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("replicas = %v, want %v", got, want)
	}
	req := fake.channelReqs[0]
	if req.GetTaskQueue().GetName() != task.DefaultQueue || req.GetTaskQueueType() != enumspb.TASK_QUEUE_TYPE_WORKFLOW ||
		!asksDefaultMode(req) {
		t.Fatalf("request = %v", req)
	}

	failing, fake2, _ := newFakeReleaseCluster(t, "")
	fake2.channelErr[task.DefaultQueue] = serviceerror.NewUnavailable("down")
	if _, err := failing.engineReplicas(context.Background()); err == nil {
		t.Fatal("a failed read was reported as a count")
	}
}

// --- registered pools -------------------------------------------------------

func TestRegisteredPools_TranslateThroughTheOnlyMapping(t *testing.T) {
	infos := []client.WorkerDeploymentTaskQueueInfo{
		{Name: "ork-tasks", Type: client.TaskQueueTypeWorkflow},
		{Name: "ork-tasks", Type: client.TaskQueueTypeActivity},
		{Name: "ork-pool-gpu", Type: client.TaskQueueTypeActivity},
		{Name: "ork-pool-build__internal_session_creation", Type: client.TaskQueueTypeActivity},
		{Name: "ork-tasks-agent", Type: client.TaskQueueTypeActivity},
	}
	cluster, _, _ := newFakeReleaseCluster(t, "")
	if got := cluster.registeredPools(infos); !reflect.DeepEqual(got, []string{"gpu", "main"}) {
		t.Fatalf("default route ork-tasks: pools = %v", got)
	}
	gpuDefault, _, _ := newFakeReleaseCluster(t, "ork-pool-gpu")
	got := gpuDefault.registeredPools([]client.WorkerDeploymentTaskQueueInfo{{Name: "ork-pool-gpu", Type: client.TaskQueueTypeActivity}})
	if !reflect.DeepEqual(got, []string{"gpu"}) {
		t.Fatalf("default route ork-pool-gpu: pools = %v", got)
	}
	got = gpuDefault.registeredPools([]client.WorkerDeploymentTaskQueueInfo{{Name: "ork-tasks", Type: client.TaskQueueTypeActivity}})
	if !reflect.DeepEqual(got, []string{"main"}) {
		t.Fatalf("default route ork-pool-gpu, ork-tasks: pools = %v", got)
	}
}

// --- pool use ---------------------------------------------------------------

func TestPoolUse_InUseByPollerBacklogOrRate(t *testing.T) {
	fresh := timestamppb.New(releaseNow.Add(-5 * time.Second))
	stale := timestamppb.New(releaseNow.Add(-5 * time.Minute))
	describe := func(at *timestamppb.Timestamp, stats *taskqueuepb.TaskQueueStats) *workflowservice.DescribeTaskQueueResponse {
		return &workflowservice.DescribeTaskQueueResponse{
			Pollers: []*taskqueuepb.PollerInfo{{Identity: "orker@a", LastAccessTime: at}},
			Stats:   stats,
		}
	}
	cases := []struct {
		name    string
		desc    *workflowservice.DescribeTaskQueueResponse
		err     error
		inUse   bool
		wantErr bool
	}{
		{"fresh poller", describe(fresh, &taskqueuepb.TaskQueueStats{}), nil, true, false},
		{"stale poller, backlog 3", describe(stale, &taskqueuepb.TaskQueueStats{ApproximateBacklogCount: 3}), nil, true, false},
		{"add rate 0.2", describe(stale, &taskqueuepb.TaskQueueStats{TasksAddRate: 0.2}), nil, true, false},
		{"stale and zero", describe(stale, &taskqueuepb.TaskQueueStats{}), nil, false, false},
		{"every stats nil", describe(stale, nil), nil, false, true},
		{"describe error", nil, serviceerror.NewUnavailable("down"), false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cluster, fake, _ := newFakeReleaseCluster(t, "")
			if tc.desc != nil {
				fake.channels["ork-pool-build"] = tc.desc
			}
			if tc.err != nil {
				fake.channelErr["ork-pool-build"] = tc.err
			}
			use := cluster.describePoolUse(context.Background(), "build")
			if use.InUse() != tc.inUse || (use.Err != nil) != tc.wantErr {
				t.Fatalf("use = %+v, in use %v; want in use %v, err %v", use, use.InUse(), tc.inUse, tc.wantErr)
			}
			req := fake.channelReqs[0]
			if req.GetTaskQueue().GetName() != "ork-pool-build" || !req.GetReportStats() ||
				req.GetTaskQueueType() != enumspb.TASK_QUEUE_TYPE_ACTIVITY {
				t.Fatalf("request = %v", req)
			}
		})
	}
}

// --- runs on a release ------------------------------------------------------

type fakeReleaseIndex struct {
	runReadClient
	count   int64
	infos   []*workflowpb.WorkflowExecutionInfo
	counts  []string
	lists   []*workflowservice.ListWorkflowExecutionsRequest
	listErr error
	// countErr, when set, fails every count.
	countErr error
}

func (f *fakeReleaseIndex) CountWorkflow(_ context.Context, in *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	f.counts = append(f.counts, in.GetQuery())
	if f.countErr != nil {
		return nil, f.countErr
	}
	// No chain switched in the last hour: the recent-continuation count is 0.
	if !strings.Contains(in.GetQuery(), "NOT IN") && strings.Contains(in.GetQuery(), `ExecutionStatus = "ContinuedAsNew"`) {
		return &workflowservice.CountWorkflowExecutionsResponse{}, nil
	}
	return &workflowservice.CountWorkflowExecutionsResponse{Count: f.count}, nil
}

func (f *fakeReleaseIndex) ListWorkflow(_ context.Context, in *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	f.lists = append(f.lists, in)
	if f.listErr != nil {
		return nil, f.listErr
	}
	n := int(in.GetPageSize())
	if n > len(f.infos) {
		n = len(f.infos)
	}
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: f.infos[:n]}, nil
}

func TestReleaseRunsQuery_IsTheIndexedVersion(t *testing.T) {
	// No status term: the count and the listing add the live-run predicate.
	want := `WorkflowType = "RunWorkflow" AND TemporalWorkerDeploymentVersion = "orkstack:v2"`
	if got := releaseRunsQuery("orkstack:v2"); got != want {
		t.Fatalf("query = %s\nwant    %s", got, want)
	}
}

func TestReleaseRuns_CountsAndListsNewestShallowRuns(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	memo := func(fields map[string]string) *commonpb.Memo {
		out := &commonpb.Memo{Fields: map[string]*commonpb.Payload{}}
		for k, v := range fields {
			p, err := dc.ToPayload(v)
			must.OK(t, err)
			out.Fields[k] = p
		}
		return out
	}
	index := &fakeReleaseIndex{count: 14}
	for i := 0; i < 14; i++ {
		index.infos = append(index.infos, &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: fmt.Sprintf("ork-%02d", i)},
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime: timestamppb.New(releaseNow.Add(-time.Duration(i) * time.Minute)),
			Memo: memo(map[string]string{
				MemoNamespace: "payments", MemoOrkflowName: "nightly-build", MemoOrkflowVersion: "4",
			}),
		})
	}
	reader := newRunReader(index, dc)
	n, runs, err := reader.ReleaseRuns(context.Background(), "orkstack", "v2", 10)
	must.OKf(t, err, "ReleaseRuns")
	if n != 14 || len(runs) != 10 {
		t.Fatalf("n = %d, runs = %d; want 14 and 10", n, len(runs))
	}
	if len(index.lists) != 1 || index.lists[0].GetPageSize() != 10 {
		t.Fatalf("lists = %v", index.lists)
	}
	base := releaseRunsQuery("orkstack:v2")
	if index.counts[0] != base+" AND "+openExecutionsPredicate() ||
		!strings.HasPrefix(index.lists[0].GetQuery(), base+" AND (ExecutionStatus NOT IN") {
		t.Fatalf("queries = %q / %q", index.counts[0], index.lists[0].GetQuery())
	}
	first := runs[0]
	if first.GetId() != "ork-00" || first.GetNamespace() != "payments" || first.GetOrkflowName() != "nightly-build" ||
		first.GetOrkflowVersion() != "4" || first.GetStatus() != orkstackv1.Status_STATUS_RUNNING {
		t.Fatalf("first run = %v", first)
	}
	if !sort.SliceIsSorted(runs, func(i, j int) bool {
		return runs[i].GetCreatedAt().AsTime().After(runs[j].GetCreatedAt().AsTime())
	}) {
		t.Fatalf("runs are not newest first")
	}

	if _, _, err := reader.ReleaseRuns(context.Background(), "orkstack", `v"2`, 10); err == nil {
		t.Fatalf("a build id with a quote was asked of the index")
	}
}

func TestRoutingRevision_EqualExactlyWhenRoutingIsEqual(t *testing.T) {
	routings := []Routing{
		{}, {Current: "v1"}, {Current: "v1", Ramping: "v2", RampPercent: 10},
		{Current: "v1", Ramping: "v2", RampPercent: 10.5}, {Current: "v1", Ramping: "v2", RampPercent: 20},
		{Current: "v2", Ramping: "v1", RampPercent: 10}, {Ramping: "v1", RampPercent: 10},
	}
	for i, a := range routings {
		for j, b := range routings {
			if (a.Revision() == b.Revision()) != (i == j) {
				t.Errorf("%+v vs %+v: revisions %q / %q", a, b, a.Revision(), b.Revision())
			}
		}
	}
	first, second := Routing{Current: "v1"}, Routing{Current: "v1"}
	if first.Revision() != second.Revision() {
		t.Fatal("equal routings differ")
	}
}

// --- routing baseline and fence ---------------------------------------------

// encodedRoutingToken is how RoutingBaseline.RoutingConflictToken encodes the
// raw conflict token.
func encodedRoutingToken(token string) string {
	if token == "" {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(token))
}

// routingDescribe is one deployment Describe answer with the given raw
// conflict token and routing.
func routingDescribe(token, current, ramping string, percent float32) client.WorkerDeploymentDescribeResponse {
	desc := client.WorkerDeploymentDescribeResponse{}
	if token != "" {
		desc.ConflictToken = []byte(token)
	}
	if current != "" {
		desc.Info.RoutingConfig.CurrentVersion = versionPtr(current)
	}
	if ramping != "" {
		desc.Info.RoutingConfig.RampingVersion = versionPtr(ramping)
		desc.Info.RoutingConfig.RampingVersionPercentage = percent
	}
	return desc
}

func TestObserveReleases_NoConflictTokenLeavesBaselineInvalid(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	handle.desc = client.WorkerDeploymentDescribeResponse{Info: client.WorkerDeploymentInfo{
		RoutingConfig: client.WorkerDeploymentRoutingConfig{CurrentVersion: versionPtr("v1")},
	}}
	obs, err := cluster.ObserveReleases(context.Background())
	must.OKf(t, err, "ObserveReleases")
	if obs.RoutingRevision != 0 || obs.RoutingConflictToken != "" || obs.RoutingBaseline().Valid() {
		t.Fatalf("baseline = revision %d token %q (valid %v), want an invalid zero baseline",
			obs.RoutingRevision, obs.RoutingConflictToken, obs.RoutingBaseline().Valid())
	}
}

func TestRoutingBaseline_Valid(t *testing.T) {
	for _, tc := range []struct {
		name string
		b    RoutingBaseline
		want bool
	}{
		{"neither", RoutingBaseline{}, false},
		{"revision only", RoutingBaseline{Revision: 1}, true},
		{"token only", RoutingBaseline{ConflictToken: "tok"}, true},
		{"both", RoutingBaseline{Revision: 1, ConflictToken: "tok"}, true},
		{"negative revision", RoutingBaseline{Revision: -1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.b.Valid(); got != tc.want {
				t.Fatalf("%+v.Valid() = %v, want %v", tc.b, got, tc.want)
			}
		})
	}
}

func TestRoutingBaselineAdvanced(t *testing.T) {
	token := encodedRoutingToken("t1")
	for _, tc := range []struct {
		name         string
		prior, after RoutingBaseline
		want         bool
	}{
		{"token changed", RoutingBaseline{ConflictToken: token}, RoutingBaseline{ConflictToken: encodedRoutingToken("t2")}, true},
		{"token same", RoutingBaseline{ConflictToken: token}, RoutingBaseline{ConflictToken: token}, false},
		{"token absent after", RoutingBaseline{ConflictToken: token}, RoutingBaseline{}, false},
		{"revision advanced", RoutingBaseline{Revision: 4, ConflictToken: token}, RoutingBaseline{Revision: 5, ConflictToken: token}, true},
		{"revision same even with token changed", RoutingBaseline{Revision: 4, ConflictToken: token}, RoutingBaseline{Revision: 4, ConflictToken: encodedRoutingToken("t2")}, false},
		{"revision behind", RoutingBaseline{Revision: 4}, RoutingBaseline{Revision: 3}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := routingBaselineAdvanced(tc.prior, tc.after); got != tc.want {
				t.Fatalf("routingBaselineAdvanced(%+v, %+v) = %v, want %v", tc.prior, tc.after, got, tc.want)
			}
		})
	}
}

func TestFenceRouting_AdvancesConflictTokenAndReturnsTheNewBaseline(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	handle.describeFn = func(call int) (client.WorkerDeploymentDescribeResponse, error) {
		switch call {
		case 1:
			return routingDescribe("token-1", "v1", "", 0), nil
		case 2:
			return routingDescribe("token-2", "v2", "", 0), nil
		default:
			t.Errorf("unexpected Describe call %d", call)
			return client.WorkerDeploymentDescribeResponse{}, nil
		}
	}
	prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
	var chosen Routing
	got, err := cluster.FenceRouting(context.Background(), prior, func(current Routing) (Routing, bool) {
		chosen = current
		return Routing{Current: "v2"}, true
	})
	must.OKf(t, err, "FenceRouting")
	if chosen != (Routing{Current: "v1"}) {
		t.Fatalf("choose saw %+v, want current v1", chosen)
	}
	if want := (RoutingBaseline{ConflictToken: encodedRoutingToken("token-2")}); got != want {
		t.Fatalf("baseline = %+v, want %+v", got, want)
	}
	if handle.describeCalls != 2 {
		t.Fatalf("describes = %d, want 2", handle.describeCalls)
	}
	if len(handle.setCurrent) != 1 || len(handle.setRamping) != 0 {
		t.Fatalf("writes: current %d, ramping %d", len(handle.setCurrent), len(handle.setRamping))
	}
	call := handle.setCurrent[0]
	if call.BuildID != "v2" || string(call.ConflictToken) != "token-1" ||
		call.IgnoreMissingTaskQueues || call.AllowNoPollers {
		t.Fatalf("write = %+v", call)
	}
}

func TestFenceRouting_WritesRampingChange(t *testing.T) {
	for _, tc := range []struct {
		name        string
		from, to    Routing
		wantBuild   string
		wantPercent float32
	}{
		{"change the ramp", Routing{Current: "v1", Ramping: "v2", RampPercent: 10},
			Routing{Current: "v1", Ramping: "v3", RampPercent: 25}, "v3", 25},
		{"stop the ramp", Routing{Current: "v1", Ramping: "v2", RampPercent: 10},
			Routing{Current: "v1"}, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster, _, handle := newFakeReleaseCluster(t, "")
			handle.describeFn = func(call int) (client.WorkerDeploymentDescribeResponse, error) {
				switch call {
				case 1:
					return routingDescribe("token-1", tc.from.Current, tc.from.Ramping, tc.from.RampPercent), nil
				case 2:
					return routingDescribe("token-2", tc.to.Current, tc.to.Ramping, tc.to.RampPercent), nil
				default:
					return client.WorkerDeploymentDescribeResponse{}, nil
				}
			}
			prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
			got, err := cluster.FenceRouting(context.Background(), prior, func(current Routing) (Routing, bool) {
				if current != tc.from {
					t.Fatalf("choose saw %+v, want %+v", current, tc.from)
				}
				return tc.to, true
			})
			must.OKf(t, err, "FenceRouting")
			if want := (RoutingBaseline{ConflictToken: encodedRoutingToken("token-2")}); got != want {
				t.Fatalf("baseline = %+v, want %+v", got, want)
			}
			if len(handle.setRamping) != 1 || len(handle.setCurrent) != 0 {
				t.Fatalf("writes: current %d, ramping %d", len(handle.setCurrent), len(handle.setRamping))
			}
			call := handle.setRamping[0]
			if call.BuildID != tc.wantBuild || call.Percentage != tc.wantPercent || string(call.ConflictToken) != "token-1" {
				t.Fatalf("write = %+v, want build %q percent %g with the fresh token", call, tc.wantBuild, tc.wantPercent)
			}
		})
	}
}

func TestFenceRouting_SameTargetStillWritesAndMustAdvanceTheBaseline(t *testing.T) {
	for _, tc := range []struct {
		name    string
		after   string
		wantErr bool
	}{
		{"write advances the token", "token-2", false},
		{"unchanged token fails closed", "token-1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster, _, handle := newFakeReleaseCluster(t, "")
			handle.describeFn = func(call int) (client.WorkerDeploymentDescribeResponse, error) {
				switch call {
				case 1:
					return routingDescribe("token-1", "v1", "", 0), nil
				case 2:
					return routingDescribe(tc.after, "v1", "", 0), nil
				default:
					return client.WorkerDeploymentDescribeResponse{}, nil
				}
			}
			prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
			got, err := cluster.FenceRouting(context.Background(), prior, func(current Routing) (Routing, bool) {
				if current != (Routing{Current: "v1"}) {
					t.Fatalf("choose saw %+v, want v1", current)
				}
				return current, true
			})
			if len(handle.setCurrent) != 1 || len(handle.setRamping) != 0 {
				t.Fatalf("writes: current %d, ramping %d; the fence must still attempt one write",
					len(handle.setCurrent), len(handle.setRamping))
			}
			call := handle.setCurrent[0]
			if call.BuildID != "v1" || string(call.ConflictToken) != "token-1" {
				t.Fatalf("write = %+v, want current v1 with the fresh token", call)
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("a fence write that left the baseline unchanged was accepted")
				}
				if got != (RoutingBaseline{}) {
					t.Fatalf("failed fence returned baseline %+v", got)
				}
				return
			}
			must.OKf(t, err, "FenceRouting")
			if want := (RoutingBaseline{ConflictToken: encodedRoutingToken("token-2")}); got != want {
				t.Fatalf("baseline = %+v, want %+v", got, want)
			}
		})
	}
}

func TestFenceRouting_NoSafeTargetFailsWithoutWrite(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	handle.desc = routingDescribe("token-1", "v1", "", 0)
	prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
	called := false
	got, err := cluster.FenceRouting(context.Background(), prior, func(Routing) (Routing, bool) {
		called = true
		return Routing{}, false
	})
	if err == nil {
		t.Fatal("choose reporting no safe target was accepted")
	}
	if !called {
		t.Fatal("choose was not called")
	}
	if got != (RoutingBaseline{}) || handle.describeCalls != 1 || len(handle.setCurrent) != 0 || len(handle.setRamping) != 0 {
		t.Fatalf("failed fence returned %+v after %d describes and %d/%d writes",
			got, handle.describeCalls, len(handle.setCurrent), len(handle.setRamping))
	}
}

func TestFenceRouting_InvalidPriorFailsBeforeAnyClusterCall(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	called := false
	got, err := cluster.FenceRouting(context.Background(), RoutingBaseline{}, func(Routing) (Routing, bool) {
		called = true
		return Routing{Current: "v2"}, true
	})
	if err == nil {
		t.Fatal("a reservation with no routing baseline was fenced")
	}
	if called || handle.describeCalls != 0 || len(handle.setCurrent) != 0 || len(handle.setRamping) != 0 {
		t.Fatalf("invalid prior reached the cluster: choose %v, describes %d, writes %d/%d",
			called, handle.describeCalls, len(handle.setCurrent), len(handle.setRamping))
	}
	if got != (RoutingBaseline{}) {
		t.Fatalf("failed fence returned baseline %+v", got)
	}
}

func TestFenceRouting_InvalidFreshBaselineFailsClosed(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	handle.desc = routingDescribe("", "v1", "", 0)
	prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
	called := false
	got, err := cluster.FenceRouting(context.Background(), prior, func(Routing) (Routing, bool) {
		called = true
		return Routing{Current: "v2"}, true
	})
	if err == nil {
		t.Fatal("a fresh Describe with no baseline was fenced")
	}
	if called {
		t.Fatal("choose was called without a fresh baseline")
	}
	if got != (RoutingBaseline{}) || handle.describeCalls != 1 || len(handle.setCurrent) != 0 || len(handle.setRamping) != 0 {
		t.Fatalf("failed fence returned %+v after %d describes and %d/%d writes",
			got, handle.describeCalls, len(handle.setCurrent), len(handle.setRamping))
	}
}

func TestFenceRouting_DescribeFailureFailsClosed(t *testing.T) {
	t.Run("fresh describe", func(t *testing.T) {
		cluster, _, handle := newFakeReleaseCluster(t, "")
		handle.descErr = serviceerror.NewUnavailable("down")
		prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
		called := false
		got, err := cluster.FenceRouting(context.Background(), prior, func(Routing) (Routing, bool) {
			called = true
			return Routing{Current: "v2"}, true
		})
		if err == nil || called || got != (RoutingBaseline{}) {
			t.Fatalf("fresh Describe failure: baseline %+v, err %v, choose called %v", got, err, called)
		}
		if len(handle.setCurrent) != 0 || len(handle.setRamping) != 0 {
			t.Fatal("a write was attempted after the fresh Describe failed")
		}
	})

	t.Run("describe after the write", func(t *testing.T) {
		cluster, _, handle := newFakeReleaseCluster(t, "")
		handle.describeFn = func(call int) (client.WorkerDeploymentDescribeResponse, error) {
			if call == 1 {
				return routingDescribe("token-1", "v1", "", 0), nil
			}
			return client.WorkerDeploymentDescribeResponse{}, serviceerror.NewUnavailable("down")
		}
		prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
		got, err := cluster.FenceRouting(context.Background(), prior, func(Routing) (Routing, bool) {
			return Routing{Current: "v2"}, true
		})
		if err == nil || got != (RoutingBaseline{}) {
			t.Fatalf("post-write Describe failure: baseline %+v, err %v", got, err)
		}
		if len(handle.setCurrent) != 1 || handle.describeCalls != 2 {
			t.Fatalf("writes %d, describes %d; want 1 and 2", len(handle.setCurrent), handle.describeCalls)
		}
	})
}

func TestFenceRouting_WriteFailureFailsClosed(t *testing.T) {
	t.Run("current", func(t *testing.T) {
		cluster, _, handle := newFakeReleaseCluster(t, "")
		handle.desc = routingDescribe("token-1", "v1", "", 0)
		handle.setCurrentErr = serviceerror.NewUnavailable("down")
		prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
		got, err := cluster.FenceRouting(context.Background(), prior, func(Routing) (Routing, bool) {
			return Routing{Current: "v2"}, true
		})
		if err == nil || got != (RoutingBaseline{}) {
			t.Fatalf("write failure: baseline %+v, err %v", got, err)
		}
		if len(handle.setCurrent) != 1 || handle.describeCalls != 1 {
			t.Fatalf("writes %d, describes %d; want 1 and 1", len(handle.setCurrent), handle.describeCalls)
		}
	})

	t.Run("ramping", func(t *testing.T) {
		cluster, _, handle := newFakeReleaseCluster(t, "")
		handle.desc = routingDescribe("token-1", "v1", "", 0)
		handle.setRampingErr = serviceerror.NewUnavailable("down")
		prior := RoutingBaseline{ConflictToken: encodedRoutingToken("token-1")}
		got, err := cluster.FenceRouting(context.Background(), prior, func(Routing) (Routing, bool) {
			return Routing{Current: "v1", Ramping: "v2", RampPercent: 25}, true
		})
		if err == nil || got != (RoutingBaseline{}) {
			t.Fatalf("ramping write failure: baseline %+v, err %v", got, err)
		}
		if len(handle.setRamping) != 1 || len(handle.setCurrent) != 0 || handle.describeCalls != 1 {
			t.Fatalf("writes current %d ramping %d, describes %d; want 0, 1 and 1",
				len(handle.setCurrent), len(handle.setRamping), handle.describeCalls)
		}
	})
}

// TestFenceRouting_NumericRevisionMustAdvance exercises the same fence over a
// cluster Describe that exposes a numeric routing revision (the SDK's client
// response does not): a revision must strictly advance, and a changed opaque
// token does not substitute for it once the reservation recorded a revision.
func TestFenceRouting_NumericRevisionMustAdvance(t *testing.T) {
	prior := RoutingBaseline{Revision: 5, ConflictToken: encodedRoutingToken("token-old")}
	for _, tc := range []struct {
		name  string
		after RoutingBaseline
		ok    bool
	}{
		{"revision advanced", RoutingBaseline{Revision: 6, ConflictToken: prior.ConflictToken}, true},
		{"revision unchanged", RoutingBaseline{Revision: 5, ConflictToken: encodedRoutingToken("token-new")}, false},
		{"revision behind", RoutingBaseline{Revision: 4}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster, _, _ := newFakeReleaseCluster(t, "")
			fresh := routingSnapshot{
				routing:  Routing{Current: "v1"},
				baseline: prior,
				token:    []byte("token-old"),
			}
			after := routingSnapshot{routing: Routing{Current: "v2"}, baseline: tc.after}
			describes := 0
			describe := func(context.Context) (routingSnapshot, error) {
				describes++
				if describes == 1 {
					return fresh, nil
				}
				return after, nil
			}
			var wrote string
			setCurrent := func(_ context.Context, build string, token []byte) error {
				wrote = build
				if string(token) != "token-old" {
					t.Fatalf("write token = %q, want token-old", token)
				}
				return nil
			}
			got, err := cluster.fenceRouting(context.Background(), prior,
				func(current Routing) (Routing, bool) {
					if current != (Routing{Current: "v1"}) {
						t.Fatalf("choose saw %+v, want v1", current)
					}
					return Routing{Current: "v2"}, true
				}, describe, setCurrent, nil)
			if tc.ok {
				must.OKf(t, err, "fenceRouting")
				if got != tc.after {
					t.Fatalf("baseline = %+v, want %+v", got, tc.after)
				}
				if wrote != "v2" {
					t.Fatalf("wrote current %q, want v2", wrote)
				}
				return
			}
			if err == nil {
				t.Fatalf("baseline %+v was accepted as advanced past %+v", tc.after, prior)
			}
			if got != (RoutingBaseline{}) {
				t.Fatalf("failed fence returned baseline %+v", got)
			}
		})
	}
}

// --- writes -----------------------------------------------------------------

func TestSetRouting_KeepsTheClustersOwnGuards(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	obs := ReleaseObservation{Routing: Routing{Current: "v1"}, conflictToken: []byte("tok")}
	must.OKf(t, cluster.SetRouting(context.Background(), obs, Routing{Current: "v2"}), "SetRouting")
	if len(handle.setCurrent) != 1 || len(handle.setRamping) != 0 {
		t.Fatalf("calls: current %d, ramping %d", len(handle.setCurrent), len(handle.setRamping))
	}
	call := handle.setCurrent[0]
	if call.BuildID != "v2" || string(call.ConflictToken) != "tok" || call.IgnoreMissingTaskQueues || call.AllowNoPollers {
		t.Fatalf("call = %+v", call)
	}
}

func TestSetRouting_StoppingARampUnsetsTheRampingRelease(t *testing.T) {
	cluster, _, handle := newFakeReleaseCluster(t, "")
	obs := ReleaseObservation{Routing: Routing{Current: "v1", Ramping: "v2", RampPercent: 10}, conflictToken: []byte("tok")}
	must.OKf(t, cluster.SetRouting(context.Background(), obs, Routing{Current: "v1"}), "SetRouting")
	if len(handle.setRamping) != 1 || len(handle.setCurrent) != 0 {
		t.Fatalf("calls: current %d, ramping %d", len(handle.setCurrent), len(handle.setRamping))
	}
	call := handle.setRamping[0]
	if call.BuildID != "" || call.Percentage != 0 || string(call.ConflictToken) != "tok" ||
		call.IgnoreMissingTaskQueues || call.AllowNoPollers {
		t.Fatalf("call = %+v", call)
	}
}

func TestAwaitRouting_ReadsTheEngineChannelInDefaultMode(t *testing.T) {
	routed := func(current string) *workflowservice.DescribeTaskQueueResponse {
		return &workflowservice.DescribeTaskQueueResponse{VersioningInfo: &taskqueuepb.TaskQueueVersioningInfo{
			CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "orkstack", BuildId: current},
		}}
	}
	cluster, fake, _ := newFakeReleaseCluster(t, "")
	fake.routing = []*workflowservice.DescribeTaskQueueResponse{routed("v1"), routed("v1"), routed("v2")}
	ok, err := cluster.AwaitRouting(context.Background(), Routing{Current: "v2"}, 5*time.Second)
	if err != nil || !ok {
		t.Fatalf("AwaitRouting = %v, %v", ok, err)
	}
	if len(fake.channelReqs) != 3 {
		t.Fatalf("polls = %d, want 3", len(fake.channelReqs))
	}
	req := fake.channelReqs[0]
	if req.GetTaskQueue().GetName() != task.DefaultQueue || req.GetTaskQueueType() != enumspb.TASK_QUEUE_TYPE_WORKFLOW ||
		!asksDefaultMode(req) {
		t.Fatalf("request = %v", req)
	}

	never, fake2, _ := newFakeReleaseCluster(t, "")
	fake2.routing = []*workflowservice.DescribeTaskQueueResponse{routed("v1")}
	start := time.Now()
	ok, err = never.AwaitRouting(context.Background(), Routing{Current: "v2"}, 50*time.Millisecond)
	if ok || err != nil {
		t.Fatalf("never matching: %v, %v", ok, err)
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Fatalf("returned before within elapsed")
	}
}
