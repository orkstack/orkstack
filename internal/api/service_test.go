package api_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"go.temporal.io/api/serviceerror"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// fakeStarter records started runs instead of talking to Temporal.
type fakeStarter struct {
	mu       sync.Mutex
	started  []string
	inputs   []map[string]any
	plans    []engine.RunPlan
	orkflows []*orkstackv1.Orkflow
	canceled []string
	// cancelRequests is each CancelRun's request, in call order; cancelErr is
	// what every CancelRun returns.
	cancelRequests []engine.CancelRequest
	cancelErr      error
	// cancelErrFor is what CancelRun returns for one run, before cancelErr.
	cancelErrFor map[string]error
	// onCancel, when set, runs first in every CancelRun, outside the lock.
	onCancel func(runID string)
	err      error
	// signals is every resolution delivered, in order, and signalErr makes
	// delivery fail. onSignal, when set, runs inside the delivery — what a
	// test uses to observe ordering against the store.
	signals   []*orkstackv1.AwaitSignal
	signalIDs []string
	signalErr error
	onSignal  func(runID string, sig *orkstackv1.AwaitSignal)
	// pauses is every pause request delivered, in order, with pauseRunIDs
	// the run each went to; pauseErr makes delivery fail.
	pauses      []*orkstackv1.RunPauseSignal
	pauseRunIDs []string
	pauseErr    error

	// cluster, when set, is a stand-in cluster several replicas' starters
	// share: a run id is started at most once across all of them, and
	// FirstStart reads it. Without one, the starter is its own cluster.
	cluster *fakeCluster
}

// fakeCluster is the run ids a test's cluster holds, with the idempotency
// fingerprint each first start carried.
type fakeCluster struct {
	mu   sync.Mutex
	held map[string]string
}

func (c *fakeCluster) start(runID, fingerprint string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, taken := c.held[runID]; taken {
		return errors.Join(engine.ErrRunIDTaken, fmt.Errorf("run %s already started", runID))
	}
	if c.held == nil {
		c.held = map[string]string{}
	}
	c.held[runID] = fingerprint
	return nil
}

func (c *fakeCluster) FirstStart(_ context.Context, runID string) (engine.FirstStartRead, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fp, held := c.held[runID]
	return engine.FirstStartRead{Held: held, Fingerprint: fp}, nil
}

// FirstStart reads the starter's cluster: its shared one, or the runs it
// started itself.
func (f *fakeStarter) FirstStart(ctx context.Context, runID string) (engine.FirstStartRead, error) {
	if f.cluster != nil {
		return f.cluster.FirstStart(ctx, runID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, id := range f.started {
		if id == runID {
			return engine.FirstStartRead{Held: true, Fingerprint: f.plans[i].IdempotencyFingerprint}, nil
		}
	}
	return engine.FirstStartRead{}, nil
}

func (f *fakeStarter) SignalPause(_ context.Context, runID string, sig *orkstackv1.RunPauseSignal) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pauseErr != nil {
		return f.pauseErr
	}
	f.pauses = append(f.pauses, sig)
	f.pauseRunIDs = append(f.pauseRunIDs, runID)
	return nil
}

func (f *fakeStarter) SignalAwait(_ context.Context, runID string, sig *orkstackv1.AwaitSignal) error {
	f.mu.Lock()
	onSignal := f.onSignal
	err := f.signalErr
	f.mu.Unlock()
	if onSignal != nil {
		onSignal(runID, sig)
	}
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.signals = append(f.signals, sig)
	f.signalIDs = append(f.signalIDs, runID)
	return nil
}

func (f *fakeStarter) delivered() []*orkstackv1.AwaitSignal {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*orkstackv1.AwaitSignal(nil), f.signals...)
}

func (f *fakeStarter) StartRun(
	_ context.Context,
	runID string,
	wf *orkstackv1.Orkflow,
	input *orkstackv1.Payload,
	plan engine.RunPlan,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if f.cluster != nil {
		if err := f.cluster.start(runID, plan.IdempotencyFingerprint); err != nil {
			return err
		}
	}
	f.started = append(f.started, runID)
	f.inputs = append(f.inputs, input.GetData().AsMap())
	f.plans = append(f.plans, plan)
	f.orkflows = append(f.orkflows, wf)
	return nil
}

func (f *fakeStarter) CancelRun(_ context.Context, runID string, request engine.CancelRequest) error {
	f.mu.Lock()
	hook := f.onCancel
	f.mu.Unlock()
	if hook != nil {
		hook(runID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceled = append(f.canceled, runID)
	f.cancelRequests = append(f.cancelRequests, request)
	if err, ok := f.cancelErrFor[runID]; ok {
		return err
	}
	return f.cancelErr
}

func (f *fakeStarter) startedRuns() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.started...)
}

func (f *fakeStarter) canceledRuns() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.canceled...)
}

func (f *fakeStarter) startedInputs() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.inputs...)
}

type fixture struct {
	svc     *api.Service
	bus     *engine.EventBus
	runs    *engine.RunStore
	starter *fakeStarter
	baseURL string
	client  *http.Client
}

// newFixture starts the real h2c server on a loopback port and returns
// connect-go clients wired to it over unencrypted HTTP/2.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	return newFixtureWithNotifier(t, nil)
}

// newFixtureWithNotifier is newFixture with run transitions announced to
// notifier, which is how the service is wired in production.
func newFixtureWithNotifier(t *testing.T, notifier engine.RunNotifier) *fixture {
	t.Helper()
	return newFixtureWith(t, func(cfg *api.Config) { cfg.Notifier = notifier })
}

// newFixtureWith is newFixture with the Service's configuration adjusted by
// configure before it is built — a namespace registry, say — so a test can
// drive a real server over a deployment shaped the way it needs.
func testIncarnationStore(t *testing.T) *artifacts.IncarnationStore {
	t.Helper()
	ids, err := artifacts.NewIncarnationStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatalf("open test incarnation store: %v", err)
	}
	return ids
}

func newFixtureWith(t *testing.T, configure func(*api.Config)) *fixture {
	t.Helper()

	bus := engine.NewEventBus()
	runs := engine.NewRunStore()
	starter := &fakeStarter{}
	var counter int
	cfg := api.Config{
		Orkflows:     engine.NewMemoryOrkflowStore(),
		Runs:         runs,
		Bus:          bus,
		Starter:      starter,
		Capabilities: &fakeCapabilities{},
		Incarnations: testIncarnationStore(t),
		NewRunID: func() string {
			counter++
			return fmt.Sprintf("run-%03d", counter)
		},
	}
	if configure != nil {
		configure(&cfg)
	}
	svc := api.NewService(cfg)

	server := api.NewServer("127.0.0.1:0", api.NewMux(svc, api.MuxOptions{}))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must.OKf(t, err, "listen")
	go func() { _ = server.Serve(listener) }()

	transport := &http.Transport{}
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetUnencryptedHTTP2(true)

	t.Cleanup(func() {
		transport.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})

	return &fixture{
		svc:     svc,
		bus:     bus,
		runs:    runs,
		starter: starter,
		baseURL: "http://" + listener.Addr().String(),
		client:  &http.Client{Transport: transport},
	}
}

func (f *fixture) orkflowClient() orkstackv1connect.OrkflowServiceClient {
	return orkstackv1connect.NewOrkflowServiceClient(f.client, f.baseURL)
}

func (f *fixture) runClient() orkstackv1connect.RunServiceClient {
	return orkstackv1connect.NewRunServiceClient(f.client, f.baseURL)
}

func helloYAML(t *testing.T) string {
	t.Helper()
	source, err := os.ReadFile("../../internal/dsl/testdata/orkflows/hello.ork.yaml")
	must.OKf(t, err, "read example")
	return string(source)
}

func TestApplyThenGetOrkflowRoundTrips(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	client := f.orkflowClient()

	applied, err := client.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)}))
	must.OKf(t, err, "Apply")
	wf := applied.Msg.GetOrkflow()
	if wf.GetName() != "hello_ork" || wf.GetVersion() != "0.2.0" {
		t.Fatalf("applied orkflow = %s@%s, want hello_ork@0.2.0", wf.GetName(), wf.GetVersion())
	}
	if len(wf.GetTasks()) != 3 {
		t.Fatalf("applied orkflow has %d tasks, want 3", len(wf.GetTasks()))
	}

	// Exact version.
	got, err := client.GetOrkflow(ctx, connect.NewRequest(&orkstackv1.GetOrkflowRequest{
		Name: "hello_ork", Version: "0.2.0",
	}))
	must.OKf(t, err, "GetOrkflow")
	if got.Msg.GetOrkflow().GetSourceYaml() != wf.GetSourceYaml() {
		t.Error("round-tripped source_yaml differs from the applied document")
	}
	if len(got.Msg.GetOrkflow().GetTasks()) != 3 {
		t.Errorf("round-tripped orkflow has %d tasks, want 3", len(got.Msg.GetOrkflow().GetTasks()))
	}
	if got.Msg.GetOrkflow().GetTasks()[0].GetWith().AsMap()["url"] != "{{ .inputs.url }}" {
		t.Error("round-tripped task `with` lost its raw template")
	}

	// Empty version means latest.
	latest, err := client.GetOrkflow(ctx, connect.NewRequest(&orkstackv1.GetOrkflowRequest{Name: "hello_ork"}))
	must.OKf(t, err, "GetOrkflow(latest)")
	if latest.Msg.GetOrkflow().GetVersion() != "0.2.0" {
		t.Errorf("latest version = %q, want 0.2.0", latest.Msg.GetOrkflow().GetVersion())
	}

	listed, err := client.ListOrkflows(ctx, connect.NewRequest(&orkstackv1.ListOrkflowsRequest{}))
	must.OKf(t, err, "ListOrkflows")
	if len(listed.Msg.GetOrkflows()) != 1 {
		t.Errorf("ListOrkflows returned %d orkflows, want 1", len(listed.Msg.GetOrkflows()))
	}
}

func TestApplyRejectsInvalidDocument(t *testing.T) {
	f := newFixture(t)
	_, err := f.orkflowClient().ApplyOrkflow(context.Background(),
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: "apiVersion: orkstack/v1\nkind: Orkflow\nname: Bad_Name\ntasks: []\n"}))
	if err == nil {
		t.Fatal("Apply(invalid) = nil error, want InvalidArgument")
	}
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("Apply(invalid) code = %v, want InvalidArgument", connect.CodeOf(err))
	}
}

func TestGetOrkflowUnknownReturnsNotFound(t *testing.T) {
	f := newFixture(t)
	_, err := f.orkflowClient().GetOrkflow(context.Background(),
		connect.NewRequest(&orkstackv1.GetOrkflowRequest{Name: "ghost"}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("GetOrkflow(ghost) code = %v, want NotFound", connect.CodeOf(err))
	}
}

func TestSubmitRunStartsRunAndGetRunReturnsIt(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	submitted, err := f.runClient().SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
		OrkflowName: "hello_ork",
	}))
	must.OKf(t, err, "SubmitRun")
	run := submitted.Msg.GetRun()
	if run.GetId() != "run-001" {
		t.Errorf("run id = %q, want run-001", run.GetId())
	}
	if run.GetStatus() != orkstackv1.Status_STATUS_PENDING {
		t.Errorf("submitted run status = %v, want PENDING", run.GetStatus())
	}
	if run.GetOrkflowName() != "hello_ork" || run.GetOrkflowVersion() != "0.2.0" {
		t.Errorf("run pins %s@%s, want hello_ork@0.2.0", run.GetOrkflowName(), run.GetOrkflowVersion())
	}
	if started := f.starter.startedRuns(); len(started) != 1 || started[0] != "run-001" {
		t.Errorf("started runs = %v, want [run-001]", started)
	}

	got, err := f.runClient().GetRun(ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: "run-001"}))
	must.OKf(t, err, "GetRun")
	if got.Msg.GetRun().GetId() != "run-001" {
		t.Errorf("GetRun id = %q, want run-001", got.Msg.GetRun().GetId())
	}

	listed, err := f.runClient().ListRuns(ctx, connect.NewRequest(&orkstackv1.ListRunsRequest{
		Filters: filters(t, "orkflow_name=hello_ork"),
	}))
	must.OKf(t, err, "ListRuns")
	if len(listed.Msg.GetRuns()) != 1 {
		t.Errorf("ListRuns returned %d runs, want 1", len(listed.Msg.GetRuns()))
	}
}

// TestSubmitRun_StartsWithoutSourceYAML: the definition a run starts with is
// the planned one, without the Orkflow's source. The source is not what runs,
// and the stored version keeps it — a GetOrkflow still returns it.
func TestSubmitRun_StartsWithoutSourceYAML(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := f.runClient().SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
		OrkflowName: "hello_ork",
	})); err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	f.starter.mu.Lock()
	started := append([]*orkstackv1.Orkflow(nil), f.starter.orkflows...)
	f.starter.mu.Unlock()
	if len(started) != 1 {
		t.Fatalf("started %d runs, want 1", len(started))
	}
	if n := len(started[0].GetSourceYaml()); n != 0 {
		t.Fatalf("the run started with %d bytes of source YAML, want none", n)
	}
	stored, err := f.orkflowClient().GetOrkflow(ctx, connect.NewRequest(&orkstackv1.GetOrkflowRequest{Name: "hello_ork"}))
	must.OKf(t, err, "GetOrkflow")
	if stored.Msg.GetOrkflow().GetSourceYaml() == "" {
		t.Fatal("the stored version lost its source")
	}
}

// TestSubmitRun_DefaultRunIDUsesOrkPrefix proves the built-in run id generator
// names runs ork-{timestamp}-{sequence} (e.g. ork-1786747447102328000-1): the
// id becomes the Temporal workflow id and the handle CLI users see.
func TestSubmitRun_DefaultRunIDUsesOrkPrefix(t *testing.T) {
	svc := api.NewService(api.Config{
		Orkflows: engine.NewMemoryOrkflowStore(),
		Runs:     engine.NewRunStore(),
		Bus:      engine.NewEventBus(),
		Starter:  &fakeStarter{},
	})
	ctx := context.Background()
	if _, err := svc.ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}

	pattern := regexp.MustCompile(`^ork-[0-7][0-9a-hjkmnp-tv-z]{25}$`)
	seen := map[string]bool{}
	for range 3 {
		submitted, err := svc.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
			OrkflowName: "hello_ork",
		}))
		must.OKf(t, err, "SubmitRun")
		id := submitted.Msg.GetRun().GetId()
		if !pattern.MatchString(id) {
			t.Fatalf("run id = %q, want a match for %s", id, pattern)
		}
		if seen[id] {
			t.Fatalf("run id %q was issued twice", id)
		}
		seen[id] = true
	}
}

func TestSubmitRunUnknownOrkflowReturnsNotFound(t *testing.T) {
	f := newFixture(t)
	_, err := f.runClient().SubmitRun(context.Background(),
		connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "ghost"}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("SubmitRun(ghost) code = %v, want NotFound", connect.CodeOf(err))
	}
}

func TestSubmitRunReportsStarterFailure(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	f.starter.mu.Lock()
	f.starter.err = serviceerror.NewFailedPrecondition("temporal is down")
	f.starter.mu.Unlock()

	_, err := f.runClient().SubmitRun(ctx,
		connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork"}))
	if connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("SubmitRun code = %v, want Internal", connect.CodeOf(err))
	}
	run, ok := f.runs.Get("run-001")
	if !ok {
		t.Fatal("run was not recorded")
	}
	if run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Errorf("run status = %v, want FAILED after a failed start", run.GetStatus())
	}
}

func TestSubmitRun_StarterFailureTerminatesConnectAndWebSocketStreams(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	f.starter.mu.Lock()
	f.starter.err = serviceerror.NewFailedPrecondition("temporal is down")
	f.starter.mu.Unlock()

	_, err := f.runClient().SubmitRun(ctx,
		connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork"}))
	if connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("SubmitRun code = %v, want Internal", connect.CodeOf(err))
	}
	run, ok := f.runs.Get("run-001")
	if !ok || run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Fatalf("stored run = %v, want STATUS_FAILED", run)
	}

	streamCtx, cancelStream := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelStream()
	stream, err := f.runClient().StreamEvents(streamCtx,
		connect.NewRequest(&orkstackv1.StreamEventsRequest{RunId: "run-001"}))
	must.OKf(t, err, "StreamEvents")
	defer stream.Close()
	var streamed []*orkstackv1.Event
	for stream.Receive() {
		streamed = append(streamed, stream.Msg())
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("StreamEvents error = %v, want clean completion", err)
	}
	assertStartFailureEvents(t, streamed)

	wsCtx, cancelWS := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelWS()
	wsURL := "ws" + strings.TrimPrefix(f.baseURL, "http") + "/ws/runs/run-001"
	conn, _, err := websocket.Dial(wsCtx, wsURL, nil)
	must.OKf(t, err, "websocket dial")
	defer conn.CloseNow()
	var websocketEvents []*orkstackv1.Event
	for range 2 {
		_, payload, err := conn.Read(wsCtx)
		must.OKf(t, err, "websocket read")
		event := &orkstackv1.Event{}
		// The bridge speaks OrkStack's JSON dialect (short enum names), so
		// api.UnmarshalJSON is the matching decoder.
		must.OKf(t, api.UnmarshalJSON(payload, event), "decode websocket event %q", string(payload))
		websocketEvents = append(websocketEvents, event)
	}
	assertStartFailureEvents(t, websocketEvents)
	_, _, err = conn.Read(wsCtx)
	if websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatalf("websocket close = %v (status %v), want normal closure",
			err, websocket.CloseStatus(err))
	}
}

func assertStartFailureEvents(t *testing.T, events []*orkstackv1.Event) {
	t.Helper()
	if len(events) != 2 {
		t.Fatalf("events = %d, want RUN_CREATED then RUN_FAILED: %v", len(events), events)
	}
	if events[0].GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_CREATED {
		t.Errorf("events[0] = %v, want RUN_CREATED", events[0].GetType())
	}
	if events[1].GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_FAILED ||
		events[1].GetStatus() != orkstackv1.Status_STATUS_FAILED ||
		events[1].GetMessage() != "temporal is down" {
		t.Errorf("events[1] = %v, want RUN_FAILED/FAILED with starter error", events[1])
	}
	if events[0].GetSequence() != 1 || events[1].GetSequence() != 2 {
		t.Errorf("event sequences = [%d %d], want [1 2]",
			events[0].GetSequence(), events[1].GetSequence())
	}
}

func TestSubmitRunIsIdempotentPerKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	req := func() *connect.Request[orkstackv1.SubmitRunRequest] {
		return connect.NewRequest(&orkstackv1.SubmitRunRequest{
			OrkflowName:    "hello_ork",
			IdempotencyKey: "abc",
		})
	}
	first, err := f.runClient().SubmitRun(ctx, req())
	must.OKf(t, err, "SubmitRun")
	second, err := f.runClient().SubmitRun(ctx, req())
	must.OKf(t, err, "SubmitRun (repeat)")
	if first.Msg.GetRun().GetId() != second.Msg.GetRun().GetId() {
		t.Errorf("idempotency key produced two runs: %q and %q",
			first.Msg.GetRun().GetId(), second.Msg.GetRun().GetId())
	}
	if started := f.starter.startedRuns(); len(started) != 1 {
		t.Errorf("started runs = %v, want exactly one", started)
	}
}

func TestCancelRunForwardsToStarter(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := f.runClient().SubmitRun(ctx,
		connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork"})); err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	if _, err := f.runClient().CancelRun(ctx,
		connect.NewRequest(&orkstackv1.CancelRunRequest{RunId: "run-001", Reason: "stop"})); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	f.starter.mu.Lock()
	defer f.starter.mu.Unlock()
	if len(f.starter.canceled) != 1 || f.starter.canceled[0] != "run-001" {
		t.Errorf("canceled runs = %v, want [run-001]", f.starter.canceled)
	}
}

// The Ork-Principal on a CancelRun travels with the cancellation, bounded as
// an origin's principal is, so the run can record who asked; with no header
// it is empty. The bound is the one SubmitRun records the same header under,
// and what it leaves is a valid string of at most 256 bytes that says it was
// shortened.
func TestCancelRun_PassesTheAssertedPrincipal(t *testing.T) {
	const bound = 256
	tests := []struct {
		name   string
		header string
		// exact is the principal passed on when it is the header's own
		// bytes (or its only repair); a bounded row is held to the
		// properties instead.
		exact   string
		bounded bool
	}{
		{name: "asserted", header: "dana@acme", exact: "dana@acme"},
		{name: "none"},
		{name: "overlong", header: strings.Repeat("d", 300), bounded: true},
		{name: "overlong in multibyte characters", header: strings.Repeat("€", 100), bounded: true},
		{name: "invalid UTF-8", header: "dana\xff@acme", exact: "dana\ufffd@acme"},
		{name: "overlong around invalid UTF-8", header: strings.Repeat("d", 150) + "\xff" + strings.Repeat("d", 150), bounded: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			ctx := context.Background()
			if _, err := f.orkflowClient().ApplyOrkflow(ctx,
				connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			submit := connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork"})
			cancel := connect.NewRequest(&orkstackv1.CancelRunRequest{RunId: "run-001", Reason: "stop"})
			if tt.header != "" {
				submit.Header().Set(api.AuditPrincipalHeader, tt.header)
				cancel.Header().Set(api.AuditPrincipalHeader, tt.header)
			}
			if _, err := f.runClient().SubmitRun(ctx, submit); err != nil {
				t.Fatalf("SubmitRun: %v", err)
			}
			if _, err := f.runClient().CancelRun(ctx, cancel); err != nil {
				t.Fatalf("CancelRun: %v", err)
			}
			f.starter.mu.Lock()
			defer f.starter.mu.Unlock()
			if len(f.starter.cancelRequests) != 1 || len(f.starter.plans) != 1 || f.starter.plans[0].Origin == nil {
				t.Fatalf("cancel requests = %v, plans = %v, want one of each with an origin", f.starter.cancelRequests, f.starter.plans)
			}
			got := f.starter.cancelRequests[0]
			if got.Reason != "stop" {
				t.Fatalf("cancel request = %+v, want reason stop", got)
			}
			if recorded := f.starter.plans[0].Origin.Principal; got.Principal != recorded {
				t.Fatalf("the cancel passes principal %q, but the run's origin recorded %q for the same header", got.Principal, recorded)
			}
			if len(got.Principal) > bound || len(got.Principal) > engine.CanceledByMaxBytes || !utf8.ValidString(got.Principal) {
				t.Fatalf("principal of %d bytes (valid UTF-8 %v), want a valid string of at most %d and at most the %d the run reads back",
					len(got.Principal), utf8.ValidString(got.Principal), bound, engine.CanceledByMaxBytes)
			}
			if !tt.bounded && got.Principal != tt.exact {
				t.Fatalf("principal = %q, want %q", got.Principal, tt.exact)
			}
			if tt.bounded && (!strings.HasSuffix(got.Principal, artifacts.AttemptTruncationMarker) || len(got.Principal) < bound-utf8.UTFMax) {
				t.Fatalf("principal = %q, want the header cut to nearly %d bytes and ending in the truncation marker", got.Principal, bound)
			}
		})
	}
}

// A cluster that is unavailable or rate-limiting answers so, worth asking
// again, and so does a deadline or cancellation the cluster or the engine hit
// while the caller still waits; a starter that cannot record the name is an
// internal error. A caller whose own context ended is
// TestCancelErrorCode_TheCallersOwnContextDecidesWhetherItGaveUp's.
func TestCancelRun_SaysWhetherAskingAgainCanHelp(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want connect.Code
	}{
		{"the cluster is unavailable", fmt.Errorf("cancel run run-001: %w", serviceerror.NewUnavailable("frontend down")), connect.CodeUnavailable},
		{"the cluster is rate-limiting", fmt.Errorf("cancel run run-001: %w", serviceerror.NewResourceExhausted(0, "busy")), connect.CodeResourceExhausted},
		{"the engine's own bound, the caller waiting", fmt.Errorf("cancel run run-001: %w (the cluster last answered: %v)", context.DeadlineExceeded,
			serviceerror.NewUnavailable("frontend down")), connect.CodeUnavailable},
		{"the cluster's own deadline, the caller waiting", fmt.Errorf("cancel run run-001: %w", serviceerror.NewDeadlineExceeded("timed out")), connect.CodeUnavailable},
		{"the cluster's own cancellation, the caller waiting", fmt.Errorf("cancel run run-001: %w", serviceerror.NewCanceled("canceled")), connect.CodeUnavailable},
		{"the starter cannot record the name", fmt.Errorf("cancel run run-001: %w", engine.ErrCancelNotWired), connect.CodeInternal},
		{"anything else", errors.New("boom"), connect.CodeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			ctx := context.Background()
			if _, err := f.orkflowClient().ApplyOrkflow(ctx,
				connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if _, err := f.runClient().SubmitRun(ctx,
				connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork"})); err != nil {
				t.Fatalf("SubmitRun: %v", err)
			}
			f.starter.mu.Lock()
			f.starter.cancelErr = tt.err
			f.starter.mu.Unlock()
			_, err := f.runClient().CancelRun(ctx, connect.NewRequest(&orkstackv1.CancelRunRequest{RunId: "run-001"}))
			if connect.CodeOf(err) != tt.want {
				t.Fatalf("CancelRun = %v (%s), want %s", err, connect.CodeOf(err), tt.want)
			}
		})
	}
}

// seedRun registers a run and publishes a lifecycle sequence to the bus.
func (f *fixture) seedRun(t *testing.T, runID string) []*orkstackv1.Event {
	t.Helper()
	f.runs.Save(&orkstackv1.Run{
		Id:          runID,
		OrkflowName: "hello_ork",
		Status:      orkstackv1.Status_STATUS_RUNNING,
	})
	published := []*orkstackv1.Event{}
	stages := []struct {
		eventType orkstackv1.EventType
		taskID    string
		status    orkstackv1.Status
		message   string
	}{
		{orkstackv1.EventType_EVENT_TYPE_RUN_STARTED, "", orkstackv1.Status_STATUS_RUNNING, "run started"},
		{orkstackv1.EventType_EVENT_TYPE_TASK_SCHEDULED, "fetch", orkstackv1.Status_STATUS_RUNNING, "scheduled"},
		{orkstackv1.EventType_EVENT_TYPE_TASK_SUCCEEDED, "fetch", orkstackv1.Status_STATUS_SUCCEEDED, "done"},
		{orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, "", orkstackv1.Status_STATUS_SUCCEEDED, "run succeeded"},
	}
	for i, stage := range stages {
		event, _ := f.bus.Publish(&orkstackv1.Event{
			RunId:     runID,
			Type:      stage.eventType,
			TaskId:    stage.taskID,
			Status:    stage.status,
			Message:   stage.message,
			Timestamp: timestamppb.New(time.Unix(int64(1700000000+i), 0).UTC()),
		}, fmt.Sprintf("%s#%d", runID, i))
		published = append(published, event)
	}
	return published
}

func TestStreamEventsDeliversOrderedEvents(t *testing.T) {
	f := newFixture(t)
	want := f.seedRun(t, "run-stream")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := f.runClient().StreamEvents(ctx, connect.NewRequest(&orkstackv1.StreamEventsRequest{
		RunId: "run-stream",
	}))
	must.OKf(t, err, "StreamEvents")
	defer stream.Close()

	var got []*orkstackv1.Event
	for stream.Receive() {
		got = append(got, stream.Msg())
	}
	must.OKf(t, stream.Err(), "stream error")
	if len(got) != len(want) {
		t.Fatalf("received %d events, want %d", len(got), len(want))
	}
	var previous int64
	for i, event := range got {
		if event.GetSequence() != want[i].GetSequence() {
			t.Errorf("event[%d] sequence = %d, want %d", i, event.GetSequence(), want[i].GetSequence())
		}
		if event.GetType() != want[i].GetType() {
			t.Errorf("event[%d] type = %v, want %v", i, event.GetType(), want[i].GetType())
		}
		if event.GetSequence() <= previous {
			t.Fatalf("event sequences are not increasing: %d after %d", event.GetSequence(), previous)
		}
		previous = event.GetSequence()
	}
	if got[len(got)-1].GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED {
		t.Errorf("last event = %v, want RUN_SUCCEEDED", got[len(got)-1].GetType())
	}
}

func TestStreamEventsResumesFromSequence(t *testing.T) {
	f := newFixture(t)
	f.seedRun(t, "run-resume")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := f.runClient().StreamEvents(ctx, connect.NewRequest(&orkstackv1.StreamEventsRequest{
		RunId:        "run-resume",
		FromSequence: 2,
	}))
	must.OKf(t, err, "StreamEvents")
	defer stream.Close()

	var sequences []int64
	for stream.Receive() {
		sequences = append(sequences, stream.Msg().GetSequence())
	}
	must.OKf(t, stream.Err(), "stream error")
	if fmt.Sprint(sequences) != fmt.Sprint([]int64{3, 4}) {
		t.Errorf("resumed sequences = %v, want [3 4] (from_sequence is the last seen cursor)", sequences)
	}
}

func TestStreamEventsUnknownRunReturnsNotFound(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := f.runClient().StreamEvents(ctx,
		connect.NewRequest(&orkstackv1.StreamEventsRequest{RunId: "ghost"}))
	if err != nil {
		if connect.CodeOf(err) != connect.CodeNotFound {
			t.Fatalf("StreamEvents(ghost) code = %v, want NotFound", connect.CodeOf(err))
		}
		return
	}
	defer stream.Close()
	for stream.Receive() {
	}
	if connect.CodeOf(stream.Err()) != connect.CodeNotFound {
		t.Fatalf("StreamEvents(ghost) code = %v, want NotFound", connect.CodeOf(stream.Err()))
	}
}

func TestStreamEventsDeliversLiveEvents(t *testing.T) {
	f := newFixture(t)
	f.runs.Save(&orkstackv1.Run{Id: "run-live", Status: orkstackv1.Status_STATUS_RUNNING})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// One event before the call so the stream's response headers flush; the
	// rest are published afterwards and must arrive live.
	f.bus.Publish(&orkstackv1.Event{
		RunId:   "run-live",
		Type:    orkstackv1.EventType_EVENT_TYPE_RUN_STARTED,
		Message: "line 0",
	}, "live#start")

	stream, err := f.runClient().StreamEvents(ctx,
		connect.NewRequest(&orkstackv1.StreamEventsRequest{RunId: "run-live"}))
	must.OKf(t, err, "StreamEvents")
	defer stream.Close()

	if !stream.Receive() {
		t.Fatalf("first receive failed: %v", stream.Err())
	}
	messages := []string{stream.Msg().GetMessage()}

	for i := 1; i < 3; i++ {
		f.bus.Publish(&orkstackv1.Event{
			RunId:   "run-live",
			Type:    orkstackv1.EventType_EVENT_TYPE_TASK_LOG,
			Message: fmt.Sprintf("line %d", i),
		}, fmt.Sprintf("live#%d", i))
		if !stream.Receive() {
			t.Fatalf("live receive %d failed: %v", i, stream.Err())
		}
		messages = append(messages, stream.Msg().GetMessage())
	}

	f.bus.Publish(&orkstackv1.Event{
		RunId: "run-live",
		Type:  orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
	}, "live#done")

	for stream.Receive() {
		messages = append(messages, stream.Msg().GetMessage())
	}
	must.OKf(t, stream.Err(), "stream error")
	if len(messages) != 4 {
		t.Fatalf("received %d events, want 4: %v", len(messages), messages)
	}
	if messages[0] != "line 0" || messages[1] != "line 1" || messages[2] != "line 2" {
		t.Errorf("live events out of order: %v", messages)
	}
}

func TestWebSocketBridgeDeliversSameEventsAsStreamEvents(t *testing.T) {
	f := newFixture(t)
	want := f.seedRun(t, "run-ws")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(f.baseURL, "http") + "/ws/runs/run-ws"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	must.OKf(t, err, "websocket dial")
	defer conn.CloseNow()

	var got []*orkstackv1.Event
	for range want {
		typ, data, err := conn.Read(ctx)
		must.OKf(t, err, "websocket read")
		if typ != websocket.MessageText {
			t.Fatalf("frame type = %v, want text", typ)
		}
		var event orkstackv1.Event
		must.OKf(t, api.UnmarshalJSON(data, &event), "decode event %q", string(data))
		got = append(got, &event)
	}

	for i := range want {
		if got[i].GetSequence() != want[i].GetSequence() ||
			got[i].GetType() != want[i].GetType() ||
			got[i].GetTaskId() != want[i].GetTaskId() ||
			got[i].GetStatus() != want[i].GetStatus() {
			t.Errorf("ws event[%d] = %v, want %v", i, got[i], want[i])
		}
	}
	if got[len(got)-1].GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED {
		t.Errorf("last ws event = %v, want RUN_SUCCEEDED", got[len(got)-1].GetType())
	}
}

func TestWebSocketBridgeRejectsUnknownRun(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(f.baseURL, "http")+"/ws/runs/ghost", nil)
	if err == nil {
		t.Fatal("dial(ghost) succeeded, want rejection")
	}
	if resp == nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("dial(ghost) status = %v, want 404", resp)
	}
}

func TestServerSpeaksH2CToConnectClients(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply over h2c: %v", err)
	}

	// Assert the transport really negotiated HTTP/2 without TLS.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		f.baseURL+"/orkstack.v1.OrkflowService/ListOrkflows", strings.NewReader("{}"))
	must.OKf(t, err, "build request")
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.client.Do(req)
	must.OKf(t, err, "ListOrkflows over h2c")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if resp.ProtoMajor != 2 {
		t.Fatalf("negotiated HTTP/%d.%d, want HTTP/2 (h2c)", resp.ProtoMajor, resp.ProtoMinor)
	}
}

func TestSubmitRun_MergesDeclaredInputDefaultsBeforeSavingAndStarting(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.orkflowClient().ApplyOrkflow(ctx,
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	omitted, err := f.runClient().SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
		OrkflowName: "hello_ork",
	}))
	must.OKf(t, err, "SubmitRun omitted input")
	wantDefault := "https://httpbin.org/json"
	if got := omitted.Msg.GetRun().GetInput().GetData().AsMap()["url"]; got != wantDefault {
		t.Errorf("stored run input url = %v, want default %q", got, wantDefault)
	}
	if got := f.starter.startedInputs()[0]["url"]; got != wantDefault {
		t.Errorf("starter input url = %v, want default %q", got, wantDefault)
	}

	providedData, err := structpb.NewStruct(map[string]any{"url": "https://caller.test"})
	must.OKf(t, err, "provided input")
	provided, err := f.runClient().SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
		OrkflowName: "hello_ork",
		Input:       &orkstackv1.Payload{Data: providedData},
	}))
	must.OKf(t, err, "SubmitRun provided input")
	if got := provided.Msg.GetRun().GetInput().GetData().AsMap()["url"]; got != "https://caller.test" {
		t.Errorf("caller-provided url = %v, want preserved value", got)
	}
}

func TestSubmitRun_ConcurrentIdempotencyKeyStartsExactlyOneRun(t *testing.T) {
	const requests = 32

	orkflows := engine.NewMemoryOrkflowStore()
	runs := engine.NewRunStore()
	// The cluster admits one start of an id: submissions that find the key
	// bound before its start landed race to start it, and lose to the one
	// that did.
	starter := &fakeStarter{cluster: &fakeCluster{}}
	allocations := make(chan int, requests)
	releaseFirst := make(chan struct{})
	var allocationMu sync.Mutex
	allocationCount := 0
	svc := api.NewService(api.Config{
		Orkflows:     orkflows,
		Runs:         runs,
		Bus:          engine.NewEventBus(),
		Starter:      starter,
		Capabilities: &fakeCapabilities{},
		Incarnations: testIncarnationStore(t),
		NewRunID: func() string {
			// The count and its send are one step under the lock, so the
			// channel receives allocations in the order they were counted
			// (it is buffered for every request, so the send never blocks).
			allocationMu.Lock()
			allocationCount++
			n := allocationCount
			allocations <- n
			allocationMu.Unlock()
			if n == 1 {
				<-releaseFirst
			}
			return fmt.Sprintf("concurrent-%d", n)
		},
	})
	if _, err := svc.ApplyOrkflow(context.Background(), connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{
		Yaml: helloYAML(t),
	})); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	start := make(chan struct{})
	results := make(chan *orkstackv1.Run, requests)
	errors := make(chan error, requests)
	var wg sync.WaitGroup
	wg.Add(requests)
	for i := 0; i < requests; i++ {
		go func() {
			defer wg.Done()
			<-start
			response, err := svc.SubmitRun(context.Background(), connect.NewRequest(&orkstackv1.SubmitRunRequest{
				OrkflowName:    "hello_ork",
				IdempotencyKey: "shared-key",
			}))
			if err != nil {
				errors <- err
				return
			}
			results <- response.Msg.GetRun()
		}()
	}
	close(start)
	if got := <-allocations; got != 1 {
		t.Fatalf("first allocation = %d, want 1", got)
	}

	var racedAllocation int
	select {
	case racedAllocation = <-allocations:
		// Before the fix, another request reaches ID allocation while the first
		// request is blocked before it can reserve the key.
	case <-time.After(250 * time.Millisecond):
	}
	close(releaseFirst)
	wg.Wait()
	close(results)
	close(errors)

	// A request may mint a candidate while another is still claiming: the
	// lookup only saves work, and the claim decides. What must hold is one
	// run for the key, below.
	_ = racedAllocation
	for err := range errors {
		t.Errorf("SubmitRun: %v", err)
	}
	var runID string
	count := 0
	for run := range results {
		count++
		if runID == "" {
			runID = run.GetId()
		}
		if run.GetId() != runID {
			t.Errorf("received run id %q, want one shared id %q", run.GetId(), runID)
		}
	}
	if count != requests {
		t.Errorf("responses = %d, want %d", count, requests)
	}
	if started := starter.startedRuns(); len(started) != 1 {
		t.Errorf("starter calls = %v, want one", started)
	}
	if stored := runs.List(engine.ListFilter{}); len(stored) != 1 {
		t.Errorf("stored runs = %d, want one", len(stored))
	}
}

func TestStreamEvents_TerminalCursorEndsWithoutMessages(t *testing.T) {
	f := newFixture(t)
	f.seedRun(t, "run-terminal-cursor")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := f.runClient().StreamEvents(ctx, connect.NewRequest(&orkstackv1.StreamEventsRequest{
		RunId:        "run-terminal-cursor",
		FromSequence: 4,
	}))
	must.OKf(t, err, "StreamEvents at terminal cursor")
	defer stream.Close()
	var received int
	for stream.Receive() {
		received++
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("stream error = %v, want clean completion", err)
	}
	if received != 0 {
		t.Errorf("received %d events, want zero after terminal cursor", received)
	}
}

func TestWebSocketBridge_TerminalCursorClosesNormally(t *testing.T) {
	f := newFixture(t)
	f.seedRun(t, "run-ws-terminal-cursor")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	wsURL := "ws" + strings.TrimPrefix(f.baseURL, "http") +
		"/ws/runs/run-ws-terminal-cursor?from_sequence=4"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	must.OKf(t, err, "websocket dial")
	defer conn.CloseNow()
	_, _, err = conn.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatalf("websocket read error = %v (status %v), want normal closure",
			err, websocket.CloseStatus(err))
	}
}

// startedOrkflows returns the definitions StartRun was handed, in order. They
// are the PLANNED ones — every task carrying the pool it resolved to — which
// is what a routing test needs to read.
func (f *fakeStarter) startedOrkflows() []*orkstackv1.Orkflow {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*orkstackv1.Orkflow(nil), f.orkflows...)
}

// startedPlans returns the routing bound into each started run.
func (f *fakeStarter) startedPlans() []engine.RunPlan {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]engine.RunPlan(nil), f.plans...)
}

func TestListRuns_RefusesAPageSizeAboveTheMaximum(t *testing.T) {
	svc := api.NewService(api.Config{})
	_, err := svc.ListRuns(context.Background(), connect.NewRequest(&orkstackv1.ListRunsRequest{PageSize: api.MaxRunPageSize + 1}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "page_size 201 is above the maximum 200") {
		t.Fatalf("page_size %d answered %v, want InvalidArgument naming the maximum", api.MaxRunPageSize+1, err)
	}
	if _, err := svc.ListRuns(context.Background(), connect.NewRequest(&orkstackv1.ListRunsRequest{PageSize: api.MaxRunPageSize})); err != nil {
		t.Fatalf("page_size %d (the maximum) was refused: %v", api.MaxRunPageSize, err)
	}
}
