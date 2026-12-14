//go:build integration

package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// requireObjectStore skips when the dev object store is not up, matching the
// artifact suite's behaviour: integration tests skip, they never fail, when
// the infrastructure is absent — unless ORK_REQUIRE_INFRA says the caller has
// already checked it is up, and a skip would therefore be an opt-out rather
// than a fact (see infraAbsent).
func requireObjectStore(t *testing.T, cfg artifacts.Config) {
	t.Helper()
	if _, err := url.Parse(cfg.S3Endpoint); err != nil {
		infraAbsent(t, "object store endpoint %q is unusable: %v", cfg.S3Endpoint, err)
	}
	health := strings.TrimRight(cfg.S3Endpoint, "/") + "/"

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, health, nil)
	if err != nil {
		infraAbsent(t, "object store health request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		infraAbsent(t, "object store (SeaweedFS) not reachable at %s (%v); run `make infra-up`", health, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusForbidden {
		infraAbsent(t, "object store health %s returned %d; run `make infra-up`", health, resp.StatusCode)
	}
	t.Logf("object store health %s -> %d", health, resp.StatusCode)
}

// enginePlant is one `ork` process: its Connect surface plus the in-process
// state that dies with it. The archive is deliberately not part of it.
type enginePlant struct {
	runs   *engine.RunStore
	bus    *engine.EventBus
	client orkstackv1connect.RunServiceClient
	flows  orkstackv1connect.OrkflowServiceClient
	stop   func()
}

// startEngine boots an engine over an existing archive. withWorkers starts the
// Temporal workers; a read-only restart does not need them, which is exactly
// how it proves the archive — not Temporal — answers the query.
func startEngine(
	t *testing.T,
	temporalClient client.Client,
	archive *engine.RunArchiver,
	withWorkers bool,
) *enginePlant {
	t.Helper()
	bus := engine.NewEventBus()
	runs := engine.NewRunStore()
	var stops []func()

	if withWorkers {
		runWorker := worker.New(temporalClient, task.DefaultQueue, worker.Options{
			DisableRegistrationAliasing: true,
			LocalActivityWorkerOnly:     true,
		})
		engine.RegisterWorkflows(runWorker)
		snapshots := newTestSnapshotStore()
		runWorker.RegisterActivityWithOptions(
			engine.NewSnapshotActivities(snapshots).WriteSnapshot,
			activity.RegisterOptions{Name: engine.ActivityWriteSnapshot},
		)

		// Activity-only stub Orker on the shared queue.
		taskWorker := worker.New(temporalClient, task.DefaultQueue, worker.Options{
			DisableRegistrationAliasing: true,
			DisableWorkflowWorker:       true,
		})
		taskWorker.RegisterActivityWithOptions(
			func(_ context.Context, in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
				return &orkstackv1.ExecuteTaskResult{
					TaskId:     in.TaskId,
					ValuesJson: valuesJSON(map[string]any{"echoed_task": in.TaskId}),
					Artifacts: []*orkstackv1.ArtifactRef{{
						Name: "echo",
						Uri: fmt.Sprintf("s3://%s/orkflows/%s/%s/%s/echo", artifacts.ConfigFromEnv().S3Bucket,
							in.OrkflowName, in.TaskId, in.RunId),
					}},
				}, nil
			},
			activity.RegisterOptions{Name: task.ActivityExecuteTask},
		)

		eventWorker := worker.New(temporalClient, engine.EventQueue, worker.Options{
			DisableRegistrationAliasing: true,
			DisableWorkflowWorker:       true,
		})
		eventWorker.RegisterActivityWithOptions(
			engine.NewArchivingEventActivities(bus, runs, archive).WithSnapshotStore(snapshots).PublishEvent,
			activity.RegisterOptions{Name: engine.ActivityPublishEvent},
		)

		for _, w := range []worker.Worker{runWorker, taskWorker, eventWorker} {
			must.OKf(t, w.Start(), "start worker")
			stops = append(stops, w.Stop)
		}
	}

	svc := api.NewService(api.Config{
		Orkflows: engine.NewMemoryOrkflowStore(),
		Runs:     runs,
		Bus:      bus,
		Starter:  engine.NewTemporalStarter(temporalClient, task.DefaultQueue),
		Archive:  archive,
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must.OKf(t, err, "listen")
	server := api.NewServer(listener.Addr().String(), api.NewMux(svc, api.MuxOptions{}))
	go func() { _ = server.Serve(listener) }()

	transport := &http.Transport{}
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetUnencryptedHTTP2(true)
	httpClient := &http.Client{Transport: transport}
	baseURL := "http://" + listener.Addr().String()

	stops = append(stops, func() {
		transport.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})

	return &enginePlant{
		runs:   runs,
		bus:    bus,
		client: orkstackv1connect.NewRunServiceClient(httpClient, baseURL),
		flows:  orkstackv1connect.NewOrkflowServiceClient(httpClient, baseURL),
		stop: func() {
			for i := len(stops) - 1; i >= 0; i-- {
				stops[i]()
			}
		},
	}
}

// TestIntegration_RunArchivesToS3AndSurvivesEngineRestart is the archive
// contract on real infrastructure: a run executed on real Temporal is written to
// real S3 as JSONL, and a second engine with an empty read model still answers
// `run get` and `run list --filter status=SUCCEEDED` for it.
func TestIntegration_RunArchivesToS3AndSurvivesEngineRestart(t *testing.T) {
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()

	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStore(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	temporalClient, err := client.DialContext(ctx, engine.ClientOptions(client.Options{
		HostPort:  address,
		Namespace: client.DefaultNamespace,
	}, nil))
	if err != nil {
		infraAbsent(t, "cannot dial temporal at %s: %v", address, err)
	}
	defer temporalClient.Close()

	store, err := artifacts.NewS3RunArchive(ctx, cfg)
	must.OKf(t, err, "NewS3RunArchive")
	archive := engine.NewRunArchiver(store)

	// ---- engine process 1: execute a real run --------------------------------
	first := startEngine(t, temporalClient, archive, true)

	source, err := os.ReadFile("../../internal/dsl/testdata/orkflows/hello.ork.yaml")
	must.OKf(t, err, "read example")
	if _, err := first.flows.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{
		Yaml: string(source),
	})); err != nil {
		first.stop()
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	submitted, err := first.client.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{
		OrkflowName: "hello-ork",
	}))
	if err != nil {
		first.stop()
		t.Fatalf("SubmitRun: %v", err)
	}
	runID := submitted.Msg.GetRun().GetId()
	t.Logf("submitted run %s", runID)

	stream, err := first.client.StreamEvents(ctx, connect.NewRequest(&orkstackv1.StreamEventsRequest{
		RunId: runID,
	}))
	if err != nil {
		first.stop()
		t.Fatalf("StreamEvents: %v", err)
	}
	var streamed []*orkstackv1.Event
	for stream.Receive() {
		streamed = append(streamed, stream.Msg())
	}
	if err := stream.Err(); err != nil {
		stream.Close()
		first.stop()
		t.Fatalf("event stream: %v", err)
	}
	stream.Close()
	if len(streamed) == 0 {
		first.stop()
		t.Fatal("no events observed")
	}
	if last := streamed[len(streamed)-1]; last.GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED {
		first.stop()
		t.Fatalf("last event = %s (%s), want RUN_SUCCEEDED", last.GetType(), last.GetMessage())
	}

	// ---- the run is JSONL in S3, at the contract path -------------------------
	uri, err := store.URI(runID)
	if err != nil {
		first.stop()
		t.Fatalf("archive URI: %v", err)
	}
	wantURI := "s3://" + cfg.S3Bucket + "/metadata/runs/" + runID + ".jsonl"
	if uri != wantURI {
		first.stop()
		t.Fatalf("archive URI = %q, want %q", uri, wantURI)
	}

	body := awaitArchivedBody(t, ctx, store, runID)
	// The body is the FIRST record PutRun writes and the run-index row the
	// last; stopping this engine between them cancels the archive activity
	// before the index exists, and `run list` below then has nothing to read.
	// Await the row too, so the archive is complete before the engine dies.
	awaitArchivedIndexRow(t, ctx, store, runID)
	archivedRun, archivedEvents, err := engine.UnmarshalRunArchive(body)
	if err != nil {
		first.stop()
		t.Fatalf("decode archived body: %v", err)
	}
	if archivedRun.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		first.stop()
		t.Fatalf("archived status = %s, want SUCCEEDED", archivedRun.GetStatus())
	}
	if len(archivedRun.GetTaskRuns()) != 3 {
		first.stop()
		t.Fatalf("archived run has %d task runs, want 3", len(archivedRun.GetTaskRuns()))
	}

	lines := strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
	if len(lines) != 1+len(archivedEvents) {
		first.stop()
		t.Fatalf("archive has %d lines for %d events, want one event per line",
			len(lines), len(archivedEvents))
	}
	// Every event the client streamed must be in the archive, in order. The
	// archive additionally holds RUN_CREATED, which predates the subscription.
	assertContainsStreamedEvents(t, archivedEvents, streamed)

	// ---- the engine process dies --------------------------------------------
	first.stop()

	// ---- a fresh engine still answers for that run ---------------------------
	second := startEngine(t, temporalClient, archive, false)
	defer second.stop()
	if _, live := second.runs.Get(runID); live {
		t.Fatal("the restarted engine started with a populated read model; the test proves nothing")
	}

	got, err := second.client.GetRun(ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: runID}))
	must.OKf(t, err, "GetRun after restart")
	recovered := got.Msg.GetRun()
	if recovered.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("recovered status = %s, want SUCCEEDED", recovered.GetStatus())
	}
	if recovered.GetOrkflowName() != "hello-ork" || len(recovered.GetTaskRuns()) != 3 {
		t.Fatalf("recovered run lost detail: %d task runs of %q",
			len(recovered.GetTaskRuns()), recovered.GetOrkflowName())
	}
	if len(recovered.GetTaskRuns()[0].GetArtifacts()) != 1 {
		t.Fatal("recovered run lost its artifact references")
	}

	// ---- `run list --filter status=SUCCEEDED` is answered from S3 -----------
	listed, err := second.client.ListRuns(ctx, connect.NewRequest(&orkstackv1.ListRunsRequest{
		Filters: equalsFilters("orkflow_name", "hello-ork", "status", "SUCCEEDED"),
	}))
	must.OKf(t, err, "ListRuns after restart")
	if !containsRun(listed.Msg.GetRuns(), runID) {
		t.Fatalf("`run list --filter orkflow_name=hello-ork --filter status=SUCCEEDED` did not return %s (got %v)",
			runID, runIDsOf(listed.Msg.GetRuns()))
	}
	for _, run := range listed.Msg.GetRuns() {
		if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("status filter leaked %s (%s)", run.GetId(), run.GetStatus())
		}
		if run.GetOrkflowName() != "hello-ork" {
			t.Fatalf("orkflow filter leaked %s (%s)", run.GetId(), run.GetOrkflowName())
		}
	}

	failedOnly, err := second.client.ListRuns(ctx, connect.NewRequest(&orkstackv1.ListRunsRequest{
		Filters: equalsFilters("orkflow_name", "hello-ork", "status", "FAILED"),
	}))
	must.OKf(t, err, "ListRuns(FAILED)")
	if containsRun(failedOnly.Msg.GetRuns(), runID) {
		t.Fatalf("a succeeded run was returned by --filter status=FAILED")
	}

	writeArchiveProof(t, runID, uri, body, recovered, listed.Msg.GetRuns())
}

// awaitArchivedBody polls for the archived object: the terminal projection
// activity completes just after the workflow returns, so the body can land a
// moment after the event stream closes.
func awaitArchivedBody(
	t *testing.T,
	ctx context.Context,
	store *artifacts.S3RunArchive,
	runID string,
) []byte {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		body, err := store.GetRun(ctx, runID)
		if err == nil {
			return body
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s was never archived: %v", runID, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run %s was never archived: %v", runID, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// awaitArchivedIndexRow waits for runID's row in the run index, which PutRun
// publishes after every other record of the run.
func awaitArchivedIndexRow(
	t *testing.T,
	ctx context.Context,
	store *artifacts.S3RunArchive,
	runID string,
) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		entries, err := store.ListRuns(ctx, artifacts.RunQuery{Namespace: "default", Orkflow: "hello-ork"})
		if err == nil {
			for _, entry := range entries {
				if entry.RunID == runID {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s has an archive body but never got its index row (last error %v)", runID, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run %s never got its index row: %v", runID, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// assertContainsStreamedEvents checks the archive is a superset of what a
// client observed live, in the same order.
func assertContainsStreamedEvents(t *testing.T, archived, streamed []*orkstackv1.Event) {
	t.Helper()
	bySequence := make(map[int64]*orkstackv1.Event, len(archived))
	for _, event := range archived {
		bySequence[event.GetSequence()] = event
	}
	previous := int64(0)
	for _, want := range streamed {
		got, ok := bySequence[want.GetSequence()]
		if !ok {
			t.Fatalf("event %d (%s) is missing from the archive", want.GetSequence(), want.GetType())
		}
		if got.GetType() != want.GetType() || got.GetTaskId() != want.GetTaskId() {
			t.Fatalf("archived event %d = %s/%s, streamed %s/%s", want.GetSequence(),
				got.GetType(), got.GetTaskId(), want.GetType(), want.GetTaskId())
		}
		if want.GetSequence() <= previous {
			t.Fatalf("streamed sequences are not increasing: %d after %d", want.GetSequence(), previous)
		}
		previous = want.GetSequence()
	}
}

func containsRun(runs []*orkstackv1.Run, runID string) bool {
	for _, run := range runs {
		if run.GetId() == runID {
			return true
		}
	}
	return false
}

// writeArchiveProof records the archive evidence: the run's raw JSONL and its
// URI, the run recovered by the second engine, and the list query's answer.
func writeArchiveProof(
	t *testing.T,
	runID, uri string,
	body []byte,
	recovered *orkstackv1.Run,
	listed []*orkstackv1.Run,
) {
	t.Helper()
	proof.Write(t, "engine", "run-archive.jsonl", body)
	proof.Write(t, "engine", "run-archive-uri.txt", []byte(uri+"\n"))

	recoveredJSON, err := api.MarshalJSON(recovered)
	must.OKf(t, err, "encode recovered run")
	proof.Write(t, "engine", "run-get-after-restart.json", indentJSON(t, recoveredJSON))

	listJSON, err := api.MarshalJSON(&orkstackv1.ListRunsResponse{Runs: listed})
	must.OKf(t, err, "encode run list")
	proof.Write(t, "engine", "run-list-succeeded.json", indentJSON(t, listJSON))
	t.Logf("recorded archive evidence for run %s", runID)
}

func indentJSON(t *testing.T, data []byte) []byte {
	t.Helper()
	var pretty bytes.Buffer
	if err := stablejson.Indent(&pretty, data, "  "); err != nil {
		t.Fatalf("indent json: %v", err)
	}
	pretty.WriteByte('\n')
	return pretty.Bytes()
}

// equalsFilters is one EQUALS filter per field/value pair, the wire form of
// `--filter field=value`.
func equalsFilters(pairs ...string) []*orkstackv1.FieldFilter {
	out := make([]*orkstackv1.FieldFilter, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, &orkstackv1.FieldFilter{
			Field: pairs[i], Op: orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, Values: []string{pairs[i+1]},
		})
	}
	return out
}

// TestIntegration_AnOversizedRunIsArchivedWithItsEventsAsAGapOnS3 is E122c on
// real infrastructure: a run whose archive body would be over the ceiling an
// archive is read back under is not left unarchived. Its outcome is stored, its
// events are replaced by gap lines that say they were too large to keep, and a
// second engine with an empty read model answers for it from S3. The ceiling is
// lowered through the archiver (WithBodyLimit), to just above the run's own
// line, so no 512 MiB object is built.
func TestIntegration_AnOversizedRunIsArchivedWithItsEventsAsAGapOnS3(t *testing.T) {
	oversizedRunArchivedOnS3(t, false)
}

// TestIntegration_ARunWhoseOwnLineIsOversizedIsArchivedReducedOnS3 is the same
// with the ceiling below the run's own line: the run is archived with its
// outcome and without its task rows, input and output, and a loss line says so.
func TestIntegration_ARunWhoseOwnLineIsOversizedIsArchivedReducedOnS3(t *testing.T) {
	oversizedRunArchivedOnS3(t, true)
}

func oversizedRunArchivedOnS3(t *testing.T, reducedRun bool) {
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStore(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	// The engine's workers poll the fixed queue names, which are scoped to a
	// Temporal namespace: in the shared default one, another test's engine
	// takes this run's tasks and reads a snapshot store it never wrote to
	// (AGENTS.md §11.1), so each of these tests has a namespace of its own.
	namespace := privateNamespaceForCommitE2E(t)
	temporalClient, err := client.DialContext(ctx, engine.ClientOptions(client.Options{
		HostPort: address, Namespace: namespace,
	}, nil))
	if err != nil {
		infraAbsent(t, "cannot dial temporal at %s: %v", address, err)
	}
	defer temporalClient.Close()
	if err := task.EnsureNamespace(ctx, temporalClient, namespace); err != nil {
		infraAbsent(t, "cannot provision temporal namespace %q: %v", namespace, err)
	}
	awaitNamespaceReadyForCommitE2E(t, ctx, temporalClient, namespace)
	store, err := artifacts.NewS3RunArchive(ctx, cfg)
	must.OKf(t, err, "NewS3RunArchive")

	source, err := os.ReadFile("../../internal/dsl/testdata/orkflows/hello.ork.yaml")
	must.OKf(t, err, "read example")
	runOne := func(archive *engine.RunArchiver) (*enginePlant, string) {
		plant := startEngine(t, temporalClient, archive, true)
		if _, err := plant.flows.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: string(source)})); err != nil {
			plant.stop()
			t.Fatalf("ApplyOrkflow: %v", err)
		}
		submitted, err := plant.client.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello-ork"}))
		if err != nil {
			plant.stop()
			t.Fatalf("SubmitRun: %v", err)
		}
		runID := submitted.Msg.GetRun().GetId()
		stream, err := plant.client.StreamEvents(ctx, connect.NewRequest(&orkstackv1.StreamEventsRequest{RunId: runID}))
		if err != nil {
			plant.stop()
			t.Fatalf("StreamEvents: %v", err)
		}
		for stream.Receive() {
		}
		stream.Close()
		return plant, runID
	}

	// A first run with no limit measures what a body of this run weighs.
	first, firstID := runOne(engine.NewRunArchiver(store))
	whole := awaitArchivedBody(t, ctx, store, firstID)
	awaitArchivedIndexRow(t, ctx, store, firstID)
	first.stop()
	lines := strings.SplitN(string(whole), "\n", 2)
	limit := int64(len(lines[0])) + 600 // the run's line and a few gap lines, no events
	if reducedRun {
		whole, _, err := engine.UnmarshalRunArchive(whole)
		must.OKf(t, err, "decode the measuring body")
		whole.TaskRuns = nil
		bare, err := engine.MarshalRunArchive(whole, nil)
		must.OKf(t, err, "encode the reduced run")
		// What the run weighs without its task rows, its loss line and a few
		// gap lines: below the run's own line, so the run line alone is over
		// the ceiling.
		limit = int64(len(bare)) + int64(len(engine.RunRowsTooLargeSentence)) + 600
	}
	if int64(len(whole)) <= limit {
		t.Fatalf("the whole body is %d bytes, not over the %d-byte limit; the test proves nothing", len(whole), limit)
	}

	limited := engine.NewRunArchiver(store).WithBodyLimit(limit)
	second, runID := runOne(limited)
	body := awaitArchivedBody(t, ctx, store, runID)
	awaitArchivedIndexRow(t, ctx, store, runID)
	second.stop()
	if int64(len(body)) > limit {
		t.Fatalf("the archived body is %d bytes, over the %d-byte limit", len(body), limit)
	}
	archivedRun, archivedEvents, err := engine.UnmarshalRunArchive(body)
	must.OKf(t, err, "decode the archived body")
	wantRows := 3
	if reducedRun {
		wantRows = 0
		losses, err := engine.UnmarshalRunArchiveLosses(body)
		must.OKf(t, err, "read the archive's losses")
		if !slices.Contains(losses, engine.RunRowsTooLargeSentence) {
			t.Fatalf("losses = %q; want the one saying the rows were too large", losses)
		}
	}
	if archivedRun.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || len(archivedRun.GetTaskRuns()) != wantRows {
		t.Fatalf("the archive lost the run's outcome: %s, %d task runs, want %d", archivedRun.GetStatus(), len(archivedRun.GetTaskRuns()), wantRows)
	}
	if len(archivedEvents) != 0 {
		t.Fatalf("the archive kept %d events though it was over the limit", len(archivedEvents))
	}
	gaps, err := engine.UnmarshalRunArchiveGaps(body)
	must.OKf(t, err, "read the archive's gaps")
	if len(gaps) == 0 {
		t.Fatal("the archive records no gap for the events it dropped")
	}
	for _, g := range gaps {
		if !g.TooLarge() {
			t.Fatalf("gap %+v is not a too-large gap", g)
		}
	}

	// A fresh engine over the same S3 archive still answers for the run.
	third := startEngine(t, temporalClient, limited, false)
	defer third.stop()
	got, err := third.client.GetRun(ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: runID}))
	must.OKf(t, err, "GetRun from the archive")
	if got.Msg.GetRun().GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("recovered status = %s, want SUCCEEDED", got.Msg.GetRun().GetStatus())
	}
	events, err := third.client.StreamEvents(ctx, connect.NewRequest(&orkstackv1.StreamEventsRequest{RunId: runID}))
	must.OKf(t, err, "StreamEvents from the archive")
	for events.Receive() {
	}
	streamErr := events.Err()
	events.Close()
	if streamErr == nil || !strings.Contains(streamErr.Error(), "too large to keep") || strings.Contains(streamErr.Error(), "lost from object storage") {
		t.Fatalf("the events of the archived run end with %v; want a notice that they were too large to keep", streamErr)
	}
}
