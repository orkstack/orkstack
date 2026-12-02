package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// slice7Sources answers the calls slice 7 adds, over one stored source.
type slice7Sources struct {
	orkstackv1connect.UnimplementedEventSourceServiceHandler
	mu       sync.Mutex
	src      *orkstackv1.EventSource
	status   *orkstackv1.EventSourceStatus
	restarts []*orkstackv1.RestartEventSourceRequest
	updates  []*orkstackv1.UpdateEventSourceRequest
	receipts []*orkstackv1.ListReceiptsRequest
	pages    []*orkstackv1.ListReceiptsResponse
	logs     []*orkstackv1.StreamEventSourceLogsRequest
	// gets counts reads; past goneAfter (when set) the name holds nothing.
	gets, goneAfter int
	// statuses are the answers GetEventSource gives in turn, the last kept.
	statuses []*orkstackv1.EventSourceStatus
	// raises: an update raises the service revision.
	raises  bool
	deletes int
	chunks  []*orkstackv1.StreamEventSourceLogsResponse
}

func (s *slice7Sources) GetEventSource(context.Context, *connect.Request[orkstackv1.GetEventSourceRequest]) (*connect.Response[orkstackv1.GetEventSourceResponse], error) {
	s.mu.Lock()
	s.gets++
	gone := s.goneAfter > 0 && s.gets > s.goneAfter
	s.mu.Unlock()
	if gone {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("no such event source"))
	}
	status := s.status
	if len(s.statuses) > 0 {
		status = s.statuses[0]
		if len(s.statuses) > 1 {
			s.statuses = s.statuses[1:]
		}
	}
	if status == nil {
		status = &orkstackv1.EventSourceStatus{}
	}
	return connect.NewResponse(&orkstackv1.GetEventSourceResponse{EventSource: s.src, Status: status}), nil
}

func (s *slice7Sources) RestartEventSource(_ context.Context, req *connect.Request[orkstackv1.RestartEventSourceRequest]) (*connect.Response[orkstackv1.RestartEventSourceResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.restarts = append(s.restarts, req.Msg)
	out := &orkstackv1.RestartEventSourceResponse{EventSource: s.src}
	if req.Msg.GetInPlace() {
		out.Warnings = []string{"this source is at-most-once: messages published while an instance is stopped in place are lost"}
	}
	return connect.NewResponse(out), nil
}

func (s *slice7Sources) UpdateEventSource(_ context.Context, req *connect.Request[orkstackv1.UpdateEventSourceRequest]) (*connect.Response[orkstackv1.UpdateEventSourceResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updates = append(s.updates, req.Msg)
	saved := s.src
	if s.raises {
		saved = proto.Clone(s.src).(*orkstackv1.EventSource)
		saved.ServiceRevision++
	}
	return connect.NewResponse(&orkstackv1.UpdateEventSourceResponse{EventSource: saved}), nil
}

func (s *slice7Sources) ListReceipts(_ context.Context, req *connect.Request[orkstackv1.ListReceiptsRequest]) (*connect.Response[orkstackv1.ListReceiptsResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.receipts = append(s.receipts, req.Msg)
	page := s.pages[0]
	s.pages = s.pages[1:]
	return connect.NewResponse(page), nil
}

func (s *slice7Sources) StreamEventSourceLogs(_ context.Context, req *connect.Request[orkstackv1.StreamEventSourceLogsRequest], stream *connect.ServerStream[orkstackv1.StreamEventSourceLogsResponse]) error {
	s.mu.Lock()
	s.logs = append(s.logs, req.Msg)
	chunks := s.chunks
	s.mu.Unlock()
	for _, c := range chunks {
		if err := stream.Send(c); err != nil {
			return err
		}
	}
	return nil
}

func newSlice7Sources() *slice7Sources {
	return &slice7Sources{src: &orkstackv1.EventSource{Namespace: "default", Name: "orders", Id: "evs-0123456789abcdef", OrkflowName: "handle-order",
		Uses: "ghcr.io/acme/source:1", ServiceRevision: 4, Etag: "e1", Delivery: orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE}}
}

// serveSlice7 serves s and returns the address orkctl is pointed at.
func serveSlice7(t *testing.T, s *slice7Sources) string {
	t.Helper()
	t.Setenv(serverEnvVar, "")
	t.Setenv(namespaceEnvVar, "")
	t.Setenv(configEnvVar, t.TempDir()+"/config.json")
	mux := http.NewServeMux()
	mux.Handle(orkstackv1connect.NewEventSourceServiceHandler(s))
	server := api.NewServer("127.0.0.1:0", mux)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must.OKf(t, err, "listen")
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	return "http://" + listener.Addr().String()
}

func TestEventSourceRestart(t *testing.T) {
	s := newSlice7Sources()
	base := serveSlice7(t, s)
	out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "restart", "orders").requireExit(t, exitOK)
	if len(s.restarts) != 1 || s.restarts[0].GetName() != "orders" || s.restarts[0].GetInPlace() || s.restarts[0].GetRefreshImage() {
		t.Fatalf("sent %v", s.restarts)
	}
	if !strings.Contains(out.stdout, "Restarted event source default/orders (evs-0123456789abcdef), revision 4") {
		t.Fatalf("stdout %q", out.stdout)
	}

	// In place asks first: no terminal and no --yes refuses before anything
	// is sent, and says what in place means.
	out = runCLIWithInput(t, base, strings.NewReader(""), "event-source", "restart", "orders", "--in-place")
	if out.code == exitOK || len(s.restarts) != 1 || !strings.Contains(out.stderr, "--yes") {
		t.Fatalf("an in-place restart with nobody to ask: %+v, %d sent", out, len(s.restarts))
	}
	out = runCLIWithInput(t, base, strings.NewReader(""), "event-source", "restart", "orders", "--in-place", "--refresh-image", "--yes").requireExit(t, exitOK)
	if r := s.restarts[1]; !r.GetInPlace() || !r.GetRefreshImage() {
		t.Fatalf("sent %v", r)
	}
	if !strings.Contains(out.stdout, "warning: this source is at-most-once") {
		t.Fatalf("stdout %q", out.stdout)
	}
}

func TestEventSourceUpdate_InPlace(t *testing.T) {
	s := newSlice7Sources()
	base := serveSlice7(t, s)
	runCLIWithInput(t, base, strings.NewReader(""), "event-source", "update", "orders", "--rate", "5", "--in-place", "--yes").requireExit(t, exitOK)
	if len(s.updates) != 1 || !s.updates[0].GetInPlace() {
		t.Fatalf("sent %v", s.updates)
	}
	out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "update", "orders", "--rate", "6").requireExit(t, exitOK)
	if len(s.updates) != 2 || s.updates[1].GetInPlace() || strings.Contains(out.stdout, "No source consumes") {
		t.Fatalf("sent %v; stdout %q", s.updates, out.stdout)
	}
}

// receipts prints one line a receipt, newest first, in the words the UI
// uses: a run for an accept, a reason and cause for the rest; a message's
// identity is text, and what a publisher chose cannot steer the terminal.
func TestEventSourceReceipts(t *testing.T) {
	s := newSlice7Sources()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	s.pages = []*orkstackv1.ListReceiptsResponse{{Receipts: []*orkstackv1.Receipt{
		{MessageId: "m2", Outcome: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED, RunId: "ork-01", ReceivedAt: timestamppb.New(at)},
		{MessageId: "m1\x1b[31m", Outcome: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED, Reason: "MESSAGE_FIELD_MISSING", Cause: "outage",
			Superseded: true, ReceivedAt: timestamppb.New(at.Add(-time.Minute))},
	}, NextPageToken: "t1"}, {Receipts: []*orkstackv1.Receipt{
		{MessageId: "m0", Outcome: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED, Reason: "MESSAGE_NOT_JSON", ReceivedAt: timestamppb.New(at.Add(-time.Hour))},
	}}}
	base := serveSlice7(t, s)
	out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "receipts", "orders", "--filter", "outcome=DEAD_LETTERED,REJECTED,ACCEPTED", "--since", "24h").requireExit(t, exitOK)
	for _, want := range []string{"accepted", "ork-01", "dead-lettered (expected), superseded", "MESSAGE_FIELD_MISSING (outage)", "rejected", "MESSAGE_NOT_JSON", `m1\u001b[31m`} {
		if !strings.Contains(out.stdout, want) {
			t.Fatalf("stdout lacks %q:\n%s", want, out.stdout)
		}
	}
	if strings.Contains(out.stdout, "\x1b") {
		t.Fatal("an escape a publisher chose reached the terminal")
	}
	if len(s.receipts) != 2 || s.receipts[1].GetPageToken() != "t1" {
		t.Fatalf("pages asked %v", s.receipts)
	}
	var since bool
	for _, f := range s.receipts[0].GetFilters() {
		since = since || f.GetField() == "received_at" && f.GetOp() == orkstackv1.FilterOperator_FILTER_OPERATOR_AT_OR_AFTER
	}
	if !since {
		t.Fatalf("--since sent no received_at filter: %v", s.receipts[0].GetFilters())
	}
}

// logs writes one start's lines as text a terminal cannot obey, and says on
// stderr what the rolling window dropped.
func TestEventSourceLogs(t *testing.T) {
	s := newSlice7Sources()
	s.chunks = []*orkstackv1.StreamEventSourceLogsResponse{{Data: []byte("hello\n"), Seq: 1, Start: 2},
		{Data: []byte("bad \x1b]0;x\x07 line\n"), Seq: 2, Start: 2, DroppedBytes: 120}}
	base := serveSlice7(t, s)
	out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "logs", "orders", "--instance", "1", "--start", "2", "--stderr").requireExit(t, exitOK)
	if r := s.logs[0]; r.GetInstance() != 1 || r.GetStart() != 2 || !r.GetStderr() || r.GetFollow() {
		t.Fatalf("asked %v", r)
	}
	if !strings.HasPrefix(out.stdout, "hello\n") || strings.Contains(out.stdout, "\x1b") || !strings.Contains(out.stderr, "120 bytes") {
		t.Fatalf("stdout %q stderr %q", out.stdout, out.stderr)
	}
}

// get prints the status a source's workflow gives: its revisions, each
// instance, the broker's figures as the image reported them, the warnings,
// and a hand-over's checks.
func TestEventSourceGet_Status(t *testing.T) {
	s := newSlice7Sources()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	s.status = &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE, Release: "v1", AppliedRevision: 4,
		FailedRevision:  &orkstackv1.RevisionFailure{Revision: 5, Reason: "CONFIG_INVALID", At: timestamppb.New(at)},
		WaitingRevision: &orkstackv1.RevisionWaiting{Revision: 6, Reason: "SOURCE_HOST_FULL", Since: timestamppb.New(at)},
		Warnings:        []string{"EVENT_SOURCE_REVISION_FAILED"}, InstancesReady: 1,
		Pending: 12, Unacknowledged: -1, Redelivered: 0, DeadLetterDepth: 3, CheckedAt: timestamppb.New(at),
		Instances: []*orkstackv1.EventSourceInstance{
			{Index: 0, State: orkstackv1.InstanceState_INSTANCE_STATE_ACTIVE, OrkerId: "orker-a", Attempt: 1, Revision: 4, StartedAt: timestamppb.New(at)},
			{Index: 1, State: orkstackv1.InstanceState_INSTANCE_STATE_STARTING, Reason: "SOURCE_RESTARTING", Attempt: 3, LastFailure: "SERVICE_EXITED",
				NextStartAt: timestamppb.New(at.Add(time.Minute)), Held: "revoke-pending", HeldSince: timestamppb.New(at)},
		},
		Handover: &orkstackv1.EventSourceHandover{State: orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED, Block: orkstackv1.HandoverBlock_HANDOVER_BLOCK_NO_ENGINE,
			Detail: "nothing can be applied to it", SlotsNeeded: 2, PoolSlotsFree: 1, CarryJudged: true}}
	base := serveSlice7(t, s)
	out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "get", "orders").requireExit(t, exitOK)
	for _, want := range []string{
		"Release", "v1",
		"revision 4 runs", "revision 5 could not be applied: CONFIG_INVALID", "revision 6 waits: SOURCE_HOST_FULL",
		"EVENT_SOURCE_REVISION_FAILED",
		"as reported by the image at 2026-12-01T12:00:00Z", "pending 12", "unacknowledged not reported", "dead letters 3",
		"INDEX", "orker-a", "SOURCE_RESTARTING", "SERVICE_EXITED", "revoke-pending",
		"blocked: no engine of its release is left", "Slots needed 2, free on its pool 1", "The current release can carry it",
	} {
		if !strings.Contains(out.stdout, want) {
			t.Fatalf("get lacks %q:\n%s", want, out.stdout)
		}
	}
}

func (s *slice7Sources) DeleteEventSource(context.Context, *connect.Request[orkstackv1.DeleteEventSourceRequest]) (*connect.Response[orkstackv1.DeleteEventSourceResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletes++
	return connect.NewResponse(&orkstackv1.DeleteEventSourceResponse{}), nil
}

// delete waits until the source of the id it deleted is gone, and says so;
// --no-wait returns once the delete is written.
func TestEventSourceDelete_WaitsUntilGone(t *testing.T) {
	deleteWaitEvery = time.Millisecond
	t.Cleanup(func() { deleteWaitEvery = time.Second })
	s := newSlice7Sources()
	s.status = &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DELETING, Message: "its instances are being stopped"}
	s.goneAfter = 3
	base := serveSlice7(t, s)
	out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "delete", "orders").requireExit(t, exitOK)
	if s.deletes != 1 || s.gets < 4 || !strings.Contains(out.stdout, "is gone") {
		t.Fatalf("deletes %d, reads %d, stdout %q", s.deletes, s.gets, out.stdout)
	}

	s = newSlice7Sources()
	base = serveSlice7(t, s)
	out = runCLIWithInput(t, base, strings.NewReader(""), "event-source", "delete", "orders", "--no-wait").requireExit(t, exitOK)
	if s.gets != 1 || !strings.Contains(out.stdout, "being deleted") {
		t.Fatalf("reads %d, stdout %q", s.gets, out.stdout)
	}
}

// An update waits for its revision to be applied and says what happened:
// running, the container's check, a revision that could not be applied, or
// a wait for room that applies by itself; --no-wait does not wait.
func TestEventSourceUpdate_WaitsAndSays(t *testing.T) {
	sourceWaitEvery = time.Millisecond
	t.Cleanup(func() { sourceWaitEvery = 2 * time.Second })
	starting := &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING, AppliedRevision: 3}
	for _, tc := range []struct {
		name string
		last *orkstackv1.EventSourceStatus
		want string
		code int
	}{
		{"applied", &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE, AppliedRevision: 4, InstancesReady: 1},
			"revision 4 runs: 1 instance ready", exitOK},
		{"invalid", &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_INVALID, Reason: "CONFIG_INVALID", Message: "stream ORDERS does not exist"},
			"INVALID: CONFIG_INVALID: stream ORDERS does not exist", exitError},
		{"failed", &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE, AppliedRevision: 3,
			FailedRevision: &orkstackv1.RevisionFailure{Revision: 4, Reason: "CONFIG_INVALID"}},
			"revision 4 could not be applied (CONFIG_INVALID); revision 3 is still running", exitError},
		{"waiting for room", &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE, AppliedRevision: 3,
			WaitingRevision: &orkstackv1.RevisionWaiting{Revision: 4, Reason: "SOURCE_HOST_FULL"}},
			"revision 4 waits: SOURCE_HOST_FULL; it is applied by itself when a slot is free, and --in-place applies it now", exitOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSlice7Sources()
			s.src.ServiceRevision, s.raises = 3, true
			s.statuses = []*orkstackv1.EventSourceStatus{starting, starting, tc.last}
			base := serveSlice7(t, s)
			out := runCLIWithInput(t, base, strings.NewReader(""), "event-source", "update", "orders", "--rate", "5")
			if out.code != tc.code || !strings.Contains(out.stdout+out.stderr, tc.want) {
				t.Fatalf("exit %d, output %q; want %d and %q", out.code, out.stdout+out.stderr, tc.code, tc.want)
			}
		})
	}
	s := newSlice7Sources()
	s.src.ServiceRevision, s.raises = 3, true
	s.statuses = []*orkstackv1.EventSourceStatus{starting}
	base := serveSlice7(t, s)
	runCLIWithInput(t, base, strings.NewReader(""), "event-source", "update", "orders", "--rate", "5", "--no-wait").requireExit(t, exitOK)
	if s.gets != 1 {
		t.Fatalf("--no-wait read the source %d times; want once, before the update", s.gets)
	}
}
