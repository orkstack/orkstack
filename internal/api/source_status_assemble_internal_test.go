package api

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// statusRead is a source with two instances on revision 3 (d3), index 0
// consuming and index 1 waiting for a host, on release r1.
func statusRead() engine.SourceStatusRead {
	beat := eventsources.HeartbeatDetails{V: 1, Epoch: 5, State: "active",
		Broker: &eventsources.BrokerDetails{CheckedAt: statusNow.Add(-10 * time.Second), Pending: 12, Unacknowledged: 2, Redelivered: 1,
			MaxDeliveries: 5, LeaseSeconds: 30, RetentionSeconds: 3600, DeadLetterDepth: 4}}
	return engine.SourceStatusRead{Found: true, Open: true, Release: "r1",
		Now: eventsource.Now{Wanted: 2, Source: eventsource.Source{Instances: 2}, Slots: map[int32]eventsource.SlotMemo{
			0: {Current: eventsource.SlotEpoch{Epoch: 5, Digest: "d3"}},
			1: {Current: eventsource.SlotEpoch{Epoch: 6, Digest: "d3"}}}},
		Carry: eventsource.Carry{Format: 1, Pinned: eventsource.Pin(time.Hour, time.Minute, time.Minute),
			Target: &eventsource.Spec{Revision: 3, Digest: "d3", Queue: "ork-source-main"},
			Good:   &eventsource.Spec{Revision: 3, Digest: "d3", Queue: "ork-source-main"}},
		CarryRead: true,
		Activities: []engine.SourceActivityRead{
			{Index: 0, Epoch: 5, Started: true, Attempt: 1, Worker: "orker-a", ScheduledAt: statusNow.Add(-3 * time.Minute),
				StartedAt: statusNow.Add(-2 * time.Minute), HeartbeatAt: statusNow.Add(-3 * time.Second), Details: beat, DetailsOK: true},
			{Index: 1, Epoch: 6, Attempt: 1, ScheduledAt: statusNow.Add(-time.Minute)},
		}}
}

func allConfirmed(int32, int64, int32) confirmFact { return confirmPresent }

func TestAssembleStatus_ASourceThatConsumes(t *testing.T) {
	st := assembleStatus(statusNow, statusRead(), allConfirmed, map[string]hostFacts{"ork-source-main": {PolledKnown: true, Polled: true}})
	if st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE || st.GetInstancesReady() != 1 || st.GetAppliedRevision() != 3 || st.GetRelease() != "r1" {
		t.Fatalf("%v", st)
	}
	if n := len(st.GetInstances()); n != 2 {
		t.Fatalf("%d instances; want 2", n)
	}
	if i := st.GetInstances()[1]; i.GetState() != orkstackv1.InstanceState_INSTANCE_STATE_STARTING || i.GetReason() != eventsources.ReasonSourceHostFull || i.GetRevision() != 3 {
		t.Fatalf("the waiting one: %v", i)
	}
	// The broker's facts are the consuming instance's report, with its time.
	if st.GetPending() != 12 || st.GetUnacknowledged() != 2 || st.GetDeadLetterDepth() != 4 || st.GetMaxDeliveries() != 5 ||
		st.GetLease().AsDuration() != 30*time.Second || st.GetRetention().AsDuration() != time.Hour || !st.GetCheckedAt().AsTime().Equal(statusNow.Add(-10*time.Second)) {
		t.Fatalf("broker facts: %v", st)
	}
	if st.GetFailedRevision() != nil || st.GetWaitingRevision() != nil || len(st.GetWarnings()) != 0 {
		t.Fatalf("nothing failed or waits: %v", st)
	}
}

// With nothing reported, the broker's figures say the image did not say.
func TestAssembleStatus_BrokerFactsNobodyReported(t *testing.T) {
	read := statusRead()
	read.Activities = read.Activities[1:]
	st := assembleStatus(statusNow, read, allConfirmed, nil)
	if st.GetPending() != -1 || st.GetUnacknowledged() != -1 || st.GetRedelivered() != -1 || st.GetDeadLetterDepth() != -1 || st.GetCheckedAt() != nil {
		t.Fatalf("%v", st)
	}
	if st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING {
		t.Fatalf("nothing consumes: %v", st.GetState())
	}
}

func TestAssembleStatus_RevisionsFailedAndWaiting(t *testing.T) {
	failedAt := statusNow.Add(-time.Hour)
	read := statusRead()
	read.Carry.Target = &eventsource.Spec{Revision: 4, Digest: "d4", Queue: "ork-source-main"}
	read.Carry.Failed = &eventsource.FailedSpec{Spec: *read.Carry.Target, Reason: "CONFIG_INVALID", At: failedAt}
	st := assembleStatus(statusNow, read, allConfirmed, nil)
	if f := st.GetFailedRevision(); f.GetRevision() != 4 || f.GetReason() != "CONFIG_INVALID" || !f.GetAt().AsTime().Equal(failedAt) {
		t.Fatalf("failed: %v", f)
	}
	if !slices.Contains(st.GetWarnings(), eventsources.ReasonRevisionFailed) {
		t.Fatalf("warnings %v", st.GetWarnings())
	}

	// Revision 5's replacement of index 0 waits beside it: a wait, never a
	// failure.
	read = statusRead()
	read.Carry.Target = &eventsource.Spec{Revision: 5, Digest: "d5", Queue: "ork-source-main"}
	slot := read.Now.Slots[0]
	slot.Replacement = &eventsource.SlotEpoch{Epoch: 7, Digest: "d5"}
	read.Now.Slots[0] = slot
	read.Activities = append(read.Activities, engine.SourceActivityRead{Index: 0, Epoch: 7, Attempt: 1, ScheduledAt: statusNow.Add(-2 * time.Minute)})
	st = assembleStatus(statusNow, read, allConfirmed, map[string]hostFacts{"ork-source-main": {PolledKnown: true, Polled: true}})
	w := st.GetWaitingRevision()
	if w.GetRevision() != 5 || w.GetReason() != eventsources.ReasonSourceHostFull || !w.GetSince().AsTime().Equal(statusNow.Add(-2*time.Minute)) {
		t.Fatalf("waiting: %v", w)
	}
	if st.GetFailedRevision() != nil || st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE {
		t.Fatalf("%v", st)
	}
	if i := st.GetInstances()[0]; i.GetState() != orkstackv1.InstanceState_INSTANCE_STATE_ACTIVE || i.GetRevision() != 3 {
		t.Fatalf("index 0 is the running one: %v", i)
	}
}

// An instance asked to stop that the workflow no longer lists was gone on
// without: it is stuck.
func TestAssembleStatus_AStopTheWorkflowWentOnWithout(t *testing.T) {
	read := statusRead()
	read.Activities = append(read.Activities, engine.SourceActivityRead{Index: 2, Epoch: 3, Started: true, CancelRequested: true,
		Attempt: 1, Worker: "orker-b", StartedAt: statusNow.Add(-time.Hour)})
	st := assembleStatus(statusNow, read, allConfirmed, nil)
	if n := len(st.GetInstances()); n != 3 {
		t.Fatalf("%d instances; want the stuck one listed", n)
	}
	if i := st.GetInstances()[2]; i.GetState() != orkstackv1.InstanceState_INSTANCE_STATE_STOPPING || i.GetReason() != eventsources.ReasonInstanceStopStuck || i.GetOrkerId() != "orker-b" {
		t.Fatalf("%v", i)
	}
}

func TestAssembleStatus_NotesAndWarnings(t *testing.T) {
	read := statusRead()
	read.Carry.Continued = &eventsource.Continued{When: statusNow.Add(-time.Hour), How: eventsource.EndedForced}
	read.Now.Events = 2*read.Carry.Pinned.BudgetEvents + 1
	st := assembleStatus(statusNow, read, allConfirmed, nil)
	for _, want := range []string{eventsources.ReasonContinued, eventsources.ReasonHistoryHigh} {
		if !slices.Contains(st.GetWarnings(), want) {
			t.Errorf("warnings %v lack %s", st.GetWarnings(), want)
		}
	}
	read.Carry.Continued.When = statusNow.Add(-25 * time.Hour)
	read.Now.Events = 0
	if st := assembleStatus(statusNow, read, allConfirmed, nil); len(st.GetWarnings()) != 0 {
		t.Fatalf("a day-old note and a small history still warn: %v", st.GetWarnings())
	}
}

// A source whose workflow is not there yet is being started.
func TestAssembleStatus_NoWorkflowYet(t *testing.T) {
	st := assembleStatus(statusNow, engine.SourceStatusRead{}, allConfirmed, nil)
	if st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING || st.GetReason() != eventsources.ReasonNotConverged {
		t.Fatalf("%v", st)
	}
}

type statusReads struct {
	read engine.SourceStatusRead
	err  error
}

func (r statusReads) StatusRead(context.Context, string) (engine.SourceStatusRead, error) {
	return r.read, r.err
}

// What GetEventSource shows of a running source: its workflow's facts, each
// started attempt judged by its own confirm record; and, where a read
// fails, that it could not be read, never a guess.
func TestRunningStatus_ReadsTheWorkflowAndTheConfirmRecords(t *testing.T) {
	src := &orkstackv1.EventSource{Id: "evs-0123456789abcdef", Namespace: "default", Name: "orders"}
	var asked []artifacts.InstanceAttempt
	s := &Service{logger: slog.New(slog.DiscardHandler), now: func() time.Time { return statusNow }, sourceStatusOf: statusReads{read: statusRead()},
		sourceConfirms: func(_ context.Context, a artifacts.InstanceAttempt) (artifacts.ConfirmRecord, bool, error) {
			asked = append(asked, a)
			return artifacts.ConfirmRecord{}, true, nil
		}}
	st := s.runningStatus(context.Background(), src)
	if st.GetInstancesReady() != 1 || len(asked) != 1 || asked[0] != (artifacts.InstanceAttempt{SourceID: src.GetId(), Index: 0, Epoch: 5, Attempt: 1}) {
		t.Fatalf("%v; asked %v", st, asked)
	}

	s.sourceConfirms = func(context.Context, artifacts.InstanceAttempt) (artifacts.ConfirmRecord, bool, error) {
		return artifacts.ConfirmRecord{}, false, errors.New("store down")
	}
	if st := s.runningStatus(context.Background(), src); st.GetInstancesReady() != 0 || st.GetInstances()[0].GetState() != orkstackv1.InstanceState_INSTANCE_STATE_STARTING {
		t.Fatalf("an unread record was read as a confirmation: %v", st)
	}

	s.sourceStatusOf = statusReads{err: errors.New("cluster down")}
	if st := s.runningStatus(context.Background(), src); st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING ||
		!strings.Contains(st.GetMessage(), "could not be read") || len(st.GetInstances()) != 0 {
		t.Fatalf("%v", st)
	}
}

// A source on a release the deployment no longer routes to says what its
// hand-over waits for, and warns that it is pending.
func TestStatusHandover(t *testing.T) {
	routed := engine.ReleaseObservation{Routing: engine.Routing{Current: "v2"}, EngineReplicas: map[string]int{"r1": 1, "v2": 1}}
	read := statusRead()
	if h := statusHandover(read, routed, "v2"); h == nil || h.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_WAITING ||
		h.GetSlotsNeeded() != 2 || h.GetPoolSlotsFree() != -1 || !h.GetCarryJudged() {
		t.Fatalf("on v1, v2 current: %v", h)
	}
	ramp := routed
	ramp.Routing.Ramping, ramp.Routing.RampPercent = "v3", 10
	if h := statusHandover(read, ramp, "v1"); h.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_HELD || h.GetBlock() != orkstackv1.HandoverBlock_HANDOVER_BLOCK_RAMP || h.GetCarryJudged() {
		t.Fatalf("a ramp stands: %v", h)
	}
	gone := routed
	gone.EngineReplicas = map[string]int{"v2": 1}
	if h := statusHandover(read, gone, "v2"); h.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED || h.GetBlock() != orkstackv1.HandoverBlock_HANDOVER_BLOCK_NO_ENGINE {
		t.Fatalf("no engine of v1: %v", h)
	}
	on := routed
	on.Routing.Current = "r1"
	if h := statusHandover(read, on, "r1"); h != nil {
		t.Fatalf("a source on the current release: %v", h)
	}
}

// receiptsOf answers a listing with keys newest first and their receipts.
type receiptsOf struct {
	keys []artifacts.ReceiptKeyFacts
	body map[string]*orkstackv1.Receipt
}

func (r receiptsOf) ReceiptKeys(_ context.Context, _, _ string, scan artifacts.ReceiptScan) ([]artifacts.ReceiptKeyFacts, string, error) {
	var out []artifacts.ReceiptKeyFacts
	for _, k := range r.keys {
		if !scan.NotBefore.IsZero() && k.Taken.Before(scan.NotBefore) {
			break
		}
		if scan.Keep == nil || scan.Keep(k) {
			out = append(out, k)
		}
	}
	return out, "", nil
}

func (r receiptsOf) ReadReceipt(_ context.Context, key string) (*orkstackv1.Receipt, error) {
	return r.body[key], nil
}

// A consuming source whose latest deliveries were given back because
// accepting them failed, with nothing accepted since, reads WAITING with
// ACCEPT_FAILING and the cause; for display only.
func TestAcceptFailing(t *testing.T) {
	released := artifacts.ReceiptKeyFacts{Key: "k2", Taken: statusNow.Add(-time.Minute), Outcome: artifacts.ReceiptReleased}
	accepted := artifacts.ReceiptKeyFacts{Key: "k1", Taken: statusNow.Add(-2 * time.Minute), Outcome: artifacts.ReceiptAccepted}
	bodies := map[string]*orkstackv1.Receipt{"k2": {Reason: "MESSAGE_RELEASED_ACCEPT_FAILING", Cause: "outage"}}
	s := &Service{logger: slog.New(slog.DiscardHandler), now: func() time.Time { return statusNow }}
	src := &orkstackv1.EventSource{Id: "evs-0123456789abcdef", Namespace: "default", Name: "orders"}

	s.sourceReceipts = receiptsOf{keys: []artifacts.ReceiptKeyFacts{released, accepted}, body: bodies}
	st := &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE}
	s.markAcceptFailing(context.Background(), src, st)
	if st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_WAITING || st.GetReason() != eventsources.ReasonAcceptFailing || !strings.Contains(st.GetMessage(), "outage") {
		t.Fatalf("%v", st)
	}

	s.sourceReceipts = receiptsOf{keys: []artifacts.ReceiptKeyFacts{accepted, released}, body: bodies}
	st = &orkstackv1.EventSourceStatus{State: orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE}
	s.markAcceptFailing(context.Background(), src, st)
	if st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE {
		t.Fatalf("an accept after it: %v", st)
	}
}

// Resolving a source's image again changes the code it runs and the runs it
// starts, so a restart that does needs the update's rights: an operator who
// may restart may not refresh the image.
func TestRestartEventSource_RefreshImageNeedsTheUpdatesRights(t *testing.T) {
	s := newAccessService(t)
	a, _ := accessFor(t, authn.ModeEnforce, nil, &orkstackv1.Binding{Name: "ops", Role: authz.RoleOperator, Scope: "deployment", Subjects: []string{"user:corp:alice"}})
	s.access = a
	store, err := artifacts.NewLocalEventSourceStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s.eventSources, s.eventSourceSettings.Enabled, s.system.BuildID = store, true, "b1"
	if _, err := store.Create(context.Background(), &orkstackv1.EventSource{Id: "evs-0123456789abcdef", Namespace: "default", Name: "orders",
		OrkflowName: "handle-order", Uses: "ghcr.io/acme/source:1", ServiceRevision: 1}); err != nil {
		t.Fatal(err)
	}
	_, err = s.RestartEventSource(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders", RefreshImage: true}))
	if connect.CodeOf(err) != connect.CodePermissionDenied || !strings.Contains(err.Error(), string(authz.PermEventSourceWrite)) {
		t.Fatalf("an operator refreshed a source's image: %v", err)
	}
}
