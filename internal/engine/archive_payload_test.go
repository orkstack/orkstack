package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The archive's gap rule (payload-encryption.md section 7): a sealed run whose
// payloads do not open is archived with what reads and a gap line for the
// rest, never left for the cluster to delete.

const sealedArchiveRun = "ork-read"

// sealedPublish is one publish of the sealed archive fixture: its event,
// sealed under scope (the run's own when nil).
type sealedPublish struct {
	sequence int64
	typ      orkstackv1.EventType
	scope    *payloadcrypt.Scope
	// dedupe replaces the plaintext dedupe key "<run>#<sequence>"; garbage
	// makes the event's payload plaintext bytes that do not decode.
	dedupe  string
	garbage bool
}

// highestSnapshots is a snapshot store that also says the highest sequence a
// snapshot of the run names, as the object store's listing does.
type highestSnapshots struct {
	*countingSnapshotStore
	highest int64
	asked   int
}

func (s *highestSnapshots) HighestSnapshotURI(_ context.Context, _, runID string) (int64, string, error) {
	s.asked++
	if runID != sealedArchiveRun {
		return 0, "", fmt.Errorf("asked for %s", runID)
	}
	if s.highest == 0 {
		return 0, "", nil
	}
	return s.highest, snapshotURIFor(runID, s.highest), nil
}

// sealedArchiveFixture is a finished sealed run: started, with publishes as
// given, each beside a snapshot of the run at its sequence (stored in the
// bucket, plaintext), then failed. A carry, when given, makes its start a
// continued generation's.
type sealedArchiveFixture struct {
	reader *TemporalRunReader
	keys   *RunKeys
	store  *highestSnapshots
	own    *payloadcrypt.Scope
}

func newSealedArchiveFixture(t *testing.T, publishes []sealedPublish, carry *orkstackv1.RunContinuation, startScope func(own *payloadcrypt.Scope) *payloadcrypt.Scope) *sealedArchiveFixture {
	t.Helper()
	keys, own, memo, args := readerFixture(t)
	at := timestamppb.New(time.Unix(1700000000, 0))
	wf := &orkstackv1.Orkflow{Name: "flow", Namespace: "default"}
	scope := own
	if startScope != nil {
		scope = startScope(own)
	}
	start := args(scope, "ork-read", wf, marked(Canary), RunPlan{})
	if carry != nil {
		start = args(scope, "", wf, marked(Canary), RunPlan{}, carry)
	}
	store := &highestSnapshots{countingSnapshotStore: &countingSnapshotStore{objects: map[string][]byte{}}}
	events := []*historypb.HistoryEvent{{EventId: 1, EventTime: at, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{Input: start, Memo: memo}}}}
	plain := NewDataConverter(nil)
	for _, p := range publishes {
		s := own
		if p.scope != nil {
			s = p.scope
		}
		uri := snapshotURIFor(sealedArchiveRun, p.sequence)
		store.objects[uri] = mustMarshalRun(t, &orkstackv1.Run{Id: sealedArchiveRun, Namespace: "default", OrkflowName: "flow",
			Status: orkstackv1.Status_STATUS_RUNNING, Input: marked(fmt.Sprintf("record %d", p.sequence))})
		store.highest = max(store.highest, p.sequence)
		input := args(s, &orkstackv1.Event{RunId: sealedArchiveRun, Sequence: p.sequence, Type: p.typ, Message: Canary, Timestamp: at}, uri)
		key := fmt.Sprintf("%s#%d", sealedArchiveRun, p.sequence)
		if p.dedupe != "" {
			key = p.dedupe
		}
		dedupe, err := plain.ToPayload(key)
		must.OK(t, err)
		if p.garbage {
			input.Payloads[0] = &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte("{")}
		}
		input.Payloads = append(input.Payloads, dedupe)
		events = append(events, &historypb.HistoryEvent{EventId: int64(len(events) + 1), EventTime: at,
			EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
				ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
					ActivityType: &commonpb.ActivityType{Name: ActivityPublishEvent}, Input: input}}})
	}
	closing := failedClose(RunTimedOutCode)
	closing.EventId, closing.EventTime = int64(len(events)+1), at
	events = append(events, closing)
	kc := &keyRunClient{memo: memo, start: start}
	h := &sealedHistory{key: kc, events: events}
	return &sealedArchiveFixture{
		reader: newRunReader(h, nil).WithSnapshotStore(store),
		keys:   NewRunKeys(kc, keys),
		store:  store,
		own:    own,
	}
}

// archived archives the fixture's run, at its last chance or not, and reads
// its archive back: the run, its events and its gaps.
func (f *sealedArchiveFixture) archived(t *testing.T, lastResort bool) (*orkstackv1.Run, []*orkstackv1.Event, []EventGap, error) {
	t.Helper()
	ctx := context.Background()
	archiver := newLocalArchiver(t)
	h := NewHistoryArchiver(f.reader, archiver)
	var err error
	if lastResort {
		_, err = h.ArchiveLastResort(ctx, sealedArchiveRun)
	} else {
		err = h.ArchiveFromHistory(ctx, sealedArchiveRun)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	run, err := archiver.LoadRun(ctx, sealedArchiveRun)
	must.OKf(t, err, "LoadRun")
	events, err := archiver.LoadRunEvents(ctx, sealedArchiveRun)
	var lost *ArchivedEventsLostError
	if errors.As(err, &lost) {
		return run, events, lost.Gaps, nil
	}
	must.OKf(t, err, "LoadRunEvents")
	return run, events, nil, nil
}

// archivedWithoutKey archives the run at its final pass, without the key no
// engine holds, and reads it back.
func (f *sealedArchiveFixture) archivedWithoutKey(t *testing.T) (*orkstackv1.Run, []*orkstackv1.Event, []EventGap, error) {
	t.Helper()
	ctx := context.Background()
	archiver := newLocalArchiver(t)
	if _, err := NewHistoryArchiver(f.reader, archiver).ArchiveWithoutKey(ctx, sealedArchiveRun); err != nil {
		return nil, nil, nil, err
	}
	run, err := archiver.LoadRun(ctx, sealedArchiveRun)
	must.OKf(t, err, "LoadRun")
	events, err := archiver.LoadRunEvents(ctx, sealedArchiveRun)
	var lost *ArchivedEventsLostError
	if errors.As(err, &lost) {
		return run, events, lost.Gaps, nil
	}
	must.OKf(t, err, "LoadRunEvents")
	return run, events, nil, nil
}

func gapsOf(gaps []EventGap) string {
	parts := make([]string, 0, len(gaps))
	for _, g := range gaps {
		code, _, _ := strings.Cut(g.Reason, ":")
		parts = append(parts, fmt.Sprintf("%d-%d:%s", g.First, g.Last, code))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// foreign is a scope of the same run tree for another run: what it seals is
// sealed, and does not open as this run's.
func foreign(own *payloadcrypt.Scope) *payloadcrypt.Scope {
	return own.For(payloadcrypt.RunContext("ork-other"))
}

// An event that does not open with the run's key in hand never will: the run
// is archived now, with every event that opened and one gap line for each run
// of those that did not, bounded by the readable events around it, and by the
// run's own plaintext numbers at its end; its ending is then the close's.
func TestArchiveFromHistory_AnEventThatDoesNotOpenIsAGap(t *testing.T) {
	for name, tc := range map[string]struct {
		publishes []sealedPublish
		events    string
		gaps      string
	}{
		"between two that open": {
			publishes: []sealedPublish{{sequence: 1, typ: orkstackv1.EventType_EVENT_TYPE_RUN_CREATED, scope: nil}, {sequence: 2, typ: orkstackv1.EventType_EVENT_TYPE_TASK_LOG, scope: foreignScope},
				{sequence: 3, typ: orkstackv1.EventType_EVENT_TYPE_TASK_LOG, scope: foreignScope}, {sequence: 4, typ: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, scope: nil}},
			events: "[1:RUN_CREATED 4:RUN_FAILED]", gaps: "[2-3:PAYLOAD_UNREADABLE]",
		},
		"at its end": {
			publishes: []sealedPublish{{sequence: 1, typ: orkstackv1.EventType_EVENT_TYPE_RUN_CREATED, scope: nil}, {sequence: 2, typ: orkstackv1.EventType_EVENT_TYPE_TASK_LOG, scope: nil},
				{sequence: 3, typ: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, scope: foreignScope}},
			events: "[1:RUN_CREATED 2:TASK_LOG 4:RUN_FAILED]", gaps: "[3-3:PAYLOAD_UNREADABLE]",
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSealedArchiveFixture(t, withForeign(t, tc.publishes), nil, nil)
			f.reader.WithPayloadKeys(f.keys)
			run, events, gaps, err := f.archived(t, false)
			must.OKf(t, err, "ArchiveFromHistory")
			if got := eventTypesOf(events); got != tc.events {
				t.Errorf("events = %s, want %s", got, tc.events)
			}
			if got := gapsOf(gaps); got != tc.gaps {
				t.Errorf("gaps = %s, want %s", got, tc.gaps)
			}
			if run.GetStatus() != orkstackv1.Status_STATUS_FAILED || run.GetOrkflowName() != "flow" {
				t.Errorf("run = %v, want FAILED and named", run)
			}
		})
	}
}

// foreignScope marks a publish to be sealed for another run (withForeign).
var foreignScope = &payloadcrypt.Scope{}

func withForeign(t *testing.T, ps []sealedPublish) []sealedPublish {
	t.Helper()
	_, own, _, _ := readerFixture(t)
	out := append([]sealedPublish(nil), ps...)
	for i := range out {
		if out[i].scope == foreignScope {
			out[i].scope = foreign(own)
		}
	}
	return out
}

// A run whose key no engine holds is not archived while a later pass may
// have it: the sweep is told why. At its last chance it is archived from what
// is plaintext: who it is, from its memo; its record, from its newest snapshot
// in the bucket; and one gap line for its events, which name nothing of it.
func TestArchiveFromHistory_ARunWhoseKeyNoEngineHolds(t *testing.T) {
	publishes := []sealedPublish{{sequence: 1, typ: orkstackv1.EventType_EVENT_TYPE_RUN_CREATED, scope: nil}, {sequence: 2, typ: orkstackv1.EventType_EVENT_TYPE_TASK_LOG, scope: nil},
		{sequence: 3, typ: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, scope: nil}}
	f := newSealedArchiveFixture(t, publishes, nil, nil)
	other, _ := payloadcrypt.NewKey(bytes.Repeat([]byte{3}, payloadcrypt.KeySize))
	otherKeys, _ := payloadcrypt.NewEngineKeys(other)
	f.reader.WithPayloadKeys(NewRunKeys(f.keys.client.Load().runKeyClient, otherKeys))

	_, _, _, err := f.archived(t, false)
	if !errors.Is(err, payloadcrypt.ErrEngineKeyMissing) {
		t.Fatalf("ArchiveFromHistory = %v, want an error naming a missing engines' key", err)
	}

	if _, _, _, err := f.archived(t, true); !errors.Is(err, payloadcrypt.ErrEngineKeyMissing) {
		t.Fatalf("ArchiveLastResort = %v; want it refused until the run's final pass", err)
	}
	run, events, gaps, err := f.archivedWithoutKey(t)
	must.OKf(t, err, "ArchiveWithoutKey")
	if eventTypesOf(events) != "[4:RUN_FAILED]" || gapsOf(gaps) != "[1-3:PAYLOAD_KEY_UNAVAILABLE]" {
		t.Fatalf("events = %s, gaps = %s; want one gap for all three and the close's own ending", eventTypesOf(events), gapsOf(gaps))
	}
	if run.GetNamespace() != "default" || run.GetOrkflowName() != "flow" || run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Fatalf("run = %v, want it named from its memo and FAILED", run)
	}
	if markOf(run) != "record 3" {
		t.Fatalf("run input = %s, want the newest record's", markOf(run))
	}
	if strings.Contains(run.String(), Canary) {
		t.Fatalf("run = %v quotes its sealed start", run)
	}
}

// A keyless run that continued another could publish nothing: its earlier
// histories are named by a carry it cannot read. It is archived now, from its
// memo and its newest snapshot, with one gap line up to that snapshot.
func TestArchiveFromHistory_AKeylessContinuedRunIsArchivedNow(t *testing.T) {
	carry := &orkstackv1.RunContinuation{EventSequence: 5}
	f := newSealedArchiveFixture(t, nil, carry, foreign)
	f.store.highest = 5
	f.store.objects[snapshotURIFor(sealedArchiveRun, 5)] = mustMarshalRun(t, &orkstackv1.Run{Id: sealedArchiveRun, Namespace: "default",
		OrkflowName: "flow", Input: marked("record 5")})
	f.reader.WithPayloadKeys(f.keys)
	run, events, gaps, err := f.archived(t, false)
	must.OKf(t, err, "ArchiveFromHistory")
	if eventTypesOf(events) != "[6:RUN_FAILED]" || gapsOf(gaps) != "[1-5:RUN_START_UNREADABLE]" {
		t.Fatalf("events = %s, gaps = %s; want one gap through its newest snapshot and the close's ending", eventTypesOf(events), gapsOf(gaps))
	}
	if run.GetOrkflowName() != "flow" || run.GetStatus() != orkstackv1.Status_STATUS_FAILED || markOf(run) != "record 5" {
		t.Fatalf("run = %v, want it named, FAILED, with its newest record", run)
	}
}

// A keyless run that did not continue another is archived with its one
// plaintext event and its record.
func TestArchiveFromHistory_AKeylessRunsOneEvent(t *testing.T) {
	plain := payloadcrypt.Unsealed()
	f := newSealedArchiveFixture(t, []sealedPublish{{sequence: 1, typ: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, scope: plain}}, nil, foreign)
	f.reader.WithPayloadKeys(f.keys)
	run, events, gaps, err := f.archived(t, false)
	must.OKf(t, err, "ArchiveFromHistory")
	if eventTypesOf(events) != "[1:RUN_FAILED]" || len(gaps) != 0 {
		t.Fatalf("events = %s, gaps = %s; want its one event", eventTypesOf(events), gapsOf(gaps))
	}
	if run.GetOrkflowName() != "flow" || run.GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Fatalf("run = %v", run)
	}
}

// marked is an input holding one string, and markOf the string a run's input
// holds.
func marked(v string) *orkstackv1.Payload {
	return &orkstackv1.Payload{Data: &structpb.Struct{Fields: map[string]*structpb.Value{"v": structpb.NewStringValue(v)}}}
}

func markOf(run *orkstackv1.Run) string {
	return run.GetInput().GetData().GetFields()["v"].GetStringValue()
}

// FuzzDedupeSequence: a dedupe key read from a history names a number of this
// run's only in its own shape, and never a number below 1.
func FuzzDedupeSequence(f *testing.F) {
	for _, seed := range []string{"ork-read#1", "ork-read#42", "ork-read#0", "ork-read#-3", "ork-other#7", "ork-read#07", "ork-read#+5", "ork-read#", "#1", ""} {
		f.Add(seed)
	}
	dc := NewDataConverter(nil)
	f.Fuzz(func(t *testing.T, key string) {
		p, err := dc.ToPayload(key)
		if err != nil {
			t.Skip()
		}
		n := dedupeSequence(sealedArchiveRun, p)
		if n < 0 || (n > 0 && fmt.Sprintf("%s#%d", sealedArchiveRun, n) != key) {
			t.Fatalf("dedupeSequence(%q) = %d, not the key's own number", key, n)
		}
	})
}

// What bounds a gap of events that do not open is what the run itself
// numbered: a publish of a number the archive already holds widens nothing,
// a dedupe key past the events set aside is not believed, and a plaintext
// event that does not decode is no gap but an error, even in a keyless run.
func TestArchiveFromHistory_AGapIsBoundedByWhatTheRunNumbered(t *testing.T) {
	logs := orkstackv1.EventType_EVENT_TYPE_TASK_LOG
	created := orkstackv1.EventType_EVENT_TYPE_RUN_CREATED
	for name, tc := range map[string]struct {
		publishes []sealedPublish
		events    string
		gaps      string
	}{
		"a number the archive already holds": {
			publishes: []sealedPublish{{sequence: 1, typ: created}, {sequence: 2, typ: logs},
				{sequence: 2, typ: logs, scope: foreignScope}, {sequence: 3, typ: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED}},
			events: "[1:RUN_CREATED 2:TASK_LOG 3:RUN_FAILED]", gaps: "[]",
		},
		"a dedupe key far past the events set aside": {
			publishes: []sealedPublish{{sequence: 1, typ: created}, {sequence: 2, typ: logs, scope: foreignScope, dedupe: "ork-read#9223372036854775807"}},
			events:    "[1:RUN_CREATED 3:RUN_FAILED]", gaps: "[2-2:PAYLOAD_UNREADABLE]",
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSealedArchiveFixture(t, withForeign(t, tc.publishes), nil, nil)
			f.store.highest = 0 // the bucket bounds nothing here
			f.reader.WithPayloadKeys(f.keys)
			_, events, gaps, err := f.archived(t, false)
			must.OKf(t, err, "ArchiveFromHistory")
			if got := eventTypesOf(events); got != tc.events {
				t.Errorf("events = %s, want %s", got, tc.events)
			}
			if got := gapsOf(gaps); got != tc.gaps {
				t.Errorf("gaps = %s, want %s", got, tc.gaps)
			}
		})
	}
	t.Run("a plaintext event that does not decode, in a keyless run", func(t *testing.T) {
		f := newSealedArchiveFixture(t, []sealedPublish{{sequence: 1, typ: created, scope: payloadcrypt.Unsealed(), garbage: true}}, nil, foreign)
		f.reader.WithPayloadKeys(f.keys)
		if _, _, _, err := f.archived(t, false); err == nil {
			t.Fatal("archived; want the decode's error")
		}
	})
}

// A keyless run that carried on, with no snapshot in the bucket to number
// its earlier histories by, is archived saying on its record that they are
// not in its archive: no gap line can name numbers nothing records.
func TestArchiveFromHistory_AKeylessContinuedRunWithNoRecordSaysWhatIsMissing(t *testing.T) {
	f := newSealedArchiveFixture(t, nil, &orkstackv1.RunContinuation{EventSequence: 5}, foreign)
	f.reader.WithPayloadKeys(f.keys)
	run, _, gaps, err := f.archived(t, false)
	must.OKf(t, err, "ArchiveFromHistory")
	if len(gaps) != 0 || !strings.Contains(run.GetError().GetDetails(), "earlier histories") {
		t.Fatalf("gaps = %s, error = %v; want the loss said on the run's record", gapsOf(gaps), run.GetError())
	}
}
