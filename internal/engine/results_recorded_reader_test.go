package engine

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// withMemoField sets one memo field on a start event, creating the memo when
// the event has none.
func withMemoField(event *historypb.HistoryEvent, key string, payload *commonpb.Payload) *historypb.HistoryEvent {
	attrs := event.GetWorkflowExecutionStartedEventAttributes()
	if attrs.Memo == nil {
		attrs.Memo = &commonpb.Memo{}
	}
	if attrs.Memo.Fields == nil {
		attrs.Memo.Fields = map[string]*commonpb.Payload{}
	}
	attrs.Memo.Fields[key] = payload
	return event
}

// TestStartedRun_ReadsResultsRecordedFromTheMemo: a run's first read, with no
// saved state yet, takes results_recorded from the start's plaintext memo,
// written as RunStartMemo writes it (a string) or as a JSON boolean, and
// reads a sealed run keyless the same way.
func TestStartedRun_ReadsResultsRecordedFromTheMemo(t *testing.T) {
	const runID = "ork-results-memo"
	wf := &orkstackv1.Orkflow{Name: "hello_ork", Version: "0.1.0"}
	dc := NewDataConverter(nil)
	memoPayload := func(t *testing.T, v any) *commonpb.Payload {
		t.Helper()
		p, err := dc.ToPayload(v)
		must.OK(t, err)
		return p
	}
	t.Run("plain", func(t *testing.T) {
		for name, tc := range map[string]struct {
			payload *commonpb.Payload
			want    bool
		}{
			"absent":           {nil, false},
			"the string true":  {memoPayload(t, "true"), true},
			"a JSON true":      {memoPayload(t, true), true},
			"the string false": {memoPayload(t, "false"), false},
			"a JSON false":     {memoPayload(t, false), false},
		} {
			t.Run(name, func(t *testing.T) {
				event := startedEvent(t, runID, wf)
				if tc.payload != nil {
					withMemoField(event, MemoResultsRecorded, tc.payload)
				}
				reader, _ := readerOver([]*historypb.HistoryEvent{event}, runID)
				run, err := reader.GetRun(context.Background(), runID)
				must.OKf(t, err, "GetRun")
				if run.GetResultsRecorded() != tc.want {
					t.Fatalf("results_recorded = %v, want %v", run.GetResultsRecorded(), tc.want)
				}
			})
		}
	})
	t.Run("sealed, opened with its key", func(t *testing.T) {
		r, rk, h := sealedReaderFixture(t, nil, nil)
		h.events = h.events[:1]
		withMemoField(h.events[0], MemoResultsRecorded, memoPayload(t, "true"))
		r.WithPayloadKeys(rk)
		run, err := r.GetRun(context.Background(), "ork-read")
		must.OKf(t, err, "GetRun")
		if !run.GetResultsRecorded() {
			t.Fatal("a sealed run's results_recorded is false; its memo says true")
		}
	})
	t.Run("sealed, keyless", func(t *testing.T) {
		r, _, h := sealedReaderFixture(t, nil, nil)
		h.events = h.events[:1]
		withMemoField(h.events[0], MemoResultsRecorded, memoPayload(t, "true"))
		r.WithPayloadKeys(failingKeys{payloadcrypt.ErrKeyless})
		run, err := r.GetRun(context.Background(), "ork-read")
		must.OKf(t, err, "GetRun")
		if !run.GetResultsRecorded() {
			t.Fatal("a keyless sealed run's results_recorded is false; its memo says true")
		}
		if run.GetPayloadEncrypted() != true || run.GetPayloadKeyState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_REFUSED {
			t.Fatalf("a keyless run = encrypted %v, state %v; want its start's key refused",
				run.GetPayloadEncrypted(), run.GetPayloadKeyState())
		}
	})
}

// TestStartedRun_AnUndecodableResultsRecordedMemoFailsClosed: a memo field
// that is present and cannot be decoded marks the run as one whose results
// the engine records, and logs a warning; it never reads as absent.
func TestStartedRun_AnUndecodableResultsRecordedMemoFailsClosed(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	const runID = "ork-results-undecodable"
	wf := &orkstackv1.Orkflow{Name: "hello_ork", Version: "0.1.0"}
	for name, payload := range map[string]*commonpb.Payload{
		"an object":     {Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`{"results":true}`)},
		"a number":      {Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`1`)},
		"not JSON":      {Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`{`)},
		"a nil payload": nil,
	} {
		t.Run(name, func(t *testing.T) {
			logged.Reset()
			event := withMemoField(startedEvent(t, runID, wf), MemoResultsRecorded, payload)
			reader, _ := readerOver([]*historypb.HistoryEvent{event}, runID)
			run, err := reader.GetRun(context.Background(), runID)
			must.OKf(t, err, "GetRun")
			if !run.GetResultsRecorded() {
				t.Fatal("an undecodable results_recorded memo read as absent; it must fail closed")
			}
			if !strings.Contains(logged.String(), "results_recorded") || !strings.Contains(logged.String(), "WARN") {
				t.Fatalf("log = %q, want a warning naming results_recorded", logged.String())
			}
		})
	}
}

// TestMergeRunSnapshot_KeepsResultsRecorded: a later snapshot that omits or
// denies the flag never takes back what the start said.
func TestMergeRunSnapshot_KeepsResultsRecorded(t *testing.T) {
	for name, tc := range map[string]struct {
		base, next *orkstackv1.Run
		want       bool
	}{
		"base true, next false": {&orkstackv1.Run{Id: "ork-1", ResultsRecorded: true}, &orkstackv1.Run{Id: "ork-1"}, true},
		"base false, next true": {&orkstackv1.Run{Id: "ork-1"}, &orkstackv1.Run{Id: "ork-1", ResultsRecorded: true}, true},
		"both false":            {&orkstackv1.Run{Id: "ork-1"}, &orkstackv1.Run{Id: "ork-1"}, false},
		"next nil":              {&orkstackv1.Run{Id: "ork-1", ResultsRecorded: true}, nil, true},
		"base nil":              {nil, &orkstackv1.Run{Id: "ork-1", ResultsRecorded: true}, true},
	} {
		t.Run(name, func(t *testing.T) {
			merged := mergeRunSnapshot(tc.base, tc.next)
			if merged.GetResultsRecorded() != tc.want {
				t.Fatalf("merged results_recorded = %v, want %v", merged.GetResultsRecorded(), tc.want)
			}
		})
	}
}

// TestGetRun_ARunReadWithoutItsSnapshotStillSaysItsResultsAreRecorded: a
// live run whose newest saved state is gone reads from history and, now, the
// start's memo, so results_recorded is not lost with the snapshot.
func TestGetRun_ARunReadWithoutItsSnapshotStillSaysItsResultsAreRecorded(t *testing.T) {
	const runID = "ork-results-live-missing"
	wf := &orkstackv1.Orkflow{Name: "results-ork", Version: "1.0.0"}
	memo, err := NewDataConverter(nil).ToPayload("true")
	must.OK(t, err)
	history := func() []*historypb.HistoryEvent {
		return []*historypb.HistoryEvent{
			withMemoField(startedEvent(t, runID, wf), MemoResultsRecorded, memo),
			publishEventWithURI(t, 2, &orkstackv1.Event{RunId: runID, Sequence: 1,
				Type:   orkstackv1.EventType_EVENT_TYPE_RUN_STARTED,
				Status: orkstackv1.Status_STATUS_RUNNING}, "memory://first"),
			publishEventWithURI(t, 3, &orkstackv1.Event{RunId: runID, Sequence: 2,
				Type:   orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
				Status: orkstackv1.Status_STATUS_SUCCEEDED}, "memory://last"),
		}
	}
	t.Run("no saved state at all", func(t *testing.T) {
		reader, _ := readerOver(history(), runID)
		reader.WithSnapshotStore(&countingSnapshotStore{objects: map[string][]byte{}})
		run, err := reader.GetRun(context.Background(), runID)
		must.OKf(t, err, "GetRun")
		if !run.GetResultsRecorded() {
			t.Fatal("a live run read without saved state lost results_recorded from its start")
		}
	})
	t.Run("a prior saved state that does not carry it", func(t *testing.T) {
		prior, err := proto.Marshal(&orkstackv1.Run{Id: runID, Status: orkstackv1.Status_STATUS_RUNNING})
		must.OK(t, err)
		reader, _ := readerOver(history(), runID)
		reader.WithSnapshotStore(&countingSnapshotStore{objects: map[string][]byte{"memory://first": prior}})
		run, err := reader.GetRun(context.Background(), runID)
		must.OKf(t, err, "GetRun")
		if !run.GetResultsRecorded() {
			t.Fatal("merging a prior snapshot that omits results_recorded took back the start's flag")
		}
	})
}

// FuzzMemoBool: whatever bytes the cluster returns as the results-recorded
// memo, decoding never panics; an accepted answer is exactly the boolean the
// payload encodes, an absent field is false, and every other value is an
// error (which its caller treats as true, fail closed).
func FuzzMemoBool(f *testing.F) {
	dc := DataConverter()
	for _, seed := range []any{"true", "false", true, false, "yes", "", 1, []any{true}, map[string]any{"x": true}} {
		if p, err := dc.ToPayload(seed); err == nil && p != nil {
			f.Add(p.GetData(), string(p.GetMetadata()["encoding"]))
		}
	}
	f.Add([]byte("null"), "json/plain")
	f.Add([]byte("{"), "json/plain")
	f.Add([]byte{}, "json/plain")
	f.Add([]byte{}, "")
	f.Fuzz(func(t *testing.T, data []byte, encoding string) {
		p := &commonpb.Payload{Data: data}
		if encoding != "" {
			p.Metadata = map[string][]byte{"encoding": []byte(encoding)}
		}
		memo := &commonpb.Memo{Fields: map[string]*commonpb.Payload{MemoResultsRecorded: p}}
		got, err := memoBool(dc, memo, MemoResultsRecorded)
		absent, absentErr := memoBool(dc, &commonpb.Memo{}, MemoResultsRecorded)
		if absentErr != nil || absent {
			t.Fatalf("an absent field = %v, %v; want false, nil", absent, absentErr)
		}
		if err != nil {
			return
		}
		var s string
		if dc.FromPayload(p, &s) == nil && (s == "true" || s == "false") {
			if got != (s == "true") {
				t.Fatalf("string %q decoded to %v", s, got)
			}
			return
		}
		var b bool
		if dc.FromPayload(p, &b) == nil && !bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
			if got != b {
				t.Fatalf("JSON boolean %q decoded to %v", data, got)
			}
			return
		}
		t.Fatalf("memoBool accepted %q (encoding %q) as %v, which is no boolean", data, encoding, got)
	})
}
