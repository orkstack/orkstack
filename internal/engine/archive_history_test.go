package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// A run the workflow never archived — terminated from outside, or whose
// ending object storage refused — is archived from its history instead. These
// tests hold what that archive says: what a live read of the run said, or the
// same with what could not be recovered stated.

var archiveClosedAt = readerEpoch.Add(time.Minute)

func newLocalArchiver(t *testing.T) *RunArchiver {
	t.Helper()
	store, err := artifacts.NewLocalRunArchive(t.TempDir())
	must.OK(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return NewRunArchiver(store)
}

// withTaskRow rewrites the record the store holds for one event, so the run
// has a task to show at that event.
func withTaskRow(t *testing.T, store *countingSnapshotStore, runID string, sequence int64, status orkstackv1.Status) {
	t.Helper()
	uri := snapshotURIFor(runID, sequence)
	run := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(store.objects[uri], run))
	run.TaskRuns = []*orkstackv1.TaskRun{{TaskId: "work", Status: status}}
	store.objects[uri] = mustMarshalRun(t, run)
}

// helloRunEndingWith is helloRun without its terminal publish, closed by
// closing: the run that never archived itself. Its records of events 2 and 3
// show its task.
func helloRunEndingWith(t *testing.T, runID string, closing *historypb.HistoryEvent) ([]*historypb.HistoryEvent, *countingSnapshotStore) {
	t.Helper()
	events, store := helloRun(t, runID)
	withTaskRow(t, store, runID, 2, orkstackv1.Status_STATUS_PENDING)
	withTaskRow(t, store, runID, 3, orkstackv1.Status_STATUS_RUNNING)
	events = withoutPublishes(events, 1)
	closing.EventId = int64(len(events) + 1)
	if closing.EventTime == nil {
		closing.EventTime = timestamppb.New(archiveClosedAt)
	}
	return append(events, closing), store
}

func terminatedClose() *historypb.HistoryEvent {
	return closedEvent(0, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, archiveClosedAt)
}

// TestArchiveFromHistory_SaysWhatALiveReadSaid: for every ending that leaves a
// run with no archive, the archive built from its history answers what the
// run's live reads answered, so reading the run after it is retired changes
// nothing. Each row also says what the live read was, so a row cannot pass by
// both reads being empty.
func TestArchiveFromHistory_SaysWhatALiveReadSaid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(t *testing.T, runID string) (*TemporalRunReader, string)
		// status, code and lastEvent are what the run must read as.
		status    orkstackv1.Status
		code      string
		lastEvent orkstackv1.EventType
		// tasks is how many task rows the run must show.
		tasks      int
		canceledBy string
	}{
		{
			name: "terminated from outside",
			build: func(t *testing.T, runID string) (*TemporalRunReader, string) {
				events, store := helloRunEndingWith(t, runID, terminatedClose())
				reader, _ := readerOver(events, runID)
				return reader.WithSnapshotStore(store), runID
			},
			status: orkstackv1.Status_STATUS_CANCELED, code: "RUN_TERMINATED",
			lastEvent: orkstackv1.EventType_EVENT_TYPE_RUN_CANCELED, tasks: 1,
		},
		{
			name: "its ending refused by object storage",
			build: func(t *testing.T, runID string) (*TemporalRunReader, string) {
				events, store := helloRunEndingWith(t, runID, failedClose(""))
				reader, _ := readerOver(events, runID)
				return reader.WithSnapshotStore(store), runID
			},
			status: orkstackv1.Status_STATUS_FAILED, code: "RUN_FAILED",
			lastEvent: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, tasks: 1,
		},
		{
			name: "its ending published, its archive write refused",
			build: func(t *testing.T, runID string) (*TemporalRunReader, string) {
				events, store := helloRun(t, runID)
				withTaskRow(t, store, runID, 4, orkstackv1.Status_STATUS_SUCCEEDED)
				events = append(events, closedEvent(int64(len(events)+1),
					enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, archiveClosedAt))
				reader, _ := readerOver(events, runID)
				return reader.WithSnapshotStore(store), runID
			},
			status: orkstackv1.Status_STATUS_SUCCEEDED, lastEvent: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED, tasks: 1,
		},
		{
			name: "canceled by someone, its archive write refused",
			build: func(t *testing.T, runID string) (*TemporalRunReader, string) {
				events, store := canceledRun(t, runID, mustCancelCause(t, "dana@acme"), true)
				reader, _ := readerOver(events, runID)
				return reader.WithSnapshotStore(store), runID
			},
			status: orkstackv1.Status_STATUS_CANCELED, code: runCanceledCode,
			lastEvent: orkstackv1.EventType_EVENT_TYPE_RUN_CANCELED, canceledBy: "dana@acme",
		},
		{
			name: "terminated in a later part of a long run",
			build: func(t *testing.T, _ string) (*TemporalRunReader, string) {
				f := newChain(t, chainSpec{closed: []int{5, 4}, current: 2, closeWith: closedEvent(9,
					enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, chainCreatedAt.Add(time.Hour))})
				return f.reader, f.runID
			},
			status: orkstackv1.Status_STATUS_CANCELED, code: "RUN_TERMINATED",
			lastEvent: orkstackv1.EventType_EVENT_TYPE_RUN_CANCELED, tasks: len(chainState().GetTaskRuns()),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			reader, runID := tc.build(t, "ork-from-history")
			liveRun, err := reader.GetRun(ctx, runID)
			must.OKf(t, err, "GetRun")
			liveEvents, err := reader.Events(ctx, runID, 0)
			must.OKf(t, err, "Events")

			archiver := newLocalArchiver(t)
			must.OKf(t, NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")

			run, err := archiver.LoadRun(ctx, runID)
			must.OKf(t, err, "LoadRun")
			if !proto.Equal(run, liveRun) {
				t.Fatalf("the archive's run differs from the live read:\narchive %v\nlive    %v", run, liveRun)
			}
			events, err := archiver.LoadRunEvents(ctx, runID)
			must.OKf(t, err, "LoadRunEvents")
			if eventTypesOf(events) != eventTypesOf(liveEvents) {
				t.Fatalf("the archive's events are %s, the live read's %s", eventTypesOf(events), eventTypesOf(liveEvents))
			}
			if run.GetStatus() != tc.status || run.GetError().GetCode() != tc.code || len(run.GetTaskRuns()) != tc.tasks ||
				run.GetCanceledBy() != tc.canceledBy || run.GetFinishedAt() == nil {
				t.Fatalf("run = %s %q with %d tasks, by %q, finished %v; want %s %q with %d tasks, by %q, finished",
					run.GetStatus(), run.GetError().GetCode(), len(run.GetTaskRuns()), run.GetCanceledBy(), run.GetFinishedAt(),
					tc.status, tc.code, tc.tasks, tc.canceledBy)
			}
			if last := events[len(events)-1]; last.GetType() != tc.lastEvent {
				t.Fatalf("the archive's stream ends %s, want %s", last.GetType(), tc.lastEvent)
			}
		})
	}
}

// TestArchiveFromHistory_AnArchivedRunIsListedAndRetired: the run gets the
// index row every archive has, under its namespace, so it is listed and the
// retention walk finds it.
func TestArchiveFromHistory_AnArchivedRunIsListed(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-listed"
	events, store := helloRunEndingWith(t, runID, terminatedClose())
	reader, _ := readerOver(events, runID)
	reader = reader.WithSnapshotStore(store)
	archiver := newLocalArchiver(t)
	must.OKf(t, NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")
	listed, err := archiver.ListRuns(ctx, ArchiveQuery{Status: orkstackv1.Status_STATUS_CANCELED})
	must.OKf(t, err, "ListRuns")
	if len(listed) != 1 || listed[0].GetId() != runID {
		t.Fatalf("listed %v, want the one run", listed)
	}
}

// TestArchiveFromHistory_StatesWhatItCouldNotRecover: a record of the run's
// tasks that is gone, or that does not decode, can never come back, so the
// archive is written without it and the run says so. The run's outcome comes
// from its history, and its events are whole.
func TestArchiveFromHistory_StatesWhatItCouldNotRecover(t *testing.T) {
	const runID = "ork-record-lost"
	garbage := []byte{0xff, 0xff, 0xff}
	for _, tc := range []struct {
		name   string
		build  func(t *testing.T) ([]*historypb.HistoryEvent, *countingSnapshotStore)
		damage func(store *countingSnapshotStore)
		// status and code are the run's; says is what its error must say.
		status orkstackv1.Status
		code   string
		says   string
		tasks  int
		events string
	}{
		{
			name: "the newest record is gone, the one before it is not",
			build: func(t *testing.T) ([]*historypb.HistoryEvent, *countingSnapshotStore) {
				return helloRunEndingWith(t, runID, terminatedClose())
			},
			damage: func(store *countingSnapshotStore) { delete(store.objects, snapshotURIFor(runID, 3)) },
			status: orkstackv1.Status_STATUS_CANCELED, code: "RUN_TERMINATED", says: "as of an earlier event", tasks: 1,
			events: "[1:RUN_CREATED 2:RUN_STARTED 3:TASK_SUCCEEDED 4:RUN_CANCELED]",
		},
		{
			name: "both are gone",
			build: func(t *testing.T) ([]*historypb.HistoryEvent, *countingSnapshotStore) {
				return helloRunEndingWith(t, runID, terminatedClose())
			},
			damage: func(store *countingSnapshotStore) {
				delete(store.objects, snapshotURIFor(runID, 3))
				delete(store.objects, snapshotURIFor(runID, 2))
			},
			status: orkstackv1.Status_STATUS_CANCELED, code: "RUN_TERMINATED", says: "not shown",
			events: "[1:RUN_CREATED 2:RUN_STARTED 3:TASK_SUCCEEDED 4:RUN_CANCELED]",
		},
		{
			name: "neither decodes",
			build: func(t *testing.T) ([]*historypb.HistoryEvent, *countingSnapshotStore) {
				return helloRunEndingWith(t, runID, failedClose(""))
			},
			damage: func(store *countingSnapshotStore) {
				store.objects[snapshotURIFor(runID, 3)] = garbage
				store.objects[snapshotURIFor(runID, 2)] = garbage
			},
			status: orkstackv1.Status_STATUS_FAILED, code: "RUN_FAILED", says: "not shown",
			events: "[1:RUN_CREATED 2:RUN_STARTED 3:TASK_SUCCEEDED 4:RUN_FAILED]",
		},
		{
			name: "a run that succeeded, whose records are gone, still succeeded and says what is missing",
			build: func(t *testing.T) ([]*historypb.HistoryEvent, *countingSnapshotStore) {
				events, store := helloRun(t, runID)
				return append(events, closedEvent(int64(len(events)+1),
					enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, archiveClosedAt)), store
			},
			damage: func(store *countingSnapshotStore) {
				delete(store.objects, snapshotURIFor(runID, 4))
				delete(store.objects, snapshotURIFor(runID, 3))
			},
			status: orkstackv1.Status_STATUS_SUCCEEDED, code: RunRecordIncompleteCode, says: "not shown",
			events: "[1:RUN_CREATED 2:RUN_STARTED 3:TASK_SUCCEEDED 4:RUN_SUCCEEDED]",
		},
		{
			name: "no record was ever written",
			build: func(t *testing.T) ([]*historypb.HistoryEvent, *countingSnapshotStore) {
				events, store := helloRunEndingWith(t, runID, terminatedClose())
				return withoutPublishes(events, -1), store
			},
			damage: func(*countingSnapshotStore) {},
			status: orkstackv1.Status_STATUS_CANCELED, code: "RUN_TERMINATED", says: "was ever written",
			events: "[1:RUN_CANCELED]",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			events, store := tc.build(t)
			tc.damage(store)
			reader, _ := readerOver(events, runID)
			reader = reader.WithSnapshotStore(store)
			archiver := newLocalArchiver(t)
			must.OKf(t, NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")
			run, err := archiver.LoadRun(ctx, runID)
			must.OKf(t, err, "LoadRun")
			said := run.GetError().GetMessage() + " " + run.GetError().GetDetails()
			if run.GetStatus() != tc.status || run.GetError().GetCode() != tc.code || !strings.Contains(said, tc.says) ||
				len(run.GetTaskRuns()) != tc.tasks {
				t.Fatalf("run = %s %q saying %q with %d tasks, want %s %q saying %q with %d tasks",
					run.GetStatus(), run.GetError().GetCode(), said, len(run.GetTaskRuns()),
					tc.status, tc.code, tc.says, tc.tasks)
			}
			// What the run is called and when it finished come from its history.
			if run.GetOrkflowName() != "hello_ork" || run.GetFinishedAt() == nil || run.GetCreatedAt() == nil {
				t.Fatalf("run is called %q, created %v, finished %v", run.GetOrkflowName(), run.GetCreatedAt(), run.GetFinishedAt())
			}
			archived, err := archiver.LoadRunEvents(ctx, runID)
			must.OKf(t, err, "LoadRunEvents")
			if got := eventTypesOf(archived); got != tc.events {
				t.Fatalf("archived events = %s, want %s", got, tc.events)
			}
		})
	}
}

// TestArchiveFromHistory_KeepsWhatTheRunsErrorAlreadySaid: a run whose error has
// details of its own, such as the failing task, keeps them beside the loss.
func TestArchiveFromHistory_KeepsWhatTheRunsErrorAlreadySaid(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-record-stale"
	events, store := helloRunEndingWith(t, runID, terminatedClose())
	uri := snapshotURIFor(runID, 2)
	run := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(store.objects[uri], run))
	run.Error = &orkstackv1.Error{Code: "RUN_FAILED", Message: "exit 1", Details: `task "work"`}
	store.objects[uri] = mustMarshalRun(t, run)
	delete(store.objects, snapshotURIFor(runID, 3))
	reader, _ := readerOver(events, runID)
	reader = reader.WithSnapshotStore(store)
	archiver := newLocalArchiver(t)
	must.OKf(t, NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")
	got, err := archiver.LoadRun(ctx, runID)
	must.OKf(t, err, "LoadRun")
	if details := got.GetError().GetDetails(); !strings.Contains(details, `task "work"`) || !strings.Contains(details, "as of an earlier event") {
		t.Fatalf("details = %q, want both what it said and what was lost", details)
	}
}

// TestArchiveFromHistory_AnOverlayThatIsGoneIsLost: the newest record of a
// large run is an overlay. One that is gone can never be assembled, so it is
// lost as any other record is, and the one before it is used.
func TestArchiveFromHistory_AnOverlayThatIsGoneIsLost(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-overlay-lost"
	events, store := helloRunEndingWith(t, runID, terminatedClose())
	events = withOverlayURI(t, events, 3, runID)
	reader, _ := readerOver(events, runID)
	reader = reader.WithSnapshotStore(store)
	archiver := newLocalArchiver(t)
	must.OKf(t, NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")
	run, err := archiver.LoadRun(ctx, runID)
	must.OKf(t, err, "LoadRun")
	if len(run.GetTaskRuns()) != 1 || !strings.Contains(run.GetError().GetDetails(), "as of an earlier event") {
		t.Fatalf("run = %v, want its tasks as of an earlier event", run)
	}
}

// withOverlayURI points the publish of one event at an overlay object.
func withOverlayURI(t *testing.T, events []*historypb.HistoryEvent, sequence int64, runID string) []*historypb.HistoryEvent {
	t.Helper()
	dc := converter.GetDefaultDataConverter()
	out := make([]*historypb.HistoryEvent, 0, len(events))
	for _, e := range events {
		attrs := e.GetActivityTaskScheduledEventAttributes()
		if attrs == nil {
			out = append(out, e)
			continue
		}
		var event *orkstackv1.Event
		must.OK(t, dc.FromPayload(attrs.GetInput().GetPayloads()[0], &event))
		if event.GetSequence() != sequence {
			out = append(out, e)
			continue
		}
		overlayKey, err := artifacts.RunSnapshotOverlayKey("default", runID, sequence)
		must.OK(t, err)
		out = append(out, publishEventWithURI(t, e.GetEventId(), event, "s3://test/"+overlayKey))
	}
	return out
}

// storeDownAt is a store that does not answer for one object and is whole
// otherwise, so the record before it could be read.
type storeDownAt struct {
	*countingSnapshotStore
	uri string
	err error
}

func (s storeDownAt) ReadSnapshot(ctx context.Context, uri string) ([]byte, error) {
	if uri == s.uri {
		return nil, s.err
	}
	return s.countingSnapshotStore.ReadSnapshot(ctx, uri)
}

func (s storeDownAt) ReadSnapshotVersion(ctx context.Context, uri string) ([]byte, string, error) {
	if uri == s.uri {
		return nil, "", s.err
	}
	return s.countingSnapshotStore.ReadSnapshotVersion(ctx, uri)
}

// TestArchiveFromHistory_AStoreThatIsDownWritesNothing: a read that may heal
// never decides that a record is lost, even when the record before it could be
// read. The archive is immutable, so writing one during an outage would keep
// the outage's holes for good; the call fails and the next pass tries again.
func TestArchiveFromHistory_AStoreThatIsDownWritesNothing(t *testing.T) {
	const runID = "ork-store-down"
	down := errors.New("object storage is down")
	overlayKey, err := artifacts.RunSnapshotOverlayKey("default", runID, 3)
	must.OK(t, err)
	for _, tc := range []struct {
		name    string
		overlay bool
		downAt  string
	}{
		{name: "a full record", downAt: snapshotURIFor(runID, 3)},
		{name: "an overlay", overlay: true, downAt: "s3://test/" + overlayKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			events, store := helloRunEndingWith(t, runID, terminatedClose())
			if tc.overlay {
				events = withOverlayURI(t, events, 3, runID)
			}
			reader, _ := readerOver(events, runID)
			reader = reader.WithSnapshotStore(storeDownAt{countingSnapshotStore: store, uri: tc.downAt, err: down})
			archiver := newLocalArchiver(t)
			if err := NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID); err == nil ||
				errors.Is(err, artifacts.ErrNotFound) {
				t.Fatalf("ArchiveFromHistory = %v, want a failure that is not NotFound", err)
			}
			if _, err := archiver.LoadRun(ctx, runID); !errors.Is(err, artifacts.ErrNotFound) {
				t.Fatalf("LoadRun = %v, want no archive", err)
			}
		})
	}
}

// TestArchiveFromHistory_ALostSegmentIsAGap: an earlier part of a long run's
// stream that is gone is recorded as a gap, as the workflow's own archive
// write records it, and a segment a store outage hid is a failure instead.
func TestArchiveFromHistory_ALostSegmentIsAGap(t *testing.T) {
	ctx := context.Background()
	terminated := func() *historypb.HistoryEvent {
		return closedEvent(9, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, chainCreatedAt.Add(time.Hour))
	}
	f := newChain(t, chainSpec{closed: []int{5, 4}, current: 2, closeWith: terminated()})
	delete(f.store.objects, f.carry.GetSegments()[0].GetObject().GetUri())
	archiver := newLocalArchiver(t)
	must.OKf(t, NewHistoryArchiver(f.reader, archiver).ArchiveFromHistory(ctx, f.runID), "ArchiveFromHistory")
	events, err := archiver.LoadRunEvents(ctx, f.runID)
	var lost *ArchivedEventsLostError
	if !errors.As(err, &lost) || len(lost.Gaps) != 1 || lost.Gaps[0].First != 1 || lost.Gaps[0].Last != 5 || lost.Gaps[0].Unpublished() {
		t.Fatalf("LoadRunEvents = %v, want events 1–5 named as lost", err)
	}
	if first := events[0].GetSequence(); first != 6 {
		t.Fatalf("the archive's stream starts at %d, want 6", first)
	}

	down := newChain(t, chainSpec{closed: []int{5}, current: 1, closeWith: terminated()})
	down.store.fail[down.carry.GetSegments()[0].GetObject().GetUri()] = errors.New("store is down")
	empty := newLocalArchiver(t)
	if err := NewHistoryArchiver(down.reader, empty).ArchiveFromHistory(ctx, down.runID); err == nil {
		t.Fatal("ArchiveFromHistory wrote an archive while a segment was only unreadable")
	}
	if _, err := empty.LoadRun(ctx, down.runID); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("LoadRun = %v, want no archive", err)
	}
}

// TestArchiveFromHistory_ACarryNamingAnotherRunsObjectIsNotRead: saved-state
// references that fail verification leave the earlier events a gap and the
// run's tasks stated as lost. Nothing is read through them.
func TestArchiveFromHistory_ACarryNamingAnotherRunsObjectIsNotRead(t *testing.T) {
	ctx := context.Background()
	f := newChain(t, chainSpec{closed: []int{5}, current: 0, closeWith: closedEvent(9,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, chainCreatedAt.Add(time.Hour))})
	carry := proto.Clone(f.carry).(*orkstackv1.RunContinuation)
	const other = "ork-1700000000-8"
	carry.Checkpoint.Uri = strings.Replace(carry.GetCheckpoint().GetUri(), "/"+chainRunID+"/", "/"+other+"/", 1)
	f.client.generations[f.runID][f.current].events[0] = f.started(carry)

	archiver := newLocalArchiver(t)
	must.OKf(t, NewHistoryArchiver(f.reader, archiver).ArchiveFromHistory(ctx, f.runID), "ArchiveFromHistory")
	for _, uri := range f.store.reads {
		if strings.Contains(uri, other) {
			t.Fatalf("the store was read at another run's object: %s", uri)
		}
	}
	run, err := archiver.LoadRun(ctx, f.runID)
	must.OKf(t, err, "LoadRun")
	if run.GetStatus() != orkstackv1.Status_STATUS_CANCELED || !strings.Contains(run.GetError().GetDetails(), "not shown") {
		t.Fatalf("run = %v, want CANCELED with its tasks stated as lost", run)
	}
	if _, err := archiver.LoadRunEvents(ctx, f.runID); !errors.Is(err, ErrArchivedEventsLost) {
		t.Fatalf("LoadRunEvents = %v, want the earlier events named as lost", err)
	}
}

// TestArchiveFromHistory_RefusesARunThatHasNotFinished: an archive says a run
// ended. Whatever a listing claimed, a run whose history holds no close is not
// archived, and a run the cluster no longer holds reads as NotFound, which is
// how the sweep tells it from a failure.
func TestArchiveFromHistory_RefusesARunThatHasNotFinished(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-still-running"
	events, store := helloRun(t, runID)
	reader, _ := readerOver(withoutPublishes(events, 1), runID)
	reader = reader.WithSnapshotStore(store)
	archiver := newLocalArchiver(t)
	err := NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID)
	if err == nil || errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("ArchiveFromHistory = %v, want a failure that is not NotFound", err)
	}
	if _, err := archiver.LoadRun(ctx, runID); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("LoadRun = %v, want no archive", err)
	}
	if err := NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, "ork-gone"); !errors.Is(err, artifacts.ErrNotFound) {
		t.Fatalf("ArchiveFromHistory of a run the cluster does not hold = %v, want NotFound", err)
	}
}

// TestReader_ARunningRowOfAnEndedRunSaysItStopped: a run whose ending object
// storage refused, closed failed while a task ran, shows that task as it last
// recorded it, saying it stopped when the run ended, and so does its
// archive, the same shared ending (SynthesizedTerminalEvent).
func TestReader_ARunningRowOfAnEndedRunSaysItStopped(t *testing.T) {
	ctx := context.Background()
	runID := "ork-stopped-row"
	events, store := helloRunEndingWith(t, runID, failedClose(""))
	reader, _ := readerOver(events, runID)
	reader = reader.WithSnapshotStore(store)
	live, err := reader.GetRun(ctx, runID)
	must.OKf(t, err, "GetRun")
	archiver := newLocalArchiver(t)
	must.OKf(t, NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID), "ArchiveFromHistory")
	archived, err := archiver.LoadRun(ctx, runID)
	must.OKf(t, err, "LoadRun")
	for name, run := range map[string]*orkstackv1.Run{"live": live, "archived": archived} {
		rows := run.GetTaskRuns()
		if run.GetStatus() != orkstackv1.Status_STATUS_FAILED || len(rows) != 1 ||
			rows[0].GetStatus() != orkstackv1.Status_STATUS_RUNNING || rows[0].GetPendingReason() != StoppedAtRunEnd {
			t.Errorf("%s: run %s with rows %v; want FAILED with its RUNNING row saying %q", name, run.GetStatus(), rows, StoppedAtRunEnd)
		}
	}
}

// planReadDown is a cluster whose history reads after the first fail as an
// outage would: the reader's walk succeeds, and the read of the run's plan
// its ending needs does not.
type planReadDown struct {
	*fakeReadClient
	reads int
	// err is what the plan read fails with: an outage when unset.
	err error
}

func (p *planReadDown) GetWorkflowHistory(ctx context.Context, workflowID, execution string, isLongPoll bool,
	filter enumspb.HistoryEventFilterType) client.HistoryEventIterator {
	p.reads++
	if p.reads > 1 {
		if p.err != nil {
			return &fakeHistory{err: p.err}
		}
		return &fakeHistory{err: serviceerror.NewUnavailable("frontend unavailable")}
	}
	return p.fakeReadClient.GetWorkflowHistory(ctx, workflowID, execution, isLongPoll, filter)
}

// TestReader_AnEndingWhosePlanReadMayHealIsNotGuessed: a run that ended with
// no terminal event, whose plan cannot be read because the cluster did not
// answer, is not read, live or for its archive: an ending built without its
// plan could be the wrong one, and an archive would keep it.
func TestReader_AnEndingWhosePlanReadMayHealIsNotGuessed(t *testing.T) {
	ctx := context.Background()
	runID := "ork-plan-down"
	events, store := helloRunEndingWith(t, runID, failedClose(""))
	_, fake := readerOver(events, runID)
	down := &planReadDown{fakeReadClient: fake}
	reader := newRunReader(down, converter.GetDefaultDataConverter()).WithSnapshotStore(store)
	if _, err := reader.GetRun(ctx, runID); err == nil || !strings.Contains(err.Error(), "frontend unavailable") {
		t.Fatalf("GetRun = %v, want the outage", err)
	}
	down.reads = 0
	archiver := newLocalArchiver(t)
	if err := NewHistoryArchiver(reader, archiver).ArchiveFromHistory(ctx, runID); err == nil {
		t.Fatal("the run was archived from a guessed ending")
	}
	if _, err := archiver.LoadRun(ctx, runID); err == nil {
		t.Fatal("an archive was written")
	}
}

// TestReader_AnEndingWhosePlanIsGoneIsArchivedSayingSo: a run that ended
// with no terminal event, whose plan can never be read again (its history is
// gone from the cluster), is not left unarchived: it is read, and archived,
// with the close's own reason, naming no task, and its record says the plan
// was lost. A plan read that may heal is recorded the same way at the
// archive's last chance, and only there.
func TestReader_AnEndingWhosePlanIsGoneIsArchivedSayingSo(t *testing.T) {
	for name, tc := range map[string]struct {
		err        error
		lastResort bool
		says       string
	}{
		"gone from the cluster":                     {err: serviceerror.NewNotFound("workflow execution not found"), says: planLostSentence},
		"gone from the cluster, at the last chance": {err: serviceerror.NewNotFound("workflow execution not found"), lastResort: true, says: planLostSentence},
		"an outage at the last chance":              {lastResort: true, says: planUnreadSentence},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			runID := "ork-plan-gone"
			events, store := helloRunEndingWith(t, runID, failedClose(""))
			_, fake := readerOver(events, runID)
			down := &planReadDown{fakeReadClient: fake, err: tc.err}
			reader := newRunReader(down, converter.GetDefaultDataConverter()).WithSnapshotStore(store)
			archiver := newLocalArchiver(t)
			archive := NewHistoryArchiver(reader, archiver)
			var err error
			if tc.lastResort {
				_, err = archive.ArchiveLastResort(ctx, runID)
			} else {
				err = archive.ArchiveFromHistory(ctx, runID)
			}
			must.OKf(t, err, "archive")
			run, err := archiver.LoadRun(ctx, runID)
			must.OKf(t, err, "LoadRun")
			if run.GetStatus() != orkstackv1.Status_STATUS_FAILED || run.GetError().GetTaskCode() != "" ||
				!strings.Contains(run.GetError().GetDetails(), tc.says) {
				t.Fatalf("archived %s %v; want FAILED naming no task and saying %q", run.GetStatus(), run.GetError(), tc.says)
			}
			body, err := archiver.LoadRunBody(ctx, runID)
			must.OKf(t, err, "LoadRunBody")
			if losses, err := UnmarshalRunArchiveLosses(body); err != nil || !slices.Contains(losses, tc.says) {
				t.Fatalf("the archive states %q, %v; want %q among them", losses, err, tc.says)
			}
		})
	}
}

// endingQueue is a webhook notifier for runs' endings that the archive sweep
// queues: it answers with refused webhooks or a lookup error, and counts.
// flakyArchive is a run archive whose writes fail while fail is set: a store
// that is down, which a real one cannot be made to be on demand.
type flakyArchive struct {
	artifacts.RunArchive
	fail atomic.Bool
}

func (a *flakyArchive) PutRun(ctx context.Context, rec artifacts.RunRecord) error {
	if a.fail.Load() {
		return errors.New("object store unavailable")
	}
	return a.RunArchive.PutRun(ctx, rec)
}

type endingQueue struct {
	mu     sync.Mutex
	asked  []*orkstackv1.Event
	refuse []string
	// permanent makes every refusal one a later pass cannot change.
	permanent bool
	err       error
	recorded  []string
	unread    int
}

type endingRefused struct {
	q     *endingQueue
	hooks []string
}

func (r endingRefused) Webhooks() []string { return r.hooks }

func (r endingRefused) Permanent() bool { return r.q.permanent }

func (r endingRefused) Record(context.Context) {
	r.q.mu.Lock()
	defer r.q.mu.Unlock()
	// The real record is create-only per delivery: a repeat writes and counts
	// nothing.
	for _, hook := range r.hooks {
		if !slices.Contains(r.q.recorded, hook) {
			r.q.recorded = append(r.q.recorded, hook)
		}
	}
}

func (q *endingQueue) QueueEnding(_ context.Context, event *orkstackv1.Event, _ *orkstackv1.Run) (EndingNotQueued, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.asked = append(q.asked, proto.Clone(event).(*orkstackv1.Event))
	if q.err != nil {
		return nil, q.err
	}
	if len(q.refuse) > 0 {
		return endingRefused{q: q, hooks: q.refuse}, nil
	}
	return nil, nil
}

func (q *endingQueue) CountEndingUnread(context.Context, string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.unread++
}

// TestArchiveFromHistory_QueuesTheEndingARunDidNotPublish: a run that closed
// failed with no ending of its own has its ending queued to its webhooks
// before it is archived, the same ending at every sweep (so its deliveries'
// ids are the same, and each is sent once). A sweep that cannot queue them
// archives nothing and is repeated; the last chance archives the run,
// recording each one it could not queue and stating it in the archive body.
// A run that published its own ending is queued nothing here.
func TestArchiveFromHistory_QueuesTheEndingARunDidNotPublish(t *testing.T) {
	ctx := context.Background()
	t.Run("queued, the same at every sweep", func(t *testing.T) {
		runID := "ork-ending-queued"
		events, store := helloRunEndingWith(t, runID, failedClose(""))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(store)
		q := &endingQueue{}
		for range 2 { // two replicas' sweeps
			must.OKf(t, NewHistoryArchiver(reader, newLocalArchiver(t)).WithEndingNotifier(q).ArchiveFromHistory(ctx, runID), "archive")
		}
		if len(q.asked) != 2 || !proto.Equal(q.asked[0], q.asked[1]) || q.asked[0].GetType() != orkstackv1.EventType_EVENT_TYPE_RUN_FAILED {
			t.Fatalf("asked %v, want the same RUN_FAILED twice", q.asked)
		}
	})
	t.Run("refused: not archived until the last chance", func(t *testing.T) {
		runID := "ork-ending-refused"
		events, store := helloRunEndingWith(t, runID, failedClose(""))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(store)
		archiver := newLocalArchiver(t)
		q := &endingQueue{refuse: []string{"wh-a"}}
		archive := NewHistoryArchiver(reader, archiver).WithEndingNotifier(q)
		if err := archive.ArchiveFromHistory(ctx, runID); err == nil {
			t.Fatal("archived a run whose ending could not be queued")
		}
		if _, err := archiver.LoadRun(ctx, runID); err == nil || len(q.recorded) != 0 {
			t.Fatalf("an archive was written (%v) or a delivery recorded (%v)", err, q.recorded)
		}
		_, err := archive.ArchiveLastResort(ctx, runID)
		must.OKf(t, err, "last resort")
		body, err := archiver.LoadRunBody(ctx, runID)
		must.OKf(t, err, "LoadRunBody")
		losses, err := UnmarshalRunArchiveLosses(body)
		if err != nil || len(losses) != 1 || !strings.Contains(losses[0], "wh-a") || !slices.Equal(q.recorded, []string{"wh-a"}) {
			t.Fatalf("losses %q (%v), recorded %v; want wh-a stated and recorded", losses, err, q.recorded)
		}
	})
	t.Run("refused for good: archived at once, stating it", func(t *testing.T) {
		runID := "ork-ending-permanent"
		events, store := helloRunEndingWith(t, runID, failedClose(""))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(store)
		archiver := newLocalArchiver(t)
		q := &endingQueue{refuse: []string{"wh-big"}, permanent: true}
		must.OKf(t, NewHistoryArchiver(reader, archiver).WithEndingNotifier(q).ArchiveFromHistory(ctx, runID), "archive")
		body, err := archiver.LoadRunBody(ctx, runID)
		must.OKf(t, err, "LoadRunBody")
		losses, err := UnmarshalRunArchiveLosses(body)
		if err != nil || len(losses) != 1 || !strings.Contains(losses[0], "wh-big") || !slices.Equal(q.recorded, []string{"wh-big"}) {
			t.Fatalf("losses %q (%v), recorded %v; want wh-big stated and recorded at the first pass", losses, err, q.recorded)
		}
	})
	t.Run("refused for good, the archive failing: recorded before it, once", func(t *testing.T) {
		runID := "ork-ending-permanent-retry"
		events, snapshots := helloRunEndingWith(t, runID, failedClose(""))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(snapshots)
		local, err := artifacts.NewLocalRunArchive(t.TempDir())
		must.OK(t, err)
		t.Cleanup(func() { _ = local.Close() })
		store := &flakyArchive{RunArchive: local}
		archiver := NewRunArchiver(store)
		q := &endingQueue{refuse: []string{"wh-big"}, permanent: true}
		history := NewHistoryArchiver(reader, archiver).WithEndingNotifier(q)
		// Each pass asks the queue again, and a pass whose archive cannot be
		// written leaves the run to the next one: a refusal is counted when the
		// run is archived with it, not on every pass that failed to.
		store.fail.Store(true)
		for pass := 1; pass <= 3; pass++ {
			if err := history.ArchiveFromHistory(ctx, runID); err == nil {
				t.Fatalf("pass %d archived a run whose body cannot be stored", pass)
			}
		}
		if !slices.Equal(q.recorded, []string{"wh-big"}) {
			t.Fatalf("recorded %v after three failed passes, want wh-big once", q.recorded)
		}
		store.fail.Store(false)
		must.OKf(t, history.ArchiveFromHistory(ctx, runID), "archive")
		if !slices.Equal(q.recorded, []string{"wh-big"}) {
			t.Fatalf("recorded %v, want wh-big once", q.recorded)
		}
	})
	t.Run("subscriptions unread at the last chance", func(t *testing.T) {
		runID := "ork-ending-unread"
		events, store := helloRunEndingWith(t, runID, failedClose(""))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(store)
		archiver := newLocalArchiver(t)
		q := &endingQueue{err: errors.New("registry unavailable")}
		_, err := NewHistoryArchiver(reader, archiver).WithEndingNotifier(q).ArchiveLastResort(ctx, runID)
		must.OKf(t, err, "last resort")
		body, err := archiver.LoadRunBody(ctx, runID)
		must.OKf(t, err, "LoadRunBody")
		if losses, _ := UnmarshalRunArchiveLosses(body); len(losses) != 1 || q.unread != 1 {
			t.Fatalf("losses %q, counted %d; want one stated and counted", losses, q.unread)
		}
	})
	t.Run("subscriptions unread at the last chance, the archive failing: counted once", func(t *testing.T) {
		runID := "ork-ending-unread-retry"
		events, snapshots := helloRunEndingWith(t, runID, failedClose(""))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(snapshots)
		local, err := artifacts.NewLocalRunArchive(t.TempDir())
		must.OK(t, err)
		t.Cleanup(func() { _ = local.Close() })
		store := &flakyArchive{RunArchive: local}
		q := &endingQueue{err: errors.New("registry unavailable")}
		history := NewHistoryArchiver(reader, NewRunArchiver(store)).WithEndingNotifier(q)
		store.fail.Store(true)
		for pass := 1; pass <= 3; pass++ {
			if _, err := history.ArchiveLastResort(ctx, runID); err == nil {
				t.Fatalf("pass %d archived a run into a store that is down", pass)
			}
		}
		store.fail.Store(false)
		if _, err := history.ArchiveLastResort(ctx, runID); err != nil {
			t.Fatalf("last resort: %v", err)
		}
		if q.unread != 1 {
			t.Fatalf("counted %d unread endings, want one for the one archive written", q.unread)
		}
	})
	t.Run("a run that ended itself", func(t *testing.T) {
		runID := "ork-ending-own"
		events, store := helloRun(t, runID)
		withTaskRow(t, store, runID, 4, orkstackv1.Status_STATUS_SUCCEEDED)
		events = append(events, closedEvent(int64(len(events)+1), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, archiveClosedAt))
		reader, _ := readerOver(events, runID)
		reader = reader.WithSnapshotStore(store)
		q := &endingQueue{}
		must.OKf(t, NewHistoryArchiver(reader, newLocalArchiver(t)).WithEndingNotifier(q).ArchiveFromHistory(ctx, runID), "archive")
		if len(q.asked) != 0 {
			t.Fatalf("queued %v for a run that published its own ending", q.asked)
		}
	})
}
