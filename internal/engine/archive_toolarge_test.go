package engine_test

import (
	"context"
	"errors"
	"fmt"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"slices"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// A run whose archive body would be over what the archive reads back is still
// archived: its run line (its outcome) is kept, its events are replaced by one
// gap line saying so. Refusing it instead would leave the run unarchived, swept
// forever, and gone when the cluster deletes it.
func TestRunArchiver_ABodyOverTheReadCeilingIsArchivedWithItsEventsAsOneGap(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	created := at(t, "2026-08-14T09:30:15Z")
	run := sampleRun(t, "ork-big-1", orkstackv1.Status_STATUS_SUCCEEDED, created)
	events := sampleEvents(t, "ork-big-1", created)
	whole, err := engine.MarshalRunArchive(run, events)
	must.OKf(t, err, "MarshalRunArchive")
	// A ceiling the run line fits and the whole body does not.
	runOnly, err := engine.MarshalRunArchive(run, nil)
	must.OKf(t, err, "MarshalRunArchive of the run line")
	limit := int64(len(runOnly)) + 512
	if int64(len(whole)) <= limit {
		t.Fatalf("the sample body (%d bytes) must not fit the ceiling (%d)", len(whole), limit)
	}
	archiver.WithBodyLimit(limit)

	if err := archiver.Archive(context.Background(), run, events); err != nil {
		t.Fatalf("Archive of a body over the ceiling = %v; want it archived with a gap", err)
	}
	body, err := archiver.LoadRunBody(context.Background(), "ork-big-1")
	must.OKf(t, err, "LoadRunBody")
	if int64(len(body)) > limit {
		t.Fatalf("stored body is %d bytes, over the %d it can be read back at", len(body), limit)
	}
	got, kept, err := engine.UnmarshalRunArchive(body)
	must.OKf(t, err, "UnmarshalRunArchive")
	if got.GetId() != "ork-big-1" || got.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || len(kept) != 0 {
		t.Fatalf("archived run = %v with %d events; want its outcome kept and no events", got.GetStatus(), len(kept))
	}
	gaps, err := engine.UnmarshalRunArchiveGaps(body)
	must.OKf(t, err, "UnmarshalRunArchiveGaps")
	first, last := events[0].GetSequence(), events[len(events)-1].GetSequence()
	if len(gaps) != 1 || gaps[0].First != first || gaps[0].Last != last || gaps[0].Reason != engine.EventsTooLargeReason {
		t.Fatalf("gaps = %+v; want one gap %d–%d saying %q", gaps, first, last, engine.EventsTooLargeReason)
	}
	_, err = archiver.LoadRunEvents(context.Background(), "ork-big-1")
	if !errors.Is(err, engine.ErrArchivedEventsLost) || !strings.Contains(err.Error(), "too large to keep in its archive") ||
		strings.Contains(err.Error(), "lost from object storage") {
		t.Fatalf("LoadRunEvents = %v; want ErrArchivedEventsLost saying the events were too large, not lost from storage", err)
	}
}

// A body that fits is stored whole, with its events.
func TestRunArchiver_ABodyUnderTheReadCeilingKeepsItsEvents(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	created := at(t, "2026-08-14T09:30:15Z")
	run := sampleRun(t, "ork-small-1", orkstackv1.Status_STATUS_SUCCEEDED, created)
	events := sampleEvents(t, "ork-small-1", created)
	archiver.WithBodyLimit(1 << 30)
	if err := archiver.Archive(context.Background(), run, events); err != nil {
		t.Fatal(err)
	}
	loaded, err := archiver.LoadRunEvents(context.Background(), "ork-small-1")
	if err != nil || len(loaded) != len(events) {
		t.Fatalf("LoadRunEvents = %d events, %v; want all %d", len(loaded), err, len(events))
	}
}

// The gaps a body already records keep their own lines and reasons: a lost
// segment stays a lost segment and an unpublished range stays unpublished. The
// too-large gap covers only the runs of events between them, so the lines still
// tile the run's sequence, and the losses it states are kept.
func TestRunArchiver_ABodyOverTheCeilingKeepsItsOtherGapsAndLosses(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	created := at(t, "2026-08-14T09:30:15Z")
	run := sampleRun(t, "ork-big-2", orkstackv1.Status_STATUS_SUCCEEDED, created)
	events := sampleEvents(t, "ork-big-2", created) // 1, 2, 3
	lost := engine.EventGap{First: 4, Last: 6, Reason: "segment object missing"}
	unpublished := engine.EventGap{First: 7, Last: 7, Reason: engine.UnpublishedEventsReason}
	later := &orkstackv1.Event{RunId: "ork-big-2", Sequence: 8, Type: orkstackv1.EventType_EVENT_TYPE_RUN_SUCCEEDED,
		Status: orkstackv1.Status_STATUS_SUCCEEDED, Message: "run succeeded", Timestamp: events[2].GetTimestamp()}
	events = append(events, later)
	losses := []string{"a loss it already states"}
	want := []engine.EventGap{
		{First: 1, Last: 3, Reason: engine.EventsTooLargeReason},
		lost, unpublished,
		{First: 8, Last: 8, Reason: engine.EventsTooLargeReason},
	}
	fitted, err := engine.MarshalRunArchiveStating(run, nil, losses, want...)
	must.OKf(t, err, "MarshalRunArchiveStating")
	whole, err := engine.MarshalRunArchiveStating(run, events, losses, lost, unpublished)
	must.OKf(t, err, "MarshalRunArchiveStating")
	if len(whole) <= len(fitted) {
		t.Fatalf("the whole body (%d) must be larger than the fitted one (%d)", len(whole), len(fitted))
	}
	archiver.WithBodyLimit(int64(len(fitted)))
	read := engine.ArchiveRead{Events: events, Gaps: []engine.EventGap{lost, unpublished}, Losses: losses}
	if err := archiver.ArchiveRead(context.Background(), run, read); err != nil {
		t.Fatalf("ArchiveRead = %v", err)
	}
	body, err := archiver.LoadRunBody(context.Background(), "ork-big-2")
	must.OKf(t, err, "LoadRunBody")
	gaps, err := engine.UnmarshalRunArchiveGaps(body)
	must.OKf(t, err, "UnmarshalRunArchiveGaps")
	if len(gaps) != len(want) {
		t.Fatalf("gaps = %+v; want %+v", gaps, want)
	}
	for i := range want {
		if gaps[i] != want[i] {
			t.Fatalf("gap %d = %+v; want %+v (all: %+v)", i, gaps[i], want[i], gaps)
		}
	}
	if !strings.Contains(string(body), "a loss it already states") {
		t.Fatalf("the stored body lost the loss it already stated:\n%s", body)
	}
}

// Events that are not consecutive are not one gap: the numbers between them
// belong to another ending (a resumed run's body starts again at its resume),
// so a too-large gap never claims them.
func TestRunArchiver_ATooLargeGapNeverSpansNumbersTheBodyDoesNotHold(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	created := at(t, "2026-08-14T09:30:15Z")
	run := sampleRun(t, "ork-big-3", orkstackv1.Status_STATUS_SUCCEEDED, created)
	events := sampleEvents(t, "ork-big-3", created)
	events[2].Sequence = 9 // 1, 2, 9: 3..8 are not in this body
	want := []engine.EventGap{
		{First: 1, Last: 2, Reason: engine.EventsTooLargeReason},
		{First: 9, Last: 9, Reason: engine.EventsTooLargeReason},
	}
	fitted, err := engine.MarshalRunArchiveStating(run, nil, nil, want...)
	must.OKf(t, err, "MarshalRunArchiveStating")
	archiver.WithBodyLimit(int64(len(fitted)))
	if err := archiver.Archive(context.Background(), run, events); err != nil {
		t.Fatalf("Archive = %v", err)
	}
	body, err := archiver.LoadRunBody(context.Background(), "ork-big-3")
	must.OKf(t, err, "LoadRunBody")
	gaps, err := engine.UnmarshalRunArchiveGaps(body)
	must.OKf(t, err, "UnmarshalRunArchiveGaps")
	if len(gaps) != len(want) || gaps[0] != want[0] || gaps[1] != want[1] {
		t.Fatalf("gaps = %+v; want %+v", gaps, want)
	}
}

// bulkyRun is a run whose task rows make its own line large.
func bulkyRun(t *testing.T, id string, status orkstackv1.Status) (*orkstackv1.Run, []*orkstackv1.Event) {
	t.Helper()
	created := at(t, "2026-08-14T09:30:15Z")
	run := sampleRun(t, id, status, created)
	run.Error = &orkstackv1.Error{Code: "RUN_FAILED", Message: "deploy failed", Details: `task "deploy"`}
	for i := 0; i < 20; i++ {
		row := proto.Clone(run.GetTaskRuns()[0]).(*orkstackv1.TaskRun)
		row.TaskId = fmt.Sprintf("task-%d", i)
		run.TaskRuns = append(run.TaskRuns, row)
	}
	return run, sampleEvents(t, id, created)
}

// withoutRows is run as the archive keeps a run whose line was too large:
// its task rows dropped and, past that, its input and output.
func withoutRows(run *orkstackv1.Run, andPayloads bool) *orkstackv1.Run {
	r := proto.Clone(run).(*orkstackv1.Run)
	r.TaskRuns = nil
	if andPayloads {
		r.Input, r.Output = nil, nil
	}
	return r
}

// A run whose own line is over the ceiling is still archived: its outcome,
// input and output are kept, its task rows are not, and a loss line says so.
// A run left unarchived is lost when the cluster deletes it, whatever route
// ended it, so there is no run line too large to keep. The events the
// reduced run still has room for are kept, not dropped with the rows.
func TestRunArchiver_ARunLineOverTheCeilingIsArchivedWithoutItsTaskRows(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	run, events := bulkyRun(t, "ork-big-4", orkstackv1.Status_STATUS_FAILED)
	losses := []string{engine.RunRowsTooLargeSentence}
	fits, err := engine.MarshalRunArchiveStating(withoutRows(run, false), events, losses)
	must.OKf(t, err, "MarshalRunArchiveStating")
	whole, err := engine.MarshalRunArchive(run, events)
	must.OKf(t, err, "MarshalRunArchive")
	if len(whole) <= len(fits) {
		t.Fatalf("the whole body (%d bytes) must be larger than the reduced one (%d)", len(whole), len(fits))
	}
	archiver.WithBodyLimit(int64(len(fits)))

	if err := archiver.Archive(context.Background(), run, events); err != nil {
		t.Fatalf("Archive of a run line over the ceiling = %v; want it archived reduced", err)
	}
	body, err := archiver.LoadRunBody(context.Background(), "ork-big-4")
	must.OKf(t, err, "LoadRunBody")
	got, kept, err := engine.UnmarshalRunArchive(body)
	must.OKf(t, err, "UnmarshalRunArchive")
	if got.GetStatus() != orkstackv1.Status_STATUS_FAILED || got.GetError().GetCode() != "RUN_FAILED" || len(got.GetTaskRuns()) != 0 {
		t.Fatalf("archived run = %v; want its outcome kept and its task rows dropped", got)
	}
	if !proto.Equal(got.GetInput(), run.GetInput()) || !proto.Equal(got.GetOutput(), run.GetOutput()) {
		t.Fatalf("archived input/output = %v / %v; want them kept (a rerun reads the input)", got.GetInput(), got.GetOutput())
	}
	if len(kept) != len(events) {
		t.Fatalf("kept %d events, want all %d: they fit beside the reduced run", len(kept), len(events))
	}
	gotLosses, err := engine.UnmarshalRunArchiveLosses(body)
	must.OKf(t, err, "UnmarshalRunArchiveLosses")
	if !slices.Contains(gotLosses, engine.RunRowsTooLargeSentence) {
		t.Fatalf("losses = %q; want the one saying the rows were too large", gotLosses)
	}
}

// When the events do not fit beside the reduced run either, they become gap
// lines; and when even the input and output do not fit, they go last.
func TestRunArchiver_ARunLineOverTheCeilingDropsEventsThenPayloadsOnlyAsFarAsItMust(t *testing.T) {
	run, events := bulkyRun(t, "ork-big-5", orkstackv1.Status_STATUS_SUCCEEDED)
	big, err := structpb.NewStruct(map[string]any{"blob": strings.Repeat("x", 2000)})
	must.OKf(t, err, "payload")
	run.Input, run.Output = &orkstackv1.Payload{Data: big}, &orkstackv1.Payload{Data: big}
	gap := engine.EventGap{First: events[0].GetSequence(), Last: events[len(events)-1].GetSequence(), Reason: engine.EventsTooLargeReason}
	rows := []string{engine.RunRowsTooLargeSentence}
	for name, tc := range map[string]struct {
		reduced *orkstackv1.Run
		losses  []string
		wantIO  bool
	}{
		"events become gaps": {withoutRows(run, false), rows, true},
		"payloads go last":   {withoutRows(run, true), append(rows, engine.RunPayloadsTooLargeSentence), false},
	} {
		t.Run(name, func(t *testing.T) {
			archiver, _, _ := newArchiveFixture(t)
			fits, err := engine.MarshalRunArchiveStating(tc.reduced, nil, tc.losses, gap)
			must.OKf(t, err, "MarshalRunArchiveStating")
			archiver.WithBodyLimit(int64(len(fits)))
			if err := archiver.Archive(context.Background(), run, events); err != nil {
				t.Fatalf("Archive = %v; want the run archived reduced", err)
			}
			body, err := archiver.LoadRunBody(context.Background(), "ork-big-5")
			must.OKf(t, err, "LoadRunBody")
			got, kept, err := engine.UnmarshalRunArchive(body)
			must.OKf(t, err, "UnmarshalRunArchive")
			if got.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || len(got.GetTaskRuns()) != 0 || len(kept) != 0 {
				t.Fatalf("archived run = %v with %d events", got, len(kept))
			}
			if (got.GetInput() != nil) != tc.wantIO {
				t.Fatalf("input kept = %v, want %v", got.GetInput() != nil, tc.wantIO)
			}
			gaps, err := engine.UnmarshalRunArchiveGaps(body)
			must.OKf(t, err, "UnmarshalRunArchiveGaps")
			if len(gaps) != 1 || gaps[0] != gap {
				t.Fatalf("gaps = %+v, want %+v", gaps, gap)
			}
		})
	}
}

// A run that cannot be reduced under the ceiling is refused loudly, never
// stored over it.
func TestRunArchiver_ARunThatCannotBeReducedUnderTheCeilingIsRefused(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	run, events := bulkyRun(t, "ork-big-6", orkstackv1.Status_STATUS_SUCCEEDED)
	archiver.WithBodyLimit(64)
	if err := archiver.Archive(context.Background(), run, events); err == nil {
		t.Fatal("Archive stored a body over its ceiling")
	}
}

// A run read back from a reduced archive says so: its archive_losses are the
// archive's loss lines, so a run with no task rows is never read as one that
// had none. A run archived whole says nothing.
func TestRunArchiver_AReducedRunReadsBackWithItsLosses(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	run, events := bulkyRun(t, "ork-big-7", orkstackv1.Status_STATUS_SUCCEEDED)
	whole, err := engine.MarshalRunArchive(run, events)
	must.OKf(t, err, "MarshalRunArchive")
	fits, err := engine.MarshalRunArchiveStating(withoutRows(run, false), events, []string{engine.RunRowsTooLargeSentence})
	must.OKf(t, err, "MarshalRunArchiveStating")
	if len(whole) <= len(fits) {
		t.Fatalf("the whole body (%d) must be larger than the reduced one (%d)", len(whole), len(fits))
	}
	archiver.WithBodyLimit(int64(len(fits)))
	must.OKf(t, archiver.Archive(context.Background(), run, events), "Archive")

	loaded, err := archiver.LoadRun(context.Background(), "ork-big-7")
	must.OKf(t, err, "LoadRun")
	if got := loaded.GetArchiveLosses(); !slices.Equal(got, []string{engine.RunRowsTooLargeSentence}) {
		t.Fatalf("archive_losses = %q, want the rows sentence", got)
	}
	if reclaim, err := archiver.ReclaimBody(context.Background(), "ork-big-7"); err != nil || !reclaim.RowsDropped {
		t.Fatalf("ReclaimBody = %+v, %v; want it to say the task rows are not in the archive, so the GC reads the run's object list", reclaim, err)
	}
	listed, err := archiver.ListRuns(context.Background(), engine.ArchiveQuery{Namespace: run.GetNamespace(), Limit: 10})
	must.OKf(t, err, "ListRuns")
	if len(listed) != 1 || !slices.Equal(listed[0].GetArchiveLosses(), []string{engine.RunRowsTooLargeSentence}) {
		t.Fatalf("listed = %v, want the one reduced run with its losses", listed)
	}

	whole2, _ := bulkyRun(t, "ork-big-8", orkstackv1.Status_STATUS_SUCCEEDED)
	archiver.WithBodyLimit(1 << 30)
	must.OKf(t, archiver.Archive(context.Background(), whole2, nil), "Archive")
	loaded, err = archiver.LoadRun(context.Background(), "ork-big-8")
	must.OKf(t, err, "LoadRun")
	if len(loaded.GetArchiveLosses()) != 0 {
		t.Fatalf("a whole archive says it lost %q", loaded.GetArchiveLosses())
	}
	if reclaim, err := archiver.ReclaimBody(context.Background(), "ork-big-8"); err != nil || reclaim.RowsDropped {
		t.Fatalf("ReclaimBody of a whole archive = %+v, %v; want RowsDropped false", reclaim, err)
	}
}

// The losses of a body are read by each line's kind, not its bytes: a loss
// line written with another key order still counts, one that cannot be read
// is dropped rather than making the run unreadable, and no more than
// ArchiveLossesMax are returned.
func TestUnmarshalRunLine_LossesAreReadByKindAndBounded(t *testing.T) {
	var body strings.Builder
	body.WriteString(`{"kind":"run","run":{"id":"ork-r"}}` + "\n")
	body.WriteString(`{"loss":"first","kind":"loss"}` + "\n")
	body.WriteString(`{"kind":"loss","loss":""}` + "\n")
	for i := 0; i < engine.ArchiveLossesMax+5; i++ {
		body.WriteString(`{"kind":"loss","loss":"more"}` + "\n")
	}
	body.WriteString(`{"kind":"event","event":{"sequence":"1"}}` + "\n")
	run, err := engine.UnmarshalRunLine([]byte(body.String()))
	must.OKf(t, err, "UnmarshalRunLine")
	got := run.GetArchiveLosses()
	if len(got) != engine.ArchiveLossesMax || got[0] != "first" {
		t.Fatalf("losses = %d %q, want %d beginning with the reordered line", len(got), got, engine.ArchiveLossesMax)
	}
}

// A run archived with as many earlier losses as a read returns is still read
// as reduced: the sentences that say what the reduction dropped come before
// the earlier losses, so the cap on how many a read keeps never cuts them.
func TestRunArchiver_AReducedRunKeepsItsReductionSentencesBeyondTheLossCap(t *testing.T) {
	archiver, _, _ := newArchiveFixture(t)
	run, events := bulkyRun(t, "ork-big-9", orkstackv1.Status_STATUS_SUCCEEDED)
	earlier := make([]string, engine.ArchiveLossesMax)
	for i := range earlier {
		earlier[i] = fmt.Sprintf("earlier loss %d", i)
	}
	fits, err := engine.MarshalRunArchiveStating(withoutRows(run, false), events, append([]string{engine.RunRowsTooLargeSentence}, earlier...))
	must.OKf(t, err, "MarshalRunArchiveStating")
	archiver.WithBodyLimit(int64(len(fits)))
	must.OKf(t, archiver.ArchiveRead(context.Background(), run, engine.ArchiveRead{Events: events, Losses: earlier}), "ArchiveRead")

	loaded, err := archiver.LoadRun(context.Background(), "ork-big-9")
	must.OKf(t, err, "LoadRun")
	if !engine.ArchiveDroppedRows(loaded) {
		t.Fatalf("archive_losses = %q: the run is not read as one whose rows were dropped", loaded.GetArchiveLosses())
	}
}
