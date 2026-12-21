package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// locatingSnapshots is countingSnapshotStore naming a snapshot by its
// sequence, as WriteResumeEnding needs (snapshotLocator).
type locatingSnapshots struct{ *countingSnapshotStore }

func (s locatingSnapshots) SnapshotURI(_, runID string, sequence int64) (string, error) {
	return snapshotURIFor(runID, sequence), nil
}

func (s locatingSnapshots) CreateSnapshot(_ context.Context, _, runID string, sequence int64, data []byte) (string, error) {
	uri := snapshotURIFor(runID, sequence)
	if _, ok := s.objects[uri]; ok {
		return "", artifacts.ErrSnapshotExists
	}
	s.objects[uri] = data
	return uri, nil
}

// reducedEnding is an earlier ending of run ork-r whose archive could not
// hold all of it, and the reductions it is archived with.
type reducedEnding struct {
	run  *orkstackv1.Run
	want []string
}

// reducedEndings are the two ways an earlier ending's archive is reduced.
func reducedEndings(t *testing.T) map[string]reducedEnding {
	t.Helper()
	rows := make([]*orkstackv1.TaskRun, 0, 100)
	for i := range 100 {
		rows = append(rows, &orkstackv1.TaskRun{TaskId: fmt.Sprintf("task-%03d-%s", i, strings.Repeat("x", 40)), Status: orkstackv1.Status_STATUS_SUCCEEDED})
	}
	large, err := structpb.NewStruct(map[string]any{"blob": strings.Repeat("y", 8<<10)})
	must.OK(t, err)
	// Several keys, so a marshal that follows map order would differ between
	// a write and its retry.
	small, err := structpb.NewStruct(map[string]any{"n": 1, "a": "x", "b": true, "c": 2.5, "d": "y", "e": "z"})
	must.OK(t, err)
	// A failed run, the only kind resumed: it has no output.
	ended := func(input *structpb.Struct) *orkstackv1.Run {
		return &orkstackv1.Run{Id: "ork-r", OrkflowName: "wf", Status: orkstackv1.Status_STATUS_FAILED,
			Error: &orkstackv1.Error{Code: "EXIT_1"}, TaskRuns: rows, Input: &orkstackv1.Payload{Data: input}}
	}
	return map[string]reducedEnding{
		"rows":              {ended(small), []string{RunRowsTooLargeSentence}},
		"rows and payloads": {ended(large), []string{RunRowsTooLargeSentence, RunPayloadsTooLargeSentence}},
	}
}

// archiveReduced archives run as the ending a resume under 7 set aside, in
// an archive too small for the whole of it, and checks it was reduced so.
func archiveReduced(t *testing.T, tc reducedEnding) *RunArchiver {
	t.Helper()
	ctx := context.Background()
	store, err := artifacts.NewLocalRunArchive(t.TempDir())
	must.OK(t, err)
	t.Cleanup(func() { _ = store.Close() })
	archive := NewRunArchiver(store).WithBodyLimit(4 << 10)
	must.OK(t, archive.ArchiveEnding(ctx, tc.run, 0, setAside(6)))
	body, err := archive.LoadEnding(ctx, "ork-r", 0)
	must.OK(t, err)
	stored, err := UnmarshalRunLine(body)
	must.OK(t, err)
	losses := stored.GetArchiveLosses()
	if len(losses) < len(tc.want) || !slices.Equal(losses[:len(tc.want)], tc.want) || (len(tc.want) == 1 && ArchiveDroppedPayloads(stored)) {
		t.Fatalf("the earlier ending was archived with losses %q, want %q first", losses, tc.want)
	}
	return archive
}

// checkReductionsHeld holds an archived resumed run to the reductions of the
// earlier ending it carries: its task rows are that ending's, so the sentence
// that they were not kept still holds; its input is its own start's, so a
// sentence that it was not kept does not.
func checkReductionsHeld(t *testing.T, run *orkstackv1.Run, read ArchiveRead) {
	t.Helper()
	if len(read.Losses) == 0 || read.Losses[0] != RunRowsTooLargeSentence || slices.Contains(read.Losses, RunPayloadsTooLargeSentence) {
		t.Errorf("the archive's losses = %q, want the rows' first and nothing of the input", read.Losses)
	}
	if len(run.GetArchiveLosses()) != 0 {
		t.Errorf("the run to archive carries archive losses as a field: %q", run.GetArchiveLosses())
	}
	body, err := MarshalRunArchiveStating(run, read.Events, read.Losses, read.Gaps...)
	must.OK(t, err)
	back, err := UnmarshalRunLine(body)
	must.OK(t, err)
	if len(back.GetTaskRuns()) != 0 || !ArchiveDroppedRows(back) {
		t.Errorf("a resumed run with its earlier ending's %d rows reads ArchiveDroppedRows=%v; losses %q",
			len(back.GetTaskRuns()), ArchiveDroppedRows(back), read.Losses)
	}
	if back.GetInput() == nil {
		t.Fatal("the resumed run lost the input of its own start")
	}
	if ArchiveDroppedPayloads(back) {
		t.Errorf("a resumed run that holds its input reads ArchiveDroppedPayloads; losses %q", read.Losses)
	}
}

// TestResumedRun_AnAdoptedEndingCarriesOnlyTheReductionsThatStillHold (E150,
// TC-D1 (2)): a resumed run that ended before it published anything reads as
// the ending its resume set aside. Where that ending's archive was reduced,
// its rows are still missing, and the run says so; its input is its own
// start's, and it never says that was not kept, which would refuse running it
// again.
func TestResumedRun_AnAdoptedEndingCarriesOnlyTheReductionsThatStillHold(t *testing.T) {
	ctx := context.Background()
	for name, tc := range reducedEndings(t) {
		t.Run(name, func(t *testing.T) {
			archive := archiveReduced(t, tc)
			body, err := archive.LoadEnding(ctx, "ork-r", 0)
			must.OK(t, err)
			earlier, err := UnmarshalRunLine(body)
			must.OK(t, err)
			reader, _ := resumedHistory(t, 7, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED)
			run, read, err := reader.WithEndings(&fakeEndings{run: earlier, events: setAside(6)}).readForArchive(ctx, "ork-r", false)
			must.OKf(t, err, "readForArchive")
			checkReductionsHeld(t, run, read)
		})
	}
}

// TestResumedRun_AnEndingWrittenFromAReducedArchiveSaysWhatItLacks (E150,
// TC-D1 (1)): a resumed run whose plan cannot be run ends with the rows of
// the ending its resume set aside, read from that ending's archive. Where that
// archive was reduced, the run's archive says its rows were not kept, so it is
// never read as a run that had no task; its input is its own start's.
func TestResumedRun_AnEndingWrittenFromAReducedArchiveSaysWhatItLacks(t *testing.T) {
	ctx := context.Background()
	for name, tc := range reducedEndings(t) {
		t.Run(name, func(t *testing.T) {
			archive := archiveReduced(t, tc)
			reader, store := resumedHistory(t, 7, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
				setAsideEvent(7, orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, orkstackv1.Status_STATUS_FAILED))
			delete(store.objects, snapshotURIFor("ork-r", 7)) // the ending below writes it
			acts := NewSnapshotActivities(locatingSnapshots{store}).WithArchivedEndings(archive)
			// The run's own start input, as endResumeUnrunnable hands it over,
			// with several keys.
			ownInput, err := structpb.NewStruct(map[string]any{"p": 1, "q": "r", "s": true, "t": "u", "v": 2.5, "w": "x"})
			must.OK(t, err)
			own, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&orkstackv1.Run{Input: &orkstackv1.Payload{Data: ownInput}})
			must.OK(t, err)
			uri, err := acts.WriteResumeEnding(ctx, ResumeEndingInput{Namespace: "default", RunID: "ork-r", From: 6, To: 7,
				Code: ReasonResumePlanInvalid, Message: "no such plan", Input: own})
			must.OKf(t, err, "WriteResumeEnding")
			if uri != snapshotURIFor("ork-r", 7) {
				t.Fatalf("the ending was written at %q", uri)
			}
			// A retry whose first answer was lost finds its own bytes, every time.
			for range 20 {
				again, err := acts.WriteResumeEnding(ctx, ResumeEndingInput{Namespace: "default", RunID: "ork-r", From: 6, To: 7,
					Code: ReasonResumePlanInvalid, Message: "no such plan", Input: own})
				if err != nil || again != uri {
					t.Fatalf("a retried ending = %q, %v; want its own %q", again, err, uri)
				}
			}
			reader = reader.WithEndings(&fakeEndings{events: setAside(6)})
			run, read, err := reader.readForArchive(ctx, "ork-r", false)
			must.OKf(t, err, "readForArchive")
			if run.GetError().GetCode() != ReasonResumePlanInvalid {
				t.Fatalf("the run ended %v", run.GetError())
			}
			checkReductionsHeld(t, run, read)
			alive, err := reader.GetRun(ctx, "ork-r")
			must.OKf(t, err, "GetRun")
			if len(alive.GetArchiveLosses()) != 0 {
				t.Errorf("a live read carries archive losses as a field: %q", alive.GetArchiveLosses())
			}
			// Once closed, the run says what it lacks, as one that adopted
			// its earlier ending does (adoptSetAside).
			if says := alive.GetError().GetMessage() + alive.GetError().GetDetails(); !strings.Contains(says, RunRowsTooLargeSentence) {
				t.Errorf("a closed run with no rows does not say its rows were not kept: %q", says)
			}
			// Between its ending's publish and its close, the run is live.
			open, openStore := resumedHistory(t, 7, enumspb.EVENT_TYPE_UNSPECIFIED,
				setAsideEvent(7, orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, orkstackv1.Status_STATUS_FAILED))
			openStore.objects[uri] = store.objects[uri]
			ending, err := open.WithEndings(&fakeEndings{events: setAside(6)}).GetRun(ctx, "ork-r")
			must.OKf(t, err, "GetRun before the close")
			if len(ending.GetArchiveLosses()) != 0 {
				t.Errorf("a live read before the close carries archive losses as a field: %q", ending.GetArchiveLosses())
			}
			if says := ending.GetError().GetMessage() + ending.GetError().GetDetails(); strings.Contains(says, RunRowsTooLargeSentence) {
				t.Errorf("a read before the close speaks of an archive the run does not have yet: %q", says)
			}

			// The archive the run actually gets: its terminal publish's, on a
			// replica that never held the run.
			archived, err := artifacts.NewLocalRunArchive(t.TempDir())
			must.OK(t, err)
			t.Cleanup(func() { _ = archived.Close() })
			notifier, runs := &lossNotifier{}, NewRunStore()
			publish := NewArchivingEventActivities(NewEventBus(), runs, NewRunArchiver(archived)).
				WithSnapshotStore(store).WithEventSource(reader).WithRunNotifier(notifier)
			end := setAsideEvent(7, orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, orkstackv1.Status_STATUS_FAILED)
			must.OKf(t, publish.PublishEvent(ctx, end, uri, "ork-r#7"), "PublishEvent")
			if stored, _ := runs.Get("ork-r"); len(stored.GetArchiveLosses()) != 0 {
				t.Errorf("the run store holds archive losses as a field: %q", stored.GetArchiveLosses())
			}
			for _, told := range notifier.runs {
				if len(told.GetArchiveLosses()) != 0 {
					t.Errorf("a webhook is told archive losses as a field: %q", told.GetArchiveLosses())
				}
			}
			body, err := archived.GetRun(ctx, "ork-r")
			must.OKf(t, err, "the run was not archived")
			back, err := UnmarshalRunLine(body)
			must.OK(t, err)
			if !ArchiveDroppedRows(back) || ArchiveDroppedPayloads(back) || back.GetInput() == nil {
				t.Errorf("the published archive reads rows dropped %v, payloads dropped %v, input %v; losses %q",
					ArchiveDroppedRows(back), ArchiveDroppedPayloads(back), back.GetInput(), back.GetArchiveLosses())
			}
		})
	}
}

// lossNotifier records the runs a webhook would be told of.
type lossNotifier struct{ runs []*orkstackv1.Run }

func (n *lossNotifier) NotifyRunEvent(_ context.Context, _ *orkstackv1.Event, run *orkstackv1.Run) {
	n.runs = append(n.runs, run)
}

// TestReductionsFirst: reductions lead, and each sentence is said once.
func TestReductionsFirst(t *testing.T) {
	tests := []struct {
		name          string
		first, losses []string
		want          []string
	}{
		{"none", nil, []string{"a"}, []string{"a"}},
		{"leads", []string{RunRowsTooLargeSentence}, []string{"a", RunRowsTooLargeSentence}, []string{RunRowsTooLargeSentence, "a"}},
		{"each once", []string{RunRowsTooLargeSentence, RunPayloadsTooLargeSentence},
			[]string{RunPayloadsTooLargeSentence, "a", RunRowsTooLargeSentence},
			[]string{RunRowsTooLargeSentence, RunPayloadsTooLargeSentence, "a"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := reductionsFirst(tc.first, tc.losses); !slices.Equal(got, tc.want) {
				t.Errorf("reductionsFirst(%q, %q) = %q, want %q", tc.first, tc.losses, got, tc.want)
			}
		})
	}
}

// TestReductionsHeld: of what an earlier ending's archive reduced, a resumed
// run that ends with that ending's rows still lacks what it does not hold.
func TestReductionsHeld(t *testing.T) {
	rows := []*orkstackv1.TaskRun{{TaskId: "build"}}
	payload := &orkstackv1.Payload{}
	both := []string{recordLostSentence, RunRowsTooLargeSentence, RunPayloadsTooLargeSentence}
	tests := []struct {
		name   string
		losses []string
		run    *orkstackv1.Run
		want   []string
	}{
		{"nothing reduced", []string{recordLostSentence}, &orkstackv1.Run{}, nil},
		{"rows it does not hold", both[:2], &orkstackv1.Run{Input: payload}, []string{RunRowsTooLargeSentence}},
		{"rows it holds", both[:2], &orkstackv1.Run{TaskRuns: rows}, nil},
		{"payloads, holding nothing", both, &orkstackv1.Run{}, []string{RunRowsTooLargeSentence, RunPayloadsTooLargeSentence}},
		{"payloads, holding its input", both, &orkstackv1.Run{Input: payload}, []string{RunRowsTooLargeSentence}},
		{"payloads, holding all", both, &orkstackv1.Run{TaskRuns: rows, Input: payload}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := reductionsHeld(tc.losses, tc.run); !slices.Equal(got, tc.want) {
				t.Errorf("reductionsHeld(%q) = %q, want %q", tc.losses, got, tc.want)
			}
		})
	}
}

// TestScanState_LoseFirstLeadsAndSaysEachOnce: sentences stated first go
// before every earlier loss, and the run's error says each loss once.
func TestScanState_LoseFirstLeadsAndSaysEachOnce(t *testing.T) {
	st := newScanState(true)
	st.lose("a")
	st.lose("b")
	st.loseFirst(true, "b", "c", "", "c")
	if want := []string{"b", "c", "a"}; !slices.Equal(st.losses, want) {
		t.Errorf("losses = %q, want %q", st.losses, want)
	}
	if st.recordLoss != "a; b; c" {
		t.Errorf("recordLoss = %q", st.recordLoss)
	}
}

// lossSource is a RunEventSource whose archive read states the losses own.
type lossSource struct {
	events []*orkstackv1.Event
	losses []string
}

func (s *lossSource) Events(context.Context, string, int64) ([]*orkstackv1.Event, error) {
	return s.events, nil
}

func (s *lossSource) EventsForArchive(context.Context, string) (ArchiveRead, error) {
	return ArchiveRead{Events: s.events, Losses: s.losses}, nil
}

// publishLosses archives a resumed run's ending snapshot, carrying carried,
// through PublishEvent, and returns the archive body's loss lines.
func publishLosses(t *testing.T, run *orkstackv1.Run, carried, own []string) []string {
	t.Helper()
	ctx := context.Background()
	store, err := artifacts.NewLocalRunArchive(t.TempDir())
	must.OKf(t, err, "NewLocalRunArchive")
	t.Cleanup(func() { _ = store.Close() })
	snapshot := proto.Clone(run).(*orkstackv1.Run)
	snapshot.Id, snapshot.OrkflowName, snapshot.Status = "ork-r", "wf", orkstackv1.Status_STATUS_FAILED
	snapshot.ArchiveLosses = append([]string(nil), carried...)
	data, err := proto.Marshal(snapshot)
	must.OKf(t, err, "marshal snapshot")
	snapshots := &countingSnapshotStore{objects: map[string][]byte{}}
	uri := snapshotURIFor("ork-r", 7)
	snapshots.objects[uri] = data
	terminal := &orkstackv1.Event{RunId: "ork-r", Sequence: 7,
		Type: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED, Status: orkstackv1.Status_STATUS_FAILED}
	acts := NewArchivingEventActivities(NewEventBus(), NewRunStore(), NewRunArchiver(store)).
		WithSnapshotStore(snapshots).WithEventSource(&lossSource{events: []*orkstackv1.Event{terminal}, losses: own})
	must.OKf(t, acts.PublishEvent(ctx, terminal, uri, "ork-r#7"), "PublishEvent")
	body, err := store.GetRun(ctx, "ork-r")
	must.OKf(t, err, "GetRun")
	losses, err := UnmarshalRunArchiveLosses(body)
	must.OKf(t, err, "UnmarshalRunArchiveLosses")
	return losses
}

// closeLosses runs the reader's close with carried losses off the ending
// snapshot and own losses of the scan.
func closeLosses(t *testing.T, run *orkstackv1.Run, carried, own []string) []string {
	t.Helper()
	st := newScanState(true)
	st.projection.run = proto.Clone(run).(*orkstackv1.Run)
	st.projection.carriedLosses = append([]string(nil), carried...)
	st.losses = append([]string(nil), own...)
	st.carrySnapshotLosses()
	return st.losses
}

// adoptLosses runs the reader's adoption of an earlier ending whose archive
// carried carried, with own losses of the scan.
func adoptLosses(t *testing.T, run *orkstackv1.Run, carried, own []string) []string {
	t.Helper()
	earlier := proto.Clone(run).(*orkstackv1.Run)
	earlier.Id, earlier.OrkflowName, earlier.Status = "ork-r", "wf", orkstackv1.Status_STATUS_FAILED
	earlier.ArchiveLosses = append([]string(nil), carried...)
	reader := (&TemporalRunReader{}).WithEndings(&fakeEndings{run: earlier})
	st := newScanState(true)
	st.scope = 7
	st.losses = append([]string(nil), own...)
	adopted, err := reader.adoptSetAside(context.Background(), "ork-r", st)
	must.OKf(t, err, "adoptSetAside")
	if !adopted {
		t.Fatal("adoptSetAside did not adopt the earlier ending")
	}
	return st.losses
}

// TestOrderLosses_SameOnBothResumePaths: a run's ending, published or read
// from its earlier ending, orders the losses the same way: reductions that
// still hold, then its own, then those the earlier archive carried, each once,
// within ArchiveLossesMax, with the last line counting what was cut.
func TestOrderLosses_SameOnBothResumePaths(t *testing.T) {
	var earlier20 []string
	earlier20 = append(earlier20, RunRowsTooLargeSentence)
	for i := 0; i < 20; i++ {
		earlier20 = append(earlier20, fmt.Sprintf("earlier %02d", i))
	}
	var own16, own15 []string
	for i := 0; i < ArchiveLossesMax; i++ {
		own16 = append(own16, fmt.Sprintf("own %02d", i))
	}
	own15 = own16[:ArchiveLossesMax-1]
	noRows := &orkstackv1.Run{TaskRuns: []*orkstackv1.TaskRun{{TaskId: "t"}}, Input: &orkstackv1.Payload{}}
	counted := func(n int) string {
		return fmt.Sprintf("%d further losses are not listed; this run's earlier archive holds those it carried", n)
	}
	tests := []struct {
		name         string
		carried, own []string
		run          *orkstackv1.Run
		want         []string
	}{
		{
			name:    "reductions, then own, then carried",
			carried: []string{RunRowsTooLargeSentence, "carried one"},
			own:     []string{"own one"},
			run:     &orkstackv1.Run{},
			want:    []string{RunRowsTooLargeSentence, "own one", "carried one"},
		},
		{
			name:    "reductions that no longer hold are dropped",
			carried: []string{RunRowsTooLargeSentence, RunPayloadsTooLargeSentence, "carried one"},
			own:     []string{"own one"},
			run:     noRows,
			want:    []string{"own one", "carried one"},
		},
		{
			name:    "each sentence once",
			carried: []string{RunRowsTooLargeSentence, "shared", "carried one"},
			own:     []string{"own one", "shared"},
			run:     &orkstackv1.Run{},
			want:    []string{RunRowsTooLargeSentence, "own one", "shared", "carried one"},
		},
		{
			name:    "over the cap, carried lines cut are counted",
			carried: earlier20,
			own:     []string{"own one"},
			run:     &orkstackv1.Run{},
			want: append(append([]string{RunRowsTooLargeSentence, "own one"},
				earlier20[1:14]...), counted(7)),
		},
		{
			name:    "sixteen own lines leave the counted line a slot",
			carried: []string{"carried one", RunRowsTooLargeSentence},
			own:     own16,
			run:     noRows,
			want:    append(append([]string(nil), own16[:ArchiveLossesMax-1]...), counted(2)),
		},
		{
			name:    "exactly the cap fits",
			carried: []string{"carried one"},
			own:     own15,
			run:     &orkstackv1.Run{},
			want:    append(append([]string(nil), own15...), "carried one"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := orderLosses(tc.carried, tc.own, tc.run); !slices.Equal(got, tc.want) {
				t.Errorf("orderLosses = %q, want %q", got, tc.want)
			}
			for path, got := range map[string][]string{
				"publish":      publishLosses(t, tc.run, tc.carried, tc.own),
				"reader close": closeLosses(t, tc.run, tc.carried, tc.own),
				"adopted":      adoptLosses(t, tc.run, tc.carried, tc.own),
			} {
				if !slices.Equal(got, tc.want) {
					t.Errorf("%s losses = %q, want %q", path, got, tc.want)
				}
			}
		})
	}
}

// TestOrderLosses_BoundsCarriedSentences: a sentence that is empty or over
// the archive's bound is not a loss this engine wrote, and is neither kept
// nor counted among the losses cut.
func TestOrderLosses_BoundsCarriedSentences(t *testing.T) {
	atBound := strings.Repeat("b", ArchiveLossMaxBytes)
	overBound := strings.Repeat("a", ArchiveLossMaxBytes+1)
	carried := []string{"", "   ", overBound, "earlier", atBound}
	own := []string{"own", overBound}
	got := orderLosses(carried, own, &orkstackv1.Run{})
	if want := []string{"own", "earlier", atBound}; !slices.Equal(got, want) {
		t.Errorf("orderLosses = %q, want %q", got, want)
	}
	for _, sentence := range got {
		if strings.TrimSpace(sentence) == "" || len(sentence) > ArchiveLossMaxBytes {
			t.Errorf("orderLosses kept %d bytes: %q", len(sentence), sentence)
		}
	}
	var many []string
	for i := 0; i < ArchiveLossesMax+1; i++ {
		many = append(many, fmt.Sprintf("earlier %02d", i))
	}
	many = append(many, overBound)
	got = orderLosses(many, nil, &orkstackv1.Run{})
	const cut = "2 further losses are not listed; this run's earlier archive holds those it carried"
	if len(got) != ArchiveLossesMax || got[ArchiveLossesMax-1] != cut {
		t.Errorf("orderLosses over the cap = %d lines ending %q, want %d ending %q",
			len(got), got[len(got)-1], ArchiveLossesMax, cut)
	}
}
