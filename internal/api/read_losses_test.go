package api_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// degradedRun is a live run whose read says it lost its saved state: no rows
// when stale is false, or the given rows as of an earlier event when true.
func degradedRun(id, orkflow string, stale bool, rows ...*orkstackv1.TaskRun) *orkstackv1.Run {
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	run := &orkstackv1.Run{
		Id: id, Namespace: "default", OrkflowName: orkflow, OrkflowVersion: "0.1.0",
		Status: orkstackv1.Status_STATUS_RUNNING, CreatedAt: timestamppb.New(at), StartedAt: timestamppb.New(at),
	}
	if stale {
		run.ReadLosses = []string{lostStaleSentence}
		run.TaskRuns = rows
	} else {
		run.ReadLosses = []string{lostNoRowsSentence}
	}
	return run
}

func requireUnreadable(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("call succeeded; want RUN_TASKS_UNREADABLE")
	}
	if got := connect.CodeOf(err); got != connect.CodeUnavailable {
		t.Fatalf("code = %s (%v), want Unavailable", got, err)
	}
	msg := replyMessage(err)
	if !strings.HasPrefix(msg, "RUN_TASKS_UNREADABLE: ") {
		t.Fatalf("message %q does not begin RUN_TASKS_UNREADABLE: ", msg)
	}
	if !strings.Contains(msg, lostNoRowsSentence) && !strings.Contains(msg, lostStaleSentence) &&
		!strings.Contains(msg, "admission") && !strings.Contains(msg, "resumes") && !strings.Contains(msg, "record of await") &&
		!strings.Contains(msg, "could not be read") && !strings.Contains(msg, "was not recorded") {
		t.Fatalf("message %q carries no loss sentence", msg)
	}
}

// TestReadLosses_EveryTaskRowDoorAnswersByItsRule drives every task-row door
// of E157-2: the one that needs the newest state refuses Unavailable with
// RUN_TASKS_UNREADABLE, and a display or listing door serves stale rows with
// the sentence on its response.
func TestReadLosses_EveryTaskRowDoorAnswersByItsRule(t *testing.T) {
	ctx := context.Background()
	const row = "build"
	taskRow := func() []*orkstackv1.TaskRun {
		return []*orkstackv1.TaskRun{{TaskId: row, Status: orkstackv1.Status_STATUS_RUNNING, Attempt: 1}}
	}

	t.Run("ListRunArtifacts", func(t *testing.T) {
		af := newAwaitFixture(t)
		noRows := degradedRun("ork-art-none", "flow", false)
		af.reader.setRun(noRows)
		_, err := af.runClient().ListRunArtifacts(ctx, connect.NewRequest(&orkstackv1.ListRunArtifactsRequest{RunId: noRows.GetId()}))
		requireUnreadable(t, err)

		stale := degradedRun("ork-art-stale", "flow", true, taskRow()...)
		af.reader.setRun(stale)
		resp, err := af.runClient().ListRunArtifacts(ctx, connect.NewRequest(&orkstackv1.ListRunArtifactsRequest{RunId: stale.GetId()}))
		must.OKf(t, err, "stale ListRunArtifacts")
		if got := resp.Msg.GetReadLosses(); len(got) != 1 || got[0] != lostStaleSentence {
			t.Fatalf("read_losses = %v, want the stale sentence", got)
		}
	})

	t.Run("ReadArtifact stale miss", func(t *testing.T) {
		af := newAwaitFixture(t)
		stale := degradedRun("ork-read-stale", "flow", true, taskRow()...)
		af.reader.setRun(stale)
		stream, err := af.runClient().ReadArtifact(ctx, connect.NewRequest(&orkstackv1.ReadArtifactRequest{
			RunId: stale.GetId(), TaskId: row, Kind: orkstackv1.ArtifactKind_ARTIFACT_KIND_OUTPUT, Name: "missing",
		}))
		if err == nil {
			for stream.Receive() {
			}
			err = stream.Err()
		}
		requireUnreadable(t, err)
	})

	t.Run("ListTaskAttempts", func(t *testing.T) {
		noRows := degradedRun("ork-att-none", "flow", false)
		nf := newAttemptFixtureWith(t, noRows, nil)
		_, err := nf.list(t, &orkstackv1.ListTaskAttemptsRequest{RunId: noRows.GetId()})
		requireUnreadable(t, err)

		stale := degradedRun("ork-att-stale", "flow", true, taskRow()...)
		sf := newAttemptFixtureWith(t, stale, nil)
		resp, err := sf.runClient().ListTaskAttempts(ctx, connect.NewRequest(&orkstackv1.ListTaskAttemptsRequest{RunId: stale.GetId()}))
		must.OKf(t, err, "stale ListTaskAttempts")
		if got := resp.Msg.GetReadLosses(); len(got) != 1 || got[0] != lostStaleSentence {
			t.Fatalf("read_losses = %v, want the stale sentence", got)
		}
	})

	t.Run("InspectRun", func(t *testing.T) {
		af := newAwaitFixture(t)
		noRows := degradedRun("ork-insp-none", "flow", false)
		af.reader.setRun(noRows)
		_, err := af.runClient().InspectRun(ctx, connect.NewRequest(&orkstackv1.InspectRunRequest{RunId: noRows.GetId()}))
		requireUnreadable(t, err)

		stale := degradedRun("ork-insp-stale", "flow", true, taskRow()...)
		stale.Status = orkstackv1.Status_STATUS_SUCCEEDED
		af.reader.setRun(stale)
		resp, err := af.runClient().InspectRun(ctx, connect.NewRequest(&orkstackv1.InspectRunRequest{RunId: stale.GetId()}))
		must.OKf(t, err, "stale InspectRun")
		if got := resp.Msg.GetReadLosses(); len(got) != 1 || got[0] != lostStaleSentence {
			t.Fatalf("read_losses = %v, want the stale sentence", got)
		}
	})

	t.Run("ListRecordedResults", func(t *testing.T) {
		af := newAwaitFixture(t)
		noRows := degradedRun("ork-rec-none", "flow", false)
		af.reader.setRun(noRows)
		_, err := af.runClient().ListRecordedResults(ctx, connect.NewRequest(&orkstackv1.ListRecordedResultsRequest{RunId: noRows.GetId()}))
		requireUnreadable(t, err)

		stale := degradedRun("ork-rec-stale", "flow", true, taskRow()...)
		// A run of container tasks alone has no resolution records; the
		// listing answers from its stale rows without refusing.
		af.reader.setRun(stale)
		if _, err := af.runClient().ListRecordedResults(ctx, connect.NewRequest(&orkstackv1.ListRecordedResultsRequest{RunId: stale.GetId()})); err != nil {
			t.Fatalf("stale ListRecordedResults = %v", err)
		}
	})

	t.Run("GetArtifactProvenance", func(t *testing.T) {
		pf := newProvenanceFixture(t)
		report := pf.put(t, "report.txt", "hello\n")
		live := pf.newRun("ork-prov-stale", "default", t0, provTask{id: row, outputs: []*orkstackv1.ArtifactRef{report}})
		live.ReadLosses = []string{lostStaleSentence}
		pf.reader.setRun(live)
		res, err := pf.ask("default", live.GetId(), row, "report.txt")
		must.OKf(t, err, "stale GetArtifactProvenance")
		if got := res.GetReadLosses(); len(got) != 1 || got[0] != lostStaleSentence {
			t.Fatalf("read_losses = %v, want the stale sentence", got)
		}

		lost := pf.newRun("ork-prov-none", "default", t0, provTask{id: row, outputs: []*orkstackv1.ArtifactRef{report}})
		lost.TaskRuns = nil
		lost.ReadLosses = []string{lostNoRowsSentence}
		pf.reader.setRun(lost)
		_, err = pf.ask("default", lost.GetId(), row, "report.txt")
		requireUnreadable(t, err)
	})

	t.Run("DiffRuns", func(t *testing.T) {
		reader := &fakeReader{runs: map[string]*orkstackv1.Run{}}
		f := newFixtureWith(t, func(cfg *api.Config) { cfg.Reader = reader })
		good := degradedRun("ork-diff-good", "flow", false)
		good.ReadLosses = nil
		good.TaskRuns = taskRow()
		bad := degradedRun("ork-diff-bad", "flow", false)
		reader.setRun(good)
		reader.setRun(bad)
		_, err := f.runClient().DiffRuns(ctx, connect.NewRequest(&orkstackv1.DiffRunsRequest{FromRunId: bad.GetId(), ToRunId: good.GetId()}))
		requireUnreadable(t, err)
		_, err = f.runClient().DiffRuns(ctx, connect.NewRequest(&orkstackv1.DiffRunsRequest{FromRunId: good.GetId(), ToRunId: bad.GetId()}))
		requireUnreadable(t, err)

		stale := degradedRun("ork-diff-stale", "flow", true, taskRow()...)
		reader.setRun(stale)
		if _, err := f.runClient().DiffRuns(ctx, connect.NewRequest(&orkstackv1.DiffRunsRequest{FromRunId: stale.GetId(), ToRunId: good.GetId()})); err != nil {
			t.Fatalf("stale DiffRuns = %v", err)
		}
	})

	t.Run("StreamTaskLogs streams a plain task by its definition", func(t *testing.T) {
		run := degradedRun("ork-logs-plain", "chatty", false)
		f := newLogFixture(t, run)
		f.reader.setStart(run.GetId(), &engine.RunStartRecord{Orkflow: &orkstackv1.Orkflow{
			Name: "chatty", Version: "0.1.0", Namespace: "default",
			Tasks: []*orkstackv1.Task{{Id: row, Uses: "shell"}, {Id: "fan", Uses: "shell", Each: &orkstackv1.EachSpec{MaxItems: 3}}, {Id: "ship", Uses: "orkflow:child@1"}},
		}})
		stream, err := f.runClient().StreamTaskLogs(ctx, connect.NewRequest(&orkstackv1.StreamTaskLogsRequest{RunId: run.GetId(), TaskId: row}))
		must.OKf(t, err, "StreamTaskLogs plain")
		last := false
		for stream.Receive() {
			last = last || stream.Msg().GetLast()
		}
		if err := stream.Err(); err != nil || !last {
			t.Fatalf("plain task log stream: err %v, last %v", err, last)
		}
		for _, taskID := range []string{"fan", "ship"} {
			stream, err := f.runClient().StreamTaskLogs(ctx, connect.NewRequest(&orkstackv1.StreamTaskLogsRequest{RunId: run.GetId(), TaskId: taskID}))
			if err == nil {
				for stream.Receive() {
				}
				err = stream.Err()
			}
			requireUnreadable(t, err)
		}
		item := int32(0)
		stream, err = f.runClient().StreamTaskLogs(ctx, connect.NewRequest(&orkstackv1.StreamTaskLogsRequest{RunId: run.GetId(), TaskId: row, Item: &item}))
		if err == nil {
			for stream.Receive() {
			}
			err = stream.Err()
		}
		requireUnreadable(t, err)
	})

	t.Run("fan-out item lookups on stale rows", func(t *testing.T) {
		e := newEachReads(t)
		item0 := int32(0)
		// An earlier state in which convert had not expanded yet: item 0 is
		// state the stale rows cannot settle, so no door may call it NotFound.
		stale := proto.Clone(e.run).(*orkstackv1.Run)
		stale.ReadLosses = []string{lostStaleSentence}
		stale.TaskRuns[1].Each = &orkstackv1.TaskEach{Expanded: false, Count: 0}
		stale.TaskRuns[1].Items = nil
		e.reader.setRun(stale)
		requireStreamUnreadable := func(stream interface {
			Receive() bool
			Err() error
		}, err error) {
			if err == nil {
				for stream.Receive() {
				}
				err = stream.Err()
			}
			requireUnreadable(t, err)
		}
		if _, err := e.client.ListRunArtifacts(ctx, connect.NewRequest(&orkstackv1.ListRunArtifactsRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0,
		})); err != nil {
			requireUnreadable(t, err)
		} else {
			t.Fatal("ListRunArtifacts on a stale unexpanded fan-out item succeeded")
		}
		art, err := e.client.ReadArtifact(ctx, connect.NewRequest(&orkstackv1.ReadArtifactRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0,
			Kind: orkstackv1.ArtifactKind_ARTIFACT_KIND_OUTPUT, Name: "part.txt",
		}))
		requireStreamUnreadable(art, err)
		logs, err := e.client.StreamTaskLogs(ctx, connect.NewRequest(&orkstackv1.StreamTaskLogsRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0,
		}))
		requireStreamUnreadable(logs, err)
		if _, err := e.client.ListTaskAttempts(ctx, connect.NewRequest(&orkstackv1.ListTaskAttemptsRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0,
		})); err != nil {
			requireUnreadable(t, err)
		} else {
			t.Fatal("ListTaskAttempts on a stale unexpanded fan-out item succeeded")
		}
		if _, err := e.client.InspectRun(ctx, connect.NewRequest(&orkstackv1.InspectRunRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0,
		})); err != nil {
			requireUnreadable(t, err)
		} else {
			t.Fatal("InspectRun on a stale unexpanded fan-out item succeeded")
		}
		if _, err := e.svc.GetArtifactProvenance(ctx, connect.NewRequest(&orkstackv1.GetArtifactProvenanceRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0,
			Kind: orkstackv1.ArtifactKind_ARTIFACT_KIND_OUTPUT, Name: "part.txt",
		})); err != nil {
			requireUnreadable(t, err)
		} else {
			t.Fatal("GetArtifactProvenance on a stale unexpanded fan-out item succeeded")
		}
		if got := e.collectEvidence(&orkstackv1.ExportRunEvidenceRequest{
			RunId: stale.GetId(), TaskId: "convert", Item: &item0, ManifestOnly: true,
		}); got.err == nil {
			t.Fatal("ExportRunEvidence on a stale unexpanded fan-out item succeeded")
		} else {
			requireUnreadable(t, got.err)
		}

		// Stale rows that already carry the requested item serve it, with
		// the stale loss on the responses that have a field for it.
		staleItem := proto.Clone(e.run).(*orkstackv1.Run)
		staleItem.ReadLosses = []string{lostStaleSentence}
		e.reader.setRun(staleItem)
		arts, err := e.client.ListRunArtifacts(ctx, connect.NewRequest(&orkstackv1.ListRunArtifactsRequest{
			RunId: staleItem.GetId(), TaskId: "convert", Item: &item0,
		}))
		must.OKf(t, err, "stale ListRunArtifacts with item present")
		if got := arts.Msg.GetReadLosses(); len(got) != 1 || got[0] != lostStaleSentence {
			t.Fatalf("stale ListRunArtifacts read_losses = %v, want the stale sentence", got)
		}
		attempts, err := e.client.ListTaskAttempts(ctx, connect.NewRequest(&orkstackv1.ListTaskAttemptsRequest{
			RunId: staleItem.GetId(), TaskId: "convert", Item: &item0,
		}))
		must.OKf(t, err, "stale ListTaskAttempts with item present")
		if got := attempts.Msg.GetReadLosses(); len(got) != 1 || got[0] != lostStaleSentence {
			t.Fatalf("stale ListTaskAttempts read_losses = %v, want the stale sentence", got)
		}
		if got, err := e.client.InspectRun(ctx, connect.NewRequest(&orkstackv1.InspectRunRequest{
			RunId: staleItem.GetId(), TaskId: "convert", Item: &item0,
		})); err != nil {
			t.Fatalf("stale InspectRun with item present = %v", err)
		} else if losses := got.Msg.GetReadLosses(); len(losses) != 1 || losses[0] != lostStaleSentence {
			t.Fatalf("stale InspectRun read_losses = %v, want the stale sentence", losses)
		}
	})

	t.Run("PauseRun delivers a degraded healthy and failing pause with warnings", func(t *testing.T) {
		f := pauseFixture(t, &fakeCapabilities{})
		f.runs.Save(&orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_RUNNING, Pausable: true,
			OrkflowName: "hello_ork", ReadLosses: []string{lostNoRowsSentence}})
		healthy, err := f.runClient().PauseRun(ctx, connect.NewRequest(&orkstackv1.PauseRunRequest{RunId: "ork-r", DryRun: true}))
		must.OKf(t, err, "healthy degraded pause")
		if got := strings.Join(healthy.Msg.GetWarnings(), " "); !strings.Contains(got, "this run's task deadlines could not be checked, because its saved state could not be read") {
			t.Fatalf("healthy warnings %q", got)
		}
		f.runs.Save(&orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_RUNNING, Pausable: true,
			OrkflowName: "hello_ork", ReadLosses: []string{lostNoRowsSentence}, Error: &orkstackv1.Error{Code: "X"}})
		failing, err := f.runClient().PauseRun(ctx, connect.NewRequest(&orkstackv1.PauseRunRequest{RunId: "ork-r"}))
		must.OKf(t, err, "failing degraded pause")
		got := strings.Join(failing.Msg.GetWarnings(), " ")
		for _, want := range []string{
			"this run's task deadlines could not be checked, because its saved state could not be read",
			"a failing run's pause that expires stops its failure handlers; unpause it at once",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("failing warnings %q lack %q", got, want)
			}
		}
		f.starter.mu.Lock()
		sent := len(f.starter.pauses)
		f.starter.mu.Unlock()
		if sent != 1 {
			t.Fatalf("sent %d pause signals, want the failing degraded pause delivered", sent)
		}
	})

	t.Run("PauseRun treats stale rows as unreadable", func(t *testing.T) {
		f := pauseFixture(t, &fakeCapabilities{})
		run := degradedRun("ork-r", "hello_ork", true,
			&orkstackv1.TaskRun{TaskId: "approve", Status: orkstackv1.Status_STATUS_AWAITING,
				Await: &orkstackv1.TaskAwait{Deadline: timestamppb.New(time.Now().Add(time.Hour))}},
			&orkstackv1.TaskRun{TaskId: "child", Status: orkstackv1.Status_STATUS_RUNNING,
				Child: &orkstackv1.TaskChild{RunId: "ork-c"}},
			&orkstackv1.TaskRun{TaskId: "h", Status: orkstackv1.Status_STATUS_RUNNING,
				Join: orkstackv1.JoinPolicy_JOIN_POLICY_ANY_FAILED},
		)
		run.Pausable = true
		run.Error = &orkstackv1.Error{Code: "X"}
		f.runs.Save(run)
		resp, err := f.runClient().PauseRun(ctx, connect.NewRequest(&orkstackv1.PauseRunRequest{RunId: "ork-r", DryRun: true}))
		must.OKf(t, err, "stale failing pause dry run")
		got := strings.Join(resp.Msg.GetWarnings(), "\n")
		for _, want := range []string{
			"this run's task deadlines could not be checked, because its saved state could not be read",
			"a failing run's pause that expires stops its failure handlers; unpause it at once",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("stale pause warnings %q lack %q", got, want)
			}
		}
		for _, unwanted := range []string{"awaited task approve", "running child run"} {
			if strings.Contains(got, unwanted) {
				t.Errorf("stale pause warnings %q carry stale row analysis %q", got, unwanted)
			}
		}
		// The stale failing run's pause is delivered, not refused as if the
		// stale rows showed its failure handlers already started.
		if _, err := f.runClient().PauseRun(ctx, connect.NewRequest(&orkstackv1.PauseRunRequest{RunId: "ork-r"})); err != nil {
			t.Fatalf("stale failing pause = %v, want delivered", err)
		}
		f.starter.mu.Lock()
		sent := len(f.starter.pauses)
		f.starter.mu.Unlock()
		if sent != 1 {
			t.Fatalf("sent %d pause signals, want the stale failing pause delivered", sent)
		}
	})
}
