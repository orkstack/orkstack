package api_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

func replyMessage(err error) string {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce.Message()
	}
	return err.Error()
}

// TestResolveAwait_ARunWhoseNewestSnapshotIsLostIsStillResolvable: a plain
// run's resolution is delivered while its rows are lost (or stale), with the
// answer saying the await state was not checked, and a healed read carries no
// read_losses.
func TestResolveAwait_ARunWhoseNewestSnapshotIsLostIsStillResolvable(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stale bool
	}{
		{name: "plain run, no rows"},
		{name: "plain run, stale rows show PENDING"},
		{name: "overlay run, stale rows"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			af := newAwaitFixture(t)
			runID := "ork-lost-plain"
			run := af.seedRun(t, runID, "default", map[string]orkstackv1.Status{
				"gate": orkstackv1.Status_STATUS_PENDING,
			})
			run = proto.CloneOf(run)
			if tc.stale {
				run.ReadLosses = []string{lostStaleSentence}
			} else {
				run.ReadLosses = []string{lostNoRowsSentence}
				run.TaskRuns = nil
			}
			af.reader.setRun(run)

			resp, err := af.resolve(&orkstackv1.ResolveAwaitRequest{
				RunId: runID, TaskId: "gate", ValuesJson: `{"approved":true,"note":"n"}`,
			}, "alice")
			must.OKf(t, err, "ResolveAwait")
			got := strings.Join(resp.GetWarnings(), " ")
			for _, want := range []string{"not checked", "repeat detection", "records as an event"} {
				if !strings.Contains(got, want) {
					t.Errorf("warnings %q lack %q", got, want)
				}
			}
			if resp.GetRepeat() {
				t.Error("a lost-rows plain answer claimed repeat detection")
			}
			if got := af.starter.delivered(); len(got) != 1 || got[0].GetTaskId() != "gate" {
				t.Fatalf("delivered %v, want one resolution of gate", got)
			}
			// The workflow's event writes a fresh snapshot: a later GetRun
			// carries no read_losses.
			healed := proto.CloneOf(run)
			healed.ReadLosses = nil
			healed.TaskRuns = []*orkstackv1.TaskRun{{TaskId: "gate", Status: orkstackv1.Status_STATUS_SUCCEEDED}}
			af.reader.setRun(healed)
			gotRun, err := af.runClient().GetRun(context.Background(), connect.NewRequest(&orkstackv1.GetRunRequest{RunId: runID}))
			must.OKf(t, err, "GetRun")
			if len(gotRun.Msg.GetRun().GetReadLosses()) != 0 {
				t.Fatalf("a healed run still carries read_losses: %v", gotRun.Msg.GetRun().GetReadLosses())
			}
		})
	}
	// The callback's 202 body says the same.
	t.Run("callback 202 carries the warning", func(t *testing.T) {
		af := newAwaitFixture(t)
		const runID = "ork-lost-callback"
		run := af.seedRun(t, runID, "default", map[string]orkstackv1.Status{"gate": orkstackv1.Status_STATUS_PENDING})
		run = proto.CloneOf(run)
		run.ReadLosses = []string{lostNoRowsSentence}
		run.TaskRuns = nil
		af.reader.setRun(run)
		status, body := af.door(t, awaitPath(runID, "gate"), bearer(awaitToken), `{"approved":true}`, nil)
		if status != http.StatusAccepted || !strings.Contains(string(body), "not checked") || !strings.Contains(string(body), "warnings") {
			t.Fatalf("status %d, body %s", status, body)
		}
	})
}

// TestResolveAwait_ARecordedRunWithLostRowsWritesNoRecord: E157-D2's rows for
// a run whose results the engine records: no record is ever written, a record
// on file is read by its key and told to the run, and nothing on file refuses
// Unavailable without telling or pacing.
func TestResolveAwait_ARecordedRunWithLostRowsWritesNoRecord(t *testing.T) {
	other := `{"approved":false,"note":"n"}`
	t.Run("no record writes nothing and tells nothing", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.loseRows(false)
		_, err := d.approve(approved, "alice")
		d.refused(err, connect.CodeUnavailable, "RUN_TASKS_UNREADABLE: the run's state could not be read, so this answer was not recorded; repeat the same answer later")
		if d.onRecord() != nil || len(d.starter.delivered()) != 0 {
			t.Fatalf("recorded %v or told %v", d.onRecord(), d.starter.delivered())
		}
	})
	t.Run("stale rows count as none", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.loseRows(true)
		_, err := d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: ") {
			t.Fatalf("err = %v", err)
		}
		if d.onRecord() != nil || len(d.starter.delivered()) != 0 {
			t.Fatalf("recorded %v or told %v", d.onRecord(), d.starter.delivered())
		}
	})
	t.Run("redeliver with no record stays FailedPrecondition", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.loseRows(false)
		_, err := d.resolve(&orkstackv1.ResolveAwaitRequest{RunId: recordedRun, TaskId: "gate", Redeliver: true}, "alice")
		d.refused(err, connect.CodeFailedPrecondition, "nothing is on record")
		if len(d.starter.delivered()) != 0 {
			t.Fatal("nothing on file, yet the run was told")
		}
	})
	t.Run("record on file, same answer, told", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		sha := d.onRecord().RecordSHA256()
		d.loseRows(false)
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: ") ||
			!strings.Contains(replyMessage(err), "was told of it at") || !strings.Contains(replyMessage(err), "repeat the same answer for its outcome") {
			t.Fatalf("err = %v", err)
		}
		if d.onRecord().RecordSHA256() != sha {
			t.Fatal("the record changed")
		}
		if len(d.starter.delivered()) != 2 {
			t.Fatalf("told %d times, want the record's own telling and one repeat", len(d.starter.delivered()))
		}
	})
	t.Run("record on file, not told", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		d.starter.signalErr = errors.New("frontend down")
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: ") ||
			!strings.Contains(replyMessage(err), "could not be told of the answer on record") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a failed telling does not start the ten-minute pace", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		if got := len(d.starter.delivered()); got != 1 {
			t.Fatalf("initial record delivered %d times, want 1", got)
		}
		d.loseRows(false)
		d.starter.signalErr = errors.New("frontend down")
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: ") ||
			!strings.Contains(replyMessage(err), "could not be told of the answer on record") {
			t.Fatalf("failed telling err = %v", err)
		}
		if got := len(d.starter.delivered()); got != 1 {
			t.Fatalf("failed telling delivered %d times, want only the initial record", got)
		}
		d.starter.signalErr = nil
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "was told of it at") {
			t.Fatalf("retry after failed telling err = %v, want the run told promptly", err)
		}
		if got := len(d.starter.delivered()); got != 2 {
			t.Fatalf("retry after failed telling delivered %d times, want 2", got)
		}
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "was told of it at") {
			t.Fatalf("repeat after successful telling err = %v", err)
		}
		if got := len(d.starter.delivered()); got != 2 {
			t.Fatalf("repeat inside the successful telling's pace delivered %d times, want 2", got)
		}
	})
	t.Run("record on file, run ended", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		d.starter.signalErr = engine.ErrRunEnded
		_, err = d.approve(approved, "alice")
		d.refused(err, connect.CodeFailedPrecondition, "AWAIT_RUN_ENDED")
	})
	t.Run("record on file, key refused", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		d.starter.signalErr = fmt.Errorf("%w: %w", engine.ErrSignalNotSent, engine.ErrSignalKeyRefused)
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: ") ||
			!strings.Contains(replyMessage(err), "this replica cannot reach run") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("record on file, different answer is hedged", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		_, err = d.approve(other, "bob")
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(replyMessage(err), "AWAIT_ALREADY_RESOLVED") ||
			!strings.Contains(replyMessage(err), "whether it came in time is decided by the run") {
			t.Fatalf("err = %v", err)
		}
		if len(d.starter.delivered()) != 2 {
			t.Fatalf("run told %d times, want a telling of the record after the different answer", len(d.starter.delivered()))
		}
	})
	t.Run("a late record is told, and the run decides", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.storedAt(time.Now().Add(2 * time.Hour))
		d.loseRows(false)
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "whether the answer on record for await \"gate\" came in time could not be checked here") {
			t.Fatalf("err = %v", err)
		}
		_, err = d.approve(other, "bob")
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(replyMessage(err), "whether it came in time is decided by the run") {
			t.Fatalf("different answer: %v", err)
		}
	})
	t.Run("repeat tellings of one record are paced ten minutes", func(t *testing.T) {
		d := newRecordedDoor(t)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		for range 2 {
			_, err = d.approve(approved, "alice")
			if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "was told of it at") {
				t.Fatalf("err = %v", err)
			}
		}
		if len(d.starter.delivered()) != 2 {
			t.Fatalf("told %d times, want one lost-rows telling for the record", len(d.starter.delivered()))
		}
	})
	t.Run("resumed await takes scope from the chain, read once", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.resumed()
		d.says(5)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "was told of it at") {
			t.Fatalf("err = %v", err)
		}
		if got := d.records.resumeReads.Load(); got != 1 {
			t.Fatalf("ResumeChain read %d times, want 1", got)
		}
	})
	t.Run("stale rows after a resume count as no rows", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.resumed()
		d.says(5)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(true)
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "was told of it at") {
			t.Fatalf("err = %v", err)
		}
		if d.atScope(5) == nil {
			t.Fatal("the record at the resumed scope disappeared")
		}
	})
	t.Run("run below a root reads no chain and finds the record at scope 0", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.adm.RootRunID = "ork-root"
		d.adm.Starter = artifacts.Starter{Kind: artifacts.StarterParentRun, RunID: "ork-root", AdmissionSHA256: strings.Repeat("e", 64), TaskID: "ship"}
		d.seed(time.Hour)
		_, err := d.approve(approved, "alice")
		must.OKf(t, err, "record")
		d.loseRows(false)
		_, err = d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "was told of it at") {
			t.Fatalf("err = %v", err)
		}
		if got := d.records.resumeReads.Load(); got != 0 {
			t.Fatalf("a run below a root read the chain %d times", got)
		}
	})
	t.Run("a failed admission read is prefixed", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.records.admissionErr = errors.New("store down")
		d.loseRows(false)
		_, err := d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable ||
			!strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: run \"ork-1\"'s admission could not be read; try again") {
			t.Fatalf("err = %v", err)
		}
		if len(d.starter.delivered()) != 0 {
			t.Fatal("a failed admission read told the run")
		}
	})
	t.Run("an unusable admission is prefixed", func(t *testing.T) {
		d := newRecordedDoor(t)
		must.OK(t, os.Rename(filepath.Join(d.dir, "metadata", "snapshots"), filepath.Join(d.dir, "metadata", "gone")))
		d.loseRows(false)
		_, err := d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable ||
			!strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: run \"ork-1\"'s admission cannot be used") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a failed chain read is prefixed", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.records.resumeErr = errors.New("store down")
		d.loseRows(false)
		_, err := d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable ||
			!strings.HasPrefix(replyMessage(err), "RUN_TASKS_UNREADABLE: run \"ork-1\"'s resumes could not be read; try again") {
			t.Fatalf("err = %v", err)
		}
		if len(d.starter.delivered()) != 0 {
			t.Fatal("a failed chain read told the run")
		}
	})
	t.Run("a failed record read is today's reason and tells nothing", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.records.readErr = errors.New("store down")
		d.loseRows(false)
		_, err := d.approve(approved, "alice")
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(replyMessage(err), "the record of await \"gate\" could not be read; try again") {
			t.Fatalf("err = %v", err)
		}
		if len(d.starter.delivered()) != 0 {
			t.Fatal("a failed record read told the run")
		}
	})
	t.Run("callback exact 503 body and Retry-After", func(t *testing.T) {
		d := newRecordedDoor(t)
		d.loseRows(false)
		req := httptest.NewRequest(http.MethodPost, awaitPath(recordedRun, "gate"), strings.NewReader(approved))
		req.Header.Set("Authorization", "Bearer "+awaitToken)
		w := httptest.NewRecorder()
		api.NewAwaitHandler(d.svc).ServeHTTP(w, req)
		const want = `{"error":{"code":"unavailable","message":"RUN_TASKS_UNREADABLE: the resolution of run \"ork-1\" could not be recorded now; send it again"}}` + "\n"
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "10" || w.Body.String() != want {
			t.Fatalf("status %d, Retry-After %q, body %q; want 503, 10, %q", w.Code, w.Header().Get("Retry-After"), w.Body.String(), want)
		}
		if d.onRecord() != nil || len(d.starter.delivered()) != 0 {
			t.Fatal("a callback refusal recorded or told")
		}
	})
}
