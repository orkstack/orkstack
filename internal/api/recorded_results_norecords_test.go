package api_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// newRecordlessDoor is an engine that keeps no identity records (no
// RecordedResults), with the clock only the test moves.
func newRecordlessDoor(t *testing.T) (*awaitFixture, *testClock) {
	t.Helper()
	clock := &testClock{now: time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)}
	return newAwaitFixture(t, func(c *api.Config) { c.Now = clock.Now }), clock
}

// An engine that keeps no identity records has none of a run whose results
// it does not record, so it lists that run's records as none, completely:
// the run page then draws nothing. Whether a run's results are recorded is
// read from the plan it was started with, as an engine with records reads
// it; a run read without its saved state carries no flag and no commits, and
// is never listed as none for want of them, nor is a run the cluster no
// longer holds, whose start cannot be read. A run whose results are recorded
// is one it cannot list, and a start it cannot read says nothing: both are
// said.
func TestListRecordedResults_AnEngineWithoutRecords(t *testing.T) {
	tests := []struct {
		name     string
		recorded bool  // the run's own flag
		attested bool  // a task's commit lies under the attested prefix
		identity bool  // the plan the run was started with holds an identity
		bare     bool  // read without its saved state: no flag, no task rows
		gone     bool  // the cluster no longer holds the run
		startErr error // reading its start fails
		task     string
		token    string
		wantCode connect.Code
	}{
		{name: "a run it does not record, every task"},
		{name: "a run it does not record, one task", task: "gate"},
		{name: "a run gone from the cluster, its archive's flag unset", gone: true, wantCode: connect.CodeFailedPrecondition},
		{name: "a run whose key could not be had once the cluster let it go", startErr: fmt.Errorf("payload key unavailable: %w", engine.ErrRunNotFound), wantCode: connect.CodeFailedPrecondition},
		{name: "a run whose flag says it records", recorded: true, wantCode: connect.CodeFailedPrecondition},
		{name: "a run with a task recorded by an engine", attested: true, wantCode: connect.CodeFailedPrecondition},
		{name: "a run started with an identity, read without its saved state", identity: true, bare: true, wantCode: connect.CodeFailedPrecondition},
		{name: "a run gone from the cluster whose archive says it records, decided by that flag first", gone: true, recorded: true, wantCode: connect.CodeFailedPrecondition},
		{name: "a run whose start cannot be read", startErr: errors.New("describe run: dial 10.0.0.7:7233"), wantCode: connect.CodeUnavailable},
		{name: "a task the run does not have", task: "nope", wantCode: connect.CodeNotFound},
		{name: "a page token that is not one", token: "!!", wantCode: connect.CodeInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, _ := newRecordlessDoor(t)
			run := f.seedRun(t, recordedRun, "default", map[string]orkstackv1.Status{"gate": orkstackv1.Status_STATUS_SUCCEEDED})
			run.ResultsRecorded = tt.recorded
			if tt.attested {
				taskRunFor(run, "gate").Commit = &orkstackv1.CommitRef{Uri: "file:///" + artifacts.AttestedPrefix + "/default/ork-1/gate/commit.json"}
			}
			if tt.bare {
				run.TaskRuns = nil
			}
			f.reader.setRun(run)
			if tt.identity {
				f.reader.setStart(recordedRun, &engine.RunStartRecord{Orkflow: f.wf, Plan: engine.RunPlan{Namespace: "default",
					Identity: &engine.IdentityPlan{AdmissionSHA256: "a"}}})
			}
			if tt.gone {
				f.reader.mu.Lock()
				delete(f.reader.starts, recordedRun)
				f.reader.mu.Unlock()
				f.reader.startless = map[string]bool{recordedRun: true}
			}
			f.reader.startErr = tt.startErr

			resp, err := f.svc.ListRecordedResults(context.Background(), connect.NewRequest(&orkstackv1.ListRecordedResultsRequest{
				RunId: recordedRun, TaskId: tt.task, PageToken: tt.token}))
			if tt.wantCode != 0 {
				if connect.CodeOf(err) != tt.wantCode {
					t.Fatalf("err = %v (%v), want %v", err, connect.CodeOf(err), tt.wantCode)
				}
				return
			}
			must.OK(t, err)
			if got := resp.Msg; len(got.GetResults()) != 0 || !got.GetReadComplete() || got.GetNextPageToken() != "" || got.GetIncompleteReason() != 0 {
				t.Fatalf("answer = %v, want no records, read completely, no next page", got)
			}
		})
	}
}

// The listing reads the cluster on an engine without records too, so it is
// held to the same per-caller limit as on one with them: past the caller's
// burst within one instant it is put off, and answered again a moment later.
func TestListRecordedResults_AnEngineWithoutRecordsKeepsTheCallerLimit(t *testing.T) {
	f, clock := newRecordlessDoor(t)
	f.seedRun(t, recordedRun, "default", map[string]orkstackv1.Status{"gate": orkstackv1.Status_STATUS_SUCCEEDED})
	list := func() error {
		_, err := f.svc.ListRecordedResults(context.Background(), connect.NewRequest(&orkstackv1.ListRecordedResultsRequest{RunId: recordedRun}))
		return err
	}
	putOff := 0
	for range 10 {
		switch err := list(); connect.CodeOf(err) {
		case connect.CodeResourceExhausted:
			putOff++
		default:
			must.OK(t, err)
		}
	}
	if putOff == 0 {
		t.Fatal("ten listings within one instant were all answered; the caller's limit was not applied")
	}
	clock.advance(2 * time.Second)
	must.OK(t, list())
}
