package main

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

const (
	cliLostNoRows = "this run's saved state could not be read back, so its tasks are not shown"
	cliLostStale  = "this run's newest saved state could not be read, so its tasks are shown as of an earlier event"
)

func TestRunGet_DegradedRunPrintsReadLosses(t *testing.T) {
	f, _, run := awaitCLIFixture(t, orkstackv1.Status_STATUS_AWAITING)
	run.ReadLosses = []string{cliLostNoRows}
	out := f.run("run", "get", run.GetId())
	if out.code != exitOK {
		t.Fatalf("exit %d: %s", out.code, out.stderr)
	}
	if !strings.Contains(out.stdout, "Read losses:") || !strings.Contains(out.stdout, cliLostNoRows) {
		t.Fatalf("run get does not print read_losses:\n%s", out.stdout)
	}
	if strings.Contains(out.stdout, "No task runs yet") {
		t.Fatalf("a degraded run says it has no task runs yet:\n%s", out.stdout)
	}
}

func TestRunInspect_DegradedRunPrintsSentenceAndExitsNonZero(t *testing.T) {
	f, _, run := awaitCLIFixture(t, orkstackv1.Status_STATUS_AWAITING)
	run.TaskRuns = nil
	run.ReadLosses = []string{cliLostNoRows}
	out := f.run("run", "inspect", run.GetId())
	if out.code == exitOK {
		t.Fatalf("run inspect exited 0 on a degraded run:\n%s", out.stdout)
	}
	if !strings.Contains(out.stderr, cliLostNoRows) {
		t.Fatalf("stderr lacks the loss sentence: %q", out.stderr)
	}
}

func TestRunArtifacts_PrintsReadLosses(t *testing.T) {
	f, _, run := awaitCLIFixture(t, orkstackv1.Status_STATUS_AWAITING)
	run.ReadLosses = []string{cliLostStale}
	out := f.run("run", "artifacts", run.GetId())
	if out.code != exitOK {
		t.Fatalf("exit %d: %s", out.code, out.stderr)
	}
	if !strings.Contains(out.stdout, cliLostStale) {
		t.Fatalf("stdout lacks the read-loss sentence: %q", out.stdout)
	}
}

func TestRunAttempts_PrintsReadLosses(t *testing.T) {
	reader := &awaitReader{runs: map[string]*orkstackv1.Run{}, starts: map[string]*engine.RunStartRecord{}}
	f := newFixtureWith(t, func(cfg *api.Config) {
		cfg.Reader = reader
		cfg.Attempts = artifacts.NewMemoryAttemptStore()
	})
	opened := fixedNow.Add(-time.Minute)
	run := &orkstackv1.Run{
		Id: "ork-att-loss", OrkflowName: "flow", OrkflowVersion: "1.0.0",
		Status: orkstackv1.Status_STATUS_RUNNING, CreatedAt: timestamppb.New(opened), StartedAt: timestamppb.New(opened),
		ReadLosses: []string{cliLostStale},
		TaskRuns:   []*orkstackv1.TaskRun{{TaskId: "build", Status: orkstackv1.Status_STATUS_RUNNING, Attempt: 1}},
	}
	reader.runs[run.GetId()] = run
	out := f.run("run", "attempts", run.GetId())
	if out.code != exitOK {
		t.Fatalf("exit %d: %s", out.code, out.stderr)
	}
	if !strings.Contains(out.stdout, cliLostStale) {
		t.Fatalf("stdout lacks the read-loss sentence: %q", out.stdout)
	}
}

func TestRunLogs_DegradedRunStreamsByTaskID(t *testing.T) {
	reader := &awaitReader{runs: map[string]*orkstackv1.Run{}, starts: map[string]*engine.RunStartRecord{}}
	store, err := artifacts.NewLocalStore(t.TempDir())
	must.OKf(t, err, "local store")
	f := newFixtureWith(t, func(cfg *api.Config) {
		cfg.Reader = reader
		cfg.ArtifactStore = store
		cfg.Logs = &cliLogStore{}
		cfg.LogPoll = api.LogPollOptions{Min: 5 * time.Millisecond, Max: 20 * time.Millisecond}
	})
	opened := fixedNow.Add(-time.Minute)
	run := &orkstackv1.Run{
		Id: "ork-logs-loss", OrkflowName: "flow", OrkflowVersion: "1.0.0",
		Status: orkstackv1.Status_STATUS_SUCCEEDED, CreatedAt: timestamppb.New(opened), StartedAt: timestamppb.New(opened),
		ReadLosses: []string{cliLostNoRows},
	}
	reader.runs[run.GetId()] = run
	reader.starts[run.GetId()] = &engine.RunStartRecord{Orkflow: &orkstackv1.Orkflow{
		Name: "flow", Version: "1.0.0", Namespace: "default",
		Tasks: []*orkstackv1.Task{{Id: "build", Uses: "shell"}},
	}}
	out := f.run("run", "logs", run.GetId(), "--task", "build", "-f")
	if out.code != exitOK {
		t.Fatalf("exit %d: %s", out.code, out.stderr)
	}
	if strings.Contains(out.stderr, "has no task") {
		t.Fatalf("a degraded run called the task a typo: %s", out.stderr)
	}
}

func TestRunResolve_DegradedPlainRunPrintsWarnings(t *testing.T) {
	f, _, run := awaitCLIFixture(t, orkstackv1.Status_STATUS_AWAITING)
	run.ReadLosses = []string{cliLostNoRows}
	run.TaskRuns = nil
	out := f.run("run", "resolve", run.GetId(), "--task", "training", "--values", `{"model_uri":"s3://models/88421"}`)
	if out.code != exitOK {
		t.Fatalf("exit %d: %s", out.code, out.stderr)
	}
	for _, want := range []string{"not checked", "repeat detection", "records as an event"} {
		if !strings.Contains(out.stderr, want) {
			t.Errorf("stderr %q lacks %q", out.stderr, want)
		}
	}
}

func TestRunTables_RefuseReadLosses(t *testing.T) {
	run := &orkstackv1.Run{
		Id: "ork-tables", Status: orkstackv1.Status_STATUS_RUNNING,
		ReadLosses: []string{cliLostNoRows},
		TaskRuns: []*orkstackv1.TaskRun{
			{TaskId: "value", Status: orkstackv1.Status_STATUS_SUCCEEDED,
				ValuesRef: &orkstackv1.ArtifactRef{Name: "values.json", SizeBytes: 32}},
			{TaskId: "gate", Status: orkstackv1.Status_STATUS_AWAITING,
				Await: &orkstackv1.TaskAwait{Deadline: timestamppb.New(fixedNow.Add(time.Hour))}},
			{TaskId: "soak", Status: orkstackv1.Status_STATUS_SLEEPING,
				Sleep: &orkstackv1.TaskSleep{Seconds: 60, WakeAt: timestamppb.New(fixedNow.Add(time.Minute))}},
		},
	}
	for name, render := range map[string]func() error{
		"values": func() error { var b strings.Builder; return renderTaskValues(&b, run) },
		"await":  func() error { var b strings.Builder; return renderAwaitTable(&b, run, fixedNow) },
		"sleep":  func() error { var b strings.Builder; return renderSleepTable(&b, run, fixedNow) },
	} {
		if err := render(); err == nil || !strings.Contains(err.Error(), cliLostNoRows) {
			t.Errorf("%s table on a read loss = %v, want the sentence", name, err)
		}
	}
}

func TestRunValues_DegradedTableRefuses(t *testing.T) {
	run := &orkstackv1.Run{Id: "ork-v", ReadLosses: []string{cliLostNoRows}}
	if err := renderTaskValues(&strings.Builder{}, run); err == nil || !strings.Contains(err.Error(), cliLostNoRows) {
		t.Fatalf("renderTaskValues = %v, want the sentence", err)
	}
}
