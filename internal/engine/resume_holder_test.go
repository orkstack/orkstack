package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const resumeHolderDocument = `
apiVersion: orkstack/v1
kind: Orkflow
name: resume_holder
tasks:
  - id: build
    uses: shell
    with: {op: exec, command: "echo build"}
`

// resetHarness runs a run as a reset run, with the two plan loads standing
// in for the cluster's history and the store.
type resetHarness struct {
	*harness
	facts     engine.ResetFacts
	factsErr  error
	plan      *orkstackv1.ResumePlanRecord
	planCalls atomic.Int32
	commits   *artifacts.MemoryCommitStore
	// runTimeout is the plan's, when the document declares a timeout.
	runTimeout *engine.RunTimeoutPlan
	children   map[string]*engine.ChildRunPlan
	inFlight   *engine.InFlightLimit
	// adjust changes the plan last.
	adjust   func(*engine.RunPlan)
	identity *engine.IdentityPlan
	// behave answers a task, when set; every task succeeds otherwise.
	behave func(*orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error)
	// index answers IndexEachLines.
	index   func(*orkstackv1.IndexEachLinesInput) (*orkstackv1.IndexEachLinesResult, error)
	indexed []*orkstackv1.IndexEachLinesInput
	// adopting is called before each read-back call, whose failure it may be.
	adopting func() error
	// carried: the base had carried on, so its plan may leave a unit as it was.
	carried bool
}

func newResetHarness(t *testing.T) *resetHarness {
	t.Helper()
	return newResetHarnessOn(t, newTestSnapshotStore(), &memValues{objects: map[string][]byte{}})
}

// newResetHarnessOn is newResetHarness over stores an earlier history wrote.
func newResetHarnessOn(t *testing.T, snapshots *testSnapshotStore, values *memValues) *resetHarness {
	t.Helper()
	h := &resetHarness{}
	h.harness = newHarnessShared(t, nil, snapshots, values, func(_ context.Context, in *orkstackv1.ExecuteTaskInput) (*orkstackv1.ExecuteTaskResult, error) {
		if h.behave != nil {
			return h.behave(in)
		}
		return succeeded(in.TaskId, map[string]any{"ok": true}), nil
	})
	h.env.RegisterActivityWithOptions(func(_ context.Context, in *orkstackv1.IndexEachLinesInput) (*orkstackv1.IndexEachLinesResult, error) {
		h.indexed = append(h.indexed, in)
		return h.index(in)
	}, activity.RegisterOptions{Name: task.ActivityIndexEachLines})
	h.env.RegisterActivityWithOptions(func(context.Context, engine.ReadResetFactsInput) (engine.ResetFacts, error) {
		return h.facts, h.factsErr
	}, activity.RegisterOptions{Name: engine.ActivityReadResetFacts})
	h.env.RegisterActivityWithOptions(func(context.Context, engine.LoadResumePlanInput) (*orkstackv1.ResumePlanRecord, error) {
		h.planCalls.Add(1)
		if h.plan != nil {
			return h.plan, nil
		}
		return nil, temporal.NewNonRetryableApplicationError("no such plan", engine.ReasonResumePlanInvalid, nil)
	}, activity.RegisterOptions{Name: engine.ActivityLoadResumePlan})
	h.commits = artifacts.NewMemoryCommitStore()
	h.env.RegisterActivityWithOptions(func(ctx context.Context, in *orkstackv1.AdoptRecordedInput) (*orkstackv1.AdoptRecordedResult, error) {
		if h.adopting != nil {
			if err := h.adopting(); err != nil {
				return nil, err
			}
		}
		return engine.NewResumeActivities(h.commits, h.values).AdoptRecorded(ctx, in)
	}, activity.RegisterOptions{Name: engine.ActivityAdoptRecorded})
	h.env.RegisterActivityWithOptions(engine.NewSnapshotActivities(h.snapshots).WriteResumeEnding,
		activity.RegisterOptions{Name: engine.ActivityWriteResumeEnding})
	h.env.RegisterWorkflowWithOptions(engine.ResetRunWorkflow(), workflow.RegisterOptions{Name: "ResetRunWorkflow"})
	return h
}

func (h *resetHarness) runReset(t *testing.T) error {
	t.Helper()
	return h.runResetOf(t, resumeHolderDocument)
}

func (h *resetHarness) runResetOf(t *testing.T, document string) error {
	t.Helper()
	return h.runResetWith(t, document, nil)
}

func (h *resetHarness) runResetWith(t *testing.T, document string, input map[string]any) error {
	t.Helper()
	return h.runResetWf(t, compile(t, document), input)
}

func (h *resetHarness) runResetWf(t *testing.T, wf *orkstackv1.Orkflow, input map[string]any) error {
	t.Helper()
	plan := defaultPlan()
	plan.CommitRoot = "mem://commits"
	plan.Cache = &engine.CachePlan{MaxTTLSeconds: 604800}
	plan.EachLines = engine.DefaultEachLinesPolicy()
	plan.RunTimeout = h.runTimeout
	plan.Children, plan.Identity = h.children, h.identity
	if h.adjust != nil {
		h.adjust(&plan)
	}
	h.env.ExecuteWorkflow("ResetRunWorkflow", "ork-reset-1", wf, payload(t, input), plan, (*orkstackv1.RunContinuation)(nil))
	if !h.env.IsWorkflowCompleted() {
		t.Fatal("the reset run did not complete")
	}
	return h.env.GetWorkflowError()
}

// A cluster reset made by hand carries no plan key: the run carries on as a
// reset run always has, and no plan is loaded.
func TestResetRun_AResetByHandIsNoResume(t *testing.T) {
	h := newResetHarness(t)
	h.facts = engine.ResetFacts{Reason: "reset by an operator"}
	must.OKf(t, h.runReset(t), "a hand reset run")
	if n := h.planCalls.Load(); n != 0 {
		t.Fatalf("a hand reset loaded a plan %d times", n)
	}
}

// A reason that claims to be a plan key and does not parse never reads as
// a reset by hand: the run ends RESUME_PLAN_INVALID.
func TestResetRun_AMalformedPlanKeyEndsTheRunInvalid(t *testing.T) {
	h := newResetHarness(t)
	h.facts = engine.ResetFacts{Reason: "ork-resume:v9:42.000:" + strings.Repeat("ab", 32)}
	err := h.runReset(t)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanInvalid {
		t.Fatalf("error = %v, want RESUME_PLAN_INVALID", err)
	}
	if n := h.planCalls.Load(); n != 0 {
		t.Fatalf("a malformed key loaded a plan %d times", n)
	}
}

func TestResetRun_AnUnreadableResetEndsTheRunUnreadable(t *testing.T) {
	h := newResetHarness(t)
	h.factsErr = temporal.NewNonRetryableApplicationError("history gone", engine.ReasonResumePlanUnreadable, nil)
	err := h.runReset(t)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanUnreadable {
		t.Fatalf("error = %v, want RESUME_PLAN_UNREADABLE", err)
	}
}

// A plan the store refuses ends the run invalid, after its key was read.
func TestResetRun_APlanThatCannotBeVerifiedEndsTheRunInvalid(t *testing.T) {
	h := newResetHarness(t)
	h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 42, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}
	err := h.runReset(t)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanInvalid || h.planCalls.Load() != 1 {
		t.Fatalf("error = %v after %d plan loads, want RESUME_PLAN_INVALID after one", err, h.planCalls.Load())
	}
}

// A plan that cannot be run ends the run FAILED at the key's sequence from
// its base's own last snapshot (R4-1): its rows read exactly as the base
// ended, and only the ending is new.
func TestResetRun_APlanThatCannotBeRunEndsFromTheBasesRows(t *testing.T) {
	h := newResetHarness(t)
	wf := compile(t, resumeHolderDocument)
	base := &orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_FAILED,
		Error:    &orkstackv1.Error{Code: "RUN_FAILED", Message: "build failed"},
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "build", Status: orkstackv1.Status_STATUS_FAILED, Attempt: 3}}}
	data, err := proto.Marshal(base)
	must.OK(t, err)
	_, err = h.snapshots.WriteSnapshot(context.Background(), wf.GetNamespace(), "ork-reset-1", 41, data)
	must.OK(t, err)
	h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 42, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}

	err = h.runReset(t)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanInvalid {
		t.Fatalf("error = %v, want RESUME_PLAN_INVALID", err)
	}
	raw, ok := h.snapshots.get(fmt.Sprintf("memory://snapshots/%s/ork-reset-1/42.pb", wf.GetNamespace()))
	if !ok {
		t.Fatalf("no ending at the key's sequence 42; stored: %v", h.snapshots.keys())
	}
	ended := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(raw, ended))
	if ended.GetStatus() != orkstackv1.Status_STATUS_FAILED || ended.GetError().GetCode() != engine.ReasonResumePlanInvalid {
		t.Fatalf("ending = %v %v, want FAILED RESUME_PLAN_INVALID", ended.GetStatus(), ended.GetError())
	}
	if !proto.Equal(&orkstackv1.Run{TaskRuns: ended.GetTaskRuns()}, &orkstackv1.Run{TaskRuns: base.GetTaskRuns()}) {
		t.Fatalf("rows = %v, want the base's %v", ended.GetTaskRuns(), base.GetTaskRuns())
	}
	if _, ok := h.snapshots.get(fmt.Sprintf("memory://snapshots/%s/ork-reset-1/3.pb", wf.GetNamespace())); ok {
		t.Fatal("the reset run wrote a snapshot at sequence 3, which the base had already used")
	}
}

// TestResetRun_AnEndingHoldsTheRunsOwnInput (E150): a reset run whose plan
// cannot be run ends with its base's rows, and with the input of its own start
// where the base's ending holds none (an archive that could not keep it), so
// the run is never read as one started from nothing.
func TestResetRun_AnEndingHoldsTheRunsOwnInput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input map[string]any
	}{{"an input", map[string]any{"env": "prod", "region": "eu", "n": 3}}, {"an empty input", nil}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newResetHarness(t)
			wf := compile(t, resumeHolderDocument)
			base, err := proto.Marshal(&orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_FAILED,
				TaskRuns: []*orkstackv1.TaskRun{{TaskId: "build", Status: orkstackv1.Status_STATUS_FAILED}}})
			must.OK(t, err)
			_, err = h.snapshots.WriteSnapshot(context.Background(), wf.GetNamespace(), "ork-reset-1", 41, base)
			must.OK(t, err)
			h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 42, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}
			if err := h.runResetWith(t, resumeHolderDocument, tc.input); err == nil {
				t.Fatal("a plan that cannot be run ran")
			}
			raw, ok := h.snapshots.get(fmt.Sprintf("memory://snapshots/%s/ork-reset-1/42.pb", wf.GetNamespace()))
			if !ok {
				t.Fatalf("no ending at 42; stored: %v", h.snapshots.keys())
			}
			ended := &orkstackv1.Run{}
			must.OK(t, proto.Unmarshal(raw, ended))
			if want := payload(t, tc.input); ended.GetInput() == nil || !proto.Equal(ended.GetInput(), want) {
				t.Fatalf("the ending's input = %v, want the run's own %v", ended.GetInput(), want)
			}
		})
	}
}

const resumeTwoTaskDocument = `
apiVersion: orkstack/v1
kind: Orkflow
name: resume_two
tasks:
  - id: build
    uses: shell
    with: {op: exec, command: "echo build"}
  - id: deploy
    uses: shell
    needs: [build]
    with: {op: exec, command: "echo deploy"}
`

func testReadback() *orkstackv1.ResumeReadback {
	return &orkstackv1.ResumeReadback{
		Deadline: durationpb.New(10 * 60e9), Budget: 128 << 10, MaxEntries: 128, Concurrency: 16,
		GetTimeout: durationpb.New(10e9), GetTries: 3, CallTimeout: durationpb.New(90e9),
		RetryInitial: durationpb.New(1e9), RetryCoefficient: 2, CallsPerTask: 4,
	}
}

func keptUnit(task string) engine.ResumeUnitPlan {
	return engine.ResumeUnitPlan{Task: task, Item: -1, Disposition: orkstackv1.ResumeDisposition_RESUME_DISPOSITION_ADOPT, EncodedSize: 512}
}

func rerunUnit(task string) engine.ResumeUnitPlan {
	return engine.ResumeUnitPlan{Task: task, Item: -1, Disposition: orkstackv1.ResumeDisposition_RESUME_DISPOSITION_RERUN}
}

// pack gives the harness's plan these units of document.
func (h *resetHarness) pack(t *testing.T, document string, units ...engine.ResumeUnitPlan) {
	t.Helper()
	h.packOf(t, compile(t, document), units...)
}

func (h *resetHarness) packOf(t *testing.T, wf *orkstackv1.Orkflow, units ...engine.ResumeUnitPlan) {
	t.Helper()
	must.OK(t, engine.EncodeResumeUnits(wf, h.plan.Block, units, h.carried))
}

// keepBuildRerunDeploy is the plan of a run whose build succeeded and whose
// deploy failed: build kept, deploy run again under scope 42.
func (h *resetHarness) keepBuildRerunDeploy(t *testing.T, commitBuild bool) {
	t.Helper()
	wf := compile(t, resumeTwoTaskDocument)
	h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 42, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}
	h.plan = &orkstackv1.ResumePlanRecord{
		RunId: "ork-reset-1", Scope: 42, BaseTerminalSequence: 41, Principal: "ops@example.com", Reason: "flaky network",
		Block: &orkstackv1.ResumeBlock{
			SeqBase: 42, Scope: 42, Action: orkstackv1.ResumeAction_RESUME_ACTION_RESUME,
			Readback: testReadback(),
		},
	}
	h.pack(t, resumeTwoTaskDocument, keptUnit("build"), rerunUnit("deploy"))
	if !commitBuild {
		return
	}
	identity, err := engine.ExpectedCommitIdentity(wf, "ork-reset-1", wf.GetTasks()[0], -1, 0)
	must.OK(t, err)
	_, err = h.commits.Create(context.Background(), "mem://commits/"+identity.Key, &orkstackv1.ActivityCommit{
		SchemaVersion: artifacts.CommitSchemaVersion, Namespace: identity.Namespace, RunId: identity.RunID, TaskId: "build",
		OrkflowDefinitionDigest: identity.DefinitionDigest, IdempotencyKey: identity.IdempotencyKey,
		Image: wf.GetTasks()[0].GetImage(), Attempt: 2, OrkerId: "orker-a",
	})
	must.OK(t, err)
}

// A resume keeps what succeeded and runs only what must run again: build is
// read back from its commit and never dispatched, and deploy runs again
// under the resume's own key (E85 §5.3, steps 1–3 and 5).
func TestResetRun_KeepsWhatSucceededAndRunsTheRestAgain(t *testing.T) {
	h := newResetHarness(t)
	h.keepBuildRerunDeploy(t, true)
	must.OKf(t, h.runResetOf(t, resumeTwoTaskDocument), "the resumed run")
	if calls := h.taskCalls("build"); len(calls) != 0 {
		t.Fatalf("the kept task ran again %d times", len(calls))
	}
	deploys := h.taskCalls("deploy")
	if len(deploys) != 1 || deploys[0].GetIdempotencyKey() != "default/ork-reset-1/deploy@r42" ||
		!strings.Contains(deploys[0].GetCommitUri(), "/deploy/r00000000000000000042/commit.json") {
		t.Fatalf("deploy dispatched as %v, want once under scope 42", deploys)
	}
	run, ok := h.store.Get("ork-reset-1")
	if !ok || run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("run = %v, want SUCCEEDED", run.GetStatus())
	}
	for _, row := range run.GetTaskRuns() {
		// What tells a resumed run's ending from its first one (ork.run.resumption).
		if row.GetResumeDisposition() == orkstackv1.ResumeDisposition_RESUME_DISPOSITION_UNSPECIFIED {
			t.Errorf("row %s of the resumed run's ending has no disposition", row.GetTaskId())
		}
		if row.GetTaskId() == "build" && (!row.GetAdopted() || row.GetAttempt() != 2 || row.GetOrkerId() != "orker-a") {
			t.Fatalf("build row = %v, want the committing attempt's, adopted", row)
		}
	}
	var resumed, kept *orkstackv1.Event
	for _, e := range h.bus.Events("ork-reset-1", 0) {
		switch e.GetType() {
		case orkstackv1.EventType_EVENT_TYPE_RUN_RESUMED:
			resumed = e
		case orkstackv1.EventType_EVENT_TYPE_RUN_RESULTS_KEPT:
			kept = e
		}
	}
	if resumed.GetSequence() != 42 || resumed.GetResumed().GetPrincipal() != "ops@example.com" || resumed.GetResumed().GetKeptCount() != 1 ||
		resumed.GetResumed().GetRerunCount() != 1 || resumed.GetResumed().GetResumedAfterSequence() != 41 {
		t.Fatalf("RUN_RESUMED = %v, want at 42 with the plan's account", resumed)
	}
	if kept.GetSequence() != 43 || kept.GetResultsKept().GetKeptCount() != 1 {
		t.Fatalf("RUN_RESULTS_KEPT = %v, want at 43 with one result kept", kept)
	}
}

// recordBuild is keepBuildRerunDeploy for a run whose results the engine
// records: build's record, as edit leaves it, at its attested key or where
// place says.
func (h *resetHarness) recordBuild(t *testing.T, edit func(*orkstackv1.ActivityCommit), place func(uri string) string) string {
	t.Helper()
	h.identity = recordedPlan().Identity
	h.keepBuildRerunDeploy(t, false)
	wf := compile(t, resumeTwoTaskDocument)
	identity, err := engine.ExpectedCommitIdentity(wf, "ork-reset-1", wf.GetTasks()[0], -1, 0)
	must.OK(t, err)
	uri, err := artifacts.AttestedCommitURI("mem://commits/" + identity.Key)
	must.OK(t, err)
	c := &orkstackv1.ActivityCommit{
		SchemaVersion: artifacts.CommitSchemaVersion, Namespace: identity.Namespace, RunId: identity.RunID, TaskId: "build",
		OrkflowDefinitionDigest: identity.DefinitionDigest, IdempotencyKey: identity.IdempotencyKey,
		Image: wf.GetTasks()[0].GetImage(), Attempt: 2, OrkerId: "orker-a", Recorded: &orkstackv1.CommitRecording{Pool: "main"},
	}
	if edit != nil {
		edit(c)
	}
	doc, err := artifacts.MarshalCommit(c)
	must.OK(t, err)
	if place == nil {
		place = func(uri string) string { return uri }
	}
	h.commits.PutRaw(place(uri), doc)
	return uri
}

// A resumed run whose results the engine records keeps what its records say
// and names the resume to whoever asks for an attempt it dispatches: build is
// read back from its record, deploy is dispatched under the scope with that
// record's own uri, and nothing under metadata/commits/ counts.
func TestResetRun_ARecordedRunKeepsItsRecordsAndNamesItsScope(t *testing.T) {
	h := newResetHarness(t)
	uri := h.recordBuild(t, nil, nil)
	must.OKf(t, h.runResetOf(t, resumeTwoTaskDocument), "the resumed run")
	if calls := h.taskCalls("build"); len(calls) != 0 {
		t.Fatalf("the kept task ran again %d times", len(calls))
	}
	deploys := h.taskCalls("deploy")
	if len(deploys) != 1 {
		t.Fatalf("deploy dispatched %d times, want once", len(deploys))
	}
	d := deploys[0]
	if d.GetIdentity().GetResumeScope() != 42 || d.GetIdentity().GetRootScope() != 0 || d.GetIdempotencyKey() != "default/ork-reset-1/deploy@r42" {
		t.Fatalf("deploy's identity = %v, key %q; want scope 42", d.GetIdentity(), d.GetIdempotencyKey())
	}
	if len(d.GetUpstream()) != 1 || d.GetUpstream()[0].GetCommitUri() != uri {
		t.Fatalf("deploy's upstream = %v, want build's record %s", d.GetUpstream(), uri)
	}
	run, _ := h.store.Get("ork-reset-1")
	for _, row := range run.GetTaskRuns() {
		if row.GetTaskId() == "build" && row.GetCommit().GetUri() != uri {
			t.Fatalf("build's commit = %v, want its record %s", row.GetCommit(), uri)
		}
	}
}

// A recorded run's result is kept only from its engine's record: a commit
// where an Orker writes is no result, and a record with no engine's recording
// is not its own. Nothing runs again.
func TestResetRun_ARecordedRunKeepsNothingElse(t *testing.T) {
	for name, tc := range map[string]struct {
		edit   func(*orkstackv1.ActivityCommit)
		place  func(string) string
		reason string
	}{
		"a commit an Orker wrote": {nil, func(uri string) string {
			return strings.Replace(uri, artifacts.AttestedPrefix, artifacts.CommitPrefix, 1)
		}, "COMMIT_MISSING"},
		"a record with no recording": {func(c *orkstackv1.ActivityCommit) { c.Recorded = nil }, nil, "COMMIT_IDENTITY_MISMATCH"},
		"another scope's record": {nil, func(uri string) string {
			return strings.Replace(uri, "/commit.json", "/r00000000000000000007/commit.json", 1)
		}, "COMMIT_MISSING"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newResetHarness(t)
			h.recordBuild(t, tc.edit, tc.place)
			if err := h.runResetOf(t, resumeTwoTaskDocument); err == nil {
				t.Fatal("the run succeeded without its kept record")
			}
			if n := len(h.taskCalls("deploy")) + len(h.taskCalls("build")); n != 0 {
				t.Fatalf("%d tasks ran", n)
			}
			run, _ := h.store.Get("ork-reset-1")
			for _, row := range run.GetTaskRuns() {
				if row.GetTaskId() == "build" && row.GetError().GetCode() != tc.reason {
					t.Fatalf("build row = %v, want %s", row.GetError(), tc.reason)
				}
			}
		})
	}
}

// A kept result that is gone fails its task with its reason, and nothing
// runs again: the run ends FAILED, and can be resumed.
func TestResetRun_AKeptResultThatIsGoneFailsBeforeAnythingRunsAgain(t *testing.T) {
	h := newResetHarness(t)
	h.keepBuildRerunDeploy(t, false)
	if err := h.runResetOf(t, resumeTwoTaskDocument); err == nil {
		t.Fatal("the run succeeded without its kept result")
	}
	if calls := h.taskCalls("deploy"); len(calls) != 0 {
		t.Fatalf("deploy ran %d times although build could not be read back", len(calls))
	}
	run, _ := h.store.Get("ork-reset-1")
	if m := run.GetError().GetMessage(); m == "" || strings.Contains(m, "scheduledEventID") || strings.Contains(m, "activity error") {
		t.Errorf("the run's message %q names how the result was read, not what happened", m)
	}
	for _, row := range run.GetTaskRuns() {
		if row.GetTaskId() == "build" && (row.GetStatus() != orkstackv1.Status_STATUS_FAILED || row.GetError().GetCode() != "COMMIT_MISSING" ||
			row.GetError().GetCategory() != orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR) {
			t.Fatalf("build row = %v %v, want FAILED COMMIT_MISSING, an infrastructure error", row.GetStatus(), row.GetError())
		}
		// What tells the next resume to check the result again.
		if row.GetTaskId() == "build" && row.GetResumeDisposition() != orkstackv1.ResumeDisposition_RESUME_DISPOSITION_ADOPT {
			t.Fatalf("build row = %v, want still to be kept", row.GetResumeDisposition())
		}
	}
}

// A block that says nothing of a task is not carried out: that task would run
// again under its first run's key.
func TestResetRun_APlanThatLeavesATaskOutIsNotRun(t *testing.T) {
	for name, units := range map[string][]byte{
		"a task left out": packedUnits(t, &orkstackv1.ResumeUnits{RunLengths: []int32{1}, RunEpochs: []int32{0},
			RunDispositions: []orkstackv1.ResumeDisposition{orkstackv1.ResumeDisposition_RESUME_DISPOSITION_RERUN}}),
		"no unit at all": nil,
	} {
		t.Run(name, func(t *testing.T) {
			h := newResetHarness(t)
			h.keepBuildRerunDeploy(t, true)
			h.plan.Block.Units = units
			err := h.runResetOf(t, resumeTwoTaskDocument)
			var app *temporal.ApplicationError
			if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanInvalid {
				t.Fatalf("error = %v, want RESUME_PLAN_INVALID", err)
			}
			if n := len(h.taskCalls("deploy")) + len(h.taskCalls("build")); n != 0 {
				t.Fatalf("%d tasks ran", n)
			}
		})
	}
}

func packedUnits(t *testing.T, u *orkstackv1.ResumeUnits) []byte {
	t.Helper()
	raw, err := proto.Marshal(u)
	must.OK(t, err)
	return raw
}

// A key whose scope is not above this run's events is no seq_base of its
// base (a stale plan, or a reason shaped like a key): the run fails with no
// event, never at a sequence already used.
func TestResetRun_AScopeAtOrBelowTheRunsEventsWritesNoEnding(t *testing.T) {
	h := newResetHarness(t)
	h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 2, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}
	err := h.runReset(t)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanInvalid {
		t.Fatalf("error = %v, want RESUME_PLAN_INVALID", err)
	}
	for _, e := range h.bus.Events("ork-reset-1", 0) {
		if e.GetType() == orkstackv1.EventType_EVENT_TYPE_RUN_FAILED {
			t.Fatalf("a RUN_FAILED at %d was published for a scope inside the run's own events", e.GetSequence())
		}
	}
}

// An ending never takes a sequence another execution already wrote: a
// snapshot already at the key's scope means a later resume used it.
func TestResetRun_AnEndingNeverOverwritesASnapshot(t *testing.T) {
	h := newResetHarness(t)
	wf := compile(t, resumeHolderDocument)
	base, _ := proto.Marshal(&orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_FAILED})
	later, _ := proto.Marshal(&orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_RUNNING, Error: &orkstackv1.Error{Code: "LATER"}})
	ctx := context.Background()
	_, err := h.snapshots.WriteSnapshot(ctx, wf.GetNamespace(), "ork-reset-1", 41, base)
	must.OK(t, err)
	_, err = h.snapshots.WriteSnapshot(ctx, wf.GetNamespace(), "ork-reset-1", 42, later)
	must.OK(t, err)
	h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 42, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}
	if err := h.runReset(t); err == nil {
		t.Fatal("the run did not fail")
	}
	raw, _ := h.snapshots.get(fmt.Sprintf("memory://snapshots/%s/ork-reset-1/42.pb", wf.GetNamespace()))
	got := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(raw, got))
	if got.GetError().GetCode() != "LATER" {
		t.Fatalf("the snapshot at 42 was overwritten: %v", got.GetError())
	}
}

const resumeHandlerDocument = `
apiVersion: orkstack/v1
kind: Orkflow
name: resume_handler
tasks:
  - id: build
    uses: shell
    with: {op: exec, command: "echo build"}
  - id: deploy
    uses: shell
    needs: [build]
    with: {op: exec, command: "echo deploy"}
  - id: notify
    uses: shell
    needs: [deploy]
    join: any_failed
    with: {op: exec, command: "echo notify"}
`

// A resumed run that fails while it reads its kept results back has run
// nothing again and starts nothing: not even a failure handler (§4.3), and
// its unread rows end CANCELED RESUME_NOT_READ_BACK, still reading back.
func TestResetRun_AReadBackFailureStartsNoFailureHandler(t *testing.T) {
	h := newResetHarness(t)
	h.resume(t, resumeHandlerDocument, []string{"build"}, keptUnit("build"), rerunUnit("deploy"), keptUnit("notify"))
	if err := h.runResetOf(t, resumeHandlerDocument); err == nil {
		t.Fatal("the run succeeded without its kept results")
	}
	if n := len(h.taskCalls("notify")) + len(h.taskCalls("deploy")); n != 0 {
		t.Fatalf("%d tasks ran during a failed read-back", n)
	}
	run, _ := h.store.Get("ork-reset-1")
	for _, row := range run.GetTaskRuns() {
		if row.GetTaskId() == "notify" && (row.GetStatus() != orkstackv1.Status_STATUS_CANCELED ||
			row.GetError().GetCode() != "RESUME_NOT_READ_BACK" || !row.GetReadingBack()) {
			t.Fatalf("notify row = %v %v reading_back=%v, want CANCELED RESUME_NOT_READ_BACK, still reading back",
				row.GetStatus(), row.GetError(), row.GetReadingBack())
		}
	}
}

// The last kept row failing its read-back starts no failure handler either:
// what decides is that the run has not left its plan yet, not whether a row
// is still reading back.
func TestResetRun_TheLastKeptRowFailingStartsNoFailureHandler(t *testing.T) {
	h := newResetHarness(t)
	h.keepBuildRerunDeploy(t, false)
	h.pack(t, resumeHandlerDocument, keptUnit("build"), rerunUnit("deploy"), rerunUnit("notify"))
	if err := h.runResetOf(t, resumeHandlerDocument); err == nil {
		t.Fatal("the run succeeded without its kept result")
	}
	if n := len(h.taskCalls("notify")) + len(h.taskCalls("deploy")); n != 0 {
		t.Fatalf("%d tasks ran after the only kept row failed its read-back", n)
	}
}

// A retried ending whose first write landed finds its own bytes there and
// completes: the run ends with its event, not with none.
func TestResetRun_ARetriedEndingFindsItsOwnSnapshot(t *testing.T) {
	h := newResetHarness(t)
	wf := compile(t, resumeHolderDocument)
	base, _ := proto.Marshal(&orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_FAILED})
	ctx := context.Background()
	_, err := h.snapshots.WriteSnapshot(ctx, wf.GetNamespace(), "ork-reset-1", 41, base)
	must.OK(t, err)
	acts := engine.NewSnapshotActivities(h.snapshots)
	in := engine.ResumeEndingInput{Namespace: wf.GetNamespace(), RunID: "ork-reset-1", From: 41, To: 42,
		Code: engine.ReasonResumePlanInvalid, Message: "no such plan"}
	first, err := acts.WriteResumeEnding(ctx, in)
	must.OK(t, err)
	again, err := acts.WriteResumeEnding(ctx, in)
	if err != nil || again != first {
		t.Fatalf("the retried ending = %q, %v; want its own %q", again, err, first)
	}
	in.Message = "another ending"
	if _, err := acts.WriteResumeEnding(ctx, in); err == nil {
		t.Fatal("another ending at the same sequence was accepted")
	}
}

// TestResetRun_AnUnendedBaseEndsFromItsArchivedEnding (E85-14, E85-W): a base
// that closed failed with no ending of its own has no terminal snapshot; the
// ending a resume set aside is in the archive, built from its history, and a
// reset run whose plan cannot be run ends with that ending's rows. With
// neither, it ends with no event, as before.
func TestResetRun_AnUnendedBaseEndsFromItsArchivedEnding(t *testing.T) {
	h := newResetHarness(t)
	wf := compile(t, resumeHolderDocument)
	ctx := context.Background()
	// Its last snapshot is of an earlier, running state.
	running, _ := proto.Marshal(&orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_RUNNING})
	_, err := h.snapshots.WriteSnapshot(ctx, wf.GetNamespace(), "ork-reset-1", 40, running)
	must.OK(t, err)
	in := engine.ResumeEndingInput{Namespace: wf.GetNamespace(), RunID: "ork-reset-1", From: 41, To: 42,
		Code: engine.ReasonResumePlanInvalid, Message: "no such plan"}
	if _, err := engine.NewSnapshotActivities(h.snapshots).WriteResumeEnding(ctx, in); err == nil {
		t.Fatal("an ending was written with no ending to write it from")
	}
	store, err := artifacts.NewLocalRunArchive(t.TempDir())
	must.OK(t, err)
	t.Cleanup(func() { _ = store.Close() })
	archive := engine.NewRunArchiver(store)
	ended := &orkstackv1.Run{Id: "ork-reset-1", OrkflowName: "wf", Status: orkstackv1.Status_STATUS_FAILED,
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "deploy", Status: orkstackv1.Status_STATUS_RUNNING, PendingReason: engine.StoppedAtRunEnd}}}
	must.OK(t, archive.ArchiveEnding(ctx, ended, 0, []*orkstackv1.Event{{RunId: "ork-reset-1", Sequence: 41,
		Type: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED}}))
	acts := engine.NewSnapshotActivities(h.snapshots).WithArchivedEndings(archive)
	uri, err := acts.WriteResumeEnding(ctx, in)
	must.OK(t, err)
	data, err := h.snapshots.ReadSnapshot(ctx, uri)
	must.OK(t, err)
	got := &orkstackv1.Run{}
	must.OK(t, proto.Unmarshal(data, got))
	if got.GetError().GetCode() != engine.ReasonResumePlanInvalid || len(got.GetTaskRuns()) != 1 ||
		got.GetTaskRuns()[0].GetPendingReason() != engine.StoppedAtRunEnd {
		t.Fatalf("ending = %v, want the archived ending's rows with this run's reason", got)
	}
}

// unreadableAfterWrite is a snapshot store whose reads of one sequence fail.
type unreadableAfterWrite struct {
	*testSnapshotStore
	err error
	at  string
}

func (s unreadableAfterWrite) ReadSnapshot(ctx context.Context, uri string) ([]byte, error) {
	if strings.HasSuffix(uri, s.at) {
		return nil, s.err
	}
	return s.testSnapshotStore.ReadSnapshot(ctx, uri)
}

func (s unreadableAfterWrite) ReadSnapshotVersion(ctx context.Context, uri string) ([]byte, string, error) {
	if strings.HasSuffix(uri, s.at) {
		return nil, "", s.err
	}
	return s.testSnapshotStore.ReadSnapshotVersion(ctx, uri)
}

// A snapshot already at the ending's sequence that cannot be READ is not a
// different ending: it is a read that failed, which is retried (or, for a
// stored object over its ceiling, fails with that said), never reported as
// the run's ending being no longer its last.
func TestResetRun_AnExistingEndingThatCannotBeReadIsNotAConflict(t *testing.T) {
	for name, readErr := range map[string]error{
		"a store that is down": errors.New("bucket unavailable"),
		"an object too large":  fmt.Errorf("read: %w", artifacts.ErrObjectTooLarge),
	} {
		t.Run(name, func(t *testing.T) {
			h := newResetHarness(t)
			wf := compile(t, resumeHolderDocument)
			base, _ := proto.Marshal(&orkstackv1.Run{Id: "ork-reset-1", Status: orkstackv1.Status_STATUS_FAILED})
			ctx := context.Background()
			_, err := h.snapshots.WriteSnapshot(ctx, wf.GetNamespace(), "ork-reset-1", 41, base)
			must.OK(t, err)
			in := engine.ResumeEndingInput{Namespace: wf.GetNamespace(), RunID: "ork-reset-1", From: 41, To: 42,
				Code: engine.ReasonResumePlanInvalid, Message: "no such plan"}
			_, err = engine.NewSnapshotActivities(h.snapshots).WriteResumeEnding(ctx, in)
			must.OK(t, err)
			acts := engine.NewSnapshotActivities(unreadableAfterWrite{h.snapshots, readErr, "/42.pb"})
			_, err = acts.WriteResumeEnding(ctx, in)
			var app *temporal.ApplicationError
			if err == nil || (errors.As(err, &app) && app.Type() == engine.ReasonResumePlanInvalid) {
				t.Fatalf("an unreadable existing ending = %v; want a read failure, not a conflict", err)
			}
			// A store that is down is retried; an object too large is not: it
			// reads the same every time.
			tooLarge := errors.Is(readErr, artifacts.ErrObjectTooLarge)
			if retryable := !(errors.As(err, &app) && app.NonRetryable()); retryable == tooLarge {
				t.Fatalf("an unreadable existing ending = %v (retryable %v); too large is %v", err, retryable, tooLarge)
			}
			if !errors.Is(err, readErr) {
				t.Fatalf("the read failure is lost: %v", err)
			}
		})
	}
}
