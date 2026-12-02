//go:build integration

package engine_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_TemplateRunRootsRender runs a scheduled run tree on a real
// Orker and Temporal, with its run-context object in the real store:
//   - a task's with: renders .run.origin.kind, the data interval and .task;
//   - a condition on .run.origin.schedule runs the task meant for an on-time
//     fire and skips the one meant for a fire by hand;
//   - a composed child inside a shared Orkflow reads its parent and the
//     root's schedule fire, and neither its with: (the Orker) nor its
//     outputs: (the engine) sees the root's principal or reference;
//   - the parent's outputs: render .run from the plan.
func TestIntegration_TemplateRunRootsRender(t *testing.T) {
	e := startEachE2E(t, true)
	runContexts, err := artifacts.NewRunContextStore(e.ctx, e.cfg)
	must.OKf(t, err, "open the run-context store")
	e.runContexts = runContexts
	e.startOrker("run-roots")
	image := &orkstackv1.ImageRef{Reference: e.alpine, Pinned: e.alpine}
	echoConfig := []string{"/bin/sh", "-c", `cat /orkstack/input/config.json > /orkstack/output/values.json`}
	plainTask := func(id, condition string, with map[string]any) *orkstackv1.Task {
		w, err := structpbStruct(with)
		must.OK(t, err)
		return &orkstackv1.Task{Id: id, Uses: e.alpine, Image: image, Command: echoConfig, With: w, Condition: condition,
			TimeoutSeconds: 120, Network: orkstackv1.NetworkMode_NETWORK_MODE_NONE,
			Retry: &orkstackv1.RetryPolicy{MaximumAttempts: 3, InitialIntervalSeconds: 1, BackoffCoefficient: 1}}
	}

	child := &orkstackv1.Orkflow{
		Name: "shared-leaf", Version: "0.1.0",
		Outputs: map[string]string{
			"who": "{{ with .run.root.origin.principal }}{{ . }}{{ else }}none{{ end }}",
		},
		Tasks: []*orkstackv1.Task{plainTask("leaf", "", map[string]any{
			"who":    "{{ with .run.root.origin.principal }}{{ . }}{{ else }}none{{ end }}",
			"ref":    "{{ with .run.root.origin.reference }}{{ . }}{{ else }}none{{ end }}",
			"via":    "{{ .run.parent.taskId }} {{ .run.origin.kind }}",
			"day":    "{{ .run.root.origin.schedule.dataInterval.startDate }}",
			"rootid": "{{ .run.root.runId }}",
		})},
	}
	stampDigest(t, child)
	parent := &orkstackv1.Orkflow{
		Name: "nightly-roots", Version: "0.1.0",
		Outputs: map[string]string{"kind": "{{ .run.origin.kind }} {{ .run.origin.schedule.dataInterval.endDate }}"},
		Tasks: []*orkstackv1.Task{
			plainTask("probe", "", map[string]any{
				"kind":     "{{ .run.origin.kind }}",
				"day":      "{{ .run.origin.schedule.dataInterval.startDate }}",
				"attempts": "{{ .task.ownAttempt }}/{{ .task.maxAttempts }}",
				"who":      "{{ .run.origin.principal | sh }}",
			}),
			plainTask("on-time", `{{ with .run.origin.schedule }}{{ eq .kind "SCHEDULED" }}{{ end }}`, map[string]any{"v": "x"}),
			plainTask("by-hand", `{{ with .run.origin.schedule }}{{ eq .kind "BY_HAND" }}{{ end }}`, map[string]any{"v": "x"}),
			{Id: "release", Uses: "orkflow:" + child.GetName() + "@" + child.GetVersion(), Needs: []string{"probe"},
				Orkflow: &orkstackv1.OrkflowRef{Name: child.GetName(), Version: child.GetVersion(),
					DefinitionDigest: child.GetDefinitionDigest()}},
		},
	}
	stampDigest(t, parent)

	// The run tree's object, as submit writes it (internal/api/run_context.go):
	// the root's origin, its shared form, and the shared child's entry.
	fire := &artifacts.RunContextScheduleFire{NominalTime: "2026-11-11T05:00:00Z",
		NominalTimeLocal: "2026-11-11T00:00:00-05:00", FiredAt: "2026-11-11T05:00:00.401Z", Kind: "SCHEDULED",
		TimeZone: "America/New_York", DataInterval: &artifacts.RunContextDataInterval{
			Start: "2026-11-10T00:00:00-05:00", End: "2026-11-11T00:00:00-05:00",
			StartUTC: "2026-11-10T05:00:00Z", EndUTC: "2026-11-11T05:00:00Z", StartDate: "2026-11-10", EndDate: "2026-11-11"}}
	origin := artifacts.RunContextOrigin{Kind: "RUN_ORIGIN_KIND_SCHEDULE", ID: "sch-roots", Reference: "ref-chosen",
		Description: "nightly", Principal: "ci-bot", Schedule: fire}
	zero := int32(0)
	obj := artifacts.RunContextObject{
		Root: artifacts.RunContextRoot{
			Orkflow:      artifacts.RunContextOrkflow{Name: parent.GetName(), Version: parent.GetVersion(), DefinitionDigest: parent.GetDefinitionDigest()},
			Origin:       origin,
			OriginShared: &artifacts.RunContextOrigin{Kind: origin.Kind, ID: origin.ID, Description: origin.Description, Schedule: fire},
		},
		Entries: []artifacts.RunContextEntry{{}, {Parent: &zero, ParentTaskID: "release", Shared: true,
			Orkflow: &artifacts.RunContextOrkflow{Name: child.GetName(), Version: child.GetVersion(), DefinitionDigest: child.GetDefinitionDigest()}}},
	}
	raw, sha, err := artifacts.EncodeRunContextObject(obj)
	must.OK(t, err)

	runID := fmt.Sprintf("ork-run-roots-%d", time.Now().UnixNano())
	must.OKf(t, runContexts.WriteRunContext(e.ctx, "default", runID, raw), "write the run's context")
	plan := e.plan()
	plan.RecordRootRun = true
	plan.RunContextSHA256, plan.RunContextMaxBytes = sha, engine.DefaultRunContextMaxBytes
	nominal := time.Date(2026, 11, 11, 5, 0, 0, 0, time.UTC)
	plan.Origin = &engine.RunOrigin{Kind: origin.Kind, ID: origin.ID, Reference: origin.Reference,
		Description: origin.Description, Principal: origin.Principal,
		Schedule: &engine.RunScheduleFirePlan{NominalTime: nominal, NominalTimeLocal: fire.NominalTimeLocal,
			FiredAt: nominal.Add(401 * time.Millisecond), Kind: "SCHEDULE_FIRE_KIND_SCHEDULED", TimeZone: fire.TimeZone,
			DataInterval: &engine.DataIntervalPlan{Start: nominal.Add(-24 * time.Hour), End: nominal,
				StartLocal: fire.DataInterval.Start, EndLocal: fire.DataInterval.End, StartDate: "2026-11-10", EndDate: "2026-11-11"}}}
	cp, err := engine.NewChildRunPlan(child, plan, false, false)
	must.OK(t, err)
	cp.RunID = runID + "-child"
	cp.Plan.RunContextIndex, cp.Plan.RunContextShared = 1, true
	plan.Children = map[string]*engine.ChildRunPlan{"release": cp}
	starter := engine.NewTemporalStarterWithOrkerQueue(e.temporal, e.runQueue, e.orkerQueue)
	must.OKf(t, starter.StartRun(e.ctx, runID, parent, nil, plan), "StartRun")

	run := e.wait(runID)
	if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("run = %v %v", run.GetStatus(), run.GetError())
	}
	childRun := e.wait(cp.RunID)
	if childRun.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("child = %v %v", childRun.GetStatus(), childRun.GetError())
	}

	probe := readValues(t, e, taskRunNamed(run, "probe").GetValuesRef())
	for _, want := range []string{`"kind": "SCHEDULE"`, `"day": "2026-11-10"`, `"attempts": "1/3"`, `"who": "'ci-bot'"`} {
		if !strings.Contains(probe, want) {
			t.Errorf("probe's config.json = %s, want %s", probe, want)
		}
	}
	if got := taskRunNamed(run, "on-time").GetStatus(); got != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Errorf("on-time = %v, want SUCCEEDED (its condition reads the fire's kind)", got)
	}
	if got := taskRunNamed(run, "by-hand").GetStatus(); got != orkstackv1.Status_STATUS_SKIPPED {
		t.Errorf("by-hand = %v, want SKIPPED", got)
	}
	leaf := readValues(t, e, taskRunNamed(childRun, "leaf").GetValuesRef())
	for _, want := range []string{`"who": "none"`, `"ref": "none"`, `"via": "release PARENT_RUN"`, `"day": "2026-11-10"`,
		`"rootid": "` + runID + `"`} {
		if !strings.Contains(leaf, want) {
			t.Errorf("the shared child's config.json = %s, want %s", leaf, want)
		}
	}
	if strings.Contains(leaf, "ci-bot") || strings.Contains(leaf, "ref-chosen") {
		t.Errorf("the shared child read the root's principal or reference: %s", leaf)
	}
	childOut := childRun.GetOutput().GetData().AsMap()
	if childOut["who"] != "none" {
		t.Errorf("the shared child's outputs = %v, want who=none", childOut)
	}
	if out := run.GetOutput().GetData().AsMap(); out["kind"] != "SCHEDULE 2026-11-11" {
		t.Errorf("the parent's outputs = %v, want kind=SCHEDULE 2026-11-11", out)
	}
	proof.Write(t, "engine", "template-run-roots.txt", []byte(fmt.Sprintf(
		"run=%s child=%s\nprobe=%s\nleaf=%s\nchild.outputs=%v\nparent.outputs=%v\non-time=%v by-hand=%v\n",
		runID, cp.RunID, probe, leaf, childOut, run.GetOutput().GetData().AsMap(),
		taskRunNamed(run, "on-time").GetStatus(), taskRunNamed(run, "by-hand").GetStatus())))
}
