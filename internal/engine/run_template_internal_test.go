package engine

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
)

// scheduledOrigin is a SCHEDULE origin with a data interval and a caller's
// reference and principal.
func scheduledOrigin() *RunOrigin {
	nominal := time.Date(2026, 11, 11, 5, 0, 0, 0, time.UTC)
	return &RunOrigin{Kind: "RUN_ORIGIN_KIND_SCHEDULE", ID: "sch-1", Reference: "ref", Description: "nightly",
		Principal: "ci-bot", Schedule: &RunScheduleFirePlan{NominalTime: nominal, NominalTimeLocal: "2026-11-11T00:00:00-05:00",
			FiredAt: nominal.Add(401 * time.Millisecond), Kind: "SCHEDULE_FIRE_KIND_SCHEDULED", TimeZone: "America/New_York",
			DataInterval: &DataIntervalPlan{Start: nominal.Add(-24 * time.Hour), End: nominal,
				StartLocal: "2026-11-10T00:00:00-05:00", EndLocal: "2026-11-11T00:00:00-05:00",
				StartDate: "2026-11-10", EndDate: "2026-11-11"}}}
}

func templateState(origin *RunOrigin, shared bool) *runState {
	created := time.Date(2026, 11, 11, 5, 0, 0, 412_000_000, time.UTC)
	return &runState{
		runID:     "ork-run",
		wf:        &orkstackv1.Orkflow{Name: "load", Version: "7", DefinitionDigest: "sha256:abc", Namespace: "team"},
		plan:      RunPlan{Origin: origin, RunContextShared: shared},
		createdAt: timestamppb.New(created),
		startedAt: timestamppb.New(created.Add(128 * time.Millisecond)),
	}
}

// TestRunTemplateData_TopLevel: a top-level run's .run is its own origin,
// times and Orkflow, and it is its own root — the keys task.json writes.
func TestRunTemplateData_TopLevel(t *testing.T) {
	run, err := templateState(scheduledOrigin(), false).runTemplateData()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"id": "ork-run", "namespace": "team", "deadline": nil,
		"createdAt": "2026-11-11T05:00:00.412Z", "startedAt": "2026-11-11T05:00:00.54Z",
		"orkflow": map[string]any{"name": "load", "version": "7", "definitionDigest": "sha256:abc"},
		"parent":  nil,
	}
	for k, v := range want {
		if !reflect.DeepEqual(run[k], v) {
			t.Errorf(".run.%s = %#v, want %#v", k, run[k], v)
		}
	}
	origin := run["origin"].(map[string]any)
	if origin["kind"] != "SCHEDULE" || origin["reference"] != "ref" || origin["principal"] != "ci-bot" {
		t.Errorf(".run.origin = %v", origin)
	}
	interval := origin["schedule"].(map[string]any)["dataInterval"].(map[string]any)
	if interval["startDate"] != "2026-11-10" || interval["startUtc"] != "2026-11-10T05:00:00Z" {
		t.Errorf(".run.origin.schedule.dataInterval = %v", interval)
	}
	root := run["root"].(map[string]any)
	if root["runId"] != "ork-run" || !reflect.DeepEqual(root["origin"], origin) {
		t.Errorf(".run.root = %v; a top-level run is its own root", root)
	}
}

// TestRunTemplateData_SharedChildOmitsRootPrincipalAndReference: a child's
// .run names its parent and root, and a child inside a shared Orkflow reads
// the root's origin without what the root's caller chose or who they are.
func TestRunTemplateData_SharedChildOmitsRootPrincipalAndReference(t *testing.T) {
	child := func(shared bool) map[string]any {
		o := &RunOrigin{Kind: RunOriginKindParentRun, ID: "ork-parent", RootRunID: "ork-root", ParentTaskID: "publish",
			ParentOrkflow: &OrkflowRefPlan{Name: "p", Version: "1", Digest: "sha256:p"},
			RootOrkflow:   &OrkflowRefPlan{Name: "r", Version: "2", Digest: "sha256:r"},
			RootOrigin:    scheduledOrigin()}
		run, err := templateState(o, shared).runTemplateData()
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	run := child(false)
	if o := run["origin"].(map[string]any); o["kind"] != "PARENT_RUN" || o["id"] != "ork-parent" || o["reference"] != nil {
		t.Errorf(".run.origin = %v", o)
	}
	if p := run["parent"].(map[string]any); p["runId"] != "ork-parent" || p["taskId"] != "publish" {
		t.Errorf(".run.parent = %v", p)
	}
	root := run["root"].(map[string]any)
	if root["runId"] != "ork-root" || root["origin"].(map[string]any)["principal"] != "ci-bot" {
		t.Errorf(".run.root = %v", root)
	}
	shared := child(true)["root"].(map[string]any)["origin"].(map[string]any)
	if shared["principal"] != nil || shared["reference"] != nil || shared["principalVerified"] != nil {
		t.Errorf("a shared child read the root's principal or reference: %v", shared)
	}
	if shared["kind"] != "SCHEDULE" || shared["schedule"] == nil {
		t.Errorf("a shared child lost the root's kind or schedule fire: %v", shared)
	}
}

// TestEvaluateCondition_RunRoot: a condition branches on the run's origin
// kind and schedule fire, and its view holds nothing a caller chose, so no
// spelling reaches the reference.
func TestEvaluateCondition_RunRoot(t *testing.T) {
	s := templateState(scheduledOrigin(), false)
	run, err := s.conditionRunData()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		expr string
		want bool
	}{
		{`{{ eq .run.origin.kind "SCHEDULE" }}`, true},
		{`{{ eq .run.origin.kind "TRIGGER" }}`, false},
		{`{{ with .run.origin.schedule.dataInterval }}{{ eq .startDate "2026-11-10" }}{{ end }}`, true},
		{`{{ .run.origin.reference }}`, false},
		{`{{ with .run.origin }}{{ .reference }}{{ end }}`, false},
		{`{{ index .run "origin" "principal" }}`, false},
	} {
		got, err := evaluateCondition(tc.expr, nil, nil, run)
		if err != nil {
			t.Errorf("%s: %v", tc.expr, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %v, want %v", tc.expr, got, tc.want)
		}
	}
	// A plan has no run: the kind reads as absent, never an error.
	if got, err := evaluateCondition(`{{ eq .run.origin.kind "SCHEDULE" }}`, nil, nil, dsl.ConditionRunView(map[string]any{"origin": map[string]any{}})); err != nil || got {
		t.Errorf("a plan's condition on .run = %v, %v; want false, nil", got, err)
	}
}

// TestRenderComposedValues_RunRoot: a composed task's with: and outputs:
// read .run from the request, and a request without one names the missing
// key.
func TestRenderComposedValues_RunRoot(t *testing.T) {
	s := templateState(scheduledOrigin(), false)
	// outputs: are a map of strings, as the definition holds them.
	req, err := s.renderRequest("outputs", renderPrefixOutputs,
		map[string]string{"interval": "{{ .run.origin.schedule.dataInterval.startDate }}"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(req.Run) == 0 {
		t.Fatal("a render whose templates read .run carries no run")
	}
	out, err := (&ComposeActivities{}).RenderComposedValues(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != `{"interval":"2026-11-10"}` {
		t.Fatalf("rendered %s", out)
	}
	plain, err := s.renderRequest("outputs", renderPrefixOutputs, map[string]any{"v": "{{ .inputs.x }}"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(plain.Run) != 0 {
		t.Errorf("a render that does not read .run carries it: %s", plain.Run)
	}
	req.Run = nil
	if _, err := (&ComposeActivities{}).RenderComposedValues(context.Background(), req); err == nil ||
		!strings.Contains(err.Error(), "run") {
		t.Fatalf("a render without the run's view = %v; want a refusal naming it", err)
	}
}
