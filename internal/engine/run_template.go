package engine

import (
	"encoding/json/v2"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// .run as the engine renders it (docs/DSL.md, "The run and the task"): in a
// condition, a composed task's with: and an Orkflow's outputs:. Every value
// comes from the replay-pinned plan and the run's recorded state, never the
// run-context object, so it is deterministic; it holds what task.json's run
// holds for the same run (internal/orker/run_context.go), spelled with the
// same keys. A run inside an Orkflow another namespace shared reads its
// root's origin without the principal and reference (RunPlan.RunContextShared),
// as the Orker's view does.

type templateOrkflow struct {
	Name             string `json:"name"`
	Version          string `json:"version"`
	DefinitionDigest string `json:"definitionDigest"`
}

type templateOrigin struct {
	Kind              string                            `json:"kind"`
	ID                string                            `json:"id,omitzero"`
	Reference         string                            `json:"reference,omitzero"`
	Description       string                            `json:"description,omitzero"`
	Principal         string                            `json:"principal,omitzero"`
	PrincipalVerified bool                              `json:"principalVerified,omitzero"`
	Schedule          *artifacts.RunContextScheduleFire `json:"schedule,omitzero"`
}

type templateParent struct {
	RunID   string          `json:"runId"`
	TaskID  string          `json:"taskId"`
	Orkflow templateOrkflow `json:"orkflow"`
}

type templateRoot struct {
	RunID   string          `json:"runId"`
	Orkflow templateOrkflow `json:"orkflow"`
	Origin  *templateOrigin `json:"origin,omitzero"`
}

type templateRun struct {
	ID        string          `json:"id"`
	Namespace string          `json:"namespace"`
	Orkflow   templateOrkflow `json:"orkflow"`
	CreatedAt string          `json:"createdAt,omitzero"`
	StartedAt string          `json:"startedAt,omitzero"`
	Deadline  string          `json:"deadline,omitzero"`
	Origin    *templateOrigin `json:"origin,omitzero"`
	Parent    *templateParent `json:"parent,omitzero"`
	Root      *templateRoot   `json:"root,omitzero"`
}

// runTemplateData is .run, decoded as a template reads it. Pure.
func (s *runState) runTemplateData() (map[string]any, error) {
	raw, err := s.runTemplateJSON()
	if err != nil {
		return nil, err
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, fmt.Errorf("decode the run's template view: %w", err)
	}
	return dsl.RunTemplateView(decoded), nil
}

// conditionRunData is .run as a condition reads it.
func (s *runState) conditionRunData() (map[string]any, error) {
	run, err := s.runTemplateData()
	if err != nil {
		return nil, err
	}
	return dsl.ConditionRunView(run), nil
}

// runTemplateJSON is the run's template view as task.json spells it. Pure:
// stablejson writes its keys in one order.
func (s *runState) runTemplateJSON() (stablejson.RawJSON, error) {
	own := templateOrkflow{Name: s.wf.GetName(), Version: s.wf.GetVersion(), DefinitionDigest: s.wf.GetDefinitionDigest()}
	run := templateRun{
		ID:        s.runID,
		Namespace: artifacts.ResolveNamespace(s.wf.GetNamespace()),
		Orkflow:   own,
		CreatedAt: templateTime(s.createdAt),
		StartedAt: templateTime(s.startedAt),
	}
	if rt := s.runTimeout; rt != nil && !rt.deadline.IsZero() {
		run.Deadline = rt.deadline.UTC().Format(time.RFC3339Nano)
	}
	o := s.plan.Origin
	switch {
	case o == nil:
	case o.Kind == RunOriginKindParentRun:
		run.Origin = &templateOrigin{Kind: originWordOf(o.Kind), ID: o.ID}
		run.Parent = &templateParent{RunID: o.ID, TaskID: o.ParentTaskID, Orkflow: templateOrkflowOf(o.ParentOrkflow)}
		if o.RootRunID != "" {
			run.Root = &templateRoot{RunID: o.RootRunID, Orkflow: templateOrkflowOf(o.RootOrkflow),
				Origin: templateOriginOf(o.RootOrigin, s.plan.RunContextShared)}
		}
	default:
		run.Origin = templateOriginOf(o, false)
		run.Root = &templateRoot{RunID: s.runID, Orkflow: own, Origin: templateOriginOf(o, false)}
	}
	raw, err := stablejson.Marshal(run)
	if err != nil {
		return nil, fmt.Errorf("encode the run's template view: %w", err)
	}
	return raw, nil
}

func templateTime(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return ""
	}
	return ts.AsTime().UTC().Format(time.RFC3339Nano)
}

func templateOrkflowOf(r *OrkflowRefPlan) templateOrkflow {
	if r == nil {
		return templateOrkflow{}
	}
	return templateOrkflow{Name: r.Name, Version: r.Version, DefinitionDigest: r.Digest}
}

// templateOriginOf is o as task.json writes an origin; shared leaves out what
// a caller chose and who they are, as the run-context object's shared origin
// does.
func templateOriginOf(o *RunOrigin, shared bool) *templateOrigin {
	if o == nil {
		return nil
	}
	out := &templateOrigin{Kind: originWordOf(o.Kind), ID: o.ID, Description: o.Description,
		Schedule: artifacts.RunContextScheduleFireOf(o.Schedule.Proto())}
	if !shared {
		out.Reference, out.Principal, out.PrincipalVerified = o.Reference, o.Principal, o.PrincipalVerified
	}
	return out
}

// originWordOf is an origin kind as task.json writes it (TRIGGER, SCHEDULE).
func originWordOf(kind string) string {
	return strings.TrimPrefix(kind, "RUN_ORIGIN_KIND_")
}
