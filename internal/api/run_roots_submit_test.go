package api_test

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// readsRunYAML is an Orkflow whose task "t" reads .run where: in its
// condition, its with:, or nowhere.
func readsRunYAML(where string) string {
	doc := `apiVersion: orkstack/v1
kind: Orkflow
name: roots
version: "1.0.0"
tasks:
  - id: t
    uses: shell
`
	switch where {
	case "condition":
		doc += "    condition: '{{ eq .run.origin.kind \"SCHEDULE\" }}'\n    with: { op: eval, command: [\"true\"] }\n"
	case "with":
		doc += "    with: { op: eval, command: [\"echo\", \"{{ .run.createdAt }}\"] }\n"
	default:
		doc += "    with: { op: eval, command: [\"true\"] }\n"
	}
	return doc
}

// TestSubmitRun_FleetCheckForRunTemplateRoots: a run whose engine-rendered
// templates read .run is refused while an engine process that could decide it
// cannot render them; one that reads .run only in a with: an Orker renders,
// or not at all, never asks.
func TestSubmitRun_FleetCheckForRunTemplateRoots(t *testing.T) {
	cases := []struct {
		where    string
		caps     *fakeCapabilities
		wantCode connect.Code
		asked    bool
	}{
		{where: "condition", caps: &fakeCapabilities{}, asked: true},
		{where: "condition", caps: &fakeCapabilities{lacking: []string{"1@h@ ork-caps="}}, asked: true,
			wantCode: connect.CodeFailedPrecondition},
		{where: "with", caps: &fakeCapabilities{lacking: []string{"a"}}},
		{where: "", caps: &fakeCapabilities{lacking: []string{"a"}}},
	}
	for _, c := range cases {
		t.Run(c.where, func(t *testing.T) {
			starter := &fakeStarter{}
			svc := timeoutService(t, starter, c.caps, 0)
			must.OK(t, applyDoc(t, svc, readsRunYAML(c.where)))
			err := submitName(svc, "roots")
			if c.wantCode == 0 {
				must.OKf(t, err, "submit")
			} else if connect.CodeOf(err) != c.wantCode ||
				!strings.Contains(err.Error(), "orkflow roots@1.0.0 reads .run in a condition") ||
				!strings.Contains(err.Error(), "cannot render the run's context in a template the engine renders") {
				t.Fatalf("submit = %v; want %s naming the capability", err, c.wantCode)
			}
			asked := false
			for _, q := range c.caps.asked {
				asked = asked || q == capabilityQuestion(engine.CapabilityRunTemplateRoots)
			}
			if asked != c.asked {
				t.Fatalf("asked for %s = %v, want %v (%v)", engine.CapabilityRunTemplateRoots, asked, c.asked, c.caps.asked)
			}
		})
	}
}

// TestValidateOrkflow_ReturnsContextWarnings: the run context's warnings
// reach ValidateOrkflow as warnings, never refusals.
func TestValidateOrkflow_ReturnsContextWarnings(t *testing.T) {
	svc := timeoutService(t, &fakeStarter{}, &fakeCapabilities{}, 0)
	doc := strings.Replace(readsRunYAML("with"), "    uses: shell\n", "    uses: shell\n    cache: { enabled: true }\n", 1)
	resp, err := svc.ValidateOrkflow(context.Background(), connect.NewRequest(&orkstackv1.ValidateOrkflowRequest{Yaml: doc}))
	must.OKf(t, err, "ValidateOrkflow")
	for _, issue := range resp.Msg.GetIssues() {
		if strings.Contains(issue.GetMessage(), "never hit") {
			if issue.GetSeverity() != orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING {
				t.Fatalf("the never-hits issue is not a warning: %v", issue)
			}
			return
		}
	}
	t.Fatalf("issues = %v; want the never-hits warning", resp.Msg.GetIssues())
}
