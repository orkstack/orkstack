package orker

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func withOf(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestExecute_WithRendersRunAndTaskRoots: a with: reads .run and .task, the
// values task.json holds, and a key that does not apply to the run is nil
// so {{ with }} skips it.
func TestExecute_WithRendersRunAndTaskRoots(t *testing.T) {
	h, sha, _ := runContextHarness(t, scheduledRunContextTree())
	in := testRunContextInput(0, "", "")
	in.RunContext.ObjectSha256 = sha
	in.With = withOf(t, map[string]any{
		"interval": "{{ .run.origin.schedule.dataInterval.startDate }}",
		"attempts": "{{ .task.ownAttempt }}/{{ .task.maxAttempts }}",
		"last":     "{{ eq .task.ownAttempt .task.maxAttempts }}",
		"first":    "{{ eq .task.attempt 1 }}",
		"parent":   "{{ with .run.parent }}{{ .runId }}{{ else }}top{{ end }}",
		"root":     "{{ .run.root.runId }} {{ .run.root.orkflow.name }}",
		"deadline": "{{ .run.deadline }}",
	})
	if _, err := h.dispatcher.Execute(context.Background(), in); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	got := h.runtime.config[0]
	want := map[string]any{
		"interval": "2026-11-10", "attempts": "2/3", "last": "false", "first": "true", "parent": "top",
		"root": in.GetRunId() + " load", "deadline": "2026-11-11T06:00:00.54Z",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("config.%s = %v, want %v", k, got[k], v)
		}
	}
}

// TestExecute_SharedChildWithSeesNoRootPrincipal: inside an Orkflow another
// namespace shared, .run.root.origin holds neither the principal nor the
// reference of whoever started the root.
func TestExecute_SharedChildWithSeesNoRootPrincipal(t *testing.T) {
	h, sha, _ := runContextHarness(t, testRunContextTree())
	in := testRunContextInput(2, "ork-mid", "ork-export-extract")
	in.RunContext.ObjectSha256 = sha
	in.With = withOf(t, map[string]any{
		"who": "{{ with .run.root.origin.principal }}{{ . }}{{ else }}none{{ end }}",
		"ref": "{{ with .run.root.origin.reference }}{{ . }}{{ else }}none{{ end }}",
		"via": "{{ .run.parent.taskId }} {{ .run.origin.kind }}",
	})
	if _, err := h.dispatcher.Execute(context.Background(), in); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	got := h.runtime.config[0]
	if got["who"] != "none" || got["ref"] != "none" || got["via"] != "leaf PARENT_RUN" {
		t.Fatalf("config = %v", got)
	}
}

// TestExecute_TemplatingCachedTaskRefusedWhenObjectUnreadable: a cached task
// whose with: templates the run context reads its object before its memo
// key, so an object the store does not hold refuses it before any container;
// one that templates nothing of it never reads the object.
func TestExecute_TemplatingCachedTaskRefusedWhenObjectUnreadable(t *testing.T) {
	h, _, _ := runContextHarness(t, testRunContextTree())
	in := testRunContextInput(0, "", "")
	in.RunContext.ObjectSha256 = strings.Repeat("1", 64)
	in.Cache = &orkstackv1.CacheContext{Scope: orkstackv1.CacheScope_CACHE_SCOPE_ORKFLOW, TtlSeconds: 86400}
	in.With = withOf(t, map[string]any{"day": "{{ .run.origin.kind }}"})
	_, err := h.dispatcher.Execute(context.Background(), in)
	if err == nil || !strings.Contains(err.Error(), ReasonRunContextMissing) {
		t.Fatalf("Execute = %v, want %s", err, ReasonRunContextMissing)
	}
	if len(h.runtime.task) != 0 {
		t.Fatal("a container ran without the run context its with: reads")
	}

	in.With = withOf(t, map[string]any{"day": "plain"})
	if _, err := h.dispatcher.Execute(context.Background(), in); err != nil {
		t.Fatalf("a cached task that templates no run context read its object: %v", err)
	}
}

// TestExecute_WithReadingRunWithoutContextFailsRender: an input that carries
// no run context renders .run's keys as absent, and printing one is a
// render failure, never an empty string.
func TestExecute_WithReadingRunWithoutContextFailsRender(t *testing.T) {
	h, _, _ := runContextHarness(t, testRunContextTree())
	in := testRunContextInput(0, "", "")
	in.RunContext = nil
	for _, with := range []string{"{{ .run.createdAt }}", "{{ with .run.origin }}{{ .kind }}{{ end }}"} {
		in.With = withOf(t, map[string]any{"at": with})
		_, err := h.dispatcher.Execute(context.Background(), in)
		if err == nil || !strings.Contains(err.Error(), ReasonRenderFailed) || !strings.Contains(err.Error(), "no run context") {
			t.Fatalf("with %s: Execute = %v, want %s naming the missing run context", with, err, ReasonRenderFailed)
		}
	}
}
