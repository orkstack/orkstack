package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
)

// A session-only rule admits the SDK's session creation signal, named by a
// UUID, and nothing else: not a signal OrkStack names in words, not another
// call.
func TestRule_SessionSignalOnly(t *testing.T) {
	r := rule{sessionSignalOnly: true}
	for _, tc := range []struct {
		name    string
		request any
		want    bool
	}{
		{"a session id", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "6f1c2b9e-5c2d-4f0e-9a8b-3c4d5e6f7a8b"}, true},
		{"an OrkStack signal", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "await-resolve"}, false},
		{"an empty name", &workflowservice.SignalWorkflowExecutionRequest{}, false},
		{"another call", &workflowservice.StartWorkflowExecutionRequest{}, false},
		{"no request", nil, false},
		{"a urn", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "urn:uuid:6f1c2b9e-5c2d-4f0e-9a8b-3c4d5e6f7a8b"}, false},
		{"braces", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "{6f1c2b9e-5c2d-4f0e-9a8b-3c4d5e6f7a8b}"}, false},
		{"any two ends", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "X6f1c2b9e-5c2d-4f0e-9a8b-3c4d5e6f7a8bY"}, false},
		{"bare hex", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "6f1c2b9e5c2d4f0e9a8b3c4d5e6f7a8b"}, false},
		{"upper case", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "6F1C2B9E-5C2D-4F0E-9A8B-3C4D5E6F7A8B"}, false},
		{"a large input", &workflowservice.SignalWorkflowExecutionRequest{SignalName: "6f1c2b9e-5c2d-4f0e-9a8b-3c4d5e6f7a8b",
			Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: make([]byte, sessionSignalMaxInput+1)}}}}, false},
	} {
		if got := r.admits(tc.request); got != tc.want {
			t.Errorf("%s: admits = %v, want %v", tc.name, got, tc.want)
		}
	}
	if !(rule{}).admits(&workflowservice.StartWorkflowExecutionRequest{}) {
		t.Error("a plain rule refused its call")
	}
}

// An API name listed twice, plain and session-only, is refused at load: the
// later entry would otherwise widen the rule without a word.
func TestLoadAllowed_RefusesADuplicate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "allow.json")
	signal := "/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution"
	if err := os.WriteFile(path, []byte(`{"pinhost":["`+signal+sessionSignalOnly+`","`+signal+`"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadAllowed(path); err == nil || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("loadAllowed = %v, want a refusal of the duplicate", err)
	}
}
