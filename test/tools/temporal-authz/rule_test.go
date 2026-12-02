package main

import (
	"testing"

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
	} {
		if got := r.admits(tc.request); got != tc.want {
			t.Errorf("%s: admits = %v, want %v", tc.name, got, tc.want)
		}
	}
	if !(rule{}).admits(&workflowservice.StartWorkflowExecutionRequest{}) {
		t.Error("a plain rule refused its call")
	}
}
