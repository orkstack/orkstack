//go:build integration

package main

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestIntegration_EventSourceUpgradedEngineBootsAndRuns: an engine upgraded
// onto event sources being on by default (DF-2), whose identity settings
// leave an instance's token too little room for its readmit, still boots: it
// is the configuration that refused the boot before. Its list says why
// sources that declare identities cannot run (EVENT_SOURCES_IDENTITY_UNAVAILABLE),
// in -j and in plain text, and a source that declares none still accepts a
// message and starts its run. The stack sets no event_sources.enabled.
func TestIntegration_EventSourceUpgradedEngineBootsAndRuns(t *testing.T) {
	// 30 m plus the hold-down check's 93 s is above two thirds of the
	// default identity.token.min_ttl (10 m).
	s := newEventSourceStack(t, "default-on", sourceStackSpec{engineEnv: []string{eventsources.EnvReadmit + "=30m"}})
	s.ApplyEcho("on-message")
	id := s.CreateSource("orders", "on-message", "instances: 1\n")

	var list orkstackv1.ListEventSourcesResponse
	if err := protojson.Unmarshal([]byte(s.MustCLI("-j", "event-source", "list")), &list); err != nil {
		t.Fatalf("list -j: %v", err)
	}
	if list.GetUnavailableReason() != eventsources.ReasonSourceIdentityUnavailable ||
		!strings.Contains(list.GetUnavailableMessage(), "event_sources.readmit") || len(list.GetEventSources()) != 1 {
		t.Fatalf("list -j = %q %q, %d sources; want %s naming the readmit, beside the one source",
			list.GetUnavailableReason(), list.GetUnavailableMessage(), len(list.GetEventSources()), eventsources.ReasonSourceIdentityUnavailable)
	}
	if out := s.MustCLI("event-source", "list"); !strings.Contains(out, "Event sources cannot run here: "+eventsources.ReasonSourceIdentityUnavailable) {
		t.Fatalf("list = %q; want it to say why", out)
	}

	c := s.AwaitContainers(id, 1)[0]
	s.Publish(c, "m1", "hello")
	r := s.AwaitReceipt("orders", "one ACCEPTED receipt", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
	})
	if run := s.AwaitRun(r.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the run %s ended %v", r.GetRunId(), run.GetStatus())
	}
}
