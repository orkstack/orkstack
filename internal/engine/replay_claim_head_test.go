package engine_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// ClaimHeadWorkflow's recorded history fixtures (testdata/history/README.md).
// The workflow type is AutoUpgrade, so its new command paths are guarded by
// workflow.GetVersion with a claim-head-* change id, and each path keeps a
// committed history recorded from a real execution on the cluster once.
const (
	claimHeadReleaseFixture    = "testdata/history/claim-head-release-v1.json"
	claimHeadDeadlineFixture   = "testdata/history/claim-head-deadline-v1.json"
	claimHeadUnattachedFixture = "testdata/history/claim-head-unattached-v1.json"
	claimHeadLeaseOnlyFixture  = "testdata/history/claim-head-lease-only-v1.json"
	claimHeadLegacyFixture     = "testdata/history/claim-head-legacy-v1.json"

	// claimHeadFixtureTTL and claimHeadFixtureGrace are the values the
	// recorder pins in every claim start input. TTL keeps the recordings
	// short; ClaimGrace is pinned like TTL so a release changing the default
	// cannot misread a recorded deadline.
	claimHeadFixtureTTL   = 2 * time.Second
	claimHeadFixtureGrace = 2 * time.Second
)

// claimHeadFixtureCase is one committed claim-head history and what it pins.
type claimHeadFixtureCase struct {
	path            string
	kind            string
	closed          enumspb.EventType
	versions        []string
	localActivities []string
	failureContains string
}

var claimHeadFixtures = []claimHeadFixtureCase{
	{
		path:            claimHeadReleaseFixture,
		kind:            "release",
		closed:          enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		versions:        []string{engine.ClaimHeadAttachChange, engine.ClaimHeadDeadlineChange, engine.ClaimHeadReleaseChange},
		localActivities: []string{engine.ClaimHeadReleaseActivity},
	},
	{
		path:            claimHeadDeadlineFixture,
		kind:            "deadline",
		closed:          enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
		versions:        []string{engine.ClaimHeadAttachChange, engine.ClaimHeadDeadlineChange},
		failureContains: "internal deadline",
	},
	{
		path:            claimHeadUnattachedFixture,
		kind:            "unattached",
		closed:          enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
		versions:        []string{engine.ClaimHeadAttachChange},
		failureContains: "was not attached within",
	},
	{
		path:     claimHeadLeaseOnlyFixture,
		kind:     "lease",
		closed:   enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		versions: []string{engine.ClaimHeadAttachChange},
	},
	{
		path:   claimHeadLegacyFixture,
		kind:   "legacy",
		closed: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	},
}

type claimHeadMarkerSet struct {
	versions        []string
	localActivities []string
}

// replayClaimHeadHistoryForRecorder replays one claim history against the
// current workflow body; the recorder uses it before writing a fixture.
//
//lint:ignore U1000 the integration-tagged fixture recorder uses it
func replayClaimHeadHistoryForRecorder(recorded *historypb.History) error {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(engine.ClaimHeadWorkflow, workflow.RegisterOptions{Name: engine.ClaimHeadWorkflowType})
	return replayer.ReplayWorkflowHistory(nil, recorded)
}

// claimHeadMarkersOf reads the version and local-activity markers of a claim
// history. Version markers carry the change id GetVersion recorded; a local
// activity marker carries its ActivityType in the details' data payload.
func claimHeadMarkersOf(t *testing.T, recorded *historypb.History) claimHeadMarkerSet {
	t.Helper()
	dc := converter.GetDefaultDataConverter()
	var out claimHeadMarkerSet
	for _, event := range recorded.GetEvents() {
		attrs := event.GetMarkerRecordedEventAttributes()
		if attrs == nil {
			continue
		}
		switch attrs.GetMarkerName() {
		case "Version":
			var change string
			must.OKf(t, dc.FromPayloads(attrs.GetDetails()["change-id"], &change), "decode version marker change-id")
			out.versions = append(out.versions, change)
		case "LocalActivity":
			var info struct {
				ActivityType string `json:"ActivityType"`
			}
			must.OKf(t, dc.FromPayloads(attrs.GetDetails()["data"], &info), "decode local activity marker")
			out.localActivities = append(out.localActivities, info.ActivityType)
		}
	}
	return out
}

// claimHeadInputOf decodes a claim fixture's single start argument.
func claimHeadInputOf(t *testing.T, recorded *historypb.History) engine.ClaimWorkflowInput {
	t.Helper()
	events := recorded.GetEvents()
	if len(events) == 0 {
		t.Fatal("claim fixture carries no events")
	}
	started := events[0].GetWorkflowExecutionStartedEventAttributes()
	if started == nil {
		t.Fatal("claim fixture's first event is not WorkflowExecutionStarted")
	}
	if got := started.GetWorkflowType().GetName(); got != engine.ClaimHeadWorkflowType {
		t.Fatalf("claim fixture's workflow type = %q, want %q", got, engine.ClaimHeadWorkflowType)
	}
	payloads := started.GetInput().GetPayloads()
	if len(payloads) != 1 {
		t.Fatalf("claim fixture starts with %d arguments, want 1", len(payloads))
	}
	var in engine.ClaimWorkflowInput
	must.OKf(t, converter.GetDefaultDataConverter().FromPayload(payloads[0], &in), "decode claim start input")
	return in
}

// validateClaimHeadFixture holds a recorded claim history to the shape its
// command path promises; both the replay test and the recorder call it.
func validateClaimHeadFixture(t *testing.T, tc claimHeadFixtureCase, recorded *historypb.History) {
	t.Helper()
	events := recorded.GetEvents()
	if len(events) == 0 {
		t.Fatalf("%s carries no events", tc.path)
	}
	in := claimHeadInputOf(t, recorded)
	switch tc.kind {
	case "release", "deadline", "unattached":
		if in.Protocol != engine.ClaimHeadProtocol {
			t.Errorf("%s protocol = %q, want %q", tc.path, in.Protocol, engine.ClaimHeadProtocol)
		}
		if in.Token == "" {
			t.Errorf("%s start input carries no token", tc.path)
		}
		if in.HeadRelease == nil {
			t.Fatalf("%s start input carries no head release", tc.path)
		}
		if in.HeadRelease.Token != in.Token {
			t.Errorf("%s head release token = %q, want the start token %q", tc.path, in.HeadRelease.Token, in.Token)
		}
		if in.HeadRelease.Slot != "shared" {
			t.Errorf("%s head release slot = %q, want shared", tc.path, in.HeadRelease.Slot)
		}
		if len(in.HeadRelease.RawDigest) != 64 || strings.Trim(in.HeadRelease.RawDigest, "0123456789abcdef") != "" {
			t.Errorf("%s head release digest = %q, want 64 lowercase hex", tc.path, in.HeadRelease.RawDigest)
		}
		if in.TTL != claimHeadFixtureTTL {
			t.Errorf("%s TTL = %v, want pinned %v", tc.path, in.TTL, claimHeadFixtureTTL)
		}
		if in.ClaimGrace != claimHeadFixtureGrace {
			t.Errorf("%s ClaimGrace = %v, want pinned %v", tc.path, in.ClaimGrace, claimHeadFixtureGrace)
		}
		if in.LeaseOnly {
			t.Errorf("%s is a per-token claim, want LeaseOnly false", tc.path)
		}
	case "lease":
		if !in.LeaseOnly {
			t.Errorf("%s is not LeaseOnly", tc.path)
		}
		if in.Protocol != engine.ClaimHeadProtocol {
			t.Errorf("%s protocol = %q, want %q", tc.path, in.Protocol, engine.ClaimHeadProtocol)
		}
		if in.Token != "" || in.HeadRelease != nil {
			t.Errorf("%s lease-only input carries token/head release: %+v", tc.path, in)
		}
		if in.TTL != claimHeadFixtureTTL || in.ClaimGrace != claimHeadFixtureGrace {
			t.Errorf("%s TTL/ClaimGrace = %v/%v, want pinned %v/%v", tc.path, in.TTL, in.ClaimGrace, claimHeadFixtureTTL, claimHeadFixtureGrace)
		}
	case "legacy":
		if in.Protocol != "" || in.Token != "" || in.HeadRelease != nil || in.LeaseOnly {
			t.Errorf("%s legacy input carries new-protocol fields: %+v", tc.path, in)
		}
		if in.TTL != claimHeadFixtureTTL || in.ClaimGrace != 0 {
			t.Errorf("%s legacy TTL/ClaimGrace = %v/%v, want %v/0", tc.path, in.TTL, in.ClaimGrace, claimHeadFixtureTTL)
		}
	}

	markers := claimHeadMarkersOf(t, recorded)
	if !slices.Equal(markers.versions, tc.versions) {
		t.Errorf("%s version markers = %v, want %v", tc.path, markers.versions, tc.versions)
	}
	if !slices.Equal(markers.localActivities, tc.localActivities) {
		t.Errorf("%s local activity markers = %v, want %v", tc.path, markers.localActivities, tc.localActivities)
	}

	last := events[len(events)-1]
	if last.GetEventType() != tc.closed {
		t.Errorf("%s closed %s, want %s", tc.path, last.GetEventType(), tc.closed)
	}
	if tc.failureContains != "" {
		failure := last.GetWorkflowExecutionFailedEventAttributes().GetFailure()
		if failure == nil {
			t.Fatalf("%s failed without a failure attribute", tc.path)
		}
		if msg := failure.GetMessage(); !strings.Contains(msg, tc.failureContains) {
			t.Errorf("%s failure message %q does not contain %q", tc.path, msg, tc.failureContains)
		}
	}
	if tc.closed == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED &&
		last.GetWorkflowExecutionCompletedEventAttributes() == nil {
		t.Errorf("%s closed COMPLETED without a completed event attribute", tc.path)
	}

	var timersStarted, timersFired, updateAccepted int
	for _, event := range events {
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_TIMER_STARTED:
			timersStarted++
		case enumspb.EVENT_TYPE_TIMER_FIRED:
			timersFired++
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED:
			updateAccepted++
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW:
			t.Errorf("%s continued as new; a claim never does", tc.path)
		}
	}
	if timersStarted == 0 || timersFired == 0 {
		t.Errorf("%s has %d timers started and %d fired; every claim path pins a workflow timer", tc.path, timersStarted, timersFired)
	}
	if tc.kind != "unattached" && updateAccepted == 0 {
		t.Errorf("%s accepted no update; the binding/attach handshake was not exercised", tc.path)
	}
	if tc.kind == "unattached" && updateAccepted != 0 {
		t.Errorf("%s accepted %d updates; an unattached claim must never be attached", tc.path, updateAccepted)
	}
}

// TestClaimHeadWorkflow_ReplaysCommittedHistories is the command half of the
// claim-head protocol's history guard: every committed ClaimHeadWorkflow
// history replays against current code, and each pins its GetVersion markers,
// timers, update handshake, local release activity and close outcome.
func TestClaimHeadWorkflow_ReplaysCommittedHistories(t *testing.T) {
	for _, tc := range claimHeadFixtures {
		t.Run(filepath.Base(tc.path), func(t *testing.T) {
			if _, err := os.Stat(tc.path); err != nil {
				t.Fatalf("%s is missing (%v); record it with ORK_RECORD_GOLDEN_HISTORY=1 "+
					"go test -tags=integration ./internal/engine/ -run TestIntegration_RecordClaimHeadHistories", tc.path, err)
			}
			recorded := loadHistoryFile(t, tc.path)
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(engine.ClaimHeadWorkflow, workflow.RegisterOptions{Name: engine.ClaimHeadWorkflowType})
			if err := replayer.ReplayWorkflowHistory(nil, recorded); err != nil {
				t.Fatalf("replaying %s against current code failed: %v", tc.path, err)
			}
			validateClaimHeadFixture(t, tc, recorded)
		})
	}
}

// TestClaimHeadFixtures_EveryOneIsReplayed: every committed claim-head
// fixture is one the replay test reads, so a misnamed recording cannot sit
// beside the one it was meant to replace.
func TestClaimHeadFixtures_EveryOneIsReplayed(t *testing.T) {
	found, err := filepath.Glob("testdata/history/claim-head-*.json")
	must.OK(t, err)
	listed := map[string]bool{}
	for _, tc := range claimHeadFixtures {
		listed[filepath.Base(tc.path)] = true
	}
	for _, path := range found {
		if !listed[filepath.Base(path)] {
			t.Errorf("%s is committed but no claim-head replay test reads it", path)
		}
	}
}

// TestClaimHeadHistory_CatchesAMovedTimer mutates the release fixture's
// first timer id and MUST be refused by the replayer: otherwise the fixture
// cannot see a reordered or renamed claim timer.
func TestClaimHeadHistory_CatchesAMovedTimer(t *testing.T) {
	requireCommittedFixture(t, claimHeadReleaseFixture)
	recorded := loadHistoryFile(t, claimHeadReleaseFixture)
	moved := proto.Clone(recorded).(*historypb.History)
	movedTimer := false
	for _, event := range moved.GetEvents() {
		if attrs := event.GetTimerStartedEventAttributes(); attrs != nil {
			attrs.TimerId = "moved-" + attrs.GetTimerId()
			movedTimer = true
			break
		}
	}
	if !movedTimer {
		t.Fatalf("%s recorded no timer to move", claimHeadReleaseFixture)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(engine.ClaimHeadWorkflow, workflow.RegisterOptions{Name: engine.ClaimHeadWorkflowType})
	err := replayer.ReplayWorkflowHistory(nil, moved)
	if err == nil {
		t.Fatal("replaying the claim release fixture with its timer moved SUCCEEDED: " +
			"the fixture cannot see a changed claim timer")
	}
	if message := err.Error(); !strings.Contains(message, nondeterminismCode) &&
		!strings.Contains(strings.ToLower(message), "nondeterministic") {
		t.Fatalf("replay failed, but not with a determinism violation: %v", err)
	}
}

// TestClaimHeadHistory_PinsTheGraceInTheStartInput changes the deadline
// fixture's ClaimGrace and MUST be refused: the internal deadline's timer is
// anchored to the pinned grace, not a code constant.
func TestClaimHeadHistory_PinsTheGraceInTheStartInput(t *testing.T) {
	requireCommittedFixture(t, claimHeadDeadlineFixture)
	recorded := loadHistoryFile(t, claimHeadDeadlineFixture)
	in := claimHeadInputOf(t, recorded)
	if in.ClaimGrace != claimHeadFixtureGrace {
		t.Fatalf("%s ClaimGrace = %v, want %v", claimHeadDeadlineFixture, in.ClaimGrace, claimHeadFixtureGrace)
	}
	in.ClaimGrace = 5 * time.Minute
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(in)
	must.OKf(t, err, "re-encode claim start input")
	changed := proto.Clone(recorded).(*historypb.History)
	changed.GetEvents()[0].GetWorkflowExecutionStartedEventAttributes().Input = payloads
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(engine.ClaimHeadWorkflow, workflow.RegisterOptions{Name: engine.ClaimHeadWorkflowType})
	err = replayer.ReplayWorkflowHistory(nil, changed)
	if err == nil {
		t.Fatal("replaying the claim deadline fixture with ClaimGrace 5m SUCCEEDED: " +
			"the fixture does not pin the grace in the start input")
	}
	if message := err.Error(); !strings.Contains(message, nondeterminismCode) &&
		!strings.Contains(strings.ToLower(message), "nondeterministic") {
		t.Fatalf("replay failed, but not with a determinism violation: %v", err)
	}
}
