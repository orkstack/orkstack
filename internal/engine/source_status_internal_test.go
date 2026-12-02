package engine

import (
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orkstack/orkstack/internal/held"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// What a source's status reads of each activity the describe shows: its
// index and epoch from its id, its times, its last failure's reason and its
// heartbeat's details. An activity that is not an instance's is not read.
func TestSourceActivities_AreReadFromTheDescribe(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	details := eventsources.HeartbeatDetails{V: 1, Epoch: 7, State: "active"}
	payloads, err := DataConverter().ToPayloads(details.Encode())
	if err != nil {
		t.Fatal(err)
	}
	pending := []*workflowpb.PendingActivityInfo{
		{ActivityId: held.ActivityID(0, 7), State: enumspb.PENDING_ACTIVITY_STATE_STARTED, Attempt: 2,
			ScheduledTime: timestamppb.New(at.Add(-time.Minute)), LastStartedTime: timestamppb.New(at.Add(-30 * time.Second)),
			LastHeartbeatTime: timestamppb.New(at.Add(-5 * time.Second)), HeartbeatDetails: payloads, LastWorkerIdentity: "orker-a",
			LastFailure: &failurepb.Failure{Message: "it exited", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "SERVICE_EXITED"}}}},
		{ActivityId: held.ActivityID(1, 8), State: enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, Attempt: 3,
			ScheduledTime: timestamppb.New(at.Add(-2 * time.Minute)), NextAttemptScheduleTime: timestamppb.New(at.Add(10 * time.Second)),
			LastFailure: &failurepb.Failure{Message: "no"}},
		{ActivityId: held.ActivityID(2, 9), State: enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED, Attempt: 1},
		{ActivityId: "something-else", State: enumspb.PENDING_ACTIVITY_STATE_STARTED},
	}
	got := sourceActivities(pending, DataConverter())
	if len(got) != 3 {
		t.Fatalf("read %d activities; want the three that are instances': %+v", len(got), got)
	}
	a := got[0]
	if a.Index != 0 || a.Epoch != 7 || !a.Started || a.Attempt != 2 || a.Worker != "orker-a" || a.LastFailure != "SERVICE_EXITED" ||
		!a.StartedAt.Equal(at.Add(-30*time.Second)) || !a.HeartbeatAt.Equal(at.Add(-5*time.Second)) || !a.DetailsOK ||
		a.Details.State != "active" || a.Details.Epoch != 7 {
		t.Fatalf("the started one: %+v", a)
	}
	b := got[1]
	if b.Index != 1 || b.Epoch != 8 || b.Started || !b.Retrying || !b.NextAttemptAt.Equal(at.Add(10*time.Second)) || b.DetailsOK {
		t.Fatalf("the one waiting to be retried: %+v", b)
	}
	// A failure with no reason of its own is still a failure: never a blank
	// that reads as none.
	if b.LastFailure == "" {
		t.Fatalf("a failure with no type was read as none: %+v", b)
	}
	if c := got[2]; c.Index != 2 || !c.CancelRequested || !c.Started {
		t.Fatalf("the one asked to stop: %+v", c)
	}
}
