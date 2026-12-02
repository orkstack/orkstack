package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

type fakeMatchingClient struct {
	got  *workflowservice.ListScheduleMatchingTimesRequest
	resp *workflowservice.ListScheduleMatchingTimesResponse
	err  error
}

func (f *fakeMatchingClient) ListScheduleMatchingTimes(_ context.Context, in *workflowservice.ListScheduleMatchingTimesRequest) (*workflowservice.ListScheduleMatchingTimesResponse, error) {
	f.got = in
	return f.resp, f.err
}

// TestScheduleMatchingTimes_AsksTheFiresOwnSchedule: the call names the
// cluster-side id of (namespace, name) and the window, and returns the
// cluster's times in its order; an error is the cluster's.
func TestScheduleMatchingTimes_AsksTheFiresOwnSchedule(t *testing.T) {
	start, end := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC), time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)
	a, b := start.Add(time.Hour), start.Add(2*time.Hour)
	fake := &fakeMatchingClient{resp: &workflowservice.ListScheduleMatchingTimesResponse{StartTime: []*timestamppb.Timestamp{timestamppb.New(a), timestamppb.New(b)}}}
	m := &ScheduleMatchingTimes{c: fake}

	got, err := m.MatchingTimes(context.Background(), "team", "nightly", start, end)

	if err != nil || len(got) != 2 || !got[0].Equal(a) || !got[1].Equal(b) {
		t.Fatalf("got %v, %v", got, err)
	}
	if fake.got.GetScheduleId() != TemporalScheduleID("team", "nightly") ||
		!fake.got.GetStartTime().AsTime().Equal(start) || !fake.got.GetEndTime().AsTime().Equal(end) {
		t.Fatalf("asked %v", fake.got)
	}
	refused := errors.New("unavailable")
	if _, err := (&ScheduleMatchingTimes{c: &fakeMatchingClient{err: refused}}).MatchingTimes(context.Background(), "team", "nightly", start, end); !errors.Is(err, refused) {
		t.Fatalf("err = %v", err)
	}
}

// TestDataIntervalReasons_AreTheEnumsNames: the reasons docs/REASONS.md lists
// are the proto enum's values without their prefix, as task.json writes them.
func TestDataIntervalReasons_AreTheEnumsNames(t *testing.T) {
	got := map[string]bool{}
	for v, name := range orkstackv1.DataIntervalAbsence_name {
		if v != 0 {
			got[strings.TrimPrefix(name, "DATA_INTERVAL_ABSENCE_")] = true
		}
	}
	want := []string{ReasonDataIntervalFirstFireTime, ReasonDataIntervalSearchExhausted, ReasonDataIntervalJittered}
	if len(got) != len(want) {
		t.Fatalf("the enum has %v; the reasons are %v", got, want)
	}
	for _, r := range want {
		if !got[r] {
			t.Errorf("%s is no value of the enum %v", r, got)
		}
	}
}
