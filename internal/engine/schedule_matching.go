package engine

import (
	"context"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// scheduleMatchingClient is the slice of client.Client ScheduleMatchingTimes
// uses, narrowed so a test can fake it, as releaseClient is.
type scheduleMatchingClient interface {
	ListScheduleMatchingTimes(ctx context.Context, in *workflowservice.ListScheduleMatchingTimesRequest) (*workflowservice.ListScheduleMatchingTimesResponse, error)
}

// temporalMatchingClient binds the raw service call to the deployment's
// Temporal namespace, as temporalReleaseClient does.
type temporalMatchingClient struct {
	client    client.Client
	namespace string
}

func (c temporalMatchingClient) ListScheduleMatchingTimes(ctx context.Context, in *workflowservice.ListScheduleMatchingTimesRequest) (*workflowservice.ListScheduleMatchingTimesResponse, error) {
	in.Namespace = c.namespace
	return c.client.WorkflowService().ListScheduleMatchingTimes(ctx, in)
}

// ScheduleMatchingTimes lists a schedule's matching times as the cluster
// evaluates its spec: what a fire's preparation compares the fire with (E86,
// docs/ORKFLOW_SCHEDULES.md "What a fire tells its run"). It computes no
// time itself.
type ScheduleMatchingTimes struct {
	c scheduleMatchingClient
}

// NewScheduleMatchingTimes reads matching times over c, in the deployment's
// Temporal namespace.
func NewScheduleMatchingTimes(c client.Client, temporalNamespace string) *ScheduleMatchingTimes {
	return &ScheduleMatchingTimes{c: temporalMatchingClient{client: c, namespace: temporalNamespace}}
}

// MatchingTimes is every time the schedule (namespace, name) matches within
// [start, end], in order, as many as the cluster lists in one answer (it
// caps them, the earliest first).
func (m *ScheduleMatchingTimes) MatchingTimes(ctx context.Context, namespace, name string, start, end time.Time) ([]time.Time, error) {
	resp, err := m.c.ListScheduleMatchingTimes(ctx, &workflowservice.ListScheduleMatchingTimesRequest{
		ScheduleId: TemporalScheduleID(namespace, name),
		StartTime:  timestamppb.New(start),
		EndTime:    timestamppb.New(end),
	})
	if err != nil {
		return nil, err
	}
	out := make([]time.Time, 0, len(resp.GetStartTime()))
	for _, t := range resp.GetStartTime() {
		out = append(out, t.AsTime())
	}
	return out, nil
}
