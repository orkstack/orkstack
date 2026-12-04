package engine

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/converter"

	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// SourceStatusRead is what one describe of a source's workflow says, for the
// status a person reads. It decides nothing.
type SourceStatusRead struct {
	// Found: the source has a workflow, open or closed.
	Found bool
	Open  bool
	// Release is the build the workflow is pinned to.
	Release string
	Now     eventsource.Now
	// Carry is what the workflow carries; CarryRead is false where it has
	// none, or one of a format this engine does not read.
	Carry     eventsource.Carry
	CarryRead bool
	// CarryUnknown: it has a carry of a format this engine does not read,
	// which a newer release wrote. Nothing is read from it.
	CarryUnknown bool
	Activities   []SourceActivityRead
}

// SourceActivityRead is one instance's activity, as the describe shows it.
type SourceActivityRead struct {
	Index int32
	Epoch int64
	// Started: a host took this attempt; an activity asked to stop was.
	Started         bool
	CancelRequested bool
	Attempt         int32
	ScheduledAt     time.Time
	StartedAt       time.Time
	HeartbeatAt     time.Time
	// Retrying: an attempt failed and the next waits for NextAttemptAt.
	Retrying      bool
	NextAttemptAt time.Time
	// LastFailure is the reason the last attempt failed with, "" where none
	// did.
	LastFailure string
	Worker      string
	Details     eventsources.HeartbeatDetails
	DetailsOK   bool
}

// StatusRead is one describe of the source's workflow, for its status.
func (s *SourceStarter) StatusRead(ctx context.Context, sourceID string) (SourceStatusRead, error) {
	e, err := s.describe(ctx, sourceID)
	if err != nil || e == nil {
		return SourceStatusRead{}, err
	}
	return statusReadOf(e, s.Converter)
}

// statusReadOf is what one describe e says, for a source's status: the
// same read whether a person asks for it or a walk made the describe.
func statusReadOf(e *sourceExecution, dc converter.DataConverter) (SourceStatusRead, error) {
	out := SourceStatusRead{Found: true, Open: e.open(), Release: e.release, Now: e.now}
	if len(e.carry) > 0 {
		carry, err := eventsource.DecodeCarry(e.carry)
		switch {
		case err == nil:
			out.Carry, out.CarryRead = carry, true
		case errors.Is(err, eventsource.ErrCarryFormat):
			out.CarryUnknown = true
		default:
			return SourceStatusRead{}, err
		}
	}
	if dc == nil {
		dc = DataConverter()
	}
	out.Activities = sourceActivities(e.pending, dc)
	return out, nil
}

// unknownFailure is the reason of a failure that names none of its own.
const unknownFailure = "UNKNOWN"

// sourceActivities is each pending activity that runs an instance, in the
// order given. An activity whose id is not an instance's is not one.
func sourceActivities(pending []*workflowpb.PendingActivityInfo, dc converter.DataConverter) []SourceActivityRead {
	var out []SourceActivityRead
	for _, p := range pending {
		index, epoch, ok := instanceOfActivity(p.GetActivityId())
		if !ok {
			continue
		}
		a := SourceActivityRead{Index: index, Epoch: epoch, Attempt: p.GetAttempt(), Worker: p.GetLastWorkerIdentity()}
		if p.GetScheduledTime() != nil {
			a.ScheduledAt = p.GetScheduledTime().AsTime()
		}
		if p.GetLastHeartbeatTime() != nil {
			a.HeartbeatAt = p.GetLastHeartbeatTime().AsTime()
		}
		switch p.GetState() {
		case enumspb.PENDING_ACTIVITY_STATE_STARTED:
			a.Started = true
		case enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED:
			a.Started, a.CancelRequested = true, true
		}
		if a.Started && p.GetLastStartedTime() != nil {
			a.StartedAt = p.GetLastStartedTime().AsTime()
		}
		if f := p.GetLastFailure(); f != nil {
			a.LastFailure = f.GetApplicationFailureInfo().GetType()
			if a.LastFailure == "" {
				a.LastFailure = unknownFailure
			}
		}
		if !a.Started && p.GetNextAttemptScheduleTime() != nil {
			a.Retrying, a.NextAttemptAt = true, p.GetNextAttemptScheduleTime().AsTime()
		}
		if hb := p.GetHeartbeatDetails(); len(hb.GetPayloads()) > 0 {
			var raw []byte
			if err := dc.FromPayload(hb.GetPayloads()[0], &raw); err == nil {
				a.Details, a.DetailsOK = eventsources.ReadHeartbeatDetails(raw)
			}
		}
		out = append(out, a)
	}
	return out
}

// instanceOfActivity is the index and epoch of an instance's activity id,
// evs/{index}/{epoch}.
func instanceOfActivity(id string) (int32, int64, bool) {
	rest, ok := strings.CutPrefix(id, "evs/")
	if !ok {
		return 0, 0, false
	}
	i, e, ok := strings.Cut(rest, "/")
	if !ok {
		return 0, 0, false
	}
	index, err := strconv.ParseInt(i, 10, 32)
	if err != nil || index < 0 {
		return 0, 0, false
	}
	epoch, err := strconv.ParseInt(e, 10, 64)
	if err != nil || epoch < 1 {
		return 0, 0, false
	}
	return int32(index), epoch, true
}
