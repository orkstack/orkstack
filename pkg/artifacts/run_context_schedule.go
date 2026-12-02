package artifacts

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// RunContextScheduleFire is what a schedule's fire told the run it started
// (orkstackv1.RunScheduleFire), in the run-context object exactly as task.json
// writes it under run.origin.schedule (docs/OCI_ACTIVITY_CONTRACT.md): every
// time rendered once, when the fire was prepared, so an Orker's own time zone
// data never changes it.
type RunContextScheduleFire struct {
	NominalTime      string `json:"nominalTime"`
	NominalTimeLocal string `json:"nominalTimeLocal"`
	FiredAt          string `json:"firedAt"`
	// Kind is SCHEDULED or BY_HAND.
	Kind     string `json:"kind"`
	TimeZone string `json:"timeZone"`
	// DataInterval is absent exactly when DataIntervalAbsent says why:
	// FIRST_FIRE_TIME, SEARCH_EXHAUSTED or JITTERED.
	DataInterval       *RunContextDataInterval `json:"dataInterval,omitzero"`
	DataIntervalAbsent string                  `json:"dataIntervalAbsent,omitzero"`
}

// RunContextDataInterval is [start, end): Start and End in the schedule's
// time zone, StartUTC and EndUTC the same instants in UTC, and the local
// dates.
type RunContextDataInterval struct {
	Start     string `json:"start"`
	End       string `json:"end"`
	StartUTC  string `json:"startUtc"`
	EndUTC    string `json:"endUtc"`
	StartDate string `json:"startDate"`
	EndDate   string `json:"endDate"`
}

// RunContextScheduleFireOf is f as the run-context object and task.json hold
// it; nil for nil.
func RunContextScheduleFireOf(f *orkstackv1.RunScheduleFire) *RunContextScheduleFire {
	if f == nil {
		return nil
	}
	out := &RunContextScheduleFire{
		NominalTime:      utcInstant(f.GetNominalTime()),
		NominalTimeLocal: f.GetNominalTimeLocal(),
		FiredAt:          utcInstant(f.GetFiredAt()),
		Kind:             strings.TrimPrefix(f.GetKind().String(), "SCHEDULE_FIRE_KIND_"),
		TimeZone:         f.GetTimeZone(),
	}
	if iv := f.GetDataInterval(); iv != nil {
		out.DataInterval = &RunContextDataInterval{Start: iv.GetStartLocal(), End: iv.GetEndLocal(),
			StartUTC: utcInstant(iv.GetStart()), EndUTC: utcInstant(iv.GetEnd()),
			StartDate: iv.GetStartDate(), EndDate: iv.GetEndDate()}
	} else {
		out.DataIntervalAbsent = strings.TrimPrefix(f.GetDataIntervalAbsent().String(), "DATA_INTERVAL_ABSENCE_")
	}
	return out
}

func utcInstant(ts *timestamppb.Timestamp) string {
	return ts.AsTime().UTC().Format(time.RFC3339Nano)
}

// checkScheduleFire is why s cannot be the schedule fire of an origin of
// kind, "" when it can.
func checkScheduleFire(kind string, s *RunContextScheduleFire) string {
	switch {
	case s == nil:
		return ""
	case kind != orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE.String():
		return "a schedule fire on an origin that is no schedule's"
	case s.Kind != "SCHEDULED" && s.Kind != "BY_HAND":
		return "a schedule fire of no known kind"
	case (s.DataInterval == nil) == (s.DataIntervalAbsent == ""):
		return "a schedule fire with both or neither of a data interval and why it is absent"
	}
	return ""
}
