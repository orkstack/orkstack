package main

import (
	"fmt"
	"io"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// writeRunContextLines writes a run detail view's Fire and Data interval
// lines, for a run a schedule fire started, into a tab-aligned table
// (docs/ORKFLOW_SCHEDULES.md, "What a fire tells its run"), and a Run context
// line for a run that records none. Every run this release starts gives its
// tasks one, so the line is said only when none is recorded.
func writeRunContextLines(table io.Writer, run *orkstackv1.Run) {
	if fire := run.GetOrigin().GetSchedule(); fire != nil &&
		run.GetOrigin().GetKind() == orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE {
		fmt.Fprintf(table, "Fire:\t%s\n", terminalSafe(scheduleFireLine(fire)))
		fmt.Fprintf(table, "Data interval:\t%s\n", terminalSafe(dataIntervalLine(fire)))
	}
	if run.GetRunContext().GetStatus() != orkstackv1.RunContextStatus_RUN_CONTEXT_STATUS_AVAILABLE {
		fmt.Fprintln(table, "Run context:\tnone recorded: its tasks may be told nothing of the run")
	}
}

// scheduleFireLine is what explains a fire and when it was due and fired:
// "on schedule at 2026-11-02T00:00:00-05:00 (America/New_York), fired
// 2026-11-02T05:00:03Z".
func scheduleFireLine(fire *orkstackv1.RunScheduleFire) string {
	kind := "a fire of no recorded kind"
	switch fire.GetKind() {
	case orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED:
		kind = "on schedule"
	case orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND:
		kind = "by hand"
	}
	due := fire.GetNominalTimeLocal()
	if due == "" {
		due = utcRFC3339(fire.GetNominalTime())
	}
	line := kind + " at " + orDash(due)
	if zone := fire.GetTimeZone(); zone != "" {
		line += " (" + zone + ")"
	}
	if fired := fire.GetFiredAt(); fired != nil {
		line += ", fired " + utcRFC3339(fired)
	}
	return line
}

// dataIntervalLine is the interval a fire covers, [start, end) in the
// schedule's zone, or why it has none.
func dataIntervalLine(fire *orkstackv1.RunScheduleFire) string {
	if iv := fire.GetDataInterval(); iv != nil {
		start, end := iv.GetStartLocal(), iv.GetEndLocal()
		if start == "" || end == "" {
			start, end = utcRFC3339(iv.GetStart()), utcRFC3339(iv.GetEnd())
		}
		return "from " + start + " to " + end + " (the end excluded)"
	}
	switch fire.GetDataIntervalAbsent() {
	case orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME:
		return "none: no fire time precedes this one"
	case orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED:
		return "none: no earlier fire time was found"
	case orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED:
		return "none: the schedule has jitter (a data interval needs jitter: 0)"
	default:
		return "none"
	}
}

// utcRFC3339 is a timestamp as RFC 3339 in UTC, or "" when it is unset.
func utcRFC3339(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return ""
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}
