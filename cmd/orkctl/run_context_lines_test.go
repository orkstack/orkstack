package main

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// TestWriteRunContextLines: run get says what a schedule fire told its run
// (how it fired, when it was due in the schedule's zone, when it fired, and
// its data interval or why it has none), and says a run context is missing
// only for a run whose tasks were given none.
func TestWriteRunContextLines(t *testing.T) {
	ts := func(s string) *timestamppb.Timestamp {
		at, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatalf("parse %s: %v", s, err)
		}
		return timestamppb.New(at)
	}
	available := &orkstackv1.RunContextState{Status: orkstackv1.RunContextStatus_RUN_CONTEXT_STATUS_AVAILABLE}
	scheduled := func(fire *orkstackv1.RunScheduleFire) *orkstackv1.Run {
		return &orkstackv1.Run{RunContext: available, Origin: &orkstackv1.RunOrigin{
			Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE, Id: "sch-1", Schedule: fire}}
	}
	nightly := &orkstackv1.RunScheduleFire{
		NominalTime: ts("2026-11-02T05:00:00Z"), NominalTimeLocal: "2026-11-02T00:00:00-05:00",
		FiredAt: ts("2026-11-02T05:00:03Z"), TimeZone: "America/New_York",
		Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
		DataInterval: &orkstackv1.DataInterval{Start: ts("2026-11-01T04:00:00Z"), End: ts("2026-11-02T05:00:00Z"),
			StartLocal: "2026-11-01T00:00:00-04:00", EndLocal: "2026-11-02T00:00:00-05:00"},
	}
	for _, tc := range []struct {
		name string
		run  *orkstackv1.Run
		want string
	}{
		{"on schedule, across the fall-back night", scheduled(nightly),
			"Fire:\ton schedule at 2026-11-02T00:00:00-05:00 (America/New_York), fired 2026-11-02T05:00:03Z\n" +
				"Data interval:\tfrom 2026-11-01T00:00:00-04:00 to 2026-11-02T00:00:00-05:00 (the end excluded)\n"},
		{"by hand, jittered", scheduled(&orkstackv1.RunScheduleFire{
			NominalTime: ts("2026-11-10T10:17:23Z"), NominalTimeLocal: "2026-11-10T10:17:23Z", TimeZone: "UTC",
			Kind:               orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND,
			DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED}),
			"Fire:\tby hand at 2026-11-10T10:17:23Z (UTC)\n" +
				"Data interval:\tnone: the schedule has jitter (a data interval needs jitter: 0)\n"},
		{"the first fire time", scheduled(&orkstackv1.RunScheduleFire{
			NominalTime: ts("2026-11-10T00:00:00Z"), Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME}),
			"Fire:\ton schedule at 2026-11-10T00:00:00Z\n" +
				"Data interval:\tnone: no fire time precedes this one\n"},
		{"no earlier fire time found", scheduled(&orkstackv1.RunScheduleFire{
			NominalTime: ts("2026-11-10T00:00:00Z"), Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED}),
			"Fire:\ton schedule at 2026-11-10T00:00:00Z\n" +
				"Data interval:\tnone: no earlier fire time was found\n"},
		{"a scheduled run recorded before fires were", &orkstackv1.Run{RunContext: available,
			Origin: &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE, Id: "sch-1"}}, ""},
		{"a submitted run with a context", &orkstackv1.Run{RunContext: available,
			Origin: &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT}}, ""},
		{"a fire of no recorded kind", scheduled(&orkstackv1.RunScheduleFire{NominalTime: ts("2026-11-10T00:00:00Z"),
			DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED}),
			"Fire:\ta fire of no recorded kind at 2026-11-10T00:00:00Z\n" +
				"Data interval:\tnone: no earlier fire time was found\n"},
		{"a run that records no run context", &orkstackv1.Run{
			Origin: &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT}},
			"Run context:\tnone recorded: its tasks may be told nothing of the run\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			writeRunContextLines(&out, tc.run)
			if out.String() != tc.want {
				t.Fatalf("lines = %q, want %q", out.String(), tc.want)
			}
		})
	}
}

// TestWriteRunContextLines_EscapeWhatATerminalObeys: a fire's zone and local
// renderings are strings the record holds; none reaches the terminal raw.
func TestWriteRunContextLines_EscapeWhatATerminalObeys(t *testing.T) {
	hostile := "a\x1b]0;x\x07\u202e\nb"
	run := &orkstackv1.Run{Origin: &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE,
		Schedule: &orkstackv1.RunScheduleFire{NominalTimeLocal: hostile, TimeZone: hostile,
			DataInterval: &orkstackv1.DataInterval{StartLocal: hostile, EndLocal: hostile}}}}
	var out strings.Builder
	writeRunContextLines(&out, run)
	if lines := strings.Count(out.String(), "\n"); lines != 3 || strings.ContainsAny(out.String(), "\x1b\x07\u202e") {
		t.Fatalf("wrote %d lines, want Fire, Data interval and Run context, none raw:\n%q", lines, out.String())
	}
}
