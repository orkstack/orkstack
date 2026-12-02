//go:build integration

package api

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_ScheduleFireReadsTheClustersMatchingTimes: what a fire
// tells its run, derived from a real cluster's matching times for real
// schedules (paused, so none fires): on time, by hand, across both DST
// nights, jittered, and the first fire time. It holds the derivation to the
// cluster's own evaluation of a spec and to the facts E86's PR-0 probe
// measured: a schedule's own id in the deployment's namespace, times listed
// inclusive of both bounds, jittered times for a jittered spec, and the past
// evaluated as well as the future.
func TestIntegration_ScheduleFireReadsTheClustersMatchingTimes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	namespace := mintNamespace(t, fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000))
	c := mintTemporal(ctx, t, namespace)
	scheduler := engine.NewTemporalScheduler(c, "ork-tasks-matching-"+fmt.Sprint(os.Getpid()))
	matcher := engine.NewScheduleMatchingTimes(c, namespace)

	ny := "America/New_York"
	cases := []struct {
		name     string
		spec     *orkstackv1.ScheduleSpec
		nominal  string
		kind     orkstackv1.ScheduleFireKind
		start    string // "" when absent
		end      string
		absent   orkstackv1.DataIntervalAbsence
		startDay string
	}{
		{name: "hourly on time", spec: &orkstackv1.ScheduleSpec{Interval: durationpb.New(time.Hour)},
			nominal: "2026-11-10T10:00:00Z", kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			start: "2026-11-10T09:00:00Z", end: "2026-11-10T10:00:00Z", startDay: "2026-11-10"},
		{name: "hourly by hand", spec: &orkstackv1.ScheduleSpec{Interval: durationpb.New(time.Hour)},
			nominal: "2026-11-10T10:17:23Z", kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND,
			start: "2026-11-10T09:00:00Z", end: "2026-11-10T10:00:00Z", startDay: "2026-11-10"},
		{name: "fall-back night, 25 hours", spec: &orkstackv1.ScheduleSpec{Cron: []string{"0 0 * * *"}, Timezone: ny},
			nominal: "2026-11-02T05:00:00Z", kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			start: "2026-11-01T04:00:00Z", end: "2026-11-02T05:00:00Z", startDay: "2026-11-01"},
		{name: "spring-forward, no 02:30", spec: &orkstackv1.ScheduleSpec{Cron: []string{"30 2 * * *"}, Timezone: ny},
			nominal: "2026-03-09T06:30:00Z", kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			start: "2026-03-07T07:30:00Z", end: "2026-03-09T06:30:00Z", startDay: "2026-03-07"},
		{name: "jittered", spec: &orkstackv1.ScheduleSpec{Interval: durationpb.New(time.Minute), Jitter: durationpb.New(45 * time.Second)},
			nominal: "2026-11-10T10:17:00Z", kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			absent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED},
		{name: "the first fire time", spec: &orkstackv1.ScheduleSpec{Interval: durationpb.New(time.Hour),
			StartAt: timestamppb.New(time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC))},
			nominal: "2026-11-10T00:00:00Z", kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED,
			absent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("matching-%d", i)
			rec := &orkstackv1.ScheduleRecord{ScheduleId: fmt.Sprintf("sch-%016x", i+1), Name: name, Namespace: "default",
				OrkflowName: "hello-ork", Spec: tc.spec}
			rec.Spec.Overlap = orkstackv1.OverlapPolicy_OVERLAP_POLICY_SKIP
			_, err := scheduler.Create(ctx, rec, true)
			must.OKf(t, err, "create schedule %s", name)
			t.Cleanup(func() { _ = scheduler.Delete(context.Background(), "default", name) })

			acts := &ScheduleActivities{matching: matcher}
			nominal := utc(tc.nominal)
			fire, err := acts.scheduleFire(ctx, rec, nominal, nominal.Add(3*time.Second))
			must.OKf(t, err, "derive the fire")
			t.Logf("EVIDENCE %s: kind %v interval %v absent %v", tc.name, fire.GetKind(), fire.GetDataInterval(), fire.GetDataIntervalAbsent())
			if fire.GetKind() != tc.kind || fire.GetDataIntervalAbsent() != tc.absent {
				t.Fatalf("kind %v, absent %v; want %v, %v", fire.GetKind(), fire.GetDataIntervalAbsent(), tc.kind, tc.absent)
			}
			iv := fire.GetDataInterval()
			if tc.start == "" {
				if iv != nil {
					t.Fatalf("an interval %v; want none", iv)
				}
				return
			}
			if iv == nil || !iv.GetStart().AsTime().Equal(utc(tc.start)) || !iv.GetEnd().AsTime().Equal(utc(tc.end)) || iv.GetStartDate() != tc.startDay {
				t.Fatalf("interval %v; want [%s, %s) from %s", iv, tc.start, tc.end, tc.startDay)
			}
		})
	}
}
