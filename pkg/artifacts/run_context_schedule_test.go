package artifacts

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func at(s string) *timestamppb.Timestamp {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return timestamppb.New(t)
}

func sampleScheduleFire() *RunContextScheduleFire {
	return &RunContextScheduleFire{NominalTime: "2026-11-11T05:00:00Z", NominalTimeLocal: "2026-11-11T00:00:00-05:00",
		FiredAt: "2026-11-11T05:00:00.401Z", Kind: "SCHEDULED", TimeZone: "America/New_York",
		DataInterval: &RunContextDataInterval{Start: "2026-11-10T00:00:00-05:00", End: "2026-11-11T00:00:00-05:00",
			StartUTC: "2026-11-10T05:00:00Z", EndUTC: "2026-11-11T05:00:00Z", StartDate: "2026-11-10", EndDate: "2026-11-11"}}
}

// TestRunContextScheduleFireOf: the fire as task.json writes it, its times in
// UTC and its enums without their prefixes; an absent interval names why.
func TestRunContextScheduleFireOf(t *testing.T) {
	fire := &orkstackv1.RunScheduleFire{NominalTime: at("2026-11-11T05:00:00Z"), NominalTimeLocal: "2026-11-11T00:00:00-05:00",
		FiredAt: at("2026-11-11T05:00:00.401Z"), Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "America/New_York",
		DataInterval: &orkstackv1.DataInterval{Start: at("2026-11-10T05:00:00Z"), End: at("2026-11-11T05:00:00Z"),
			StartLocal: "2026-11-10T00:00:00-05:00", EndLocal: "2026-11-11T00:00:00-05:00", StartDate: "2026-11-10", EndDate: "2026-11-11"}}
	if got := RunContextScheduleFireOf(fire); !reflect.DeepEqual(got, sampleScheduleFire()) {
		t.Fatalf("got %+v\nwant %+v", got, sampleScheduleFire())
	}
	fire.DataInterval, fire.DataIntervalAbsent = nil, orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED
	fire.Kind = orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND
	if got := RunContextScheduleFireOf(fire); got.DataInterval != nil || got.DataIntervalAbsent != "JITTERED" || got.Kind != "BY_HAND" {
		t.Fatalf("got %+v", got)
	}
	if RunContextScheduleFireOf(nil) != nil {
		t.Fatal("no fire gave one")
	}
}

// TestRunContextObject_ScheduleFireRoundTripsAndIsChecked: a scheduled root
// carries its fire, in the shared origin too; a fire on an origin that is no
// schedule's, of no known kind, or with both or neither of interval and
// reason is refused.
func TestRunContextObject_ScheduleFireRoundTripsAndIsChecked(t *testing.T) {
	scheduled := func() RunContextObject {
		o := sampleRunContextObject()
		o.Root.Origin = RunContextOrigin{Kind: "RUN_ORIGIN_KIND_SCHEDULE", ID: "sch-1", Reference: "2026-11-11T05:00:00Z",
			Description: "nightly", Schedule: sampleScheduleFire()}
		o.Root.OriginShared = &RunContextOrigin{Kind: "RUN_ORIGIN_KIND_SCHEDULE", ID: "sch-1", Description: "nightly", Schedule: sampleScheduleFire()}
		return o
	}
	raw, _, err := EncodeRunContextObject(scheduled())
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRunContextObject(raw)
	if err != nil || !reflect.DeepEqual(got.Root.Origin.Schedule, sampleScheduleFire()) || !reflect.DeepEqual(got.Root.OriginShared.Schedule, sampleScheduleFire()) {
		t.Fatalf("decoded %+v, %v", got.Root, err)
	}
	if !strings.Contains(string(raw), `"dataInterval":{"start":"2026-11-10T00:00:00-05:00"`) {
		t.Fatalf("not task.json's shape: %s", raw)
	}
	for name, mutate := range map[string]func(*RunContextObject){
		"no schedule's origin":  func(o *RunContextObject) { o.Root.Origin.Kind = "RUN_ORIGIN_KIND_TRIGGER" },
		"no known kind":         func(o *RunContextObject) { o.Root.Origin.Schedule.Kind = "SOMETIMES" },
		"both":                  func(o *RunContextObject) { o.Root.Origin.Schedule.DataIntervalAbsent = "JITTERED" },
		"neither":               func(o *RunContextObject) { o.Root.Origin.Schedule.DataInterval = nil },
		"the shared one, wrong": func(o *RunContextObject) { o.Root.OriginShared.Schedule.Kind = "" },
	} {
		o := scheduled()
		mutate(&o)
		if _, _, err := EncodeRunContextObject(o); err == nil {
			t.Errorf("%s: encoded", name)
		}
	}
}
