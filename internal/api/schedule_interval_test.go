package api

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// fakeMatchingTimes answers as the cluster's ListScheduleMatchingTimes does,
// as TestIntegration_ScheduleFireReadsTheClustersMatchingTimes found it (the
// authority): every listed time within (start, end], in order, none at the
// start bound, at most cap of them, the earliest; it counts its calls.
type fakeMatchingTimes struct {
	times []time.Time
	cap   int
	calls int
	err   error
}

func (f *fakeMatchingTimes) lookup(_ context.Context, start, end time.Time) ([]time.Time, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	var out []time.Time
	for _, t := range f.times {
		if t.After(start) && !t.After(end) {
			out = append(out, t)
			if len(out) == f.cap {
				break
			}
		}
	}
	return out, nil
}

func utc(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t.UTC()
}

// every lists the times from first, step apart, n of them.
func every(first time.Time, step time.Duration, n int) []time.Time {
	out := make([]time.Time, n)
	for i := range out {
		out[i] = first.Add(time.Duration(i) * step)
	}
	return out
}

func interval(start, end, startLocal, endLocal, startDate, endDate string) *orkstackv1.DataInterval {
	return &orkstackv1.DataInterval{Start: timestamppb.New(utc(start)), End: timestamppb.New(utc(end)),
		StartLocal: startLocal, EndLocal: endLocal, StartDate: startDate, EndDate: endDate}
}

func TestDeriveScheduleFire(t *testing.T) {
	hourly := every(utc("2026-11-10T00:00:00Z"), time.Hour, 48)
	ny := "America/New_York"
	// Daily 00:00 in New York across the fall-back night: 2026-11-01 has 25 h.
	fallBack := []time.Time{utc("2026-10-31T04:00:00Z"), utc("2026-11-01T04:00:00Z"), utc("2026-11-02T05:00:00Z"), utc("2026-11-03T05:00:00Z")}
	// Daily 02:30 in New York: 2026-03-08 has no 02:30, so the next interval is 48 h.
	springForward := []time.Time{utc("2026-03-07T07:30:00Z"), utc("2026-03-09T06:30:00Z"), utc("2026-03-10T06:30:00Z")}
	// Daily 01:30 in New York: 2026-11-01 has two, an hour apart.
	doubled := []time.Time{utc("2026-10-31T05:30:00Z"), utc("2026-11-01T05:30:00Z"), utc("2026-11-01T06:30:00Z"), utc("2026-11-02T06:30:00Z")}
	// The union of two specs: 06:00 and 18:30 daily.
	union := []time.Time{utc("2026-11-09T06:00:00Z"), utc("2026-11-09T18:30:00Z"), utc("2026-11-10T06:00:00Z"), utc("2026-11-10T18:30:00Z")}
	leap := []time.Time{utc("2024-02-29T00:00:00Z"), utc("2028-02-29T00:00:00Z")}
	// Jitter 45 s: the cluster lists each slot plus its jitter.
	jittered := []time.Time{utc("2026-12-02T00:16:22.642Z"), utc("2026-12-02T00:17:11.639Z"), utc("2026-12-02T00:18:19.391Z")}

	tests := []struct {
		name      string
		facts     fireFacts
		times     []time.Time
		cap       int
		want      *orkstackv1.RunScheduleFire
		wantCalls int // 0: not checked; -1: none
	}{
		{
			name:  "on time",
			facts: fireFacts{Nominal: utc("2026-11-11T10:00:00Z"), FiredAt: utc("2026-11-11T10:00:00.120Z"), Interval: time.Hour},
			times: hourly,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal: "2026-11-11T10:00:00Z",
				DataInterval: interval("2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z",
					"2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z", "2026-11-11", "2026-11-11")},
			wantCalls: 1,
		},
		{
			name:  "late, a catch-up or backfill, reads the same",
			facts: fireFacts{Nominal: utc("2026-11-11T10:00:00Z"), FiredAt: utc("2026-11-11T19:42:00Z"), Interval: time.Hour},
			times: hourly,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal: "2026-11-11T10:00:00Z",
				DataInterval: interval("2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z",
					"2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z", "2026-11-11", "2026-11-11")},
		},
		{
			name:  "by hand: the latest completed interval",
			facts: fireFacts{Nominal: utc("2026-11-11T10:17:23Z"), FiredAt: utc("2026-11-11T10:17:23Z"), Interval: time.Hour},
			times: hourly,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND, TimeZone: "UTC",
				NominalTimeLocal: "2026-11-11T10:17:23Z",
				DataInterval: interval("2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z",
					"2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z", "2026-11-11", "2026-11-11")},
		},
		{
			name:  "by hand at the very second of a fire time reads scheduled",
			facts: fireFacts{Nominal: utc("2026-11-11T10:00:00Z"), FiredAt: utc("2026-11-11T10:00:00Z"), Interval: time.Hour},
			times: hourly,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal: "2026-11-11T10:00:00Z",
				DataInterval: interval("2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z",
					"2026-11-11T09:00:00Z", "2026-11-11T10:00:00Z", "2026-11-11", "2026-11-11")},
		},
		{
			name:  "the first fire time: start_at cuts the one before off",
			facts: fireFacts{Nominal: utc("2026-11-10T00:00:00Z"), FiredAt: utc("2026-11-10T00:00:01Z"), Interval: time.Hour, StartAt: utc("2026-11-10T00:00:00Z")},
			times: hourly,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-10T00:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME},
			wantCalls: 1,
		},
		{
			name:  "by hand before a start_at still to come: nothing asked",
			facts: fireFacts{Nominal: utc("2026-11-09T12:00:00Z"), FiredAt: utc("2026-11-09T12:00:00Z"), Interval: time.Hour, StartAt: utc("2026-11-10T00:00:00Z")},
			times: hourly,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-09T12:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME},
			wantCalls: -1,
		},
		{
			name:  "a slot one interval before start_at, listed by the early start, is not this fire's",
			facts: fireFacts{Nominal: utc("2026-11-10T00:00:00Z"), FiredAt: utc("2026-11-10T00:00:00Z"), Interval: time.Second, StartAt: utc("2026-11-10T00:00:00Z")},
			times: []time.Time{utc("2026-11-09T23:59:59Z"), utc("2026-11-10T00:00:00Z"), utc("2026-11-10T00:00:01Z")},
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-10T00:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME},
		},
		{
			name:  "hourly from start_at: the slot an hour before and a time inside the early second are not this fire's",
			facts: fireFacts{Nominal: utc("2026-11-10T00:00:00Z"), FiredAt: utc("2026-11-10T00:00:00Z"), Interval: time.Hour, StartAt: utc("2026-11-10T00:00:00Z")},
			// 23:00 is one interval before the start; 23:59:59.5 lies inside
			// the second the window opens early by, as only the early start can
			// list it.
			times: []time.Time{utc("2026-11-09T23:00:00Z"), utc("2026-11-09T23:59:59.500Z"), utc("2026-11-10T00:00:00Z"), utc("2026-11-10T01:00:00Z")},
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-10T00:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME},
		},
		{
			name:  "jittered: the slot before's jittered time just before N is not this fire's",
			facts: fireFacts{Nominal: utc("2026-12-02T00:17:00Z"), FiredAt: utc("2026-12-02T00:17:00Z"), Interval: time.Minute, Jitter: 59 * time.Second},
			times: []time.Time{utc("2026-12-02T00:16:59.500Z"), utc("2026-12-02T00:18:58Z")},
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND, TimeZone: "UTC",
				NominalTimeLocal:   "2026-12-02T00:17:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED},
		},
		{
			name:  "budget spent: only N itself listed makes it scheduled, not a time just before",
			facts: fireFacts{Nominal: utc("2026-11-10T01:00:00Z"), FiredAt: utc("2026-11-10T01:00:00Z"), Interval: time.Second},
			// Every second up to, not including, N, and one half a second
			// before it: the classification call [N-1s, N] lists that one.
			times: append(every(utc("2026-11-10T00:00:00Z"), time.Second, 3600), utc("2026-11-10T00:59:59.500Z")),
			cap:   2,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-10T01:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED},
			wantCalls: matchingTimesCalls,
		},
		{
			name:  "nothing earlier within five years",
			facts: fireFacts{Nominal: utc("2026-11-10T00:00:00Z"), FiredAt: utc("2026-11-10T00:00:00Z")},
			times: []time.Time{utc("2026-11-10T00:00:00Z")},
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-10T00:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED},
		},
		{
			name:  "Feb 29 yearly: four years back, within the call budget",
			facts: fireFacts{Nominal: utc("2028-02-29T00:00:00Z"), FiredAt: utc("2028-02-29T00:00:00Z")},
			times: leap,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal: "2028-02-29T00:00:00Z",
				DataInterval: interval("2024-02-29T00:00:00Z", "2028-02-29T00:00:00Z",
					"2024-02-29T00:00:00Z", "2028-02-29T00:00:00Z", "2024-02-29", "2028-02-29")},
		},
		{
			name:  "fall-back night: 25 hours",
			facts: fireFacts{Nominal: utc("2026-11-02T05:00:00Z"), FiredAt: utc("2026-11-02T05:00:00Z"), TimeZone: ny},
			times: fallBack,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: ny,
				NominalTimeLocal: "2026-11-02T00:00:00-05:00",
				DataInterval: interval("2026-11-01T04:00:00Z", "2026-11-02T05:00:00Z",
					"2026-11-01T00:00:00-04:00", "2026-11-02T00:00:00-05:00", "2026-11-01", "2026-11-02")},
		},
		{
			name:  "spring-forward: no 02:30, 48 hours",
			facts: fireFacts{Nominal: utc("2026-03-09T06:30:00Z"), FiredAt: utc("2026-03-09T06:30:00Z"), TimeZone: ny},
			times: springForward,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: ny,
				NominalTimeLocal: "2026-03-09T02:30:00-04:00",
				DataInterval: interval("2026-03-07T07:30:00Z", "2026-03-09T06:30:00Z",
					"2026-03-07T02:30:00-05:00", "2026-03-09T02:30:00-04:00", "2026-03-07", "2026-03-09")},
		},
		{
			name:  "the second 01:30 of fall-back night: one hour",
			facts: fireFacts{Nominal: utc("2026-11-01T06:30:00Z"), FiredAt: utc("2026-11-01T06:30:00Z"), TimeZone: ny},
			times: doubled,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: ny,
				NominalTimeLocal: "2026-11-01T01:30:00-05:00",
				DataInterval: interval("2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z",
					"2026-11-01T01:30:00-04:00", "2026-11-01T01:30:00-05:00", "2026-11-01", "2026-11-01")},
		},
		{
			name:  "two specs: the previous element of the union",
			facts: fireFacts{Nominal: utc("2026-11-10T06:00:00Z"), FiredAt: utc("2026-11-10T06:00:00Z")},
			times: union,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal: "2026-11-10T06:00:00Z",
				DataInterval: interval("2026-11-09T18:30:00Z", "2026-11-10T06:00:00Z",
					"2026-11-09T18:30:00Z", "2026-11-10T06:00:00Z", "2026-11-09", "2026-11-10")},
		},
		{
			name:  "jittered on time: scheduled, no interval",
			facts: fireFacts{Nominal: utc("2026-12-02T00:17:00Z"), FiredAt: utc("2026-12-02T00:17:11.670Z"), Interval: time.Minute, Jitter: 45 * time.Second},
			times: jittered,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal:   "2026-12-02T00:17:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED},
			wantCalls: 1,
		},
		{
			name:  "jittered by hand: no listed time in [N, N+J]",
			facts: fireFacts{Nominal: utc("2026-12-02T00:16:30Z"), FiredAt: utc("2026-12-02T00:16:30Z"), Interval: time.Minute, Jitter: 30 * time.Second},
			times: jittered,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND, TimeZone: "UTC",
				NominalTimeLocal:   "2026-12-02T00:16:30Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED},
		},
		{
			name:  "an answer cut short at the cap is asked again from its last time",
			facts: fireFacts{Nominal: utc("2026-11-10T00:02:00Z"), FiredAt: utc("2026-11-10T00:02:00Z"), Interval: time.Second},
			times: every(utc("2026-11-10T00:00:00Z"), time.Second, 600),
			cap:   50,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal: "2026-11-10T00:02:00Z",
				DataInterval: interval("2026-11-10T00:01:59Z", "2026-11-10T00:02:00Z",
					"2026-11-10T00:01:59Z", "2026-11-10T00:02:00Z", "2026-11-10", "2026-11-10")},
			wantCalls: 3, // 122 times in [N-2min, N+1s]: 50, 50, 22
		},
		{
			name:  "the call budget spent on answers cut short",
			facts: fireFacts{Nominal: utc("2026-11-10T01:00:00Z"), FiredAt: utc("2026-11-10T01:00:00Z"), Interval: time.Second},
			times: every(utc("2026-11-10T00:00:00Z"), time.Second, 7200),
			cap:   2,
			want: &orkstackv1.RunScheduleFire{Kind: orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED, TimeZone: "UTC",
				NominalTimeLocal:   "2026-11-10T01:00:00Z",
				DataIntervalAbsent: orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED},
			wantCalls: matchingTimesCalls,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cap := tt.cap
			if cap == 0 {
				cap = matchingTimesCap
			}
			lookup := &fakeMatchingTimes{times: tt.times, cap: cap}
			got, err := deriveScheduleFireWith(context.Background(), tt.facts, lookup.lookup, cap)
			if err != nil {
				t.Fatal(err)
			}
			want := proto.Clone(tt.want).(*orkstackv1.RunScheduleFire)
			want.NominalTime = timestamppb.New(tt.facts.Nominal)
			want.FiredAt = timestamppb.New(tt.facts.FiredAt)
			if !proto.Equal(got, want) {
				t.Fatalf("got  %v\nwant %v", got, want)
			}
			if tt.wantCalls == -1 && lookup.calls != 0 {
				t.Errorf("%d calls; want none", lookup.calls)
			}
			if tt.wantCalls > 0 && lookup.calls != tt.wantCalls {
				t.Errorf("%d calls; want %d", lookup.calls, tt.wantCalls)
			}
			if lookup.calls > matchingTimesCalls {
				t.Errorf("%d calls, over the budget of %d", lookup.calls, matchingTimesCalls)
			}
		})
	}
}

func TestDeriveScheduleFire_AFailedLookupIsAnError(t *testing.T) {
	refused := errors.New("unavailable")
	lookup := &fakeMatchingTimes{err: refused, cap: matchingTimesCap}
	_, err := deriveScheduleFire(context.Background(), fireFacts{Nominal: utc("2026-11-10T00:00:00Z"), FiredAt: utc("2026-11-10T00:00:00Z")}, lookup.lookup)
	if !errors.Is(err, refused) || !strings.Contains(err.Error(), "matching times") {
		t.Fatalf("err = %v; want the lookup's error, saying it read the matching times", err)
	}
}

func TestDeriveScheduleFire_RefusesAZoneItCannotLoad(t *testing.T) {
	lookup := &fakeMatchingTimes{cap: matchingTimesCap}
	_, err := deriveScheduleFire(context.Background(), fireFacts{Nominal: utc("2026-11-10T00:00:00Z"), TimeZone: "Nowhere/Atlantis"}, lookup.lookup)
	if err == nil || lookup.calls != 0 {
		t.Fatalf("err = %v after %d calls; want a refusal before any call", err, lookup.calls)
	}
}

// FuzzDeriveScheduleFire holds the derivation's properties over any listed
// times: an interval's start is before its end, both are listed times, its
// end is at or before the nominal time; exactly one of interval and reason;
// the same input gives the same answer; the budget is kept.
func FuzzDeriveScheduleFire(f *testing.F) {
	f.Add(int64(1_794_340_800), int64(3600), int64(0), uint8(3), uint16(20), int64(0))
	f.Add(int64(1_794_340_800), int64(60), int64(45), uint8(7), uint16(5), int64(10))
	f.Add(int64(1_794_340_800), int64(1), int64(0), uint8(2), uint16(500), int64(0))
	f.Add(int64(1_709_164_800), int64(126_230_400), int64(0), uint8(1), uint16(2), int64(0))
	f.Fuzz(func(t *testing.T, nominal, step, jitter int64, capByte uint8, n uint16, offset int64) {
		if step <= 0 || step > 1<<32 || jitter < 0 || jitter > 1<<20 || n > 2000 || nominal < 0 || nominal > 1<<36 || offset < -1<<20 || offset > 1<<20 {
			return
		}
		// The listed times must fit time.Duration (about 292 years), or they
		// wrap and come out of order, which no cluster lists.
		if int64(n)*step > 200*366*24*3600 {
			return
		}
		N := time.Unix(nominal, 0).UTC()
		first := N.Add(-time.Duration(n/2) * time.Duration(step) * time.Second).Add(time.Duration(offset) * time.Second)
		times := every(first, time.Duration(step)*time.Second, int(n))
		cap := int(capByte)%matchingTimesCap + 1
		facts := fireFacts{Nominal: N, FiredAt: N, Jitter: time.Duration(jitter) * time.Second, Interval: time.Duration(step) * time.Second}
		run := func() (*orkstackv1.RunScheduleFire, int) {
			lookup := &fakeMatchingTimes{times: times, cap: cap}
			got, err := deriveScheduleFireWith(context.Background(), facts, lookup.lookup, cap)
			if err != nil {
				t.Fatal(err)
			}
			return got, lookup.calls
		}
		got, calls := run()
		again, _ := run()
		if !proto.Equal(got, again) {
			t.Fatal("the same input gave two answers")
		}
		if calls > matchingTimesCalls {
			t.Fatalf("%d calls", calls)
		}
		iv := got.GetDataInterval()
		if (iv == nil) == (got.GetDataIntervalAbsent() == orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_UNSPECIFIED) {
			t.Fatalf("interval %v and reason %v", iv, got.GetDataIntervalAbsent())
		}
		if iv == nil {
			return
		}
		start, end := iv.GetStart().AsTime(), iv.GetEnd().AsTime()
		if !start.Before(end) || end.After(N) || !slices.ContainsFunc(times, start.Equal) || !slices.ContainsFunc(times, end.Equal) {
			t.Fatalf("interval [%s, %s) for nominal %s", start, end, N)
		}
		if jitter > 0 {
			t.Fatal("a jittered schedule got an interval")
		}
	})
}

// recordingMatchingTimes is fakeMatchingTimes that also records each call's
// window.
type recordingMatchingTimes struct {
	fakeMatchingTimes
	starts []time.Time
}

func (r *recordingMatchingTimes) lookup(ctx context.Context, start, end time.Time) ([]time.Time, error) {
	r.starts = append(r.starts, start)
	return r.fakeMatchingTimes.lookup(ctx, start, end)
}

// TestMatchingSearch_PagesAtTheCap: an answer of exactly the cluster's 1000
// times is cut short, and the next page asks from its last listed time, which
// the cluster leaves out as the start bound: across each page boundary
// nothing is listed twice and nothing is skipped, and the window holds
// exactly the times within [start, end], its start included.
func TestMatchingSearch_PagesAtTheCap(t *testing.T) {
	first := utc("2026-11-10T00:00:00Z")
	all := every(first, time.Second, 2500)
	start, end := all[100], all[2200] // 2101 times: pages of 1000, 1000 and 101
	f := &recordingMatchingTimes{fakeMatchingTimes: fakeMatchingTimes{times: all, cap: matchingTimesCap}}
	s := &matchingSearch{lookup: f.lookup, capacity: matchingTimesCap}

	got, complete, err := s.window(context.Background(), start, end)

	if err != nil || !complete {
		t.Fatalf("complete %v, err %v", complete, err)
	}
	if want := all[100:2201]; !slices.Equal(got, want) {
		t.Fatalf("got %d times from %s to %s; want %d from %s to %s, each once",
			len(got), got[0], got[len(got)-1], len(want), want[0], want[len(want)-1])
	}
	// The first page opens a second early; each next one at the last time
	// the page before listed.
	wantStarts := []time.Time{start.Add(-time.Second), all[1099], all[2099]}
	if !slices.EqualFunc(f.starts, wantStarts, time.Time.Equal) || s.calls != 3 {
		t.Fatalf("pages asked from %v in %d calls; want %v", f.starts, s.calls, wantStarts)
	}
}
