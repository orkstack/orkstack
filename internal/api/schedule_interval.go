package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// What a fire tells its run (docs/ORKFLOW_SCHEDULES.md, "What a fire tells
// its run"). OrkStack computes no fire time (AGENTS.md §2.1): it reads the
// schedule's matching times from the cluster, which evaluates the spec, and
// compares them with the time the cluster stamped on the fire.
//
// What the cluster answers was established on a real one, with the
// go.temporal.io/api v1.64.3 and sdk v1.51.0 go.mod pins and the development
// stack's Temporal (E86 PR-0, S9, 2026-12-01): the stamp is the spec's slot,
// jitter not included; the matching times are jittered, each the same on
// every call; one call lists at most 1000 times, the earliest, with no
// paging. A fire time at the window's START bound is not listed, while one
// at its end is: TestIntegration_ScheduleFireReadsTheClustersMatchingTimes,
// run 2026-12-01 19:34 CST on 78bddd6d3, failed its "jittered" case (the
// window [N, N+J] missed slot N's own jittered time) and its "the first fire
// time" case ([start_at, N] with N = start_at listed nothing), while its
// on-time, by-hand and both DST cases, whose windows end at N, passed. That
// test is the authority on the cluster's answers; the unit fake follows it.

const (
	// matchingTimesCap is the most times one ListScheduleMatchingTimes call
	// returns. An answer that long was cut short.
	matchingTimesCap = 1000
	// matchingTimesCalls bounds the calls of one lookup: enough for a window
	// doubling from two minutes to five years, which covers a yearly Feb 29.
	matchingTimesCalls = 24
	// matchingTimesCallTimeout bounds one call.
	matchingTimesCallTimeout = 2 * time.Second
	// matchingTimesBudget bounds one lookup, inside the preparation's own
	// 30 s attempt.
	matchingTimesBudget = 15 * time.Second
	// matchingTimesHorizon is how far back a lookup looks for the fire time
	// before this one.
	matchingTimesHorizon = 5 * 366 * 24 * time.Hour
	// matchingTimesFirstWindow is the smallest window a lookup asks.
	matchingTimesFirstWindow = 2 * time.Minute
)

// matchingTimesFunc lists a schedule's matching times within [start, end],
// in order: ListScheduleMatchingTimes on the fire's own schedule.
type matchingTimesFunc func(ctx context.Context, start, end time.Time) ([]time.Time, error)

// fireFacts is what a fire's preparation knows before it asks the cluster.
type fireFacts struct {
	// Nominal is the cluster's stamp: TemporalScheduledStartTime.
	Nominal time.Time
	// FiredAt is when the fire workflow started.
	FiredAt time.Time
	// Jitter and Interval are the schedule's spec's; TimeZone its zone, empty
	// for UTC; StartAt its start_at, zero when unbounded.
	Jitter   time.Duration
	Interval time.Duration
	TimeZone string
	StartAt  time.Time
}

// deriveScheduleFire is what a fire tells its run, from the facts and the
// schedule's matching times. An error is a lookup that could not be made
// within its budget, or a time zone that cannot be loaded.
func deriveScheduleFire(ctx context.Context, f fireFacts, lookup matchingTimesFunc) (*orkstackv1.RunScheduleFire, error) {
	return deriveScheduleFireWith(ctx, f, lookup, matchingTimesCap)
}

// deriveScheduleFireWith is deriveScheduleFire with the cluster's cap given,
// so a test can reach it with a few times.
func deriveScheduleFireWith(ctx context.Context, f fireFacts, lookup matchingTimesFunc, capacity int) (*orkstackv1.RunScheduleFire, error) {
	zoneName := f.TimeZone
	if zoneName == "" {
		zoneName = "UTC"
	}
	zone, err := time.LoadLocation(zoneName)
	if err != nil {
		return nil, fmt.Errorf("load the schedule's time zone %q: %w", zoneName, err)
	}
	out := &orkstackv1.RunScheduleFire{
		NominalTime:      timestamppb.New(f.Nominal),
		NominalTimeLocal: f.Nominal.In(zone).Format(time.RFC3339),
		FiredAt:          timestamppb.New(f.FiredAt),
		TimeZone:         zoneName,
		Kind:             orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_BY_HAND,
	}
	ctx, cancel := context.WithTimeout(ctx, matchingTimesBudget)
	defer cancel()
	s := &matchingSearch{lookup: lookup, capacity: capacity}

	if !f.StartAt.IsZero() && f.StartAt.After(f.Nominal) {
		// A fire before the spec's first time (by hand): no fire time can
		// explain it, and none precedes it.
		out.DataIntervalAbsent = orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME
		return out, nil
	}
	if f.Jitter > 0 {
		// The listed times are jittered (E86B-1): one window classifies the
		// fire, and no interval has clean bounds.
		times, complete, err := s.window(ctx, f.Nominal, f.Nominal.Add(f.Jitter))
		if err != nil {
			return nil, err
		}
		if !complete && len(times) == 0 {
			return nil, errors.New("read the schedule's matching times: the call budget was spent on one window")
		}
		if len(times) > 0 {
			out.Kind = orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED
		}
		out.DataIntervalAbsent = orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_JITTERED
		return out, nil
	}

	// No jitter: the listed times are the spec's slots. Find the two latest
	// at or before the nominal time, widening the window until they are
	// found, start_at cuts the search off, or five years or the budget are
	// spent.
	w := max(2*f.Interval, matchingTimesFirstWindow)
	for {
		start := f.Nominal.Add(-w)
		cutOff := !f.StartAt.IsZero() && !start.After(f.StartAt)
		if cutOff {
			start = f.StartAt
		}
		times, complete, err := s.window(ctx, start, f.Nominal)
		if err != nil {
			return nil, err
		}
		n := len(times)
		if complete && n > 0 && times[n-1].Equal(f.Nominal) {
			out.Kind = orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED
		}
		switch {
		case !complete:
			// The budget ran out before the window's end, so the times nearest
			// the nominal one were never listed: nothing is known of them.
			// Asking for the nominal time alone still classifies the fire.
			out.DataIntervalAbsent = orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED
			// The window kept one call of the budget for it. The cluster lists
			// no time at the start bound, so it starts a second early.
			at, err := s.call(ctx, f.Nominal.Add(-time.Second), f.Nominal)
			if err != nil {
				return nil, err
			}
			if slices.ContainsFunc(at, f.Nominal.Equal) {
				out.Kind = orkstackv1.ScheduleFireKind_SCHEDULE_FIRE_KIND_SCHEDULED
			}
			return out, nil
		case n >= 2:
			out.DataInterval = dataInterval(times[n-2], times[n-1], zone)
			return out, nil
		case cutOff:
			out.DataIntervalAbsent = orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_FIRST_FIRE_TIME
			return out, nil
		case w >= matchingTimesHorizon:
			out.DataIntervalAbsent = orkstackv1.DataIntervalAbsence_DATA_INTERVAL_ABSENCE_SEARCH_EXHAUSTED
			return out, nil
		}
		w = min(2*w, matchingTimesHorizon)
	}
}

// matchingSearch asks the cluster within the lookup's call budget.
type matchingSearch struct {
	lookup   matchingTimesFunc
	capacity int
	calls    int
}

// window is every listed time within [start, end], asking again from just
// after the last time of an answer the cap cut short. The cluster does not
// list a time at its start bound, so the first call starts a second early
// and what it lists before start is dropped. complete is false when the call
// budget ran out first, keeping one call for the fire's classification;
// times is then what was listed so far.
func (s *matchingSearch) window(ctx context.Context, start, end time.Time) (times []time.Time, complete bool, err error) {
	defer func() {
		times = slices.DeleteFunc(times, func(t time.Time) bool { return t.Before(start) })
	}()
	from := start.Add(-time.Second)
	for {
		if s.calls >= matchingTimesCalls-1 {
			return times, false, nil
		}
		got, err := s.call(ctx, from, end)
		if err != nil {
			return nil, false, err
		}
		times = append(times, got...)
		if len(got) < s.capacity {
			return times, true, nil
		}
		// The start bound is not listed, so the next page asks from the last
		// time listed: nothing after it is skipped.
		from = got[len(got)-1]
		if !from.Before(end) {
			return times, true, nil
		}
	}
}

// call is one lookup, counted and bounded by its own timeout.
func (s *matchingSearch) call(ctx context.Context, start, end time.Time) ([]time.Time, error) {
	s.calls++
	callCtx, cancel := context.WithTimeout(ctx, matchingTimesCallTimeout)
	defer cancel()
	got, err := s.lookup(callCtx, start, end)
	if err != nil {
		return nil, fmt.Errorf("read the schedule's matching times: %w", err)
	}
	return got, nil
}

// dataInterval is [start, end) with its local renderings in zone.
func dataInterval(start, end time.Time, zone *time.Location) *orkstackv1.DataInterval {
	return &orkstackv1.DataInterval{
		Start:      timestamppb.New(start),
		End:        timestamppb.New(end),
		StartLocal: start.In(zone).Format(time.RFC3339),
		EndLocal:   end.In(zone).Format(time.RFC3339),
		StartDate:  start.In(zone).Format(time.DateOnly),
		EndDate:    end.In(zone).Format(time.DateOnly),
	}
}
