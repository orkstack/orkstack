//go:build integration

package engine_test

import (
	"context"
	"time"
)

// hourlyMatcher stands in for the cluster's matching times: a schedule that
// fires on every hour, listed within [start, end] as the cluster lists them.
type hourlyMatcher struct{}

func (hourlyMatcher) MatchingTimes(_ context.Context, _, _ string, start, end time.Time) ([]time.Time, error) {
	var out []time.Time
	for t := start.Truncate(time.Hour); !t.After(end) && len(out) < 1000; t = t.Add(time.Hour) {
		if !t.Before(start) {
			out = append(out, t)
		}
	}
	return out, nil
}
