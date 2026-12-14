package main

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// Runs whose archive kept no task rows are left out of every figure derived
// from task rows. Each report says how many, in the sentences under its table
// (the UI prints the same ones from the same fields), and says nothing when
// there are none.

func TestStatsFooters_SayHowManyRunsHaveNoTaskRowsInTheirArchive(t *testing.T) {
	const reduced = "3 runs were archived without their task rows"
	cases := map[string]struct {
		with, without []string
		want          string
	}{
		"usage": {
			with:    usageFooter(&orkstackv1.GetUsageResponse{Total: &orkstackv1.UsageRow{}, RunsReduced: 3}),
			without: usageFooter(&orkstackv1.GetUsageResponse{Total: &orkstackv1.UsageRow{}}),
			want:    reduced + ": their tasks are NOT in these numbers",
		},
		"flakes": {
			with:    flakeFooter(&orkstackv1.GetFlakeIndexResponse{RunsReduced: 3, BodyKeyed: true}),
			without: flakeFooter(&orkstackv1.GetFlakeIndexResponse{BodyKeyed: true}),
			want:    reduced + ": their retries are NOT in any group above",
		},
		"failures": {
			with:    failureFooter(&orkstackv1.GetFailureBreakdownResponse{RunsReduced: 3}, orkstackv1.FailureCategory_FAILURE_CATEGORY_UNSPECIFIED),
			without: failureFooter(&orkstackv1.GetFailureBreakdownResponse{}, orkstackv1.FailureCategory_FAILURE_CATEGORY_UNSPECIFIED),
			want:    reduced + ": they are grouped as run-level failures, whatever failed them",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if !slices.Contains(tc.with, tc.want) {
				t.Errorf("footer = %q; want the line %q", tc.with, tc.want)
			}
			for _, line := range tc.without {
				if strings.Contains(line, "without their task rows") {
					t.Errorf("a report with no such run says %q", line)
				}
			}
		})
	}
}

func TestCacheStats_SaysHowManyRunsHaveNoTaskRowsInTheirArchive(t *testing.T) {
	var with, without bytes.Buffer
	must.OKf(t, renderCacheStats(&with, &orkstackv1.GetCacheStatsResponse{RunsInWindow: 4, RunsScanned: 4, RunsReduced: 3}), "render")
	must.OKf(t, renderCacheStats(&without, &orkstackv1.GetCacheStatsResponse{RunsInWindow: 4, RunsScanned: 4}), "render")
	if !strings.Contains(with.String(), "3 runs were archived without their task rows: their cache results are NOT counted") {
		t.Errorf("cache stats do not say it:\n%s", with.String())
	}
	if strings.Contains(without.String(), "without their task rows") {
		t.Errorf("cache stats with no such run say it:\n%s", without.String())
	}
}
