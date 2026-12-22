package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// TestLiveUsageCells: a live reading prints cores and memory against its
// limit, stale ones say so, no rate yet is the dash, and an unavailable
// reading names why, never a 0.
func TestLiveUsageCells(t *testing.T) {
	cores := 1.5
	reading := func(u *orkstackv1.LiveUsage) *orkstackv1.LiveAttempt { return &orkstackv1.LiveAttempt{Usage: u} }
	for _, tc := range []struct {
		name        string
		live        *orkstackv1.LiveAttempt
		cpu, memory string
	}{
		{"no usage at all", &orkstackv1.LiveAttempt{}, dash, dash},
		{"a reading", reading(&orkstackv1.LiveUsage{Available: true, CpuCores: &cores, MemoryBytes: 64 << 20, MemoryLimitBytes: 1 << 30,
			SampledAt: timestamppb.Now()}), "1.50 cores", "64.0 MiB of 1.0 GiB"},
		{"no rate yet, no limit", reading(&orkstackv1.LiveUsage{Available: true, MemoryBytes: 512}), dash, "512 B"},
		{"stale", reading(&orkstackv1.LiveUsage{Available: true, CpuCores: &cores, MemoryBytes: 1024, Stale: true}), "1.50 cores (stale)", "1.0 KiB (stale)"},
		{"not visible", reading(&orkstackv1.LiveUsage{UnavailableReason: orkstackv1.LiveUsageUnavailableReason_LIVE_USAGE_UNAVAILABLE_REASON_CGROUP_NOT_VISIBLE}), "not visible", dash},
		{"no engine stats", reading(&orkstackv1.LiveUsage{UnavailableReason: orkstackv1.LiveUsageUnavailableReason_LIVE_USAGE_UNAVAILABLE_REASON_ENGINE_STATS_UNAVAILABLE}), "no engine stats", dash},
		{"a reason this build does not know", reading(&orkstackv1.LiveUsage{UnavailableReason: 42}), "unknown (42)", dash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cpu, memory := liveUsageCells(tc.live)
			if cpu != tc.cpu || memory != tc.memory {
				t.Fatalf("cells = %q, %q; want %q, %q", cpu, memory, tc.cpu, tc.memory)
			}
		})
	}
	for reason := range orkstackv1.LiveUsageUnavailableReason_name {
		if label := liveUsageReasonLabel(orkstackv1.LiveUsageUnavailableReason(reason)); strings.HasPrefix(label, "unknown") {
			t.Errorf("reason %d has no label", reason)
		}
	}
	for reason := range orkstackv1.UnmeasuredReason_name {
		if label := unmeasuredReasonLabel(orkstackv1.UnmeasuredReason(reason)); strings.HasPrefix(label, "for reason") {
			t.Errorf("unmeasured reason %d has no label", reason)
		}
	}
}

// TestUsageReasons_EveryEnumValueHasItsSlotMappingAndWords: each
// UnmeasuredReason has its own engine fold slot, each reason has orkctl's
// words, and every LiveUsageUnavailableReason and UnmeasuredReason has words
// in ui/src/lib/usageLive.ts too.
func TestUsageReasons_EveryEnumValueHasItsSlotMappingAndWords(t *testing.T) {
	ui, err := os.ReadFile("../../ui/src/lib/usageLive.ts")
	if err != nil {
		t.Fatalf("read ui/src/lib/usageLive.ts: %v", err)
	}
	uiText := string(ui)
	at := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	for value, name := range orkstackv1.UnmeasuredReason_name {
		r := orkstackv1.UnmeasuredReason(value)
		if label := unmeasuredReasonLabel(r); strings.HasPrefix(label, "for reason") {
			t.Errorf("%s has no orkctl words: %q", name, label)
		}
		record := &orkstackv1.TaskAttempt{
			Attempt: 1, StartedAt: timestamppb.New(at), FinishedAt: timestamppb.New(at.Add(time.Second)),
			Measured: &orkstackv1.MeasuredUsage{
				Method: orkstackv1.MeasurementMethod_MEASUREMENT_METHOD_UNMEASURED, UnmeasuredReason: r,
			},
		}
		task := engine.UsageOfTask(engine.TaskSample{
			RunID: "r", Orkflow: "o", TaskID: "t", Pool: "main", Observed: true, Attempts: 1,
			Records: []*orkstackv1.TaskAttempt{record},
		})
		if int(value) >= len(task.UnmeasuredBy) || task.UnmeasuredBy[value] != 1 {
			t.Errorf("%s (%d): engine slot = %v, want its own slot", name, value, task.UnmeasuredBy)
		}
		total, _, _ := engine.FoldUsage([]engine.UsageRun{{RunID: "r", CreatedAt: at, Orkflow: "o",
			Tasks: []engine.UsageTask{task}}}, nil)
		var count int64
		for _, got := range total.GetAttemptsUnmeasuredByReason() {
			if got.GetReason() == r {
				count += got.GetAttempts()
			}
		}
		if count != 1 {
			t.Errorf("%s (%d): folded into %v, want reason %d counted once", name, value, total.GetAttemptsUnmeasuredByReason(), value)
		}
		if want := "UnmeasuredReason." + strings.TrimPrefix(name, "UNMEASURED_REASON_"); !strings.Contains(uiText, want) {
			t.Errorf("ui/src/lib/usageLive.ts has no words for %s", name)
		}
	}
	for value, name := range orkstackv1.LiveUsageUnavailableReason_name {
		if label := liveUsageReasonLabel(orkstackv1.LiveUsageUnavailableReason(value)); strings.HasPrefix(label, "unknown") {
			t.Errorf("%s has no orkctl words: %q", name, label)
		}
		if want := "LiveUsageUnavailableReason." + strings.TrimPrefix(name, "LIVE_USAGE_UNAVAILABLE_REASON_"); !strings.Contains(uiText, want) {
			t.Errorf("ui/src/lib/usageLive.ts has no words for %s", name)
		}
	}
}

// TestUsageMeasuredNumbers: a row with nothing measured is dashes; an unset
// efficiency or percentile is the dash even when something was measured.
func TestUsageMeasuredNumbers(t *testing.T) {
	efficiency, p95 := 0.25, 0.905
	for _, tc := range []struct {
		name string
		row  *orkstackv1.UsageRow
		want []string
	}{
		{"nothing measured", &orkstackv1.UsageRow{CpuSeconds: 100}, []string{dash, dash, dash, dash}},
		{"measured, nothing to compare", &orkstackv1.UsageRow{AttemptsMeasured: 2, MeasuredCpuSeconds: 7, MemoryPeakBytesMax: 2048},
			[]string{"7", dash, "2.0 KiB", dash}},
		{"measured, compared", &orkstackv1.UsageRow{AttemptsMeasured: 2, MeasuredCpuSeconds: 7, CpuEfficiency: &efficiency,
			MemoryPeakBytesMax: 2048, MemoryUtilizationP95: &p95}, []string{"7", "25.0%", "2.0 KiB", "90.5%"}},
	} {
		got := usageMeasuredNumbers(tc.row)
		if strings.Join(got, "|") != strings.Join(tc.want, "|") {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}
