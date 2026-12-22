package orker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// oomUsageRuntime is statusRuntime whose container's cgroup can be located and
// read: the shape a measured attempt has when the runtime denies an OOM kill
// its cgroup counted.
type oomUsageRuntime struct {
	statusRuntime
	reads []cgroupReading
}

func (r *oomUsageRuntime) usageLocator(ContainerID, cgroupHost, UsageSource) func(context.Context) (cgroupReader, usageMethod, error) {
	return func(context.Context) (cgroupReader, usageMethod, error) {
		return (&scriptedCgroup{readings: r.reads}).read, usageCgroupV2, nil
	}
}

// TestDispatcher_ExitAfterOOMKillFailsContainerOOMKilled: a runtime that says
// the kernel killed a process in the container for memory gives the new
// reason and names what to raise; an unknown answer keeps CONTAINER_EXIT_NONZERO
// with its note; a stop from outside still wins; and a cgroup count the
// runtime denied stays CONTAINER_EXIT_NONZERO with the count named and
// warned about.
func TestDispatcher_ExitAfterOOMKillFailsContainerOOMKilled(t *testing.T) {
	policy := DefaultSecurityPolicy()
	_, memory, resFailure := policy.ResolveResources(nil)
	if resFailure != nil {
		t.Fatalf("default resources: %v", resFailure)
	}
	for _, tt := range []struct {
		name       string
		task       string
		status     ExitStatus
		reads      []cgroupReading
		wantReason string
		wantInMsg  []string
		wantWarn   string
	}{
		{
			name:       "the runtime reports an OOM kill",
			task:       "oom_reported",
			status:     ExitStatus{Code: 137, OOMKilled: true},
			wantReason: ReasonContainerOOMKilled,
			wantInMsg:  []string{"exited 137", "the kernel killed a process in it", "memory limit of " + memory, "raise `resources.memory`"},
		},
		{
			name:       "the runtime cannot say",
			task:       "oom_unknown",
			status:     ExitStatus{Code: 137, OOMUnknown: "exit 1: inspect refused"},
			wantReason: ReasonContainerExitNonzero,
			wantInMsg:  []string{"exited 137", "the runtime could not say whether the kernel killed it for exceeding its memory limit (it answered: exit 1: inspect refused)"},
		},
		{
			name:       "stopped from outside wins over an OOM kill",
			task:       "oom_stopped_outside",
			status:     ExitStatus{Code: 137, OOMKilled: true, StoppedFromOutside: true},
			wantReason: ReasonContainerStoppedByRuntime,
			wantInMsg:  []string{"exited 137", "after its runtime was stopping it"},
		},
		{
			name:       "the runtime denies an OOM kill its cgroup counted",
			task:       "oom_cgroup_counted",
			status:     ExitStatus{Code: 137},
			reads:      []cgroupReading{{cpuSeconds: 1, memory: 10, memoryPeak: 20, peakRead: true, limit: 32 << 20, oomKills: 2}},
			wantReason: ReasonContainerExitNonzero,
			wantInMsg:  []string{"exited 137", "the container's cgroup counted 2 kills for memory, which the runtime did not report"},
			wantWarn:   "cgroup counted",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var runtime ContainerRuntime = &statusRuntime{status: tt.status}
			dispatcher := newAttemptDispatcher(t, runtime, artifacts.NewMemoryAttemptStore())
			if tt.reads != nil {
				dispatcher.Runtime = &oomUsageRuntime{statusRuntime: statusRuntime{status: tt.status}, reads: tt.reads}
				dispatcher.UsageSampleInterval = 5 * time.Second
			}
			var logs bytes.Buffer
			dispatcher.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			commits := artifacts.NewMemoryCommitStore()
			dispatcher.Commits = commits
			in := baseExportInput(tt.task)
			key, err := artifacts.CommitKey("default", in.GetRunId(), in.GetTaskId())
			must.OK(t, err)
			in.CommitUri = "mem://commits/" + key

			_, err = dispatcher.Execute(context.Background(), in)

			if err == nil {
				t.Fatalf("Execute succeeded, want %s", tt.wantReason)
			}
			message := err.Error()
			if !strings.Contains(message, tt.wantReason) {
				t.Errorf("Execute = %q, want %s", message, tt.wantReason)
			}
			for _, want := range tt.wantInMsg {
				if !strings.Contains(message, want) {
					t.Errorf("Execute = %q, want it to say %q", message, want)
				}
			}
			var app *temporal.ApplicationError
			if !errors.As(err, &app) {
				t.Fatalf("Execute error = %T, want *temporal.ApplicationError", err)
			}
			if app.Type() != CategoryFor(tt.wantReason) {
				t.Errorf("error type = %q, want category %q", app.Type(), CategoryFor(tt.wantReason))
			}
			if tt.wantReason == ReasonContainerOOMKilled && app.NonRetryable() {
				t.Error("CONTAINER_OOM_KILLED is not retryable under the task's policy")
			}
			got := logs.String()
			if tt.wantWarn != "" {
				if !strings.Contains(got, "level=WARN") || !strings.Contains(got, tt.wantWarn) || !strings.Contains(got, "oom_kills=2") {
					t.Errorf("log = %q, want a WARN carrying %q and the count", got, tt.wantWarn)
				}
			} else if strings.Contains(got, "level=WARN") {
				t.Errorf("log = %q, want no warning", got)
			}
			if commit, err := commits.Get(context.Background(), in.GetCommitUri()); err == nil {
				t.Errorf("a failed attempt committed: %+v", commit)
			}
			if detail := failureDetailOf(t, err); detail.GetReasonCode() != tt.wantReason {
				t.Errorf("failure detail reason = %q, want %q", detail.GetReasonCode(), tt.wantReason)
			}
		})
	}
}
