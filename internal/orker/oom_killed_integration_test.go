//go:build integration

package orker_test

import (
	"context"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker"
)

// TestIntegration_ContainerExit_OOMKilledFailsContainerOOMKilled: a task that
// exceeds its memory limit is killed by the kernel and fails the new reason
// CONTAINER_OOM_KILLED, not CONTAINER_EXIT_NONZERO. Its rows pin what the
// runtime reports for a process killed by the kernel under a container whose
// init exits non-zero as well: the container's memory slot is 32Mi, and the
// allocation grows four times that so swap cannot absorb it.
func TestIntegration_ContainerExit_OOMKilledFailsContainerOOMKilled(t *testing.T) {
	requireDocker(t)
	const allocate = `x=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa; while [ ${#x} -lt 134217728 ]; do x="$x$x"; done; echo "allocated ${#x} bytes without being killed" >&2`
	for _, tt := range []struct {
		name   string
		script string
		want   string
	}{
		{
			name:   "workload-exceeds-memory-limit",
			script: allocate + "; exit 1",
			want:   "exited 137",
		},
		{
			name: "child-killed-init-exits-nonzero",
			// containerd reports a child's OOM through the shim's TaskOOM event;
			// when PID1 exits immediately after the child, the notification can
			// be lost before Docker records its OOM event or state. Keeping PID1
			// alive for a brief observation window lets the runtime publish it;
			// this is not a synchronization sleep for the assertion, and the
			// allocator child must really have died with SIGKILL first.
			script: `sh -c '` + allocate + `' & child=$!; ` +
				`status=0; wait "$child" || status=$?; ` +
				`if [ "$status" -ne 137 ]; then echo "allocator child exited $status, want 137" >&2; exit 70; fi; ` +
				`sleep 1; exit 7`,
			want: "exited 7",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dispatcher, _ := newDispatcher(t)
			in := baseInput(t, taskIDOf("oom-"+tt.name), "/bin/sh", "-c", tt.script)
			in.Resources = &orkstackv1.ResourceRequest{Cpu: "0.25", Memory: "32Mi"}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			_, err := dispatcher.Execute(ctx, in)
			if err == nil {
				t.Fatal("Execute succeeded; want CONTAINER_OOM_KILLED")
			}
			message := err.Error()
			if !strings.Contains(message, orker.ReasonContainerOOMKilled) {
				t.Fatalf("Execute = %v, want %s: the runtime reports this OOM kill", err, orker.ReasonContainerOOMKilled)
			}
			for _, want := range []string{tt.want, "the kernel killed a process in it", "memory limit of 32Mi", "raise `resources.memory`"} {
				if !strings.Contains(message, want) {
					t.Errorf("Execute = %v, want it to say %q", err, want)
				}
			}
			detail := failureDetail(t, err)
			if detail.GetReasonCode() != orker.ReasonContainerOOMKilled {
				t.Errorf("failure detail reason = %q, want %s", detail.GetReasonCode(), orker.ReasonContainerOOMKilled)
			}
			if detail.GetCategory() != orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED {
				t.Errorf("failure detail category = %v, want ACTIVITY_FAILED", detail.GetCategory())
			}
		})
	}
}
