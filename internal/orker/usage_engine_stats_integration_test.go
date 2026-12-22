//go:build integration

package orker_test

import (
	"context"
	"encoding/json/v2"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// usageAttemptCapture is a PhaseObserver that records one attempt's
// AttemptOutcome, including the measured usage the attempt record carries.
type usageAttemptCapture struct {
	mu      sync.Mutex
	ended   bool
	outcome orker.AttemptOutcome
}

func (c *usageAttemptCapture) Begin(
	ctx context.Context, in *orkstackv1.ExecuteTaskInput, attempt int32,
) (context.Context, orker.AttemptObserver) {
	return ctx, usageAttemptObserver{capture: c}
}

type usageAttemptObserver struct{ capture *usageAttemptCapture }

func (o usageAttemptObserver) Phase(string) {}

func (o usageAttemptObserver) End(outcome orker.AttemptOutcome) {
	o.capture.mu.Lock()
	defer o.capture.mu.Unlock()
	o.capture.outcome = outcome
	o.capture.ended = true
}

func (c *usageAttemptCapture) result() (orker.AttemptOutcome, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.outcome, c.ended
}

// usageLife is one booted Orker's Activities configured like the usage
// integration tests need: a one-second sample interval, the source under
// test, and an observer that sees the attempt's measured usage.
func usageLife(
	ctx context.Context, t *testing.T, orkerID, workRoot string,
	runtime orker.ContainerRuntime, source orker.UsageSource, phases orker.PhaseObserver,
) *orker.Activities {
	t.Helper()
	store, err := artifacts.NewLocalStore(t.TempDir())
	must.OK(t, err)
	t.Cleanup(func() { _ = store.Close() })
	activities := orker.NewActivitiesWithOptions(store, orker.Options{
		Runtime: runtime, OrkerID: orkerID, WorkRoot: workRoot,
		Commits: artifacts.NewMemoryCommitStore(), Refs: artifacts.MemoryRefPredictor{},
		UsageSource: source, UsageSampleInterval: time.Second, Phases: phases,
	})
	orker.SetRemovalRetryEvery(activities, time.Hour)
	must.OKf(t, activities.Boot(ctx), "Boot")
	t.Cleanup(activities.Close)
	return activities
}

// usageAttempt is one succeeded attempt against the nested daemon, with the
// outcome its observer saw and the times GetUsage folds.
type usageAttempt struct {
	outcome           orker.AttemptOutcome
	started, finished time.Time
}

// runUsageAttempt runs one task to success. Measurement is best-effort: an
// attempt whose usage could not be read must still succeed.
func runUsageAttempt(
	ctx context.Context, t *testing.T, activities *orker.Activities,
	capture *usageAttemptCapture, taskID, script string,
) usageAttempt {
	t.Helper()
	in := removalInput(t, taskID, "/bin/sh", "-c", script)
	in.CommitUri = "mem://commits/" + in.GetRunId() + "/commit.json"
	started := time.Now()
	_, err := activities.Dispatcher().Execute(ctx, in)
	finished := time.Now()
	if err != nil {
		t.Fatalf("Execute(%s) = %v; measurement must never fail a task", taskID, err)
	}
	outcome, ended := capture.result()
	if !ended {
		t.Fatalf("the attempt observer never heard End")
	}
	if outcome.Reason != "" || outcome.Canceled {
		t.Fatalf("attempt ended %+v; want success", outcome)
	}
	if outcome.Usage == nil {
		t.Fatalf("the attempt outcome carried no MeasuredUsage")
	}
	return usageAttempt{outcome: outcome, started: started, finished: finished}
}

const usageBusyScript = `i=0; while [ "$i" -lt 300000 ]; do i=$((i+1)); done; sleep 2; printf '{}' > /orkstack/output/values.json`

// TestIntegration_Usage_EngineStatsFieldsOnPinnedDind pins the fields the
// pinned Docker daemon (the bases' dind digest, Docker 29.9.3) returns from
// the engine stats API on cgroup v2, as the reader reads them: the container
// id, a non-zero read time, cpu_stats.cpu_usage.total_usage,
// memory_stats.usage and memory_stats.limit, and the peak field when the
// engine includes one (memory_stats.max_usage). It also runs the real boot
// proof (/_ping and /info over dial-stdio) and checks a wrong id is 404 and
// an id the engine no longer holds reads as gone.
func TestIntegration_Usage_EngineStatsFieldsOnPinnedDind(t *testing.T) {
	requireDocker(t)
	if onPodman(t) {
		t.Log("engine stats is Docker-only; this spike runs on the pinned dind")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	workRoot := removalWorkRoot(t, "usage-spike")
	host, _, _ := nestedDaemon(ctx, t, workRoot, "")
	t.Setenv("DOCKER_HOST", host)
	cli := containerCLI(t)
	requireProbeImage(ctx, t, cli)

	const memoryLimit = 64 << 20
	out, err := exec.CommandContext(ctx, cli, "run", "--detach", "--init", "--memory", "64m",
		"--cpus", "0.5", "--network", "none", orker.BindProbeImage,
		"/bin/sh", "-c", "dd if=/dev/zero of=/dev/shm/usage bs=1M count=16 2>/dev/null; while :; do :; done").Output()
	must.OKf(t, err, "start the spike's container on the pinned dind")
	id := strings.TrimSpace(string(out))
	removed := false
	t.Cleanup(func() {
		if !removed {
			_ = exec.Command(cli, "rm", "--force", "--volumes", id).Run()
		}
	})

	runtime := orker.NewDockerRuntime()
	runtime.CLI = orker.CLIDocker
	permanent, err := orker.ProveUsageEngine(ctx, runtime)
	must.OKf(t, err, "prove the engine stats route on the pinned dind")
	if permanent {
		t.Fatal("the Docker CLI driving the Docker engine was called permanently unable to serve engine stats")
	}
	read, method, err := orker.LocateUsageWithSource(ctx, runtime, orker.ContainerID(id), orker.UsageSourceEngine)
	must.OKf(t, err, "locate the engine stats reader")
	if method != "engine-stats" {
		t.Fatalf("method = %q; want engine-stats", method)
	}
	var got orker.UsageReading
	deadline := time.Now().Add(30 * time.Second)
	for {
		got, err = read()
		if err == nil && got.CPUSeconds > 0 && got.Memory > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("engine stats on the pinned dind = (%+v, %v); want cpu and memory above zero", got, err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}

	raw, status, err := orker.EngineStatsRawForTest(ctx, runtime, orker.ContainerID(id))
	must.OKf(t, err, "read the raw engine stats answer")
	if status != 200 {
		t.Fatalf("raw engine stats status = %d; want 200", status)
	}
	var fields struct {
		ID   *string `json:"id"`
		Read *string `json:"read"`
		CPU  *struct {
			CPUUsage *struct {
				TotalUsage *int64 `json:"total_usage"`
			} `json:"cpu_usage"`
		} `json:"cpu_stats"`
		Memory *struct {
			Usage    *int64 `json:"usage"`
			Limit    *int64 `json:"limit"`
			MaxUsage *int64 `json:"max_usage"`
		} `json:"memory_stats"`
	}
	if err := json.Unmarshal(raw, &fields, json.RejectUnknownMembers(false)); err != nil {
		t.Fatalf("raw engine stats %s: %v", raw, err)
	}
	if fields.ID == nil || *fields.ID != id {
		t.Errorf("raw stats id = %v; want %q", fields.ID, id)
	}
	if fields.Read == nil {
		t.Fatal("raw engine stats answer has no read time")
	}
	readAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(*fields.Read))
	if err != nil || readAt.IsZero() {
		t.Errorf("raw read time %q = %v, %v; want a non-zero RFC3339Nano instant", *fields.Read, readAt, err)
	}
	if fields.CPU == nil || fields.CPU.CPUUsage == nil || fields.CPU.CPUUsage.TotalUsage == nil {
		t.Fatal("raw engine stats answer has no cpu_stats.cpu_usage.total_usage")
	}
	if *fields.CPU.CPUUsage.TotalUsage <= 0 {
		t.Errorf("raw cpu.total_usage = %d; want above zero", *fields.CPU.CPUUsage.TotalUsage)
	}
	decoded, err := orker.DecodeEngineStatsForTest(raw, id, 0)
	must.OKf(t, err, "decode the pinned raw engine stats answer")
	if math.Abs(decoded.CPUSeconds-float64(*fields.CPU.CPUUsage.TotalUsage)/1e9) > 1e-9 {
		t.Errorf("decoded cpu = %v; raw total_usage/1e9 = %v", decoded.CPUSeconds, float64(*fields.CPU.CPUUsage.TotalUsage)/1e9)
	}
	if fields.Memory == nil || fields.Memory.Usage == nil || fields.Memory.Limit == nil {
		t.Fatal("raw engine stats answer has no memory_stats.usage or memory_stats.limit")
	}
	if *fields.Memory.Usage <= 0 || decoded.Memory != *fields.Memory.Usage {
		t.Errorf("memory usage: raw %d, decoded %d; want the same positive value", *fields.Memory.Usage, decoded.Memory)
	}
	if *fields.Memory.Limit != memoryLimit || decoded.Limit != memoryLimit || got.Limit != memoryLimit {
		t.Errorf("memory limit: raw %d, decoded %d, live %d; want %d", *fields.Memory.Limit, decoded.Limit, got.Limit, memoryLimit)
	}
	// The peak field when the engine includes one; Docker 29.9.3 on cgroup v2
	// returns no max_usage, so the peak is the current usage it reported.
	if fields.Memory.MaxUsage != nil {
		if !decoded.PeakRead || decoded.MemoryPeak != *fields.Memory.MaxUsage {
			t.Errorf("with max_usage %d: decoded peak = %d (peak_read=%v); want it used",
				*fields.Memory.MaxUsage, decoded.MemoryPeak, decoded.PeakRead)
		}
		t.Logf("observed: Docker returned max_usage=%d", *fields.Memory.MaxUsage)
	} else {
		if decoded.PeakRead || decoded.MemoryPeak != decoded.Memory {
			t.Errorf("without max_usage: decoded peak = %d (peak_read=%v), memory = %d; want current usage, not exact",
				decoded.MemoryPeak, decoded.PeakRead, decoded.Memory)
		}
		t.Logf("observed: Docker 29.9.3 on cgroup v2 returned no max_usage; peak falls back to current usage (%d)", decoded.Memory)
	}
	if got.CPUSeconds <= 0 || got.Memory <= 0 {
		t.Errorf("live reader returned cpu=%v memory=%d; want both above zero", got.CPUSeconds, got.Memory)
	}

	// Wrong id (well-formed 64 hex, no such container) is 404.
	wrong := strings.Repeat("0", 64)
	_, wrongStatus, err := orker.EngineStatsRawForTest(ctx, runtime, orker.ContainerID(wrong))
	must.OKf(t, err, "read a wrong container id's stats")
	if wrongStatus != 404 {
		t.Errorf("stats of a wrong id answered %d; want 404", wrongStatus)
	}

	// A removed container reads as gone, never as the last numbers again.
	must.OKf(t, exec.CommandContext(ctx, cli, "rm", "--force", "--volumes", id).Run(), "remove the spike container")
	removed = true
	if _, err := read(); err == nil {
		t.Errorf("a read of a removed container succeeded; want it to say the container is gone")
	} else {
		t.Logf("observed: a read of the removed container fails: %v", err)
	}
}

// deadDockerHost returns a tcp:// URL on a loopback port nothing listens on.
func deadDockerHost(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must.OK(t, err)
	addr := listener.Addr().String()
	must.OK(t, listener.Close())
	return "tcp://" + addr
}

// usageDeadDialWrapper writes a docker CLI wrapper that passes every call to
// the real CLI, except that once marker exists it points `system dial-stdio`
// at a dead endpoint. It makes the engine stats route fail after a successful
// boot proof without touching the container runtime's own calls.
func usageDeadDialWrapper(t *testing.T, marker string) string {
	t.Helper()
	wrapper := filepath.Join(t.TempDir(), "docker")
	body := "#!/bin/sh\n" +
		`if [ "$1" = "system" ] && [ "$2" = "dial-stdio" ] && [ -e "$ORK_E111_MARKER" ]; then ` +
		`DOCKER_HOST="$ORK_E111_DEAD_HOST" exec "$ORK_E111_REAL_DOCKER" "$@"; fi` + "\n" +
		`exec "$ORK_E111_REAL_DOCKER" "$@"` + "\n"
	if err := os.WriteFile(wrapper, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return wrapper
}

// TestIntegration_Usage_EngineStatsWhenTheEngineIsNested runs real tasks on a
// nested Docker daemon, reached on tcp://127.0.0.1 through the CLI's own
// dial-stdio. The Orker cannot see the nested daemon's cgroups.
//
//   - auto moves the attempt to engine stats: ENGINE_STATS, cpu and memory
//     above zero, peak never exact; GetUsage folds it as measured with CPU
//     above zero (the same engine.FoldUsage GetUsage answers through);
//   - usage_source=cgroup keeps CGROUP_NOT_VISIBLE there;
//   - a CLI whose engine stats dial-stdio points at a dead endpoint records
//     ENGINE_STATS_UNAVAILABLE without failing the task's attempt.
func TestIntegration_Usage_EngineStatsWhenTheEngineIsNested(t *testing.T) {
	requireDocker(t)
	if onPodman(t) {
		t.Log("engine stats is Docker-only; the nested-daemon test needs the Docker CLI and engine")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	workRoot := removalWorkRoot(t, "usage-nested")
	host, _, _ := nestedDaemon(ctx, t, workRoot, "")
	t.Setenv("DOCKER_HOST", host)
	cli := containerCLI(t)
	requireProbeImage(ctx, t, cli)

	t.Run("auto measures the attempt with ENGINE_STATS and GetUsage counts it", func(t *testing.T) {
		capture := &usageAttemptCapture{}
		activities := usageLife(ctx, t, proof.OrkerID("usage-nested-auto"), workRoot,
			orker.NewDockerRuntime(), orker.UsageSourceAuto, capture)
		attempt := runUsageAttempt(ctx, t, activities, capture, "usage_auto", usageBusyScript)
		m := attempt.outcome.Usage
		if m.GetMethod() != orkstackv1.MeasurementMethod_MEASUREMENT_METHOD_ENGINE_STATS {
			t.Fatalf("method = %v; want ENGINE_STATS (usage=%v)", m.GetMethod(), m)
		}
		if m.GetCpuSeconds() <= 0 {
			t.Errorf("cpu_seconds = %v; want above zero", m.GetCpuSeconds())
		}
		if m.GetMemoryPeakBytes() <= 0 {
			t.Errorf("memory_peak_bytes = %d; want above zero", m.GetMemoryPeakBytes())
		}
		if m.GetMemoryPeakExact() {
			t.Errorf("memory_peak_exact = true; engine stats has no final kernel peak")
		}
		if m.GetSamples() < 1 {
			t.Errorf("samples = %d; want at least one engine stats reading", m.GetSamples())
		}
		if !attempt.outcome.UsageEngineFallback {
			t.Errorf("usage_engine_fallback = false; want true when auto moved a cgroup-not-visible attempt to engine stats")
		}
		t.Logf("observed: ENGINE_STATS cpu %.3fs, memory %d bytes (peak exact %v), %d samples, fallback %v",
			m.GetCpuSeconds(), m.GetMemoryPeakBytes(), m.GetMemoryPeakExact(), m.GetSamples(),
			attempt.outcome.UsageEngineFallback)

		// GetUsage (internal/api/usage.go) folds records through
		// engine.FoldUsage; feed it the attempt record this real attempt's
		// MeasuredUsage belongs on.
		record := &orkstackv1.TaskAttempt{
			StartedAt:  timestamppb.New(attempt.started),
			FinishedAt: timestamppb.New(attempt.finished),
			Resources:  &orkstackv1.ReservedResources{Cpu: 1, MemoryBytes: 1 << 30},
			Measured:   m,
		}
		sample := engine.TaskSample{
			RunID: "r", Orkflow: "o", TaskID: "t", Pool: "main",
			Observed: true, Attempts: 1, Records: []*orkstackv1.TaskAttempt{record},
		}
		total, _, _ := engine.FoldUsage([]engine.UsageRun{{
			RunID: "r", Orkflow: "o", Tasks: []engine.UsageTask{engine.UsageOfTask(sample)},
		}}, nil)
		if total.GetAttemptsMeasured() != 1 || total.GetMeasuredCpuSeconds() <= 0 ||
			total.GetAttemptsUnmeasured() != 0 {
			t.Fatalf("GetUsage fold = measured %d, cpu %.3f, unmeasured %d; want 1 measured with CPU above zero",
				total.GetAttemptsMeasured(), total.GetMeasuredCpuSeconds(), total.GetAttemptsUnmeasured())
		}
		if total.GetMemoryPeakBytesMax() <= 0 {
			t.Errorf("GetUsage memory_peak_bytes_max = %d; want above zero", total.GetMemoryPeakBytesMax())
		}
		if got := total.GetMemoryUtilizationAttempts(); got != 0 {
			t.Errorf("GetUsage memory_utilization_attempts = %d; an ENGINE_STATS peak must not enter the percentiles", got)
		}
	})

	t.Run("usage_source cgroup stays CGROUP_NOT_VISIBLE", func(t *testing.T) {
		capture := &usageAttemptCapture{}
		activities := usageLife(ctx, t, proof.OrkerID("usage-nested-cgroup"), workRoot,
			orker.NewDockerRuntime(), orker.UsageSourceCgroup, capture)
		attempt := runUsageAttempt(ctx, t, activities, capture, "usage_cgroup", usageBusyScript)
		m := attempt.outcome.Usage
		if m.GetMethod() != orkstackv1.MeasurementMethod_MEASUREMENT_METHOD_UNMEASURED ||
			m.GetUnmeasuredReason() != orkstackv1.UnmeasuredReason_UNMEASURED_REASON_CGROUP_NOT_VISIBLE {
			t.Fatalf("usage = %v; want UNMEASURED CGROUP_NOT_VISIBLE", m)
		}
		if attempt.outcome.UsageEngineFallback {
			t.Errorf("usage_engine_fallback = true; cgroup source never falls back to engine stats")
		}
		t.Logf("observed: usage_source=cgroup on the nested daemon: %v", m.GetUnmeasuredReason())
	})

	t.Run("dial-stdio to a dead endpoint records ENGINE_STATS_UNAVAILABLE", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "dead")
		wrapper := usageDeadDialWrapper(t, marker)
		t.Setenv("ORK_E111_REAL_DOCKER", cli)
		t.Setenv("ORK_E111_MARKER", marker)
		t.Setenv("ORK_E111_DEAD_HOST", deadDockerHost(t))
		runtime := &orker.DockerRuntime{Bin: wrapper, CLI: orker.CLIDocker}
		capture := &usageAttemptCapture{}
		// Boot proves the route while the marker is absent; then dial-stdio
		// is pointed at a dead endpoint for the attempt only.
		activities := usageLife(ctx, t, proof.OrkerID("usage-nested-dead"), workRoot,
			runtime, orker.UsageSourceEngine, capture)
		if err := os.WriteFile(marker, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		attempt := runUsageAttempt(ctx, t, activities, capture, "usage_dead",
			`printf '{}' > /orkstack/output/values.json; sleep 1`)
		m := attempt.outcome.Usage
		if m.GetMethod() != orkstackv1.MeasurementMethod_MEASUREMENT_METHOD_UNMEASURED ||
			m.GetUnmeasuredReason() != orkstackv1.UnmeasuredReason_UNMEASURED_REASON_ENGINE_STATS_UNAVAILABLE {
			t.Fatalf("usage = %v; want UNMEASURED ENGINE_STATS_UNAVAILABLE", m)
		}
		if attempt.outcome.UsageEngineFallback {
			t.Errorf("usage_engine_fallback = true; explicit engine source is not a fallback")
		}
		t.Logf("observed: dead dial-stdio endpoint: task succeeded with usage %v", m.GetUnmeasuredReason())
	})
}
