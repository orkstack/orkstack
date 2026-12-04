package orker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// validSpec is a container specification that satisfies the whole §9.2
// baseline, so a test can weaken exactly one thing and see it refused.
func validSpec() ContainerSpec {
	return ContainerSpec{
		Image:   "ghcr.io/acme/tool@sha256:" + strings.Repeat("a", 64),
		WorkDir: ContainerRoot,
		Mounts: []Mount{
			{Source: "/work/attempt/input", Destination: ContainerInput, ReadOnly: true},
			{Source: "/work/attempt/output", Destination: ContainerOutput},
		},
		TmpfsPath:           ContainerScratchTmp,
		TmpfsBytes:          1 << 20,
		Network:             NetworkNone,
		CPUs:                "2",
		Memory:              "4Gi",
		PidsLimit:           512,
		Labels:              map[string]string{"ork.run": "run-1", "ork.task": "build", "ork.orker": "orker-1"},
		ReadOnlyRootfs:      true,
		DropAllCapabilities: true,
		NoNewPrivileges:     true,
		SeccompProfile:      SeccompBuiltin,
		Init:                true,
	}
}

func argsString(t *testing.T, spec ContainerSpec) string {
	t.Helper()
	args, err := dockerCreateArgs(spec)
	must.OKf(t, err, "dockerCreateArgs")
	return strings.Join(args, " ")
}

// TestDockerCreateArgs_AppliesTheWholeEnforcedProfile asserts every line of
// §9.2 is actually on the command line.
//
// It is a rendering test rather than a daemon test on purpose: this is where a
// flag would go missing, and a missing flag is invisible in a container that
// starts and runs fine.
func TestDockerCreateArgs_AppliesTheWholeEnforcedProfile(t *testing.T) {
	rendered := argsString(t, validSpec())

	required := []string{
		"--read-only",
		"--cap-drop=ALL",
		"--security-opt no-new-privileges",
		"--security-opt seccomp=" + SeccompBuiltin,
		"--init",
		"--workdir " + ContainerRoot,
		"--network " + NetworkNone,
		// Rendered in the spelling the runtime accepts, not the contract's:
		// docker refuses "4Gi" outright (invalid suffix), so the byte count
		// is what goes on the command line.
		"--cpus 2",
		"--memory " + strconv.FormatInt(4<<30, 10),
		"--pids-limit 512",
		"--label ork.orker=orker-1",
		"--label ork.run=run-1",
		"--label ork.task=build",
		// noexec spelled, not left to the runtime's default: Docker adds it
		// to a --tmpfs and Podman does not.
		"--tmpfs /tmp:rw,nosuid,nodev,noexec,size=1048576",
		"type=bind,source=/work/attempt/input,destination=" + ContainerInput + ",readonly",
		"type=bind,source=/work/attempt/output,destination=" + ContainerOutput,
	}
	for _, want := range required {
		if !strings.Contains(rendered, want) {
			t.Errorf("the enforced profile is missing %q:\n%s", want, rendered)
		}
	}
	// --read-only already makes /run and /var/tmp read-only here, and a tmpfs
	// over either follows the image's symlinks: an image whose /var/tmp links
	// to /tmp lost its writable /tmp to one.
	for _, path := range readOnlyRootfsPaths {
		if strings.Contains(rendered, "--tmpfs "+path+":") {
			t.Errorf("a tmpfs is mounted at %s, which follows an image's symlink there:\n%s", path, rendered)
		}
	}
}

// TestDockerCreateArgs_CannotExpressAnythingForbidden is §9.1 held by
// construction.
//
// The point is not that these are rejected: it is that there is no field on
// ContainerSpec that could produce them, so a fully populated valid spec still
// renders none of them. A guarantee by construction is stronger than
// validation, and this test is what keeps it true as the spec grows.
func TestDockerCreateArgs_CannotExpressAnythingForbidden(t *testing.T) {
	spec := validSpec()
	spec.RunAsOrker = true
	spec.Command = []string{"/bin/sh", "-c", "echo hi"}
	spec.Env = map[string]string{"GREETING": "hello"}
	spec.StopTimeoutSeconds = 30
	rendered := argsString(t, spec)

	forbidden := []string{
		"--privileged",
		"--pid=host", "--ipc=host", "--uts=host", "--userns=host",
		"--network=host", "--net=host",
		"--cap-add",
		"--device",
		"seccomp=unconfined", "apparmor=unconfined", "label=disable",
		"/var/run/docker.sock",
		"--volumes-from",
		"--cgroup-parent", "--cgroupns=host",
		"--sysctl",
		"--restart",
	}
	for _, banned := range forbidden {
		if strings.Contains(rendered, banned) {
			t.Errorf("a valid spec rendered the forbidden %q:\n%s", banned, rendered)
		}
	}
}

// TestDockerCreateArgs_RefusesASpecThatWeakensTheBaseline covers the second
// line of defence: a spec assembled by hand, or by future code, that turns one
// of the mandatory flags off.
func TestDockerCreateArgs_RefusesASpecThatWeakensTheBaseline(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*ContainerSpec)
		wantErr string
	}{
		{"writable root filesystem", func(s *ContainerSpec) { s.ReadOnlyRootfs = false }, "security profile"},
		{"capabilities retained", func(s *ContainerSpec) { s.DropAllCapabilities = false }, "security profile"},
		{"privilege escalation allowed", func(s *ContainerSpec) { s.NoNewPrivileges = false }, "security profile"},
		{"no init, so no zombie reaping or signal forwarding",
			func(s *ContainerSpec) { s.Init = false }, "security profile"},
		{"a network mode that is neither default nor none",
			func(s *ContainerSpec) { s.Network = "host" }, "network mode"},
		{"unlimited cpu", func(s *ContainerSpec) { s.CPUs = "" }, "always be bounded"},
		{"unlimited memory", func(s *ContainerSpec) { s.Memory = "" }, "always be bounded"},
		{"unlimited pids", func(s *ContainerSpec) { s.PidsLimit = 0 }, "always be bounded"},
		// docker reads a zero limit as NO limit, so a quantity that parses to
		// one is refused here instead of reaching the daemon as a flag value.
		{"zero cpu", func(s *ContainerSpec) { s.CPUs = "0" }, "always be bounded"},
		{"zero millicpu", func(s *ContainerSpec) { s.CPUs = "0m" }, "always be bounded"},
		{"negative cpu", func(s *ContainerSpec) { s.CPUs = "-1" }, "always be bounded"},
		{"NaN cpu", func(s *ContainerSpec) { s.CPUs = "NaN" }, "always be bounded"},
		{"zero memory", func(s *ContainerSpec) { s.Memory = "0" }, "always be bounded"},
		{"zero memory with a unit", func(s *ContainerSpec) { s.Memory = "0Gi" }, "always be bounded"},
		{"less than a byte of memory", func(s *ContainerSpec) { s.Memory = "0.5" }, "always be bounded"},
		{"negative memory", func(s *ContainerSpec) { s.Memory = "-1" }, "always be bounded"},
		{"NaN memory", func(s *ContainerSpec) { s.Memory = "NaN" }, "always be bounded"},
		{"no image", func(s *ContainerSpec) { s.Image = "" }, "image is required"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec := validSpec()
			tc.mutate(&spec)
			args, err := dockerCreateArgs(spec)
			if err == nil {
				t.Fatalf("dockerCreateArgs accepted a weakened spec: %v", args)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %q does not name %q", err, tc.wantErr)
			}
		})
	}
}

// TestDockerCreateArgs_RefusesTheDockerSocketAsSourceAndAsTarget is §9.1's
// explicit two-sided rule.
//
// The TARGET half is the one an implementation forgets: target validation
// historically accepted any clean absolute path, so nothing stopped a mount
// landing at a container path that shadows a runtime socket.
func TestDockerCreateArgs_RefusesTheDockerSocketAsSourceAndAsTarget(t *testing.T) {
	tests := []struct {
		name  string
		mount Mount
	}{
		{"as a source", Mount{Source: "/var/run/docker.sock", Destination: "/orkstack/sock"}},
		{"as a target", Mount{Source: "/work/attempt/sock", Destination: "/var/run/docker.sock"}},
		{"as a target under /run", Mount{Source: "/work/attempt/sock", Destination: "/run/docker.sock"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec := validSpec()
			spec.Mounts = append(spec.Mounts, tc.mount)
			if _, err := dockerCreateArgs(spec); err == nil {
				t.Fatal("dockerCreateArgs accepted a docker socket mount")
			} else if !strings.Contains(err.Error(), "forbidden without exception") {
				t.Errorf("error %q does not say the mount is forbidden", err)
			}
		})
	}
}

// TestDockerCreateArgs_RefusesAMountSourceThatIsNotAnAbsolutePath keeps mount
// sources to Orker-created paths: a relative source would be resolved by the
// daemon against something this process does not control.
func TestDockerCreateArgs_RefusesAMountSourceThatIsNotAnAbsolutePath(t *testing.T) {
	spec := validSpec()
	spec.Mounts = append(spec.Mounts, Mount{Source: "relative/path", Destination: "/orkstack/extra"})
	if _, err := dockerCreateArgs(spec); err == nil {
		t.Fatal("dockerCreateArgs accepted a relative mount source")
	}
}

// TestDockerCreateArgs_EnvAndLabelsAreOrderedDeterministically matters because
// argv is compared in tests and read by humans; map iteration order is not.
func TestDockerCreateArgs_EnvAndLabelsAreOrderedDeterministically(t *testing.T) {
	spec := validSpec()
	spec.Env = map[string]string{"C": "3", "A": "1", "B": "2"}

	// The container NAME is deliberately unique per call — a stray container
	// has to be traceable to its attempt, and two attempts must not collide —
	// so it is excluded from the comparison and asserted separately.
	names := map[string]struct{}{}
	first := ""
	for range 20 {
		args, err := dockerCreateArgs(spec)
		must.OKf(t, err, "dockerCreateArgs")
		for i, arg := range args {
			if arg == "--name" {
				names[args[i+1]] = struct{}{}
				args = append(append([]string{}, args[:i]...), args[i+2:]...)
				break
			}
		}
		rendered := strings.Join(args, " ")
		if first == "" {
			first = rendered
			continue
		}
		if rendered != first {
			t.Fatalf("argv is not deterministic:\n%s\n%s", first, rendered)
		}
	}
	if len(names) != 20 {
		t.Errorf("20 calls produced %d distinct container names; a name collision makes two "+
			"attempts indistinguishable to the reaper", len(names))
	}
	if a, b := strings.Index(first, "A=1"), strings.Index(first, "B=2"); a > b {
		t.Errorf("env is not sorted:\n%s", first)
	}
}

// TestIsUnbindable_RecognizesTheDaemonsOwnWords separates the host
// misconfiguration §3.1 predicts (not retryable) from an ordinary runtime
// refusal (retryable). Getting this wrong means retrying forever against a
// machine that will never bind the path.
func TestIsUnbindable_RecognizesTheDaemonsOwnWords(t *testing.T) {
	unbindable := []string{
		"docker: Error response from daemon: bind source path does not exist: /var/folders/x/y",
		"Mounts denied: The path /var/folders/x is not shared from the host",
		// The daemon could not see the Orker's directory and tried to make it
		// on its own side: the path is not shared with it.
		"docker: Error response from daemon: error while creating mount source path '/work/x': mkdir /work: permission denied",
	}
	for _, message := range unbindable {
		if !dockerDialect.unbindable(message) {
			t.Errorf("unbindable(%q) = false; this is the WORKSPACE_NOT_BINDABLE case", message)
		}
	}
	ordinary := []string{
		"docker: Error response from daemon: no such image",
		"failed to create task for container: OCI runtime create failed",
	}
	for _, message := range ordinary {
		if dockerDialect.unbindable(message) {
			t.Errorf("unbindable(%q) = true; this is an ordinary RUNTIME_REFUSED", message)
		}
	}
}

// TestDockerMemoryAndCPUs_TranslateTheContractSpelling covers the boundary
// where the Kubernetes spelling meets a runtime that does not speak it.
//
// The contract spells memory "4Gi" and cpu "500m" (§9.3). Docker rejects
// "4Gi" — `invalid suffix: 'gi'` — and its own b/k/m/g suffixes do not carry
// the same binary/decimal meanings, so translating suffix-to-suffix would
// quietly change the number. The byte count and the decimal are unambiguous.
func TestDockerMemoryAndCPUs_TranslateTheContractSpelling(t *testing.T) {
	memory := []struct{ quantity, want string }{
		{"4Gi", strconv.FormatInt(4<<30, 10)},
		{"512Mi", strconv.FormatInt(512<<20, 10)},
		{"1Gi", strconv.FormatInt(1<<30, 10)},
		{"1073741824", "1073741824"},
	}
	for _, tc := range memory {
		if got := dockerMemory(tc.quantity); got != tc.want {
			t.Errorf("dockerMemory(%q) = %q, want %q", tc.quantity, got, tc.want)
		}
	}
	cpus := []struct{ quantity, want string }{
		{"2", "2"},
		{"0.5", "0.5"},
		{"500m", "0.5"},
		{"1500m", "1.5"},
	}
	for _, tc := range cpus {
		if got := dockerCPUs(tc.quantity); got != tc.want {
			t.Errorf("dockerCPUs(%q) = %q, want %q", tc.quantity, got, tc.want)
		}
	}
	// An unparseable quantity is passed through so the daemon reports it,
	// rather than being replaced by a limit nobody asked for.
	if got := dockerMemory("lots"); got != "lots" {
		t.Errorf("dockerMemory(\"lots\") = %q; an unparseable quantity must reach the daemon", got)
	}
}

// fakeDockerBinary writes a stand-in `docker` CLI that lets a test control
// the timing of `start --attach` independently of `wait`, without a real
// daemon. `inspect` always reports the container as already running (so
// Start returns as soon as it is called, the same as a container that starts
// instantly), `start --attach` sleeps for attachDelay before printing output
// so its copy provably outlives a `wait` that returns immediately, and `wait`
// reports exit code 0 with no delay of its own — reproducing the two
// independent, unsynchronized docker invocations described in
// DockerRuntime.Wait's doc comment.
func fakeDockerBinary(t *testing.T, attachDelay time.Duration, output string) string {
	t.Helper()
	script := "#!/bin/sh\nset -eu\ncase \"$1\" in\n" +
		"  inspect) echo running ;;\n" +
		"  start) sleep " + strconv.FormatFloat(attachDelay.Seconds(), 'f', -1, 64) +
		"; printf '%s' " + shellQuote(output) + " ;;\n" +
		"  wait) echo 0 ;;\n" +
		"  *) exit 1 ;;\n" +
		"esac\n"
	path := filepath.Join(t.TempDir(), "docker")
	must.OKf(t, os.WriteFile(path, []byte(script), 0o755), "write fake docker binary")
	return path
}

// shellQuote wraps s in single quotes for embedding in the fake docker
// script's own source, escaping any single quote s itself contains.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// TestDockerRuntime_WaitDrainsTheAttachBeforeReporting is the regression test
// for a truncated durable stdout.log on a task that reports full success.
//
// `docker wait` and `docker start --attach`'s own stdout/stderr copy are two
// independent processes (Start's doc comment). For a container that writes a
// burst of output and exits almost immediately, `docker wait` can return
// before the attach has finished draining what it buffered — and Wait used
// to report the exit status the moment `docker wait` returned, with nothing
// joining the attach at all. The caller (OCIDispatcher.runContainer) then
// closes the durable log file, silently cutting off whatever the attach copy
// had not yet delivered. This test's fake `wait` always returns instantly
// while the fake attach sleeps first, so a Wait that does not join the
// attach returns fast; one that does takes at least attachDelay.
func TestDockerRuntime_WaitDrainsTheAttachBeforeReporting(t *testing.T) {
	const attachDelay = 300 * time.Millisecond
	const wantOutput = "the quick brown fox jumps over the lazy dog"
	bin := fakeDockerBinary(t, attachDelay, wantOutput)
	runtime := &DockerRuntime{Bin: bin}

	ctx := context.Background()
	var stdout, stderr bytes.Buffer
	// The stopwatch starts before the attach does, so a host that stalls this
	// goroutine between Start and Wait cannot eat into the delay it measures:
	// the attach's output is written at least attachDelay after this instant.
	began := time.Now()
	must.OKf(t, runtime.Start(ctx, "fake-container", &stdout, &stderr), "Start")

	status, err := runtime.Wait(ctx, "fake-container")
	elapsed := time.Since(began)
	must.OKf(t, err, "Wait")
	if status.Code != 0 {
		t.Errorf("exit code = %d, want 0", status.Code)
	}

	// A generous margin under attachDelay: the point is distinguishing "Wait
	// returned instantly, like the fake `wait` command does on its own" from
	// "Wait actually blocked on the attach", not measuring exact timing.
	if wantMinDelay := attachDelay * 2 / 3; elapsed < wantMinDelay {
		t.Errorf("Wait returned after %s, less than the %s the attach needed to finish draining "+
			"its output; Wait is not joining the attach and would let the caller close the durable "+
			"log before every byte lands in it", elapsed, wantMinDelay)
	}
	if stdout.String() != wantOutput {
		t.Errorf("stdout = %q, want %q (the durable log would be silently truncated)",
			stdout.String(), wantOutput)
	}
}

// TestDockerRuntime_StartCancelledWhileTheContainerRunsReportsItStarted is the
// regression test for a cancellation that skipped SIGTERM and the grace
// period. Start polls the daemon until the container leaves created; a
// cancellation that arrived between two observations returned as a start
// failure even when the workload was already running, and the dispatcher then
// force-removed the running container instead of signalling it (found by
// TestIntegration_CancellationSignalsThenKills once it cancelled as soon as
// the workload ran: the container died 751ms after cancellation, inside its 2s
// grace period). Here the fake daemon reports created until the test marks the
// container running, and the test cancels right after marking it: Start must
// report the container started, so the caller's cancellation path runs.
func TestDockerRuntime_StartCancelledWhileTheContainerRunsReportsItStarted(t *testing.T) {
	dir := t.TempDir()
	running := filepath.Join(dir, "running")
	observed := filepath.Join(dir, "observed-created")
	script := "#!/bin/sh\nset -eu\ncase \"$1\" in\n" +
		"  inspect) if [ -e " + shellQuote(running) + " ]; then echo running; else touch " + shellQuote(observed) + "; echo created; fi ;;\n" +
		"  start) sleep 2 ;;\n" +
		"  *) exit 1 ;;\n" +
		"esac\n"
	bin := filepath.Join(dir, "docker")
	must.OKf(t, os.WriteFile(bin, []byte(script), 0o755), "write fake docker binary")
	runtime := &DockerRuntime{Bin: bin}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		result <- runtime.Start(ctx, "fake-container", &stdout, &stderr)
	}()
	// Let Start observe "created" at least once, so the cancellation lands in
	// its polling loop rather than before it.
	awaitFile(t, observed, 30*time.Second)
	must.OK(t, os.WriteFile(running, nil, 0o644))
	cancel()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Start = %v for a container the daemon reports running; a cancellation "+
				"while observing it must leave it to the caller's SIGTERM-then-grace path, "+
				"not fail the start and force-remove it", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Start did not return after the cancellation")
	}
}

// TestDockerRuntime_StartCancelledBeforeTheContainerRunsIsACancelledStart:
// the other half — a container still in created when the cancellation lands
// was never started, and Start reports the cancellation.
func TestDockerRuntime_StartCancelledBeforeTheContainerRunsIsACancelledStart(t *testing.T) {
	dir := t.TempDir()
	observed := filepath.Join(dir, "observed-created")
	script := "#!/bin/sh\nset -eu\ncase \"$1\" in\n" +
		"  inspect) touch " + shellQuote(observed) + "; echo created ;;\n" +
		"  start) sleep 2 ;;\n" +
		"  *) exit 1 ;;\n" +
		"esac\n"
	bin := filepath.Join(dir, "docker")
	must.OKf(t, os.WriteFile(bin, []byte(script), 0o755), "write fake docker binary")
	runtime := &DockerRuntime{Bin: bin}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		result <- runtime.Start(ctx, "fake-container", &stdout, &stderr)
	}()
	awaitFile(t, observed, 30*time.Second)
	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start = %v, want the cancellation for a container that never left created", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Start did not return after the cancellation")
	}
}

// TestDockerRuntime_StartWhoseStateCannotBeObservedIsUnknown is R8-1's CLI half:
// a start that failed is told apart by what inspect answers. A daemon that
// cannot answer leaves the container's started-ness unknown
// (ErrRuntimeStateUnknown); a container inspect still describes as created, or
// one it says is gone, never started, and that start failure stays what it was.
func TestDockerRuntime_StartWhoseStateCannotBeObservedIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		name        string
		inspect     string
		wantUnknown bool
	}{
		{"the daemon cannot answer", "echo 'Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?' >&2; exit 1", true},
		{"the container is still created", "echo created", false},
		{"docker says the object is gone", "echo 'Error: No such object: fake-container' >&2; exit 1", false},
		{"podman says the container is gone", "echo 'Error: no container with name or ID \"fake-container\" found: no such container' >&2; exit 125", false},
		// A reply lost between daemon and CLI: the CLI fails, but the daemon
		// ran the container. It started, never "never started".
		{"the reply was lost but it ran and exited", "echo exited", false},
		{"the reply was lost but it is running", "echo running", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			script := "#!/bin/sh\ncase \"$1\" in\n" +
				"  inspect) " + tc.inspect + " ;;\n" +
				"  start) echo 'Error response from daemon: start failed' >&2; exit 1 ;;\n" +
				"  *) exit 1 ;;\n" +
				"esac\n"
			bin := filepath.Join(dir, "docker")
			must.OKf(t, os.WriteFile(bin, []byte(script), 0o755), "write fake docker binary")
			// A daemon that never answers is asked again until the deadline
			// passes, so there it is short; one that answers has none to beat.
			runtime := &DockerRuntime{Bin: bin, startState: 30 * time.Second}
			if tc.wantUnknown {
				runtime.startState = time.Second
			}

			var stdout, stderr bytes.Buffer
			err := runtime.Start(context.Background(), "fake-container", &stdout, &stderr)
			if strings.HasPrefix(tc.name, "the reply was lost") {
				if err != nil {
					t.Fatalf("Start = %v for a container inspect says ran; want it started", err)
				}
				return
			}
			if err == nil {
				t.Fatal("Start succeeded for a start the daemon refused")
			}
			if got := errors.Is(err, ErrRuntimeStateUnknown); got != tc.wantUnknown {
				t.Fatalf("Start = %v; ErrRuntimeStateUnknown %v, want %v", err, got, tc.wantUnknown)
			}
		})
	}
}

// TestDockerRuntime_StartAsksAgainWhenAnObservationFails: one inspect the
// daemon could not answer is not an answer. Asked again, a container that ran
// is started, both while its attach still runs and after it ended (a fast
// exit); one never observed before the deadline is unknown.
func TestDockerRuntime_StartAsksAgainWhenAnObservationFails(t *testing.T) {
	for _, tc := range []struct {
		name        string
		start       string
		inspect     string // after the first, failing, observation
		wantUnknown bool
		wantOK      bool
	}{
		{"running after a blip, attach live", "sleep 2", "echo running", false, true},
		{"exited after a blip, attach ended", "exit 1", "echo exited", false, true},
		{"never answered before the deadline", "sleep 5", "echo 'Cannot connect to the Docker daemon' >&2; exit 1", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			first := filepath.Join(dir, "asked")
			script := "#!/bin/sh\ncase \"$1\" in\n" +
				"  inspect) if [ ! -e " + shellQuote(first) + " ]; then touch " + shellQuote(first) +
				"; echo 'Cannot connect to the Docker daemon' >&2; exit 1; fi; " + tc.inspect + " ;;\n" +
				"  start) " + tc.start + " ;;\n" +
				"  *) exit 1 ;;\n" +
				"esac\n"
			bin := filepath.Join(dir, "docker")
			must.OKf(t, os.WriteFile(bin, []byte(script), 0o755), "write fake docker binary")
			runtime := &DockerRuntime{Bin: bin, startState: 30 * time.Second}
			if tc.wantUnknown {
				runtime.startState = 2 * time.Second
			}

			var stdout, stderr bytes.Buffer
			err := runtime.Start(context.Background(), "fake-container", &stdout, &stderr)
			if tc.wantOK {
				if err != nil {
					t.Fatalf("Start = %v; want started once the daemon answered", err)
				}
				return
			}
			if got := errors.Is(err, ErrRuntimeStateUnknown); got != tc.wantUnknown {
				t.Fatalf("Start = %v; ErrRuntimeStateUnknown %v, want %v", err, got, tc.wantUnknown)
			}
		})
	}
}

// awaitFile waits, against a deadline, for path to exist.
func awaitFile(t *testing.T, path string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear within %s", path, within)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestBindProbeImage_IsQualifiedAndPinned: the boot probe's image reaches the
// runtime as a fully qualified, digest-pinned reference. A short name is
// resolved by the runtime's own search list, and under Podman's enforcing
// short-name mode with more than one search registry that refuses boot; a tag
// alone lets the probe run a different image than the one it was reviewed
// with.
func TestBindProbeImage_IsQualifiedAndPinned(t *testing.T) {
	name, digest, ok := strings.Cut(BindProbeImage, "@sha256:")
	if !ok || len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "" {
		t.Fatalf("BindProbeImage = %q; want a reference pinned to a sha256 digest", BindProbeImage)
	}
	if !strings.HasPrefix(name, "docker.io/library/") {
		t.Fatalf("BindProbeImage = %q; want it qualified with its registry and repository", BindProbeImage)
	}
}

// TestSecurityPolicy_TheContainerCLIsOwnSourcesAreTheOrkers: the Docker or
// Podman CLI this Orker drives inherits its environment, so the variables
// and files that CLI reads as its own — the daemon it reaches, its registry
// credentials and its credential helpers' cloud credentials, its TLS client
// key, the SSH identity a remote engine authenticates with — and the engine's
// own state are the Orker's own, under either dialect.
func TestSecurityPolicy_TheContainerCLIsOwnSourcesAreTheOrkers(t *testing.T) {
	dir := t.TempDir()
	home := filepath.Join(dir, "home")
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("XDG_RUNTIME_DIR", filepath.Join(dir, "run"))
	t.Setenv("DOCKER_CONFIG", filepath.Join(dir, "docker"))
	t.Setenv("DOCKER_CERT_PATH", filepath.Join(dir, "certs"))
	t.Setenv("REGISTRY_AUTH_FILE", filepath.Join(dir, "podman-auth.json"))
	t.Setenv("CONTAINER_SSHKEY", filepath.Join(dir, "id_podman"))
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "aws-credentials"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "aws-config"))
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", filepath.Join(dir, "irsa-web-identity-token"))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(dir, "gcp.json"))
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", filepath.Join(dir, "azure-token"))
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", filepath.Join(dir, "eks-pod-identity-token"))
	t.Setenv("CLOUDSDK_CONFIG", filepath.Join(dir, "gcloud-config"))
	t.Setenv("AZURE_CONFIG_DIR", filepath.Join(dir, "azure-config"))
	t.Setenv("AZURE_CLIENT_CERTIFICATE_PATH", filepath.Join(dir, "azure-client.pem"))
	t.Setenv("CLOUDSDK_AUTH_ACCESS_TOKEN_FILE", filepath.Join(dir, "gcloud-access-token"))
	t.Setenv("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE", filepath.Join(dir, "gcloud-credential.json"))
	policy := SecurityPolicyFromEnv()

	assertOwn(t, policy,
		"env:DOCKER_HOST", "env:DOCKER_CONFIG", "env:DOCKER_CERT_PATH", "env:DOCKER_AUTH_CONFIG", "env:DOCKER_CONTEXT",
		"env:CONTAINER_HOST", "env:CONTAINER_SSHKEY", "env:CONTAINER_PASSPHRASE", "env:CONTAINER_CONNECTION",
		"env:CONTAINERS_CONF", "env:CONTAINERS_STORAGE_CONF", "env:REGISTRY_AUTH_FILE",
		"env:AWS_ACCESS_KEY_ID", "env:AWS_SECRET_ACCESS_KEY", "env:AWS_SESSION_TOKEN",
		"env:AZURE_CLIENT_SECRET", "env:GOOGLE_APPLICATION_CREDENTIALS",
		"env:CLOUDSDK_AUTH_ACCESS_TOKEN_FILE", "env:CLOUDSDK_CONFIG",
		"file:"+filepath.Join(dir, "aws-credentials"),
		"file:"+filepath.Join(dir, "aws-config"),
		"file:"+filepath.Join(dir, "irsa-web-identity-token"),
		"file:"+filepath.Join(dir, "eks-pod-identity-token"),
		"file:"+filepath.Join(dir, "gcloud-config", "credentials.db"),
		"file:"+filepath.Join(dir, "azure-config", "msal_token_cache.json"),
		"file:"+filepath.Join(dir, "azure-client.pem"),
		"file:"+filepath.Join(dir, "gcloud-access-token"),
		"file:"+filepath.Join(dir, "gcloud-credential.json"),
		"file:"+filepath.Join(home, ".dockercfg"),
		"file:"+filepath.Join(dir, "gcp.json"),
		"file:"+filepath.Join(dir, "azure-token"),
		"file:"+filepath.Join(home, ".aws", "credentials"),
		"file:"+filepath.Join(home, ".azure", "msal_token_cache.json"),
		"file:"+filepath.Join(home, ".config", "gcloud", "credentials.db"),
		"file:"+filepath.Join(home, ".local", "share", "containers", "storage", "overlay"),
		"file:"+filepath.Join(home, ".local", "share", "docker", "containers", "x", "x-json.log"),
		"file:/var/lib/docker/containers/x/x-json.log",
		"file:/var/lib/containers/storage/overlay",
		"file:/var/lib/containerd/io.containerd.content.v1.content",
		"file:/run/docker/runtime-runc",
		"file:/run/containerd/containerd.toml",
		"file:"+filepath.Join(dir, "docker", "config.json"),
		"file:"+filepath.Join(dir, "certs", "key.pem"),
		"file:"+filepath.Join(dir, "podman-auth.json"),
		"file:"+filepath.Join(dir, "id_podman"),
		"file:"+filepath.Join(dir, "run", "containers", "auth.json"),
		"file:"+filepath.Join(home, ".docker", "config.json"),
		"file:"+filepath.Join(home, ".config", "containers", "auth.json"),
		"file:"+filepath.Join(home, ".ssh", "id_ed25519"),
		"file:/run/containers/0/auth.json",
	)
	assertNotOwn(t, policy,
		"env:CONTAINER_REGISTRY_TOKEN", "env:DOCKERHUB_TOKEN", "env:AWSOME_TOKEN", "env:GOOGLE_API_KEY",
		"env:CLOUDSDK", "file:"+filepath.Join(home, ".dockercfgx"),
		"file:"+filepath.Join(home, "task-secrets", "db"),
		"file:/var/lib/orkstack/task-secrets/db",
	)

	// XDG_CONFIG_HOME and XDG_DATA_HOME move Podman's configuration and
	// storage, and the move is followed.
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "xdg"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
	assertOwn(t, SecurityPolicyFromEnv(),
		"file:"+filepath.Join(dir, "xdg", "containers", "auth.json"),
		"file:"+filepath.Join(dir, "xdg", "gcloud", "credentials.db"),
		"file:"+filepath.Join(dir, "data", "containers", "storage"))
}

// probeImageDocs are the documents that quote the probe's image for an
// operator to mirror or pull.
var probeImageDocs = []string{"OCI_ACTIVITY_CONTRACT.md", "REASONS.md", "TROUBLESHOOTING.md", "UPGRADING.md"}

// probeImageSettings are the files that set the probe's image for a CI lane or
// a local cluster check.
var probeImageSettings = []string{".github/workflows/podman.yml", "scripts/k8s-orker-check.sh", "scripts/kind-orker.sh"}

var (
	pinnedAlpine = regexp.MustCompile(`alpine:[0-9.]+@sha256:[0-9a-f]{64}`)
	probeSetting = regexp.MustCompile(`(?m)^\s*PROBE_IMAGE(?::\s*|=)(\S+)\s*$`)
)

// staleProbeImageCopies names every copy of the boot probe's image under the
// tree at root that is not probeImage. The first-party images and the proof
// host's container must build from the same pinned alpine, and each place
// that sets PROBE_IMAGE must set it once, to the probe's own image; a document
// that quotes a pinned alpine must quote that one, but is not required to
// quote any. Dependabot moves only the Dockerfiles (.github/dependabot.yml),
// so a copy it left behind is what this finds.
func staleProbeImageCopies(root, probeImage string) []string {
	var stale []string
	base := strings.TrimPrefix(probeImage, "docker.io/library/")
	read := func(rel string) string {
		b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			stale = append(stale, fmt.Sprintf("%s cannot be read: %v", rel, err))
		}
		return string(b)
	}
	// The activity images build from the probe's alpine. A source image
	// (images/source-*) runs one static binary on a distroless base and
	// shares no base with the probe.
	builds, err := filepath.Glob(filepath.Join(root, "images", "activity-*", "Dockerfile"))
	if err != nil || len(builds) == 0 {
		stale = append(stale, fmt.Sprintf("no first-party activity Dockerfiles under %s/images: %v", root, err))
	}
	files := []string{"examples/custom-image-shell/Dockerfile", ".github/actions/proof-host/action.yml"}
	for _, dockerfile := range builds {
		rel, _ := filepath.Rel(root, dockerfile)
		files = append(files, filepath.ToSlash(rel))
	}
	for _, rel := range files {
		refs := pinnedAlpine.FindAllString(read(rel), -1)
		if len(refs) == 0 {
			stale = append(stale, rel+" builds from no pinned alpine")
		}
		for _, ref := range refs {
			if ref != base {
				stale = append(stale, fmt.Sprintf("%s builds from %s; the boot probe runs %s", rel, ref, probeImage))
			}
		}
	}
	for _, doc := range probeImageDocs {
		rel := "docs/" + doc
		for _, ref := range pinnedAlpine.FindAllString(read(rel), -1) {
			if ref != base {
				stale = append(stale, fmt.Sprintf("%s quotes %s; the boot probe runs %s", rel, ref, probeImage))
			}
		}
	}
	for _, rel := range probeImageSettings {
		sets := probeSetting.FindAllStringSubmatch(read(rel), -1)
		if len(sets) != 1 {
			stale = append(stale, fmt.Sprintf("%s sets PROBE_IMAGE %d times, want once", rel, len(sets)))
			continue
		}
		if got := sets[0][1]; got != probeImage {
			stale = append(stale, fmt.Sprintf("%s probes with %s; the boot probe runs %s", rel, got, probeImage))
		}
	}
	return stale
}

// TestBindProbeImage_IsTheFirstPartyImagesBase: the boot probe runs the alpine
// the first-party images build from, at the digest they pin, and the copies
// of it outside the Orker move with it: the PROBE_IMAGE of the Podman
// workflow, the Kubernetes check and the kind script, the shell example's
// base, the proof-host action's container, and the documents that quote the
// probe's image for an operator to mirror or pull.
func TestBindProbeImage_IsTheFirstPartyImagesBase(t *testing.T) {
	for _, problem := range staleProbeImageCopies(filepath.Join("..", ".."), BindProbeImage) {
		t.Error(problem)
	}
}

// TestStaleProbeImageCopies_NamesTheCopyThatMoved holds the check above to
// what it claims, on a tree of its own: a current tree is clean, and each copy
// that is stale, missing or doubled is named, while a document that quotes no
// alpine at all is no fault.
func TestStaleProbeImageCopies_NamesTheCopyThatMoved(t *testing.T) {
	current := "alpine:3.24@sha256:" + strings.Repeat("a", 64)
	moved := "alpine:3.24@sha256:" + strings.Repeat("b", 64)
	probe := "docker.io/library/" + current
	tree := func() map[string]string {
		files := map[string]string{
			"images/activity-file/Dockerfile":        "FROM " + current + "\nCOPY . .\n",
			"images/activity-json/Dockerfile":        "FROM " + current + "\n",
			"examples/custom-image-shell/Dockerfile": "FROM " + current + "\n",
			".github/actions/proof-host/action.yml":  "run: docker run --rm " + current + " getent hosts x\n",
			".github/workflows/podman.yml":           "env:\n  PROBE_IMAGE: " + probe + "\n",
			"scripts/k8s-orker-check.sh":             "PROBE_IMAGE=" + probe + "\nuse \"$PROBE_IMAGE\"\n",
			"scripts/kind-orker.sh":                  "PROBE_IMAGE=" + probe + "\n",
		}
		for _, doc := range probeImageDocs {
			files["docs/"+doc] = "Pull `docker pull " + probe + "` first.\n"
		}
		return files
	}
	for _, tc := range []struct {
		name string
		edit func(files map[string]string)
		want string // a word the one problem holds; "" for a clean tree
	}{
		{name: "every copy is current"},
		{name: "a first-party Dockerfile on another digest",
			edit: func(f map[string]string) { f["images/activity-json/Dockerfile"] = "FROM " + moved + "\n" },
			want: "images/activity-json/Dockerfile"},
		{name: "a first-party Dockerfile on an unpinned alpine",
			edit: func(f map[string]string) { f["images/activity-file/Dockerfile"] = "FROM alpine:3.24\n" },
			want: "images/activity-file/Dockerfile builds from no pinned alpine"},
		{name: "the shell example on another digest",
			edit: func(f map[string]string) { f["examples/custom-image-shell/Dockerfile"] = "FROM " + moved + "\n" },
			want: "examples/custom-image-shell/Dockerfile"},
		{name: "the proof host's container on another digest",
			edit: func(f map[string]string) { f[".github/actions/proof-host/action.yml"] = "image: " + moved + "\n" },
			want: ".github/actions/proof-host/action.yml"},
		{name: "a PROBE_IMAGE that moved",
			edit: func(f map[string]string) {
				f["scripts/kind-orker.sh"] = "PROBE_IMAGE=docker.io/library/" + moved + "\n"
			},
			want: "scripts/kind-orker.sh probes with"},
		{name: "a PROBE_IMAGE set twice",
			edit: func(f map[string]string) { f[".github/workflows/podman.yml"] += "  PROBE_IMAGE: " + probe + "\n" },
			want: ".github/workflows/podman.yml sets PROBE_IMAGE 2 times"},
		{name: "a PROBE_IMAGE gone",
			edit: func(f map[string]string) { f["scripts/k8s-orker-check.sh"] = "echo hello\n" },
			want: "scripts/k8s-orker-check.sh sets PROBE_IMAGE 0 times"},
		{name: "a document that quotes the old digest",
			edit: func(f map[string]string) {
				f["docs/TROUBLESHOOTING.md"] = "Run `docker pull docker.io/library/" + moved + "`.\n"
			},
			want: "docs/TROUBLESHOOTING.md quotes"},
		{name: "a document that quotes no alpine",
			edit: func(f map[string]string) { f["docs/UPGRADING.md"] = "The boot probe runs a small image.\n" }},
		{name: "a document that is gone",
			edit: func(f map[string]string) { delete(f, "docs/REASONS.md") },
			want: "docs/REASONS.md cannot be read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			files := tree()
			if tc.edit != nil {
				tc.edit(files)
			}
			for rel, content := range files {
				path := filepath.Join(root, filepath.FromSlash(rel))
				must.OK(t, os.MkdirAll(filepath.Dir(path), 0o755))
				must.OK(t, os.WriteFile(path, []byte(content), 0o644))
			}
			stale := staleProbeImageCopies(root, probe)
			if tc.want == "" {
				if len(stale) != 0 {
					t.Fatalf("staleProbeImageCopies = %q, want a clean tree", stale)
				}
				return
			}
			if len(stale) != 1 || !strings.Contains(stale[0], tc.want) {
				t.Fatalf("staleProbeImageCopies = %q, want exactly one problem, holding %q", stale, tc.want)
			}
		})
	}
}
