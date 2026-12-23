package orker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// waitFixture creates and starts one container on fake with spec, so Create
// records the stop timeout and labels Wait reads, and Start opens the event
// stream. The caller sets fake's flags and events before calling it.
func waitFixture(t *testing.T, fake *countingDocker, cli string, spec ContainerSpec, settle, gone time.Duration) (*DockerRuntime, ContainerID) {
	t.Helper()
	runtime := &DockerRuntime{Bin: fake.bin, CLI: cli, stopSettle: settle, goneWindow: gone, oomGrace: 25 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fake.set("present", "")
	id, err := runtime.Create(ctx, spec)
	must.OKf(t, err, "Create")
	fake.set("startquick", "")
	var stdout, stderr bytes.Buffer
	must.OKf(t, runtime.Start(ctx, id, &stdout, &stderr), "Start")
	return runtime, id
}

func waitSpec() ContainerSpec {
	spec := validSpec()
	spec.StopTimeoutSeconds = 1
	return spec
}

func TestDockerWait_ConnectFailsAfterStopAndDie_ReportsStoppedByRuntimeWithItsCode(t *testing.T) {
	for _, tt := range []struct {
		name     string
		cli      string
		podman   bool
		events   string
		gone     bool
		wantCode int32
		wantWent bool
	}{
		{
			name:     "the runtime went away",
			cli:      CLIDocker,
			events:   "start||\nkill|15|\nstop||\ndie||137\n",
			gone:     true,
			wantCode: 137,
			wantWent: true,
		},
		{
			name:     "the runtime was back",
			cli:      CLIDocker,
			events:   "start||\nkill|15|\nstop||\ndie||137\n",
			wantCode: 137,
		},
		{
			name:     "the handler exited 0 after the stop",
			cli:      CLIDocker,
			events:   "start||\nkill|15|\nstop||\ndie||0\n",
			wantCode: 0,
		},
		{
			name:     "the docker CLI on the Podman engine: API loss is not the runtime stopping it",
			cli:      CLIDocker,
			podman:   true,
			events:   "start||\nkill|15|\nstop||\ndie||137\n",
			gone:     true,
			wantCode: 137,
			wantWent: false,
		},
		{
			name:     "the podman CLI: API loss is not the runtime stopping it",
			cli:      CLIPodman,
			events:   "start|\nstop|\ndied|137\n",
			gone:     true,
			wantCode: 137,
			wantWent: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newCountingDocker(t)
			fake.set("waitfail", "")
			if tt.podman {
				fake.set("podmanengine", "")
			}
			fake.set("events", tt.events)
			if tt.gone {
				fake.set("eventsendgone", "0")
			}
			runtime, id := waitFixture(t, fake, tt.cli, waitSpec(), 500*time.Millisecond, 2*time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			status, err := runtime.Wait(ctx, id)
			must.OKf(t, err, "Wait")
			if !status.StoppedFromOutside || !status.WaitFailed || status.RuntimeWentAway != tt.wantWent || status.Code != tt.wantCode {
				t.Fatalf("Wait = %+v; want stopped from outside, wait failed, runtime went away %t, code %d", status, tt.wantWent, tt.wantCode)
			}
			if tt.gone {
				awaitGone(t, fake, "eventspid")
			}
		})
	}
}

func TestDockerWait_ConnectFailsAfterStopWithoutDie_StaysAnError(t *testing.T) {
	for _, tt := range []struct {
		name   string
		events string
		end    bool
	}{
		{name: "the stream stays open", events: "start||\nkill|15|\nstop||\n"},
		{name: "the stream ends without a die", events: "start||\nkill|15|\nstop||\n", end: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newCountingDocker(t)
			fake.set("waitfail", "")
			fake.set("events", tt.events)
			if tt.end {
				fake.set("eventsend", "")
			}
			spec := waitSpec()
			spec.StopTimeoutSeconds = 0
			runtime, id := waitFixture(t, fake, CLIDocker, spec, 200*time.Millisecond, time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			status, err := runtime.Wait(ctx, id)
			if err == nil || status.StoppedFromOutside || status.WaitFailed {
				t.Fatalf("Wait = %+v, %v; want an error with no status: a stop without a die proves nothing", status, err)
			}
		})
	}
}

func TestDockerWait_ConnectFailsWithNothingHeard_StaysAnError(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("waitfail", "")
	fake.set("events", "start||\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	if err == nil || status != (ExitStatus{}) {
		t.Fatalf("Wait = %+v, %v; want the wait's error and no status", status, err)
	}
}

func TestDockerWait_ConnectFails_WorkloadSelfSignalIsNotAnInterruption(t *testing.T) {
	for _, tt := range []struct {
		name   string
		events string
	}{
		{name: "exit 143", events: "start||\ndie||143\n"},
		{name: "a signal that stops nothing then an exit", events: "start||\nkill|10|\ndie||143\n"},
		{name: "a self-termination, no daemon word", events: "start||\ndie||143\n"},
		{name: "a clean exit", events: "start||\ndie||0\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newCountingDocker(t)
			fake.set("waitfail", "")
			fake.set("events", tt.events)
			spec := waitSpec()
			spec.StopTimeoutSeconds = 0
			runtime, id := waitFixture(t, fake, CLIDocker, spec, 150*time.Millisecond, time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			status, err := runtime.Wait(ctx, id)
			if err == nil || status.StoppedFromOutside || status.WaitFailed {
				t.Fatalf("Wait = %+v, %v; want an error: the workload's own end is not the runtime's stop", status, err)
			}
		})
	}
}

func TestDockerWait_ConnectFailsWithNothingHeard_ReturnsAtOnce(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("waitfail", "")
	fake.set("events", "start||\n")
	spec := waitSpec()
	spec.StopTimeoutSeconds = 30
	runtime, id := waitFixture(t, fake, CLIDocker, spec, 150*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	began := time.Now()
	_, err := runtime.Wait(ctx, id)
	if err == nil {
		t.Fatal("Wait = nil, want an error")
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("Wait took %s after hearing nothing; want at most the settle, not the %s stop timeout", took, 30*time.Second)
	}
}

func TestDockerWait_HonoursTheCallersContext(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("waitfail", "")
	fake.set("events", "start||\nkill|15|\nstop||\n")
	spec := waitSpec()
	spec.StopTimeoutSeconds = 30
	runtime, id := waitFixture(t, fake, CLIDocker, spec, 5*time.Second, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	began := time.Now()
	status, err := runtime.Wait(ctx, id)
	if !errors.Is(err, context.DeadlineExceeded) || status != (ExitStatus{}) {
		t.Fatalf("Wait = %+v, %v; want the caller's deadline", status, err)
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("Wait took %s; its caller's context ended at 150ms", took)
	}
}

func TestStopSeen_RecordsAnOOMEventBeforeAndAfterTheEnd(t *testing.T) {
	for _, tt := range []struct {
		name    string
		stream  string
		wantOOM bool
	}{
		{
			name:    "encoded oom before die",
			stream:  "\"start\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n",
			wantOOM: true,
		},
		{
			name:    "encoded oom after die",
			stream:  "\"start\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n\"oom\"|\"\"|\"\"\n",
			wantOOM: true,
		},
		{
			name:    "raw oom before die",
			stream:  "start||\noom|||{\"image\":\"alpine\",\"signal\":\"15\",\"exitCode\":\"0\"}\ndie||137\n",
			wantOOM: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var seen stopSeen
			for _, line := range strings.Split(strings.TrimSuffix(tt.stream, "\n"), "\n") {
				wasEnded := seen.ended
				settled := seen.see(line)
				if (strings.HasPrefix(line, `"oom"|`) || strings.HasPrefix(line, "oom|||")) && !wasEnded && settled {
					t.Fatal("an oom event before the end settled the stream")
				}
			}
			if seen.oomed != tt.wantOOM {
				t.Fatalf("oomed = %t; want %t", seen.oomed, tt.wantOOM)
			}
			if !seen.ended || !seen.codeKnown || seen.code != 137 {
				t.Fatalf("seen = %+v; want ended with code 137", seen)
			}
			if seen.stopped {
				t.Fatalf("seen = %+v; an oom event is not a stop from outside", seen)
			}
		})
	}
}

func TestStopSeen_KeepsTheEndAndCodeAfterAStop(t *testing.T) {
	w := &stopWatch{answered: make(chan struct{}), endedCh: make(chan struct{})}
	pr, pw := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.read(pr)
	}()
	snap := func() stopSeen {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.seen
	}
	_, err := io.WriteString(pw, "kill|15|\nstop||\n")
	must.OK(t, err)
	select {
	case <-w.answered:
	case <-time.After(5 * time.Second):
		t.Fatal("the stop did not settle the stream")
	}
	deadline := time.Now().Add(5 * time.Second)
	for !snap().stopped {
		if time.Now().After(deadline) {
			t.Fatal("the stop was not recorded")
		}
		time.Sleep(time.Millisecond)
	}
	if snap().ended {
		t.Fatal("a stop without a die reads as ended")
	}
	_, err = io.WriteString(pw, "die||137\n")
	must.OK(t, err)
	select {
	case <-w.endedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the die did not close endedCh")
	}
	// Read concurrently with the stream still updating under its lock: run
	// with -race.
	var reads sync.WaitGroup
	for range 4 {
		reads.Add(1)
		go func() {
			defer reads.Done()
			for range 200 {
				_ = snap()
			}
		}()
	}
	reads.Wait()
	if got := snap(); !got.stopped || !got.ended || !got.codeKnown || got.code != 137 {
		t.Fatalf("seen = %+v; want stopped, ended and code 137", got)
	}
	must.OK(t, pw.Close())
	<-done
}

func TestStopSeen_EncodedLabelsCannotForgeActionsOrFields(t *testing.T) {
	var seen stopSeen
	lines := []string{
		`"start"|""|""`,
		`"create"|"15\n\"oom||\"\n9"|"0\nkill|15|\ndie||0"`,
		`"kill"|"1\n\"oom||\"\n9"|"0\nkill|15|\ndie||0"`,
		`"die"|"1"|"0\nkill|15|\ndie||0"`,
		`"oom"|"oops`,
	}
	for _, line := range lines {
		seen.see(line)
	}
	if seen.stopped || seen.stoppedWithoutSignal || seen.stoppedBySignal {
		t.Fatalf("seen = %+v; a label attribute forged a stop", seen)
	}
	if seen.oomed {
		t.Fatalf("seen = %+v; a label attribute forged an oom", seen)
	}
	if !seen.ended || seen.codeKnown {
		t.Fatalf("seen = %+v; want ended with an unreadable code, not a forged one", seen)
	}

	var good stopSeen
	for _, line := range []string{`"start"|""|""`, `"kill"|"15"|""`, `"oom"|""|""`, `"die"|""|"7"`} {
		good.see(line)
	}
	if !good.stopped || !good.stoppedBySignal || !good.oomed || !good.ended || !good.codeKnown || good.code != 7 {
		t.Fatalf("encoded line parsing = %+v; want kill 15, oom, die 7", good)
	}
	var bad stopSeen
	bad.see(`"omen"|""|""`)
	bad.see(`"die"|""|"7"|"extra"`)
	if bad.ended || bad.stopped || bad.oomed {
		t.Fatalf("malformed encoded line changed state: %+v", bad)
	}
}

func TestDockerRuntime_Wait_UsesOOMEventWhenInspectSaysFalse(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	fake.set("events", "\"start\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	must.OKf(t, err, "Wait")
	if status.Code != 137 || !status.OOMKilled || status.OOMUnknown != "" || status.StoppedFromOutside {
		t.Fatalf("Wait = %+v; want 137 OOMKilled from the oom event, not stopped outside", status)
	}
}

func TestDockerRuntime_Wait_OOMEventResolvesAnUnknownInspect(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	fake.set("oomrefused", "")
	fake.set("events", "\"start\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	must.OKf(t, err, "Wait")
	if status.Code != 137 || !status.OOMKilled || status.OOMUnknown != "" {
		t.Fatalf("Wait = %+v; want 137 OOMKilled from the oom event, with no unknown note", status)
	}
}

func TestDockerRuntime_Wait_OOMEventDoesNotOverrideStoppedFromOutside(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	fake.set("events", "\"start\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"stop\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	must.OKf(t, err, "Wait")
	if status.Code != 137 || !status.StoppedFromOutside || status.OOMKilled {
		t.Fatalf("Wait = %+v; want stopped from outside with OOMKilled not set by the event", status)
	}
}

func TestDockerRuntime_Wait_OOMEventDoesNotChangeAZeroExit(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("events", "\"start\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"die\"|\"\"|\"0\"\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	must.OKf(t, err, "Wait")
	if status.Code != 0 || status.OOMKilled || status.OOMUnknown != "" {
		t.Fatalf("Wait = %+v; want a successful zero exit unchanged by an oom event", status)
	}
}

func TestDockerRuntime_Wait_EncodedMaliciousLabelsCannotForgeEvents(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	fake.set("events", strings.Join([]string{
		`"start"|""|""`,
		`"create"|"15\n\"oom||\"\n9"|"0\nkill|15|\ndie||0"`,
		`"kill"|"1\n\"oom||\"\n9"|"0\nkill|15|\ndie||0"`,
		`"die"|"1"|"0\nkill|15|\ndie||0"`,
	}, "\n")+"\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	must.OKf(t, err, "Wait")
	if status.Code != 137 || status.StoppedFromOutside || status.OOMKilled || status.OOMUnknown != "" {
		t.Fatalf("Wait = %+v; malicious label attributes forged stop/oom", status)
	}
}

func TestDockerRuntime_Wait_NoOOMEventKeepsExitNonzero(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	fake.set("events", "\"start\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n")
	runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, id)
	must.OKf(t, err, "Wait")
	if status.Code != 137 || status.StoppedFromOutside || status.OOMKilled || status.OOMUnknown != "" {
		t.Fatalf("Wait = %+v; want an ordinary exit 137 without an oom event", status)
	}
}

func TestBoundedOOMGrace(t *testing.T) {
	const grace = 150 * time.Millisecond
	now := time.Unix(1000, 0)
	for _, tt := range []struct {
		name        string
		grace       time.Duration
		deadline    time.Time
		hasDeadline bool
		want        time.Duration
	}{
		{name: "no task deadline", grace: grace, want: grace},
		{name: "deadline far away", grace: grace, deadline: now.Add(time.Second), hasDeadline: true, want: grace},
		{name: "capped to leave the margin", grace: grace, deadline: now.Add(100 * time.Millisecond), hasDeadline: true, want: 50 * time.Millisecond},
		{name: "deadline inside the margin", grace: grace, deadline: now.Add(oomEventGraceMargin), hasDeadline: true, want: 0},
		{name: "deadline passed", grace: grace, deadline: now.Add(-time.Second), hasDeadline: true, want: 0},
		{name: "no configured grace", grace: 0, deadline: now.Add(time.Second), hasDeadline: true, want: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := boundedOOMGrace(tt.grace, tt.deadline, tt.hasDeadline, now); got != tt.want {
				t.Fatalf("boundedOOMGrace = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestDockerRuntime_Wait_LateOOMEventAfterDieIsOOMKilled(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	graceEntered := make(chan struct{})
	runtime := &DockerRuntime{
		Bin:            fake.bin,
		CLI:            CLIDocker,
		oomGrace:       5 * time.Second,
		oomWaitEntered: func() { close(graceEntered) },
	}
	watch := &stopWatch{
		answered: make(chan struct{}),
		endedCh:  make(chan struct{}),
		oomCh:    make(chan struct{}),
	}
	pr, pw, pipeErr := os.Pipe()
	must.OK(t, pipeErr)
	watch.pipe = pr
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		watch.read(pr)
	}()
	_, err := pw.WriteString("\"die\"|\"\"|\"137\"\n")
	must.OKf(t, err, "write die")
	select {
	case <-watch.endedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the die was not read")
	}
	runtime.watches = map[ContainerID]*stopWatch{"c-late-oom": watch}
	lateWritten := make(chan struct{})
	go func() {
		<-graceEntered
		_, _ = pw.WriteString("\"oom\"|\"\"|\"\"\n")
		close(lateWritten)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, "c-late-oom")
	must.OKf(t, err, "Wait")
	select {
	case <-lateWritten:
	case <-time.After(5 * time.Second):
		t.Fatal("the late oom was not delivered")
	}
	if status.Code != 137 || !status.OOMKilled || status.OOMUnknown != "" || status.StoppedFromOutside {
		t.Fatalf("Wait = %+v; want 137 OOMKilled from a late oom event", status)
	}
	_ = pw.Close()
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the event reader did not end")
	}
}

func TestDockerRuntime_Wait_LateStopDuringOOMGraceWinsOverOOM(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	graceEntered := make(chan struct{})
	runtime := &DockerRuntime{
		Bin:            fake.bin,
		CLI:            CLIDocker,
		stopSettle:     5 * time.Millisecond,
		goneWindow:     5 * time.Millisecond,
		oomGrace:       5 * time.Second,
		oomWaitEntered: func() { close(graceEntered) },
	}
	watch := &stopWatch{
		answered: make(chan struct{}),
		endedCh:  make(chan struct{}),
		oomCh:    make(chan struct{}),
	}
	pr, pw, pipeErr := os.Pipe()
	must.OK(t, pipeErr)
	watch.pipe = pr
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		watch.read(pr)
	}()
	runtime.watches = map[ContainerID]*stopWatch{"c-late-stop": watch}
	eventsWritten := make(chan struct{})
	go func() {
		<-graceEntered
		_, _ = pw.WriteString("\"stop\"|\"\"|\"\"\n\"oom\"|\"\"|\"\"\n\"die\"|\"\"|\"137\"\n")
		close(eventsWritten)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := runtime.Wait(ctx, "c-late-stop")
	must.OKf(t, err, "Wait")
	select {
	case <-eventsWritten:
	case <-time.After(5 * time.Second):
		t.Fatal("the late stop, oom and die were not delivered")
	}
	if status.Code != 137 || !status.StoppedFromOutside || status.OOMKilled || status.StopCauseUnknown || status.StopCauseUnrecorded {
		t.Fatalf("Wait = %+v; want the late stop to win over the oom event", status)
	}
	if got := watch.snapshot(); !got.oomed || !got.stopped {
		t.Fatalf("watch = %+v; want the late stop and oom both observed", got)
	}
	_ = pw.Close()
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the event reader did not end")
	}
}

// oomDeadlineRuntime runs the dispatcher's real task-deadline propagation into
// DockerRuntime.Wait, while the other runtime calls stay the minimal stand-in.
type oomDeadlineRuntime struct {
	retryingRuntime
	wait     func(context.Context, ContainerID) (ExitStatus, error)
	signaled chan Signal
}

func (r *oomDeadlineRuntime) Wait(ctx context.Context, id ContainerID) (ExitStatus, error) {
	return r.wait(ctx, id)
}

func (r *oomDeadlineRuntime) Signal(_ context.Context, _ ContainerID, sig Signal) error {
	r.signaled <- sig
	return nil
}

// TestDispatcher_ExitBeforeTaskDeadlineWinsOverOOMGrace reproduces a nonzero
// exit observed just before the task timeout: the late-OOM grace must stop
// before the deadline, so the dispatcher selects the observed exit rather than
// timeout. The old behavior entered the five-second grace after a timeout made
// ready, and deterministically lost to CONTAINER_TIMEOUT.
func TestDispatcher_ExitBeforeTaskDeadlineWinsOverOOMGrace(t *testing.T) {
	fake := newCountingDocker(t)
	fake.set("exitcode", "137\n")
	graceEntered := make(chan struct{})
	docker := &DockerRuntime{
		Bin:            fake.bin,
		CLI:            CLIDocker,
		oomGrace:       5 * time.Second,
		oomWaitEntered: func() { close(graceEntered) },
	}
	docker.spoken = &dockerDialect
	watch := &stopWatch{
		answered: make(chan struct{}),
		endedCh:  make(chan struct{}),
		oomCh:    make(chan struct{}),
		seen:     stopSeen{ended: true, codeKnown: true, code: 137},
	}
	close(watch.answered)
	close(watch.endedCh)
	docker.watches = map[ContainerID]*stopWatch{"fake-container": watch}

	timeout := make(chan time.Time)
	taskTimerCalled := make(chan struct{})
	runtime := &oomDeadlineRuntime{
		wait:     docker.Wait,
		signaled: make(chan Signal, 1),
	}
	dispatcher := newAttemptDispatcher(t, runtime, artifacts.NewMemoryAttemptStore())
	dispatcher.Commits = artifacts.NewMemoryCommitStore()
	dispatcher.taskTimer = func(span time.Duration) (time.Time, <-chan time.Time, func()) {
		if span != time.Second {
			t.Errorf("task timer span = %s, want 1s", span)
		}
		close(taskTimerCalled)
		return time.Now().Add(-time.Minute), timeout, nil
	}

	finished := make(chan struct{})
	go func() {
		select {
		case <-graceEntered:
			// The regression path: a grace that ignored the task deadline.
			// Fire the task timeout and only then let the wait return, so the
			// dispatcher deterministically chooses timeout.
			close(timeout)
			select {
			case <-runtime.signaled:
			case <-finished:
				return
			}
			watch.mu.Lock()
			watch.seen.oomed = true
			watch.mu.Unlock()
			watch.markOOM()
		case <-finished:
		}
	}()
	defer close(finished)

	in := baseExportInput("deadline_during_oom_grace")
	in.TimeoutSeconds = 1
	key, err := artifacts.CommitKey("default", in.GetRunId(), in.GetTaskId())
	must.OK(t, err)
	in.CommitUri = "mem://commits/" + key
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = dispatcher.Execute(ctx, in)
	<-taskTimerCalled
	if err == nil {
		t.Fatal("Execute succeeded, want CONTAINER_EXIT_NONZERO")
	}
	message := err.Error()
	if strings.Contains(message, ReasonContainerTimeout) || !strings.Contains(message, ReasonContainerExitNonzero) {
		t.Fatalf("Execute = %q; want %s, not %s", message, ReasonContainerExitNonzero, ReasonContainerTimeout)
	}
	select {
	case <-graceEntered:
		t.Fatal("Wait entered the OOM grace despite the task deadline being past")
	default:
	}
}

func TestStopSeen_LabelsCannotChangeAKillOrForgeACode(t *testing.T) {
	t.Run("a kill still parses with an exitCode label", func(t *testing.T) {
		fake := newCountingDocker(t)
		fake.set("imagelabels", `{"exitCode":"0"}`)
		fake.set("events", "start||\nkill|15|0\nstop||0\n")
		runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 200*time.Millisecond, 100*time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		status, err := runtime.Wait(ctx, id)
		must.OKf(t, err, "Wait")
		if !status.StoppedFromOutside {
			t.Fatalf("Wait = %+v; a label in the exit-code field changed the kill's signal", status)
		}
	})
	for _, tt := range []struct {
		name   string
		labels string
		events string
	}{
		{
			name:   "an exitCode label forges the die's code",
			labels: `{"exitCode":"0"}`,
			events: "start||\nkill|15|0\nstop||0\ndie||0\n",
		},
		{
			name:   "a signal label with the die",
			labels: `{"signal":"1"}`,
			events: "start||\nkill|15|1\nstop||1\ndie|1|137\n",
		},
		{
			name:   "both labels",
			labels: `{"signal":"1","exitCode":"0"}`,
			events: "start||\nkill|15|0\nstop||0\ndie||0\n",
		},
		{
			name:   "a die field that is not one integer",
			labels: `{}`,
			events: "start||\nkill|15|\nstop||\ndie||137x\n",
		},
		{
			name:   "an empty die field",
			labels: `{}`,
			events: "start||\nkill|15|\nstop||\ndie||\n",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newCountingDocker(t)
			fake.set("waitfail", "")
			fake.set("imagelabels", tt.labels)
			fake.set("events", tt.events)
			spec := waitSpec()
			spec.StopTimeoutSeconds = 0
			runtime, id := waitFixture(t, fake, CLIDocker, spec, 150*time.Millisecond, time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			status, err := runtime.Wait(ctx, id)
			if err == nil || status.StoppedFromOutside || status.WaitFailed {
				t.Fatalf("Wait = %+v, %v; want the wait's error: a code the labels may forge is unknown", status, err)
			}
		})
	}
}

// TestDockerWait_ALabelledSignalDoesNotForgeAStop: Docker copies a container's
// labels over an event's own attributes, so a `signal` label can make an
// ordinary Wait read a kill that stopped nothing (SIGUSR1, label 15) as a
// runtime stop, failing a workload that handled it and exited 0. A kill's
// signal counts only without that label; a top-level `stop` event and a kill
// with no signal label still count.
func TestDockerWait_ALabelledSignalDoesNotForgeAStop(t *testing.T) {
	for _, tt := range []struct {
		name        string
		labels      string
		events      string
		wantStopped bool
	}{
		{
			name:        "a signal label forges a SIGUSR1 kill that ended cleanly",
			labels:      `{"signal":"15"}`,
			events:      "start||\nkill|15|\ndie||0\n",
			wantStopped: false,
		},
		{
			name:        "a signal label leaves a stop action a stop",
			labels:      `{"signal":"15"}`,
			events:      "start||\nkill|15|\nstop||\ndie||0\n",
			wantStopped: true,
		},
		{
			name:        "an exitCode label does not hide a kill's signal",
			labels:      `{"exitCode":"0"}`,
			events:      "start||\nkill|9|\ndie||137\n",
			wantStopped: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newCountingDocker(t)
			fake.set("imagelabels", tt.labels)
			fake.set("events", tt.events)
			runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 150*time.Millisecond, 30*time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			status, err := runtime.Wait(ctx, id)
			must.OKf(t, err, "Wait")
			if status.StoppedFromOutside != tt.wantStopped || status.RuntimeWentAway || status.WaitFailed {
				t.Fatalf("Wait = %+v; want stopped from outside %t, no runtime-gone interruption, not wait-failed",
					status, tt.wantStopped)
			}
		})
	}
}

// TestDockerRuntime_Wait_RuntimeGoneIsEvidenceOnlyOnTheDockerEngine: only the
// Docker engine stops containers when it goes away. Podman's API service
// stopping stops no container, behind the podman CLI or its Docker-compatible
// socket, so even a stream that ends by itself after a stop is no evidence the
// runtime went away there.
func TestDockerRuntime_Wait_RuntimeGoneIsEvidenceOnlyOnTheDockerEngine(t *testing.T) {
	for _, tt := range []struct {
		name     string
		cli      string
		podman   bool
		events   string
		wantWent bool
	}{
		{
			name:     "the Docker engine",
			cli:      CLIDocker,
			events:   "start||\nkill|15|\nstop||\ndie||137\n",
			wantWent: true,
		},
		{
			name:   "the docker CLI on the Podman engine",
			cli:    CLIDocker,
			podman: true,
			events: "start||\nkill|15|\nstop||\ndie||137\n",
		},
		{
			name:   "the podman CLI",
			cli:    CLIPodman,
			events: "start|\nstop|\ndied|137\n",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newCountingDocker(t)
			if tt.podman {
				fake.set("podmanengine", "")
			}
			fake.set("events", tt.events)
			fake.set("eventsendgone", "0")
			runtime, id := waitFixture(t, fake, tt.cli, waitSpec(), 300*time.Millisecond, 2*time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			status, err := runtime.Wait(ctx, id)
			must.OKf(t, err, "Wait")
			if !status.StoppedFromOutside || status.RuntimeWentAway != tt.wantWent {
				t.Fatalf("Wait = %+v; want stopped from outside and runtime went away %t", status, tt.wantWent)
			}
			awaitGone(t, fake, "eventspid")
		})
	}
}

func TestDockerWait_AttachEndedWithAConnectionError_MarksLogsIncomplete(t *testing.T) {
	t.Run("the attach ended with a connection error", func(t *testing.T) {
		fake := newCountingDocker(t)
		fake.set("events", "die||0\n")
		runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 100*time.Millisecond, 100*time.Millisecond)
		runtime.mu.Lock()
		runtime.attaches[id] = newDockerAttach(func() error { return errors.New("connection reset by peer") })
		runtime.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		status, err := runtime.Wait(ctx, id)
		must.OKf(t, err, "Wait")
		if !strings.Contains(status.LogsIncomplete, "connection reset by peer") {
			t.Fatalf("LogsIncomplete = %q; want the connection error", status.LogsIncomplete)
		}
	})
	t.Run("the attach has not drained by the settle", func(t *testing.T) {
		fake := newCountingDocker(t)
		fake.set("events", "die||0\n")
		runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 80*time.Millisecond, 100*time.Millisecond)
		runtime.mu.Lock()
		runtime.attaches[id] = &dockerAttach{done: make(chan struct{})}
		runtime.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		began := time.Now()
		status, err := runtime.Wait(ctx, id)
		must.OKf(t, err, "Wait")
		if status.LogsIncomplete == "" || !strings.Contains(status.LogsIncomplete, "did not drain") {
			t.Fatalf("LogsIncomplete = %q; want it marked undrained", status.LogsIncomplete)
		}
		if took := time.Since(began); took > 2*time.Second {
			t.Fatalf("Wait took %s; want the settle bound", took)
		}
	})
}

// TestDockerWait_AReAskedWaitSeesTheSameFacts: a service re-asks Wait for a
// container whose first wait did not give a status. The Create-recorded facts
// stay until the container is removed, so the re-ask judges the event
// stream's evidence by the same labels and the same stop timeout as the first.
func TestDockerWait_AReAskedWaitSeesTheSameFacts(t *testing.T) {
	firstWait := func(t *testing.T, fake *countingDocker, runtime *DockerRuntime, id ContainerID) {
		t.Helper()
		fake.set("exitcode", "not-a-number\n")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := runtime.Wait(ctx, id); err == nil || !strings.Contains(err.Error(), "unreadable status") {
			t.Fatalf("first Wait = %v, want an unreadable status error so the watch is still there to re-ask", err)
		}
		fake.clear("exitcode")
	}

	t.Run("a label override still makes the code unknown", func(t *testing.T) {
		fake := newCountingDocker(t)
		fake.set("imagelabels", `{"exitCode":"0"}`)
		fake.set("events", "start||\nkill|15|\nstop||\ndie||0\n")
		runtime, id := waitFixture(t, fake, CLIDocker, waitSpec(), 500*time.Millisecond, 100*time.Millisecond)
		firstWait(t, fake, runtime, id)
		fake.set("waitfail", "")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		status, err := runtime.Wait(ctx, id)
		if err == nil || status != (ExitStatus{}) {
			t.Fatalf("re-asked Wait = %+v, %v; want its error, not a status whose code the labels may forge", status, err)
		}
	})

	t.Run("the recorded stop timeout still bounds the wait for the end", func(t *testing.T) {
		fake := newCountingDocker(t)
		fake.set("events", "start||\nkill|15|\nstop||\n")
		spec := waitSpec()
		spec.StopTimeoutSeconds = 1
		runtime, id := waitFixture(t, fake, CLIDocker, spec, 30*time.Millisecond, 30*time.Millisecond)
		firstWait(t, fake, runtime, id)
		fake.set("waitfail", "")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		began := time.Now()
		status, err := runtime.Wait(ctx, id)
		if err == nil || status != (ExitStatus{}) {
			t.Fatalf("re-asked Wait = %+v, %v; want its error without a die", status, err)
		}
		if took := time.Since(began); took < 900*time.Millisecond {
			t.Fatalf("re-asked Wait returned after %s; want it to wait the recorded 1s stop timeout plus the 30ms settle, not only the settle", took)
		}
	})
}
