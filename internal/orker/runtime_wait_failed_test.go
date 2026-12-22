package orker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// waitFixture creates and starts one container on fake with spec, so Create
// records the stop timeout and labels Wait reads, and Start opens the event
// stream. The caller sets fake's flags and events before calling it.
func waitFixture(t *testing.T, fake *countingDocker, cli string, spec ContainerSpec, settle, gone time.Duration) (*DockerRuntime, ContainerID) {
	t.Helper()
	runtime := &DockerRuntime{Bin: fake.bin, CLI: cli, stopSettle: settle, goneWindow: gone}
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
