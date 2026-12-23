//go:build integration

package orker_test

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// containerEventStream follows one container's events through the exact
// format the runtime's own stream asks for (runtime_dialect.go, eventArgs).
type containerEventStream struct {
	cmd    *exec.Cmd
	cancel context.CancelFunc
	lines  chan string
	done   chan struct{}
	stderr *eventStreamBuffer
}

type eventStreamBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (b *eventStreamBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *eventStreamBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func startContainerEvents(ctx context.Context, t *testing.T, cli, format, id, since string) *containerEventStream {
	t.Helper()
	sctx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(sctx, cli,
		"events", "--since", since, "--filter", "container="+id, "--format", format)
	out, err := cmd.StdoutPipe()
	must.OK(t, err)
	stderr := &eventStreamBuffer{}
	cmd.Stderr = stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	must.OKf(t, cmd.Start(), "follow the runtime's events for %s", id)
	s := &containerEventStream{cmd: cmd, cancel: cancel, lines: make(chan string, 1<<12),
		done: make(chan struct{}), stderr: stderr}
	go func() {
		defer close(s.done)
		defer close(s.lines)
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
		for sc.Scan() {
			select {
			case s.lines <- sc.Text():
			case <-sctx.Done():
			}
		}
		_ = cmd.Wait()
	}()
	t.Cleanup(s.stop)
	return s
}

func (s *containerEventStream) stop() {
	s.cancel()
	select {
	case <-s.done:
	case <-time.After(15 * time.Second):
		_ = s.cmd.Process.Kill()
		<-s.done
	}
}

func (s *containerEventStream) waitFor(t *testing.T, what string, match func(string) bool) string {
	t.Helper()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case line, ok := <-s.lines:
			if !ok {
				t.Fatalf("the event stream ended before %s; stderr: %s", what, s.stderr.String())
			}
			if match(line) {
				return line
			}
		case <-deadline.C:
			t.Fatalf("the event stream never said %s; stderr: %s", what, s.stderr.String())
		}
	}
}

// TestIntegration_ContainerExit_EventFormatCarriesDieCode pins what the
// runtime's event format yields on the real engine and CLI: the end's action
// and exit code, a kill's signal where the CLI names one, and the fact that
// labels can overwrite the docker CLI's event attributes. It runs in the
// Docker lane and the Podman lane.
func TestIntegration_ContainerExit_EventFormatCarriesDieCode(t *testing.T) {
	requireDocker(t)
	info := runtimeInfo(t)
	cli := containerCLI(t)
	image := pinnedReference(t)
	dockerCLI := info.CLI == orker.CLIDocker
	format := "{{.Status}}|{{.ContainerExitCode}}"
	if dockerCLI {
		format = `{{json .Action}}|{{json (index .Actor.Attributes "signal")}}|{{json (index .Actor.Attributes "exitCode")}}`
	}

	create := func(t *testing.T, label, command string, extra ...string) (id, since string) {
		t.Helper()
		args := append([]string{"create", "--label", "ork.run=" + label}, extra...)
		args = append(args, image, "/bin/sh", "-c", command)
		out, err := exec.CommandContext(t.Context(), cli, args...).CombinedOutput()
		must.OKf(t, err, "create a container: %s", out)
		id = strings.TrimSpace(string(out))
		t.Cleanup(func() { removeByLabel(t, "ork.run="+label) })
		raw, err := exec.CommandContext(t.Context(), cli, "inspect", "--format", "{{json .Created}}", id).Output()
		must.OKf(t, err, "read the created time of %s", id)
		var text string
		must.OKf(t, json.Unmarshal([]byte(strings.TrimSpace(string(raw))), &text), "decode the created time %q", raw)
		created, err := time.Parse(time.RFC3339Nano, text)
		must.OKf(t, err, "parse the created time %q", text)
		return id, created.Format(time.RFC3339Nano)
	}
	start := func(t *testing.T, id string) {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), cli, "start", id).CombinedOutput()
		must.OKf(t, err, "start %s: %s", id, out)
	}
	waitExit := func(t *testing.T, id string) string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), cli, "wait", id).CombinedOutput()
		must.OKf(t, err, "wait for %s: %s", id, out)
		return strings.TrimSpace(string(out))
	}
	fieldsOf := func(line string) []string {
		if dockerCLI {
			return splitEncodedEventFields(line)
		}
		parts := strings.Split(line, "|")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		return parts
	}
	endFields := func(t *testing.T, line string) (action, signal, code string) {
		t.Helper()
		parts := fieldsOf(line)
		if dockerCLI {
			if len(parts) != 3 {
				t.Fatalf("the docker CLI's event line %q has %d fields, want 3 (action|signal|exitCode)", line, len(parts))
			}
			return parts[0], parts[1], parts[2]
		}
		if len(parts) != 2 {
			t.Fatalf("the podman CLI's event line %q has %d fields, want 2 (status|exitCode)", line, len(parts))
		}
		return parts[0], "", parts[1]
	}
	actionOf := func(line string) string {
		action, _, _ := strings.Cut(line, "|")
		if dockerCLI {
			var decoded string
			if err := json.Unmarshal([]byte(strings.TrimSpace(action)), &decoded); err == nil {
				return decoded
			}
		}
		return strings.TrimSpace(action)
	}
	isEnd := func(line string) bool {
		action := actionOf(line)
		return action == "die" || action == "died"
	}
	isNumeric := func(s string) bool {
		if s == "" {
			return false
		}
		for _, r := range s {
			if r < '0' || r > '9' {
				return false
			}
		}
		return true
	}

	t.Run("plain image", func(t *testing.T) {
		id, since := create(t, removalRunID("evfmt-plain"), "exit 7")
		stream := startContainerEvents(t.Context(), t, cli, format, id, since)
		start(t, id)
		if got := waitExit(t, id); got != "7" {
			t.Fatalf("docker wait = %q, want 7", got)
		}
		line := stream.waitFor(t, "the container's end", isEnd)
		action, _, code := endFields(t, line)
		if action != "die" && action != "died" {
			t.Errorf("line %q names the action %q, want die (Docker) or died (Podman)", line, action)
		}
		if code != "7" {
			t.Errorf("line %q carries exit code %q, want 7", line, code)
		}
		t.Logf("observed: %s -> %s", format, line)
	})

	t.Run("image labelled exitCode/signal", func(t *testing.T) {
		// A container's labels are its own --label values and its image's
		// LABELs alike; Docker copies both over an event's own attributes.
		id, since := create(t, removalRunID("evfmt-labelled"), "exit 7",
			"--label", "exitCode=0", "--label", "signal=1")
		stream := startContainerEvents(t.Context(), t, cli, format, id, since)
		start(t, id)
		if got := waitExit(t, id); got != "7" {
			t.Fatalf("docker wait = %q, want 7", got)
		}
		line := stream.waitFor(t, "the labelled container's end", isEnd)
		action, signal, code := endFields(t, line)
		t.Logf("observed: %s -> %s", format, line)
		if action != "die" && action != "died" {
			t.Errorf("line %q names the action %q, want die (Docker) or died (Podman)", line, action)
		}
		switch {
		case dockerCLI && info.Name == orker.CLIDocker:
			// The labels overwrite the event's own attributes, which is why
			// Create records that the code cannot be trusted.
			if signal != "1" || code != "0" {
				t.Errorf("labelled line %q carried signal=%q code=%q, want the labels' 1 and 0", line, signal, code)
			}
		case !dockerCLI:
			// The podman CLI's structured fields are not the override map.
			if code != "7" {
				t.Errorf("labelled line %q carried exit code %q, want the workload's 7", line, code)
			}
		default:
			// The docker CLI against Podman's socket: the fields must still
			// be readable, whatever the engine made of the labels.
			if !isNumeric(code) {
				t.Errorf("labelled line %q carried unreadable code %q", line, code)
			}
		}
	})

	t.Run("kill 15", func(t *testing.T) {
		id, since := create(t, removalRunID("evfmt-kill"),
			`trap 'exit 0' TERM; echo ready; while :; do echo tick; sleep 1; done`)
		stream := startContainerEvents(t.Context(), t, cli, format, id, since)
		start(t, id)
		awaitCondition(t.Context(), t, "the workload is ready", func() bool {
			out, err := exec.CommandContext(t.Context(), cli, "logs", id).CombinedOutput()
			return err == nil && strings.Contains(string(out), "ready")
		})
		if out, err := exec.CommandContext(t.Context(), cli, "kill", "--signal", "TERM", id).CombinedOutput(); err != nil {
			t.Fatalf("kill the container: %v: %s", err, out)
		}
		line := stream.waitFor(t, "the container's kill", func(line string) bool {
			return actionOf(line) == "kill"
		})
		action, signal, _ := endFields(t, line)
		t.Logf("observed: %s -> %s", format, line)
		if action != "kill" {
			t.Errorf("line %q names the action %q, want kill", line, action)
		}
		if signal != "15" && !(signal == "" && info.Name == orker.CLIPodman) {
			if dockerCLI && info.Name == orker.CLIDocker {
				t.Errorf("the docker CLI's kill line %q carried signal %q, want 15", line, signal)
			} else if signal != "" && signal != "15" {
				t.Errorf("the kill line %q carried signal %q, want 15 where the engine names it", line, signal)
			}
		}
		if dockerCLI && len(fieldsOf(line)) != 3 {
			t.Errorf("the docker CLI's kill line %q has %d fields, want 3", line, len(fieldsOf(line)))
		}
		if !dockerCLI {
			t.Log("observed: the podman CLI names no signal on a kill, so the runtime counts every kill")
		}
		waitExit(t, id)
		end := stream.waitFor(t, "the killed container's end", isEnd)
		_, _, code := endFields(t, end)
		if !isNumeric(code) {
			t.Errorf("end line %q carried unreadable exit code %q", end, code)
		}
	})

	t.Run("die", func(t *testing.T) {
		id, since := create(t, removalRunID("evfmt-die"), "exit 0")
		stream := startContainerEvents(t.Context(), t, cli, format, id, since)
		start(t, id)
		if got := waitExit(t, id); got != "0" {
			t.Fatalf("docker wait = %q, want 0", got)
		}
		line := stream.waitFor(t, "the container's end", isEnd)
		action, _, code := endFields(t, line)
		if action != "die" && action != "died" {
			t.Errorf("line %q names the action %q, want die (Docker) or died (Podman)", line, action)
		}
		if code != "0" {
			t.Errorf("line %q carries exit code %q, want 0 (a known code, not an empty field)", line, code)
		}
		t.Logf("observed: %s -> %s", format, line)
	})
}

// splitEncodedEventFields decodes Docker's three JSON-quoted event fields.
// Strings are scanned so a quoted field may hold a pipe, quote or backslash.
func splitEncodedEventFields(line string) []string {
	trimmed := strings.TrimSpace(line)
	var raw []string
	start := 0
	inString, escaped := false, false
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '|':
			raw = append(raw, trimmed[start:i])
			start = i + 1
		}
	}
	raw = append(raw, trimmed[start:])
	out := make([]string, len(raw))
	for i, field := range raw {
		if err := json.Unmarshal([]byte(strings.TrimSpace(field)), &out[i]); err != nil {
			out[i] = strings.TrimSpace(field)
		}
	}
	return out
}
