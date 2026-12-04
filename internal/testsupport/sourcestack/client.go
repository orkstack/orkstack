package sourcestack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// What a stack's callers do without a stack in hand: the tool's publish and
// status commands, run against a stack another process started.

// RunCLI runs orkctl against server as the holder of tokenFile, and returns
// its stdout, stderr and exit code (-1 when it could not be run).
func RunCLI(ctx context.Context, orkctl, dir, server, tokenFile string, args ...string) (string, string, int) {
	cmd := exec.CommandContext(ctx, orkctl, append(slices.Clone(args), "--server", server)...)
	cmd.Dir = dir
	cmd.Env = append(testbin.StackEnv(os.Environ()), "ORK_TOKEN_FILE="+tokenFile)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit):
		return stdout.String(), stderr.String(), exit.ExitCode()
	case err != nil:
		return stdout.String(), stderr.String() + err.Error(), -1
	}
	return stdout.String(), stderr.String(), 0
}

// Container is one running instance container of a source, by the labels
// the Orker gives it (internal/orker/instance_container.go).
type Container struct {
	OrkerID, Instance, ID string
}

// Containers lists source id's running instance containers.
func Containers(ctx context.Context, sourceID string) ([]Container, error) {
	out, err := exec.CommandContext(ctx, "docker", "ps", "--filter", "label=ork.source="+sourceID,
		"--format", `{{.Label "ork.orker"}} {{.Label "ork.instance"}} {{.ID}}`).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("docker ps: %v: %s", err, out)
	}
	var rows []Container
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if f := strings.Fields(line); len(f) == 3 {
			rows = append(rows, Container{OrkerID: f[0], Instance: f[1], ID: f[2]})
		}
	}
	return rows, nil
}

// ContainersStarted lists the ids of source id's instance containers the
// container runtime started from since to now, read from its event history.
// A container that exits faster than a poll of the running ones (an image
// that refuses its configuration at once) is never listed by Containers, and
// is listed here.
func ContainersStarted(ctx context.Context, sourceID string, since time.Time) ([]string, error) {
	stamp := func(t time.Time) string { return fmt.Sprintf("%d.%09d", t.Unix(), t.Nanosecond()) }
	out, err := exec.CommandContext(ctx, "docker", "events",
		"--since", stamp(since), "--until", stamp(time.Now()),
		"--filter", "type=container", "--filter", "event=start",
		"--filter", "label=ork.source="+sourceID,
		"--format", "{{.Actor.ID}}").CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("docker events: %v: %s", err, out)
	}
	return strings.Fields(string(out)), nil
}

// Publish writes message id with body into one instance container's broker,
// as the fixture's own publish does: written, then renamed into ready/. The
// Go fixture has no shell, and publishes through its own binary.
func Publish(ctx context.Context, fixture, containerID, id, body string) error {
	const script = `b=/tmp/broker; printf '%s' "$2" > "$b/$1.tmp" && mv "$b/$1.tmp" "$b/ready/$1"`
	args := []string{"exec", containerID, "sh", "-c", script, "publish", id, body}
	if fixture == FixtureGo {
		args = []string{"exec", containerID, "/usr/local/bin/source-go", "publish", id, body}
	}
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("publish %s into %s: %v: %s", id, containerID, err, out)
	}
	return nil
}

// ProvisionNamespace registers Temporal namespace at address, if it is not
// there, and waits until a client of it answers.
func ProvisionNamespace(ctx context.Context, address, namespace string) error {
	bootstrap, err := client.DialContext(ctx, client.Options{HostPort: address, Namespace: client.DefaultNamespace})
	if err != nil {
		return fmt.Errorf("dial temporal at %s: %w", address, err)
	}
	err = task.EnsureNamespace(ctx, bootstrap, namespace)
	bootstrap.Close()
	if err != nil {
		return fmt.Errorf("provision namespace %q: %w", namespace, err)
	}
	deadline := time.Now().Add(time.Minute)
	for {
		c, err := client.DialContext(ctx, client.Options{HostPort: address, Namespace: namespace})
		if err == nil {
			_, err = c.DescribeTaskQueue(ctx, "ork-tasks", 0)
			c.Close()
			if err == nil {
				return nil
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("namespace %q did not become usable: %w", namespace, err)
		}
		time.Sleep(time.Second)
	}
}
