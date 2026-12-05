// Package natstest runs a NATS server with JetStream, the broker the
// source-nats image's integration tests read (cmd/orkctl): the image
// deploy/nats-image.txt pins, its client port reached from other containers
// by the server's own bridge address and its monitoring port published on a
// loopback port Docker chooses. The pinned nats-box (deploy/nats-box-image.txt)
// speaks to it, sharing its network namespace, so the test process links no
// NATS client. An image the daemon lacks is pulled by its digest.
package natstest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/dockerport"
)

// ImageFile and BoxImageFile are the files of the repository that pin the
// server and the command-line images.
const (
	ImageFile    = "deploy/nats-image.txt"
	BoxImageFile = "deploy/nats-box-image.txt"
)

const (
	monitorPort = "8222"
	clientPort  = "4222"
)

var (
	pinnedServer = regexp.MustCompile(`^nats:[0-9]+\.[0-9]+\.[0-9]+-alpine@sha256:[0-9a-f]{64}$`)
	pinnedBox    = regexp.MustCompile(`^natsio/nats-box:[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`)
)

// ErrAbsent is a Docker daemon that cannot be asked, or an image it does not
// hold and could not pull: a missing prerequisite.
var ErrAbsent = errors.New("NATS cannot be run on this host")

// Image is the server image ImageFile under root pins.
func Image(root string) (string, error) { return pin(root, ImageFile, pinnedServer) }

// BoxImage is the nats-box image BoxImageFile under root pins.
func BoxImage(root string) (string, error) { return pin(root, BoxImageFile, pinnedBox) }

func pin(root, file string, shape *regexp.Regexp) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
	if err != nil {
		return "", fmt.Errorf("natstest: read %s: %w", file, err)
	}
	return imageFrom(file, string(data), shape)
}

// imageFrom is the one line of data that is neither blank nor a comment,
// which must have shape.
func imageFrom(file, data string, shape *regexp.Regexp) (string, error) {
	var found string
	for line := range strings.Lines(data) {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if found != "" || !shape.MatchString(line) {
			return "", fmt.Errorf("natstest: %s must name one image of the shape %s; it holds %q", file, shape, line)
		}
		found = line
	}
	if found == "" {
		return "", fmt.Errorf("natstest: %s names no image", file)
	}
	return found, nil
}

// NATS is one server that runs.
type NATS struct {
	// ID is the container's id.
	ID string
	// IP is its address on the runtime's default bridge, where a container
	// with a network reaches it: nats://IP:4222.
	IP string
	// Monitor is its monitoring endpoint's loopback address.
	Monitor string
	// Published is where its client port is published on the host, when
	// StartPublished asked for that: host:port.
	Published string
	box       string
}

// URL is the client URL another container on the default bridge uses.
func (n *NATS) URL() string { return "nats://" + n.IP + ":4222" }

// Start starts a NATS server with JetStream and waits, at most a minute, for
// JetStream to be ready. proofID and owner, when owner is set, label the
// container as a proof's own, so `proofrun clean` stops it once that owner is
// gone.
func Start(ctx context.Context, root, proofID, owner string) (*NATS, error) {
	return start(ctx, root, proofID, owner, "")
}

// StartPublished is Start with the client port also published on the host
// address hostAddr, on a port Docker chooses (Published). A container on a
// network of its own, such as an event source's instance, reaches the server
// only there: Docker isolates its networks from one another, the default
// bridge included.
func StartPublished(ctx context.Context, root, proofID, owner, hostAddr string) (*NATS, error) {
	if hostAddr == "" {
		return nil, errors.New("natstest: StartPublished needs a host address")
	}
	return start(ctx, root, proofID, owner, hostAddr)
}

func start(ctx context.Context, root, proofID, owner, hostAddr string) (*NATS, error) {
	image, err := Image(root)
	if err != nil {
		return nil, err
	}
	box, err := BoxImage(root)
	if err != nil {
		return nil, err
	}
	for _, img := range []string{image, box} {
		if err := present(ctx, img); err != nil {
			return nil, err
		}
	}
	args := RunArgs(image, proofID, owner)
	if hostAddr != "" {
		args = slices.Insert(args, 2, "-p", hostAddr+"::"+clientPort)
	}
	out, err := exec.CommandContext(ctx, "docker", args...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			out = exit.Stderr
		}
		return nil, fmt.Errorf("natstest: docker run %s: %v: %s", image, err, strings.TrimSpace(string(out)))
	}
	n := &NATS{ID: strings.TrimSpace(string(out)), box: box}
	n.Monitor, err = dockerport.Addr(ctx, n.ID, monitorPort)
	if err == nil {
		n.IP, err = bridgeIP(ctx, n.ID)
	}
	if err == nil && hostAddr != "" {
		n.Published, err = published(ctx, n.ID, hostAddr)
	}
	if err == nil {
		err = n.wait(ctx)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		logs, _ := exec.CommandContext(cleanup, "docker", "logs", "--tail", "40", n.ID).CombinedOutput()
		return nil, errors.Join(fmt.Errorf("%w; its log:\n%s", err, logs), n.Stop(cleanup))
	}
	return n, nil
}

// present pulls image by its digest when the daemon does not hold it.
func present(ctx context.Context, image string) error {
	out, err := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image).CombinedOutput()
	if err == nil {
		return nil
	}
	if !strings.Contains(strings.ToLower(string(out)), "no such image") {
		return fmt.Errorf("%w: inspect %s: %v: %s", ErrAbsent, image, err, strings.TrimSpace(string(out)))
	}
	if out, err := exec.CommandContext(ctx, "docker", "pull", "-q", image).CombinedOutput(); err != nil {
		return fmt.Errorf("%w: pull %s: %v: %s", ErrAbsent, image, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// RunArgs is the `docker` command line that starts the server: the pinned
// image, pulled before, removed when stopped, with JetStream on and its
// monitoring port published on a loopback port Docker chooses.
func RunArgs(image, proofID, owner string) []string {
	args := []string{"run", "-d", "--rm", "--pull", "never", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"-p", dockerport.Publish(monitorPort), "--label", "orkstack.nats=1"}
	if owner != "" {
		args = append(args, "--label", "orkstack.proof="+proofID, "--label", "orkstack.proof.owner="+owner)
	}
	return append(args, image, "-js", "-m", monitorPort)
}

// published is the host:port Docker published the client port on at hostAddr.
func published(ctx context.Context, id, hostAddr string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "port", id, clientPort+"/tcp").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("natstest: docker port %s %s: %v: %s", id, clientPort, err, strings.TrimSpace(string(out)))
	}
	for line := range strings.Lines(string(out)) {
		host, port, err := net.SplitHostPort(strings.TrimSpace(line))
		if err == nil && host == hostAddr {
			return net.JoinHostPort(host, port), nil
		}
	}
	return "", fmt.Errorf("natstest: %s publishes its client port at %q, not on %s", id, strings.TrimSpace(string(out)), hostAddr)
}

// bridgeIP is the container's address on the default bridge.
func bridgeIP(ctx context.Context, id string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", id).Output()
	if err != nil {
		return "", fmt.Errorf("natstest: inspect %s: %w", id, err)
	}
	fields := strings.Fields(string(out))
	if len(fields) != 1 {
		return "", fmt.Errorf("natstest: %s has the addresses %q, want one", id, fields)
	}
	return fields[0], nil
}

// Box runs one nats-box command against the server, in its network
// namespace: `nats -s nats://127.0.0.1:4222 ARGS...`.
func (n *NATS) Box(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "docker", BoxArgs(n.ID, n.box, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("natstest: nats %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// BoxArgs is the `docker` command line of one nats-box command against the
// server container id.
func BoxArgs(id, box string, args ...string) []string {
	return append([]string{"run", "--rm", "--pull", "never", "--network", "container:" + id, box,
		"nats", "-s", "nats://127.0.0.1:4222"}, args...)
}

// PublishCommand is a shell command that publishes body on subject: what
// `orkctl service test --publish-exec` runs.
func (n *NATS) PublishCommand(subject, body string) string {
	quoted := make([]string, 0, 8)
	for _, a := range BoxArgs(n.ID, n.box, "pub", subject, body) {
		quoted = append(quoted, "'"+strings.ReplaceAll(a, "'", `'\''`)+"'")
	}
	return "docker " + strings.Join(quoted, " ")
}

// Stop stops the server; --rm removes it.
func (n *NATS) Stop(ctx context.Context) error {
	if out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "2", n.ID).CombinedOutput(); err != nil {
		return fmt.Errorf("natstest: docker stop %s: %v: %s", n.ID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// wait polls the monitoring endpoint's JetStream health until it answers 200.
func (n *NATS) wait(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.Monitor+"/healthz?js-enabled-only=true", nil)
		if err != nil {
			return fmt.Errorf("natstest: %w", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			err = fmt.Errorf("answered %s", resp.Status)
		}
		last = err
		select {
		case <-ctx.Done():
			return fmt.Errorf("natstest: NATS at %s did not report JetStream ready within a minute: %v", n.Monitor, last)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
