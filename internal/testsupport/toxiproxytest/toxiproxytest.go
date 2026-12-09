// Package toxiproxytest runs Toxiproxy, the TCP fault proxy the integration
// tests use for a fault in one direction of a live connection: a request
// that reaches its server while its answer never reaches the client, which
// no real server gives on demand. Answers are held (Slow) while requests pass,
// and the link taken down (Down) while one is held loses that answer alone. It starts the image
// deploy/toxiproxy-image.txt pins, pulled by its digest when the daemon lacks
// it, and drives it over its HTTP API. internal/testsupport/faultproxy stays
// the proxy for a link cut or stalled both ways.
//
// The container shares the host's network, so a proxy it opens listens on a
// loopback port of the host and reaches an upstream on the host's loopback
// (the cluster's frontend a test runs): it is test infrastructure, never an
// activity container, to which no host network is ever given (AGENTS.md §6).
package toxiproxytest

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/portreserve"
)

// ImageFile is the file of the repository that pins the image.
const ImageFile = "deploy/toxiproxy-image.txt"

// pinned is the only shape ImageFile may name.
var pinned = regexp.MustCompile(`^ghcr\.io/shopify/toxiproxy:[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`)

// Image is the image ImageFile under root pins: its one line that is neither
// blank nor a comment.
func Image(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(ImageFile)))
	if err != nil {
		return "", fmt.Errorf("toxiproxytest: read %s: %w", ImageFile, err)
	}
	return imageFrom(string(data))
}

func imageFrom(data string) (string, error) {
	var found string
	for line := range strings.Lines(data) {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if found != "" || !pinned.MatchString(line) {
			return "", fmt.Errorf("toxiproxytest: %s must name one image, ghcr.io/shopify/toxiproxy:X.Y.Z@sha256:<64 hex>; it holds %q", ImageFile, line)
		}
		found = line
	}
	if found == "" {
		return "", fmt.Errorf("toxiproxytest: %s names no image", ImageFile)
	}
	return found, nil
}

// ErrAbsent is a Docker daemon that cannot be asked, or an image it does not
// hold and could not pull: a missing prerequisite.
var ErrAbsent = errors.New("Toxiproxy cannot be run on this host")

// Toxiproxy is one Toxiproxy that runs.
type Toxiproxy struct {
	// ID is the container's id.
	ID string
	// API is its HTTP API's loopback address.
	API string
}

// Start starts a Toxiproxy and waits, at most a minute, for its API to
// answer. proofID and owner, when owner is set, label the container as a
// proof's own, so `proofrun clean` stops it once that owner is gone.
func Start(ctx context.Context, root, proofID, owner string) (*Toxiproxy, error) {
	image, err := Image(root)
	if err != nil {
		return nil, err
	}
	if out, err := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image).CombinedOutput(); err != nil {
		if !strings.Contains(strings.ToLower(string(out)), "no such image") {
			return nil, fmt.Errorf("%w: inspect %s: %v: %s", ErrAbsent, image, err, strings.TrimSpace(string(out)))
		}
		if out, err := exec.CommandContext(ctx, "docker", "pull", "-q", image).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("%w: pull %s: %v: %s", ErrAbsent, image, err, strings.TrimSpace(string(out)))
		}
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	out, err := exec.CommandContext(ctx, "docker", RunArgs(image, port, proofID, owner)...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			out = exit.Stderr
		}
		return nil, fmt.Errorf("toxiproxytest: docker run %s: %v: %s", image, err, strings.TrimSpace(string(out)))
	}
	p := &Toxiproxy{ID: strings.TrimSpace(string(out)), API: net.JoinHostPort("127.0.0.1", strconv.Itoa(port))}
	if err := p.wait(ctx); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		logs, _ := exec.CommandContext(cleanup, "docker", "logs", "--tail", "40", p.ID).CombinedOutput()
		return nil, errors.Join(fmt.Errorf("%w; its log:\n%s", err, logs), p.Stop(cleanup))
	}
	return p, nil
}

// RunArgs is the `docker` command line that starts Toxiproxy: the pinned
// image, pulled before, removed when stopped, on the host's network with its
// API on loopback port apiPort.
func RunArgs(image string, apiPort int, proofID, owner string) []string {
	args := []string{"run", "-d", "--rm", "--pull", "never", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--network", "host", "--label", "orkstack.toxiproxy=1"}
	if owner != "" {
		args = append(args, "--label", "orkstack.proof="+proofID, "--label", "orkstack.proof.owner="+owner)
	}
	return append(args, image, "-host", "127.0.0.1", "-port", strconv.Itoa(apiPort))
}

// Stop stops the Toxiproxy; --rm removes it.
func (p *Toxiproxy) Stop(ctx context.Context) error {
	if out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "2", p.ID).CombinedOutput(); err != nil {
		return fmt.Errorf("toxiproxytest: docker stop %s: %v: %s", p.ID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// Proxy opens a proxy called name to upstream, on a free loopback port of
// the host, and answers the address a client dials.
func (p *Toxiproxy) Proxy(ctx context.Context, name, upstream string) (string, error) {
	port, err := freePort()
	if err != nil {
		return "", err
	}
	listen := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if err := p.call(ctx, http.MethodPost, "/proxies", map[string]any{"name": name, "listen": listen, "upstream": upstream}); err != nil {
		return "", err
	}
	return listen, nil
}

// slowToxic is the toxic Slow adds.
const slowToxic = "slow"

// Slow holds everything proxy name's upstream answers for d before it
// reaches the client, on live connections and new ones; what a client sends
// reaches the upstream at once. An answer held so is still in the proxy, so
// Down loses it: that is how a test loses the answer to one request whose
// arrival it saw at the upstream.
func (p *Toxiproxy) Slow(ctx context.Context, name string, d time.Duration) error {
	return p.call(ctx, http.MethodPost, "/proxies/"+name+"/toxics", map[string]any{
		"name": slowToxic, "type": "latency", "stream": "downstream", "attributes": map[string]any{"latency": d.Milliseconds()}})
}

// Fast removes what Slow added.
func (p *Toxiproxy) Fast(ctx context.Context, name string) error {
	return p.call(ctx, http.MethodDelete, "/proxies/"+name+"/toxics/"+slowToxic, nil)
}

// Down closes every connection of proxy name, with whatever answer it still
// holds, and refuses new ones until Up.
func (p *Toxiproxy) Down(ctx context.Context, name string) error {
	return p.call(ctx, http.MethodPatch, "/proxies/"+name, map[string]any{"enabled": false})
}

// Up accepts connections to proxy name again.
func (p *Toxiproxy) Up(ctx context.Context, name string) error {
	return p.call(ctx, http.MethodPatch, "/proxies/"+name, map[string]any{"enabled": true})
}

func (p *Toxiproxy) call(ctx context.Context, method, path string, body any) error {
	var in io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("toxiproxytest: %s %s: %w", method, path, err)
		}
		in = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+p.API+path, in)
	if err != nil {
		return fmt.Errorf("toxiproxytest: %s %s: %w", method, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("toxiproxytest: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("toxiproxytest: %s %s answered %s: %s", method, path, resp.Status, strings.TrimSpace(string(answer)))
	}
	return nil
}

func (p *Toxiproxy) wait(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+p.API+"/version", nil)
		if err != nil {
			return fmt.Errorf("toxiproxytest: %w", err)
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
			return fmt.Errorf("toxiproxytest: Toxiproxy at %s did not answer within a minute: %v", p.API, last)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// freePort is a loopback port reserved for the rest of the process
// (internal/testsupport/portreserve): outside the kernel's ephemeral range, so
// no :0 bind on the host is handed it before Toxiproxy binds it, or while a
// disabled proxy leaves it closed.
func freePort() (int, error) {
	p, err := portreserve.Port()
	if err != nil {
		return 0, fmt.Errorf("toxiproxytest: %w", err)
	}
	return p, nil
}
