// Package otelcoltest runs the OpenTelemetry Collector, the image
// deploy/otelcol-image.txt pins (pulled by its digest when the daemon lacks
// it), as the destination of what a test's ork and orker export over OTLP:
// it receives OTLP/http on a loopback port of the host and writes each
// signal, as the contrib build's file exporter writes it (one JSON document
// a line), to a file under a directory of the test's own, which Find
// searches. The Collector is the established receiver of OTLP; a receiver of
// our own was weighed and not written.
//
// The container shares the host's network, so the processes under test reach
// it on loopback: it is test infrastructure, never an activity container,
// to which no host network is ever given (AGENTS.md §6).
package otelcoltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
const ImageFile = "deploy/otelcol-image.txt"

// ComposeFile is the development stack's file, whose observability profile
// runs the same image.
const ComposeFile = "deploy/docker-compose.yml"

// pinned is the only shape ImageFile may name.
var pinned = regexp.MustCompile(`^otel/opentelemetry-collector-contrib:[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`)

// Image is the image ImageFile under root pins: its one line that is neither
// blank nor a comment.
func Image(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(ImageFile)))
	if err != nil {
		return "", fmt.Errorf("otelcoltest: read %s: %w", ImageFile, err)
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
			return "", fmt.Errorf("otelcoltest: %s must name one image, otel/opentelemetry-collector-contrib:X.Y.Z@sha256:<64 hex>; it holds %q", ImageFile, line)
		}
		found = line
	}
	if found == "" {
		return "", fmt.Errorf("otelcoltest: %s names no image", ImageFile)
	}
	return found, nil
}

// ErrAbsent is a Docker daemon that cannot be asked, or an image it does not
// hold and could not pull: a missing prerequisite.
var ErrAbsent = errors.New("the OpenTelemetry Collector cannot be run on this host")

// Signals are the files the Collector writes, one per signal.
var Signals = []string{"traces", "logs", "metrics"}

// Collector is one Collector that runs.
type Collector struct {
	// ID is the container's id.
	ID string
	// Endpoint is its OTLP/http base URL, for OTEL_EXPORTER_OTLP_ENDPOINT.
	Endpoint string
	// Dir is where it writes each signal's file.
	Dir string
}

// Config is the Collector's configuration for an OTLP/http receiver on
// otlpPort and a health check on healthPort, both on loopback, and one file
// exporter a signal under /out.
func Config(otlpPort, healthPort int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "extensions:\n  health_check:\n    endpoint: 127.0.0.1:%d\n", healthPort)
	fmt.Fprintf(&b, "receivers:\n  otlp:\n    protocols:\n      http:\n        endpoint: 127.0.0.1:%d\n", otlpPort)
	b.WriteString("exporters:\n")
	for _, s := range Signals {
		fmt.Fprintf(&b, "  file/%s:\n    path: /out/%s.jsonl\n    flush_interval: 1s\n", s, s)
	}
	// Its own metrics would take a port of the host's network; it keeps none.
	b.WriteString("service:\n  telemetry:\n    metrics:\n      level: none\n  extensions:\n    - health_check\n  pipelines:\n")
	for _, s := range Signals {
		fmt.Fprintf(&b, "    %s:\n      receivers:\n        - otlp\n      exporters:\n        - file/%s\n", s, s)
	}
	return b.String()
}

// Start starts a Collector writing under dir and waits, at most a minute,
// for its health check. proofID and owner, when owner is set, label the
// container as a proof's own, so `proofrun clean` stops it once that owner
// is gone.
func Start(ctx context.Context, root, dir, proofID, owner string) (*Collector, error) {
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
	otlp, err := freePort()
	if err != nil {
		return nil, err
	}
	health, err := freePort()
	if err != nil {
		return nil, err
	}
	out := filepath.Join(dir, "out")
	if err := os.MkdirAll(out, 0o777); err != nil {
		return nil, fmt.Errorf("otelcoltest: %w", err)
	}
	// The image's user is not the test's: it must be able to write here.
	// dir is the test's own (t.TempDir, 0700), which keeps every other user
	// of the host out of it.
	if err := os.Chmod(out, 0o777); err != nil {
		return nil, fmt.Errorf("otelcoltest: %w", err)
	}
	config := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(config, []byte(Config(otlp, health)), 0o644); err != nil {
		return nil, fmt.Errorf("otelcoltest: %w", err)
	}
	run, err := exec.CommandContext(ctx, "docker", RunArgs(image, config, out, proofID, owner)...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			run = exit.Stderr
		}
		return nil, fmt.Errorf("otelcoltest: docker run %s: %v: %s", image, err, strings.TrimSpace(string(run)))
	}
	c := &Collector{ID: strings.TrimSpace(string(run)), Endpoint: "http://127.0.0.1:" + strconv.Itoa(otlp), Dir: out}
	if err := c.wait(ctx, health); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		logs, _ := exec.CommandContext(cleanup, "docker", "logs", "--tail", "40", c.ID).CombinedOutput()
		return nil, errors.Join(fmt.Errorf("%w; its log:\n%s", err, logs), c.Stop(cleanup))
	}
	return c, nil
}

// RunArgs is the `docker` command line that starts the Collector: the pinned
// image, pulled before, on the host's network, with config and the output
// directory mounted. It is kept when it exits, so a start that fails still
// has its log; Stop removes it.
func RunArgs(image, config, out, proofID, owner string) []string {
	args := []string{"run", "-d", "--pull", "never", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--network", "host", "--label", "orkstack.otelcol=1",
		"-v", config + ":/etc/otelcol/config.yaml:ro", "-v", out + ":/out"}
	if owner != "" {
		args = append(args, "--label", "orkstack.proof="+proofID, "--label", "orkstack.proof.owner="+owner)
	}
	return append(args, image, "--config=/etc/otelcol/config.yaml")
}

// Stop stops the Collector and removes it.
func (c *Collector) Stop(ctx context.Context) error {
	var errs []error
	if out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "5", c.ID).CombinedOutput(); err != nil {
		errs = append(errs, fmt.Errorf("otelcoltest: docker stop %s: %v: %s", c.ID, err, strings.TrimSpace(string(out))))
	}
	// Removed whether or not it stopped: it was run without --rm.
	if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", c.ID).CombinedOutput(); err != nil {
		errs = append(errs, fmt.Errorf("otelcoltest: docker rm %s: %v: %s", c.ID, err, strings.TrimSpace(string(out))))
	}
	return errors.Join(errs...)
}

// Find is every exported line that holds one of needles, one entry each,
// naming the signal and the needle: what the Collector has written so far.
func (c *Collector) Find(needles ...string) ([]string, error) {
	var found []string
	for _, s := range Signals {
		raw, err := os.ReadFile(filepath.Join(c.Dir, s+".jsonl"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("otelcoltest: read %s: %w", s, err)
		}
		for i, line := range bytes.Split(raw, []byte("\n")) {
			for _, n := range needles {
				if n != "" && bytes.Contains(line, []byte(n)) {
					found = append(found, fmt.Sprintf("%s line %d holds %q", s, i+1, n))
				}
			}
		}
	}
	return found, nil
}

func (c *Collector) wait(ctx context.Context, healthPort int) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	url := "http://127.0.0.1:" + strconv.Itoa(healthPort) + "/"
	var last error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return fmt.Errorf("otelcoltest: %w", err)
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
			return fmt.Errorf("otelcoltest: the Collector's health check did not answer within a minute: %v", last)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// freePort is a loopback port reserved for the rest of the process
// (internal/testsupport/portreserve): outside the kernel's ephemeral range, so
// no :0 bind on the host is handed it before the Collector binds it, or
// while it is closed.
func freePort() (int, error) {
	p, err := portreserve.Port()
	if err != nil {
		return 0, fmt.Errorf("otelcoltest: %w", err)
	}
	return p, nil
}
