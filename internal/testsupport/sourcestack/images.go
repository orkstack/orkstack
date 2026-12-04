package sourcestack

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// The images a stack runs: the mandatory Bash source fixture, and this build's
// orker image, which a source host built from source names as its reach
// probe's (ORK_ORKER_SERVICES_PROBE_IMAGE). Each is pushed to the local
// registry under a tag of its caller's own (AGENTS.md §11.1) and returned
// with the function that removes it from the daemon.

// Registry is the local registry the test images are pushed to.
func Registry() string {
	if registry := os.Getenv("ORK_TEST_REGISTRY"); registry != "" {
		return registry
	}
	return "localhost:5001"
}

func docker(ctx context.Context, args ...string) error {
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return nil
}

func removeImage(tag string) func() {
	return func() { _ = exec.Command("docker", "image", "rm", "-f", tag).Run() }
}

// The source fixtures a stack runs: the mandatory Bash one, and the Go one
// (a static binary on a distroless base, with no shell).
const (
	FixtureBash = "bash"
	FixtureGo   = "go"
)

// BuildSourceFixture builds test/fixtures/source-<fixture> under
// <registry>/orkstack-test/service-<name>:<tag> and pushes it. The Go
// fixture's binary is built static from this tree into its build context.
func BuildSourceFixture(ctx context.Context, root, registry, fixture, name, tag string) (string, func(), error) {
	ref := fmt.Sprintf("%s/orkstack-test/service-%s:%s", registry, name, tag)
	dir := filepath.Join(root, "test", "fixtures", "source-"+fixture)
	buildContext := dir
	switch fixture {
	case FixtureBash:
	case FixtureGo:
		tmp, err := os.MkdirTemp("", "sourcestack-go-")
		if err != nil {
			return "", func() {}, err
		}
		defer os.RemoveAll(tmp)
		build := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(tmp, "source-go"), "./test/fixtures/source-go")
		build.Dir, build.Env = root, append(os.Environ(), "CGO_ENABLED=0")
		if out, err := build.CombinedOutput(); err != nil {
			return "", func() {}, fmt.Errorf("build the Go fixture: %v\n%s", err, out)
		}
		buildContext = tmp
	default:
		return "", func() {}, fmt.Errorf("no source fixture %q: %s or %s", fixture, FixtureBash, FixtureGo)
	}
	if err := docker(ctx, "build", "-q", "-f", filepath.Join(dir, "Dockerfile"), "-t", ref, buildContext); err != nil {
		return "", func() {}, err
	}
	if err := docker(ctx, "push", "-q", ref); err != nil {
		return "", removeImage(ref), err
	}
	return ref, removeImage(ref), nil
}

// BuildProbeImage builds deploy/Dockerfile's orker target from orkerBin, a
// static build (its base has no C library), labelled with build, pushes it
// under <registry>/orkstack-test/<repo>:<tag> and returns it by digest.
func BuildProbeImage(ctx context.Context, root, orkerBin, registry, repo, tag, build string) (string, func(), error) {
	contextDir, err := os.MkdirTemp("", "sourcestack-probe-")
	if err != nil {
		return "", func() {}, err
	}
	defer os.RemoveAll(contextDir)
	license, err := os.ReadFile(filepath.Join(root, "LICENSE"))
	if err != nil {
		return "", func() {}, fmt.Errorf("read LICENSE: %w", err)
	}
	binDir := filepath.Join(contextDir, "dist", "bin", "linux-"+runtime.GOARCH)
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return "", func() {}, err
	}
	binary, err := os.ReadFile(orkerBin)
	if err != nil {
		return "", func() {}, fmt.Errorf("read %s: %w", orkerBin, err)
	}
	if err := errors.Join(os.WriteFile(filepath.Join(contextDir, "LICENSE"), license, 0o644),
		os.WriteFile(filepath.Join(binDir, "orker"), binary, 0o755)); err != nil {
		return "", func() {}, err
	}
	ref := fmt.Sprintf("%s/orkstack-test/%s:%s", registry, repo, tag)
	if err := docker(ctx, "build", "--quiet", "--provenance=false", "-f", filepath.Join(root, "deploy", "Dockerfile"),
		"--target", "orker", "--build-arg", "BUILD="+build, "-t", ref, contextDir); err != nil {
		return "", func() {}, err
	}
	remove := removeImage(ref)
	if err := docker(ctx, "push", "--quiet", ref); err != nil {
		return "", remove, err
	}
	pinned, err := PinnedInRegistry(ctx, registry, ref)
	return pinned, remove, err
}

// BinaryCommit is the commit a built binary reports (`--version`).
func BinaryCommit(ctx context.Context, bin string, env []string) (string, error) {
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = env
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s --version: %w", bin, err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if rest, ok := strings.CutPrefix(line, "commit:"); ok {
			commit := strings.TrimSpace(rest)
			if commit == "" || commit == "unknown" {
				return "", fmt.Errorf("%s was built from no known commit; its probe image cannot be shown to be its own", bin)
			}
			return commit, nil
		}
	}
	return "", fmt.Errorf("%s --version names no commit:\n%s", bin, out)
}

// PinnedInRegistry is ref, already pushed to registry, pinned by the digest
// the registry gives it.
func PinnedInRegistry(ctx context.Context, registry, ref string) (string, error) {
	name, reference, _ := strings.Cut(strings.TrimPrefix(ref, registry+"/"), ":")
	req, err := http.NewRequestWithContext(ctx, http.MethodHead,
		fmt.Sprintf("http://%s/v2/%s/manifests/%s", registry, name, reference), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, "+
		"application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("HEAD %s: %w", ref, err)
	}
	_ = resp.Body.Close()
	digest := resp.Header.Get("Docker-Content-Digest")
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(digest, "sha256:") {
		return "", fmt.Errorf("HEAD %s = %d, digest %q", ref, resp.StatusCode, digest)
	}
	return fmt.Sprintf("%s/%s@%s", registry, name, digest), nil
}
