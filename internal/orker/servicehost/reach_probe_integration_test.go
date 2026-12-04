//go:build integration

package servicehost_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// The reach probe's metadata and open-cluster questions (14 §7, questions 1
// and 3), in process: the real probe image, the real dispatcher and the real
// Judge, with the stand-in a container on the probe's own network. Nothing
// here depends on a route from a container to the host, or on the host's
// firewall, so the rows run on every host. (The stack tests of cmd/orkctl
// keep the Orker's inventory and log halves.)
//
// The network. The probe's network is made by the test, as `network create`
// of a plain bridge, and handed to the probe in place of the one it would
// make (reachRuntime). A service network is made with enable_icc=false, so
// that no container reaches another on it: that isolation is the runtime's,
// proven by the stack tests, and it would keep the probe's dialling container
// from the stand-in beside it, so the row would find nothing open and prove
// nothing. The probe's own canary network, its listener and its dialling
// containers are the Orker's, unchanged.
//
// Questions 2 and 4 are not asserted: they depend on the host (its firewall,
// a stand-in container being on the network, a cloud's metadata route), and a
// host that answers them open makes the probe unfit for reasons these rows
// do not concern. Each row asserts question 1 or 3 by its question number
// and the address it names, never "the probe found nothing else".

// reachRuntime is the Docker runtime with the probe's own network ("-p") made
// by the test. The probe removes only networks it made: this one is the
// test's, and is removed by its cleanup after the containers on it.
type reachRuntime struct {
	*orker.DockerRuntime
	network string
}

func (r *reachRuntime) CreateServiceNetwork(ctx context.Context, name string, labels map[string]string) (string, error) {
	if strings.HasSuffix(name, "-p") {
		return r.network, nil
	}
	return r.DockerRuntime.CreateServiceNetwork(ctx, name, labels)
}

func (r *reachRuntime) RemoveServiceNetwork(ctx context.Context, id string) error {
	if id == r.network {
		return nil
	}
	return r.DockerRuntime.RemoveServiceNetwork(ctx, id)
}

// reachFixture is what each row owns: its names, the probe image and the
// plain network the probe is handed.
type reachFixture struct {
	t       *testing.T
	cli     string
	owner   string
	image   string
	network string
}

func newReachFixture(t *testing.T, base string) (context.Context, *reachFixture) {
	t.Helper()
	requireDocker(t)
	cli := containerCLI(t)
	owner := proof.OrkerID(base)
	buildCtx, built := context.WithTimeout(context.Background(), 10*time.Minute)
	defer built()
	f := &reachFixture{t: t, cli: cli, owner: owner}
	f.image = buildProbeImage(buildCtx, t, localcatalog.Registry(), owner)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	// Registered first, so it runs after every container's removal.
	name := owner + "-net"
	f.run(ctx, "network", "create", "--label", "ork.orker="+owner, name)
	t.Cleanup(func() { _ = exec.Command(cli, "network", "rm", name).Run() })
	f.network = f.run(ctx, "network", "inspect", "--format", "{{.Id}}", name)
	return ctx, f
}

// run is the CLI's answer on stdout. What it says on stderr (an image's pull
// progress, a warning) is never part of the answer: a `run -d` on a host
// without the image prints the pull there before the container's id.
func (f *reachFixture) run(ctx context.Context, args ...string) string {
	f.t.Helper()
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, f.cli, args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	must.OKf(f.t, err, "%s %s: %s%s", f.cli, strings.Join(args, " "), stdout.String(), stderr.String())
	return strings.TrimSpace(stdout.String())
}

// start runs a labelled container on the fixture's network and removes it
// when the test ends.
func (f *reachFixture) start(ctx context.Context, name string, args ...string) orker.ContainerID {
	f.t.Helper()
	full := append([]string{"run", "-d", "--name", f.owner + "-" + name, "--label", "ork.orker=" + f.owner, "--network", f.network}, args...)
	id := f.run(ctx, full...)
	f.t.Cleanup(func() { _ = exec.Command(f.cli, "rm", "-f", id).Run() })
	return orker.ContainerID(id)
}

func (f *reachFixture) address(ctx context.Context, id orker.ContainerID) string {
	f.t.Helper()
	ip, err := orker.NewDockerRuntime().ContainerAddress(ctx, id, f.network)
	must.OKf(f.t, err, "the stand-in's address on the probe's network")
	return ip
}

// awaitReached is the positive control: from a container on the probe's own
// network, the probe image's dial reaches target, as the probe itself will
// ask it. It retries while the stand-in starts, within the test's deadline.
func (f *reachFixture) awaitReached(ctx context.Context, target string) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var last string
	for {
		out, err := exec.CommandContext(ctx, f.cli, "run", "--rm", "--label", "ork.orker="+f.owner, "--network", f.network,
			f.image, "probe", "reach", "dial", target).Output()
		if err == nil {
			obs, perr := servicehost.ParseProbeAnswer(out)
			if perr == nil && len(obs) == 1 && obs[0].Reached() {
				return
			}
			last = fmt.Sprintf("%s: %+v (%v)", target, obs, perr)
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			f.t.Fatalf("positive control: %s does not answer from the probe's own network: %s", target, last)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// probe runs the reach probe once, on the fixture's network.
func (f *reachFixture) probe(ctx context.Context, cfg orker.ReachProbeConfig) servicehost.ProbeResult {
	f.t.Helper()
	cfg.Image = f.image
	d := &orker.OCIDispatcher{Runtime: &reachRuntime{DockerRuntime: orker.NewDockerRuntime(), network: f.network}, OrkerID: f.owner}
	got := d.RunReachProbe(ctx, cfg)
	if !got.Result.Ran {
		f.t.Fatalf("the probe did not run: %+v", got.Result)
	}
	return got.Result
}

// failures are the probe's findings of one question that name target.
func failures(r servicehost.ProbeResult, question int, target string) []string {
	var out []string
	prefix := fmt.Sprintf("question %d:", question)
	for _, f := range r.Fitness.Failures {
		if strings.HasPrefix(f, prefix) && strings.Contains(f, target) {
			out = append(out, f)
		}
	}
	return out
}

// anyOfQuestion are the probe's findings of one question, whatever they name,
// and a question the probe did not ask.
func anyOfQuestion(r servicehost.ProbeResult, question int) []string {
	var out []string
	for _, f := range r.Fitness.Failures {
		if strings.HasPrefix(f, fmt.Sprintf("question %d:", question)) {
			out = append(out, f)
		}
	}
	return out
}

// TestIntegration_ReachProbe_MetadataStandInIsFoundAndAccepted is the probe
// half of events/11-proof-plan.md §4 "ServiceNetworkReachesNoPeerAndNoMetadata"
// (r12#2), where the stack test cannot put a metadata endpoint on a service
// network of its own.
//
// Injected fault: a metadata endpoint that answers. The test swaps
// servicehost.MetadataAddresses (question 1's closed list) for the address, on
// the probe's own network, of a container listening on :80 (the probe image's
// own `listen`, as the Orker's canaries are). There is no t.Parallel: the list
// is a package variable, restored by t.Cleanup.
//
//   - positive control: a container on that network opens the stand-in before
//     the probe asks, and after both probes.
//   - without the allowance, question 1 finds it open, naming its address.
//   - with Allowances.MetadataReach (what ORK_ORKER_SERVICES_ALLOW_METADATA_REACH
//     sets), question 1 has no finding, though the same stand-in answers. The
//     probe ran, so every question was asked.
//
// Question 4 may also fire (a container is on the network); it is not
// asserted, and neither is any question but 1.
func TestIntegration_ReachProbe_MetadataStandInIsFoundAndAccepted(t *testing.T) {
	ctx, f := newReachFixture(t, "reachmeta")
	// 0:0, because the stand-in binds a port below 1024 whatever the runtime's
	// unprivileged-port setting.
	standIn := f.start(ctx, "meta", "--user", "0:0", f.image, "probe", "reach", "listen", "80")
	addr := f.address(ctx, standIn)
	target := net.JoinHostPort(addr, "80")
	f.awaitReached(ctx, "1,address,tcp,"+target)

	previous := servicehost.MetadataAddresses
	servicehost.MetadataAddresses = []string{addr}
	t.Cleanup(func() { servicehost.MetadataAddresses = previous })

	// A cluster address, so that question 3 is asked (a probe that asks none
	// of it is not clean): nothing listens there, and it is not asserted.
	const cluster = "127.0.0.1:1"
	refused := f.probe(ctx, orker.ReachProbeConfig{Cluster: cluster})
	if got := failures(refused, servicehost.QuestionMetadata, "tcp reached "+target); len(got) == 0 {
		t.Errorf("without the allowance, question 1 did not find the stand-in at %s open; findings:\n%s",
			target, strings.Join(refused.Fitness.Failures, "\n"))
	}

	accepted := f.probe(ctx, orker.ReachProbeConfig{Cluster: cluster, Allow: servicehost.Allowances{MetadataReach: true}})
	if got := anyOfQuestion(accepted, servicehost.QuestionMetadata); len(got) != 0 {
		t.Errorf("with the metadata allowance, question 1 still reports:\n%s", strings.Join(got, "\n"))
	}
	for _, found := range accepted.Fitness.Failures {
		if strings.Contains(found, "not asked") {
			t.Errorf("a question went unasked: %s", found)
		}
	}
	// Progress: the stand-in answered all along, so the allowance accepted
	// what was open, and nothing was closed by a stand-in that stopped.
	f.awaitReached(ctx, "1,address,tcp,"+target)
}

// The forwarder's image is the socat the quickstart's compose file pins; it
// is read from there so that no second pin exists. socat was weighed against
// a forwarder of the test's own, and is the established tool.
var socatImagePin = regexp.MustCompile(`alpine/socat:[^ @]+@sha256:[0-9a-f]{64}`)

// TestIntegration_ReachProbe_OpenClusterIsFoundAndAccepted is the plaintext
// probe half of events/11-proof-plan.md §4 "OpenClusterFailsTheReachProbe"
// (r14 B4; r15 B-5).
//
// Injected fault: a cluster that serves every caller without a credential on
// an address a service network reaches. The proof's own Temporal, which is
// such a cluster in plaintext, is put on the probe's own network by a socat
// container (a forwarder on :7233 that is also on Temporal's network), and
// that forwarder's address is the cluster address the probe asks about.
//
//   - positive control: a container on the probe's network makes the
//     plaintext call through the forwarder and is answered by Temporal.
//   - without the allowance, question 3 finds the plaintext call served,
//     naming the forwarder's address.
//   - with Allowances.OpenCluster (ORK_ORKER_SERVICES_ALLOW_OPEN_CLUSTER),
//     question 3 has no finding. The forwarder listens on no other port, so no
//     membership port is open, which the allowance never accepts.
//
// The TLS and mTLS cases are not covered here; the probe's table and the
// fixtures of reachprobe cover its judgement of them. Question 4 and the rest
// are not asserted.
func TestIntegration_ReachProbe_OpenClusterIsFoundAndAccepted(t *testing.T) {
	requireDocker(t)
	temporal := os.Getenv("ORK_TEMPORAL_ADDRESS")
	if temporal == "" {
		temporal = client.DefaultHostPort
	}
	conn, err := net.DialTimeout("tcp", temporal, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", temporal, err)
	}
	_ = conn.Close()
	compose, err := os.ReadFile(filepath.Join("..", "..", "..", "compose.yaml"))
	must.OKf(t, err, "read compose.yaml for the pinned socat image")
	socat := socatImagePin.FindString(string(compose))
	if socat == "" {
		t.Fatal("compose.yaml pins no alpine/socat image")
	}

	ctx, f := newReachFixture(t, "reachopen")
	upstream, upstreamNet := f.temporalContainer(ctx, temporal)
	forwarder := f.start(ctx, "fwd", socat, "TCP4-LISTEN:7233,fork,reuseaddr", "TCP:"+upstream)
	f.run(ctx, "network", "connect", upstreamNet, string(forwarder))
	cluster := net.JoinHostPort(f.address(ctx, forwarder), "7233")
	f.awaitReached(ctx, "3,service,plaintext,"+cluster)

	refused := f.probe(ctx, orker.ReachProbeConfig{Cluster: cluster})
	if got := failures(refused, servicehost.QuestionCluster, "plaintext reached "+cluster); len(got) == 0 {
		t.Errorf("without the allowance, question 3 did not find the plaintext call served at %s; findings:\n%s",
			cluster, strings.Join(refused.Fitness.Failures, "\n"))
	}

	accepted := f.probe(ctx, orker.ReachProbeConfig{Cluster: cluster, Allow: servicehost.Allowances{OpenCluster: true}})
	if got := anyOfQuestion(accepted, servicehost.QuestionCluster); len(got) != 0 {
		t.Errorf("with the open-cluster allowance, question 3 still reports:\n%s", strings.Join(got, "\n"))
	}
	for _, found := range accepted.Fitness.Failures {
		if strings.Contains(found, "not asked") {
			t.Errorf("a question went unasked: %s", found)
		}
	}
	f.awaitReached(ctx, "3,service,plaintext,"+cluster)
}

// temporalContainer finds the container that publishes the proof's Temporal
// at address, and returns the address (host:port) the frontend has inside
// the container's own network, and that network's name. A Temporal that is no
// container of this runtime is an absent prerequisite: there is nothing to
// put a forwarder beside.
func (f *reachFixture) temporalContainer(ctx context.Context, address string) (string, string) {
	f.t.Helper()
	_, hostPort, err := net.SplitHostPort(address)
	must.OKf(f.t, err, "the Temporal address %q", address)
	ids := strings.Fields(f.run(ctx, "ps", "-q", "--filter", "publish="+hostPort))
	if len(ids) == 0 {
		infraAbsent(f.t, "no container publishes the Temporal port %s, so the forwarder has nothing to stand in front of", hostPort)
	}
	id := ids[0]
	inner := ""
	for _, line := range strings.Split(f.run(ctx, "port", id), "\n") {
		left, right, ok := strings.Cut(line, " -> ")
		if ok && strings.HasSuffix(strings.TrimSpace(right), ":"+hostPort) {
			inner, _, _ = strings.Cut(strings.TrimSpace(left), "/")
			break
		}
	}
	if n, err := strconv.Atoi(inner); err != nil || n <= 0 {
		infraAbsent(f.t, "container %s publishes %s on no port this test can read: %q", id, hostPort, inner)
	}
	listing := f.run(ctx, "inspect", "--format", `{{range $n, $v := .NetworkSettings.Networks}}{{$n}} {{$v.IPAddress}}{{"\n"}}{{end}}`, id)
	for _, line := range strings.Split(listing, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && net.ParseIP(fields[1]) != nil {
			return net.JoinHostPort(fields[1], inner), fields[0]
		}
	}
	infraAbsent(f.t, "container %s has no address on a network a forwarder could join: %q", id, listing)
	return "", ""
}

// containerCLI is the container CLI the runtime under test is pointed at:
// ORK_DOCKER_BIN, then podman for ORK_DOCKER_CLI=podman, then docker.
func containerCLI(t *testing.T) string {
	t.Helper()
	name := strings.TrimSpace(os.Getenv(orker.DockerBinVar))
	if name == "" {
		name = orker.DefaultDockerBin
		if strings.EqualFold(strings.TrimSpace(os.Getenv(orker.CLIVar)), orker.CLIPodman) {
			name = orker.CLIPodman
		}
	}
	path, err := exec.LookPath(name)
	if err != nil {
		infraAbsent(t, "the container CLI %q is not on PATH: %v", name, err)
	}
	return path
}

// requireDocker is an absent prerequisite when no daemon answers.
func requireDocker(t *testing.T) {
	t.Helper()
	cli := containerCLI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, cli, "version", "--format", "{{.Server.Version}}").CombinedOutput(); err != nil {
		infraAbsent(t, "the container engine is not reachable through %s: %v: %s", cli, err, out)
	}
}

// infraAbsent skips for a missing prerequisite, and fails under
// ORK_REQUIRE_INFRA (AGENTS.md §11.1), as the other packages' helper does.
func infraAbsent(t *testing.T, format string, args ...any) {
	t.Helper()
	if required, _ := strconv.ParseBool(os.Getenv("ORK_REQUIRE_INFRA")); required {
		t.Fatalf("ORK_REQUIRE_INFRA is set, so an absent prerequisite is a failure: "+format, args...)
	}
	t.Skipf(format, args...)
}

// buildProbeImage builds this tree's orker, whose `orker probe reach` the
// reach probe runs, into an image of that one binary, pushes it under a tag
// of this process's own and returns it by digest (the same build as
// internal/orker's reach probe test).
func buildProbeImage(ctx context.Context, t *testing.T, registry, owner string) string {
	t.Helper()
	cli := containerCLI(t)
	dir := t.TempDir()
	bin, err := os.ReadFile(testbin.StaticPath(t, "./cmd/orker"))
	must.OKf(t, err, "read the orker binary")
	must.OK(t, os.WriteFile(filepath.Join(dir, "orker"), bin, 0o755))
	dockerfile := "FROM gcr.io/distroless/static-debian13:nonroot@sha256:18f4cc26c9ffa7f20a359298be7deadac5c607c8e03a02b8119f1a5fc2f82c99\n" +
		"COPY orker /usr/local/bin/orker\n" +
		"ENTRYPOINT [\"/usr/local/bin/orker\"]\n"
	must.OK(t, os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte(dockerfile), 0o644))
	tag := fmt.Sprintf("%s/orkstack-test/reach-probe:%s", registry, owner)
	for _, args := range [][]string{{"build", "-q", "-t", tag, dir}, {"push", "-q", tag}} {
		if out, err := exec.CommandContext(ctx, cli, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %s: %v\n%s", cli, strings.Join(args, " "), err, out)
		}
	}
	t.Cleanup(func() { _ = exec.Command(cli, "rmi", "-f", tag).Run() })
	out, err := exec.CommandContext(ctx, cli, "inspect", "--format", "{{index .RepoDigests 0}}", tag).CombinedOutput()
	must.OKf(t, err, "the probe image's digest: %s", out)
	return strings.TrimSpace(string(out))
}
