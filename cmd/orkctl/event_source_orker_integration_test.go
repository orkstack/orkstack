//go:build integration

package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// The Orker cases of E90 PR3's proof (events/11-proof-plan.md §4), on the
// stack of event_source_stack_integration_test.go.

// fixtureLine is one line the Bash fixture's print: behaviour writes.
const fixtureLine = "orkstack source fixture line"

// instanceLog is what `orkctl event-source logs` printed of one start of one
// instance (0 the latest), stdout and stderr together.
func instanceLog(s *eventSourceStack, source string, start int) string {
	var b strings.Builder
	for _, stream := range [][]string{nil, {"--stderr"}} {
		args := append([]string{"event-source", "logs", source, "--start", strconv.Itoa(start)}, stream...)
		out, errOut, _ := s.CLI(args...)
		b.WriteString(out)
		b.WriteString(errOut)
	}
	return b.String()
}

// TestIntegration_EventSourceInstanceLogsAndRecords: an instance's output is
// readable with `orkctl event-source logs`, every secret value it was given
// masked; a container that prints 100 MiB leaves the first megabyte of its
// start, a bounded tail and a count of what was dropped; and each start of the
// instance leaves a log of its own, the earlier one still readable after the
// next (events/11-proof-plan.md §4, r12#6, r11#8).
func TestIntegration_EventSourceInstanceLogsAndRecords(t *testing.T) {
	const (
		secret  = "s3-src-tok-9f2c71ae"
		printed = 100 << 20
		perHour = 64 << 10
		head    = 1 << 20
		line    = int64(len(fixtureLine) + 1)
	)
	env := []string{"S3_SOURCE_TOKEN=" + secret, orker.SourceHostLogBytesPerHourVar + "=" + strconv.Itoa(perHour)}
	s := newEventSourceStack(t, "logs", sourceStackSpec{orkers: []sourcestack.OrkerSpec{
		{Name: "orker-a", Env: env}, {Name: "orker-b", Env: env}}})
	s.ApplyEcho("on-message")
	id := s.CreateSource("loud", "on-message", "instances: 1\n"+
		"secrets:\n  - name: token\n    source: env:S3_SOURCE_TOKEN\n"+
		"env:\n  SOURCE_FIXTURE_BEHAVIOUR: echo-secrets,print:"+strconv.Itoa(printed)+"\n")
	c := s.AwaitContainers(id, 1)[0]
	s.Await("the first start printed its 100 MiB", func() (bool, string) {
		log := instanceLog(s, "loud", 1)
		return strings.Contains(log, "behaviour print: wrote"), lastLines(log, 5)
	})

	// The start ends: its log is closed, and says what it dropped.
	if out, err := exec.Command("docker", "kill", c.ID).CombinedOutput(); err != nil {
		t.Fatalf("docker kill %s: %v: %s", c.ID, err, out)
	}
	s.Await("the instance started a second time", func() (bool, string) {
		log := instanceLog(s, "loud", 2)
		return strings.Contains(log, "behaviour print: wrote"), lastLines(log, 5)
	})

	first := instanceLog(s, "loud", 1)
	if strings.Contains(first, secret) {
		t.Fatalf("a secret value reached the instance's log")
	}
	if !strings.Contains(first, "secret token=***") {
		t.Fatalf("the masked secret line is not in the log:\n%s", lastLines(first, 20))
	}
	kept := int64(strings.Count(first, fixtureLine+"\n")) * line
	if kept < head-64<<10 || kept > head+perHour+line {
		t.Fatalf("the first start kept %d bytes of what it printed; want its first megabyte and at most %d more", kept, perHour)
	}
	if !strings.Contains(first, "stdout passed its "+strconv.Itoa(perHour)+" bytes an hour ("+orker.SourceHostLogBytesPerHourVar+")") {
		t.Fatalf("the log does not say the budget was passed, naming its setting:\n%s", lastLines(first, 20))
	}
	m := regexp.MustCompile(`(\d+) bytes of stdout were dropped`).FindStringSubmatch(first)
	if m == nil {
		t.Fatalf("the closed start's log does not count what it dropped:\n%s", lastLines(first, 20))
	}
	dropped, _ := strconv.ParseInt(m[1], 10, 64)
	if dropped+kept < printed-64<<10 || dropped+kept > printed+4<<10 {
		t.Fatalf("kept %d and dropped %d of the %d bytes printed", kept, dropped, printed)
	}

	// The second start's log is its own: its head, its secret line masked,
	// and none of the first start's closing count.
	second := instanceLog(s, "loud", 2)
	if strings.Contains(second, secret) || !strings.Contains(second, "secret token=***") {
		t.Fatalf("the second start's log does not hold its own masked secret line")
	}
	if strings.Contains(second, m[0]) {
		t.Fatalf("the second start's log holds the first start's count %q", m[0])
	}
	// The latest start is the default.
	if latest := instanceLog(s, "loud", 0); !strings.Contains(latest, "behaviour print: wrote") || strings.Contains(latest, m[0]) {
		t.Fatalf("logs with no --start did not read the latest start")
	}
}

// lastLines is the last n lines of text, for a failure message.
func lastLines(text string, n int) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// orker4RequireDocker skips (fails under ORK_REQUIRE_INFRA) where a container
// cannot be run.
func orker4RequireDocker(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		infraAbsent(t, "event-source containers run on Linux only")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		infraAbsent(t, "docker is not on PATH: %v", err)
	}
}

// orker4Docker runs docker and returns its trimmed output; a failure ends the
// test.
func orker4Docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := orker4DockerErr(args...)
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

// orker4DockerErr runs docker and returns its trimmed combined output.
func orker4DockerErr(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// orker4ContainerAddress is the address a container has on its network (the
// one network it is on), "" when the runtime gives it none.
func orker4ContainerAddress(t *testing.T, id string) string {
	t.Helper()
	return orker4Docker(t, "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", id)
}

// orker4HostAddress is the host's own address on its default route, which a
// container reaches through its network's gateway. No packet is sent: a UDP
// socket only chooses its source address.
func orker4HostAddress(t *testing.T) string {
	t.Helper()
	c, err := net.Dial("udp4", "192.0.2.1:9")
	if err != nil {
		infraAbsent(t, "the host has no IPv4 default route: %v", err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).IP.String()
}

// orker4Listener runs a TCP listener of the alpine image the Orkers' own boot
// probes use (orker.BindProbeImage; `nc` is its busybox's), on the runtime's
// default network, and returns its container. publish says to publish its
// port on the host's address, which is how a source reaches a broker on its
// host; the port is then returned too.
func orker4Listener(t *testing.T, publish bool) (id, hostPort string) {
	t.Helper()
	args := []string{"run", "-d", "--label", "ork.test=" + exampleImageTag()}
	if publish {
		args = append(args, "-p", "0.0.0.0::8080")
	}
	id = orker4Docker(t, append(args, orker.BindProbeImage, "nc", "-lk", "-p", "8080", "-e", "true")...)
	t.Cleanup(func() { _, _ = orker4DockerErr("rm", "-f", id) })
	if publish {
		_, hostPort, _ = strings.Cut(strings.Fields(orker4Docker(t, "port", id, "8080/tcp"))[0], ":")
	}
	return id, hostPort
}

// orker4ReachPass is what one pass of the Bash fixture's reach: behaviour
// logged: each address, open or closed.
type orker4ReachPass map[string]string

var orker4ReachLine = regexp.MustCompile(`reach (\S+) (open|closed)|behaviour reach: probed`)

// orker4ReachPasses reads the complete passes in an instance's log; a pass
// ends with the line the fixture writes once it has asked every address.
func orker4ReachPasses(log string) []orker4ReachPass {
	var passes []orker4ReachPass
	pass := orker4ReachPass{}
	for _, m := range orker4ReachLine.FindAllStringSubmatch(log, -1) {
		if m[1] != "" {
			pass[m[1]] = m[2]
			continue
		}
		passes = append(passes, pass)
		pass = orker4ReachPass{}
	}
	return passes
}

// orker4Yaml quotes s as a YAML double-quoted scalar for the values these
// tests write (no quote, backslash or newline in any).
func orker4Yaml(s string) string { return `"` + s + `"` }

// TestIntegration_EventSourceServiceNetworkReachesNoPeer is the container
// half of events/11-proof-plan.md §4 "ServiceNetworkReachesNoPeerAndNoMetadata"
// (r12#2): from a source's own container, over the real service network a
// source host makes, another source's container, a task's container, and what
// listens on the host's loopback only (a test listener, and each Orker's admin
// listener) cannot be opened, while a broker published on the host's address
// can. The positive control rides in the same pass of the same container, so
// a closed answer is the network's and not a fixture that asked nothing; each
// closed target's listener is also shown alive from where it stands.
//
// The Orker's reach probe failing (a metadata listener, a plaintext cluster)
// is proven in-process in internal/orker/servicehost; the allowances and a pool
// with no usable host are the stack tests below
// (TestIntegration_EventSourceReachAllowancesWarnAndHost,
// TestIntegration_EventSourceNoUsableHostLeavesTheSourceStarting).
func TestIntegration_EventSourceServiceNetworkReachesNoPeer(t *testing.T) {
	orker4RequireDocker(t)
	s := newEventSourceStack(t, "netreach", sourceStackSpec{})
	s.ApplyEcho("on-message")
	s.Apply("hold-listener", `apiVersion: orkstack/v1
kind: Orkflow
name: hold-listener
description: a task that holds a TCP listener open, for a source to fail to reach.
tasks:
  - id: listen
    uses: shell
    timeout_seconds: 600
    with:
      op: exec
      command: ["sh", "-c", "nc -lk -p 9000 -e true"]
`)
	listening := func(what, container string) {
		s.Await(what+" listens in its own container", func() (bool, string) {
			out, err := orker4DockerErr("exec", container, "nc", "-z", "-w", "2", "127.0.0.1", "9000")
			return err == nil, out
		})
	}

	// Another tenant's source container, with a listener of its own.
	peerID := s.CreateSource("peer", "on-message", "instances: 1\n")
	peer := s.AwaitContainers(peerID, 1)[0]
	orker4Docker(t, "exec", "-d", peer.ID, "nc", "-lk", "-p", "9000", "-e", "true")
	listening("the peer source's container", peer.ID)
	peerAddr := orker4ContainerAddress(t, peer.ID)

	// A task's container, running and listening.
	stdout := s.MustCLI("run", "submit", "hold-listener", "--json")
	submitted := &orkstackv1.SubmitRunResponse{}
	if err := api.UnmarshalJSON([]byte(stdout), submitted); err != nil {
		t.Fatalf("run submit --json: %v: %s", err, stdout)
	}
	runID := submitted.GetRun().GetId()
	t.Cleanup(func() { _, _, _ = s.CLI("run", "cancel", runID) })
	var task string
	s.Await("the task's container runs", func() (bool, string) {
		out, err := orker4DockerErr("ps", "--filter", "label=ork.run="+runID, "--format", "{{.ID}}")
		// The listing is empty until the Orker has started the task's container.
		ids := strings.Fields(out)
		if err != nil || len(ids) == 0 {
			return false, fmt.Sprintf("docker ps --filter label=ork.run=%s: %q (err %v)", runID, out, err)
		}
		task = ids[0]
		return true, out
	})
	listening("the task's container", task)
	taskAddr := orker4ContainerAddress(t, task)
	if taskAddr == "" || peerAddr == "" {
		t.Fatalf("the runtime gave no address to the peer (%q) or the task (%q): nothing to ask", peerAddr, taskAddr)
	}

	// The host's loopback: a listener the test owns, and each Orker's admin
	// listener, both bound to 127.0.0.1 only, asked at the host's own address.
	loop, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	t.Cleanup(func() { _ = loop.Close() })
	go func() {
		for {
			c, err := loop.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	hostIP := orker4HostAddress(t)
	_, loopPort, _ := net.SplitHostPort(loop.Addr().String())
	targets := map[string]string{
		"the peer source's container":  net.JoinHostPort(peerAddr, "9000"),
		"the task's container":         net.JoinHostPort(taskAddr, "9000"),
		"the test's loopback listener": net.JoinHostPort(hostIP, loopPort),
	}
	for _, name := range []string{"orker-a", "orker-b"} {
		_, port, err := net.SplitHostPort(s.Orker(name).Admin)
		if err != nil {
			t.Fatalf("%s's admin address %q: %v", name, s.Orker(name).Admin, err)
		}
		targets[name+"'s admin listener"] = net.JoinHostPort(hostIP, port)
	}
	if c, err := net.DialTimeout("tcp", loop.Addr().String(), 2*time.Second); err != nil {
		t.Fatalf("the test's loopback listener does not answer its own host: %v", err)
	} else {
		_ = c.Close()
	}
	for _, name := range []string{"orker-a", "orker-b"} {
		c, err := net.DialTimeout("tcp", s.Orker(name).Admin, 2*time.Second)
		if err != nil {
			t.Fatalf("%s's admin listener does not answer its own host: %v", name, err)
		}
		_ = c.Close()
	}

	// The positive control: a broker on an ordinary network that publishes
	// its port on the host's address, which a source reaches as it reaches
	// any address its host routes to.
	_, brokerPort := orker4Listener(t, true)
	control := net.JoinHostPort(hostIP, brokerPort)

	list := []string{control}
	for _, addr := range targets {
		list = append(list, addr)
	}
	id := s.CreateSource("reach", "on-message", "instances: 1\nenv:\n  SOURCE_FIXTURE_BEHAVIOUR: "+
		orker4Yaml("reach:"+strings.Join(list, ";"))+"\n")
	s.AwaitContainers(id, 1)
	var passes []orker4ReachPass
	s.Await("two complete passes of the source container's reach checks", func() (bool, string) {
		log := instanceLog(s, "reach", 0)
		passes = orker4ReachPasses(log)
		return len(passes) >= 2, lastLines(log, 12)
	})
	for i, pass := range passes[:2] {
		if pass[control] != "open" {
			t.Fatalf("pass %d: the positive control %s reads %q, so a closed answer proves nothing: %v", i, control, pass[control], pass)
		}
		for what, addr := range targets {
			if pass[addr] != "closed" {
				t.Errorf("pass %d: %s (%s) reads %q from a source container; want closed: %v", i, what, addr, pass[addr], pass)
			}
		}
	}
}

// TestIntegration_EventSourceFullSizeBodiesOnEveryLane (events/11-proof-plan.md
// §4, r14 B3): one instance of four lanes, a thousand messages of exactly the
// source's max_bytes each, published as fast as the lanes take them. Every
// message starts one run, on its first delivery: no receipt but ACCEPTED, so
// no local failure of the answer filesystem (sized for a full body on every
// lane, twice) and no wait for room at the broker, and no delivery count
// above one.
//
// Departures from the row. The Go fixture serves the four lanes (the Bash
// one serves one), and its broker is a directory in the container's 64 MiB
// memory-backed /tmp, so max_bytes is 128 KiB and not the 1 MiB default, and
// the publisher (the fixture's own `publish-many`, run with docker exec: the
// image has no shell) keeps at most 16 messages ready and removes what the
// fixture acknowledged. The answer filesystem's size is the same arithmetic at
// any max_bytes (2 x lanes x max_bytes), and the memory check is the
// documented 2 x concurrency x max_bytes + 32 MiB.
func TestIntegration_EventSourceFullSizeBodiesOnEveryLane(t *testing.T) {
	orker4RequireDocker(t)
	const (
		lanes    = 4
		messages = 1000
		size     = 128 << 10
		wait     = 15 * time.Minute
	)
	registry := localcatalog.Registry()
	requireRegistry(t, registry)
	root := repoRoot(t)
	buildCtx, buildCancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer buildCancel()
	goImage := buildServiceFixture(buildCtx, t, root, registry, serviceFixture{name: "fullsize-go", dir: "source-go"})
	dir := t.TempDir()

	s := newEventSourceStack(t, "fullsize", sourceStackSpec{})
	// The runs only sleep a second: a thousand of them start no container.
	s.Apply("nap", `apiVersion: orkstack/v1
kind: Orkflow
name: nap
description: a run that only sleeps, started by an event source.
tasks:
  - id: nap
    sleep:
      seconds: 1
`)
	doc := filepath.Join(dir, "bodies.evs.yaml")
	if err := os.WriteFile(doc, []byte(sourcestack.SourceDocYAML("bodies", "nap", goImage,
		fmt.Sprintf("instances: 1\nconcurrency: %d\nmax_bytes: %d\n", lanes, size))), 0o644); err != nil {
		t.Fatalf("write the source: %v", err)
	}
	s.MustCLI("event-source", "create", "bodies", "--file", doc)
	id := s.Source("bodies").GetEventSource().GetId()
	c := s.AwaitContainers(id, 1)[0]
	s.AwaitState("bodies", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)

	// One exec writes every message, each exactly size bytes and unlike the
	// others, written and then renamed into ready/, by the fixture's own
	// binary (the image holds nothing else to run).
	const fixture = "/usr/local/bin/source-go"
	counts := func() (string, error) {
		out, err := orker4DockerErr("exec", c.ID, fixture, "counts")
		return strings.TrimSpace(out), err
	}
	pubCtx, pubCancel := context.WithTimeout(context.Background(), wait)
	defer pubCancel()
	began := time.Now()
	published := make(chan error, 1)
	go func() {
		out, err := exec.CommandContext(pubCtx, "docker", "exec", c.ID, fixture, "publish-many",
			strconv.Itoa(messages), strconv.Itoa(size)).CombinedOutput()
		if err != nil {
			err = fmt.Errorf("publish-many %d %d: %v\n%s", messages, size, err, out)
		}
		published <- err
	}()
	// The positive control: publishing landed in the broker, as the fixture
	// itself reports, before the receipts are waited for.
	s.Await("the publisher's messages land in the broker", func() (bool, string) {
		select {
		case err := <-published:
			published <- err
			if err != nil {
				t.Fatalf("%v", err)
			}
		default:
		}
		got, err := counts()
		return err == nil && got != "ready=0 held=0 done=0 dead=0", fmt.Sprintf("%s (err %v)", got, err)
	})
	orkctlPath, _, _ := releaseBinaries(t)
	receipts := func() ([]*orkstackv1.Receipt, string) {
		out, errOut, code := sourcestack.RunCLI(pubCtx, orkctlPath, root, "http://"+s.Engine("ork-a").API, s.AdminToken(),
			"event-source", "receipts", "bodies", "--json", "--limit", strconv.Itoa(messages*2))
		resp := &orkstackv1.ListReceiptsResponse{}
		if code != 0 || api.UnmarshalJSON([]byte(out), resp) != nil {
			return nil, fmt.Sprintf("exit %d: %s", code, errOut)
		}
		return resp.GetReceipts(), ""
	}
	var got []*orkstackv1.Receipt
	s.Await(fmt.Sprintf("%d receipts", messages), func() (bool, string) {
		var why string
		got, why = receipts()
		return len(got) >= messages, fmt.Sprintf("%d receipts %s", len(got), why)
	})
	if err := <-published; err != nil {
		t.Fatalf("%v", err)
	}
	t.Logf("%d messages of %d bytes published in %s", messages, size, time.Since(began).Round(time.Second))
	// Receipts are written before a verdict, and a late one would be a
	// failure of this window: look once more after the last arrived.
	got, _ = receipts()
	ids, runs := map[string]bool{}, map[string]bool{}
	for _, r := range got {
		if r.GetOutcome() != orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED || r.GetDeliveryCount() != 1 ||
			r.GetBodyBytes() != size || r.GetRunId() == "" {
			t.Fatalf("receipt %s of %s: outcome %v (%s %s), delivery %d, %d body bytes, run %q; want ACCEPTED on its first delivery with %d bytes and a run",
				r.GetId(), r.GetMessageId(), r.GetOutcome(), r.GetReason(), r.GetCause(), r.GetDeliveryCount(), r.GetBodyBytes(), r.GetRunId(), size)
		}
		ids[r.GetMessageId()], runs[r.GetRunId()] = true, true
	}
	if len(got) != messages || len(ids) != messages || len(runs) != messages {
		t.Fatalf("%d receipts, %d messages, %d runs; want %d of each", len(got), len(ids), len(runs), messages)
	}
	if st := s.Source("bodies").GetStatus(); st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE ||
		st.GetFailedRevision() != nil || st.GetInstancesReady() != 1 {
		t.Fatalf("the source reads %v after the messages", st)
	}
}

// orker4CreateSource creates source name of the stack's fixture image bound to
// orkflow, as `orkctl event-source create` does, and returns what the command
// said: a refusal is the caller's to judge.
func orker4CreateSource(t *testing.T, s *eventSourceStack, name, orkflow, more string) (stdout, stderr string, code int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".evs.yaml")
	if err := os.WriteFile(path, []byte(sourcestack.SourceDocYAML(name, orkflow, s.Image, more)), 0o644); err != nil {
		t.Fatalf("write the source: %v", err)
	}
	return s.CLI("event-source", "create", name, "--file", path)
}

// orker4WantAllowanceWarning checks that an Orker's boot log has a warning
// that names setting (docs/DEPLOY.md §1: an allowance "is logged at every
// boot"), spelled as the key or as the environment variable.
func orker4WantAllowanceWarning(t *testing.T, log, setting string) {
	t.Helper()
	for _, line := range strings.Split(log, "\n") {
		l := strings.ToLower(line)
		if strings.Contains(l, "warn") && strings.Contains(l, setting) {
			return
		}
	}
	t.Errorf("the Orker's log has no warning naming %s although the operator accepted it (docs/DEPLOY.md §1 says every boot logs it); its log:\n%s", setting, lastLines(log, 40))
}

// TestIntegration_EventSourceReachAllowancesWarnAndHost is the stack half of
// events/11-proof-plan.md §4 "ServiceNetworkReachesNoPeerAndNoMetadata" (r12#2)
// and "OpenClusterFailsTheReachProbe" (r14 B4; r15 B-5): an Orker started with
// both reach allowances, ORK_ORKER_SERVICES_ALLOW_METADATA_REACH=true and
// ORK_ORKER_SERVICES_ALLOW_OPEN_CLUSTER=true, reads fit to host in its
// inventory row with no reason to be unfit, its boot log warns of each
// (allow_metadata_reach, allow_open_cluster; docs/DEPLOY.md §1 says every boot
// logs an accepted allowance), and a source on it runs a message to a
// SUCCEEDED run.
//
// The probe halves are not here: that a reachable metadata listener fails the
// probe's question 1, and that a plaintext cluster fails question 3, are
// proven in-process in internal/orker/servicehost. A stack cannot plant either
// reachably on every host: Docker keeps its user networks apart, so a metadata
// stand-in on a network of its own is never reachable from a service network,
// and a host's firewall may keep containers off the host's own listeners, so a
// forwarder in front of the cluster may not be either. A test that skipped
// there proved nothing on those hosts.
//
// About three minutes: one stack.
func TestIntegration_EventSourceReachAllowancesWarnAndHost(t *testing.T) {
	orker4RequireDocker(t)
	s := newEventSourceStack(t, "reach-allowed", sourceStackSpec{orkers: []sourcestack.OrkerSpec{{
		Name: "orker-a", Env: []string{
			orker.ServicesAllowMetadataReachVar + "=true",
			orker.ServicesAllowOpenClusterVar + "=true"}}}})
	row := s.AwaitOrker("orker-a", "fit to host", func(r *orkstackv1.Orker) bool { return r.GetServiceHost().GetFit() })
	if len(row.GetServiceHost().GetUnfit()) != 0 {
		t.Fatalf("fit and says why it is not: %v", row.GetServiceHost().GetUnfit())
	}
	s.ApplyEcho("on-message")
	id := s.CreateSource("allowed", "on-message", "instances: 1\n")
	c := s.AwaitContainers(id, 1)[0]
	s.Publish(c, "m1", "hello")
	r := s.AwaitReceipt("allowed", "one ACCEPTED receipt", chaosAccepted("dir:m1"))
	if run := s.AwaitRun(r.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the run %s ended %v", r.GetRunId(), run.GetStatus())
	}
	log := s.Log("orker-a")
	orker4WantAllowanceWarning(t, log, "allow_metadata_reach")
	orker4WantAllowanceWarning(t, log, "allow_open_cluster")
}

// TestIntegration_EventSourceNoUsableHostLeavesTheSourceStarting is the stack
// half of events/11-proof-plan.md §4 "ServiceNetworkReachesNoPeerAndNoMetadata"
// (r12#2) and "OpenClusterFailsTheReachProbe" (r14 B4; r15 B-5): a pool with
// no usable source host. A source written for it is accepted (there is no
// write-time check of a pool's hosts; create exits 0), reads STARTING with
// SOURCE_HOST_UNAVAILABLE, has no container, and its status never names
// SERVICE_HOST_UNFIT, which belongs to an Orker's own row. The positive
// control is the same source after the host is usable again: its container
// starts. The refusal is observed to be the engine's decision (the reason is
// reached) before the absence of a container is judged.
//
// The probe halves are not here: that a reachable metadata listener fails the
// probe's question 1, and that a plaintext cluster fails question 3, are
// proven in-process in internal/orker/servicehost, because a stack cannot plant
// either reachably on every host (Docker isolates user networks from one
// another; a host firewall may keep them off its listeners).
//
// An operator's cordon stands in for unfitness: the engine's handover treats a
// host as usable only when it is fit and not cordoned
// (internal/engine/source_handover.go:228, `Usable: s.GetFit() &&
// !d.GetCordoned()`), so a pool whose only source host is cordoned takes the
// same engine path as one whose only host is unfit. The Orker's Fit=false from
// the probe is unit-tested in internal/orker/service_host_test.go. The last
// source host is cordoned with --force.
//
// About three minutes: one stack.
func TestIntegration_EventSourceNoUsableHostLeavesTheSourceStarting(t *testing.T) {
	orker4RequireDocker(t)
	const pool = "main"
	s := newEventSourceStack(t, "no-host", sourceStackSpec{orkers: []sourcestack.OrkerSpec{{Name: "orker-a"}}})
	s.AwaitOrker("orker-a", "fit to host", func(r *orkstackv1.Orker) bool { return r.GetServiceHost().GetFit() })
	s.MustCLI("orker", "cordon", s.Orker("orker-a").ID, "--force", "--reason", "no usable source host")
	s.AwaitOrker("orker-a", "cordoned", func(r *orkstackv1.Orker) bool { return r.GetCordoned() })
	s.ApplyEcho("on-message")
	out, errOut, code := orker4CreateSource(t, s, "nohost", "on-message", "instances: 1\n")
	if code != 0 {
		t.Fatalf("a source on pool %q with no usable host must be accepted, not refused:\n%s%s", pool, out, errOut)
	}
	id := s.Source("nohost").GetEventSource().GetId()
	chaosWait(t, 3*time.Minute, "the source reads STARTING with SOURCE_HOST_UNAVAILABLE", func() (bool, string) {
		st := s.Source("nohost").GetStatus()
		return st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING &&
			st.GetReason() == "SOURCE_HOST_UNAVAILABLE", st.String()
	})
	if st := s.Source("nohost").GetStatus().String(); strings.Contains(st, "SERVICE_HOST_UNFIT") {
		t.Fatalf("the source's status names SERVICE_HOST_UNFIT, which belongs to the Orker's own row:\n%s", st)
	}
	if rows := s.Containers(id); len(rows) != 0 {
		t.Fatalf("a pool with no usable host started an instance container: %v", rows)
	}
	// The positive control: the host usable again, the same source starts.
	s.MustCLI("orker", "uncordon", s.Orker("orker-a").ID)
	s.AwaitContainers(id, 1)
}
