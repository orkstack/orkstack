//go:build integration

package main

import (
	"context"
	"fmt"
	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The Orker, container and runtime chaos cases of E90 PR3's proof
// (events/11-proof-plan.md §5, S3's rows), on the Bash fixture and the stack
// of event_source_stack_integration_test.go. The fixture's "broker" is a
// directory inside each container, so a message in a container dies with it:
// what a redelivery to another instance needs (a shared broker) is PR4's.
//
// Every fault is made with a real thing: SIGKILL and SIGTERM to the Orker's
// own process, the stack's fault proxy between the Orker and its engine, and
// the fixture's own behaviours (SOURCE_FIXTURE_BEHAVIOUR). No hand-written
// fake stands in for a service here.
//
// The "nothing happened" assertions are held to AGENTS.md §11.1: each is read
// in a window in which something else is seen to progress (the clock of an
// exit the control makes, a control source's message ending in a run).

const (
	// chaosOrphanBound is the fixture's orphanSeconds (the contract's default,
	// 60 s), the longest a container runs on once its Orker's beat has stopped.
	chaosOrphanBound = 60 * time.Second
	// chaosSlack is what a slow host adds to a bound before it is a failure.
	chaosSlack = 45 * time.Second
	// chaosPark is the event-source profile's park (pkg/eventsources
	// DefaultParkSeconds): how long an instance holds a message it cannot
	// settle before it releases everything.
	chaosPark = 300 * time.Second
)

var chaosHosts = []string{"orker-a", "orker-b"}

// chaosWait polls ok every half second until it holds, for at most limit. It
// is stack.Await with a bound of the test's own.
func chaosWait(t *testing.T, limit time.Duration, what string, ok func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		done, saw := ok()
		if done {
			t.Logf("observed: %s", what)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: never observed within %s; last: %s", what, limit, saw)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// chaosHost is the name of the stack's Orker that has identity id.
func chaosHost(t *testing.T, s *eventSourceStack, id string) string {
	t.Helper()
	for _, name := range chaosHosts {
		if o := s.Orker(name); o != nil && o.ID == id {
			return name
		}
	}
	t.Fatalf("no Orker of the stack has identity %s", id)
	return ""
}

// chaosOther is the stack's Orker that is not host.
func chaosOther(host string) string {
	if host == chaosHosts[0] {
		return chaosHosts[1]
	}
	return chaosHosts[0]
}

// chaosSource creates source name (one instance, bound to on_message) whose
// container misbehaves as behaviour says ("" for the well-behaved fixture).
func chaosSource(s *eventSourceStack, name, behaviour string) string {
	doc := "instances: 1\n"
	if behaviour != "" {
		doc += "env:\n  SOURCE_FIXTURE_BEHAVIOUR: " + behaviour + "\n"
	}
	return s.CreateSource(name, "on_message", doc)
}

// chaosSourceInvalid creates source name as chaosSource does, for a document
// the engine stores and then judges invalid. The create waits for its source
// (the waiting create), so it exits 1 with OBJECT_INVALID on stderr while the
// source stays stored (it prints "Created event source" first), and the test
// goes on to read it. Any other outcome fails.
func chaosSourceInvalid(t *testing.T, s *eventSourceStack, name, behaviour string) string {
	t.Helper()
	doc := "instances: 1\nenv:\n  SOURCE_FIXTURE_BEHAVIOUR: " + behaviour + "\n"
	path := filepath.Join(t.TempDir(), name+".evs.yaml")
	if err := os.WriteFile(path, []byte(sourcestack.SourceDocYAML(name, "on_message", s.Image, doc)), 0o644); err != nil {
		t.Fatalf("%v", err)
	}
	stdout, stderr, code := s.CLI("event-source", "create", name, "--file", path)
	if code != 1 || !strings.Contains(stderr, "OBJECT_INVALID") || !strings.Contains(stdout, "Created event source") {
		t.Fatalf("event-source create %s: exit %d, want 1 naming OBJECT_INVALID after storing it\n%s%s", name, code, stdout, stderr)
	}
	return s.Source(name).GetEventSource().GetId()
}

// chaosInspect is what the container runtime says of container id: its state
// and exit code, or gone when it has no such container.
func chaosInspect(id string) (state string, exit int, gone bool) {
	out, err := exec.Command("docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", id).CombinedOutput()
	if err != nil {
		return "", 0, true
	}
	f := strings.Fields(string(out))
	if len(f) != 2 {
		return strings.TrimSpace(string(out)), 0, false
	}
	exit, _ = strconv.Atoi(f[1])
	return f[0], exit, false
}

// chaosExec runs sh -c script inside container id.
func chaosExec(id, script string) (string, error) {
	out, err := exec.Command("docker", "exec", id, "sh", "-c", script).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// chaosLogs is what container id printed.
func chaosLogs(id string) string {
	out, _ := exec.Command("docker", "logs", id).CombinedOutput()
	return string(out)
}

// chaosSweep removes the stopped containers of source id that no Orker is
// left to remove (a killed Orker's that stays down).
func chaosSweep(t *testing.T, sourceID string) {
	t.Cleanup(func() {
		out, _ := exec.Command("docker", "ps", "-aq", "--filter", "label=ork.source="+sourceID, "--filter", "status=exited").Output()
		if ids := strings.Fields(string(out)); len(ids) > 0 {
			_ = exec.Command("docker", append([]string{"rm", "-f"}, ids...)...).Run()
		}
	})
}

// chaosInstance is instance 0 of source name.
func chaosInstance(s *eventSourceStack, name string) *orkstackv1.EventSourceInstance {
	for _, i := range s.Source(name).GetStatus().GetInstances() {
		if i.GetIndex() == 0 {
			return i
		}
	}
	return nil
}

func chaosAccepted(id string) func(*orkstackv1.Receipt) bool {
	return func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED && (id == "" || r.GetMessageId() == id)
	}
}

// chaosProgress publishes a message to a control source's container and waits
// for it to end in a run: the positive control of a window that asserts
// something did not happen.
func chaosProgress(t *testing.T, s *eventSourceStack, source, sourceID, message string, within time.Duration) {
	t.Helper()
	cs := s.Containers(sourceID)
	if len(cs) != 1 {
		t.Fatalf("control source %s has %d containers; want 1", source, len(cs))
	}
	s.Publish(cs[0], message, "control")
	chaosWait(t, within, source+" accepts "+message, func() (bool, string) {
		rs := s.Receipts(source)
		for _, r := range rs {
			if chaosAccepted("dir:" + message)(r) {
				return true, ""
			}
		}
		return false, fmt.Sprint(rs)
	})
}

// chaosFS is the free inodes and free bytes of the file system holding path.
func chaosFS(t *testing.T, path string) (inodes, bytes uint64) {
	t.Helper()
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		t.Fatalf("statfs %s: %v", path, err)
	}
	return uint64(st.Ffree), uint64(st.Bavail) * uint64(st.Bsize)
}

// TestIntegration_EventSourceChaos_OrkerKilledNeverRestarted: an Orker killed
// (SIGKILL) with a message in its instance's hand, and never started again,
// its container runtime alive (11 §5, r11#5). Its container releases what it
// holds, takes nothing and exits by itself within the orphan bound, observed
// at the runtime; the held message ends in no run, though the engine is
// reachable again; the instance is started on the other host, whose first
// message ends in exactly one run; and when that Orker's identity boots again
// it removes the exited container. The control of the window is that very
// replacement. The message's redelivery to a second instance needs a shared
// broker (PR4); the Bash fixture's broker dies with its container.
func TestIntegration_EventSourceChaos_OrkerKilledNeverRestarted(t *testing.T) {
	s := newEventSourceStack(t, "chaos-kill", sourceStackSpec{})
	s.ApplyEcho("on_message")
	id := chaosSource(s, "orphan", "")
	chaosSweep(t, id)
	c := s.AwaitContainers(id, 1)[0]
	host := chaosHost(t, s, c.OrkerID)

	// A message in hand: the Orker cannot ask the engine about it, so the
	// container goes on holding it.
	s.Orker(host).Engine.Cut()
	s.Publish(c, "held1", "in hand")
	chaosWait(t, time.Minute, "the container holds held1", func() (bool, string) {
		out, err := chaosExec(c.ID, "test -e /tmp/broker/held/held1 && echo held")
		return err == nil && out == "held", out
	})

	killed := time.Now()
	s.Kill(host)
	chaosWait(t, chaosOrphanBound+chaosSlack, "the orphaned container exits by itself", func() (bool, string) {
		state, _, gone := chaosInspect(c.ID)
		return !gone && state == "exited", state
	})
	if took := time.Since(killed); took > chaosOrphanBound+chaosSlack {
		t.Fatalf("the orphan took %s to exit; the bound is %s", took, chaosOrphanBound)
	}
	// Exit 3 is the fixture's own orphan exit: it saw the beat stop and
	// ended, it was not killed.
	if _, code, _ := chaosInspect(c.ID); code != 3 {
		t.Fatalf("the orphan exited %d; want 3, the fixture's own orphan exit", code)
	}

	// The engine is reachable again; the dead Orker's message must not start
	// a run, and the instance must come up on the other host.
	s.Orker(host).Engine.Restore()
	var replacement sourcestack.Container
	chaosWait(t, 4*time.Minute, "the instance runs on the other host", func() (bool, string) {
		rows := s.Containers(id)
		for _, r := range rows {
			if r.OrkerID != c.OrkerID {
				replacement = r
				return true, ""
			}
		}
		return false, fmt.Sprint(rows)
	})
	s.Publish(replacement, "m2", "after")
	r := s.AwaitReceipt("orphan", "m2 accepted", chaosAccepted("dir:m2"))
	if r.GetOrkerId() != replacement.OrkerID || s.AwaitRun(r.GetRunId()).GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("m2's receipt %v; want a run that succeeded, from %s", r, replacement.OrkerID)
	}
	for _, rc := range s.Receipts("orphan") {
		if rc.GetMessageId() == "dir:held1" {
			t.Fatalf("the killed Orker's held message has a receipt: %v", rc)
		}
	}
	if n := s.Outcomes("orphan")[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED]; n != 1 {
		t.Fatalf("%d accepted receipts; want m2's alone", n)
	}

	// Its identity boots again: it removes the container it left.
	s.StartOrker(host)
	chaosWait(t, time.Minute, "the booted Orker removes the exited container", func() (bool, string) {
		state, _, gone := chaosInspect(c.ID)
		return gone, state
	})
}

// TestIntegration_EventSourceChaos_ImageIgnoresTheBeat: an image that does not
// watch its Orker's beat (11 §5, r14 B10), its Orker killed and booted again.
// It runs on, asked nothing, past the bound at which a source that keeps the
// contract (the control, on the same Orker) has exited; at the boot of that
// Orker's identity it is removed before the Orker is fit to host. This is
// stated as the image's fault, not asserted to be impossible.
func TestIntegration_EventSourceChaos_ImageIgnoresTheBeat(t *testing.T) {
	s := newEventSourceStack(t, "chaos-beat", sourceStackSpec{orkers: []sourcestack.OrkerSpec{{Name: "orker-a", MaxInstances: 2}}})
	s.ApplyEcho("on_message")
	stubbornID := chaosSource(s, "stubborn", "ignore-beat")
	controlID := chaosSource(s, "keeps", "")
	chaosSweep(t, stubbornID)
	chaosSweep(t, controlID)
	stubborn := s.AwaitContainers(stubbornID, 1)[0]
	control := s.AwaitContainers(controlID, 1)[0]

	s.Kill("orker-a")
	chaosWait(t, chaosOrphanBound+chaosSlack, "the control exits at the orphan bound", func() (bool, string) {
		state, _, gone := chaosInspect(control.ID)
		return !gone && state == "exited", state
	})
	// The window's progress is the control's exit: a further half minute on,
	// the image that ignores the beat is still running.
	time.Sleep(30 * time.Second)
	if state, _, gone := chaosInspect(stubborn.ID); gone || state != "running" {
		t.Fatalf("the image that ignores the beat is %q (gone %v) after its Orker's beat stopped; it should run on", state, gone)
	}

	s.StartOrker("orker-a")
	chaosWait(t, time.Minute, "the booted Orker removes the container that ignored the beat", func() (bool, string) {
		state, _, gone := chaosInspect(stubborn.ID)
		return gone, state
	})
}

// TestIntegration_EventSourceChaos_CrashLoop: an image that exits non-zero at
// its start, one that exits 0, and one killed for memory by one message
// (11 §5, r14). Each is started again with a wait that doubles to the pinned
// bound (here four seconds), shown as STARTING with its attempt, the reason it
// last failed with and the next start, and the source is never paused. The
// workflow's history length after a hundred restarts (the row's last claim) is
// the injected-clock case of S5's, not read here.
func TestIntegration_EventSourceChaos_CrashLoop(t *testing.T) {
	const maxWait = 4 * time.Second
	s := newEventSourceStack(t, "chaos-crash", sourceStackSpec{
		orkers:    []sourcestack.OrkerSpec{{Name: "orker-a", MaxInstances: 3}, {Name: "orker-b", MaxInstances: 3}},
		engineEnv: []string{eventsources.EnvRestartMaxInterval + "=" + maxWait.String()},
	})
	s.ApplyEcho("on_message")
	cases := []struct {
		source, behaviour string
		reasons           []string
	}{
		{"exit_nonzero", "exit:1", []string{"SERVICE_FAILED", "SERVICE_EXITED", "SERVICE_NOT_READY"}},
		{"exit_zero", "exit:0", []string{"SERVICE_EXITED", "SERVICE_NOT_READY"}},
		{"oom_on_message", "oom-on-message", []string{"SERVICE_OOM_KILLED", "SERVICE_FAILED", "SERVICE_EXITED"}},
	}
	ids := map[string]string{}
	for _, c := range cases {
		ids[c.source] = chaosSource(s, c.source, c.behaviour)
	}
	// The memory case needs a message at each start: one goroutine offers
	// one to whatever container of the source is running, until the test ends.
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go func() {
		for ctx.Err() == nil {
			if rows, err := sourcestack.Containers(ctx, ids["oom_on_message"]); err == nil {
				for _, r := range rows {
					_ = sourcestack.Publish(ctx, sourcestack.FixtureBash, r.ID, "big", "x")
				}
			}
			time.Sleep(time.Second)
		}
	}()

	// All three loop at once: sample them together until each has been
	// started six times, remembering what each showed on the way.
	type seen struct {
		starting, next bool
		longest        time.Duration
	}
	obs := map[string]*seen{}
	for _, c := range cases {
		obs[c.source] = &seen{}
	}
	chaosWait(t, 4*time.Minute, "six attempts of each, every one after a wait", func() (bool, string) {
		all := true
		var saw []string
		for _, c := range cases {
			got := s.Source(c.source)
			if got.GetStatus().GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED || got.GetEventSource().GetPause() != nil {
				t.Fatalf("%s is paused: %v", c.source, got.GetEventSource().GetPause())
			}
			in := chaosInstance(s, c.source)
			o := obs[c.source]
			o.starting = o.starting || in.GetState() == orkstackv1.InstanceState_INSTANCE_STATE_STARTING
			o.next = o.next || in.GetNextStartAt() != nil
			o.longest = max(o.longest, in.GetRestartDelay().AsDuration())
			all = all && in.GetAttempt() >= 6
			saw = append(saw, in.String())
		}
		return all, strings.Join(saw, "\n")
	})
	for _, c := range cases {
		o, in := obs[c.source], chaosInstance(s, c.source)
		if !o.starting || !o.next {
			t.Fatalf("%s: STARTING seen %v, a next start seen %v; the instance should read STARTING with its next start: %v", c.source, o.starting, o.next, in)
		}
		if !slices.Contains(c.reasons, in.GetLastFailure()) {
			t.Fatalf("%s: last failure %q; want one of %v", c.source, in.GetLastFailure(), c.reasons)
		}
		// The wait doubled (it was seen above the first second) and stopped at
		// the pinned bound.
		if o.longest <= time.Second || o.longest > maxWait+time.Second {
			t.Fatalf("%s: the longest restart delay seen was %s; want above 1s and at most %s", c.source, o.longest, maxWait)
		}
		if p := s.Source(c.source).GetEventSource().GetPause(); p != nil {
			t.Fatalf("%s is paused at the end: %v", c.source, p)
		}
	}
}

// TestIntegration_EventSourceChaos_ContainerBreaksTheContract: a container
// that answers one poll twice, offers a message nobody polled, answers over
// its bound, puts a link where its answer belongs, or says fatal (11 §5). The
// attempt ends SERVICE_CONTRACT_VIOLATION (SERVICE_CONFIG_REJECTED for fatal),
// is not started again, and the source is paused EVENT_SOURCE_INSTANCE_FAILED
// with that reason. A source that keeps the contract, beside them, goes on
// accepting messages.
func TestIntegration_EventSourceChaos_ContainerBreaksTheContract(t *testing.T) {
	s := newEventSourceStack(t, "chaos-contract", sourceStackSpec{orkers: []sourcestack.OrkerSpec{
		{Name: "orker-a", MaxInstances: 3}, {Name: "orker-b", MaxInstances: 3}}})
	s.ApplyEcho("on_message")
	controlID := chaosSource(s, "keeps", "")
	cases := []struct{ source, behaviour, reason string }{
		{"second_answer", "second-answer", "SERVICE_CONTRACT_VIOLATION"},
		{"unpolled", "unpolled", "SERVICE_CONTRACT_VIOLATION"},
		{"oversize_step", "oversize-step", "SERVICE_CONTRACT_VIOLATION"},
		{"link_answer", "link-answer", "SERVICE_CONTRACT_VIOLATION"},
		{"fatal", "fatal", "SERVICE_CONFIG_REJECTED"},
	}
	ids := map[string]string{}
	for _, c := range cases {
		ids[c.source] = chaosSource(s, c.source, c.behaviour)
	}
	for _, c := range cases {
		t.Run(c.source, func(t *testing.T) {
			var pause *orkstackv1.EventSourcePause
			chaosWait(t, 3*time.Minute, c.source+" is paused", func() (bool, string) {
				got := s.Source(c.source)
				pause = got.GetEventSource().GetPause()
				return got.GetStatus().GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED && pause != nil, got.GetStatus().String()
			})
			if pause.GetCause() != orkstackv1.PauseCause_PAUSE_CAUSE_ENGINE || pause.GetCode() != eventsources.PauseInstanceFailed ||
				pause.GetRefusalCode() != c.reason {
				t.Fatalf("pause %v; want OrkStack's, %s, refusal %s", pause, eventsources.PauseInstanceFailed, c.reason)
			}
			// Not retried: with the source paused no container of it runs.
			s.AwaitContainers(ids[c.source], 0)
		})
	}
	if st := s.Source("keeps").GetStatus(); st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE {
		t.Fatalf("the control source reads %v beside five that broke the contract", st.GetState())
	}
	s.AwaitContainers(controlID, 1)
	chaosProgress(t, s, "keeps", controlID, "after-the-breaks", time.Minute)
}

// TestIntegration_EventSourceChaos_HostileImage: images that, in a tight loop,
// swap their answer files, message and lane directory for links to files
// outside, to /proc/self/environ and to a FIFO; fill their answer file system;
// make a million entries; nest past the path limit; and keep their files at
// mode 000 (11 §5, r11#6, r12#1, r12#15). The Orker keeps its other
// instances working (a control source accepts a message before, during and
// after, each ending in a run), stays fit, no receipt of a hostile source
// names a body other than the one published, and the free inodes and bytes of
// the file system beside the Orkers' work root do not move beyond what a busy
// host's noise explains (a million entries or a gigabyte leaked to the host
// would). What this does not read: that no staged object's digest is of a
// file outside the mount (a receipt's body size is the proxy used), and that
// cleaning up takes constant time.
func TestIntegration_EventSourceChaos_HostileImage(t *testing.T) {
	const (
		body         = "payload"
		inodeBound   = 300_000
		bytesBound   = 768 << 20
		hostileLimit = 90 * time.Second
	)
	s := newEventSourceStack(t, "chaos-hostile", sourceStackSpec{orkers: []sourcestack.OrkerSpec{
		{Name: "orker-a", MaxInstances: 3}, {Name: "orker-b", MaxInstances: 3}}})
	s.ApplyEcho("on_message")
	controlID := chaosSource(s, "keeps", "")
	s.AwaitContainers(controlID, 1)
	chaosProgress(t, s, "keeps", controlID, "before", time.Minute)

	root := bindableOrkerWorkRoot(t)
	inodes0, bytes0 := chaosFS(t, root)
	whats := []string{"swap-links", "fill-answer", "million-entries", "deep-nest", "mode-000"}
	ids := map[string]string{}
	created := time.Now()
	for _, w := range whats {
		ids[w] = chaosSource(s, "hostile_"+strings.ReplaceAll(w, "-", "_"), "hostile:"+w)
	}
	ctx := context.Background()
	for _, w := range whats {
		// The Orker judges the attack: it may end the container and start
		// another, or refuse the image on its first read of the answer files
		// (SERVICE_CONTRACT_VIOLATION), which pauses the source and leaves no
		// container (swap-links, mode-000). Both are correct outcomes. Offering
		// the message is best effort, and what is asserted of it holds whether
		// or not it was offered. A container the Orker ends at once (exit 1,
		// then a restart back-off that grows to minutes) may never be running
		// when the running ones are polled. So a start the runtime recorded
		// since the hostile sources were created counts as having one, but
		// only with the fixture's own word in that instance's first log that
		// it began its attack: a start alone would also pass an image that
		// died of something else.
		refused := false
		chaosWait(t, 2*time.Minute, "hostile-"+w+" has a container or is refused", func() (bool, string) {
			rows, _ := sourcestack.Containers(ctx, ids[w])
			for _, r := range rows {
				_ = sourcestack.Publish(ctx, sourcestack.FixtureBash, r.ID, "h-"+w, body)
			}
			if len(rows) > 0 {
				return true, ""
			}
			started, err := sourcestack.ContainersStarted(ctx, ids[w], created)
			if len(started) > 0 && strings.Contains(instanceLog(s, "hostile_"+strings.ReplaceAll(w, "-", "_"), 1), "behaviour hostile: ") {
				return true, ""
			}
			got := s.Source("hostile_" + strings.ReplaceAll(w, "-", "_"))
			pause := got.GetEventSource().GetPause()
			if got.GetStatus().GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED &&
				pause.GetCode() == eventsources.PauseInstanceFailed && pause.GetRefusalCode() == "SERVICE_CONTRACT_VIOLATION" {
				refused = true
				return true, ""
			}
			return false, fmt.Sprintf("no container running or started (events: %v); status %v, pause %v", err, got.GetStatus(), pause)
		})
		if refused {
			// A refused image is not started again while the source is paused.
			s.AwaitContainers(ids[w], 0)
		}
	}
	// The window: the attacks run while the control keeps ending messages in
	// runs.
	chaosProgress(t, s, "keeps", controlID, "during", hostileLimit)
	time.Sleep(hostileLimit / 2)
	chaosProgress(t, s, "keeps", controlID, "late", hostileLimit)

	for _, w := range whats {
		for _, r := range s.Receipts("hostile_" + strings.ReplaceAll(w, "-", "_")) {
			if b := r.GetBodyBytes(); b != 0 && b != int64(len(body)) {
				t.Fatalf("hostile-%s: receipt %v names a body of %d bytes; the image published %d", w, r, b, len(body))
			}
		}
	}
	inodes1, bytes1 := chaosFS(t, root)
	if inodes0 > inodes1 && inodes0-inodes1 > inodeBound {
		t.Fatalf("the host lost %d free inodes (%d to %d) during the attacks; bound %d", inodes0-inodes1, inodes0, inodes1, inodeBound)
	}
	if bytes0 > bytes1 && bytes0-bytes1 > bytesBound {
		t.Fatalf("the host lost %d free bytes during the attacks; bound %d", bytes0-bytes1, int64(bytesBound))
	}
	for _, name := range chaosHosts {
		row := s.AwaitOrker(name, "still fit to host", func(r *orkstackv1.Orker) bool { return r.GetServiceHost().GetFit() })
		if len(row.GetServiceHost().GetUnfit()) != 0 {
			t.Fatalf("%s is fit and says why it is not: %v", name, row.GetServiceHost().GetUnfit())
		}
	}
}

// TestIntegration_EventSourceChaos_LyingImage: an image that reports one
// identity for every message, and one that reports a delivery limit of a
// billion (11 §5). The first's later messages are DUPLICATE of the first's run;
// the second's check is OBJECT_INVALID and it consumes nothing, which is read
// while a control source ends a message in a run. Neither touches the control.
// The rows for an acknowledgement without a verdict and for a delivery count
// that never rises need a message the engine releases, which this stack has no
// way to make (see the report).
func TestIntegration_EventSourceChaos_LyingImage(t *testing.T) {
	s := newEventSourceStack(t, "chaos-lying", sourceStackSpec{})
	s.ApplyEcho("on_message")
	controlID := chaosSource(s, "keeps", "")
	sameID := chaosSource(s, "same_identity", "same-identity")
	limitID := chaosSourceInvalid(t, s, "billion_limit", "delivery-limit:1000000000")
	s.AwaitContainers(controlID, 1)

	// One identity for every message.
	c := s.AwaitContainers(sameID, 1)[0]
	s.Publish(c, "a1", "first")
	first := s.AwaitReceipt("same_identity", "the first message accepted", chaosAccepted(""))
	s.Publish(c, "a2", "second")
	dup := s.AwaitReceipt("same_identity", "the second is a duplicate", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DUPLICATE
	})
	if dup.GetRunId() != first.GetRunId() || dup.GetMessageId() != first.GetMessageId() {
		t.Fatalf("the duplicate %v is not of the first's run %s (message %s)", dup, first.GetRunId(), first.GetMessageId())
	}
	if n := s.Outcomes("same_identity")[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED]; n != 1 {
		t.Fatalf("%d accepted receipts for one identity; want 1", n)
	}

	// A delivery limit nobody reaches.
	chaosWait(t, 3*time.Minute, "the source's check is OBJECT_INVALID", func() (bool, string) {
		st := s.Source("billion_limit").String()
		return strings.Contains(st, "OBJECT_INVALID"), st
	})
	// A message offered to whatever container of it is still running.
	if rows := s.Containers(limitID); len(rows) > 0 {
		s.Publish(rows[0], "b1", "not consumed")
	}
	chaosProgress(t, s, "keeps", controlID, "control-1", time.Minute)
	time.Sleep(20 * time.Second)
	chaosProgress(t, s, "keeps", controlID, "control-2", time.Minute)
	if rs := s.Receipts("billion_limit"); len(rs) != 0 {
		t.Fatalf("the source that lied about its delivery limit consumed: %v", rs)
	}
}

// TestIntegration_EventSourceChaos_SourceHostCordonedDrainedStopped: a source
// host cordoned, drained and stopped (SIGTERM, with the stack's 30 s stop
// grace), the last source host of the pool, and a pool whose hosts are full
// (11 §5, r16#7, r13#11). The instance is handed back and runs on the other
// host within seconds, and its next message ends in a run there; the drain
// exits 0; cordoning the last host, or a host whose instances have no room on
// the others, is refused without --force, naming the sources.
func TestIntegration_EventSourceChaos_SourceHostCordonedDrainedStopped(t *testing.T) {
	const moves = 45 * time.Second
	s := newEventSourceStack(t, "chaos-cordon", sourceStackSpec{})
	s.ApplyEcho("on_message")
	id := chaosSource(s, "mover", "")
	c := s.AwaitContainers(id, 1)[0]
	host := chaosHost(t, s, c.OrkerID)

	// movedTo waits for the instance to run on host name alone and ends a
	// message in a run there.
	movedTo := func(what, name string, within time.Duration, message string) {
		t.Helper()
		var at sourcestack.Container
		chaosWait(t, within, what, func() (bool, string) {
			rows := s.Containers(id)
			if len(rows) == 1 && rows[0].OrkerID == s.Orker(name).ID {
				at = rows[0]
				return true, ""
			}
			return false, fmt.Sprint(rows)
		})
		s.Publish(at, message, "moved")
		r := s.AwaitReceipt("mover", message+" accepted", chaosAccepted("dir:"+message))
		if r.GetOrkerId() != s.Orker(name).ID {
			t.Fatalf("%s's receipt names Orker %s; want %s", message, r.GetOrkerId(), s.Orker(name).ID)
		}
	}

	// Cordoned: the instance moves.
	other := chaosOther(host)
	s.MustCLI("orker", "cordon", s.Orker(host).ID, "--reason", "chaos: cordoned")
	movedTo("the cordoned host's instance runs on the other host", other, moves, "c1")
	s.MustCLI("orker", "uncordon", s.Orker(host).ID)

	// Drained: it moves back, and the drain says the Orker holds nothing.
	if out, errOut, code := s.CLI("orker", "drain", s.Orker(other).ID, "--reason", "chaos: drained", "--timeout", "3m"); code != 0 {
		t.Fatalf("drain of %s exited %d\n%s%s", other, code, out, errOut)
	}
	movedTo("the drained host's instance runs on the first host", host, moves, "c2")
	s.MustCLI("orker", "uncordon", s.Orker(other).ID)

	// Stopped with SIGTERM: the instance is handed back to the other host.
	s.Stop(host, 2*time.Minute)
	movedTo("the stopped host's instance runs on the other host", other, 90*time.Second, "c3")
	s.StartOrker(host)

	// The last source host: with the first cordoned, the other is the last.
	s.MustCLI("orker", "cordon", s.Orker(host).ID, "--reason", "chaos: cordoned")
	movedTo("the instance runs on the one host left", other, moves, "c4")
	out, errOut, code := s.CLI("orker", "cordon", s.Orker(other).ID, "--reason", "chaos: the last host")
	if code == 0 || !strings.Contains(out+errOut, "mover") {
		t.Fatalf("cordon of the last host exited %d; want a refusal naming mover\n%s%s", code, out, errOut)
	}
	if rows := s.Containers(id); len(rows) != 1 || rows[0].OrkerID != s.Orker(other).ID {
		t.Fatalf("the refused cordon moved the instance: %v", rows)
	}
	s.MustCLI("orker", "uncordon", s.Orker(host).ID)

	// A pool with no room: two instances on each host, then a cordon that
	// would leave four with two places.
	var names []string
	for _, n := range []string{"f1", "f2", "f3"} {
		names = append(names, n)
		s.AwaitContainers(chaosSource(s, n, ""), 1)
	}
	for _, n := range names {
		s.AwaitState(n, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
	}
	s.AwaitState("mover", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
	for _, name := range chaosHosts {
		out, errOut, code := s.CLI("orker", "cordon", s.Orker(name).ID, "--reason", "chaos: no room elsewhere")
		hit := false
		for _, n := range append([]string{"mover"}, names...) {
			hit = hit || strings.Contains(out+errOut, n)
		}
		if code == 0 || !hit {
			t.Fatalf("cordon of %s on a full pool exited %d; want a refusal naming its sources\n%s%s", name, code, out, errOut)
		}
	}
}

// TestIntegration_EventSourceChaos_TenantFloodsItsMount: one container renames
// files in its own answer mount in a tight loop, on a host with three other
// sources (11 §5, r14 B15). The others' lanes keep every deadline: each round
// of messages published to all three ends in runs within the bound, no
// instance is ever read as SERVICE_HOST_STALLED, and the others' attempts
// do not change. The flood is seen acting (its own log line) before the window.
func TestIntegration_EventSourceChaos_TenantFloodsItsMount(t *testing.T) {
	const rounds = 6
	s := newEventSourceStack(t, "chaos-flood", sourceStackSpec{orkers: []sourcestack.OrkerSpec{{Name: "orker-a", MaxInstances: 4}}})
	s.ApplyEcho("on_message")
	floodID := chaosSource(s, "flood", "flood-mount")
	controls := []string{"calm_1", "calm_2", "calm_3"}
	ids := map[string]string{}
	for _, n := range controls {
		ids[n] = chaosSource(s, n, "")
	}
	flood := s.AwaitContainers(floodID, 1)[0]
	for _, n := range controls {
		s.AwaitContainers(ids[n], 1)
	}
	chaosWait(t, time.Minute, "the flood is acting", func() (bool, string) {
		l := chaosLogs(flood.ID)
		return strings.Contains(l, "behaviour flood-mount"), l
	})
	attempts := map[string]int32{}
	for _, n := range controls {
		attempts[n] = chaosInstance(s, n).GetAttempt()
	}
	for r := 1; r <= rounds; r++ {
		for _, n := range controls {
			cs := s.Containers(ids[n])
			if len(cs) != 1 {
				t.Fatalf("%s has %d containers in round %d; want 1", n, len(cs), r)
			}
			s.Publish(cs[0], fmt.Sprintf("r%d", r), "calm")
		}
		for _, n := range controls {
			chaosWait(t, 30*time.Second, fmt.Sprintf("%s ends round %d in a run", n, r), func() (bool, string) {
				rs := s.Receipts(n)
				for _, rc := range rs {
					if chaosAccepted(fmt.Sprintf("dir:r%d", r))(rc) {
						return true, ""
					}
				}
				return false, fmt.Sprint(rs)
			})
		}
		for _, n := range append([]string{"flood"}, controls...) {
			if st := s.Source(n).GetStatus().String(); strings.Contains(st, "SERVICE_HOST_STALLED") {
				t.Fatalf("%s reads SERVICE_HOST_STALLED in round %d: %s", n, r, st)
			}
		}
		time.Sleep(5 * time.Second)
	}
	for _, n := range controls {
		if in := chaosInstance(s, n); in.GetAttempt() != attempts[n] {
			t.Fatalf("%s was started again (attempt %d, was %d) beside the flood", n, in.GetAttempt(), attempts[n])
		}
	}
}

// TestIntegration_EventSourceChaos_EngineUnreachablePastThePark: the engine
// unreachable from the source host for longer than the park, then back (11 §5;
// and, under the Bash fixture, r14 B11, the fixture's verdict unanswered for
// five minutes). A message in hand is held through the park; past it the
// instance releases everything once and holds and polls nothing for the rest
// (the message is back in the container's ready/, its delivery count still
// 1); the container is the same one, never restarted, never SERVICE_UNRESPONSIVE;
// and when the engine answers the message ends in one run, its delivery count
// at most 2. About seven minutes.
func TestIntegration_EventSourceChaos_EngineUnreachablePastThePark(t *testing.T) {
	s := newEventSourceStack(t, "chaos-park", sourceStackSpec{})
	s.ApplyEcho("on_message")
	id := chaosSource(s, "outage", "")
	c := s.AwaitContainers(id, 1)[0]
	host := chaosHost(t, s, c.OrkerID)
	attempt := chaosInstance(s, "outage").GetAttempt()

	cut := time.Now()
	s.Orker(host).Engine.Cut()
	s.Publish(c, "o1", "in hand")
	chaosWait(t, time.Minute, "the container holds o1", func() (bool, string) {
		out, err := chaosExec(c.ID, "test -e /tmp/broker/held/o1 && echo held")
		return err == nil && out == "held", out
	})
	// Inside the park the message is still held and the container untouched.
	time.Sleep(max(chaosPark-30*time.Second-time.Since(cut), 0))
	if out, err := chaosExec(c.ID, "ls /tmp/broker/held"); err != nil || out != "o1" {
		t.Fatalf("inside the park the container's held/ is %q (%v); want o1", out, err)
	}
	// Past it: released once, held and polled for nothing more.
	chaosWait(t, time.Minute+chaosSlack, "past the park the message is back in ready/, released", func() (bool, string) {
		out, err := chaosExec(c.ID, "ls /tmp/broker/held; echo --; ls /tmp/broker/ready; echo --; cat /tmp/broker/count/o1")
		return err == nil && strings.HasPrefix(out, "--\no1\n--\n1"), out
	})
	time.Sleep(30 * time.Second)
	if out, _ := chaosExec(c.ID, "ls /tmp/broker/held; echo --; cat /tmp/broker/count/o1"); out != "--\n1" {
		t.Fatalf("after the release the container holds or re-took the message: %q", out)
	}
	if state, _, gone := chaosInspect(c.ID); gone || state != "running" {
		t.Fatalf("the container is %q (gone %v) during the outage; it should be untouched", state, gone)
	}
	s.Orker(host).Engine.Restore()

	r := s.AwaitReceipt("outage", "o1 accepted once the engine answers", chaosAccepted("dir:o1"))
	if r.GetDeliveryCount() > 2 {
		t.Fatalf("o1's delivery count rose to %d; at most one rise is allowed", r.GetDeliveryCount())
	}
	if run := s.AwaitRun(r.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("o1's run ended %v", run.GetStatus())
	}
	if n := s.Outcomes("outage")[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED]; n != 1 {
		t.Fatalf("%d accepted receipts; want one run for one message", n)
	}
	in := chaosInstance(s, "outage")
	if in.GetAttempt() != attempt || strings.Contains(in.String(), "SERVICE_UNRESPONSIVE") {
		t.Fatalf("the instance was started again or unresponsive across the outage: %v (attempt was %d)", in, attempt)
	}
	if rows := s.Containers(id); len(rows) != 1 || rows[0].ID != c.ID {
		t.Fatalf("the instance's container changed across the outage: %v, was %s", rows, c.ID)
	}
}

// chaosLongestHold is the event-source profile's longest hold, the bound past
// which a lane that has stopped ends its attempt (servicehost.Unresponsive).
const chaosLongestHold = 960 * time.Second

// TestIntegration_EventSourceChaos_ALaneThatStops (11 §5, r13#2, the
// container half): one of four lanes of the Go fixture stops answering
// (SOURCE_FIXTURE_BEHAVIOUR=stall-lane:2, which the fixture does in its own
// goroutine, its status staying fresh) while the other three take messages.
// Throughout, every message published ends in one run, once, on its first
// delivery, so none is left without a verdict or a receipt, and a message
// published every minute is the progress that makes "the container is still
// the same one" worth reading. One lane of four does not end the attempt on
// the count of stuck lanes (a quarter), so the instance is untouched until the
// profile's longest hold (960 s) has passed since the lane's first missed
// step; then the attempt ends SERVICE_UNRESPONSIVE naming that lane (the
// Orker's log), its container is gone and the instance, ready for over ten
// minutes, is scheduled afresh (03 §3.4) and the source is not paused.
//
// What is not read: the wedge's count at its deadline is in the Orker's
// heartbeat detail only (sourcehost.Snapshot's Lanes.Wedged), which no API,
// CLI or metric carries, and the Orker's own frozen lane
// (SERVICE_HOST_STALLED) needs a seam this stack lacks. About 21 minutes
// on a quiet host (2026-12-02: a 4-minute stack, 960 s and the end), on a
// stack of one source host, so it stays inside the 30 minutes a proof gives a
// test it has not measured; the stack's context allows 40.
func TestIntegration_EventSourceChaos_ALaneThatStops(t *testing.T) {
	const (
		probeEvery = time.Minute
		// the instance is untouched this long after its container was first
		// seen: the lane's wedge began after that, so the hold is at least this.
		untouched = chaosLongestHold - time.Minute
		// the end comes within the hold plus the lane's missed deadline (30 s),
		// the watchdog's looks and the engine's fresh start (a second, seen
		// 2026-12-02): three minutes, so the row stays inside a proof's
		// 30-minute bound for a test it has not measured.
		ends = chaosLongestHold + 3*time.Minute
	)
	// One source host: the row needs one instance on one Orker, and a second
	// Orker's boot and reach probe would only lengthen a test whose 960 s hold
	// cannot be shortened, against the 30 minutes a proof gives a test it has
	// not measured (test/tools/proofrun, jobTimeout).
	s := newEventSourceStack(t, "chaos-lane", sourceStackSpec{fixture: sourcestack.FixtureGo, timeout: 40 * time.Minute,
		orkers: []sourcestack.OrkerSpec{{Name: "orker-a"}}})
	s.ApplyEcho("on_message")
	id := s.CreateSource("lanes", "on_message", "instances: 1\nconcurrency: 4\nenv:\n  SOURCE_FIXTURE_BEHAVIOUR: stall-lane:2\n")
	c := s.AwaitContainers(id, 1)[0]
	began := time.Now()
	attempt := chaosInstance(s, "lanes").GetAttempt()
	// A failure says what each source host saw, whose wedge and hold
	// decisions are not on any API.
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("orker-a's log, last lines:\n%s", lastLines(s.Log("orker-a"), 80))
		}
	})
	chaosWait(t, time.Minute, "the fixture says lane 2 stops answering", func() (bool, string) {
		out := chaosLogs(c.ID)
		return strings.Contains(out, "lane 2 stops answering"), out
	})

	published := 0
	publish := func(label string) {
		t.Helper()
		published++
		s.Publish(c, fmt.Sprintf("%s-%03d", label, published), "body")
	}
	accepted := func(what string, n int) {
		t.Helper()
		chaosWait(t, 4*time.Minute, what, func() (bool, string) {
			return s.Outcomes("lanes")[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] >= n, fmt.Sprint(s.Outcomes("lanes"))
		})
	}
	// The three lanes that work take a burst larger than the lanes there are.
	for range 12 {
		publish("burst")
	}
	accepted("the other lanes end twelve messages in runs", published)

	// Untouched: a message a minute still ends in a run, and the instance is
	// the same attempt in the same container, until the margin before the hold.
	for time.Since(began) < untouched {
		publish("tick")
		accepted(fmt.Sprintf("message %d ends in a run while a lane is stopped", published), published)
		if state, _, gone := chaosInspect(c.ID); gone || state != "running" {
			t.Fatalf("%s after the lane stopped, the container is %q (gone %v); the instance should be untouched until the longest hold (%s)",
				time.Since(began).Round(time.Second), state, gone, chaosLongestHold)
		}
		if in := chaosInstance(s, "lanes"); in.GetAttempt() != attempt {
			t.Fatalf("%s after the lane stopped, the instance is on attempt %d (was %d): %v", time.Since(began).Round(time.Second), in.GetAttempt(), attempt, in)
		}
		deadline := time.Now().Add(probeEvery)
		for time.Now().Before(deadline) && time.Since(began) < untouched {
			time.Sleep(time.Second)
		}
	}

	// Past the longest hold the attempt ends, and the source is started again.
	var last *orkstackv1.EventSourceInstance
	// The wait ends before go test's own deadline, so a miss is this test's
	// failure, with its last reading and the Orkers' logs, not a timeout.
	limit := ends - time.Since(began)
	if dl, ok := t.Deadline(); ok && time.Until(dl)-time.Minute < limit {
		limit = time.Until(dl) - time.Minute
	}
	// An instance that had been ready for ten minutes is scheduled afresh
	// when its attempt fails (03 §3.4, failed-after-healthy): its attempt
	// count starts again at 1 and its row carries no last failure, so the end
	// is read where the Orker says it, and the fresh start from the row.
	first := chaosInstance(s, "lanes").GetStartedAt().AsTime()
	chaosWait(t, limit, "the attempt ends SERVICE_UNRESPONSIVE, naming the stopped lane, and the instance starts again", func() (bool, string) {
		last = chaosInstance(s, "lanes")
		ended := false
		for _, line := range strings.Split(s.Log("orker-a"), "\n") {
			// The lane's own driver and the watchdog over every lane judge the
			// same rule (14 §4.4: a lane wedged past the longest hold); either
			// may look first, and both end it with this reason and detail.
			if strings.Contains(line, "an event source's instance ended") && strings.Contains(line, "reason=SERVICE_UNRESPONSIVE") &&
				strings.Contains(line, servicehost.PastTheHold(2)) {
				ended = true
			}
		}
		return ended && last.GetState() == orkstackv1.InstanceState_INSTANCE_STATE_ACTIVE && last.GetStartedAt().AsTime().After(first), last.String()
	})
	if state, _, gone := chaosInspect(c.ID); !gone && state == "running" {
		t.Fatalf("the instance ended SERVICE_UNRESPONSIVE but its first container still runs")
	}
	if took := time.Since(began); took < untouched {
		t.Fatalf("the attempt ended after %s, before the longest hold (%s)", took, chaosLongestHold)
	}
	if p := s.Source("lanes").GetEventSource().GetPause(); p != nil {
		t.Fatalf("the source is paused: %v", p)
	}
	// Every message ended in one run, on its first delivery, and none is
	// without a receipt.
	receipts := s.Receipts("lanes")
	seen := map[string]bool{}
	for _, r := range receipts {
		if r.GetOutcome() != orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED || r.GetDeliveryCount() != 1 || seen[r.GetMessageId()] {
			t.Fatalf("receipt %v: want one ACCEPTED receipt per message, each on its first delivery", r)
		}
		seen[r.GetMessageId()] = true
	}
	if len(receipts) != published {
		t.Fatalf("%d receipts for %d messages published; no message may be left without a verdict or a receipt", len(receipts), published)
	}
}

// chaosLogTime is the time a text-handler log line (time=RFC3339...) carries,
// false when it has none.
func chaosLogTime(line string) (time.Time, bool) {
	_, rest, ok := strings.Cut(line, "time=")
	if !ok {
		return time.Time{}, false
	}
	stamp, _, _ := strings.Cut(rest, " ")
	at, err := time.Parse(time.RFC3339Nano, strings.Trim(stamp, `"`))
	return at, err == nil
}

// TestIntegration_EventSourceChaos_StoppedWhileTheStoreRefusesWrites (11 §5,
// "An Orker stopped while object storage refuses writes, with a message at
// its limit in hand"): the fixture's broker limit is 5 deliveries, the
// message starts at a delivery count of 4 and the engine is cut, so the
// instance holds it at its fifth and last delivery. The Orker's store then
// answers 503 to every write (RefuseWrites) and the Orker gets SIGTERM. Its
// release of the message needs a required dead-letter receipt the store will
// not take: the test reads, in the Orker's own log, that the failed receipt
// is logged at once (within 30 s of the signal) naming the message and the
// cause, and that the Orker exits inside its stop bound (the 30 s stop grace
// the stack gives, plus the minute it waits for what it evicted, plus 30 s).
// The engine is cut for the whole stop so that the message is still in hand
// when the signal arrives: the Orker's own stop, not an engine's answer,
// decides. The positive control follows: with writes allowed again and the
// Orker started again, a message ends in a run.
//
// About four minutes.
func TestIntegration_EventSourceChaos_StoppedWhileTheStoreRefusesWrites(t *testing.T) {
	const stopBound = 30*time.Second + time.Minute + 30*time.Second
	s := newEventSourceStack(t, "chaos-stop-store", sourceStackSpec{})
	s.ApplyEcho("on_message")
	id := chaosSource(s, "atlimit", "")
	c := s.AwaitContainers(id, 1)[0]
	host := chaosHost(t, s, c.OrkerID)
	h := s.Orker(host)
	t.Cleanup(func() { h.RefuseWrites(false); h.Engine.Restore() })

	if out, err := chaosExec(c.ID, "echo 4 > /tmp/broker/count/lim1"); err != nil {
		t.Fatalf("set lim1's delivery count: %v: %s", err, out)
	}
	h.Engine.Cut()
	s.Publish(c, "lim1", "at its limit")
	chaosWait(t, time.Minute, "the container holds lim1 at its fifth delivery", func() (bool, string) {
		out, err := chaosExec(c.ID, "test -e /tmp/broker/held/lim1 && cat /tmp/broker/count/lim1")
		return err == nil && out == "5", out
	})

	h.RefuseWrites(true)
	stoppedAt := time.Now()
	s.Stop(host, 3*time.Minute)
	took := time.Since(stoppedAt)
	if took > stopBound {
		t.Fatalf("the Orker took %s to exit with the store refusing writes; its stop bound is %s", took.Round(time.Second), stopBound)
	}

	var said string
	for _, line := range strings.Split(s.Log(host), "\n") {
		if !strings.Contains(line, "kind=receipt") {
			continue
		}
		if at, ok := chaosLogTime(line); ok && at.Before(stoppedAt.Add(-2*time.Second)) {
			continue
		}
		said = line
		break
	}
	if said == "" {
		t.Fatalf("the Orker logged no failed receipt after the signal; its log:\n%s", lastLines(s.Log(host), 40))
	}
	if at, ok := chaosLogTime(said); ok && at.Sub(stoppedAt) > 30*time.Second {
		t.Errorf("the failed receipt was logged %s after the signal; want at once (30 s)", at.Sub(stoppedAt).Round(time.Second))
	}
	if !strings.Contains(said, "lim1") {
		t.Errorf("the failed receipt's log line does not name the message (lim1): %s", said)
	}
	if !strings.Contains(said, "503") && !strings.Contains(strings.ToLower(said), "refused") && !strings.Contains(strings.ToLower(said), "unavailable") {
		t.Errorf("the failed receipt's log line does not give the cause (the store's 503): %s", said)
	}

	// The control: writes allowed, the engine back and the Orker started again,
	// a message ends in a run.
	h.RefuseWrites(false)
	h.Engine.Restore()
	s.StartOrker(host)
	var again sourcestack.Container
	chaosWait(t, 3*time.Minute, "the instance runs again", func() (bool, string) {
		rows := s.Containers(id)
		if len(rows) == 1 {
			again = rows[0]
			return true, ""
		}
		return false, fmt.Sprint(rows)
	})
	s.Publish(again, "after", "hello")
	s.AwaitReceipt("atlimit", "a message ends in a run once writes are allowed", chaosAccepted("dir:after"))
}
