//go:build integration

package orker_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
)

// TestIntegration_StateVolume_HolderKeepsStateBetweenContainers: a provider
// session's state mount (provider-contract.md D1) keeps what one operation's
// container wrote for the next, which runs after the first has stopped,
// because its holder keeps the tmpfs volume mounted; it is bounded in bytes;
// its holder is one container carrying the Orker's label; and after Close
// neither the holder nor the volume is left.
func TestIntegration_StateVolume_HolderKeepsStateBetweenContainers(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	rt := orker.NewDockerRuntime()
	_, err := rt.Pull(ctx, orker.BindProbeImage)
	must.OKf(t, err, "pull %s", orker.BindProbeImage)
	owner := proof.OrkerID("statevol")
	cli := containerCLI(t)
	list := func(args ...string) []string {
		out, err := exec.CommandContext(ctx, cli, args...).CombinedOutput()
		must.OKf(t, err, "%s %s: %s", cli, strings.Join(args, " "), out)
		return strings.Fields(string(out))
	}

	m, err := orker.OpenStateMount(ctx, rt, owner, 1<<20)
	must.OKf(t, err, "open a state mount")
	t.Cleanup(func() { _ = m.Close(context.WithoutCancel(ctx)) })
	if holders := list("ps", "-q", "--filter", "label=ork.orker="+owner, "--filter", "label="+orker.StateHolderLabel+"="+m.Volume()); len(holders) != 1 {
		t.Fatalf("%d running holders of %s carry ork.orker=%s; want 1", len(holders), m.Volume(), owner)
	}

	run := func(name, script string) (int32, string) {
		spec := orker.ContainerSpec{
			Image: orker.BindProbeImage, Command: []string{"sh", "-c", script}, WorkDir: "/",
			Network: orker.NetworkNone, CPUs: "0.5", Memory: "64Mi", PidsLimit: 64, RunAsOrker: true,
			Volumes:        []orker.StateVolumeMount{{Name: m.Volume(), Destination: "/orkstack/service/state"}},
			Labels:         map[string]string{"ork.orker": owner, "ork.task": "statevol-" + name},
			ReadOnlyRootfs: true, DropAllCapabilities: true, NoNewPrivileges: true, SeccompProfile: orker.SeccompBuiltin, Init: true,
		}
		id, err := rt.Create(ctx, spec)
		if id != "" {
			t.Cleanup(func() { _ = rt.Remove(context.WithoutCancel(ctx), id) })
		}
		must.OKf(t, err, "create %s", name)
		var out bytes.Buffer
		must.OKf(t, rt.Start(ctx, id, &out, &out), "start %s", name)
		status, err := rt.Wait(ctx, id)
		must.OKf(t, err, "wait for %s", name)
		must.OKf(t, rt.Remove(ctx, id), "remove %s", name)
		return status.Code, strings.TrimSpace(out.String())
	}

	must.OKf(t, m.Alive(ctx), "a fresh holder is alive")
	// The mount is the Orker's uid's alone, and nothing on it runs.
	if code, out := run("stat", `stat -c '%u %a' /orkstack/service/state && printf '#!/bin/sh\necho ran\n' > /orkstack/service/state/x && chmod +x /orkstack/service/state/x && /orkstack/service/state/x; echo exit=$?`); code != 0 ||
		!strings.HasPrefix(out, strconv.Itoa(os.Getuid())+" 700") || strings.Contains(out, "\nran") || strings.HasSuffix(out, "exit=0") {
		t.Fatalf("the state mount: exit %d, %q; want owned by %d, mode 700, nothing executable", code, out, os.Getuid())
	}
	if code, out := run("write", `rm -f /orkstack/service/state/x; echo kept-across-operations > /orkstack/service/state/session && echo wrote`); code != 0 || out != "wrote" {
		t.Fatalf("the first operation: exit %d, %q", code, out)
	}
	// The first container has stopped and been removed: without the holder
	// Docker would have unmounted the volume and its contents with it.
	if code, out := run("read", `cat /orkstack/service/state/session`); code != 0 || out != "kept-across-operations" {
		t.Fatalf("the next operation read exit %d, %q; want what the first wrote", code, out)
	}
	// The bound holds: 2 MiB into a 1 MiB state mount meets "no space". (The
	// control is the 1-line write above, which fit.)
	if code, out := run("fill", `dd if=/dev/zero of=/orkstack/service/state/fill bs=1024 count=2048 2>&1; echo exit=$?`); code != 0 || !strings.Contains(out, "No space left") {
		t.Fatalf("filling the state mount: exit %d, %q; want no space", code, out)
	}

	// The inode bound: 64, the root directory among them.
	if code, out := run("inodes", `rm -f /orkstack/service/state/fill; n=0; for i in $(seq 1 70); do touch /orkstack/service/state/f$i 2>/dev/null && n=$((n+1)); done; echo $n`); code != 0 || out != "62" {
		t.Fatalf("files made in the state mount: exit %d, %q; want 62 (64 inodes: the root and the session file are two)", code, out)
	}

	must.OKf(t, m.Close(ctx), "close the state mount")
	if left := list("ps", "-a", "-q", "--filter", "label="+orker.StateHolderLabel+"="+m.Volume()); len(left) != 0 {
		t.Fatalf("the holder is left after close: %v", left)
	}
	if left := list("volume", "ls", "-q", "--filter", "name="+m.Volume()); len(left) != 0 {
		t.Fatalf("the volume is left after close: %v", left)
	}
}
