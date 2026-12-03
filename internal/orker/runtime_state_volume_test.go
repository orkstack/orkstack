package orker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider/image"
)

// TestStateVolumeArgs: a provider session's state mount is a tmpfs volume
// of the local driver, bounded in bytes and inodes, owned by the Orker's
// uid, with nothing on it executable, and marked so the boot reap finds it
// (provider-contract.md D1).
func TestStateVolumeArgs(t *testing.T) {
	labels := map[string]string{"ork.orker": "o-1", "ork.provider": "gcp"}
	spec := StateVolumeSpec{Bytes: 1 << 20, Inodes: 64, UID: 1000, GID: 1000}
	for _, x := range []dialect{dockerDialect, {cli: CLIPodman, engine: CLIPodman}} {
		args, err := stateVolumeArgs(x, "ork-state-a1b2", spec, labels)
		if err != nil {
			t.Fatal(err)
		}
		line := strings.Join(args, " ")
		for _, want := range []string{
			"volume create", "--driver local", "--opt type=tmpfs", "--opt device=tmpfs",
			"--opt o=size=1048576,nr_inodes=64,mode=0700,uid=1000,gid=1000,nosuid,nodev,noexec",
			"--label " + StateVolumeLabel + "=1", "--label ork.orker=o-1", "--label ork.provider=gcp",
		} {
			if !strings.Contains(line, want) {
				t.Errorf("%s: lacks %q: %s", x.cli, want, line)
			}
		}
		if !strings.HasSuffix(line, " ork-state-a1b2") {
			t.Errorf("%s: the name is not last: %s", x.cli, line)
		}
	}
	// A rootless podman CLI runs the container --userns=keep-id and mounts
	// the volume in its own user namespace, where the Orker's uid is 0: the
	// owner it is given is 0, which the container sees as the Orker's uid
	// (podman.yml run 47028232167 saw uid 1001 shown as 1000). The docker CLI
	// cannot say keep-id, so behind a rootless socket the uid stays as is.
	rootless := dialect{cli: CLIPodman, engine: CLIPodman, rootless: true}
	args, err := stateVolumeArgs(rootless, "ork-state-a1b2", spec, labels)
	if err != nil {
		t.Fatal(err)
	}
	if line := strings.Join(args, " "); !strings.Contains(line, "--opt o=size=1048576,nr_inodes=64,mode=0700,uid=0,gid=0,nosuid,nodev,noexec") {
		t.Errorf("rootless podman: %s", line)
	}
	if err := verifyStateVolume(rootless, `{"type":"tmpfs","device":"tmpfs","o":"size=1048576,nr_inodes=64,mode=0700,uid=0,gid=0,nosuid,nodev,noexec"}`, spec); err != nil {
		t.Errorf("rootless podman's own volume refused: %v", err)
	}
	socket := dialect{cli: CLIDocker, engine: CLIPodman, rootless: true}
	args, err = stateVolumeArgs(socket, "ork-state-a1b2", spec, labels)
	if err != nil {
		t.Fatal(err)
	}
	if line := strings.Join(args, " "); !strings.Contains(line, "uid=1000,gid=1000") {
		t.Errorf("the docker CLI behind a rootless socket: %s", line)
	}
	for name, call := range map[string]func() error{
		"no prefix": func() error { _, err := stateVolumeArgs(dockerDialect, "state-1", spec, nil); return err },
		"a flag":    func() error { _, err := stateVolumeArgs(dockerDialect, "-x", spec, nil); return err },
		"a comma":   func() error { _, err := stateVolumeArgs(dockerDialect, "ork-state-a,b", spec, nil); return err },
		"no size": func() error {
			_, err := stateVolumeArgs(dockerDialect, "ork-state-1", StateVolumeSpec{Inodes: 64}, nil)
			return err
		},
		"no inodes": func() error {
			_, err := stateVolumeArgs(dockerDialect, "ork-state-1", StateVolumeSpec{Bytes: 1}, nil)
			return err
		},
		"a negative owner": func() error {
			_, err := stateVolumeArgs(dockerDialect, "ork-state-1", StateVolumeSpec{Bytes: 1, Inodes: 1, UID: -1}, nil)
			return err
		},
		"a label newline": func() error {
			_, err := stateVolumeArgs(dockerDialect, "ork-state-1", spec, map[string]string{"k": "a\nb"})
			return err
		},
		"a label with an =": func() error {
			_, err := stateVolumeArgs(dockerDialect, "ork-state-1", spec, map[string]string{"k=v": "a"})
			return err
		},
	} {
		if call() == nil {
			t.Errorf("%s: rendered", name)
		}
	}
}

// TestVerifyStateVolume: what the engine reports of a volume it made is
// read back, and one that is not the tmpfs asked for (an engine that
// ignored an option) is refused.
func TestVerifyStateVolume(t *testing.T) {
	spec := StateVolumeSpec{Bytes: 1 << 20, Inodes: 64, UID: 1000, GID: 1000}
	good := `{"device":"tmpfs","o":"size=1048576,nr_inodes=64,mode=0700,uid=1000,gid=1000,nosuid,nodev,noexec","type":"tmpfs"}`
	if err := verifyStateVolume(dockerDialect, good, spec); err != nil {
		t.Fatalf("a volume as asked for: %v", err)
	}
	reordered := `{"device":"tmpfs","o":"noexec,nosuid,nodev,uid=1000,gid=1000,mode=0700,nr_inodes=64,size=1048576","type":"tmpfs"}`
	if err := verifyStateVolume(dockerDialect, reordered, spec); err != nil {
		t.Fatalf("the same options in another order: %v", err)
	}
	for name, raw := range map[string]string{
		"not tmpfs":     `{"device":"/srv","o":"bind","type":"none"}`,
		"another size":  strings.Replace(good, "size=1048576", "size=2097152", 1),
		"no inode cap":  strings.Replace(good, "nr_inodes=64,", "", 1),
		"executable":    strings.Replace(good, ",noexec", "", 1),
		"not JSON":      `size=1`,
		"no options":    `{}`,
		"another owner": strings.Replace(good, "uid=1000", "uid=0", 1),
	} {
		if err := verifyStateVolume(dockerDialect, raw, spec); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestSpec_StateVolumeMount: an operation's container and its holder bind
// the session's volume by name; a name or a destination that could add
// mount options of the caller's choosing is refused.
func TestSpec_StateVolumeMount(t *testing.T) {
	spec := validSpec()
	spec.Volumes = []StateVolumeMount{{Name: "ork-state-a1b2", Destination: "/orkstack/service/state"}, {Name: "ork-answer-c3", Destination: "/orkstack/service/answer"}}
	flags, err := dockerContainerFlags(spec, "ork-op", dockerDialect)
	if err != nil {
		t.Fatal(err)
	}
	line := strings.Join(flags, " ")
	for _, want := range []string{"--mount type=volume,source=ork-state-a1b2,destination=/orkstack/service/state,volume-nocopy",
		"--mount type=volume,source=ork-answer-c3,destination=/orkstack/service/answer,volume-nocopy"} {
		if !strings.Contains(line, want) {
			t.Fatalf("lacks %q: %s", want, line)
		}
	}
	// A Podman engine, through either CLI, is given -v: its --mount knows no
	// nocopy, and it mounts a named volume with flags of its own, so the
	// volume's noexec, nosuid and nodev are stated on the container's mount.
	for _, x := range []dialect{{cli: CLIPodman, engine: CLIPodman}, {cli: CLIPodman, engine: CLIPodman, rootless: true}, {cli: CLIDocker, engine: CLIPodman}} {
		if got := strings.Join(x.stateVolumeFlags(StateVolumeMount{Name: "ork-state-a", Destination: "/s", ReadOnly: true}), " "); got != "--volume ork-state-a:/s:nocopy,noexec,nosuid,nodev,ro" {
			t.Errorf("%+v spells %q", x, got)
		}
	}
	for _, bad := range []StateVolumeMount{
		{Name: "ork-state-a,readonly=false", Destination: "/s"},
		{Name: "other", Destination: "/s"},
		{Name: "ork-state-a", Destination: "s"},
		{Name: "ork-state-a", Destination: "/s,volume-opt=x"},
		{Name: "ork-other-a", Destination: "/s"},
		{Name: "ork-state-a", Destination: "/s:ro"},
	} {
		spec := validSpec()
		spec.Volumes = []StateVolumeMount{bad}
		if _, err := dockerContainerFlags(spec, "ork-op", dockerDialect); err == nil {
			t.Errorf("%+v rendered", bad)
		}
	}
}

// TestHolderSpec: the holder that keeps a session's tmpfs volume mounted
// (Docker unmounts it when its last user stops) runs the pinned probe
// image, does nothing, reaches nothing, is given nothing, and is labelled
// so the boot reap and the container count find it.
func TestHolderSpec(t *testing.T) {
	spec := holderSpec("ork-state-a1b2", map[string]string{"ork.orker": "o-1", "ork.provider": "gcp"})
	switch {
	case spec.Image != BindProbeImage:
		t.Errorf("image %q", spec.Image)
	case spec.Network != NetworkNone:
		t.Errorf("network %q", spec.Network)
	case len(spec.Env) != 0 || len(spec.Mounts) != 0:
		t.Errorf("given env %v or mounts %v", spec.Env, spec.Mounts)
	case len(spec.Volumes) != 1 || spec.Volumes[0].Name != "ork-state-a1b2" || !spec.Volumes[0].ReadOnly:
		t.Errorf("volumes %+v", spec.Volumes)
	case spec.Labels["ork.orker"] != "o-1" || spec.Labels[StateHolderLabel] != "ork-state-a1b2":
		t.Errorf("labels %v", spec.Labels)
	case !spec.RunAsOrker || !spec.NoSwap || !spec.NoCoreDumps || spec.PidsLimit > 4:
		t.Errorf("sandbox %+v", spec)
	case len(spec.Command) == 0 || spec.Command[0] != "sleep":
		t.Errorf("command %v", spec.Command)
	}
	if _, err := dockerContainerFlags(spec, "ork-hold", dockerDialect); err != nil {
		t.Fatalf("the holder does not render: %v", err)
	}
}

// stateRuntime records, in order, what a session's state mount asks of
// the runtime.
type stateRecorder struct {
	ops        []string
	holder     ContainerSpec
	failCreate bool
	createErr  error
	failStart  bool
	failRemove bool
	dead       bool
	// pidErrs are ContainerPid's next answers, in order, before it answers
	// as dead says.
	pidErrs  []error
	pidCalls int
}

func (r *stateRecorder) ContainerPid(_ context.Context, id ContainerID) (int, error) {
	r.pidCalls++
	if len(r.pidErrs) > 0 {
		err := r.pidErrs[0]
		r.pidErrs = r.pidErrs[1:]
		if err != nil {
			return 0, err
		}
	}
	if r.dead {
		return 0, fmt.Errorf("inspect container %s: %w", id, errNoRunningProcess)
	}
	return 42, nil
}

func (r *stateRecorder) CreateStateVolume(_ context.Context, name string, spec StateVolumeSpec, labels map[string]string) error {
	r.ops = append(r.ops, fmt.Sprintf("volume %s %d/%d orker=%s", name, spec.Bytes, spec.Inodes, labels["ork.orker"]))
	return nil
}

func (r *stateRecorder) RemoveStateVolume(_ context.Context, name string) error {
	r.ops = append(r.ops, "rm volume "+name)
	return nil
}

func (r *stateRecorder) Create(_ context.Context, spec ContainerSpec) (ContainerID, error) {
	r.holder = spec
	r.ops = append(r.ops, "create holder")
	if r.createErr != nil {
		return "c-late", r.createErr
	}
	if r.failCreate {
		return "", errors.New("engine said no")
	}
	return "c-1", nil
}

func (r *stateRecorder) Start(_ context.Context, id ContainerID, _, _ io.Writer) error {
	r.ops = append(r.ops, "start "+string(id))
	if r.failStart {
		return errors.New("engine said no")
	}
	return nil
}

func (r *stateRecorder) Remove(_ context.Context, id ContainerID) error {
	r.ops = append(r.ops, "rm "+string(id))
	if r.failRemove {
		return errors.New("removal in progress")
	}
	return nil
}

func testOpen(owed *[]ContainerID) stateOpen {
	return stateOpen{OrkerID: "o-1", Bytes: 1 << 20, Labels: map[string]string{"ork.provider": "gcp"},
		Owe: func(_ context.Context, id ContainerID, _ error) { *owed = append(*owed, id) }}
}

// TestStateMount_Lifecycle: the volume is made before its holder and goes
// after it, so it is never unmounted with a session still open, and a
// session never holds a volume nobody keeps mounted. Both carry the Orker's
// label whatever the caller passed.
func TestStateMount_Lifecycle(t *testing.T) {
	rt := &stateRecorder{}
	var owed []ContainerID
	m, err := openStateMount(context.Background(), rt, testOpen(&owed))
	if err != nil {
		t.Fatal(err)
	}
	if !stateVolumeNamePattern.MatchString(m.Volume()) || rt.holder.Volumes[0].Name != m.Volume() {
		t.Fatalf("volume %q, holder %+v", m.Volume(), rt.holder.Volumes)
	}
	if rt.holder.Labels["ork.orker"] != "o-1" || rt.holder.Labels["ork.provider"] != "gcp" {
		t.Fatalf("holder labels %v", rt.holder.Labels)
	}
	if err := m.Alive(context.Background()); err != nil {
		t.Fatalf("a live holder: %v", err)
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"volume " + m.Volume() + " 1048576/64 orker=o-1", "create holder", "start c-1", "rm c-1", "rm volume " + m.Volume()}
	if !slices.Equal(rt.ops, want) || len(owed) != 0 {
		t.Fatalf("ops %q, owed %v\nwant %q", rt.ops, owed, want)
	}
	if err := m.Close(context.Background()); err != nil || len(rt.ops) != len(want) {
		t.Fatalf("a second close: %v, ops %q", err, rt.ops)
	}
	if err := m.Alive(context.Background()); !errors.Is(err, errStateLost) {
		t.Fatalf("a closed mount is alive: %v", err)
	}
	if _, err := openStateMount(context.Background(), rt, stateOpen{Bytes: 1}); err == nil {
		t.Fatal("a mount with no Orker label opened")
	}
}

// TestStateMount_DeadHolderLosesState: a holder that is gone took the
// session's state with it, and the next operation is told so rather than
// handed an empty mount.
func TestStateMount_DeadHolderLosesState(t *testing.T) {
	rt := &stateRecorder{}
	var owed []ContainerID
	m, err := openStateMount(context.Background(), rt, testOpen(&owed))
	if err != nil {
		t.Fatal(err)
	}
	rt.dead = true
	if err := m.Alive(context.Background()); !errors.Is(err, errStateLost) {
		t.Fatalf("Alive = %v; want the state lost", err)
	}
}

// TestStateMount_AnUnansweredAskIsNotALoss: a runtime that could not be
// asked whether the holder runs says nothing of the state. Alive asks again
// and, answered, goes on; never answered, it fails without reading the
// state as lost, and the mount stays open for the session's next operation.
func TestStateMount_AnUnansweredAskIsNotALoss(t *testing.T) {
	unreachable := errors.New("inspect container c-1: Cannot connect to the Docker daemon")
	for name, c := range map[string]struct {
		errs  []error
		calls int
		ok    bool
	}{
		"answered on the second ask": {errs: []error{unreachable}, calls: 2, ok: true},
		"never answered":             {errs: []error{unreachable, unreachable, unreachable, unreachable}, calls: aliveAsks},
	} {
		t.Run(name, func(t *testing.T) {
			rt := &stateRecorder{}
			var owed []ContainerID
			m, err := openStateMount(context.Background(), rt, testOpen(&owed))
			if err != nil {
				t.Fatal(err)
			}
			m.aliveWait = 0
			rt.pidErrs = c.errs
			err = m.Alive(context.Background())
			switch {
			case c.ok && err != nil:
				t.Fatalf("Alive = %v", err)
			case !c.ok && err == nil:
				t.Fatal("Alive answered with no answer from the runtime")
			case errors.Is(err, errStateLost):
				t.Fatalf("Alive = %v; an unanswered ask read as the state lost", err)
			case rt.pidCalls != c.calls:
				t.Fatalf("asked %d times; want %d", rt.pidCalls, c.calls)
			case m.closed || m.holder == "":
				t.Fatal("the mount was given up")
			}
			if !c.ok && !errors.Is(err, image.ErrStateUnconfirmed) {
				t.Fatalf("Alive = %v; want the state unconfirmed", err)
			}
		})
	}
}

// TestStateMount_ACanceledAskIsNeitherLostNorUnconfirmed: an ask the
// attempt's end cut short says only that.
func TestStateMount_ACanceledAskIsNeitherLostNorUnconfirmed(t *testing.T) {
	rt := &stateRecorder{}
	var owed []ContainerID
	m, err := openStateMount(context.Background(), rt, testOpen(&owed))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	rt.pidErrs = []error{errors.New("inspect container c-1: Cannot connect to the Docker daemon")}
	m.aliveWait = time.Hour
	go cancel()
	err = m.Alive(ctx)
	if !errors.Is(err, context.Canceled) || errors.Is(err, errStateLost) || errors.Is(err, image.ErrStateUnconfirmed) {
		t.Fatalf("Alive = %v; want the cancel alone", err)
	}
}

// TestStateMount_FailuresLeaveNothing: a holder that cannot be made or
// started takes its volume with it; an unanswered create is owed a removal
// and leaves its volume to the boot reap; a holder that cannot be removed
// is owed a removal and keeps its volume.
func TestStateMount_FailuresLeaveNothing(t *testing.T) {
	for name, rt := range map[string]*stateRecorder{"create": {failCreate: true}, "start": {failStart: true}} {
		var owed []ContainerID
		if _, err := openStateMount(context.Background(), rt, testOpen(&owed)); err == nil {
			t.Fatalf("%s: opened", name)
		}
		if last := rt.ops[len(rt.ops)-1]; !strings.HasPrefix(last, "rm volume ") {
			t.Errorf("%s: ops %q end with no volume removal", name, rt.ops)
		}
		if name == "start" && !slices.Contains(rt.ops, "rm c-1") {
			t.Errorf("start: the holder made is not removed: %q", rt.ops)
		}
	}

	rt := &stateRecorder{createErr: fmt.Errorf("create: %w", ErrCreateUnanswered)}
	var owed []ContainerID
	if _, err := openStateMount(context.Background(), rt, testOpen(&owed)); !errors.Is(err, ErrCreateUnanswered) {
		t.Fatalf("an unanswered create: %v", err)
	}
	if !slices.Equal(owed, []ContainerID{"c-late"}) || slices.ContainsFunc(rt.ops, func(op string) bool { return strings.HasPrefix(op, "rm ") }) {
		t.Fatalf("an unanswered create: owed %v, ops %q; want it owed and nothing removed under it", owed, rt.ops)
	}

	rt = &stateRecorder{failRemove: true}
	owed = nil
	m, err := openStateMount(context.Background(), rt, testOpen(&owed))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(context.Background()); err == nil || slices.ContainsFunc(rt.ops, func(op string) bool { return strings.HasPrefix(op, "rm volume") }) {
		t.Fatalf("close with a holder that stayed: %v, ops %q", err, rt.ops)
	}
	if !slices.Equal(owed, []ContainerID{"c-1"}) {
		t.Fatalf("a holder that stayed is not owed: %v", owed)
	}
}

// volumeRuntime holds state volumes, for the boot reap of what an earlier
// process of the same Orker left.
type volumeRuntime struct {
	reapRecorder
	label   string
	listed  []string
	removed []string
	failOn  string
}

func (v *volumeRuntime) ListStateVolumes(_ context.Context, label string) ([]string, error) {
	v.label = label
	return v.listed, nil
}

func (v *volumeRuntime) RemoveStateVolume(_ context.Context, name string) error {
	if name == v.failOn {
		return errors.New("volume is in use")
	}
	v.removed = append(v.removed, name)
	return nil
}

// TestBoot_ReapsItsOwnStateVolumes: the state volumes an earlier process
// of this Orker made are removed at boot, after its containers (the
// holders among them), each tried and a failure not fatal.
func TestBoot_ReapsItsOwnStateVolumes(t *testing.T) {
	rt := &volumeRuntime{listed: []string{"ork-state-1", "ork-state-2", "ork-state-3"}, failOn: "ork-state-2"}
	a := NewActivitiesWithOptions(nil, Options{Runtime: rt, WorkRoot: t.TempDir(), OrkerID: "orker-7"})
	a.reapStateVolumes(context.Background())
	if rt.label != "ork.orker=orker-7" || strings.Join(rt.removed, ",") != "ork-state-1,ork-state-3" {
		t.Fatalf("listed by %q, removed %q", rt.label, rt.removed)
	}
}

// TestDockerRuntime_StateVolumeRefusalsAreTheDaemons: a volume create or
// removal the daemon refuses is a failure that quotes the daemon's words,
// never a success and never a later step's error in its place; a removal of
// a volume already gone is done.
func TestDockerRuntime_StateVolumeRefusalsAreTheDaemons(t *testing.T) {
	spec := StateVolumeSpec{Bytes: 1 << 20, Inodes: 64, UID: 1000, GID: 1000}
	fake := newCountingDocker(t)
	fake.set("volcreaterefused", "")
	err := (&DockerRuntime{Bin: fake.bin}).CreateStateVolume(context.Background(), "ork-state-0123456789abcdef", spec, map[string]string{"ork.orker": "o-1"})
	if err == nil || !strings.Contains(err.Error(), "the driver refused") {
		t.Fatalf("a refused create = %v; want the daemon's refusal", err)
	}
	if n := countPrefix(fake.calls(), "volume inspect"); n != 0 {
		t.Fatalf("a refused create went on to inspect (%d)", n)
	}
	// A refusal made nothing: a volume of that name is not this create's.
	if n := countPrefix(fake.calls(), "volume rm"); n != 0 {
		t.Fatalf("a refused create removed a volume (%d)", n)
	}

	fake = newCountingDocker(t)
	fake.set("vollsrefused", "")
	if _, err := (&DockerRuntime{Bin: fake.bin}).ListStateVolumes(context.Background(), "ork.orker=o-1"); err == nil || !strings.Contains(err.Error(), "listing volumes is forbidden here") {
		t.Fatalf("a refused list = %v; want the daemon's refusal", err)
	}

	for flag, ok := range map[string]bool{"volrmrefused": false, "volrmgone": true, "": true} {
		fake := newCountingDocker(t)
		if flag != "" {
			fake.set(flag, "")
		}
		err := (&DockerRuntime{Bin: fake.bin}).RemoveStateVolume(context.Background(), "ork-state-0123456789abcdef")
		if (err == nil) != ok {
			t.Errorf("remove with %q = %v; want ok %t", flag, err, ok)
			continue
		}
		if !ok && !strings.Contains(err.Error(), "volume is in use") {
			t.Errorf("remove with %q = %v; want the daemon's refusal", flag, err)
		}
	}
}

// TestDockerRuntime_ServiceNetworkRefusalsAreTheDaemons: every call of the
// service network's path that the daemon refuses is a failure quoting the
// daemon's words, never a success and never a later step's error in its
// place; a removal of a network already gone is done.
func TestDockerRuntime_ServiceNetworkRefusalsAreTheDaemons(t *testing.T) {
	ctx := context.Background()
	const id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	refused := func(t *testing.T, what string, err error, words string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), words) {
			t.Errorf("%s = %v; want the daemon's refusal %q", what, err, words)
		}
	}
	fake := newCountingDocker(t)
	fake.set("netcreaterefused", "")
	_, err := (&DockerRuntime{Bin: fake.bin}).CreateServiceNetwork(ctx, "orksvc-a", map[string]string{"ork.orker": "o-1"})
	refused(t, "a refused create", err, "the network plugin refused")

	fake = newCountingDocker(t)
	fake.set("netinspectrefused", "")
	_, err = (&DockerRuntime{Bin: fake.bin}).CreateServiceNetwork(ctx, "orksvc-a", map[string]string{"ork.orker": "o-1"})
	refused(t, "a refused read-back", err, "inspect is forbidden here")
	if n := countPrefix(fake.calls(), "network rm "+id); n != 1 {
		t.Errorf("a network whose read-back was refused was removed %d times; want 1", n)
	}

	fake = newCountingDocker(t)
	fake.set("addrrefused", "")
	_, err = (&DockerRuntime{Bin: fake.bin}).ContainerAddress(ctx, "c1", "")
	refused(t, "a refused address", err, "inspect is forbidden here")

	fake = newCountingDocker(t)
	fake.set("netinspectrefused", "")
	_, err = (&DockerRuntime{Bin: fake.bin}).NetworkGateway(ctx, "bridge")
	refused(t, "a refused gateway", err, "inspect is forbidden here")

	fake = newCountingDocker(t)
	fake.set("netlsrefused", "")
	_, err = (&DockerRuntime{Bin: fake.bin}).ListServiceNetworks(ctx, "ork.orker=o-1")
	refused(t, "a refused list", err, "listing is forbidden here")

	for flag, ok := range map[string]bool{"netrmrefused": false, "netrmplugin": false, "netrmgone": true, "netrmgonepodman": true, "": true} {
		fake := newCountingDocker(t)
		if flag != "" {
			fake.set(flag, "")
		}
		err := (&DockerRuntime{Bin: fake.bin}).RemoveServiceNetwork(ctx, id)
		if ok && err != nil {
			t.Errorf("remove with %q = %v", flag, err)
		}
		if !ok {
			refused(t, "a refused remove", err, map[string]string{"netrmrefused": "network has active endpoints", "netrmplugin": "endpoint sandbox not found"}[flag])
		}
	}
}
