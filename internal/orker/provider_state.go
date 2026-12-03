package orker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"strconv"
	"time"

	"github.com/orkstack/orkstack/internal/provider/image"
)

// holderCommand sleeps for as long as a signal does not end it: busybox's
// sleep takes whole seconds, and this is 68 years.
func holderCommand() []string { return []string{"sleep", strconv.Itoa(1<<31 - 1)} }

// holderMount is where a holder binds the volume it holds.
const holderMount = "/held"

// holderSpec is the container that keeps a provider session's state volume
// mounted between the session's operations (provider-contract.md D1).
//
// Why it exists: Docker's local driver mounts a tmpfs volume when the first
// container using it starts and unmounts it, contents and all, when the last
// one stops (S4's spike, 2026-12-01). A per-operation provider container
// stops after every operation, so without a holder its session's state
// would be gone before the next. The holder runs the probe image every Orker
// already pulls, does nothing, reaches nothing and is given nothing: no
// network, no token, no file of the attempt. It carries ork.orker, so the
// boot reap removes it and the container count finds it, as an attempt's
// container is.
func holderSpec(volume string, labels map[string]string) ContainerSpec {
	l := maps.Clone(labels)
	if l == nil {
		l = map[string]string{}
	}
	l[StateHolderLabel] = volume
	return ContainerSpec{
		Image:               BindProbeImage,
		Command:             holderCommand(),
		WorkDir:             "/",
		Network:             NetworkNone,
		Volumes:             []StateVolumeMount{{Name: volume, Destination: holderMount, ReadOnly: true}},
		CPUs:                "0.05",
		Memory:              "8Mi",
		PidsLimit:           4,
		Labels:              l,
		NoSwap:              true,
		NoCoreDumps:         true,
		RunAsOrker:          true,
		ReadOnlyRootfs:      true,
		DropAllCapabilities: true,
		NoNewPrivileges:     true,
		SeccompProfile:      SeccompBuiltin,
		Init:                true,
		StopTimeoutSeconds:  1,
	}
}

// stateInodes is the state mount's inode bound (provider-contract.md D1).
const stateInodes = 64

// stateRuntime is what a session's state mount asks of the runtime.
type stateRuntime interface {
	CreateStateVolume(ctx context.Context, name string, spec StateVolumeSpec, labels map[string]string) error
	RemoveStateVolume(ctx context.Context, name string) error
	Create(ctx context.Context, spec ContainerSpec) (ContainerID, error)
	Start(ctx context.Context, id ContainerID, stdout, stderr io.Writer) error
	Remove(ctx context.Context, id ContainerID) error
	ContainerPid(ctx context.Context, id ContainerID) (int, error)
}

// stateOpen is what opening a session's state mount, or an operation's
// answer mount (D1a), takes.
type stateOpen struct {
	// Kind names the volume, ork-<kind>-…: "state" (the default) or "answer".
	Kind string
	// Inodes bounds its files; zero is the state mount's 64.
	Inodes int
	// OrkerID labels the volume and its holder, which is how the boot reap
	// and the container count find them.
	OrkerID string
	Bytes   int64
	// Labels are added to the Orker's (the provider, the attempt).
	Labels map[string]string
	// Owe hands a holder that could not be removed, or whose create went
	// unanswered, to the removals the Orker retries (removeFailedCreate's
	// rules). Nil only in a test.
	Owe func(ctx context.Context, id ContainerID, err error)
}

// stateMount is one provider session's state: its volume and the holder
// that keeps it mounted.
type stateMount struct {
	rt     stateRuntime
	owe    func(context.Context, ContainerID, error)
	volume string
	holder ContainerID
	closed bool
	// aliveWait is the pause between Alive's asks (aliveWait; zero in a test).
	aliveWait time.Duration
}

// errStateLost is a session whose holder is gone: Docker unmounted its
// volume with it, so what the session kept is gone too.
var errStateLost = image.ErrStateLost

// aliveAsks is how many times Alive asks the runtime whether the holder runs
// before it gives an unanswered ask up as unconfirmed, aliveWait apart.
const (
	aliveAsks = 3
	aliveWait = time.Second
)

// openStateMount makes a session's state volume, then its holder. What a
// failure made is removed, or owed: a session never has a volume nobody
// keeps mounted, nor a holder of no session.
func openStateMount(ctx context.Context, rt stateRuntime, o stateOpen) (_ *stateMount, err error) {
	if o.OrkerID == "" || o.Bytes <= 0 {
		return nil, errors.New("a state volume is labelled with its Orker and has a size")
	}
	kind, inodes := o.Kind, o.Inodes
	if kind == "" {
		kind = "state"
	}
	if inodes == 0 {
		inodes = stateInodes
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return nil, fmt.Errorf("name a state volume: %w", err)
	}
	labels := maps.Clone(o.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels["ork.orker"] = o.OrkerID
	m := &stateMount{rt: rt, owe: o.Owe, volume: "ork-" + kind + "-" + hex.EncodeToString(suffix[:]), aliveWait: aliveWait}
	spec := StateVolumeSpec{Bytes: o.Bytes, Inodes: inodes, UID: os.Getuid(), GID: os.Getgid()}
	if err := rt.CreateStateVolume(ctx, m.volume, spec, labels); err != nil {
		// One whose create was not answered may yet be made: it carries the
		// Orker's label, so the boot reap removes it.
		return nil, err
	}
	defer func() {
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*controlTimeout)
			err = errors.Join(err, m.Close(cleanup))
			cancel()
		}
	}()
	id, err := rt.Create(ctx, holderSpec(m.volume, labels))
	if errors.Is(err, ErrCreateUnanswered) {
		// The engine may yet make it, after any removal now: it is owed one,
		// and its volume is left to the boot reap rather than removed under a
		// holder that may still appear.
		m.oweHolder(ctx, id, err)
		m.closed = true
		return nil, fmt.Errorf("create the holder of state volume %s: %w", m.volume, err)
	}
	m.holder = id
	if err != nil {
		return nil, fmt.Errorf("create the holder of state volume %s: %w", m.volume, err)
	}
	if err = rt.Start(ctx, m.holder, io.Discard, io.Discard); err != nil {
		return nil, fmt.Errorf("start the holder of state volume %s: %w", m.volume, err)
	}
	return m, nil
}

// Volume is the state volume's name, which each operation's container
// binds.
func (m *stateMount) Volume() string { return m.volume }

// Holder is the container that holds the volume mounted, whose root the
// Orker reads an answer volume through (D1a).
func (m *stateMount) Holder() ContainerID { return m.holder }

// Alive reports, before an operation binds the volume, that its holder
// still runs. One the runtime says is gone or stopped took the state with it
// (errStateLost): the operation must not be handed an empty mount as if it
// were the session's. A runtime that does not answer says nothing of the
// state: Alive asks again, aliveAsks times in all, and then reports the
// state unconfirmed (image.ErrStateUnconfirmed), keeping the mount for the
// session's next operation.
func (m *stateMount) Alive(ctx context.Context) error {
	if m.closed || m.holder == "" {
		return fmt.Errorf("state volume %s: %w", m.volume, errStateLost)
	}
	var last error
	for ask := range aliveAsks {
		if ask > 0 && m.aliveWait > 0 {
			t := time.NewTimer(m.aliveWait)
			select {
			case <-ctx.Done():
				t.Stop()
			case <-t.C:
			}
		}
		if err := ctx.Err(); err != nil {
			// Ended from outside: neither lost nor unconfirmed.
			return fmt.Errorf("state volume %s: %w", m.volume, errors.Join(err, last))
		}
		pid, err := m.rt.ContainerPid(ctx, m.holder)
		switch {
		case err == nil && pid > 0:
			return nil
		case err == nil:
			return fmt.Errorf("state volume %s: %w (its holder has no process)", m.volume, errStateLost)
		case errors.Is(err, errNoRunningProcess):
			return fmt.Errorf("state volume %s: %w: %w", m.volume, errStateLost, err)
		}
		last = err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("state volume %s: %w", m.volume, errors.Join(err, last))
	}
	return fmt.Errorf("state volume %s: %w: %w", m.volume, image.ErrStateUnconfirmed, last)
}

// Close removes the holder and then the volume, and with it everything
// the session kept. A holder that cannot be removed is owed a removal and
// keeps its volume, which the boot reap removes.
func (m *stateMount) Close(ctx context.Context) error {
	if m.closed {
		return nil
	}
	if m.holder != "" {
		if err := m.rt.Remove(ctx, m.holder); err != nil {
			m.oweHolder(ctx, m.holder, err)
			m.closed = true
			return fmt.Errorf("remove the holder of state volume %s (its removal is retried, and the volume is left to the boot reap): %w", m.volume, err)
		}
		m.holder = ""
	}
	if err := m.rt.RemoveStateVolume(ctx, m.volume); err != nil {
		return err
	}
	m.closed = true
	return nil
}

func (m *stateMount) oweHolder(ctx context.Context, id ContainerID, err error) {
	if m.owe != nil && id != "" {
		m.owe(ctx, id, err)
	}
}

// stateVolumeReaper is a runtime that can list and remove the state
// volumes it made.
type stateVolumeReaper interface {
	ListStateVolumes(ctx context.Context, label string) ([]string, error)
	RemoveStateVolume(ctx context.Context, name string) error
}

// reapStateVolumes removes, at boot, every state volume an earlier process
// of this Orker left, after its containers (the holders among them) are
// gone. Each is tried; one that cannot be removed is logged and tried again
// at the next boot.
func (a *Activities) reapStateVolumes(ctx context.Context) {
	rt, ok := a.dispatcher.Runtime.(stateVolumeReaper)
	if !ok || a.dispatcher.OrkerID == "" {
		return
	}
	log := a.dispatcher.logger()
	names, err := rt.ListStateVolumes(ctx, "ork.orker="+a.dispatcher.OrkerID)
	if err != nil {
		log.Warn("state volumes could not be listed; any this Orker left stay", "error", err)
		return
	}
	removed := 0
	for _, name := range names {
		if err := rt.RemoveStateVolume(ctx, name); err != nil {
			log.Warn("a state volume this Orker left could not be removed", "volume", name, "error", err)
			continue
		}
		removed++
	}
	if removed > 0 {
		log.Info("state volumes reaped", "removed", removed)
	}
}
