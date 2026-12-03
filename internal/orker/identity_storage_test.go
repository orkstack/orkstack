//go:build unix

package orker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// storageProbe is an identityStorageProbe over real directories, where
// memory says which paths a statfs reports as memory-backed and unreadable
// which ones a container cannot read.
func storageProbe(t *testing.T, runtimeDir, shmDir string, memory, unreadable map[string]bool) identityStorageProbe {
	t.Helper()
	return identityStorageProbe{
		uid:        os.Getuid(),
		runtimeDir: runtimeDir,
		shmDir:     shmDir,
		memoryBacked: func(path string) (bool, error) {
			for p := range memory {
				if path == p || strings.HasPrefix(path, p+"/") {
					return true, nil
				}
			}
			return false, nil
		},
		readable: func(_ context.Context, dir string) error {
			if unreadable[dir] {
				return errors.New("the probe container could not read the file")
			}
			return nil
		},
	}
}

// TestChooseIdentityStorage_Auto: auto takes the first candidate that is
// memory-backed, the Orker's own and readable from a container, creating it
// 0700 when absent; with none it falls back to the work root and says why.
func TestChooseIdentityStorage_Auto(t *testing.T) {
	run, shm := t.TempDir(), t.TempDir()
	runCand := filepath.Join(run, "orkstack")
	shmCand := filepath.Join(shm, "orkstack-"+strconv.Itoa(os.Getuid()))

	got, err := chooseIdentityStorage(context.Background(), "auto", storageProbe(t, run, shm, map[string]bool{run: true, shm: true}, nil))
	if err != nil || got.Dir != runCand || got.Kind != identityStorageMemory || got.Warning != "" {
		t.Fatalf("both memory-backed: %+v, %v", got, err)
	}
	assertMode(t, runCand, 0o700)

	got, err = chooseIdentityStorage(context.Background(), "auto", storageProbe(t, run, shm, map[string]bool{shm: true}, nil))
	if err != nil || got.Dir != shmCand || got.Kind != identityStorageMemory {
		t.Fatalf("only /dev/shm memory-backed: %+v, %v", got, err)
	}

	got, err = chooseIdentityStorage(context.Background(), "auto", storageProbe(t, run, shm, map[string]bool{run: true, shm: true}, map[string]bool{runCand: true, shmCand: true}))
	if err != nil || got.Dir != "" || got.Kind != identityStorageDisk || !strings.Contains(got.Warning, "could not read") {
		t.Fatalf("no candidate a container can read: %+v, %v", got, err)
	}

	got, err = chooseIdentityStorage(context.Background(), "auto", storageProbe(t, "", shm, nil, nil))
	if err != nil || got.Dir != "" || got.Kind != identityStorageDisk || !strings.Contains(got.Warning, "memory-backed") {
		t.Fatalf("nothing memory-backed, no XDG_RUNTIME_DIR: %+v, %v", got, err)
	}
}

// TestChooseIdentityStorage_CandidateRefusals: a candidate that is a link,
// not a directory, or open to anyone else is passed over, never used.
func TestChooseIdentityStorage_CandidateRefusals(t *testing.T) {
	for name, setup := range map[string]func(t *testing.T, cand string){
		"a link": func(t *testing.T, cand string) {
			if err := os.Symlink(t.TempDir(), cand); err != nil {
				t.Fatal(err)
			}
		},
		"a file": func(t *testing.T, cand string) {
			if err := os.WriteFile(cand, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"mode 0755": func(t *testing.T, cand string) {
			if err := os.Mkdir(cand, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(cand, 0o755); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			run := t.TempDir()
			cand := filepath.Join(run, "orkstack")
			setup(t, cand)
			got, err := chooseIdentityStorage(context.Background(), "auto", storageProbe(t, run, "", map[string]bool{run: true}, nil))
			if err != nil || got.Kind != identityStorageDisk || got.Dir != "" || got.Warning == "" {
				t.Fatalf("%+v, %v", got, err)
			}
		})
	}
}

// TestChooseIdentityStorage_Explicit: workroot is always the work root; an
// absolute path must exist and pass the ownership checks, and one that is
// not memory-backed is used and warned of; anything else is refused.
func TestChooseIdentityStorage_Explicit(t *testing.T) {
	got, err := chooseIdentityStorage(context.Background(), "workroot", storageProbe(t, t.TempDir(), "", nil, nil))
	if err != nil || got.Dir != "" || got.Kind != identityStorageDisk || got.Warning != "" {
		t.Fatalf("workroot: %+v, %v", got, err)
	}

	mem := filepath.Join(t.TempDir(), "ids")
	if err := os.Mkdir(mem, 0o700); err != nil {
		t.Fatal(err)
	}
	got, err = chooseIdentityStorage(context.Background(), mem, storageProbe(t, "", "", map[string]bool{mem: true}, nil))
	if err != nil || got.Dir != mem || got.Kind != identityStorageMemory || got.Warning != "" {
		t.Fatalf("a memory-backed path: %+v, %v", got, err)
	}
	got, err = chooseIdentityStorage(context.Background(), mem, storageProbe(t, "", "", nil, nil))
	if err != nil || got.Dir != mem || got.Kind != identityStorageDisk || !strings.Contains(got.Warning, "not memory-backed") {
		t.Fatalf("a disk path: %+v, %v", got, err)
	}

	open := filepath.Join(t.TempDir(), "open")
	if err := os.Mkdir(open, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o750); err != nil {
		t.Fatal(err)
	}
	for setting, want := range map[string]string{
		"relative/dir":                       "absolute",
		"":                                   "absolute",
		filepath.Join(t.TempDir(), "absent"): "must exist",
		open:                                 "0700",
	} {
		if _, err := chooseIdentityStorage(context.Background(), setting, storageProbe(t, "", "", nil, nil)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", setting, err, want)
		}
	}
	if _, err := chooseIdentityStorage(context.Background(), mem, storageProbe(t, "", "", map[string]bool{mem: true}, map[string]bool{mem: true})); err == nil {
		t.Error("an explicit path no container can read was accepted")
	}
}

// TestExplicitIdentityDirSafe: an explicit directory under a parent other
// users may write, without the sticky bit, is refused; under a sticky one it
// is not.
func TestExplicitIdentityDirSafe(t *testing.T) {
	open := filepath.Join(t.TempDir(), "open")
	if err := os.Mkdir(open, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o777); err != nil {
		t.Fatal(err)
	}
	if err := explicitIdentityDirSafe(filepath.Join(open, "ids"), os.Getuid()); err == nil || !strings.Contains(err.Error(), "writable by other users") {
		t.Fatalf("a world-writable parent: %v", err)
	}
	if err := os.Chmod(open, 0o777|os.ModeSticky); err != nil {
		t.Fatal(err)
	}
	if err := explicitIdentityDirSafe(filepath.Join(open, "ids"), os.Getuid()); err != nil {
		t.Fatalf("a sticky parent: %v", err)
	}
}

// TestRemakeStorage: a directory auto chose that the host cleared is made
// again, under the boot's checks bar the container probe; one there is left
// as it is; one whose parent is no longer memory-backed is not made, so
// nothing reaches a disk; an explicit path is never made.
func TestRemakeStorage(t *testing.T) {
	run := t.TempDir()
	cand := filepath.Join(run, "orkstack")
	probe := storageProbe(t, run, "", map[string]bool{run: true}, nil)
	choice, err := chooseIdentityStorage(context.Background(), "auto", probe)
	if err != nil || choice.Dir != cand || !choice.Auto {
		t.Fatalf("chosen %+v, %v", choice, err)
	}
	if made, err := remakeStorage(&choice, probe); made || err != nil {
		t.Fatalf("a directory that is there: made %t, %v", made, err)
	}
	if err := os.RemoveAll(cand); err != nil {
		t.Fatal(err)
	}
	if made, err := remakeStorage(&choice, probe); !made || err != nil {
		t.Fatalf("a cleared directory: made %t, %v", made, err)
	}
	assertMode(t, cand, 0o700)

	if err := os.RemoveAll(cand); err != nil {
		t.Fatal(err)
	}
	onDisk := storageProbe(t, run, "", nil, nil)
	if made, err := remakeStorage(&choice, onDisk); made || err == nil || !strings.Contains(err.Error(), "memory-backed") {
		t.Fatalf("a parent no longer memory-backed: made %t, %v", made, err)
	}
	if _, err := os.Lstat(cand); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("something was made on a disk: %v", err)
	}

	explicit := t.TempDir()
	if err := os.Chmod(explicit, 0o700); err != nil {
		t.Fatal(err)
	}
	set, err := chooseIdentityStorage(context.Background(), explicit, storageProbe(t, "", "", map[string]bool{explicit: true}, nil))
	if err != nil || set.Auto {
		t.Fatalf("explicit %+v, %v", set, err)
	}
	if err := os.Remove(explicit); err != nil {
		t.Fatal(err)
	}
	if made, err := remakeStorage(&set, probe); made || err == nil || !strings.Contains(err.Error(), "orker.identity.dir") {
		t.Fatalf("an explicit path gone: made %t, %v", made, err)
	}
	if _, err := os.Lstat(explicit); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an explicit path was made: %v", err)
	}
}

// TestAttemptIdentityBase_StorageTheHostCleared: an attempt whose storage
// auto chose was cleared by the host makes it again and writes there; one
// whose storage cannot be made again on memory fails WORKDIR_FAILED and
// writes nothing.
func TestAttemptIdentityBase_StorageTheHostCleared(t *testing.T) {
	run := t.TempDir()
	memory := map[string]bool{run: true}
	d := &OCIDispatcher{OrkerID: "orker-a", Policy: DefaultSecurityPolicy()}
	d.storageProbe = func() identityStorageProbe { return storageProbe(t, run, "", memory, nil) }
	choice, err := chooseIdentityStorage(context.Background(), "auto", d.storageProbe())
	if err != nil {
		t.Fatal(err)
	}
	d.identityStorage.Store(&choice)
	if err := os.RemoveAll(choice.Dir); err != nil {
		t.Fatal(err)
	}
	in := &orkstackv1.ExecuteTaskInput{RunId: "ork-1", TaskId: "build"}
	base, own, f := d.attemptIdentityBase(in, filepath.Join(t.TempDir(), "attempt-1"))
	if f != nil || !own || !strings.HasPrefix(base, filepath.Join(choice.Dir, "orker-a")+"/") {
		t.Fatalf("base %q, own %t, %v", base, own, f)
	}
	assertMode(t, choice.Dir, 0o700)

	if err := os.RemoveAll(choice.Dir); err != nil {
		t.Fatal(err)
	}
	delete(memory, run)
	if _, _, f := d.attemptIdentityBase(in, filepath.Join(t.TempDir(), "attempt-2")); f == nil || f.Reason != ReasonWorkdirFailed {
		t.Fatalf("storage that cannot be made on memory: %v", f)
	}
	if _, err := os.Lstat(choice.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("something was made on a disk: %v", err)
	}
}

// TestRemakeStorage_WhatIsThereIsChecked: a directory found where the
// chosen one was is used only if it passes the boot's checks: a link,
// another mode or a filesystem no longer memory-backed is refused, so no
// token is written to what someone else put there.
func TestRemakeStorage_WhatIsThereIsChecked(t *testing.T) {
	run := t.TempDir()
	probe := storageProbe(t, run, "", map[string]bool{run: true}, nil)
	choice, err := chooseIdentityStorage(context.Background(), "auto", probe)
	if err != nil {
		t.Fatal(err)
	}
	for name, plant := range map[string]func() error{
		"a link to another directory": func() error {
			other := t.TempDir()
			return os.Symlink(other, choice.Dir)
		},
		"a directory of another mode": func() error { return os.Mkdir(choice.Dir, 0o755) },
	} {
		if err := os.RemoveAll(choice.Dir); err != nil {
			t.Fatal(err)
		}
		if err := plant(); err != nil {
			t.Fatal(err)
		}
		if made, err := remakeStorage(&choice, probe); made || err == nil {
			t.Errorf("%s: made %t, %v; want it refused", name, made, err)
		}
	}
	if err := os.RemoveAll(choice.Dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(choice.Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := remakeStorage(&choice, storageProbe(t, run, "", nil, nil)); err == nil || !strings.Contains(err.Error(), "memory-backed") {
		t.Fatalf("a directory there that is no longer on memory: %v", err)
	}
	// An explicit path there is held to its own checks too, but not to memory.
	explicit := &identityStorageChoice{Dir: t.TempDir(), Kind: identityStorageDisk}
	if _, err := remakeStorage(explicit, probe); err == nil || !strings.Contains(err.Error(), "0700") {
		t.Fatalf("an explicit path of mode 0755: %v", err)
	}
}

// TestServiceWorkspace_AStorageSetByHandIsNeverMade: storage set without a
// boot's choice is never made again when it is gone.
func TestServiceStorage_SetByHandIsNeverMade(t *testing.T) {
	var s serviceHostState
	dir := filepath.Join(t.TempDir(), "gone")
	s.setStorage(dir)
	if made, err := remakeStorage(s.storageChoice(), storageProbe(t, "", "", nil, nil)); made || err == nil {
		t.Fatalf("made %t, %v", made, err)
	}
	if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("it was made: %v", err)
	}
}

// TestChooseIdentityStorage_MemoryOnly: memory takes auto's candidates and
// never the work root: with none that passes, the boot goes on with no
// storage, and the reason says so.
func TestChooseIdentityStorage_MemoryOnly(t *testing.T) {
	run := t.TempDir()
	got, err := chooseIdentityStorage(context.Background(), "memory", storageProbe(t, run, "", map[string]bool{run: true}, nil))
	if err != nil || got.Kind != identityStorageMemory || !got.Auto || got.Dir != filepath.Join(run, "orkstack") {
		t.Fatalf("a memory candidate: %+v, %v", got, err)
	}
	got, err = chooseIdentityStorage(context.Background(), "memory", storageProbe(t, t.TempDir(), "", nil, nil))
	if err != nil || got.Kind != identityStorageNone || got.Dir != "" || !strings.Contains(got.Warning, "no memory-backed identity storage") {
		t.Fatalf("no memory candidate: %+v, %v", got, err)
	}
}

// TestIdentityStorage_NoneServesNoIdentity: an Orker whose memory-only
// storage found nothing serves no task identity, saying why, and an
// attempt that reaches it all the same writes nothing to its work root.
func TestIdentityStorage_NoneServesNoIdentity(t *testing.T) {
	ok := &orkstackv1.GetSigninResponse{OrkerId: "o1", Permissions: []*orkstackv1.ScopedPermissions{{Scope: "pool:main", Permissions: identityPermissions}}}
	a := &Activities{dispatcher: &OCIDispatcher{OrkerID: "o1", Policy: DefaultSecurityPolicy()}}
	a.dispatcher.identityStorage.Store(&identityStorageChoice{Kind: identityStorageNone})
	s := a.WatchIdentitySupport(NewIdentitySupport(&answers{who: ok}, "o1", "main",
		func() orkstackv1.StoreScope { return orkstackv1.StoreScope_STORE_SCOPE_SCOPED }, nil, nil))
	s.Step(context.Background())
	if supported, reason := s.Report(); supported || reason != "no memory-backed identity storage" {
		t.Fatalf("support = %t %q", supported, reason)
	}
	ws := t.TempDir()
	in := &orkstackv1.ExecuteTaskInput{RunId: "ork-1", TaskId: "build"}
	if _, _, f := a.dispatcher.attemptIdentityBase(in, ws); f == nil {
		t.Fatal("an attempt was given storage on an Orker with none")
	}
	if entries, _ := os.ReadDir(ws); len(entries) != 0 {
		t.Fatalf("the work root holds %v", entries)
	}
	if got := identityStorageReport(a.dispatcher.identityStorage.Load()); got != orkstackv1.IdentityStorage_IDENTITY_STORAGE_UNSPECIFIED {
		t.Fatalf("reported %v", got)
	}
}

// TestMemoryOnly_StorageThatStopsBeingMemory: a directory memory-only chose
// that is later not memory-backed fails the attempt, and nothing of it is
// written anywhere: never the work root.
func TestMemoryOnly_StorageThatStopsBeingMemory(t *testing.T) {
	run := t.TempDir()
	memory := map[string]bool{run: true}
	d := &OCIDispatcher{OrkerID: "orker-a", Policy: DefaultSecurityPolicy()}
	d.storageProbe = func() identityStorageProbe { return storageProbe(t, run, "", memory, nil) }
	choice, err := chooseIdentityStorage(context.Background(), "memory", d.storageProbe())
	if err != nil || choice.Kind != identityStorageMemory {
		t.Fatalf("%+v, %v", choice, err)
	}
	d.identityStorage.Store(&choice)
	delete(memory, run)
	ws := t.TempDir()
	if _, _, f := d.attemptIdentityBase(&orkstackv1.ExecuteTaskInput{RunId: "ork-1", TaskId: "build"}, ws); f == nil || f.Reason != ReasonWorkdirFailed {
		t.Fatalf("storage no longer on memory: %v", f)
	}
	if entries, _ := os.ReadDir(ws); len(entries) != 0 {
		t.Fatalf("the work root holds %v", entries)
	}
	if entries, _ := os.ReadDir(choice.Dir); len(entries) != 0 {
		t.Fatalf("the storage holds %v", entries)
	}
}

// TestBootServiceStorage_NoneHostsNoService: an Orker whose memory-only
// storage found nothing hosts no service either.
func TestBootServiceStorage_NoneHostsNoService(t *testing.T) {
	a := &Activities{dispatcher: &OCIDispatcher{OrkerID: "o1", Policy: DefaultSecurityPolicy()}, sourceHost: SourceHostSettings{MaxInstances: 1}}
	a.dispatcher.identityStorage.Store(&identityStorageChoice{Kind: identityStorageNone})
	a.bootServiceStorage(context.Background(), t.TempDir())
	if dir := a.services.storageDir(); dir != "" {
		t.Fatalf("services keep their files in %q", dir)
	}
}
