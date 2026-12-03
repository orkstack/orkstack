//go:build unix

package orker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// secretsRig is an Orker whose orker.secrets.dir chose under a directory a
// statfs reports memory-backed or not, and an attempt's workspace.
func secretsRig(t *testing.T, setting string, memory bool) (*OCIDispatcher, *Workspace, *identityStorageChoice) {
	t.Helper()
	run := t.TempDir()
	mem := map[string]bool{}
	if memory {
		mem[run] = true
	}
	d := &OCIDispatcher{OrkerID: "orker-a", Policy: DefaultSecurityPolicy()}
	d.storageProbe = func() identityStorageProbe { return storageProbe(t, run, "", mem, nil) }
	choice, err := chooseSecretsStorage(context.Background(), setting, d.storageProbe())
	if err != nil {
		t.Fatal(err)
	}
	d.secretsStorage.Store(&choice)
	ws, err := NewWorkspace(filepath.Join(t.TempDir(), "ork-run-task-1-x"))
	if err != nil {
		t.Fatal(err)
	}
	return d, ws, &choice
}

func withSecret() *orkstackv1.ExecuteTaskInput {
	return &orkstackv1.ExecuteTaskInput{RunId: "ork-1", TaskId: "build", Secrets: []*orkstackv1.SecretRef{{Name: "token", Source: "env:TOKEN"}}}
}

// assertPlacedInMemory checks an attempt's secrets lie under root, in a
// 0700 directory of the attempt's own, out of its work root, and that
// removing them leaves nothing.
func assertPlacedInMemory(t *testing.T, ws *Workspace, root string) {
	t.Helper()
	if !strings.HasPrefix(ws.Secrets, filepath.Join(root, "orker-a")+"/") {
		t.Fatalf("secrets at %s, not under %s", ws.Secrets, root)
	}
	assertMode(t, filepath.Dir(ws.Secrets), 0o700)
	if _, err := os.Lstat(filepath.Join(ws.Root, attemptSecretsDirName)); !os.IsNotExist(err) {
		t.Fatalf("the work root still holds a secrets directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws.Secrets, "token"), []byte("s3cret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ws.RemoveSecrets(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Dir(ws.Secrets)); !os.IsNotExist(err) {
		t.Fatalf("the attempt's secrets directory outlived its removal: %v", err)
	}
}

// TestPlaceAttemptSecrets_Memory: under memory an attempt's secrets lie in
// the memory root of their own, apart from identity storage's.
func TestPlaceAttemptSecrets_Memory(t *testing.T) {
	d, ws, choice := secretsRig(t, "memory", true)
	if filepath.Base(choice.Dir) != secretsStorageStem || !choice.MemoryOnly {
		t.Fatalf("choice %+v", choice)
	}
	if f := d.placeAttemptSecrets(withSecret(), ws); f != nil {
		t.Fatal(f)
	}
	assertPlacedInMemory(t, ws, choice.Dir)
}

// TestPlaceAttemptSecrets_Path: an absolute path on tmpfs or ramfs holds
// them in a directory of this Orker's own under it.
func TestPlaceAttemptSecrets_Path(t *testing.T) {
	root := t.TempDir()
	assertNoErr(t, os.Chmod(root, 0o700))
	d := &OCIDispatcher{OrkerID: "orker-a", Policy: DefaultSecurityPolicy()}
	d.storageProbe = func() identityStorageProbe { return storageProbe(t, "", "", map[string]bool{root: true}, nil) }
	choice, err := chooseSecretsStorage(context.Background(), root, d.storageProbe())
	if err != nil || choice.Dir != root || choice.Kind != identityStorageMemory || !choice.MemoryOnly {
		t.Fatalf("%+v, %v", choice, err)
	}
	if _, _, err := ensureOwnIdentityDir(root, d.OrkerID, true); err != nil {
		t.Fatal(err)
	}
	d.secretsStorage.Store(&choice)
	ws, err := NewWorkspace(filepath.Join(t.TempDir(), "ork-run-task-1-x"))
	if err != nil {
		t.Fatal(err)
	}
	if f := d.placeAttemptSecrets(withSecret(), ws); f != nil {
		t.Fatal(f)
	}
	assertPlacedInMemory(t, ws, root)
}

// TestSecretsStorage_MemoryWithNone: under memory with no memory-backed
// storage the boot's choice is none, a task that names a secret is refused
// SECRETS_STORAGE_UNAVAILABLE (not retried) and nothing is written
// anywhere, and a task with none goes on.
func TestSecretsStorage_MemoryWithNone(t *testing.T) {
	d, ws, choice := secretsRig(t, "memory", false)
	if choice.Kind != identityStorageNone || !strings.Contains(choice.Warning, noSecretsStorage) {
		t.Fatalf("choice %+v", choice)
	}
	if got := d.secretsStorageUnavailable(); got != noSecretsStorage {
		t.Fatalf("reported %q", got)
	}
	for name, f := range map[string]*Failure{
		"policy":    d.secretsStorageFailure(withSecret()),
		"placement": d.placeAttemptSecrets(withSecret(), ws),
	} {
		if f == nil || f.Reason != ReasonSecretsStorageUnavailable || RetryableReason(f.Reason) {
			t.Fatalf("%s: a secret with no memory storage: %+v", name, f)
		}
	}
	if entries, _ := os.ReadDir(ws.Secrets); len(entries) != 0 || ws.secretsHome != "" {
		t.Fatalf("the secrets directory holds %v (home %q)", entries, ws.secretsHome)
	}
	none := &orkstackv1.ExecuteTaskInput{RunId: "ork-1", TaskId: "build"}
	if f := d.secretsStorageFailure(none); f != nil {
		t.Fatalf("no secret, no storage: %v", f)
	}
	if f := d.placeAttemptSecrets(none, ws); f != nil {
		t.Fatalf("no secret, no storage: %v", f)
	}
}

// TestChooseSecretsStorage: memory never falls back to disk, and a probe
// that cannot run refuses the boot rather than reading as none; a path must be memory-backed, the Orker's
// own at 0700 and readable, or the boot is refused; anything else is
// refused by name.
func TestChooseSecretsStorage(t *testing.T) {
	ctx := context.Background()
	run := t.TempDir()
	probe := storageProbe(t, run, "", map[string]bool{run: true}, nil)
	ids, err := chooseIdentityStorage(ctx, "auto", probe)
	if err != nil {
		t.Fatal(err)
	}
	got, err := chooseSecretsStorage(ctx, "memory", probe)
	if err != nil || got.Kind != identityStorageMemory || got.Dir == ids.Dir || got.Dir != filepath.Join(run, secretsStorageStem) {
		t.Fatalf("memory: %+v, %v (identity at %s)", got, err, ids.Dir)
	}
	notRun := probe
	notRun.readable = func(context.Context, string) error { return errIdentityProbeNotRun }
	if _, err := chooseSecretsStorage(ctx, "memory", notRun); !errors.Is(err, errIdentityProbeNotRun) || !strings.Contains(err.Error(), "orker.secrets.dir") {
		t.Fatalf("memory, a probe that could not run: the boot went on (%v)", err)
	}

	own := func(t *testing.T) string {
		dir := t.TempDir()
		assertNoErr(t, os.Chmod(dir, 0o700))
		return dir
	}
	disk := own(t)
	loose := t.TempDir()
	assertNoErr(t, os.Chmod(loose, 0o755))
	unreadable := own(t)
	for name, c := range map[string]struct {
		setting string
		probe   identityStorageProbe
		want    string
	}{
		"not memory-backed": {disk, storageProbe(t, "", "", nil, nil), "not tmpfs or ramfs"},
		"absent":            {filepath.Join(disk, "nope"), storageProbe(t, "", "", map[string]bool{disk: true}, nil), "must exist"},
		"not 0700":          {loose, storageProbe(t, "", "", map[string]bool{loose: true}, nil), "0700"},
		"unreadable":        {unreadable, storageProbe(t, "", "", map[string]bool{unreadable: true}, map[string]bool{unreadable: true}), "could not read"},
		"auto":              {"auto", probe, "want memory or an absolute path"},
		"workroot":          {"workroot", probe, "want memory or an absolute path"},
		"relative":          {"secrets", probe, "want memory or an absolute path"},
	} {
		if got, err := chooseSecretsStorage(ctx, c.setting, c.probe); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %+v, %v; want an error with %q", name, got, err, c.want)
		}
	}
}

// TestSecretsDirFromEnv: unset is memory; anything but memory or an
// absolute path is refused, naming the variable.
func TestSecretsDirFromEnv(t *testing.T) {
	for v, want := range map[string]string{"": "memory", "memory": "memory", "/run/secrets": "/run/secrets"} {
		got, err := SecretsDirFromEnv(func(string) string { return v })
		if err != nil || got != want {
			t.Errorf("%q: %q, %v", v, got, err)
		}
	}
	for _, v := range []string{"auto", "workroot", "disk", "relative/path"} {
		if _, err := SecretsDirFromEnv(func(string) string { return v }); err == nil || !strings.Contains(err.Error(), SecretsDirVar) {
			t.Errorf("%q: %v", v, err)
		}
	}
}

// TestRemakeStorage_NamesItsSetting: a secrets root that is no longer the
// Orker's own, or no longer memory-backed, fails naming orker.secrets.dir,
// never orker.identity.dir.
func TestRemakeStorage_NamesItsSetting(t *testing.T) {
	root := t.TempDir()
	assertNoErr(t, os.Chmod(root, 0o755))
	choice := identityStorageChoice{Dir: root, Kind: identityStorageMemory, Setting: secretsDirSetting, MemoryOnly: true}
	_, err := remakeStorage(&choice, storageProbe(t, "", "", map[string]bool{root: true}, nil))
	if err == nil || !strings.Contains(err.Error(), "orker.secrets.dir") || strings.Contains(err.Error(), "orker.identity.dir") {
		t.Fatalf("not own: %v", err)
	}
	assertNoErr(t, os.Chmod(root, 0o700))
	if _, err := remakeStorage(&choice, storageProbe(t, "", "", nil, nil)); err == nil || !strings.Contains(err.Error(), "orker.secrets.dir") || !strings.Contains(err.Error(), "memory-backed") {
		t.Fatalf("on disk now: %v", err)
	}
}

// TestBootSecretsStorage_WithoutASetting: an Orker given none chooses
// nothing and touches no host directory.
func TestBootSecretsStorage_WithoutASetting(t *testing.T) {
	a := &Activities{dispatcher: &OCIDispatcher{}}
	if err := a.bootSecretsStorage(context.Background(), t.TempDir()); err != nil || a.dispatcher.secretsStorage.Load() != nil {
		t.Fatalf("%v, %+v", err, a.dispatcher.secretsStorage.Load())
	}
}

// TestSameDir: one directory reached through a link is the same one.
func TestSameDir(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "alias")
	assertNoErr(t, os.Symlink(dir, link))
	if !sameDir(dir, link) || !sameDir(dir, dir+"/") || sameDir(dir, t.TempDir()) {
		t.Fatal("sameDir")
	}
}

// TestStorageOwnPaths: the floor holds the memory roots as the Orker's own,
// and explicit identity and secrets paths, so no task names another's
// secret.
func TestStorageOwnPaths(t *testing.T) {
	got := StorageOwnPaths("/run/user/1000", "/srv/ids", "/srv/secrets")
	want := map[string]bool{"/run/user/1000/orkstack": true, "/run/user/1000/orkstack-secrets": true, "/srv/ids": true, "/srv/secrets": true}
	for _, p := range got {
		delete(want, p.Path)
	}
	if len(want) != 0 {
		t.Fatalf("missing %v in %+v", want, got)
	}
	if got := StorageOwnPaths("", "auto", "memory"); len(got) != 0 {
		t.Fatalf("no runtime dir, auto, memory: %+v", got)
	}
	pol := DefaultSecurityPolicy().WithOwnPaths(StorageOwnPaths("/run/user/1000", "auto", "memory")...)
	if f := (&OCIDispatcher{Policy: pol}).secretFloorFailure(&orkstackv1.SecretRef{Name: "x", Source: "file:/run/user/1000/orkstack-secrets/o/a/secrets/token"}); f == nil {
		t.Fatal("a task named another attempt's secret as its source")
	}
}

func assertNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// TestDescribeOrker_ReportsNoSecretsStorage: an Orker of memory with none
// says why in its description; one that has storage, or chose nothing,
// says nothing.
func TestDescribeOrker_ReportsNoSecretsStorage(t *testing.T) {
	policy := DefaultSecurityPolicy()
	activities := NewActivitiesWithOptions(nil, Options{Policy: &policy, Runtime: &layoutProbeRuntime{}, OrkerID: "o1", TaskQueue: "q"})
	for _, c := range []struct {
		choice *identityStorageChoice
		want   string
	}{
		{nil, ""},
		{&identityStorageChoice{Dir: "/run/user/1/orkstack-secrets", Kind: identityStorageMemory, MemoryOnly: true}, ""},
		{&identityStorageChoice{Kind: identityStorageNone, Setting: secretsDirSetting}, noSecretsStorage},
	} {
		activities.dispatcher.secretsStorage.Store(c.choice)
		described, err := activities.DescribeOrker(context.Background())
		if err != nil || described.GetSecretsStorageUnavailableReason() != c.want {
			t.Fatalf("%+v: %q, %v; want %q", c.choice, described.GetSecretsStorageUnavailableReason(), err, c.want)
		}
	}
}
