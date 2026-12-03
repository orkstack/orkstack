package orker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// An attempt's secrets lie on a memory-backed filesystem of their own,
// never on disk and never in the identity storage's directory
// (orker.secrets.dir): memory takes $XDG_RUNTIME_DIR/orkstack-secrets, else
// /dev/shm/orkstack-secrets-<uid>, the Orker's own at 0700 and checked as
// identity storage is; an absolute path must be tmpfs or ramfs, or the
// Orker refuses to start. Under memory with neither, the Orker starts and
// a task that names a secret fails SECRETS_STORAGE_UNAVAILABLE.

const (
	// SecretsDirVar is orker.secrets.dir: memory or an absolute path.
	SecretsDirVar = "ORK_ORKER_SECRETS_DIR"
	// DefaultSecretsDir is orker.secrets.dir's default.
	DefaultSecretsDir = "memory"
	// secretsDirSetting names the setting in what the Orker says.
	secretsDirSetting = "orker.secrets.dir"
	// noSecretsStorage is why an Orker of orker.secrets.dir memory with none
	// runs no task that names a secret.
	noSecretsStorage = "no memory-backed secrets storage"
)

// ValidateSecretsDir refuses an orker.secrets.dir that is neither memory
// nor an absolute path, naming it.
func ValidateSecretsDir(v string) error {
	if v != DefaultSecretsDir && !filepath.IsAbs(v) {
		return fmt.Errorf("%s=%q: want memory or an absolute path", SecretsDirVar, v)
	}
	return nil
}

// SecretsDirFromEnv reads orker.secrets.dir from getenv: unset is memory.
func SecretsDirFromEnv(getenv func(string) string) (string, error) {
	v := getenv(SecretsDirVar)
	if v == "" {
		return DefaultSecretsDir, nil
	}
	return v, ValidateSecretsDir(v)
}

// chooseSecretsStorage decides orker.secrets.dir at boot. memory takes the
// first memory candidate that passes the checks, or none, logged and
// reported, which the boot survives: only a task that names a secret
// fails; a probe that could not run refuses the boot, since it says
// nothing of the host. An absolute path must exist, be the Orker's own at 0700, under no
// ancestor another user could replace it through, readable from a
// container and tmpfs or ramfs; anything else is an error, which refuses
// the boot. Nothing chosen is ever the work root.
func chooseSecretsStorage(ctx context.Context, setting string, p identityStorageProbe) (identityStorageChoice, error) {
	if setting == DefaultSecretsDir {
		choice, why, err := memoryCandidates(ctx, p, secretsStorageStem)
		switch {
		case err != nil:
			// The probe could not run (the runtime did not answer, or could
			// not bind the path): that says nothing of the host, and none
			// chosen now would stand for the Orker's life, so the boot is
			// refused, as identity storage's is, rather than taken as no
			// memory. The usual cause is an Orker in a container whose
			// /dev/shm is not its daemon's.
			return identityStorageChoice{}, fmt.Errorf("%s, %w (an Orker in a container must see its daemon's /dev/shm at /dev/shm, or set %s to a tmpfs path both see at the same path: docs/DEPLOY.md, \"The Orker in a container\")", secretsDirSetting, err, SecretsDirVar)
		case choice.Kind == identityStorageMemory:
			choice.Setting, choice.MemoryOnly = secretsDirSetting, true
			return choice, nil
		}
		return identityStorageChoice{Kind: identityStorageNone, Setting: secretsDirSetting,
			Warning: noSecretsStorage + ", so a task that names a secret fails " + ReasonSecretsStorageUnavailable +
				" here (orker.secrets.dir memory): " + strings.Join(why, "; ")}, nil
	}
	if err := ValidateSecretsDir(setting); err != nil {
		return identityStorageChoice{}, err
	}
	dir := filepath.Clean(setting)
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return identityStorageChoice{}, fmt.Errorf("%s %s must exist", secretsDirSetting, dir)
	}
	if err := ownIdentityDir(dir, p.uid, false); err != nil {
		return identityStorageChoice{}, fmt.Errorf("%s %s: %w", secretsDirSetting, dir, err)
	}
	if err := explicitIdentityDirSafe(dir, p.uid); err != nil {
		return identityStorageChoice{}, fmt.Errorf("%s %s: %w", secretsDirSetting, dir, err)
	}
	memory, err := p.memoryBacked(dir)
	if err != nil {
		return identityStorageChoice{}, fmt.Errorf("%s %s: read its filesystem: %w", secretsDirSetting, dir, err)
	}
	if !memory {
		return identityStorageChoice{}, fmt.Errorf("%s %s is not tmpfs or ramfs: tasks' secrets are never written to disk", secretsDirSetting, dir)
	}
	if err := p.readable(ctx, dir); err != nil {
		return identityStorageChoice{}, fmt.Errorf("%s %s: a container could not read a file put there: %w", secretsDirSetting, dir, err)
	}
	return identityStorageChoice{Dir: dir, Kind: identityStorageMemory, Setting: secretsDirSetting, MemoryOnly: true}, nil
}

// StorageOwnPaths are the roots this Orker may keep identity files and
// tasks' secrets in, for its secret floor: no task names another attempt's
// secret as a source. /dev/shm's are under /dev, which the floor holds
// already.
func StorageOwnPaths(runtimeDir, identityDir, secretsDir string) []OwnPath {
	var out []OwnPath
	if runtimeDir != "" && filepath.IsAbs(runtimeDir) {
		out = append(out,
			OwnPath{Path: filepath.Join(runtimeDir, identityStorageStem), Why: "its identity storage"},
			OwnPath{Path: filepath.Join(runtimeDir, secretsStorageStem), Why: "its secrets storage"})
	}
	if filepath.IsAbs(identityDir) {
		out = append(out, OwnPath{Path: identityDir, Why: "its identity storage, orker.identity.dir"})
	}
	if filepath.IsAbs(secretsDir) {
		out = append(out, OwnPath{Path: secretsDir, Why: "its secrets storage, orker.secrets.dir"})
	}
	return out
}

// bootSecretsStorage chooses where attempts' secrets lie, under the identity
// lock, and removes what an earlier process under this Orker's id left
// there: a killed attempt's secrets. An Orker given no setting (an
// embedder, a test; the orker binary always gives one) chooses nothing and
// keeps them in the attempt's work root.
func (a *Activities) bootSecretsStorage(ctx context.Context, root string) error {
	if a.secretsDir == "" {
		return nil
	}
	d := a.dispatcher
	probe := a.hostStorage(func(ctx context.Context, dir string) error {
		return d.ProbeIdentityDir(ctx, root, dir)
	})
	choice, err := chooseSecretsStorage(ctx, a.secretsDir, probe)
	if err != nil {
		return fmt.Errorf("tasks' secrets storage: %w", err)
	}
	if ids := d.identityStorage.Load(); choice.Dir != "" && ids != nil && ids.Dir != "" && sameDir(ids.Dir, choice.Dir) {
		return fmt.Errorf("tasks' secrets storage %s is the identity storage's directory: the two are never one (orker.secrets.dir, orker.identity.dir)", choice.Dir)
	}
	if choice.Warning != "" {
		d.logger().Warn("secrets storage: " + choice.Warning)
	}
	if choice.Dir != "" {
		reapIdentityLeftovers(choice.Dir, d.OrkerID, d.logger())
		if _, _, err := ensureOwnIdentityDir(choice.Dir, d.OrkerID, true); err != nil {
			return fmt.Errorf("tasks' secrets storage %s: %w", choice.Dir, err)
		}
	}
	d.secretsStorage.Store(&choice)
	d.logger().Info("secrets storage", "kind", choice.Kind, "dir", choice.Dir)
	return nil
}

// sameDir is whether a and b are one directory however they are spelled:
// through a link, or a bind mount of the same one.
func sameDir(a, b string) bool {
	ai, errA := os.Stat(a)
	bi, errB := os.Stat(b)
	if errA != nil || errB != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return os.SameFile(ai, bi)
}

// secretsStorageUnavailable is why this Orker places no secret now: "" while
// it can, or where it chose nothing (the work root's).
func (d *OCIDispatcher) secretsStorageUnavailable() string {
	if choice := d.secretsStorage.Load(); choice != nil && choice.Kind == identityStorageNone {
		return noSecretsStorage
	}
	return ""
}

// secretsStorageFailure refuses a task that names a secret on an Orker with
// no memory-backed storage for it. Part of checkOrkerPolicy, so it is asked
// only after the commit check and, for a cached task, the memo step: a
// committed result or a memo hit reads no secret and is never refused for
// it (AGENTS.md §5).
func (d *OCIDispatcher) secretsStorageFailure(in *orkstackv1.ExecuteTaskInput) *Failure {
	if len(in.GetSecrets()) == 0 {
		return nil
	}
	if why := d.secretsStorageUnavailable(); why != "" {
		return Fail(ReasonSecretsStorageUnavailable,
			"task %q names a secret, and this Orker has %s to write it to (orker.secrets.dir memory); a secret is never written to disk",
			in.GetTaskId(), why)
	}
	return nil
}

// placeAttemptSecrets moves an attempt's secrets directory out of its work
// root into the secrets storage the boot chose:
// <root>/<orker-id>/<attempt>/secrets, its parent 0700. stageSecrets calls
// it first, so only a task that writes a secret asks for its storage, and
// never on a memo hit. The bind, seal and removal are the workspace's,
// wherever it lies.
func (d *OCIDispatcher) placeAttemptSecrets(in *orkstackv1.ExecuteTaskInput, ws *Workspace) *Failure {
	choice := d.secretsStorage.Load()
	switch {
	case len(in.GetSecrets()) == 0 || ws.secretsHome != "":
		// Nothing to keep, or placed already.
		return nil
	case choice == nil:
		return nil
	case choice.Kind == identityStorageNone || choice.Dir == "":
		// checkOrkerPolicy refused it already; never the work root.
		return d.secretsStorageFailure(in)
	}
	// Held through the attempt's own directories: a remake of the root
	// never races their making.
	d.identityDirMu.Lock()
	defer d.identityDirMu.Unlock()
	err := d.remakeStorage(choice)
	var own string
	if err == nil {
		own, _, err = ensureOwnIdentityDir(choice.Dir, d.OrkerID, false)
	}
	if err != nil {
		d.logger().Warn("this Orker's secrets storage is not usable", "run", in.GetRunId(), "task", in.GetTaskId(), "error", err)
		return FailCause(ReasonWorkdirFailed, err, "task %q: this Orker's secrets storage is not usable: %s", in.GetTaskId(), errorKind(err))
	}
	home := filepath.Join(own, filepath.Base(ws.Root))
	if err := os.Mkdir(home, 0o700); err != nil {
		return FailCause(ReasonWorkdirFailed, err, "task %q: the attempt's secrets directory could not be made: %s", in.GetTaskId(), errorKind(err))
	}
	dir := filepath.Join(home, attemptSecretsDirName)
	if err := os.Mkdir(dir, 0o755); err != nil {
		_ = os.Remove(home)
		return FailCause(ReasonWorkdirFailed, err, "task %q: the attempt's secrets directory could not be made: %s", in.GetTaskId(), errorKind(err))
	}
	if err := os.Remove(ws.Secrets); err != nil && !errors.Is(err, os.ErrNotExist) {
		_ = os.Remove(dir)
		_ = os.Remove(home)
		return FailCause(ReasonWorkdirFailed, err, "task %q: the work root's secrets directory could not be removed: %s", in.GetTaskId(), errorKind(err))
	}
	ws.Secrets, ws.secretsHome = dir, home
	return nil
}

// storageIDFailure refuses, once and at boot, an Orker whose id cannot name
// its directory in the storage roots it shares with its siblings (one that
// begins as a temporary directory's name, say), rather than letting it boot
// and fail every attempt that needs identity or secrets storage. An Orker
// that keeps neither (no setting given: an embedder, a test) is not asked.
func (a *Activities) storageIDFailure() error {
	if a.secretsDir == "" && a.identityConfig == nil {
		return nil
	}
	if _, err := identityDirName(a.dispatcher.OrkerID); err != nil {
		return fmt.Errorf("ORKER_ID_INVALID: %s=%q names no directory in identity or secrets storage: %w", OrkerIDVar, a.dispatcher.OrkerID, err)
	}
	return nil
}
