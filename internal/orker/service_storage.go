package orker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// bootServiceStorage chooses, for an Orker that hosts services, the memory-backed
// directory their secrets and conversations are kept in: the one its identity
// files are in, or, where it serves no identity, the one they would be. An Orker
// with none boots, and is unfit to host.
func (a *Activities) bootServiceStorage(ctx context.Context, root string) {
	d := a.dispatcher
	if !a.hostsServices() {
		if a.identityConfig == nil {
			// Nothing is chosen, but an earlier process under this id may
			// have hosted services where auto would choose: what it left
			// there (a provider operation's token, an instance's
			// conversation) is removed all the same. An Orker that serves
			// identity reaps its own directory in bootIdentityStorage.
			reapOwnLeftovers(autoIdentityDirs(a.hostStorage(nil)), d.OrkerID, d.logger())
		}
		return
	}
	choice := d.identityStorage.Load()
	if choice == nil {
		picked, err := chooseIdentityStorage(ctx, DefaultIdentityDir, a.hostStorage(func(ctx context.Context, dir string) error {
			return d.ProbeIdentityDir(ctx, root, dir)
		}))
		if err != nil {
			d.logger().Warn("no directory for a service's secrets and conversation could be chosen; this Orker hosts no service", "error", err)
			return
		}
		if picked.Dir != "" {
			if _, _, err := ensureOwnIdentityDir(picked.Dir, d.OrkerID, true); err != nil {
				d.logger().Warn("the directory for a service's secrets and conversation is not usable; this Orker hosts no service", "dir", picked.Dir, "error", err)
				return
			}
		}
		choice = &picked
	}
	if choice.Kind != identityStorageMemory {
		d.logger().Warn("no memory-backed directory for a service's secrets and conversation (orker.identity.dir); this Orker hosts no service")
		return
	}
	a.services.setStorageChoice(choice)
	swaps, err := hostSwaps()
	d.logger().Info("service storage", "dir", choice.Dir, "host_swaps", swaps)
	if swaps || err != nil {
		d.logger().Warn("this host swaps memory out, or could not say: a service's secrets are kept in memory and can reach its swap device; use encrypted swap or none (docs/DEPLOY.md, \"Source hosts\")",
			"error", err)
	}
}

// hostSwaps reports a host with a swap device in use.
func hostSwaps() (bool, error) {
	raw, err := os.ReadFile("/proc/swaps")
	if err != nil {
		return false, err
	}
	return swapsOn(string(raw)), nil
}

// swapsOn reads /proc/swaps: a heading, then a line for each device in use.
func swapsOn(table string) bool {
	_, devices, _ := strings.Cut(table, "\n")
	return strings.TrimSpace(devices) != ""
}

// hostStorage is hostIdentityStorage, or the test's storageProbe.
func (a *Activities) hostStorage(readable func(ctx context.Context, dir string) error) identityStorageProbe {
	if a.storageProbe != nil {
		return a.storageProbe(readable)
	}
	return hostIdentityStorage(readable)
}

// reapOwnLeftovers removes this Orker's own directory under each of dirs,
// where one is there and carries an Orker's marker, with everything an
// earlier process under this id left in it. The boot holds the id's lock. A
// directory without the marker is not one an Orker made and is left alone.
func reapOwnLeftovers(dirs []string, orkerID string, logger *slog.Logger) {
	if orkerID == "" || orkerID == "." || orkerID == ".." || strings.ContainsAny(orkerID, "/\\\x00") {
		return
	}
	for _, dir := range dirs {
		// The candidate itself must be a real directory: nothing is followed.
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				logger.Warn("a storage directory could not be read, so what an earlier process left there is not removed", "dir", dir, "error", err)
			} else if err == nil {
				logger.Warn("a storage directory is not a directory, and is left alone", "dir", dir)
			}
			continue
		}
		own := filepath.Join(dir, orkerID)
		info, err := os.Lstat(own)
		switch {
		case errors.Is(err, os.ErrNotExist):
			continue
		case err != nil:
			logger.Warn("this Orker's own directory could not be read, so what an earlier process left there is not removed", "dir", own, "error", err)
			continue
		case info.Mode()&os.ModeSymlink != 0 || !info.IsDir():
			logger.Warn("this Orker's own directory is not a directory an Orker made, and is left alone", "dir", own)
			continue
		}
		// ownerUID reports no owner off Unix, so there the directory is
		// left alone: an Orker there hosts no service.
		if uid, ok := ownerUID(info); !ok || int(uid) != os.Getuid() {
			logger.Warn("this Orker's own directory is not owned by its user, and is left alone", "dir", own)
			continue
		}
		if _, err := os.Lstat(filepath.Join(own, identityDirMarker)); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				logger.Warn("this Orker's own directory's marker could not be read, so what an earlier process left there is not removed", "dir", own, "error", err)
			}
			continue
		}
		if err := removeSealedTree(own); err != nil {
			logger.Warn("what an earlier process of this Orker left could not be removed; the next boot tries again", "dir", own, "error", err)
			continue
		}
		logger.Info("removed what an earlier process of this Orker left", "dir", own)
	}
}

// hostIdentityStorage is the host as the storage choice reads it.
func hostIdentityStorage(readable func(ctx context.Context, dir string) error) identityStorageProbe {
	shm := "/dev/shm"
	if info, err := os.Stat(shm); err != nil || !info.IsDir() {
		shm = ""
	}
	return identityStorageProbe{uid: os.Getuid(), runtimeDir: os.Getenv("XDG_RUNTIME_DIR"), shmDir: shm, memoryBacked: identityMemoryBacked, readable: readable}
}
