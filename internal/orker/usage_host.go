package orker

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// cgroupHost is where this host keeps processes' cgroup lists and the cgroup
// mount: /proc and /sys/fs/cgroup in production, a directory in a test.
type cgroupHost struct {
	proc  string
	mount string
	// v2 reports whether mount is the unified (v2) hierarchy (statfs).
	v2 func(mount string) (bool, error)
	// verify accepts a directory only on a cgroup filesystem (cgroupPin).
	verify cgroupVerify
	// engine is orker.usage_engine_cgroup: the engine's cgroup parent,
	// mounted where this Orker reads it, when the engine runs in other PID
	// and cgroup namespaces; "" is this host's own view.
	engine string
}

// hostCgroups is this host's, with the engine's cgroup parent at engine
// when it is set (orker.usage_engine_cgroup).
func hostCgroups(engine string) cgroupHost {
	return cgroupHost{proc: "/proc", mount: "/sys/fs/cgroup", v2: cgroup2Mounted, verify: verifyCgroupFS, engine: engine}
}

// locate finds the cgroup of the container with this id whose process is
// pid, and returns its reader. A pid this host has no record of (the
// container ended, or a remote daemon's) is gone or not visible; a rootless
// container on cgroup v1 has no cgroup to read.
func (h cgroupHost) locate(pid int, d dialect, id string) (cgroupReader, usageMethod, error) {
	if pid <= 0 {
		return nil, usageUnmeasured, fmt.Errorf("pid %d: %w", pid, errCgroupGone)
	}
	if h.engine != "" {
		return h.locateInEngine(d, id)
	}
	list, err := os.ReadFile(filepath.Join(h.proc, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		// No such process here: a container that already ended, or a pid
		// from another host's daemon. Neither is a cgroup this Orker sees.
		if errors.Is(err, fs.ErrNotExist) {
			return nil, usageUnmeasured, fmt.Errorf("pid %d has no process on this host: %w", pid, errCgroupNotFound)
		}
		return nil, usageUnmeasured, fmt.Errorf("pid %d: %w: %v", pid, errCgroupNotFound, err)
	}
	v2, err := h.v2(h.mount)
	if err != nil {
		return nil, usageUnmeasured, fmt.Errorf("%s: %w: %v", h.mount, errCgroupNotFound, err)
	}
	if !v2 && d.rootless {
		return nil, usageUnmeasured, errNoCgroup
	}
	paths, err := parseProcCgroup(string(list), d, id)
	if err != nil {
		return nil, usageUnmeasured, err
	}
	if v2 {
		if paths.v2 == "" {
			return nil, usageUnmeasured, fmt.Errorf("no cgroup v2 line: %w", errCgroupNotFound)
		}
		dir := filepath.Join(h.mount, filepath.FromSlash(paths.v2))
		pin, err := pinAt(h.verify, dir)
		if err != nil {
			return nil, usageUnmeasured, err
		}
		return func(final bool) (cgroupReading, error) { return readCgroupV2(dir, final, pin) }, usageCgroupV2, nil
	}
	cpu, memory := paths.v1["cpuacct"], paths.v1["memory"]
	if cpu == "" || memory == "" {
		return nil, usageUnmeasured, fmt.Errorf("no cgroup v1 cpuacct and memory lines: %w", errCgroupNotFound)
	}
	cpuDir := filepath.Join(h.mount, "cpuacct", filepath.FromSlash(cpu))
	memoryDir := filepath.Join(h.mount, "memory", filepath.FromSlash(memory))
	pin, err := pinAt(h.verify, cpuDir, memoryDir)
	if err != nil {
		return nil, usageUnmeasured, err
	}
	return func(final bool) (cgroupReading, error) { return readCgroupV1(cpuDir, memoryDir, final, pin) }, usageCgroupV1, nil
}

// locateInEngine finds the container's cgroup under the engine's cgroup
// parent (orker.usage_engine_cgroup), for an engine whose processes and
// cgroups are in namespaces of their own: by the engine's exact leaf for
// its id, never through /proc, whose pid is the engine's namespace's. Only
// a cgroup v2 mount is read there. No leaf is not visible, which the
// locator holds to the engine's pid before it says so.
func (h cgroupHost) locateInEngine(d dialect, id string) (cgroupReader, usageMethod, error) {
	if err := h.engineIsV2(); err != nil {
		return nil, usageUnmeasured, err
	}
	names := d.cgroupLeafNames(id)
	if len(names) == 0 {
		return nil, usageUnmeasured, fmt.Errorf("the container id %q names no cgroup under %s: %w", id, h.engine, errCgroupNotFound)
	}
	for _, name := range names {
		dir := filepath.Join(h.engine, filepath.FromSlash(name))
		pin, err := pinAt(h.verify, dir)
		if errors.Is(err, errCgroupGone) {
			continue // not this leaf: the next is tried
		}
		if err != nil {
			return nil, usageUnmeasured, err
		}
		return func(final bool) (cgroupReading, error) { return readCgroupV2(dir, final, pin) }, usageCgroupV2, nil
	}
	return nil, usageUnmeasured, fmt.Errorf("no cgroup of %s under %s: %w", id, h.engine, errCgroupNotFound)
}

// engineIsV2 is nil when the engine's cgroup parent is a cgroup v2 mount,
// the only kind read there.
func (h cgroupHost) engineIsV2() error {
	v2, err := h.v2(h.engine)
	switch {
	case err != nil:
		return fmt.Errorf("%s (%s): %w: %v", h.engine, UsageEngineCgroupVar, errCgroupNotFound, err)
	case !v2:
		return fmt.Errorf("%s (%s) is not a cgroup v2 mount: %w", h.engine, UsageEngineCgroupVar, errCgroupNotFound)
	}
	return nil
}

// probeCgroupIdentity checks, at boot, that this host can verify a cgroup's
// at all: its cgroup mount must be a cgroup filesystem. A host whose mount
// is not (an Orker in a container with another filesystem mounted there)
// measures no attempt.
func probeCgroupIdentity(h cgroupHost) error {
	if h.engine != "" {
		// Only the engine's cgroup parent is read: it is what must be there.
		if err := h.engineIsV2(); err != nil {
			return err
		}
		_, err := verifiedDir(h.verify, h.engine)
		return err
	}
	v2, err := h.v2(h.mount)
	if err != nil {
		return fmt.Errorf("%s: %w: %v", h.mount, errCgroupNotFound, err)
	}
	dir := h.mount
	if !v2 {
		dir = filepath.Join(h.mount, "memory")
	}
	_, err = verifiedDir(h.verify, dir)
	return err
}

// sayUsageAtBoot says once, at boot, what this Orker's measuring will do:
// where it reads its tasks' cgroups when the engine's parent is set, that
// the setting does nothing while measuring is off, and why every attempt
// will be unmeasured when this host cannot verify a cgroup. It refuses
// nothing: usage never decides an attempt.
func sayUsageAtBoot(logger *slog.Logger, interval time.Duration, engine string, probe func(cgroupHost) error) {
	if interval <= 0 {
		if engine != "" {
			logger.Warn("measuring is off ("+UsageSampleIntervalVar+"=0s), so "+UsageEngineCgroupVar+" is not read", "path", engine)
		}
		return
	}
	if engine != "" {
		logger.Info("tasks' usage is read from the engine's cgroups", "path", engine, "setting", UsageEngineCgroupVar)
	}
	if err := probe(hostCgroups(engine)); err != nil {
		logger.Warn("this host cannot verify a container's cgroup: every attempt's usage will be CGROUP_UNVERIFIED "+
			"or CGROUP_NOT_VISIBLE "+
			"(set "+UsageSampleIntervalVar+"=0s to turn measuring off)", "error", err)
	}
}
