package orker

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// engineHost is a cgroupHost whose engine runs in another PID and cgroup
// namespace (an Orker on Kubernetes beside its engine), with the engine's
// container cgroup parent mounted at engine (orker.usage_engine_cgroup):
// dirs are laid out under it. This host's /proc holds no process 41, as a
// pid of the engine's own namespace is none of this Orker's. It is a fake
// for the layouts a single engine on a test host cannot make; the real
// mount is proven on kind (scripts/k8s-orker-check.sh).
func engineHost(t *testing.T, dirs map[string]map[string]string) cgroupHost {
	t.Helper()
	h := fakeHost(t, "", true, nil)
	if err := os.RemoveAll(filepath.Join(h.proc, "41")); err != nil {
		t.Fatal(err)
	}
	h.engine = filepath.Join(filepath.Dir(h.mount), "engine-cgroup")
	for dir, files := range dirs {
		full := filepath.Join(h.engine, dir)
		if err := os.MkdirAll(full, 0o755); err != nil {
			t.Fatal(err)
		}
		for name, body := range files {
			if err := os.WriteFile(filepath.Join(full, name), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	return h
}

// TestCgroupHost_ReadsTheEnginesCgroupParent: with orker.usage_engine_cgroup
// set, a container's cgroup is the engine's exact leaf for it directly under
// that directory, found without /proc (the engine's pid is of another
// namespace) and read as cgroup v2. No leaf there is not visible; a pid of 0
// is a container that is not running; a link where the leaf should be is
// refused; another container's leaf is never this one's.
func TestCgroupHost_ReadsTheEnginesCgroupParent(t *testing.T) {
	other := "c" + usageID[1:]
	for _, tc := range []struct {
		name    string
		dialect dialect
		dirs    map[string]map[string]string
		link    string // a leaf made a link to the directory named
		pid     int
		want    error
		id      string       // the container's id; usageID when empty
		verify  cgroupVerify // the leaf's filesystem check; the host's when nil
	}{
		{"docker, cgroupfs driver", dockerDialect, map[string]map[string]string{usageID: v2Files}, "", 41, nil, "", nil},
		{"docker, systemd driver", dockerDialect, map[string]map[string]string{"docker-" + usageID + ".scope": v2Files}, "", 41, nil, "", nil},
		{"podman, the scope's container child", podmanDialect, map[string]map[string]string{"libpod-" + usageID + ".scope/container": v2Files}, "", 41, nil, "", nil},
		{"podman, cgroupfs driver", podmanDialect, map[string]map[string]string{"libpod-" + usageID: v2Files}, "", 41, nil, "", nil},
		{"no leaf of this container", dockerDialect, map[string]map[string]string{other: v2Files}, "", 41, errCgroupNotFound, "", nil},
		{"not running", dockerDialect, map[string]map[string]string{usageID: v2Files}, "", 0, errCgroupGone, "", nil},
		{"a link where the leaf should be", dockerDialect, map[string]map[string]string{other: v2Files}, other, 41, errCgroupRefused, "", nil},
		// An id is a name, never a path: one that would lead out of the
		// engine's directory, to a cgroup that is there, finds nothing.
		{"an id that climbs out", dockerDialect, map[string]map[string]string{"../" + usageID: v2Files}, "", 41, errCgroupNotFound, "../" + usageID, nil},
		{"an id with a separator", dockerDialect, map[string]map[string]string{"x/" + usageID: v2Files}, "", 41, errCgroupNotFound, "x/" + usageID, nil},
		{"an id that is a dot", dockerDialect, map[string]map[string]string{usageID: v2Files}, "", 41, errCgroupNotFound, ".", nil},
		{"an empty id", dockerDialect, map[string]map[string]string{usageID: v2Files}, "", 41, errCgroupNotFound, "", nil},
		// A leaf not on a cgroup filesystem is not trusted.
		{"a leaf off a cgroup filesystem", dockerDialect, map[string]map[string]string{usageID: v2Files}, "", 41, errCgroupUnverified, "",
			func(*os.File) error { return errCgroupUnverified }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := engineHost(t, tc.dirs)
			if tc.verify != nil {
				h.verify = tc.verify
			}
			id := tc.id
			if tc.name != "an empty id" && id == "" {
				id = usageID
			}
			if tc.link != "" {
				if err := os.Symlink(filepath.Join(h.engine, tc.link), filepath.Join(h.engine, usageID)); err != nil {
					t.Fatal(err)
				}
			}
			read, method, err := h.locate(tc.pid, tc.dialect, id)
			if !errors.Is(err, tc.want) {
				t.Fatalf("locate = %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				return
			}
			if r, err := read(false); method != usageCgroupV2 || err != nil || r.cpuSeconds != 1 || r.memory != 5 {
				t.Errorf("read = %+v, %v (%v); want the leaf's own numbers as cgroup v2", r, err, method)
			}
		})
	}
}

// TestCgroupHost_AnEngineDirectoryThatIsNotCgroupV2MeasuresNothing: the
// engine's directory must be a cgroup v2 mount; anything else, a directory
// the engine's mount never reached included, is not visible, never read.
func TestCgroupHost_AnEngineDirectoryThatIsNotCgroupV2MeasuresNothing(t *testing.T) {
	h := engineHost(t, map[string]map[string]string{usageID: v2Files})
	h.v2 = func(mount string) (bool, error) { return mount != h.engine, nil }
	if _, _, err := h.locate(41, dockerDialect, usageID); !errors.Is(err, errCgroupNotFound) {
		t.Fatalf("locate = %v, want errCgroupNotFound", err)
	}
	// The control: the same layout on a cgroup v2 mount is read.
	h.v2 = func(string) (bool, error) { return true, nil }
	if _, _, err := h.locate(41, dockerDialect, usageID); err != nil {
		t.Fatalf("locate on cgroup v2 = %v", err)
	}
}

// TestParseUsageEngineCgroup: orker.usage_engine_cgroup is unset, or a
// clean absolute path, refused at boot otherwise, naming the variable.
func TestParseUsageEngineCgroup(t *testing.T) {
	for _, tc := range []struct {
		raw, want string
		ok        bool
	}{
		{"", "", true},
		{"/var/lib/orkstack/engine-cgroup", "/var/lib/orkstack/engine-cgroup", true},
		{"relative/cgroup", "", false},
		{"/var/lib/../cgroup", "", false},
		{"/var/lib/orkstack/engine-cgroup/", "", false},
		{"/", "", false},
		{"//var/lib/orkstack/engine-cgroup", "", false},
		{"/var/lib/./orkstack", "", false},
		{"/var/lib/orkstack\x00", "", false},
	} {
		got, err := ParseUsageEngineCgroup(tc.raw)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("ParseUsageEngineCgroup(%q) = %q, %v; want %q, ok %v", tc.raw, got, err, tc.want, tc.ok)
		}
		if err != nil && !strings.Contains(err.Error(), UsageEngineCgroupVar) {
			t.Errorf("the refusal of %q names no variable: %v", tc.raw, err)
		}
	}
}

// TestProbeCgroupIdentity_ChecksTheEnginesDirectory: with the engine's
// cgroup parent set, the boot probe holds that directory, not this host's
// own mount, to cgroup v2 on a cgroup filesystem, so an engine whose mount
// never reached the Orker is said once at boot.
func TestProbeCgroupIdentity_ChecksTheEnginesDirectory(t *testing.T) {
	h := engineHost(t, map[string]map[string]string{usageID: v2Files})
	if err := probeCgroupIdentity(h); err != nil {
		t.Fatalf("probe of a cgroup v2 engine directory = %v", err)
	}
	h.v2 = func(mount string) (bool, error) { return mount != h.engine, nil }
	if err := probeCgroupIdentity(h); !errors.Is(err, errCgroupNotFound) || !strings.Contains(err.Error(), UsageEngineCgroupVar) {
		t.Fatalf("probe of an engine directory that is not cgroup v2 = %v; want errCgroupNotFound naming %s", err, UsageEngineCgroupVar)
	}
}

// TestCgroupHost_AnEngineMountThatIsNotCgroupV2SaysWhy: the refusal names
// the mount and the variable, and never reads as "<nil>" when nothing
// failed but the filesystem's kind.
func TestCgroupHost_AnEngineMountThatIsNotCgroupV2SaysWhy(t *testing.T) {
	h := engineHost(t, map[string]map[string]string{usageID: v2Files})
	h.v2 = func(string) (bool, error) { return false, nil }
	_, _, err := h.locate(41, dockerDialect, usageID)
	if !errors.Is(err, errCgroupNotFound) || strings.Contains(err.Error(), "<nil>") || !strings.Contains(err.Error(), UsageEngineCgroupVar) {
		t.Fatalf("locate = %v; want errCgroupNotFound naming %s, with no <nil>", err, UsageEngineCgroupVar)
	}
	if err := probeCgroupIdentity(h); err == nil || strings.Contains(err.Error(), "<nil>") {
		t.Fatalf("probe = %v; want a refusal with no <nil>", err)
	}
}

// TestDialect_CgroupLeafNames: where each engine puts a container's cgroup
// under its parent, in the order tried; an id that is not one plain name
// has none.
func TestDialect_CgroupLeafNames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dialect dialect
		id      string
		want    []string
	}{
		{"docker", dockerDialect, "abc", []string{"abc", "docker-abc.scope"}},
		{"podman", podmanDialect, "abc", []string{"libpod-abc.scope/container", "libpod-abc/container", "libpod-abc.scope", "libpod-abc"}},
		{"empty", dockerDialect, "", nil},
		{"dot", dockerDialect, ".", nil},
		{"dot dot", dockerDialect, "..", nil},
		{"slash", podmanDialect, "a/b", nil},
		{"backslash", dockerDialect, `a\b`, nil},
		{"nul", dockerDialect, "a\x00b", nil},
	} {
		got := tc.dialect.cgroupLeafNames(tc.id)
		if strings.Join(got, "|") != strings.Join(tc.want, "|") || len(got) != len(tc.want) {
			t.Errorf("%s: cgroupLeafNames(%q) = %q, want %q", tc.name, tc.id, got, tc.want)
		}
	}
}

// FuzzParseUsageEngineCgroup: whatever it accepts is "" or a clean absolute
// path other than "/", returned unchanged; whatever it refuses names the
// variable.
func FuzzParseUsageEngineCgroup(f *testing.F) {
	for _, seed := range []string{"", "/var/lib/orkstack/engine-cgroup", "relative/cgroup", "/var/lib/../cgroup", "/", "//x", "/a/./b", "/a\x00"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, err := ParseUsageEngineCgroup(raw)
		if err != nil {
			if got != "" || !strings.Contains(err.Error(), UsageEngineCgroupVar) {
				t.Fatalf("ParseUsageEngineCgroup(%q) = %q, %v", raw, got, err)
			}
			return
		}
		if got != raw || (got != "" && (!filepath.IsAbs(got) || filepath.Clean(got) != got || got == "/" || strings.ContainsRune(got, 0))) {
			t.Fatalf("ParseUsageEngineCgroup(%q) accepted %q", raw, got)
		}
	})
}

// TestSayUsageAtBoot: the boot says where usage is read from, that the
// engine's setting is inert while measuring is off, and why nothing will be
// measured when the probe fails; with measuring off it probes nothing.
func TestSayUsageAtBoot(t *testing.T) {
	failing := func(cgroupHost) error { return errCgroupNotFound }
	passing := func(cgroupHost) error { return nil }
	for _, tc := range []struct {
		name     string
		interval time.Duration
		engine   string
		probe    func(cgroupHost) error
		want     []string // substrings, in order, of the lines logged
	}{
		{"off", 0, "", failing, nil},
		{"off with the engine's parent set", 0, "/e/docker", failing, []string{"WARN", "is not read", "/e/docker"}},
		{"on, host view", time.Second, "", passing, nil},
		{"on, the engine's parent", time.Second, "/e/docker", passing, []string{"INFO", "read from the engine's cgroups", "/e/docker"}},
		{"on, the probe fails", time.Second, "/e/docker", failing, []string{"INFO", "/e/docker", "WARN", "CGROUP_NOT_VISIBLE"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			sayUsageAtBoot(slog.New(slog.NewTextHandler(&out, nil)), tc.interval, tc.engine, tc.probe)
			got, at := out.String(), 0
			if len(tc.want) == 0 && got != "" {
				t.Fatalf("logged %q, want nothing", got)
			}
			for _, w := range tc.want {
				i := strings.Index(got[at:], w)
				if i < 0 {
					t.Fatalf("logged %q; want %q after position %d", got, w, at)
				}
				at += i + len(w)
			}
		})
	}
}
