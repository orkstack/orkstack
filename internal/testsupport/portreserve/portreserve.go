// Package portreserve hands a test a loopback address that a process the
// test starts binds later, and binds again after a restart.
//
// Finding a port free on `:0`, closing it and handing the number on races
// every `:0` bind on the host: the kernel may hand the freed port to the very
// next one. The event-source chaos test lost an engine that way (CI run
// 48317374660): its API port was found free and closed, and another engine's
// admin listener, started on `:0` a moment later, was handed that port before
// the first engine bound it. Where a test can let the child bind `:0` and read
// the port from its log, it does (internal/testsupport/listenaddr). Where it
// cannot, because the address must be known before the process starts or
// must survive a restart, it reserves one here.
//
// A reserved port lies outside the kernel's ephemeral range
// (/proc/sys/net/ipv4/ip_local_port_range), from which the kernel picks every
// `:0` port, so no `:0` bind on the host can be handed it. Among the
// processes that reserve here, a host-wide lock file per port, held until the
// reservation is released or its process exits, keeps two from choosing the
// same port; and a port something already listens on is never chosen. What
// remains is a process that binds the port by number without reserving it:
// the suites' fixed ports are all below Floor, and nothing else does.
//
// Weighed and not used: github.com/hashicorp/consul/sdk/freeport (v0.19.1)
// reserves ports outside the ephemeral range too, but for a whole process at
// once: each process takes a block of 1500 ports, locked by a listener on the
// block's first port, from 10000 up to the ephemeral range. On Linux's
// default range that is 15 blocks for the whole host, and a proof host runs
// more test processes than that at once (six integration jobs per proof,
// beside other proofs), where the next one panics "cannot allocate port
// block". Its blocks also cover the Playwright specs' fixed ports (18000 and
// up), which it would hand out. A per-port lock costs one file per port in
// use and leaves the rest to every other process. github.com/phayes/freeport
// and the like are the listen-and-close this package replaces.
package portreserve

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// Floor is the lowest port reserved: every fixed port a suite listens on (the
// Playwright specs' engines, the development stack) is below it.
const Floor = 20000

// rangeFile is where Linux keeps the range a `:0` bind is given a port from.
const rangeFile = "/proc/sys/net/ipv4/ip_local_port_range"

// TB is the part of testing.TB Addr uses.
type TB interface {
	Helper()
	Fatalf(format string, args ...any)
	Cleanup(func())
}

// Addr reserves a loopback address for the rest of t, and fails t when none
// can be reserved.
func Addr(t TB) string {
	t.Helper()
	addr, release, err := Reserve()
	if err != nil {
		t.Fatalf("%v", err)
	}
	t.Cleanup(release)
	return addr
}

// held keeps the reservations Port made: a lock file nothing refers to would
// be closed by its finalizer, and its lock released, while the process runs.
var held struct {
	sync.Mutex
	releases []func()
}

// Port reserves a loopback port for the rest of the process, for a helper
// with no test to release it with, whose server may close the port and open
// it again (a container restarted, a proxy disabled and enabled).
func Port() (int, error) {
	addr, release, err := Reserve()
	if err != nil {
		return 0, err
	}
	held.Lock()
	held.releases = append(held.releases, release)
	held.Unlock()
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		return 0, fmt.Errorf("portreserve: %w", err)
	}
	return strconv.Atoi(p)
}

// Reserve reserves a loopback address ("127.0.0.1:N") until release is
// called or the process exits. Nothing listens on it when it returns: the
// caller hands it to the process that will.
func Reserve() (addr string, release func(), err error) {
	lo, hi, err := ephemeralRange()
	if err != nil {
		return "", nil, err
	}
	ports := candidates(lo, hi)
	if len(ports) == 0 {
		return "", nil, fmt.Errorf("portreserve: the kernel's ephemeral range %d-%d leaves no port from %d up outside it", lo, hi, Floor)
	}
	start := rand.IntN(len(ports))
	for i := range ports {
		p := ports[(start+i)%len(ports)]
		rel, terr := tryPort(p)
		if terr != nil {
			return "", nil, terr
		}
		if rel != nil {
			return loopback(p), rel, nil
		}
	}
	return "", nil, fmt.Errorf("portreserve: every port from %d outside the ephemeral range %d-%d is reserved or in use", Floor, lo, hi)
}

func loopback(p int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(p)) }

// tryPort takes port p's lock and checks that nothing listens on p. It
// returns the reservation's release, or nil when another reservation holds p
// or something listens on it; an error is a lock directory it cannot use, or
// a loopback it cannot listen on for any other reason, which no other port
// would change.
func tryPort(p int) (func(), error) {
	dir := lockDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("portreserve: the lock directory: %w", err)
	}
	path := filepath.Join(dir, fmt.Sprintf("port-%d.lock", p))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("portreserve: open %s: %w", path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, nil
		}
		return nil, fmt.Errorf("portreserve: lock %s: %w", path, err)
	}
	release := sync.OnceFunc(func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	})
	l, err := net.Listen("tcp", loopback(p))
	if err != nil {
		release()
		if errors.Is(err, syscall.EADDRINUSE) {
			return nil, nil
		}
		return nil, fmt.Errorf("portreserve: check port %d: %w", p, err)
	}
	if err := l.Close(); err != nil {
		release()
		return nil, fmt.Errorf("portreserve: close the check on port %d: %w", p, err)
	}
	return release, nil
}

// lockDir holds one lock file per port, shared by every process of the
// user's on the host. It is a fixed path, not under TMPDIR or
// XDG_RUNTIME_DIR, which differ between the sessions and proofs of one host
// and would keep them from seeing each other's locks; it is the user's own,
// so a directory another user made first cannot refuse every reservation.
func lockDir() string {
	return filepath.Join("/tmp", fmt.Sprintf("orkstack-test-ports-%d", os.Getuid()))
}

// ephemeralRange is the range the kernel picks a `:0` port from: Linux's
// setting, or, where there is none, the IANA dynamic range that macOS and the
// BSDs use.
func ephemeralRange() (lo, hi int, err error) {
	b, err := os.ReadFile(rangeFile)
	if errors.Is(err, os.ErrNotExist) {
		return 49152, 65535, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("portreserve: %w", err)
	}
	lo, hi, err = parseRange(string(b))
	if err != nil {
		return 0, 0, fmt.Errorf("portreserve: %s: %w", rangeFile, err)
	}
	return lo, hi, nil
}

// parseRange reads ip_local_port_range's two numbers.
func parseRange(s string) (lo, hi int, err error) {
	f := strings.Fields(s)
	if len(f) != 2 {
		return 0, 0, fmt.Errorf("%q is not two ports", s)
	}
	if lo, err = strconv.Atoi(f[0]); err != nil {
		return 0, 0, fmt.Errorf("%q: %w", s, err)
	}
	if hi, err = strconv.Atoi(f[1]); err != nil {
		return 0, 0, fmt.Errorf("%q: %w", s, err)
	}
	if lo < 1 || hi > 65535 || lo > hi {
		return 0, 0, fmt.Errorf("%q is not a port range", s)
	}
	return lo, hi, nil
}

// candidates are the ports from Floor up that lie outside lo-hi, ascending.
func candidates(lo, hi int) []int {
	var ports []int
	for p := Floor; p <= 65535; p++ {
		if p < lo || p > hi {
			ports = append(ports, p)
		}
	}
	return ports
}
