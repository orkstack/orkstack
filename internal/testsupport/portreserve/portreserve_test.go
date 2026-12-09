package portreserve

import (
	"net"
	"runtime"
	"strconv"
	"testing"
)

// port is addr's port number.
func port(t *testing.T, addr string) int {
	t.Helper()
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("%q is not an address: %v", addr, err)
	}
	n, err := strconv.Atoi(p)
	if err != nil {
		t.Fatalf("%q has no port number: %v", addr, err)
	}
	return n
}

// TestAddr_NoZeroBindCanTakeIt is the race that failed the event-source chaos
// test (CI run 48317374660): a port was found free on :0 and closed, and the
// next :0 bind, another engine's admin listener, was handed it before the
// engine it was meant for bound it. The kernel hands a :0 bind only ports of
// its ephemeral range, and a reserved port lies outside it, so no :0 bind can
// be handed one. It is loopback, and bindable: the process a test hands it to
// can listen on it.
func TestAddr_NoZeroBindCanTakeIt(t *testing.T) {
	lo, hi, err := ephemeralRange()
	if err != nil {
		t.Fatalf("the ephemeral range: %v", err)
	}
	addr := Addr(t)
	host, _, _ := net.SplitHostPort(addr)
	if host != "127.0.0.1" {
		t.Errorf("reserved %s, want a 127.0.0.1 address", addr)
	}
	if p := port(t, addr); p >= lo && p <= hi {
		t.Errorf("reserved port %d is inside the kernel's ephemeral range %d-%d, where a :0 bind can take it", p, lo, hi)
	} else if p < Floor {
		t.Errorf("reserved port %d is below %d, among the suites' fixed ports", p, Floor)
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen on the reserved %s: %v", addr, err)
	}
	_ = l.Close()
}

// TestReserve_HeldUntilReleased: while one reservation stands no other is
// handed its port, as another test process's would not be (each takes the
// port's lock on a file description of its own), and once it is released the
// port can be reserved again.
func TestReserve_HeldUntilReleased(t *testing.T) {
	addr, release, err := Reserve()
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	held := port(t, addr)
	if again, err := tryPort(held); err != nil || again != nil {
		if again != nil {
			again()
		}
		t.Fatalf("port %d reserved again while held (err %v)", held, err)
	}
	release()
	again, err := tryPort(held)
	if err != nil || again == nil {
		t.Fatalf("port %d could not be reserved after its release: %v", held, err)
	}
	again()
	release() // a second release is harmless
}

// TestReserve_SkipsAPortAnotherProcessHolds: a port something listens on is
// never handed out, even with its lock free.
func TestReserve_SkipsAPortAnotherProcessHolds(t *testing.T) {
	addr, release, err := Reserve()
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	p := port(t, addr)
	release()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen on %s: %v", addr, err)
	}
	defer l.Close()
	if got, err := tryPort(p); err != nil || got != nil {
		if got != nil {
			got()
		}
		t.Fatalf("port %d, which a listener holds, was reserved (err %v)", p, err)
	}
}

// TestPort_HeldForTheProcess: a port Port reserved stays reserved, and Port
// keeps a reference to it, without which a collection would close its lock
// file.
func TestPort_HeldForTheProcess(t *testing.T) {
	p, err := Port()
	if err != nil {
		t.Fatalf("port: %v", err)
	}
	lo, hi, err := ephemeralRange()
	if err != nil {
		t.Fatalf("the ephemeral range: %v", err)
	}
	if p >= lo && p <= hi {
		t.Errorf("port %d is inside the ephemeral range %d-%d", p, lo, hi)
	}
	held.Lock()
	kept := len(held.releases)
	held.Unlock()
	if kept == 0 {
		t.Fatal("Port kept no reference to its reservation: a collection would close its lock file")
	}
	runtime.GC()
	if again, err := tryPort(p); err != nil || again != nil {
		if again != nil {
			again()
		}
		t.Fatalf("port %d reserved again after a collection (err %v)", p, err)
	}
}

func TestParseRange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		in     string
		lo, hi int
		ok     bool
	}{
		{"linux default", "32768\t60999\n", 32768, 60999, true},
		{"spaces", " 1024   65535 ", 1024, 65535, true},
		{"one field", "32768\n", 0, 0, false},
		{"three fields", "1 2 3", 0, 0, false},
		{"not a number", "a 60999", 0, 0, false},
		{"reversed", "60999 32768", 0, 0, false},
		{"zero", "0 60999", 0, 0, false},
		{"above 65535", "32768 65536", 0, 0, false},
		{"empty", "", 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lo, hi, err := parseRange(tc.in)
			if (err == nil) != tc.ok {
				t.Fatalf("parseRange(%q) err = %v, want ok %v", tc.in, err, tc.ok)
			}
			if tc.ok && (lo != tc.lo || hi != tc.hi) {
				t.Errorf("parseRange(%q) = %d-%d, want %d-%d", tc.in, lo, hi, tc.lo, tc.hi)
			}
		})
	}
}

func TestCandidates(t *testing.T) {
	for _, tc := range []struct {
		name        string
		lo, hi      int
		first, last int
		count       int
	}{
		{"linux default", 32768, 60999, Floor, 65535, (32768 - Floor) + (65535 - 60999)},
		{"range to the top", 32768, 65535, Floor, 32767, 32768 - Floor},
		{"range from the floor", Floor, 60999, 61000, 65535, 65535 - 60999},
		{"everything ephemeral", 1024, 65535, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := candidates(tc.lo, tc.hi)
			if tc.count == 0 {
				if len(got) != 0 {
					t.Fatalf("candidates(%d, %d) has %d ports, want none", tc.lo, tc.hi, len(got))
				}
				return
			}
			if len(got) != tc.count || got[0] != tc.first || got[len(got)-1] != tc.last {
				t.Fatalf("candidates(%d, %d): %d ports, want %d ports %d..%d",
					tc.lo, tc.hi, len(got), tc.count, tc.first, tc.last)
			}
			for _, p := range got {
				if p >= tc.lo && p <= tc.hi {
					t.Fatalf("candidate %d is inside the ephemeral range %d-%d", p, tc.lo, tc.hi)
				}
			}
		})
	}
}

func FuzzParseRange(f *testing.F) {
	for _, s := range []string{"32768\t60999\n", " 1024   65535 ", "32768\n", "1 2 3", "a 60999", "60999 32768", "0 1", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		lo, hi, err := parseRange(s)
		if err != nil {
			return
		}
		if lo < 1 || hi > 65535 || lo > hi {
			t.Fatalf("parseRange(%q) = %d-%d, not a port range", s, lo, hi)
		}
	})
}
