// Package tzdb pins the IANA time zone database a test process reads, so a
// test that loads a real zone by name sees the same transitions on every
// host.
//
// time.LoadLocation reads the host's own database (/usr/share/zoneinfo) before
// anything a binary links in: time/tzdata is consulted only when the host has
// none. A test that asserts a zone's transitions therefore passed or failed
// with the host's tzdata package. One did: the CI runner's database had no
// 2026-11-01 fall-back for America/Havana while the development host's had
// (internal/api's TestGetStatsSeries_BucketsFollowTheZonesWallClock, proof
// 46796636813). The established way to choose a database is time's own
// ZONEINFO variable, which it reads before the host's. Pin points it at the
// database the Go toolchain go.mod pins ships, lib/time/zoneinfo.zip under
// its GOROOT (the data time/tzdata embeds in the same release), for this
// process and every process it starts.
//
// The toolchain's tz release is asserted by name, not by checksum:
// TestPin_EveryLookupReadsThePinnedDatabase holds a transition only a recent
// release has, so a toolchain whose data lacks it fails that one test.
//
// What the product does is unchanged: it reads the zone database of the host
// it runs on, or the one it links.
package tzdb

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// Path is the toolchain's zone database: lib/time/zoneinfo.zip under the
// GOROOT that built this test binary.
func Path() string {
	return filepath.Join(runtime.GOROOT(), "lib", "time", "zoneinfo.zip") //lint:ignore SA1019 a test binary is built without -trimpath, so it knows the toolchain that built it
}

// Pin points this process's time zone lookups, and those of every process
// it starts, at the toolchain's database. Call it from a test file's init,
// before any zone is loaded: time reads ZONEINFO once, at the first lookup by
// name. It panics when the database is missing, since every assertion that
// follows would read the host's instead.
func Pin() {
	path := Path()
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		panic(fmt.Sprintf("tzdb: the Go toolchain's zone database %q is not there (%v): a test of a zone's transitions would read the host's", path, err))
	}
	if err := os.Setenv("ZONEINFO", path); err != nil {
		panic(fmt.Sprintf("tzdb: set ZONEINFO: %v", err))
	}
}
