package tzdb

import (
	"os"
	"testing"
	"time"
)

func init() { Pin() }

// TestPin_EveryLookupReadsThePinnedDatabase: ZONEINFO names the toolchain's
// database, and a zone loaded by name has its transitions. America/Havana
// falls back on 2026-11-01 (tz 2026c, go1.27.4's), which a host with an
// older database does not know: a toolchain whose data lacks it fails here,
// by name, before any test that relies on it.
func TestPin_EveryLookupReadsThePinnedDatabase(t *testing.T) {
	if got := os.Getenv("ZONEINFO"); got != Path() {
		t.Fatalf("ZONEINFO = %q, want %q", got, Path())
	}
	havana, err := time.LoadLocation("America/Havana")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		at     string
		offset int
	}{{"2026-10-31T12:00:00Z", -4 * 3600}, {"2026-11-02T12:00:00Z", -5 * 3600}} {
		at, _ := time.Parse(time.RFC3339, c.at)
		if _, off := at.In(havana).Zone(); off != c.offset {
			t.Errorf("America/Havana at %s is UTC%+d s, want %+d s", c.at, off, c.offset)
		}
	}
}
