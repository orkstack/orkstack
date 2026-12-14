package dsl

import (
	"fmt"
	"strings"
	"testing"
)

// FuzzScanFormat states the property printf's charge rests on: whatever the
// format, what Sprintf builds from string arguments never exceeds what
// scanFormat and the arguments' sizes charge for it.
func FuzzScanFormat(f *testing.F) {
	for _, seed := range []string{"%s", "%[1]s%[1]s", "%y%09999999d", "%*d", "%.9999999f", "%%", "%[", "%5.2f|%q", "plain"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, format string) {
		if len(format) > 48 {
			return
		}
		args := []any{"abc", 7, strings.Repeat("é", 5), 1e308, -1e308, complex(-1e308, -1e308), int64(-1 << 63)}
		verbs, widths := scanFormat(format)
		var largest, sum int64
		b := NewRenderBudget()
		for _, a := range args {
			n := b.ValueBytes(a)
			sum += n
			largest = max(largest, n)
		}
		charge := int64(len(format)) + widths + sum + verbs*largest
		// A width of 1e7 or more would make Sprintf allocate that much for
		// each verb; the charge must already refuse it, so it is not run.
		if charge > MaxRenderWorkBytes {
			return
		}
		if got := int64(len(fmt.Sprintf(format, args...))); got > charge {
			t.Fatalf("Sprintf(%q) built %d bytes, charged %d", format, got, charge)
		}
	})
}
