package evidence

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

// feed writes head, then n bytes of filler in 1 MiB steps, then tail, to a
// stream check as separate writes, and returns what the check found and the
// most memory it held for the line.
func feed(c *streamCheck, head string, n int, tail string) (peak int) {
	step := func(p []byte) {
		_, _ = c.Write(p)
		peak = max(peak, cap(c.line))
	}
	step([]byte(head))
	filler := []byte(strings.Repeat("a", 1<<20))
	for ; n >= len(filler); n -= len(filler) {
		step(filler)
	}
	step(filler[:n])
	step([]byte(tail))
	return peak
}

// An event line bigger than the old 64 MiB cap, and one past a gigabyte of
// nothing like it, is read as one event while the check holds only a bounded
// part of the line.
func TestStreamCheck_ALineAboveTheOldCapIsAcceptedWithBoundedMemory(t *testing.T) {
	// The keys are in the order a canonical encoding puts them: the large
	// value comes before the sequence.
	head := "{\"kind\":\"run\",\"run\":{\"id\":\"ork-1\"}}\n" +
		"{\"kind\":\"event\",\"event\":{\"message\":\""
	tail := "\",\"runId\":\"ork-1\",\"sequence\":\"1\",\"type\":\"EVENT_TYPE_TASK_LOG\"}}\n"
	c := newStreamCheck(&Manifest{}, "")
	peak := feed(c, head, 70<<20, tail)
	if failure := c.end(); failure != nil {
		t.Fatalf("a 70 MiB event line: %+v", failure)
	}
	if c.last != 1 {
		t.Fatalf("the stream reached %d, want 1: the event's number was not read", c.last)
	}
	if peak > 4<<20 {
		t.Fatalf("the check held %d bytes of one line; it must hold a bounded part", peak)
	}
}

// A line past what an archive body can hold is refused, as before.
func TestStreamCheck_ALineAboveTheArchiveCeilingIsRefused(t *testing.T) {
	c := newStreamCheck(&Manifest{}, "")
	feed(c, "{\"kind\":\"run\",\"run\":{\"id\":\"ork-1\"}}\n{\"kind\":\"event\",\"event\":{\"message\":\"",
		int(artifacts.MaxArchiveBodyBytes)+1, "\"}}\n")
	if failure := c.end(); failure == nil || failure.Reason != FailureBadStream {
		t.Fatalf("a line over the archive ceiling: %+v, want %s", failure, FailureBadStream)
	}
}

// The read of a big line gives the same numbers as the parse of a small one:
// gaps and events, whatever order the keys are in.
func TestStreamCheck_ABigLineIsReadLikeASmallOne(t *testing.T) {
	big := strings.Repeat("x", 3<<20) // past the size a line is parsed whole at
	lines := []struct {
		line string
		last int64
	}{
		{"{\"kind\":\"event\",\"event\":{\"data\":{\"v\":\"" + big + "\"},\"runId\":\"r\",\"sequence\":\"1\",\"type\":\"EVENT_TYPE_TASK_LOG\"}}", 1},
		{"{\"event\":{\"sequence\":\"1\",\"message\":\"" + big + "\",\"type\":\"EVENT_TYPE_TASK_LOG\"},\"kind\":\"event\"}", 1},
		{"{\"kind\":\"gap\",\"gap\":{\"first\":1,\"last\":9,\"reason\":\"" + big + "\"}}", 9},
		{"{\"kind\":\"event\",\"event\":{\"nested\":{\"sequence\":\"7\",\"list\":[1,\"a\\\"b\",{\"sequence\":\"8\"}]},\"message\":\"" + big + "\",\"sequence\":\"1\"}}", 1},
	}
	for i, tc := range lines {
		c := newStreamCheck(&Manifest{}, "")
		_, _ = c.Write([]byte("{\"kind\":\"run\",\"run\":{}}\n"))
		_, _ = c.Write([]byte(tc.line + "\n"))
		if failure := c.end(); failure != nil || c.last != tc.last {
			t.Errorf("line %d: failure %+v, reached %d, want %d", i, failure, c.last, tc.last)
		}
	}
}

// The cap a line is held to is the ceiling an archive body is read back under.
func TestStreamCheck_TheLineCapIsTheArchiveCeiling(t *testing.T) {
	if int64(maxStreamLine) != artifacts.MaxArchiveBodyBytes {
		t.Fatalf("maxStreamLine = %d, the archive ceiling is %d", maxStreamLine, artifacts.MaxArchiveBodyBytes)
	}
}

// FuzzLineScan: for a line that parses whole (and holds no escape), what the
// scan reads of it is what the parse reads, however its bytes arrive.
func FuzzLineScan(f *testing.F) {
	for _, line := range []string{
		`{"kind":"run","run":{"id":"ork-1"}}`,
		`{"kind":"event","event":{"runId":"r","sequence":"7","type":"EVENT_TYPE_RUN_RESUMED"}}`,
		`{"event":{"data":{"sequence":"9","a":[1,{"sequence":"3"}]},"sequence":"4","type":"T"},"kind":"event"}`,
		`{"kind":"gap","gap":{"first":3,"last":9,"reason":"lost"}}`,
		`{"kind":"loss","loss":"a sentence"}`,
		`{"kind":"event","event":{"sequence":"1","message":"a,b:c{d}[e]\"f"}}`,
		`{}`, `[]`, `{"kind":null}`, `{"kind":"event","event":null}`,
	} {
		f.Add(line, uint8(1))
		f.Add(line, uint8(200))
	}
	f.Fuzz(func(t *testing.T, line string, chunk uint8) {
		if strings.ContainsRune(line, '\\') {
			return
		}
		want, ok := parseRecord([]byte(line))
		if !ok {
			return
		}
		s := &lineScan{}
		for at := 0; at < len(line); at += int(chunk) + 1 {
			s.write([]byte(line[at:min(at+int(chunk)+1, len(line))]))
		}
		if got := s.finish(); got != want {
			t.Fatalf("%q: scanned %+v, parsed %+v", line, got, want)
		}
	})
}

// What the whole-line parse refuses, the scan refuses too: a line the check
// reads one way and a lenient parser another is how a tiling lie would hide
// in a line too large to parse whole.
func TestLineScan_RefusesWhatTheWholeLineParseRefuses(t *testing.T) {
	for name, line := range map[string]string{
		"a duplicate name":            `{"kind":"event","event":{"sequence":"5","sequence":"9"}}`,
		"a duplicate kind":            `{"kind":"event","kind":"gap","event":{"sequence":"1"}}`,
		"an escaped name":             `{"kind":"event","event":{"sequence":"5","\u0073equence":"9"}}`,
		"an escaped value":            `{"kind":"ev\u0065nt","event":{"sequence":"1"}}`,
		"a quoted gap bound":          `{"kind":"gap","gap":{"first":"5","last":9}}`,
		"a bare event number":         `{"kind":"event","event":{"sequence":5}}`,
		"a leading zero in a bound":   `{"kind":"gap","gap":{"first":01,"last":9}}`,
		"a plus sign in a string":     `{"kind":"event","event":{"sequence":"+1"}}`,
		"a plus sign in a bound":      `{"kind":"gap","gap":{"first":+5,"last":9}}`,
		"a negative leading zero":     `{"kind":"event","event":{"sequence":"-01"}}`,
		"a leading zero in a number":  `{"kind":"event","event":{"sequence":"01"}}`,
		"another value on the line":   `{"kind":"event","event":{"sequence":"1"}}{"kind":"run"}`,
		"a closing bracket after":     `{"kind":"event","event":{"sequence":"1"}}}`,
		"text after the line's value": `{"kind":"event","event":{"sequence":"1"}} x`,
	} {
		s := &lineScan{}
		s.write([]byte(line))
		if got := s.finish(); !got.bad {
			t.Errorf("%s: scanned %+v from %q, want it refused", name, got, line)
		}
	}
}
