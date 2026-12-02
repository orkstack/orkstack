package api

import (
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/pkg/logstream"
)

// A chunk read for one stream keeps that stream's lines and the Orker's own,
// and counts what the Orker says it dropped of that stream only.
func TestStreamOf_OneStreamAndTheOrkersLines(t *testing.T) {
	chunk := strings.Join([]string{
		logstream.StdoutMarker + "out one",
		logstream.StderrMarker + "err one",
		"[ork] instance started",
		"[ork] 120 bytes of stderr were dropped",
		"[ork] 7 bytes of stdout were dropped",
		logstream.StdoutMarker + "out two",
	}, "\n") + "\n"
	out, dropped := streamOf([]byte(chunk), false)
	if string(out) != "out one\n[ork] instance started\n[ork] 120 bytes of stderr were dropped\n[ork] 7 bytes of stdout were dropped\nout two\n" || dropped != 7 {
		t.Fatalf("stdout: %q, dropped %d", out, dropped)
	}
	out, dropped = streamOf([]byte(chunk), true)
	if !strings.HasPrefix(string(out), "err one\n[ork] instance started\n") || strings.Contains(string(out), "out one") || dropped != 120 {
		t.Fatalf("stderr: %q, dropped %d", out, dropped)
	}
}

// The note a reader counts is the one the Orker's log window writes.
func TestDroppedNote_IsTheWindowsLine(t *testing.T) {
	var lines []string
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	w := &sourcehost.LogWindow{PerHour: 10, Setting: "x", Write: func(l string) { lines = append(lines, l) }, Now: func() time.Time { return now }}
	// Past the head, then over the hour's bytes, then the window closes.
	w.Line(logstream.StderrMarker + strings.Repeat("a", 1<<20))
	w.Line(logstream.StderrMarker + "dropped one")
	w.Line(logstream.StderrMarker + "dropped two")
	w.Close()
	var counted int64
	for _, l := range lines {
		_, n := streamOf([]byte(l+"\n"), true)
		counted += n
	}
	if counted == 0 {
		t.Fatalf("none of the window's notes was read as dropped bytes: %q", lines[1:])
	}
}
