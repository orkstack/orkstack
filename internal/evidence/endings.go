package evidence

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Ending is one ending of a run that was resumed: how the run stood when it
// ended under this scope, and the member holding the archive body of it.
type Ending struct {
	// Scope is 0 for the run's first ending, else that of the resume it
	// followed: the sequence the stream goes on at after that resume.
	Scope uint64 `json:"scope"`
	// Path is run.jsonl for the run's newest ending, EndingPath(Scope) for an
	// earlier one.
	Path string `json:"path"`
	// RunStatus, Reason and RunFinishedAt are how the run ended then; empty
	// when the ending's body is not in the bundle.
	RunStatus     string    `json:"run_status,omitzero"`
	Reason        string    `json:"reason,omitzero"`
	RunFinishedAt time.Time `json:"run_finished_at,omitzero"`
}

// runPath is the member holding the body of a run's newest ending.
const runPath = "run.jsonl"

// EndingPath is the member of an earlier ending's archive body.
func EndingPath(scope uint64) string { return fmt.Sprintf("endings/%020d.jsonl", scope) }

// checkEndings holds a manifest's endings to what the engine writes: the first
// ending first, the newest last, each with its member.
func checkEndings(m *Manifest) error {
	if len(m.Endings) == 0 {
		return nil
	}
	listed := map[string]bool{}
	for _, member := range m.Members {
		listed[member.Path] = true
	}
	for i, e := range m.Endings {
		path := EndingPath(e.Scope)
		if i == len(m.Endings)-1 {
			path = runPath
		}
		switch {
		case len(m.Endings) == 1, (i == 0) != (e.Scope == 0), i > 0 && e.Scope <= m.Endings[i-1].Scope:
			return fmt.Errorf("evidence: MANIFEST.json endings are not the run's first and later ones, in order")
		case e.Path != path || !listed[path]:
			return fmt.Errorf("evidence: MANIFEST.json ending %d is not the member %s", e.Scope, path)
		}
	}
	return nil
}

// maxStreamLine bounds one line of an archive body as it is checked. A line
// holds one run or one event, and neither comes near it.
const maxStreamLine = 64 << 20

// streamCheck holds an archive body of a resumed run, as it is hashed, to the
// tiling of its event stream: every number from 1 to its last event is an
// event, is named by a gap line, or is skipped right before the number a resume
// made the stream go on at, and it reaches the ending it is of.
type streamCheck struct {
	scopes map[uint64]bool
	// reach is the number the stream must reach: the ending's own scope.
	reach   int64
	run     bool
	line    []byte
	last    int64
	failure *Failure
}

func newStreamCheck(m *Manifest, path string) *streamCheck {
	c := &streamCheck{scopes: map[uint64]bool{}, reach: 1}
	for _, e := range m.Endings {
		c.scopes[e.Scope] = e.Scope > 0
		if e.Path == path {
			c.reach = max(c.reach, int64(e.Scope))
		}
	}
	return c
}

// Write takes the body's bytes, a line at a time. It never fails: what it
// finds is a failure of the report.
func (c *streamCheck) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 && c.failure == nil {
		head, rest, ended := bytes.Cut(p, []byte("\n"))
		if len(c.line)+len(head) > maxStreamLine {
			c.fail(FailureBadStream, "", "a line above 64 MiB")
			break
		}
		c.line = append(c.line, head...)
		p = rest
		if ended {
			c.take(c.line)
			c.line = c.line[:0]
		}
	}
	return n, nil
}

// end checks what follows the last newline and returns what was found.
func (c *streamCheck) end() *Failure {
	if c.failure == nil {
		c.take(c.line)
	}
	switch {
	case c.failure != nil:
	case !c.run:
		c.fail(FailureBadStream, "", "no run line")
	case c.last < c.reach:
		c.fail(FailureEventSequence, strconv.FormatInt(c.reach, 10), strconv.FormatInt(c.last, 10))
	}
	return c.failure
}

func (c *streamCheck) fail(reason, want, got string) {
	c.failure, c.line = &Failure{Reason: reason, Want: want, Got: got}, nil
}

func (c *streamCheck) take(line []byte) {
	if len(bytes.TrimSpace(line)) == 0 {
		return
	}
	var record struct {
		Kind  string `json:"kind"`
		Event struct {
			Sequence int64  `json:"sequence,string"`
			Type     string `json:"type"`
		} `json:"event"`
		Gap struct {
			First int64 `json:"first"`
			Last  int64 `json:"last"`
		} `json:"gap"`
	}
	if err := json.Unmarshal(line, &record); err != nil {
		c.fail(FailureBadStream, "", "a line that is not an archive line")
		return
	}
	first, last := record.Event.Sequence, record.Event.Sequence
	switch record.Kind {
	case "run":
		c.run = true
		return
	case "loss":
		return // lossCheck holds them to the manifest
	case "gap":
		first, last = record.Gap.First, record.Gap.Last
		if first > c.last+1 && c.scopes[uint64(first)] {
			first = c.last + 1 // the event the stream went on at is the gap's
		}
	case "event":
		if first > c.last+1 && c.resumedAt(first, record.Event.Type) {
			first = c.last + 1
		}
	default:
		c.fail(FailureBadStream, "", fmt.Sprintf("a line of kind %q", record.Kind))
		return
	}
	if first != c.last+1 || last < first {
		c.fail(FailureEventSequence, strconv.FormatInt(c.last+1, 10), strconv.FormatInt(first, 10))
		return
	}
	c.last = last
}

// resumedAt reports whether a resume made the stream go on at this event: its
// RUN_RESUMED, or the end of a run whose resume could not go on.
func (c *streamCheck) resumedAt(sequence int64, eventType string) bool {
	if !c.scopes[uint64(sequence)] {
		return false
	}
	switch eventType {
	case "EVENT_TYPE_RUN_RESUMED", "EVENT_TYPE_RUN_FAILED", "EVENT_TYPE_RUN_CANCELED":
		return true
	}
	return false
}

// lossCheck holds an archive body's loss lines, as it is hashed, to the
// losses the manifest states of the ending it is: exactly those, in order.
type lossCheck struct {
	stated []string
	// found holds at most one loss line more than stated: enough to tell a
	// mismatch, and no more, whatever the body holds.
	found []string
	more  bool
	line  []byte
	bad   bool
}

func newLossCheck(m *Manifest, path string) *lossCheck {
	scope, named := uint64(0), len(m.Endings) == 0 && path == runPath
	for _, e := range m.Endings {
		if e.Path == path {
			scope, named = e.Scope, true
		}
	}
	c := &lossCheck{}
	for _, loss := range m.RecordLosses {
		if named && loss.Scope == scope {
			c.stated = append(c.stated, loss.Reason)
		}
	}
	return c
}

// Write takes the body's bytes; a line too long to be a loss line is skipped,
// never kept.
func (c *lossCheck) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		head, rest, ended := bytes.Cut(p, []byte("\n"))
		if len(c.line)+len(head) <= maxLossLine {
			c.line = append(c.line, head...)
		} else {
			c.bad, c.line = true, c.line[:0]
		}
		p = rest
		if ended {
			c.take()
		}
	}
	return n, nil
}

// maxLossLine bounds the line a loss check keeps: a loss line is one
// sentence, far below it.
const maxLossLine = 64 << 10

func (c *lossCheck) take() {
	line := c.line
	c.line = c.line[:0]
	if c.bad {
		c.bad = false
		return
	}
	if !bytes.Contains(line, []byte(`"loss"`)) {
		return
	}
	var record struct {
		Kind string `json:"kind"`
		Loss string `json:"loss"`
	}
	if json.Unmarshal(line, &record) != nil || record.Kind != "loss" {
		return
	}
	if len(c.found) > len(c.stated) {
		c.more = true
		return
	}
	c.found = append(c.found, record.Loss)
}

// end checks what follows the last newline and returns what was found.
func (c *lossCheck) end() *Failure {
	c.take()
	if !c.more && slices.Equal(c.found, c.stated) {
		return nil
	}
	got := strings.Join(c.found, "; ")
	if c.more {
		got += "; …"
	}
	return &Failure{Reason: FailureLossMismatch, Want: clip(strings.Join(c.stated, "; ")), Got: clip(got)}
}

// clip bounds a failure's text to what a report prints.
func clip(text string) string {
	const most = 1024
	if len(text) <= most {
		return text
	}
	return strings.ToValidUTF8(text[:most], "") + "…"
}
