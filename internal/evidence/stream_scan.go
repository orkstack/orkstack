package evidence

import (
	"bytes"
	"strconv"
	"strings"
)

// lineScan reads the few fields of an archive line a stream check needs (its
// kind, an event's number and type, a gap's range) from the line's bytes as
// they pass, holding a few dozen bytes whatever the line's length: a line
// can be as large as an archive body may be, and one that large is never held
// whole. It is a scanner of JSON's structure, not a validator of it: the
// body's hash is what vouches for its bytes, and a line small enough to hold
// is parsed whole (streamCheck.take).
type lineScan struct {
	depth     int
	obj       [3]bool
	expectKey [3]bool
	key       [3]string
	inStr     bool
	esc       bool
	strKey    bool
	target    scanTarget
	num       bool // a number of the target is being read
	overflow  bool // the captured text outgrew buf
	quoted    bool // the captured value is a string
	seen      [8]bool
	done      bool // the line's one top-level value has closed
	buf       []byte
	rec       archiveRecord
}

type scanTarget uint8

const (
	targetNone scanTarget = iota
	targetKind
	targetSequence
	targetType
	targetFirst
	targetLast
)

// scanCapture is the most a key or a captured value may be: every one a
// stream check reads is shorter, and a longer one is not what it looks for.
const scanCapture = 64

// archiveRecord is what a stream check reads of one archive line.
type archiveRecord struct {
	kind        string
	sequence    int64
	eventType   string
	first, last int64
	bad         bool // a field it needed was not a number it could read
}

func (s *lineScan) valueTarget() scanTarget {
	switch {
	case s.depth == 1 && s.obj[1] && s.key[1] == "kind":
		return targetKind
	case s.depth == 2 && s.obj[2] && s.key[1] == "event":
		switch s.key[2] {
		case "sequence":
			return targetSequence
		case "type":
			return targetType
		}
	case s.depth == 2 && s.obj[2] && s.key[1] == "gap":
		switch s.key[2] {
		case "first":
			return targetFirst
		case "last":
			return targetLast
		}
	}
	return targetNone
}

func (s *lineScan) finishNumber() {
	if !s.num {
		return
	}
	s.num = false
	s.assign()
}

// assign stores the captured text as the target's value.
func (s *lineScan) assign() {
	text := string(s.buf)
	over := s.overflow
	s.overflow = false
	if s.seen[s.target] {
		s.rec.bad = true
	}
	s.seen[s.target] = true
	// The event's sequence is a string and the gap's bounds are numbers, as
	// the whole-line parse reads them.
	if s.quoted != (s.target == targetSequence || s.target == targetKind || s.target == targetType) {
		s.rec.bad = true
	}
	switch s.target {
	case targetKind:
		s.rec.kind = text
	case targetType:
		s.rec.eventType = text
	case targetSequence, targetFirst, targetLast:
		n, err := strconv.ParseInt(text, 10, 64)
		// JSON writes no leading zero, and a number the whole-line parse
		// refuses is not one this reads.
		if err != nil || over || !jsonInteger(text) {
			s.rec.bad = true
			return
		}
		switch s.target {
		case targetSequence:
			s.rec.sequence = n
		case targetFirst:
			s.rec.first = n
		default:
			s.rec.last = n
		}
	}
	s.target = targetNone
}

func (s *lineScan) write(p []byte) {
	for i := 0; i < len(p); i++ {
		c := p[i]
		if s.inStr {
			if s.esc {
				s.esc = false
				s.capture('\\')
				s.capture(c)
				continue
			}
			if !s.strKey && s.target == targetNone {
				// Skipped text: jump to the next quote or backslash.
				j := bytes.IndexAny(p[i:], "\"\\")
				if j < 0 {
					return
				}
				i += j
				c = p[i]
			}
			switch c {
			case '\\':
				s.esc = true
				if s.strKey || s.target != targetNone {
					// An escape in a name or a value read is spelled the
					// way the engine never writes it, and means what a
					// lenient parser decodes it to.
					s.rec.bad = true
				}
			case '"':
				s.inStr = false
				switch {
				case s.strKey:
					if d := s.depth; d >= 1 && d <= 2 {
						if s.overflow {
							s.key[d] = "?"
						} else {
							s.key[d] = string(s.buf)
						}
					}
					s.overflow = false
				case s.target != targetNone:
					s.assign()
				}
			default:
				s.capture(c)
			}
			continue
		}
		if s.num {
			if c >= '0' && c <= '9' || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E' {
				s.capture(c)
				continue
			}
			s.finishNumber()
		}
		if s.done {
			if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
				s.rec.bad = true
			}
			continue
		}
		switch c {
		case '{', '[':
			if s.depth < 3 {
				s.depth++
				if s.depth <= 2 {
					s.obj[s.depth], s.expectKey[s.depth], s.key[s.depth] = c == '{', c == '{', ""
				}
			} else {
				s.depth++
			}
		case '}', ']':
			if s.depth > 0 {
				s.depth--
				s.done = s.depth == 0
			} else {
				s.rec.bad = true
			}
		case ',':
			if d := s.depth; d >= 1 && d <= 2 && s.obj[d] {
				s.expectKey[d], s.key[d] = true, ""
			}
		case ':':
			if d := s.depth; d >= 1 && d <= 2 && s.obj[d] {
				s.expectKey[d] = false
			}
		case '"':
			s.inStr, s.overflow, s.buf = true, false, s.buf[:0]
			d := s.depth
			s.strKey = d >= 1 && d <= 2 && s.obj[d] && s.expectKey[d]
			s.target, s.quoted = targetNone, true
			if !s.strKey {
				s.target = s.valueTarget()
			}
		case '+':
			// A value that starts with a plus is no JSON number.
			if s.valueTarget() != targetNone {
				s.rec.bad = true
			}
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			if t := s.valueTarget(); t != targetNone {
				s.target, s.num, s.overflow, s.quoted, s.buf = t, true, false, false, append(s.buf[:0], c)
			}
		}
	}
}

func (s *lineScan) capture(c byte) {
	if !s.strKey && s.target == targetNone && !s.num {
		return
	}
	if len(s.buf) >= scanCapture {
		s.overflow = true
		return
	}
	s.buf = append(s.buf, c)
}

// finish returns what the line held.
func (s *lineScan) finish() archiveRecord {
	s.finishNumber()
	return s.rec
}

// jsonInteger reports text as JSON's grammar writes an integer, -?(0|[1-9][0-9]*):
// ParseInt also reads a leading plus and a leading zero, which the whole-line
// parse refuses.
func jsonInteger(text string) bool {
	digits := strings.TrimPrefix(text, "-")
	if digits == "" || (len(digits) > 1 && digits[0] == '0') {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	return true
}
