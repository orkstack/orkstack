package main

import (
	"regexp"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
)

// changelog section parsing for the proto gate's BREAKING-entry check
// (design PROTO-BREAKING point 1). The parser must not depend on blank lines
// or heading layout: a version heading is any Markdown heading whose text
// carries [Unreleased] or a vMAJOR.MINOR.PATCH (with or without brackets, a
// date, trailing hashes or leading spaces).

type changelogSection struct {
	Heading    string
	Unreleased bool
	Version    dist.Version
	HasVersion bool
	Lines      []string
}

var changelogVersionRE = regexp.MustCompile(`\bv?([0-9]+\.[0-9]+\.[0-9]+)\b`)
var markdownHeadingRE = regexp.MustCompile(`^\s{0,3}#{1,6}\s+(.*?)\s*#*\s*$`)

// markdownFence tracks a CommonMark fenced code block: an opening fence is up
// to three leading spaces then at least three backticks or tildes (a backtick
// opening's info string cannot contain another backtick); a closing fence is
// up to three leading spaces, the same character, at least the opening run's
// length, and only spaces or tabs after. Tilde and backtick fences both hide
// headings and entries from the changelog parser.
type markdownFence struct {
	open   bool
	char   byte
	length int
}

// consume advances f by line and reports whether line is a fence delimiter.
func (f *markdownFence) consume(line string) bool {
	indent := 0
	for indent < len(line) && line[indent] == ' ' {
		indent++
	}
	if indent > 3 {
		return false
	}
	rest := line[indent:]
	if f.open {
		if len(rest) < f.length || rest[0] != f.char {
			return false
		}
		n := 0
		for n < len(rest) && rest[n] == f.char {
			n++
		}
		if n < f.length {
			return false
		}
		for i := n; i < len(rest); i++ {
			if rest[i] != ' ' && rest[i] != '\t' {
				return false
			}
		}
		*f = markdownFence{}
		return true
	}
	if len(rest) < 3 || (rest[0] != '`' && rest[0] != '~') {
		return false
	}
	ch := rest[0]
	n := 0
	for n < len(rest) && rest[n] == ch {
		n++
	}
	if n < 3 {
		return false
	}
	if ch == '`' && strings.IndexByte(rest[n:], '`') >= 0 {
		return false
	}
	f.open, f.char, f.length = true, ch, n
	return true
}

// changelogSections parses CHANGELOG.md's version sections. Fenced code
// blocks (backtick or tilde) are ignored for headings and entries.
func changelogSections(doc string) []changelogSection {
	var sections []changelogSection
	var cur *changelogSection
	var fence markdownFence
	for _, line := range strings.Split(doc, "\n") {
		if fence.consume(line) {
			if cur != nil {
				cur.Lines = append(cur.Lines, line)
			}
			continue
		}
		if !fence.open {
			if m := markdownHeadingRE.FindStringSubmatch(line); m != nil {
				heading := strings.TrimSpace(m[1])
				lower := strings.ToLower(heading)
				isUnreleased := strings.Contains(lower, "unreleased")
				vm := changelogVersionRE.FindStringSubmatch(heading)
				if isUnreleased || vm != nil {
					if cur != nil {
						sections = append(sections, *cur)
					}
					cur = &changelogSection{Heading: heading}
					if isUnreleased {
						cur.Unreleased = true
					} else {
						v, err := dist.ParseVersion("v" + vm[1])
						if err == nil {
							cur.Version, cur.HasVersion = v, true
						}
						if !cur.HasVersion {
							continue
						}
					}
					continue
				}
			}
		}
		if cur != nil {
			cur.Lines = append(cur.Lines, line)
		}
	}
	if cur != nil {
		sections = append(sections, *cur)
	}
	return sections
}

// backtickedSpans returns every text between paired backticks on a line.
func backtickedSpans(line string) []string {
	var out []string
	for {
		i := strings.IndexByte(line, '`')
		if i < 0 {
			return out
		}
		line = line[i+1:]
		j := strings.IndexByte(line, '`')
		if j < 0 {
			return out
		}
		out = append(out, line[:j])
		line = line[j+1:]
	}
}

// changelogHasBreakingName reports whether doc has, in [Unreleased] or a
// version section newer than newerThan, a **BREAKING** line with fullName in
// backticks. A plain occurrence of the name, or a backticked name on a
// line that is not BREAKING, does not match.
func changelogHasBreakingName(doc, fullName string, newerThan dist.Version) bool {
	for _, sec := range changelogSections(doc) {
		if !sec.Unreleased {
			if !sec.HasVersion || compareVersions(sec.Version, newerThan) <= 0 {
				continue
			}
		}
		var fence markdownFence
		for _, line := range sec.Lines {
			if fence.consume(line) {
				continue
			}
			if fence.open || !strings.Contains(line, "**BREAKING**") {
				continue
			}
			for _, span := range backtickedSpans(line) {
				if span == fullName {
					return true
				}
			}
		}
	}
	return false
}
