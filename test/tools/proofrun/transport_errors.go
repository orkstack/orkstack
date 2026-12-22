package main

import (
	"fmt"
	"os"
	"strings"
)

// transportSections is scripts/transport-errors.txt parsed into its three
// sections: refusals (which win), git/curl/ssh transport phrases, and the Go
// client's transport phrases. Every phrase is a fixed string compared
// case-insensitively as a substring.
type transportSections struct {
	Refusals []string
	Git      []string
	Go       []string
}

// parseTransportErrors reads the three-section list. A non-comment,
// non-blank line before any section heading is an error.
func parseTransportErrors(data []byte) (transportSections, error) {
	var s transportSections
	sec := ""
	for i, raw := range strings.Split(string(data), "\n") {
		n := i + 1
		line := strings.TrimSuffix(raw, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			label := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "#")))
			switch {
			case strings.HasPrefix(label, "refusal"):
				sec = "refusals"
			case strings.HasPrefix(label, "git"):
				sec = "git"
			case strings.HasPrefix(label, "go"):
				sec = "go"
			}
			continue
		}
		switch sec {
		case "refusals":
			s.Refusals = append(s.Refusals, line)
		case "git":
			s.Git = append(s.Git, line)
		case "go":
			s.Go = append(s.Go, line)
		default:
			return transportSections{}, fmt.Errorf("line %d: phrase %q precedes a section heading", n, line)
		}
	}
	if len(s.Refusals) == 0 || len(s.Git) == 0 || len(s.Go) == 0 {
		return transportSections{}, fmt.Errorf("transport-errors.txt: want refusals, git transport and Go transport sections, got %d/%d/%d phrases", len(s.Refusals), len(s.Git), len(s.Go))
	}
	return s, nil
}

func readTransportErrors(path string) (transportSections, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return transportSections{}, err
	}
	s, err := parseTransportErrors(b)
	if err != nil {
		return transportSections{}, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// transportMatch classifies text from a git or go network command: a refusal
// wins over any transport phrase; else any transport phrase is a missing
// prerequisite (77); else it is unclassified (1).
type transportMatch int

const (
	transportUnclassified transportMatch = iota
	transportRefused
	transportOffline
)

func (m transportMatch) String() string {
	switch m {
	case transportRefused:
		return "refused"
	case transportOffline:
		return "offline"
	default:
		return "unclassified"
	}
}

// foldForMatch lower-cases ASCII and Unicode letters, and also folds through
// the upper case mapping so an input gives one answer whether it is
// upper-cased or lower-cased (case-insensitive).
func containsCaseInsensitive(haystack, needle string) bool {
	n := strings.ToLower(needle)
	if strings.Contains(strings.ToLower(haystack), n) {
		return true
	}
	// Unicode upper casing can expand a rune (ß -> SS); checking the upper
	// mapping's lower form makes upper- and lower-cased inputs agree.
	return strings.Contains(strings.ToLower(strings.ToUpper(haystack)), n)
}

// matchTransportError applies refusal-first, then every transport phrase.
func matchTransportError(text string, s transportSections) transportMatch {
	for _, p := range s.Refusals {
		if containsCaseInsensitive(text, p) {
			return transportRefused
		}
	}
	for _, p := range s.Git {
		if containsCaseInsensitive(text, p) {
			return transportOffline
		}
	}
	for _, p := range s.Go {
		if containsCaseInsensitive(text, p) {
			return transportOffline
		}
	}
	return transportUnclassified
}

// matchTransportErrorFile classifies text against scripts/transport-errors.txt.
func matchTransportErrorFile(text, path string) (transportMatch, error) {
	s, err := readTransportErrors(path)
	if err != nil {
		return transportUnclassified, err
	}
	return matchTransportError(text, s), nil
}
