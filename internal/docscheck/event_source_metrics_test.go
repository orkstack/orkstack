package docscheck

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The event-source instruments of the Orker and the engine, the engine's
// state gauges included (events/09 §2, §2.1), are each named in
// docs/DEPLOY.md, in its "Event-source metrics" section, and that section names none that neither creates: an instrument
// added to the code and left out of the reference is one an operator cannot
// find.
func TestDocs_EventSourceMetricsAreDocumented(t *testing.T) {
	root := repoRoot(t)
	inCode, attributes := eventSourceInstruments(t, root)
	if len(inCode) < 30 {
		t.Fatalf("read %d event-source instruments from the code; the reader has lost them", len(inCode))
	}
	if len(attributes) < 12 {
		t.Fatalf("read %d event-source attributes from the code; the reader has lost them", len(attributes))
	}
	doc, err := os.ReadFile(filepath.Join(root, "docs", "DEPLOY.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(doc), "\n### Event-source metrics\n")
	if !found {
		t.Fatal("docs/DEPLOY.md has no \"Event-source metrics\" section")
	}
	section, _, _ = strings.Cut(section, "\n### ")
	for _, n := range inCode {
		if !strings.Contains(section, "`"+n+"`") {
			t.Errorf("%s is created by an Orker or an engine and docs/DEPLOY.md's Event-source metrics does not name it", n)
		}
	}
	for _, m := range regexp.MustCompile("`(ork\\.(?:deployment\\.)?event_source\\.[a-z0-9_.]*[a-z0-9_])`").FindAllStringSubmatch(section, -1) {
		if !slices.Contains(inCode, m[1]) && !slices.Contains(attributes, m[1]) && !engineOwned[m[1]] {
			t.Errorf("docs/DEPLOY.md's Event-source metrics names %s, which neither an Orker nor an engine creates", m[1])
		}
	}
}

// engineOwned are the event-source instruments the engine creates, which that
// section may name beside the Orker's.
var engineOwned = map[string]bool{}

// TestDocs_WhatToWatchNamesInstrumentsThatExist: every event-source instrument
// docs/EVENT_SOURCES.md's "What to watch" tells an operator to look at is one
// an Orker or an engine creates, so the section cannot send anyone to a
// series that is never exported.
func TestDocs_WhatToWatchNamesInstrumentsThatExist(t *testing.T) {
	root := repoRoot(t)
	inCode, _ := eventSourceInstruments(t, root)
	doc, err := os.ReadFile(filepath.Join(root, "docs", "EVENT_SOURCES.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(doc), "\n## What to watch\n")
	if !found {
		t.Fatal(`docs/EVENT_SOURCES.md has no "What to watch" section`)
	}
	section, _, _ = strings.Cut(section, "\n## ")
	named := regexp.MustCompile("`(ork\\.(?:deployment\\.)?event_source\\.[a-z0-9_.]*[a-z0-9_])`").FindAllStringSubmatch(section, -1)
	if len(named) < 10 {
		t.Fatalf("read %d metric names from What to watch; the reader has lost them", len(named))
	}
	for _, m := range named {
		if !slices.Contains(inCode, m[1]) {
			t.Errorf("docs/EVENT_SOURCES.md's What to watch names %s, which neither an Orker nor an engine creates", m[1])
		}
	}
}

// eventSourceInstruments reads the event-source instruments and attributes
// the Orker and the engine create from internal/telemetry: a constant that is
// not an attribute's (AttrES*) names an instrument.
func eventSourceInstruments(t *testing.T, root string) (instruments, attributes []string) {
	t.Helper()
	name := regexp.MustCompile(`\b(?:[A-Z][A-Za-z]*Metric)\s*=\s*"(ork\.(?:deployment\.)?event_source\.[a-z0-9_.]*[a-z0-9_])"`)
	attr := regexp.MustCompile(`\bAttrES[A-Za-z]*\s*=\s*"(ork\.event_source\.[a-z0-9_.]*[a-z0-9_])"`)
	for _, file := range []string{"event_source_orker.go", "event_source_engine.go", "event_source_states.go"} {
		src, err := os.ReadFile(filepath.Join(root, "internal", "telemetry", file))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range name.FindAllStringSubmatch(string(src), -1) {
			if !slices.Contains(instruments, m[1]) {
				instruments = append(instruments, m[1])
			}
		}
		for _, m := range attr.FindAllStringSubmatch(string(src), -1) {
			attributes = append(attributes, m[1])
		}
	}
	return instruments, attributes
}
