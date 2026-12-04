package docscheck

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The event-source instruments of the Orker and the engine (events/09 §2,
// §2.1) are each named in docs/DEPLOY.md, in its "Event-source metrics"
// section, and that section names none that neither creates: an instrument
// added to the code and left out of the reference is one an operator cannot
// find.
func TestDocs_EventSourceMetricsAreDocumented(t *testing.T) {
	root := repoRoot(t)
	// A constant that is not an attribute's (AttrES*) names an instrument.
	name := regexp.MustCompile(`\b(?:[A-Z][A-Za-z]*Metric)\s*=\s*"(ork\.(?:deployment\.)?event_source\.[a-z0-9_.]*[a-z0-9_])"`)
	attr := regexp.MustCompile(`\bAttrES[A-Za-z]*\s*=\s*"(ork\.event_source\.[a-z0-9_.]*[a-z0-9_])"`)
	var inCode, attributes []string
	for _, file := range []string{"event_source_orker.go", "event_source_engine.go"} {
		src, err := os.ReadFile(filepath.Join(root, "internal", "telemetry", file))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range name.FindAllStringSubmatch(string(src), -1) {
			if !slices.Contains(inCode, m[1]) {
				inCode = append(inCode, m[1])
			}
		}
		for _, m := range attr.FindAllStringSubmatch(string(src), -1) {
			attributes = append(attributes, m[1])
		}
	}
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
