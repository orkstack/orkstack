package eventsources_test

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

func TestValidNamespace_DottedNamespaceNotName(t *testing.T) {
	for _, ns := range []string{"a", "team_a.prod", "a.json"} {
		if !eventsources.ValidNamespace(ns) {
			t.Errorf("ValidNamespace(%q) = false", ns)
		}
	}
	for _, ns := range []string{"", "a..b", ".a", "a.", "a-b", "a/b", strings.Repeat("a", 201)} {
		if eventsources.ValidNamespace(ns) {
			t.Errorf("ValidNamespace(%q) = true", ns)
		}
	}
	if eventsources.ValidName("team_a.prod") {
		t.Error("ValidName stays the plain rule: a source's name holds no dot")
	}
}
