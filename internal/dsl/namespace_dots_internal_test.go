package dsl

import (
	"testing"

	"github.com/orkstack/orkstack/pkg/names"
)

// A namespace may hold dots (AGENTS.md §7); every other part of a planned
// concurrency key keeps the plain rule.
func TestCheckConcurrencyKey_PlannedKeyOwnerIsANamespace(t *testing.T) {
	for key, ok := range map[string]bool{
		"ork:orkflow:team_a.prod/migrate":      true,
		"ork:task:team_a.prod/migrate:apply":   true,
		"ork:orkflow:a.json/migrate":           true,
		"ork:orkflow:team_a.prod/mi.grate":     false,
		"ork:orkflow:default/mi.grate":         false,
		"ork:task:team_a.prod/migrate:ap.ply":  false,
		"ork:task:team_a.prod/mig.rate:apply":  false,
		"ork:orkflow:team_a..prod/migrate":     false,
		"ork:orkflow:.team_a/migrate":          false,
		"ork:orkflow:team_a./migrate":          false,
		"ork:task:team_a.prod/migrate:apply:x": false,
		"ork:orkflow:team-a.prod/migrate":      false,
	} {
		err := CheckConcurrencyKey(key, KeyPlanned)
		if (err == nil) != ok {
			t.Errorf("%q = %v; want accepted %v", key, err, ok)
		}
	}
}

func TestSchemaPatterns_NamespaceKeysCarryTheDottedRule(t *testing.T) {
	for in, ok := range map[string]bool{"team_a.prod": true, "*": true, "a": true, "a..b": false, "a.": false, "A.b": false} {
		if shareNamespacePattern.MatchString(in) != ok {
			t.Errorf("shared_with namespace pattern on %q: want %v", in, ok)
		}
	}
	for in, ok := range map[string]bool{"team_a.prod/x": true, "a/b": true, "team_a/x.y": false, "a..b/x": false, "a.b": false} {
		if shareOrkflowPattern.MatchString(in) != ok {
			t.Errorf("shared_with orkflow pattern on %q: want %v", in, ok)
		}
	}
	if got := orkflowAnnotations()["namespace"].pattern.String(); got != names.NamespacePattern {
		t.Errorf("namespace annotation = %q", got)
	}
}
