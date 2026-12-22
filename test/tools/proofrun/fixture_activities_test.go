package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestFixtureActivities_MatchCIWiring holds the contract fixtures' activities to
// the CI proof's matrix, its expected parts and proof-part.sh's accepted parts:
// a fixture in the first-party list reaches a CI proof under a part of its own.
func TestFixtureActivities_MatchCIWiring(t *testing.T) {
	if !slices.Contains(fixtureActivities, "http") {
		t.Errorf("fixtureActivities = %v, want http: the http contract fixture must run in a CI proof", fixtureActivities)
	}
	full := partsExpected(tierFull, false, 1, 1)
	for _, a := range fixtureActivities {
		if part := "activity-fixture:" + a; !slices.Contains(full, part) {
			t.Errorf("partsExpected(full) lacks %s: %v", part, full)
		}
	}
	if nightly := partsExpected(tierNightly, false, 1, 1); slices.ContainsFunc(nightly, func(p string) bool {
		return strings.HasPrefix(p, "activity-fixture:")
	}) {
		t.Errorf("a nightly proof must not carry activity-fixture parts: %v", nightly)
	}

	b, err := os.ReadFile(filepath.Join("..", "..", "..", ".github", "workflows", "proof.yml"))
	must.OK(t, err)
	var wf struct {
		Jobs map[string]struct {
			Strategy struct {
				Matrix struct {
					Activity []string `yaml:"activity"`
				} `yaml:"matrix"`
			} `yaml:"strategy"`
		} `yaml:"jobs"`
	}
	must.OK(t, yaml.Unmarshal(b, &wf))
	got := wf.Jobs["activity-fixture"].Strategy.Matrix.Activity
	if !slices.Equal(got, fixtureActivities) {
		t.Errorf("proof.yml activity-fixture matrix = %v, want %v (fixtureActivities)", got, fixtureActivities)
	}

	script, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", "proof-part.sh"))
	must.OK(t, err)
	for _, a := range fixtureActivities {
		if !strings.Contains(string(script), "activity-fixture:"+a) {
			t.Errorf("scripts/proof-part.sh does not accept part activity-fixture:%s", a)
		}
	}
}
