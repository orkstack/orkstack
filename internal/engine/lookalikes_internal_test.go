package engine

import "testing"

// T3 (E158): a run id keeps its own grammar; it is minted, not a name.
func TestLookalikes_RunIDShapeIsUnchanged(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"ork-0a1b2c", "ork-1758790021000000000-4081623940183294"} {
		if !runIDShape.MatchString(s) {
			t.Errorf("runIDShape refuses %q", s)
		}
	}
	for _, s := range []string{"ork-a_b", "ork-", "run-1", "ORK-1"} {
		if runIDShape.MatchString(s) {
			t.Errorf("runIDShape accepts %q", s)
		}
	}
}
