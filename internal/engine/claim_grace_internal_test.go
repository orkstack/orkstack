package engine

import (
	"testing"
	"time"
)

// TestClaimGrace_IsFixed: claimGrace is part of how ClaimLifeOf derives a
// claim's earliest free instant and free-by bound from the execution timeout
// the cluster recorded when the claim started (timeout - claimGrace is the
// TTL its Sleep holds). Claims already running were started with this value,
// so changing it would misread every claim alive across the change; a change
// needs a gate of its own.
func TestClaimGrace_IsFixed(t *testing.T) {
	if claimGrace != 5*time.Minute {
		t.Fatalf("claimGrace = %v; it is part of ClaimLifeOf's derivation and changing it would misread claims already running", claimGrace)
	}
}
