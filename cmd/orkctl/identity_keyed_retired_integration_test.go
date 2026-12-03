//go:build integration

package main

import (
	"errors"
	"testing"

	"go.temporal.io/api/serviceerror"
)

// TestIntegration_ARetiredKeyedRunIsAnsweredWhateverItsRetention is AGENTS.md
// §11's retry under the key of a run that finished and was retired: in a
// namespace whose run retention (one second) is far shorter than the key's
// life, the archive sweep retires the run while its key still names it, and a
// retry under the key is answered with that run, from the archive, and starts
// nothing. (controls: the run is gone from the cluster
// and readable from the archive before the retry.)
//
// The run is retired by the archive sweep itself, the product's path. The
// bullet's "however far apart" is TestIntegration_TwoStartsOfARunIDFarApartYieldOneRun
// (internal/engine).
func TestIntegration_ARetiredKeyedRunIsAnsweredWhateverItsRetention(t *testing.T) {
	s := newIdentityStack(t, "ORK_CLEANUP_ENABLED=true", "ORK_CLEANUP_INTERVAL=3s")
	s.cli("namespace", "create", "keyed", "--run-retention", "1s")
	s.cli("namespace", "update", "keyed", "--audience", identityE2EAudience)
	s.create("keyed", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))

	const key = "retired-keyed"
	id := parseRunID(t, s.cli("-n", "keyed", "run", "submit", "deploy", "--idempotency-key", key))
	s.try("-n", "keyed", "run", "watch", id)
	s.succeeded(s.get("keyed", id))
	if got := s.issued("keyed", id); len(got) != 1 {
		t.Fatalf("the keyed run was issued %v; want one token", got)
	}

	// The sweep retires it at its namespace's retention: gone from the
	// cluster, still read from the archive.
	s.await("the sweep to retire the run from the cluster", func() (bool, string) {
		_, err := describeExecution(s.temporal, s.ctx, id, "")
		if err == nil {
			return false, "still in the cluster"
		}
		var notFound *serviceerror.NotFound
		return errors.As(err, &notFound), err.Error()
	})
	s.succeeded(s.get("keyed", id))

	before := listedIDs(t, s.cli("-n", "keyed", "--json", "run", "list", "--filter", "orkflow_name=deploy"))
	again := parseRunID(t, s.cli("-n", "keyed", "run", "submit", "deploy", "--idempotency-key", key))
	if again != id {
		t.Fatalf("a retry under the key of a retired run was answered with %s, not %s", again, id)
	}
	after := listedIDs(t, s.cli("-n", "keyed", "--json", "run", "list", "--filter", "orkflow_name=deploy"))
	if len(after) != len(before) {
		t.Fatalf("the retry started a run: %v, then %v", before, after)
	}
	if _, err := describeExecution(s.temporal, s.ctx, id, ""); !errors.As(err, new(*serviceerror.NotFound)) {
		t.Fatalf("after the retry the cluster answers %v for the retired run's id; want not found", err)
	}
	// The run's token records went with its other objects at retirement;
	// that the retry started nothing (above) is what says it issued none.
}
