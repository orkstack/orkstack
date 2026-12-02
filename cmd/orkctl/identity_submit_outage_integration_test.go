//go:build integration

package main

import (
	"fmt"
	"strings"
	"testing"
)

// awayNow takes the bucket away from every engine at once.
func (f *bucketFault) awayNow() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gone = make(chan struct{})
	f.takeAway()
}

func (f *bucketFault) refusedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refused
}

// TestIntegration_IdentitySubmitWithTheBucketAway is AGENTS.md §11's object
// storage unavailable when a run that holds an identity is submitted: the
// submission is refused, no run exists, and once the bucket is back the same
// idempotency key submits again and starts exactly one run, which a third
// submission under the key answers. Real ork, orker and orkctl with
// authentication enforced; the bucket is taken away from the engines alone,
// in front of the store, and the positive control is that it refused the
// engine's requests while the submission was made.
func TestIntegration_IdentitySubmitWithTheBucketAway(t *testing.T) {
	s := newIdentityStack(t)
	fault := newBucketFault(s.store)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))
	const key = "deploy-outage-1"
	runsOf := func() []string {
		return listedIDs(t, s.cli("-n", "default", "--json", "run", "list", "--filter", "orkflow_name=deploy"))
	}
	if ids := runsOf(); len(ids) != 0 {
		t.Fatalf("runs before the submission: %v", ids)
	}

	fault.awayNow()
	out, errOut, code := s.try("-n", "default", "run", "submit", "deploy", "--idempotency-key", key)
	if code == 0 {
		t.Fatalf("a submission with the bucket away was accepted:\n%s%s", out, errOut)
	}
	if fault.refusedCount() == 0 {
		t.Fatal("the bucket refused nothing: the submission never asked it, so this proves nothing")
	}
	if !strings.Contains(strings.ToLower(errOut), "unavailable") {
		t.Fatalf("the refusal does not say the deployment is unavailable:\n%s", errOut)
	}
	fault.back()

	// No run: none is listed, and the key names none.
	if ids := runsOf(); len(ids) != 0 {
		t.Fatalf("a refused submission left runs %v", ids)
	}
	first := parseRunID(t, s.cli("-n", "default", "run", "submit", "deploy", "--idempotency-key", key))
	again := parseRunID(t, s.cli("-n", "default", "run", "submit", "deploy", "--idempotency-key", key))
	if again != first {
		t.Fatalf("the key answered %s, then %s", first, again)
	}
	s.try("-n", "default", "run", "watch", first)
	run := s.get("default", first)
	s.succeeded(run)
	if c := s.claims("default", first, "apply", "claims.txt"); c["ork_run_id"] != first {
		t.Fatalf("the run's token claims %v", c)
	}
	if ids := runsOf(); fmt.Sprint(ids) != fmt.Sprint([]string{first}) {
		t.Fatalf("runs %v; want exactly %s", ids, first)
	}
}
