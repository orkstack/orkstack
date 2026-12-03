//go:build integration

package main

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_AnAnomalousStoreCheckEndsNoAttempt is AGENTS.md §11's one
// anomalous answer to an Orker's storage check, and a check that stays
// unclear, while an attempt that holds an identity runs: the Orker's
// verdict moves as the check found (unclear rounds never move it; a store
// that granted a write it must refuse makes it unscoped), and the attempt in
// flight runs on to its end, its token issued and its result recorded. The
// positive controls are the unclear rounds counted at the store and the
// verdict seen unscoped on the Orker while the attempt ran.
func TestIntegration_AnAnomalousStoreCheckEndsNoAttempt(t *testing.T) {
	s := newIdentityStack(t, "orker:ORK_ORKER_STORE_SCOPE_RECHECK=3s")
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	// An unclear round is followed by the next a minute later, so the
	// attempt outlives two of them and the anomalous one.
	s.create("default", "long", orkflowHeader("long", "")+
		strings.Replace(holdsToken("apply", "", "sleep 240"), "timeout_seconds: 180", "timeout_seconds: 420", 1))

	var mu sync.Mutex
	unclear, anomalous := false, false
	unclearAnswered, anomalyAnswered := 0, 0
	checked := artifacts.ScopeCheckedPrefixes[0] + "/"
	s.proxy.Script(func(r s3scope.Request) *s3scope.Answer {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case unclear && strings.HasPrefix(r.Key, artifacts.ScopeProbePrefix+"/"):
			// The round's own control: a store that does not answer it
			// leaves the round unclear.
			unclearAnswered++
			return &s3scope.Answer{Status: http.StatusServiceUnavailable, Code: "SlowDown"}
		case anomalous && r.Verb == s3scope.Put && strings.HasPrefix(r.Key, checked):
			// One write the policy refuses, answered as granted.
			anomalous = false
			anomalyAnswered++
			return &s3scope.Answer{Status: http.StatusOK}
		}
		return nil
	})
	verdict := func() (orkstackv1.StoreScope, string) {
		d, err := engine.NewTemporalStarterWithOrkerQueue(s.temporal, s.queue, s.queue).DescribeOrkerByID(s.ctx, s.orkerID)
		if err != nil {
			return orkstackv1.StoreScope_STORE_SCOPE_UNSPECIFIED, err.Error()
		}
		return d.GetStoreScope(), d.GetStoreScopeDetail()
	}
	s.await("the Orker's credential to be confirmed scoped", func() (bool, string) {
		got, detail := verdict()
		return got == orkstackv1.StoreScope_STORE_SCOPE_SCOPED, detail
	})

	id := parseRunID(t, s.cli("-n", "default", "run", "submit", "long"))
	s.await("the identity task to run", func() (bool, string) {
		got := rowIn(s.get("default", id), "apply").GetStatus()
		return got == orkstackv1.Status_STATUS_RUNNING, got.String()
	})

	// A check that stays unclear: rounds with no answer to their control.
	mu.Lock()
	unclear = true
	mu.Unlock()
	s.await("two unclear rounds of the check", func() (bool, string) {
		mu.Lock()
		defer mu.Unlock()
		return unclearAnswered >= 2, fmt.Sprintf("%d unanswered controls", unclearAnswered)
	})
	if got, detail := verdict(); got != orkstackv1.StoreScope_STORE_SCOPE_SCOPED && got != orkstackv1.StoreScope_STORE_SCOPE_UNKNOWN {
		t.Fatalf("unclear rounds moved the verdict to %v: %s", got, detail)
	}

	// One anomalous answer: the store grants a write it must refuse.
	mu.Lock()
	unclear, anomalous = false, true
	mu.Unlock()
	s.await("the check to find the credential unscoped", func() (bool, string) {
		got, detail := verdict()
		return got == orkstackv1.StoreScope_STORE_SCOPE_UNSCOPED, got.String() + ": " + detail
	})
	if got := rowIn(s.get("default", id), "apply").GetStatus(); got != orkstackv1.Status_STATUS_RUNNING {
		t.Fatalf("the attempt is %v once the check found the credential unscoped; want it still running", got)
	}

	// Neither ends the attempt in flight.
	s.try("-n", "default", "run", "watch", id)
	run := s.get("default", id)
	s.succeeded(run)
	if c := s.claims("default", id, "apply", "claims.txt"); c["ork_run_id"] != id {
		t.Fatalf("the attempt used a token of %v", c["ork_run_id"])
	}
	if got := s.recorded(artifacts.AttestedPrefix, "default", id); len(got) != 1 || got[0] != "apply/commit.json" {
		t.Fatalf("the engine recorded %v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if anomalyAnswered != 1 {
		t.Fatalf("the anomalous answer was given %d times", anomalyAnswered)
	}
}
