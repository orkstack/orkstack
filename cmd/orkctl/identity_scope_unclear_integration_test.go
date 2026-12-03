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

// TestIntegration_AStoreCheckUnclearForLongEndsNoAttempt is AGENTS.md §11's
// check that stays unclear for hours, while an attempt that holds an identity
// runs. What time changes in an unclear check is only this: a scoped verdict
// not confirmed for two re-check intervals lapses (docs/DEPLOY.md, "An
// Orker's own storage credential"). With the interval at 3 s, the check
// stays unclear well past that lapse, round after round, as hours would at
// the default hour; the attempt in flight runs on to its end, its token
// issued and its result recorded, and the verdict never turns unscoped. The
// positive controls are the unclear rounds counted at the store and the
// verdict seen lapsed while the attempt ran.
func TestIntegration_AStoreCheckUnclearForLongEndsNoAttempt(t *testing.T) {
	s := newIdentityStack(t, "orker:ORK_ORKER_STORE_SCOPE_RECHECK=3s")
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	// The attempt runs long enough to outlive the verdict's lapse and three
	// unclear rounds.
	s.create("default", "long", orkflowHeader("long", "")+
		strings.Replace(holdsToken("apply", "", "sleep 300"), "timeout_seconds: 180", "timeout_seconds: 480", 1))

	var mu sync.Mutex
	unclear, unclearAnswered := false, 0
	s.proxy.Script(func(r s3scope.Request) *s3scope.Answer {
		mu.Lock()
		defer mu.Unlock()
		if unclear && strings.HasPrefix(r.Key, artifacts.ScopeProbePrefix+"/") {
			// The round's own control unanswered: the round is unclear.
			unclearAnswered++
			return &s3scope.Answer{Status: http.StatusServiceUnavailable, Code: "SlowDown"}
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

	mu.Lock()
	unclear = true
	mu.Unlock()
	// The verdict lapses: no round confirms it for two intervals.
	s.await("the scoped verdict to lapse while the check is unclear", func() (bool, string) {
		got, detail := verdict()
		if got == orkstackv1.StoreScope_STORE_SCOPE_UNSCOPED {
			t.Fatalf("unclear rounds made the verdict unscoped: %s", detail)
		}
		return got == orkstackv1.StoreScope_STORE_SCOPE_UNKNOWN, got.String() + ": " + detail
	})
	// And stays unclear for round after round, the attempt still running.
	s.await("three unclear rounds of the check", func() (bool, string) {
		if got := rowIn(s.get("default", id), "apply").GetStatus(); got != orkstackv1.Status_STATUS_RUNNING {
			t.Fatalf("the attempt is %v while the check is unclear; want it running", got)
		}
		if got, detail := verdict(); got == orkstackv1.StoreScope_STORE_SCOPE_UNSCOPED {
			t.Fatalf("unclear rounds made the verdict unscoped: %s", detail)
		}
		mu.Lock()
		defer mu.Unlock()
		return unclearAnswered >= 3, fmt.Sprintf("%d unanswered controls", unclearAnswered)
	})

	s.try("-n", "default", "run", "watch", id)
	s.succeeded(s.get("default", id))
	if got, detail := verdict(); got == orkstackv1.StoreScope_STORE_SCOPE_UNSCOPED {
		t.Fatalf("after the attempt the verdict is unscoped: %s", detail)
	}
	if c := s.claims("default", id, "apply", "claims.txt"); c["ork_run_id"] != id {
		t.Fatalf("the attempt used a token of %v", c["ork_run_id"])
	}
	if got := s.recorded(artifacts.AttestedPrefix, "default", id); len(got) != 1 || got[0] != "apply/commit.json" {
		t.Fatalf("the engine recorded %v", got)
	}
}
