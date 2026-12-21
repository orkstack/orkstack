package api_test

import (
	"context"
	"sync"
	"testing"

	"github.com/orkstack/orkstack/internal/api"
)

func TestKeyedSubmit_StartPendingOutcomeMetric(t *testing.T) {
	var mu sync.Mutex
	var outcomes []string
	h := newKeyedHarness(t, func(c *api.Config) {
		c.ClaimMetrics = api.ClaimMetricHooks{
			StartPending: func(_ context.Context, outcome string) {
				mu.Lock()
				outcomes = append(outcomes, outcome)
				mu.Unlock()
			},
		}
	})
	if _, err := h.submit("order-42", ""); err != nil {
		t.Fatalf("submit: %v", err)
	}
	mu.Lock()
	got := append([]string(nil), outcomes...)
	mu.Unlock()
	if len(got) == 0 {
		t.Fatal("a keyed start admitted no start-pending outcome")
	}
	if got[0] != "admitted" && got[0] != "started" {
		t.Fatalf("start-pending outcomes = %v, want admitted/started first", got)
	}
	for _, o := range got {
		if o == "" || o == "secret" {
			t.Fatalf("start-pending outcome = %q, want a closed outcome word", o)
		}
	}
}
