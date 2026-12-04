package reachprobe

import (
	"testing"
	"time"
)

func TestDialBudget(t *testing.T) {
	tests := []struct {
		n    int
		want time.Duration
	}{
		{0, 0},
		{1, DefaultTimeout},
		{parallel, DefaultTimeout},
		{parallel + 1, 2 * DefaultTimeout},
		{MaxTargets, MaxTargets / parallel * DefaultTimeout},
	}
	for _, tt := range tests {
		if got := DialBudget(tt.n); got != tt.want {
			t.Errorf("DialBudget(%d) = %s; want %s", tt.n, got, tt.want)
		}
	}
}
