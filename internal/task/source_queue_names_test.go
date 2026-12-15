package task_test

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/task"
)

// T4 (E158): with `_` in pool names, a source channel is still never a
// pool's channel, and the reverse refuses a pool that is not a name.
func TestSourceQueue_NeverAPoolsChannel(t *testing.T) {
	t.Parallel()
	pools := []string{"x", "gpu_a", "a__b", "main", "source_x", "pool_x", "ork_source_x"}
	for _, src := range pools {
		sq, err := task.QueueForSource(src, "ork-tasks")
		if err != nil {
			t.Fatalf("QueueForSource(%q): %v", src, err)
		}
		for _, p := range pools {
			pq, err := task.QueueForPool(p, "ork-tasks")
			if err != nil {
				t.Fatalf("QueueForPool(%q): %v", p, err)
			}
			if sq == pq {
				t.Fatalf("source channel of %q equals pool channel of %q: %s", src, p, sq)
			}
		}
		if src != "main" {
			if got, ok := task.PoolForSourceQueue(sq); !ok || got != src {
				t.Fatalf("PoolForSourceQueue(%q) = %q, %v; want %q", sq, got, ok, src)
			}
		}
	}
	for _, q := range []string{"ork-source-_x", "ork-source-a-b", "ork-source-", "ork-source-A"} {
		if got, ok := task.PoolForSourceQueue(q); ok {
			t.Fatalf("PoolForSourceQueue(%q) = %q; a queue whose pool is not a name must be refused", q, got)
		}
	}
	if _, err := task.QueueForPool("gpu-a", "ork-tasks"); err == nil || !strings.Contains(err.Error(), "gpu") {
		t.Fatalf("QueueForPool(gpu-a) must be refused: %v", err)
	}
}
