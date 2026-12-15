package engine

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
)

// queuedCounter answers a census count query from a table of runs queued per
// namespace: the whole when the query names no namespace, one namespace's
// otherwise. It stands for the cluster's visibility store, which no unit
// test reaches (the integration test asks the real one).
type queuedCounter struct {
	queued map[string]int64
	fail   string // a query containing this fails
	asked  []string
}

func (c *queuedCounter) count(_ context.Context, query string) (int64, error) {
	c.asked = append(c.asked, query)
	if c.fail != "" && strings.Contains(query, c.fail) {
		return 0, errors.New("visibility is down")
	}
	if strings.Contains(query, "GROUP BY") {
		return 0, errors.New("invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute OrkflowNamespace")
	}
	var total int64
	for ns, n := range c.queued {
		if strings.Contains(query, `OrkflowNamespace = "`+ns+`"`) {
			return n, nil
		}
		total += n
	}
	return total, nil
}

// The census counts queued runs without GROUP BY, which SQL visibility does
// not offer on a custom attribute: one count of them all, and one per
// namespace a running gate names. Runs queued in a namespace with no running
// gate (it was terminated, or is failing, while they wait to re-assert) are
// counted under the unknown namespace, never dropped; a count that fails
// leaves the pass unknown.
func TestCountQueuedRuns(t *testing.T) {
	for name, tc := range map[string]struct {
		queued     map[string]int64
		namespaces []string
		fail       string
		want       map[string]int
		wantErr    bool
	}{
		"each namespace with a gate": {queued: map[string]int64{"payments": 3, "default": 1},
			namespaces: []string{"payments", "default", "payments"}, want: map[string]int{"payments": 3, "default": 1}},
		"a namespace whose gate is gone": {queued: map[string]int64{"payments": 3, "ledger": 2},
			namespaces: []string{"payments"}, want: map[string]int{"payments": 3, censusUnknownNamespace: 2}},
		"no gate at all": {queued: map[string]int64{"ledger": 2}, want: map[string]int{censusUnknownNamespace: 2}},
		"nothing queued": {queued: map[string]int64{}, namespaces: []string{"payments"}, want: map[string]int{"payments": 0}},
		"a gate whose namespace was unreadable": {queued: map[string]int64{"payments": 1},
			namespaces: []string{censusUnknownNamespace}, want: map[string]int{censusUnknownNamespace: 1}},
		"a dotted namespace is counted, not filed unknown": {queued: map[string]int64{"team_a.prod": 2, "team_a": 1},
			namespaces: []string{"team_a.prod", "team_a"}, want: map[string]int{"team_a.prod": 2, "team_a": 1}},
		"a namespace that is no name": {queued: map[string]int64{"payments": 1},
			namespaces: []string{`x" OR WorkflowType = "y`}, want: map[string]int{censusUnknownNamespace: 1}},
		"the total fails":             {queued: map[string]int64{"payments": 1}, namespaces: []string{"payments"}, fail: `ExecutionStatus = "Running"`, wantErr: true},
		"one namespace's count fails": {queued: map[string]int64{"payments": 1}, namespaces: []string{"payments"}, fail: `"payments"`, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			c := &queuedCounter{queued: tc.queued, fail: tc.fail}
			got, err := countQueuedRuns(context.Background(), tc.namespaces, c.count)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("counted %v, want an error", got)
				}
				return
			}
			if err != nil || !maps.Equal(got, tc.want) {
				t.Fatalf("countQueuedRuns = %v, %v; want %v", got, err, tc.want)
			}
			for _, q := range c.asked {
				if strings.Contains(q, "GROUP BY") {
					t.Fatalf("asked %q, which SQL visibility refuses", q)
				}
			}
		})
	}
}
