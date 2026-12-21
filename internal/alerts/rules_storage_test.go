package alerts

import (
	"strings"
	"testing"
)

// TestAlerts_AwaitStateUnreadableAndSnapshotStateLostFireOnFirstIncrement
// holds the two NEW rules to their first-increment case (a counter going from
// zero to one fires) and holds SnapshotStateLost's base_changed series quiet.
func TestAlerts_AwaitStateUnreadableAndSnapshotStateLostFireOnFirstIncrement(t *testing.T) {
	byName := map[string]Rule{}
	for _, r := range Rules() {
		byName[r.Name] = r
	}
	for _, want := range []struct {
		name, metric string
		fire         map[string]string
	}{
		{"AwaitStateUnreadable", "ork_api_await_rows_unreadable_total", out("door", "api", "record", "none")},
		{"SnapshotStateLost", "ork_engine_snapshot_degraded_total", out("cause", "missing", "path", "live")},
	} {
		r, ok := byName[want.name]
		if !ok {
			t.Fatalf("rule %s is missing", want.name)
		}
		if !isNEW(r.Expr) || !strings.Contains(r.Expr, want.metric) {
			t.Errorf("%s is not a NEW rule over %s: %s", want.name, want.metric, r.Expr)
		}
		found := false
		for _, c := range r.Cases {
			if c.Name != "fires on the first increment" {
				continue
			}
			found = true
			zeroToOne := false
			for _, s := range c.Input {
				if strings.HasPrefix(s.Values, "0x") && strings.Contains(s.Values, " 1x") {
					zeroToOne = true
				}
			}
			if !zeroToOne {
				t.Errorf("%s's first-increment case has no 0→1 series: %+v", want.name, c.Input)
			}
			if len(c.Fires) != 1 {
				t.Fatalf("%s's first-increment case fires %d alerts, want 1", want.name, len(c.Fires))
			}
			for k, v := range want.fire {
				if c.Fires[0][k] != v {
					t.Errorf("%s's first-increment case fires %s=%q, want %q", want.name, k, c.Fires[0][k], v)
				}
			}
		}
		if !found {
			t.Errorf("%s has no first-increment case", want.name)
		}
	}
	// base_changed stays off the page.
	quietBaseChanged := false
	for _, c := range byName["SnapshotStateLost"].Cases {
		if len(c.Fires) != 0 {
			continue
		}
		for _, s := range c.Input {
			if strings.Contains(s.Series, `cause="base_changed"`) {
				quietBaseChanged = true
			}
		}
	}
	if !quietBaseChanged {
		t.Error("SnapshotStateLost has no quiet case for a base_changed series")
	}
	if strings.Contains(byName["SnapshotStateLost"].Expr, `cause!~"base_changed|base_replaced"`) == false {
		t.Error("SnapshotStateLost does not exclude base_changed and base_replaced")
	}
}

// TestAlerts_ArchivedWithoutKeyAndKeyGaugeRunbooks: a run archived without
// its key has a Critical NEW alert over the pre-registered outcome, its
// runbook says what was lost and that it is permanent, and both archive
// alerts point at the key-unavailable gauge and the key file.
func TestAlerts_ArchivedWithoutKeyAndKeyGaugeRunbooks(t *testing.T) {
	byName := map[string]Rule{}
	for _, r := range Rules() {
		byName[r.Name] = r
	}
	r, ok := byName["ArchivedWithoutKey"]
	if !ok {
		t.Fatal("rule ArchivedWithoutKey is missing")
	}
	if r.Severity != Critical || !isNEW(r.Expr) || !strings.Contains(r.Expr, `outcome="archived_without_key"`) {
		t.Errorf("ArchivedWithoutKey = severity %s, expr %s; want a Critical NEW rule over archived_without_key", r.Severity, r.Expr)
	}
	names := map[string]bool{}
	fires := 0
	for _, c := range r.Cases {
		names[c.Name] = true
		if len(c.Fires) > 0 {
			fires++
		}
	}
	for _, n := range newCaseNames {
		if !names[n] {
			t.Errorf("ArchivedWithoutKey has no case %q", n)
		}
	}
	if fires == 0 {
		t.Error("ArchivedWithoutKey has no case that fires it")
	}
	for _, text := range []string{r.Meaning, r.Impact, r.Confirm} {
		if !strings.Contains(text, "sealed start, events and values") &&
			!strings.Contains(text, "archived without its key") &&
			!strings.Contains(text, "gap") {
			t.Errorf("ArchivedWithoutKey's runbook does not say what was lost: %q", text)
		}
	}
	for _, want := range []string{"sealed start, events and values", "gap"} {
		if !strings.Contains(r.Meaning+" "+r.Impact, want) && !strings.Contains(r.Confirm, want) {
			t.Errorf("ArchivedWithoutKey's runbook does not say %q", want)
		}
	}
	if !strings.Contains(r.Impact, "permanent") || !strings.Contains(r.Impact, "even after the alert clears") {
		t.Errorf("ArchivedWithoutKey's runbook does not say the loss is permanent after the alert clears: %q", r.Impact)
	}
	if !strings.Contains(r.Confirm, "archived without its key") || !strings.Contains(r.Confirm, "before its next push") ||
		!strings.Contains(r.Confirm, "record to search") {
		t.Errorf("ArchivedWithoutKey's confirm does not name the log line and the lost increment: %q", r.Confirm)
	}

	const fix = "If `ork_archive_sweep_key_unavailable` > 0, or the engine log says no engine holds a run's key, restore the engines' payload key file the runs were sealed under, from where the deployment keeps it, to every engine, readable by the engine's user only; never send it through a ticket, chat or the cluster. A run still without it is archived with a gap at its final pass, at least two cleanup intervals before the cluster deletes it."
	for _, name := range []string{"ArchiveUnconfirmed", "ArchiveLossImminent"} {
		a, ok := byName[name]
		if !ok {
			t.Fatalf("rule %s is missing", name)
		}
		if !strings.Contains(a.Fix, fix) {
			t.Errorf("%s's Fix does not carry the key-file instructions", name)
		}
		if !strings.Contains(a.Confirm, "ork_archive_sweep_key_unavailable") {
			t.Errorf("%s's Confirm does not name the key-unavailable gauge: %q", name, a.Confirm)
		}
	}
}
