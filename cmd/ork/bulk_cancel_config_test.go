package main

import (
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/api"
)

// TestBulkCancelSettingsFromEnv: unset is the defaults; each setting is read;
// a value that does not parse, or with which no bulk cancel could act, is
// refused at boot naming the setting, never clamped.
func TestBulkCancelSettingsFromEnv(t *testing.T) {
	got, err := bulkCancelSettingsFromEnv()
	if err != nil || got != api.DefaultBulkCancelSettings() {
		t.Fatalf("unset = %+v, %v; want the defaults", got, err)
	}
	t.Run("set", func(t *testing.T) {
		for k, v := range map[string]string{"ORK_BULK_CANCEL_DEFAULT_MAX": "10", "ORK_BULK_CANCEL_MAX": "20", "ORK_BULK_CANCEL_SCAN_FACTOR": "3",
			"ORK_BULK_CANCEL_PARALLEL": "2", "ORK_BULK_CANCEL_LIST_TIMEOUT": "5s", "ORK_BULK_CANCEL_TIMEOUT": "30s"} {
			t.Setenv(k, v)
		}
		want := api.BulkCancelSettings{DefaultMax: 10, Max: 20, ScanFactor: 3, Parallel: 2, ListTimeout: 5 * time.Second, Timeout: 30 * time.Second}
		if got, err := bulkCancelSettingsFromEnv(); err != nil || got != want {
			t.Fatalf("set = %+v, %v; want %+v", got, err, want)
		}
	})
	for _, tc := range []struct{ env, value, names string }{
		{"ORK_BULK_CANCEL_DEFAULT_MAX", "many", "engine.runs.bulk_cancel_default_max"},
		{"ORK_BULK_CANCEL_DEFAULT_MAX", "0", "engine.runs.bulk_cancel_default_max"},
		{"ORK_BULK_CANCEL_DEFAULT_MAX", "501", "engine.runs.bulk_cancel_default_max"},
		{"ORK_BULK_CANCEL_MAX", "0", "engine.runs.bulk_cancel_max"},
		{"ORK_BULK_CANCEL_SCAN_FACTOR", "0", "engine.runs.bulk_cancel_scan_factor"},
		{"ORK_BULK_CANCEL_PARALLEL", "-1", "engine.runs.bulk_cancel_parallel"},
		{"ORK_BULK_CANCEL_LIST_TIMEOUT", "0s", "engine.runs.bulk_cancel_list_timeout"},
		{"ORK_BULK_CANCEL_TIMEOUT", "later", "engine.runs.bulk_cancel_timeout"},
	} {
		t.Run(tc.env+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.env, tc.value)
			got, err := bulkCancelSettingsFromEnv()
			if err == nil || !strings.Contains(err.Error(), tc.names) {
				t.Fatalf("err = %v, want one naming %s", err, tc.names)
			}
			if got != api.DefaultBulkCancelSettings() {
				t.Fatalf("a refused value left %+v, want the defaults", got)
			}
		})
	}
}
