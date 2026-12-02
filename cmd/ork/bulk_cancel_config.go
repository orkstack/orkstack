package main

import (
	"errors"

	"github.com/orkstack/orkstack/internal/api"
)

// bulkCancelSettingsFromEnv reads engine.runs.bulk_cancel_* (E88). A value
// that does not parse, or with which no bulk cancel could act, is refused at
// boot naming its setting (BulkCancelSettings.Check).
func bulkCancelSettingsFromEnv() (api.BulkCancelSettings, error) {
	s := api.DefaultBulkCancelSettings()
	err := errors.Join(
		concurrencyInt("ORK_BULK_CANCEL_DEFAULT_MAX", "engine.runs.bulk_cancel_default_max", &s.DefaultMax),
		concurrencyInt("ORK_BULK_CANCEL_MAX", "engine.runs.bulk_cancel_max", &s.Max),
		concurrencyInt("ORK_BULK_CANCEL_SCAN_FACTOR", "engine.runs.bulk_cancel_scan_factor", &s.ScanFactor),
		concurrencyInt("ORK_BULK_CANCEL_PARALLEL", "engine.runs.bulk_cancel_parallel", &s.Parallel),
		concurrencyDuration("ORK_BULK_CANCEL_LIST_TIMEOUT", "engine.runs.bulk_cancel_list_timeout", &s.ListTimeout),
		concurrencyDuration("ORK_BULK_CANCEL_TIMEOUT", "engine.runs.bulk_cancel_timeout", &s.Timeout),
	)
	if err == nil {
		err = s.Check()
	}
	if err != nil {
		return api.DefaultBulkCancelSettings(), err
	}
	return s, nil
}
