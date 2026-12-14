package docscheck

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"go.yaml.in/yaml/v4"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// readmeLogsClaim is the README's promise that the quickstart's Grafana shows
// the stack's logs ("OrkStack's dashboards, logs and traces").
var readmeLogsClaim = regexp.MustCompile(`(?s)Grafana, at http://localhost:3000, shows\s+OrkStack's dashboards, logs and traces`)

// TestQuickstart_ExportsTaskLogsWhereTheREADMESaysGrafanaShowsLogs holds the
// README's claim to what the quickstart exports. Process logs reach Loki
// through OTEL_LOGS_EXPORTER, but a task's stdout and stderr reach it only
// when the Orker has ORK_ORKER_TASK_LOG_EXPORT on; without it the claim is
// half true (E135).
func TestQuickstart_ExportsTaskLogsWhereTheREADMESaysGrafanaShowsLogs(t *testing.T) {
	root := repoRoot(t)
	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	must.OK(t, err)
	if !readmeLogsClaim.Match(readme) {
		t.Fatal("the README no longer carries the claim this test holds compose.yaml to: update readmeLogsClaim, or drop the test with the claim")
	}
	b, err := os.ReadFile(filepath.Join(root, "compose.yaml"))
	must.OK(t, err)
	var doc struct {
		Services map[string]struct {
			Environment map[string]any `yaml:"environment"`
		} `yaml:"services"`
	}
	must.OK(t, yaml.Unmarshal(b, &doc))
	env := doc.Services["orker"].Environment
	if got := env["OTEL_LOGS_EXPORTER"]; got != "otlp" {
		t.Errorf("compose.yaml orker OTEL_LOGS_EXPORTER = %v, want otlp", got)
	}
	if got := env["ORK_ORKER_TASK_LOG_EXPORT"]; got != "true" {
		t.Errorf("compose.yaml orker ORK_ORKER_TASK_LOG_EXPORT = %v, want \"true\": the README says Grafana shows logs, and a task's output reaches Loki only with it", got)
	}
}
