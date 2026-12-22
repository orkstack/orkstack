package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/telemetry"
)

type logSink struct {
	mu     sync.Mutex
	bodies []string
	srv    *httptest.Server
}

func newLogSink(t *testing.T) *logSink {
	t.Helper()
	s := &logSink{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.bodies = append(s.bodies, string(body))
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *logSink) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.bodies...)
}

// TestNamespaceInstanceLogger_TwoSinks: a source instance's namespace-bearing
// warning reaches the sink its telemetry selection names (including an
// explicit default) and never another sink; a declared sink without logs and
// an undeclared sink keep it local only.
func TestNamespaceInstanceLogger_TwoSinks(t *testing.T) {
	const warning = "an event source's lane broke the contract after the attempt had ended"
	const detail = "lanes/0/empty.json: a second answer to one poll"

	for _, tt := range []struct {
		name        string
		selection   string
		wantDefault bool
		wantTeam    bool
	}{
		{name: "the namespace's selected sink", selection: "team", wantTeam: true},
		{name: "explicit default sink", selection: "default", wantDefault: true},
		{name: "a declared sink without logs stays local", selection: "quiet"},
		{name: "an undeclared sink stays local", selection: "ghost"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			def, team, quiet := newLogSink(t), newLogSink(t), newLogSink(t)
			table, err := telemetry.ParseSinks([]byte(fmt.Sprintf(
				"sinks:\n  default:\n    logs_endpoint: %s\n  team:\n    logs_endpoint: %s\n  quiet:\n    metrics_endpoint: %s\n",
				def.srv.URL, team.srv.URL, quiet.srv.URL)))
			if err != nil {
				t.Fatal(err)
			}
			if err := table.Resolve(nil, nil); err != nil {
				t.Fatal(err)
			}
			tcfg := telemetry.Config{
				ServiceName:  "orker-test",
				LogsExporter: telemetry.ExporterOTLP,
				Sinks:        table,
			}
			sinks, err := telemetry.SetupSinks(context.Background(), tcfg)
			if err != nil {
				t.Fatal(err)
			}
			var local bytes.Buffer
			sinks.WithLogger(slog.New(slog.NewTextHandler(&local, nil)))
			logger := namespaceInstanceLogger(tcfg, sinks, &orkstackv1.TelemetrySelection{Sink: tt.selection}, &local)
			logger.With("namespace", "payments", "event_source", "orders", "detail", detail).Warn(warning)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := sinks.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			defGot, teamGot := def.got(), team.got()
			switch {
			case tt.wantDefault && len(defGot) == 0:
				t.Error("the selected default sink received no log export")
			case !tt.wantDefault && len(defGot) != 0:
				t.Errorf("the default sink received %d log exports, want none: %s", len(defGot), defGot[0])
			}
			if !strings.Contains(local.String(), warning) || !strings.Contains(local.String(), detail) {
				t.Errorf("local copy = %q, want the warning and its detail", local.String())
			}
			switch {
			case tt.wantTeam && len(teamGot) == 0:
				t.Fatal("the namespace sink received no log export")
			case !tt.wantTeam && len(teamGot) != 0:
				t.Errorf("the namespace sink received %d log exports, want none", len(teamGot))
			}
			export := teamGot
			if tt.wantDefault {
				export = defGot
			}
			for _, body := range export {
				if !strings.Contains(body, warning) || !strings.Contains(body, detail) ||
					!strings.Contains(body, "payments") || !strings.Contains(body, "orders") {
					t.Errorf("the selected sink's export does not carry the warning and its attrs: %q", body)
				}
			}
			for _, body := range quiet.got() {
				if strings.Contains(body, warning) || strings.Contains(body, detail) {
					t.Errorf("the logless sink received the warning as a log record: %q", body)
				}
			}
		})
	}
}
