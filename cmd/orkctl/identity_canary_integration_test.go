//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/canary"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/otelcoltest"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_SecretCanariesAreFoundNowhere is AGENTS.md §11's canary
// value for each kind of secret material, found in no Temporal history, no
// object, no log and no exported telemetry of its run. One run holds each
// kind: a callback token (shown once, at submit), a task identity token, a
// provider credential (Vault, through a real Orker) and a provider secret.
// Every process exports traces, metrics and logs to a real OpenTelemetry
// Collector, the Orker its task logs too. The run is swept: every execution
// of its history and its describe, every object of the test's bucket, the
// engine's and the Orker's own logs, and every exported line. The positive
// control is a value the task prints unmasked, found in what is exported and
// in the stored task log, so the sweeps read where a leak would be.
func TestIntegration_SecretCanariesAreFoundNowhere(t *testing.T) {
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	start, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	col, err := otelcoltest.Start(start, root, t.TempDir(), id, dextest.ProcessOwner())
	if errors.Is(err, otelcoltest.ErrAbsent) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = col.Stop(ctx)
	})
	var otel []string
	for _, kv := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT=" + col.Endpoint, "OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
		"OTEL_TRACES_EXPORTER=otlp", "OTEL_METRICS_EXPORTER=otlp", "OTEL_LOGS_EXPORTER=otlp", "OTEL_METRIC_EXPORT_INTERVAL=2000"} {
		otel = append(otel, kv, "orker:"+kv)
	}
	vs := newVaultStack(t, append(otel, "orker:ORK_ORKER_TASK_LOG_EXPORT=true")...)
	raw := make([]byte, 12)
	_, _ = rand.Read(raw)
	other, marker := "vault-other-"+hex.EncodeToString(raw[:6]), "PLAINTEXT-MARKER-"+hex.EncodeToString(raw[6:])
	vs.do("POST", "kv/other", map[string]any{"password": other, "ttl": "10m"})
	vs.create("default", "canaries", orkflowHeader("canaries", "")+`  - id: approval
    await:
      timeout_seconds: 600
      callback: true
  - id: hold
    uses: shell
    needs:
      - approval
    timeout_seconds: 180
    identities:
      - name: aws
        audience: `+identityE2EAudience+`
        ttl_seconds: 900
    credentials:
      - name: db
        grant: vault-app
        path: kv/app
    secrets:
      - name: other
        source: vault:kv/other#password
        grant: vault-app
    with:
      op: script
      interpreter: sh
      script: |
        token="$(cat /orkstack/identity/aws/token)"
        password="$(cat /orkstack/credentials/db/password)"
        other="$(cat /orkstack/input/secrets/other)"
        echo "holding $token $password $other"
        echo "`+marker+`"
        printf '%s' "$token" | awk '{ for (i = length($0); i > 0; i--) printf "%s", substr($0, i, 1) }' > /orkstack/output/artifacts/reversed.txt
`)
	// The transcript is evidence: it keeps no canary. This runs before the
	// stack writes it (cleanups run last first).
	redact := map[string]string{"the Vault credential": vs.secret, "the Vault secret": other}
	t.Cleanup(func() {
		body := vs.log.String()
		for kind, v := range redact {
			body = strings.ReplaceAll(body, v, "<"+kind+">")
		}
		vs.log.Reset()
		vs.log.WriteString(body)
	})
	// The submission's answer holds the callback token: it is redacted from
	// the moment it is read, whatever fails after.
	submitted := &orkstackv1.SubmitRunResponse{}
	must.OK(t, api.UnmarshalJSON([]byte(vs.cli("-n", "default", "--json", "run", "submit", "canaries")), submitted))
	runID := submitted.GetRun().GetId()
	for i, cb := range submitted.GetAwaitCallbacks() {
		if cb.GetToken() != "" {
			redact["a callback token "+strconv.Itoa(i)] = cb.GetToken()
		}
	}
	if len(submitted.GetAwaitCallbacks()) != 1 || submitted.GetAwaitCallbacks()[0].GetToken() == "" {
		t.Fatalf("the submission disclosed %d callback tokens", len(submitted.GetAwaitCallbacks()))
	}
	callback := submitted.GetAwaitCallbacks()[0]
	vs.await("the approval to be awaited", func() (bool, string) {
		got := rowIn(vs.get("default", runID), "approval").GetStatus()
		return got == orkstackv1.Status_STATUS_AWAITING, got.String()
	})
	req, err := http.NewRequestWithContext(vs.ctx, http.MethodPost, "http://"+vs.addr+callback.GetPath(), strings.NewReader(`{}`))
	must.OK(t, err)
	req.Header.Set("Authorization", "Bearer "+callback.GetToken())
	resp, err := http.DefaultClient.Do(req)
	must.OK(t, err)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("the callback door answered %s", resp.Status)
	}
	vs.try("-n", "default", "run", "watch", runID)
	vs.succeeded(vs.get("default", runID))

	reversed := []rune(vs.artifact("default", runID, "hold", "reversed.txt"))
	slices.Reverse(reversed)
	token := string(reversed)
	if strings.Count(token, ".") != 2 {
		t.Fatal("the task's token, read back, is not a JWT")
	}
	canaries := map[string]string{"the callback token": callback.GetToken(), "the identity token": token,
		"the Vault credential": vs.secret, "the Vault secret": other}
	for kind, v := range canaries {
		redact[kind] = v
	}
	needles := make([]string, 0, len(canaries))
	for _, v := range canaries {
		needles = append(needles, v)
	}

	// The control: what the task printed unmasked is exported, and stored.
	vs.await("the task's unmasked line to be exported", func() (bool, string) {
		got, err := col.Find(marker)
		must.OK(t, err)
		return len(got) > 0, "not yet"
	})
	if logs := vs.cli("-n", "default", "run", "logs", runID, "--task", "hold"); !strings.Contains(logs, marker) || !strings.Contains(logs, "holding *** *** ***") {
		t.Fatal("the task's stored log does not hold its unmasked line, or not its masked one")
	}
	// Telemetry is flushed at intervals: let a few pass after the control.
	settled := time.Now().Add(10 * time.Second)
	vs.await("the exporters to flush", func() (bool, string) { return time.Now().After(settled), "" })

	var found []string
	history, err := canary.Find(vs.ctx, vs.temporal, runID, needles...)
	must.OKf(t, err, "sweep the run's history")
	found = append(found, history...)
	cfg := artifacts.ConfigFromEnv()
	store, err := s3bucket.Client(vs.ctx, cfg)
	must.OK(t, err)
	objects, err := canary.InObjects(vs.ctx, store, cfg.S3Bucket, "", needles...)
	must.OKf(t, err, "sweep the bucket")
	found = append(found, objects...)
	found = append(found, canary.InText("the engine's log", vs.first.log.String(), needles...)...)
	found = append(found, canary.InText("the Orker's log", vs.orker.log.String(), needles...)...)
	exported, err := col.Find(needles...)
	must.OK(t, err)
	found = append(found, exported...)
	if len(found) != 0 {
		// Name the kind, never the value.
		for i, f := range found {
			for kind, v := range canaries {
				f = strings.ReplaceAll(f, v, "<"+kind+">")
			}
			found[i] = f
		}
		t.Fatalf("secret material found in plaintext:\n%s", strings.Join(found, "\n"))
	}
}
