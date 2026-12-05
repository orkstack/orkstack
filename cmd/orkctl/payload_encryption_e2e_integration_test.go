//go:build integration

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_AnEncryptedRunThroughTheRealEngine is an encrypted run end
// to end, through the processes an operator runs: an ork booted by its own
// main with payload encryption on, whose namespace selects a key under
// Vault's Transit, a real Orker, and orkctl. The run's input reaches its task
// and its result reaches the run, the cluster holds neither, and the engine
// reads both back: in the run, its events and the archive its evidence is
// exported from. A read that cmd/ork left without the keys to open a sealed
// payload fails here, as one did before the engine's client was given them.
func TestIntegration_AnEncryptedRunThroughTheRealEngine(t *testing.T) {
	engineKey := filepath.Join(t.TempDir(), "engine-payload.key")
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	must.OK(t, os.WriteFile(engineKey, secret, 0o600))
	// Encryption needs a versioned deployment: one release, its engine and
	// its Orker, made current before the run.
	deployment, build := fmt.Sprintf("orkstack-sealed-%d", os.Getpid()), "sealed-1"
	vs := newVaultStack(t,
		"ORK_DEPLOYMENT_NAME="+deployment, "ORK_BUILD_ID="+build,
		"orker:ORK_DEPLOYMENT_NAME="+deployment, "orker:ORK_BUILD_ID="+build,
		"ORK_PAYLOAD_ENCRYPTION_ENABLED=true",
		"ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES="+engineKey,
		"ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS=vault payload-keys transit/ork-default",
	)
	vs.cli("release", "promote", build, "--yes")
	vs.do("POST", "sys/mounts/transit", map[string]any{"type": "transit"})
	vs.do("POST", "transit/keys/ork-default", map[string]any{})
	vs.do("PUT", "sys/policies/acl/payload-keys", map[string]string{"policy": `path "transit/datakey/plaintext/ork-default" { capabilities = ["update"] }
path "transit/decrypt/ork-default" { capabilities = ["update"] }`})
	// The namespace's key user, exactly: a glob would admit its tasks too.
	vs.role("payload-keys", map[string]any{"bound_claims_type": "string",
		"bound_claims":   map[string]string{"sub": "ork:namespace:sealed:payload-keys"},
		"token_policies": []string{"payload-keys"}})

	vs.cli("namespace", "create", "sealed")
	document := filepath.Join(t.TempDir(), "sealed.ork.yaml")
	must.OK(t, os.WriteFile(document, []byte(`apiVersion: orkstack/v1
kind: Automation
namespace: sealed

settings:
  identity:
    audiences:
      - `+identityE2EAudience+`
      - `+vaultAudience+`
    payload_encryption:
      provider: vault
      principal: payload-keys
      key: transit/ork-default
`), 0o600))
	vs.cli("automation", "apply", document)

	raw := make([]byte, 12)
	_, _ = rand.Read(raw)
	canary := "sealed-canary-" + hex.EncodeToString(raw)
	vs.create("sealed", "sealed", orkflowHeader("sealed", "inputs:\n  canary:\n    type: string\n")+`  - id: echo
    uses: shell
    timeout_seconds: 120
    with:
      op: script
      interpreter: sh
      script: |
        printf '%s' {{ sh .inputs.canary }} > /orkstack/output/artifacts/seen.txt
`)
	id := parseRunID(t, vs.cli("-n", "sealed", "run", "submit", "sealed", "--input", "canary="+canary))
	vs.try("-n", "sealed", "run", "watch", id)
	run := vs.get("sealed", id)
	vs.succeeded(run)

	// What the engine read back is the run's own data, in plaintext.
	if got := run.GetInput().GetData().AsMap()["canary"]; got != canary {
		t.Fatalf("the run's input reads %v, want the canary", got)
	}
	// The Orker opened the task's sealed input, and the engine its sealed
	// result.
	if got := vs.artifact("sealed", id, "echo", "seen.txt"); got != canary {
		t.Fatalf("the task saw %q, want the canary", got)
	}
	if got, ok := taskOf(t, run, "echo").GetOutput().GetData().AsMap()["exitCode"]; !ok || got != float64(0) {
		t.Fatalf("the task's values read exitCode %v (%v)", got, ok)
	}
	if events, _, _ := vs.try("-n", "sealed", "run", "watch", id, "--json"); !strings.Contains(events, canary) || !strings.Contains(events, "RUN_SUCCEEDED") {
		t.Fatalf("the run's events hold no canary or no ending:\n%s", events)
	}

	// The cluster holds none of it, and the run's start was sealed.
	history := vs.historyOf(id)
	for _, e := range history {
		b, err := proto.Marshal(e)
		must.OK(t, err)
		if bytes.Contains(b, []byte(canary)) {
			t.Fatalf("event %d (%v) of the run's history holds the canary in plaintext", e.GetEventId(), e.GetEventType())
		}
	}
	started := history[0].GetWorkflowExecutionStartedEventAttributes()
	if started == nil || len(started.GetInput().GetPayloads()) == 0 {
		t.Fatalf("the run's history opens with %v", history[0].GetEventType())
	}
	for i, p := range started.GetInput().GetPayloads() {
		if !payloadcrypt.IsSealed(p) {
			t.Fatalf("the run's start argument %d is not sealed: %q", i, p.GetMetadata()["encoding"])
		}
	}

	// The archive the engine wrote from that history holds the run.
	bundle := filepath.Join(t.TempDir(), "evidence.tar")
	deadline := time.Now().Add(90 * time.Second)
	for {
		_, stderr, code := vs.try("-n", "sealed", "run", "evidence", "export", id, "--output", bundle)
		if code == 0 {
			break
		}
		if !strings.Contains(stderr, "not yet archived") || time.Now().After(deadline) {
			t.Fatalf("export run %s's evidence: exit %d: %s", id, code, stderr)
		}
		time.Sleep(250 * time.Millisecond)
	}
	var archived bool
	for name, body := range bundleEntries(t, bundle) {
		if strings.HasSuffix(name, "run.jsonl") {
			archived = bytes.Contains(body, []byte(canary)) && bytes.Contains(body, []byte("RUN_SUCCEEDED"))
		}
	}
	if !archived {
		t.Fatal("the run's archive, as its evidence exports it, holds no canary or no ending")
	}
}
