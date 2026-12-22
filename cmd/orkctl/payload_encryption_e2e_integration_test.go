//go:build integration

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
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
		// A small history budget, so a run of a few tasks carries on.
		"ORK_CONTINUATION_EVENTS=50",
	)
	vs.cli("release", "promote", build, "--yes")
	vs.do("POST", "sys/mounts/transit", map[string]any{"type": "transit"})
	vs.do("POST", "transit/keys/ork-default", map[string]any{})
	vs.do("PUT", "sys/policies/acl/payload-keys", map[string]string{"policy": `path "transit/datakey/plaintext/ork-default" { capabilities = ["update"] }
path "transit/decrypt/ork-default" { capabilities = ["update"] }`})
	// The namespace's key user, exactly: a glob would admit its tasks too.
	vs.role("payload-keys", map[string]any{"bound_claims_type": "string",
		"bound_claims":   map[string]string{"sub": "ork:namespace:default:payload-keys"},
		"token_policies": []string{"payload-keys"}})

	document := filepath.Join(t.TempDir(), "default.ork.yaml")
	must.OK(t, os.WriteFile(document, []byte(`apiVersion: orkstack/v1
kind: Automation
namespace: default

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
	vs.create("default", "sealed", orkflowHeader("sealed", "inputs:\n  canary:\n    type: string\n")+`  - id: echo
    uses: shell
    timeout_seconds: 120
    with:
      op: script
      interpreter: sh
      script: |
        printf '%s' {{ sh .inputs.canary }} > /orkstack/output/artifacts/seen.txt
`)
	id := parseRunID(t, vs.cli("-n", "default", "run", "submit", "sealed", "--input", "canary="+canary))
	vs.try("-n", "default", "run", "watch", id)
	run := vs.get("default", id)
	vs.succeeded(run)

	// What the engine read back is the run's own data, in plaintext.
	if got := run.GetInput().GetData().AsMap()["canary"]; got != canary {
		t.Fatalf("the run's input reads %v, want the canary", got)
	}
	// The Orker opened the task's sealed input, and the engine its sealed
	// result.
	if got := vs.artifact("default", id, "echo", "seen.txt"); got != canary {
		t.Fatalf("the task saw %q, want the canary", got)
	}
	if got, ok := taskOf(t, run, "echo").GetOutput().GetData().AsMap()["exit_code"]; !ok || got != float64(0) {
		t.Fatalf("the task's values read exit_code %v (%v)", got, ok)
	}
	if events, _, _ := vs.try("-n", "default", "run", "watch", id, "--json"); !strings.Contains(events, canary) || !strings.Contains(events, "RUN_SUCCEEDED") {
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
	exportedRun(t, vs, id, canary, "RUN_SUCCEEDED")

	// AGENTS.md §11 Gate 3: an encrypted run that carried on into a new
	// history fails, its evidence is exported, it is resumed, and its
	// evidence exported again. Its last task fails unless a resume runs it:
	// a task a resume runs again has an idempotency key of its own (@r).
	const chain = 8
	var tasks strings.Builder
	for i := 1; i <= chain; i++ {
		fmt.Fprintf(&tasks, "  - id: c%d\n    uses: shell\n    timeout_seconds: 120\n    with:\n      op: script\n      interpreter: sh\n      script: \"true\"\n", i)
		if i > 1 {
			fmt.Fprintf(&tasks, "    needs: [c%d]\n", i-1)
		}
	}
	fmt.Fprintf(&tasks, "  - id: last\n    uses: shell\n    timeout_seconds: 120\n    needs: [c%d]\n    with:\n      op: script\n      interpreter: sh\n      script: |\n        grep -q '@r' /orkstack/input/task.json\n", chain)
	vs.create("default", "carried", orkflowHeader("carried", "inputs:\n  canary:\n    type: string\n")+tasks.String())
	carried := parseRunID(t, vs.cli("-n", "default", "run", "submit", "carried", "--input", "canary="+canary))
	vs.try("-n", "default", "run", "watch", carried)
	if got := vs.get("default", carried); got.GetStatus() != orkstackv1.Status_STATUS_FAILED || taskOf(t, got, "last").GetStatus() != orkstackv1.Status_STATUS_FAILED {
		t.Fatalf("run %s is %v, task last %v; want it failed at its last task", carried, got.GetStatus(), taskOf(t, got, "last").GetStatus())
	}
	// It carried on: the history the cluster holds now is not its first.
	history = vs.historyOf(carried)
	if len(history) == 0 {
		t.Fatalf("run %s has no history", carried)
	}
	if first := history[0].GetWorkflowExecutionStartedEventAttributes(); first.GetContinuedExecutionRunId() == "" {
		t.Fatalf("run %s never carried on into a new history", carried)
	}
	// Its evidence holds every history's events, its first task's among
	// them, read from the sealed segments it carried on from: one unbroken
	// sequence from its first event to its ending, with no gap or loss.
	before := exportedRun(t, vs, carried, canary, "RUN_FAILED", `"c1"`)
	requireUnbrokenEvents(t, before)
	if bytes.Contains(before, []byte("RUN_RESUMED")) {
		t.Fatal("the failed run's evidence says it was resumed")
	}
	vs.cli("-n", "default", "run", "resume", carried, "--yes", "--wait")
	run = vs.get("default", carried)
	vs.succeeded(run)
	if got := run.GetInput().GetData().AsMap()["canary"]; got != canary {
		t.Fatalf("the resumed run's input reads %v, want the canary", got)
	}
	// The cluster's current history, the one the resume's reset made, is
	// sealed too; the earlier ones are the segments above.
	for _, e := range vs.historyOf(carried) {
		b, err := proto.Marshal(e)
		must.OK(t, err)
		if bytes.Contains(b, []byte(canary)) {
			t.Fatalf("event %d (%v) of the history the reset made holds the canary in plaintext", e.GetEventId(), e.GetEventType())
		}
	}
	exportedRun(t, vs, carried, canary, `"c1"`, "RUN_RESUMED", "RUN_SUCCEEDED")
}

// exportedRun is run id's archived events, as its evidence bundle exports
// them, once they hold every one of want: an archive is written after a run
// ends, and written again once a resumed run ends again.
func exportedRun(t *testing.T, vs *vaultStack, id string, want ...string) []byte {
	t.Helper()
	bundle := filepath.Join(t.TempDir(), "evidence.tar")
	deadline := time.Now().Add(90 * time.Second)
	for {
		// An archive is rewritten while a resumed run ends again, and an
		// export in that window may fail; only the deadline ends the wait.
		_, stderr, code := vs.try("-n", "default", "run", "evidence", "export", id, "--output", bundle)
		if code != 0 && time.Now().After(deadline) {
			t.Fatalf("export run %s's evidence: exit %d: %s", id, code, stderr)
		}
		var events []byte
		if code == 0 {
			for name, body := range bundleEntries(t, bundle) {
				if strings.HasSuffix(name, "run.jsonl") {
					events = body
				}
			}
			missing := slices.IndexFunc(want, func(w string) bool { return !bytes.Contains(events, []byte(w)) })
			if missing < 0 {
				return events
			}
			if time.Now().After(deadline) {
				t.Fatalf("run %s's evidence holds no %s:\n%s", id, want[missing], events)
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// requireUnbrokenEvents holds an archive's run.jsonl to one unbroken event
// sequence from 1, with no gap or loss line: a run never resumed, whose
// earlier histories were read back whole.
func requireUnbrokenEvents(t *testing.T, archive []byte) {
	t.Helper()
	var next int64 = 1
	for i, line := range bytes.Split(bytes.TrimSpace(archive), []byte("\n")) {
		var record struct {
			Kind  string `json:"kind"`
			Event struct {
				Sequence int64 `json:"sequence,string"`
			} `json:"event"`
		}
		must.OKf(t, json.Unmarshal(line, &record), "archive line %d", i+1)
		switch record.Kind {
		case "run":
		case "event":
			if record.Event.Sequence != next {
				t.Fatalf("archive line %d is event %d, want %d:\n%s", i+1, record.Event.Sequence, next, archive)
			}
			next++
		default:
			t.Fatalf("archive line %d is a %q line, want none in an unbroken run:\n%s", i+1, record.Kind, archive)
		}
	}
	if next == 1 {
		t.Fatalf("the archive holds no event:\n%s", archive)
	}
}
