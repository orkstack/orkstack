//go:build integration

package main

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_SourceStackTool_StartPublishStop drives test/tools/sourcestack,
// the tool the Playwright specs start their event-source stack with, as they
// do: start prints the stack once it is up; status waits for a source to be
// ACTIVE; publish hands it a message, which is accepted; and stop ends
// everything the stack started: its serve, its engines and its containers.
func TestIntegration_SourceStackTool_StartPublishStop(t *testing.T) {
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStoreForIdempotency(t, cfg)
	requireTemporal(t, temporalAddress())
	tool := testbin.Path(t, "./test/tools/sourcestack")
	orkctl, ork, _ := releaseBinaries(t)
	bin := t.TempDir()
	for name, path := range map[string]string{"ork": ork, "orkctl": orkctl, "devtoken": testbin.Path(t, "./test/tools/devtoken"),
		"orker-static": testbin.StaticPath(t, "./cmd/orker")} {
		must.OK(t, os.Symlink(path, filepath.Join(bin, name)))
	}
	dir := filepath.Join(t.TempDir(), "stack")
	owner := fmt.Sprintf("host:%d:%s", os.Getpid(), processStartTime(t))
	env := []string{"ORK_TEST_BIN_DIR=" + bin, "ORK_TEMPORAL_ADDRESS=" + temporalAddress(), "ORK_S3_ENDPOINT=" + cfg.S3Endpoint}
	ctx := t.Context()
	runTool := func(args ...string) (string, string, int) {
		stdout, stderr, code := runBinaryWithEnv(ctx, t, tool, repoRoot(t), env, args...)
		t.Logf("$ sourcestack %s\n%s%s(exit %d)", strings.Join(args, " "), stdout, stderr, code)
		return stdout, stderr, code
	}
	t.Cleanup(func() {
		// t.Context is cancelled before cleanups run: the last stop, which
		// finds nothing to end when the test reached its own, has a context
		// of its own.
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if stdout, stderr, code := runBinaryWithEnv(cleanup, t, tool, repoRoot(t), env, "stop", dir); code != 0 {
			t.Errorf("the cleanup's stop: exit %d\n%s%s", code, stdout, stderr)
		}
		if log, err := os.ReadFile(filepath.Join(dir, "serve.log")); err == nil {
			t.Logf("serve log:\n%s", sourcestack.TokenShape.ReplaceAllString(string(log), "<token>"))
		}
	})

	stdout, stderr, code := runTool("start", "-dir", dir, "-namespace", isolatedNamespace()+"-tool",
		"-bucket", os.Getenv("ORK_S3_BUCKET"), "-name", "tool", "-owner", owner)
	if code != 0 {
		t.Fatalf("start: exit %d: %s", code, stderr)
	}
	var ready struct {
		ID          string            `json:"id"`
		Engines     map[string]string `json:"engines"`
		AdminToken  string            `json:"admin_token_file"`
		Release     string            `json:"release"`
		SourceImage string            `json:"source_image"`
	}
	must.OKf(t, json.Unmarshal([]byte(stdout), &ready), "start's line: %s", stdout)
	if ready.ID != dir || len(ready.Engines) != 2 || ready.Release != sourcestack.Release || ready.AdminToken == "" || ready.SourceImage == "" {
		t.Fatalf("start printed %+v", ready)
	}
	cli := func(args ...string) string {
		out, errOut, code := sourcestack.RunCLI(ctx, orkctl, repoRoot(t), ready.Engines["ork-a"], ready.AdminToken, args...)
		if code != 0 {
			t.Fatalf("orkctl %s: exit %d: %s", strings.Join(args, " "), code, errOut)
		}
		return out
	}
	flow := filepath.Join(t.TempDir(), "on-message.ork.yaml")
	must.OK(t, os.WriteFile(flow, []byte(sourcestack.EchoOrkflowYAML("on-message")), 0o644))
	cli("orkflow", "create", flow)
	doc := filepath.Join(t.TempDir(), "orders.evs.yaml")
	must.OK(t, os.WriteFile(doc, []byte(sourcestack.SourceDocYAML("orders", "on-message", ready.SourceImage, "instances: 1\n")), 0o644))
	cli("event-source", "create", "orders", "--file", doc)

	if _, stderr, code := runTool("status", "-timeout", "3m", dir, "orders"); code != 0 {
		t.Fatalf("status: exit %d: %s", code, stderr)
	}
	body := filepath.Join(t.TempDir(), "body")
	must.OK(t, os.WriteFile(body, []byte("hello"), 0o644))
	if _, stderr, code := runTool("publish", dir, "orders", "m1", body); code != 0 {
		t.Fatalf("publish: exit %d: %s", code, stderr)
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		resp := &orkstackv1.ListReceiptsResponse{}
		must.OK(t, api.UnmarshalJSON([]byte(cli("event-source", "receipts", "orders", "--json")), resp))
		if len(resp.GetReceipts()) == 1 && resp.GetReceipts()[0].GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the published message was never accepted: %v", resp.GetReceipts())
		}
		time.Sleep(time.Second)
	}
	src := &orkstackv1.GetEventSourceResponse{}
	must.OK(t, api.UnmarshalJSON([]byte(cli("event-source", "get", "orders", "--json")), src))
	sourceID := src.GetEventSource().GetId()

	pidLine, err := os.ReadFile(filepath.Join(dir, "serve.pid"))
	must.OK(t, err)
	pid, err := strconv.Atoi(strings.Fields(string(pidLine))[0])
	must.OK(t, err)
	if _, stderr, code := runTool("stop", dir); code != 0 {
		t.Fatalf("stop: exit %d: %s", code, stderr)
	}
	if _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); err == nil {
		t.Fatalf("serve %d still runs after stop", pid)
	}
	if rows, err := sourcestack.Containers(ctx, sourceID); err != nil || len(rows) != 0 {
		t.Fatalf("after stop, source %s has containers %v (%v)", sourceID, rows, err)
	}
	for name, url := range ready.Engines {
		if conn, err := net.DialTimeout("tcp", strings.TrimPrefix(url, "http://"), time.Second); err == nil {
			_ = conn.Close()
			t.Fatalf("engine %s still answers at %s after stop", name, url)
		}
	}
}
