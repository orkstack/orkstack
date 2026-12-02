//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_AccessDocumentAppliesAndExports runs the access document
// end to end against an engine that enforces authentication, through the
// proof's own binaries: orkctl access apply writes a kind: Access file one
// write at a time, a second replica decides from what was written,
// orkctl access export prints it back, and that export applied with --check
// plans no change. A change to the file is drift (exit 4), and its apply
// lands.
func TestIntegration_AccessDocumentAppliesAndExports(t *testing.T) {
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStoreForIdempotency(t, cfg)
	address := temporalAddress()
	requireTemporal(t, address)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	root := repoRoot(t)
	orkctl := testbin.Path(t, "./cmd/orkctl")
	var transcript strings.Builder
	t.Cleanup(func() { proof.Write(t, "orkctl", "access-document", []byte(transcript.String())) })

	dir := t.TempDir()
	devtoken := testbin.Path(t, "./test/tools/devtoken")
	sign := func(args ...string) {
		t.Helper()
		if _, stderr, code := runBinary(ctx, t, devtoken, root, args...); code != 0 {
			t.Fatalf("devtoken %v: exit %d: %s", args, code, stderr)
		}
	}
	admin, reader := filepath.Join(dir, "admin.token"), filepath.Join(dir, "reader.token")
	sign("init", "-dir", dir)
	sign("sign", "-dir", dir, "-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "admin", "-ttl", "1h", "-out", admin)
	sign("sign", "-dir", dir, "-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "reader", "-ttl", "1h", "-out", reader)

	namespace := isolatedNamespace()
	dialIsolatedNamespace(ctx, t, address, namespace)
	store := s3scope.Open(t, cfg.S3Endpoint, cfg.S3Bucket)
	env := []string{
		"ORK_HTTP_ADDR=" + listenaddr.Loopback,
		"ORK_TEMPORAL_ADDRESS=" + address,
		"ORK_TEMPORAL_NAMESPACE=" + namespace,
		"ORK_ORKER_QUEUE=ork-access-" + fmt.Sprint(os.Getpid()),
		"ORK_ARTIFACT_BACKEND=s3",
		"ORK_S3_ENDPOINT=" + store.URL,
		"ORK_AUTH_MODE=enforce",
		"ORK_AUTH_ADMINS=claims:dev:sub=admin",
		"ORK_AUTH_ISSUERS=issuers:\n  dev:\n    issuer: orkstack-dev\n    kind: service\n    dedicated: true\n    audiences:\n      - orkstack\n" +
			"    algorithms:\n      - ES256\n    max_lifetime: 2h\n    jwks_file: " + filepath.Join(dir, "dev-issuer.jwks.json") + "\n",
		"ORK_IDENTITY_SIGNING_KEY_FILES=" + filepath.Join(dir, "engine-signing.key"),
		"ORK_IDENTITY_SIGNING_ALGORITHM=ES256",
		"ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED=false",
	}
	replica := func(name string) string {
		return launch(ctx, t, name, testbin.Path(t, "./cmd/ork"), env...).api(ctx, t)
	}
	a, b := replica("ork-a"), replica("ork-b")
	try := func(addr, token string, args ...string) (string, string, int) {
		t.Helper()
		full := append(append([]string{}, args...), "--server", "http://"+addr)
		stdout, stderr, code := runBinaryWithEnv(ctx, t, orkctl, root, []string{"ORK_TOKEN_FILE=" + token}, full...)
		fmt.Fprintf(&transcript, "$ orkctl %s  [replica %s]\n%s(exit %d)\n\n", strings.Join(args, " "), addr, stdout+stderr, code)
		return stdout, stderr, code
	}
	// await polls every second until ok holds, for at most two minutes.
	await := func(what string, ok func() (bool, string)) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for {
			done, saw := ok()
			if done {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("waited for %s; last saw %s", what, saw)
			}
			time.Sleep(time.Second)
		}
	}
	for _, addr := range []string{a, b} {
		await("replica "+addr+" to answer", func() (bool, string) {
			out, errOut, code := try(addr, admin, "whoami")
			return code == 0, out + errOut
		})
	}

	// The positive control: before the document, reader holds nothing.
	if _, errOut, code := try(b, reader, "access", "export"); code == 0 {
		t.Fatalf("reader exported before any binding granted it: %s", errOut)
	}

	doc := `apiVersion: orkstack/v1
kind: Access
roles:
  - name: access-reader
    description: Reads the access document
    permissions:
      - access.read
bindings:
  - name: readers
    role: access-reader
    scope: deployment
    subjects:
      - claims:dev:sub=reader
`
	file := filepath.Join(dir, "access.ork.yaml")
	if err := os.WriteFile(file, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, errOut, code := try(a, admin, "access", "apply", file, "--check"); code != exitApplyCheckChanges {
		t.Fatalf("before apply, --check: exit %d, want %d\n%s%s", code, exitApplyCheckChanges, out, errOut)
	}
	if out, errOut, code := try(a, admin, "access", "apply", file); code != 0 || !strings.Contains(out, "applied 2 changes") {
		t.Fatalf("apply: exit %d\n%s%s", code, out, errOut)
	}

	// The other replica decides from what was written: reader may now read
	// the document there, and its export plans no change on replica a.
	var exported string
	await("replica b to grant reader access.read", func() (bool, string) {
		out, errOut, code := try(b, reader, "access", "export")
		exported = out
		return code == 0, errOut
	})
	if !strings.Contains(exported, "kind: Access") || !strings.Contains(exported, "claims:dev:sub=reader") {
		t.Fatalf("export:\n%s", exported)
	}
	again := filepath.Join(dir, "exported.ork.yaml")
	if err := os.WriteFile(again, []byte(exported), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, errOut, code := try(a, admin, "access", "apply", again, "--check", "--prune"); code != 0 || !strings.Contains(out, "no changes") {
		t.Fatalf("the export, checked: exit %d\n%s%s", code, out, errOut)
	}
	// reader holds access.read and not access.write: it may plan, and may
	// not apply.
	if out, errOut, code := try(b, reader, "access", "apply", again, "--dry-run"); code != 0 {
		t.Fatalf("reader's dry run: exit %d\n%s%s", code, out, errOut)
	}
	changed := filepath.Join(dir, "changed.ork.yaml")
	if err := os.WriteFile(changed, []byte(strings.Replace(doc, "Reads the access document", "Reads access", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, errOut, code := try(b, reader, "access", "apply", changed); code == 0 || !strings.Contains(out+errOut, "permission") {
		t.Fatalf("reader's apply: exit %d\n%s%s", code, out, errOut)
	}
	if out, errOut, code := try(a, admin, "access", "apply", changed); code != 0 || !strings.Contains(out, "applied 1 changes") {
		t.Fatalf("the change: exit %d\n%s%s", code, out, errOut)
	}
	if out, errOut, code := try(b, admin, "access", "apply", changed, "--check"); code != 0 {
		t.Fatalf("the change, checked on the other replica: exit %d\n%s%s", code, out, errOut)
	}
}
