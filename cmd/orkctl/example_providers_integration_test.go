//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/mototest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/vaulttest"
)

// providerExamplesProven names, for each shipped example that reads a
// provider through a grant, the test that validates it and runs it as
// shipped, in the namespace its header names.
// TestIntegration_EveryExampleValidatesClean (E1) and
// TestIntegration_ExamplesRunWithNoInputs (E13) use a namespace whose
// identity policy grants nothing, on a stack that declares no provider, and
// refuse such an example this map does not name.
var providerExamplesProven = map[string]string{
	"aws-credentials.ork.yaml":    "TestIntegration_ProviderExamplesRunAsShipped",
	"secrets-from-aws.ork.yaml":   "TestIntegration_ProviderExamplesRunAsShipped",
	"secrets-from-kms.ork.yaml":   "TestIntegration_ProviderExamplesRunAsShipped",
	"secrets-from-vault.ork.yaml": "TestIntegration_ProviderExamplesRunAsShipped",
	"vault-credentials.ork.yaml":  "TestIntegration_ProviderExamplesRunAsShipped",
}

// exampleSecretFloor is the Orker floor `make up` and the quickstart give
// the provider examples (scripts/stack.sh's EXAMPLE_SECRET_FLOOR, comma-joined).
const exampleSecretFloor = "env:EXAMPLE_*,aws:sts:arn:aws:iam::123456789012:role/orkstack-examples," +
	"aws:ssm:/orkstack/examples/*,aws:secretsmanager:orkstack/examples/*,aws:kms:alias/orkstack-dev,vault:auth:orkstack-examples," +
	"vault:secret/data/orkstack/*,vault:kv/orkstack/*,vault:aws/creds/orkstack-examples"

// The provider examples, run as a reader runs them on `make up`: a real Moto
// and a real Vault development server (the images deploy/ pins), seeded by
// the stack's own scripts/dev-seed.sh; engines and an Orker that declare the
// stack's two providers and its floor; examples/automation/providers.ork.yaml
// applied as shipped; and each example created in its namespace from its
// file and submitted with no inputs. Each ends as examples/README.md says,
// and its log shows every secret it read masked.
func TestIntegration_ProviderExamplesRunAsShipped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	// Vault's aws secrets engine reaches Moto where the host publishes it on
	// the bridge, as the stack's Vault reaches the stack's Moto by name.
	gateway := bridgeGateway(ctx, t)
	m, err := mototest.StartPublished(ctx, root, id, dextest.ProcessOwner(), gateway)
	if errors.Is(err, mototest.ErrAbsent) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := m.Stop(stop); err != nil {
			t.Errorf("stop Moto: %v", err)
		}
	})
	v, err := vaulttest.Start(ctx, vaulttest.Options{Root: root, Dir: t.TempDir(), ProofID: id, Owner: dextest.ProcessOwner()})
	if errors.Is(err, vaulttest.ErrNoImage) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := v.Stop(stop); err != nil {
			t.Error(err)
		}
	})

	// The stack's providers document, with Moto and Vault where this test
	// runs them.
	providers := "ORK_PROVIDERS=providers:\n" +
		"  aws:\n    type: aws\n    region: us-east-1\n    sts_endpoint: " + m.URL() + "\n    endpoint: " + m.URL() + "\n" +
		"  vault:\n    type: vault\n    address: " + v.Address + "\n    audience: vault.orkstack.invalid\n    ca_file: " + v.CAFile +
		"\n    kv2_mounts:\n      - secret\n"
	s := newIdentityStack(t, providers, "orker:"+providers,
		"orker:ORK_ORKER_SECRET_SCHEMES=env,file,aws,vault", "orker:ORK_ORKER_SECRET_ALLOW="+exampleSecretFloor)

	// The stack's own seed, as `make up` runs it, trusting this stack's
	// engine signing key (devtoken writes its public half beside it).
	seed := filepath.Join(root, "scripts", "dev-seed.sh")
	stdout, stderr, code := runBinaryWithEnv(ctx, t, "sh", root, []string{
		"ORK_DEV_SEED_NATS=0",
		"ORK_DEV_MOTO_URL=" + m.URL(),
		"ORK_DEV_VAULT_URL=" + v.Address,
		"ORK_DEV_VAULT_TOKEN=" + v.RootToken(),
		"ORK_DEV_VAULT_CACERT=" + v.CAFile,
		"ORK_DEV_VAULT_JWT_PUBKEY=" + filepath.Join(filepath.Dir(s.token), "engine-signing.pub.pem"),
		"ORK_DEV_VAULT_MOTO_URL=http://" + m.Published,
		"ORK_DEV_IDENTITY_ISSUER=" + identityE2EIssuer,
	}, seed)
	if code != 0 {
		t.Fatalf("scripts/dev-seed.sh exit %d:\n%s%s", code, v.Redact([]byte(stdout)), v.Redact([]byte(stderr)))
	}
	t.Logf("scripts/dev-seed.sh:\n%s", v.Redact([]byte(stdout)))

	s.cli("automation", "apply", filepath.Join(root, "examples", "automation", "providers.ork.yaml"))

	// secrets-from-kms as its header asks a reader to make it: a ciphertext
	// of the stack's key, for the namespace providers, in place of the
	// placeholder.
	kms := filepath.Join(t.TempDir(), "secrets-from-kms.ork.yaml")
	shipped, err := os.ReadFile(filepath.Join(root, "examples", "secrets-from-kms.ork.yaml"))
	must.OK(t, err)
	placeholder := regexp.MustCompile(`(?m)^(\s+ciphertext: ).*$`)
	if n := len(placeholder.FindAll(shipped, -1)); n != 1 {
		t.Fatalf("examples/secrets-from-kms.ork.yaml holds %d ciphertext lines, want 1", n)
	}
	blob := motoEncrypt(ctx, t, m.URL(), "alias/orkstack-dev", "hello from kms", map[string]string{"ork:namespace": "providers"})
	must.OK(t, os.WriteFile(kms, placeholder.ReplaceAll(shipped, []byte("${1}"+blob)), 0o644))

	// Each example as its README row says: the run and every task
	// SUCCEEDED, and each line of its log that names a secret shows it
	// masked.
	covered := map[string]bool{}
	for _, tc := range []struct {
		name  string
		tasks []string
		logs  map[string][]string
		// file is the document to create, when it is not the shipped one.
		file string
	}{
		{"secrets-from-aws", []string{"read"}, map[string][]string{
			"read": {"greeting: 26 bytes, ***", "api-token: 32 bytes, ***", "db-password: 34 bytes, ***"},
		}, ""},
		{"secrets-from-kms", []string{"read"}, map[string][]string{
			"read": {"greeting: 14 bytes, ***"},
		}, kms},
		{"aws-credentials", []string{"keys"}, map[string][]string{
			"keys": {"its secret key, masked: ***", "an identity token for dev.orkstack.invalid: ***"},
		}, ""},
		{"secrets-from-vault", []string{"read", "login"}, map[string][]string{
			"read":  {"password: 35 bytes, ***"},
			"login": {"masked: ***"},
		}, ""},
		{"vault-credentials", []string{"keys"}, map[string][]string{
			"keys": {"its secret masked: ***"},
		}, ""},
	} {
		covered[tc.name+".ork.yaml"] = true
		t.Run(tc.name, func(t *testing.T) {
			s.t = t
			defer func() { s.t = s.parent }()
			if _, ok := providerExamplesProven[tc.name+".ork.yaml"]; !ok {
				t.Fatalf("%s is not in providerExamplesProven", tc.name)
			}
			// The shipped document validates in its namespace with one
			// warning, the one its automation document's header states: the
			// stack's one pool, main, is every namespace's, so its identity
			// task's pool is one other namespaces may use.
			shippedFile := filepath.Join(root, "examples", tc.name+".ork.yaml")
			wf, err := dsl.CompileFile(shippedFile)
			must.OKf(t, err, "compile %s", shippedFile)
			out := s.cli("-n", "providers", "orkflow", "validate", shippedFile)
			valid := fmt.Sprintf("Valid orkflow %s (version %s), 1 warning\n", wf.GetName(), wf.GetVersion())
			if !strings.HasSuffix(out, valid) || strings.Count(out, "warning  ") != 1 ||
				!regexp.MustCompile(`warning  tasks\[\d+\]\.pool: task "[a-z-]+" holds an identity on pool "main", which \d+ namespaces may use`).MatchString(out) {
				t.Fatalf("validate %s in the namespace providers printed\n%s\nwant %q after exactly one warning, that pool main is shared", tc.name, out, valid)
			}
			file := tc.file
			if file == "" {
				file = shippedFile
			}
			s.cli("-n", "providers", "orkflow", "create", file)
			run := s.run("providers", tc.name)
			s.succeeded(run)
			for _, task := range tc.tasks {
				requireTaskStatus(t, run, task, orkstackv1.Status_STATUS_SUCCEEDED)
			}
			for task, lines := range tc.logs {
				logs := s.cli("-n", "providers", "run", "logs", run.GetId(), "-t", task)
				for _, line := range lines {
					if !strings.Contains(logs, line) {
						t.Fatalf("%s's log does not show %q:\n%s", task, line, logs)
					}
				}
				for _, value := range []string{"ssm-example-token-guards-nothing", "sm-example-password-guards-nothing",
					"kv1-example-password-guards-nothing", "hello from parameter store", "hello from kms"} {
					if strings.Contains(logs, value) {
						t.Fatalf("%s's log shows a secret's value %q", task, value)
					}
				}
			}
		})
	}
	// The sweeps leave every example this map names to this test, so each is
	// validated and run here.
	for file, proven := range providerExamplesProven {
		if proven == "TestIntegration_ProviderExamplesRunAsShipped" && !covered[file] {
			t.Errorf("providerExamplesProven names %s, but this test neither validates nor runs it", file)
		}
	}
}

// motoEncrypt is plaintext encrypted by Moto's KMS under key with context,
// as KMS's CiphertextBlob: base64 on one line.
func motoEncrypt(ctx context.Context, t *testing.T, url, key, plaintext string, context map[string]string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{"KeyId": key, "Plaintext": base64.StdEncoding.EncodeToString([]byte(plaintext)), "EncryptionContext": context})
	must.OK(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/", bytes.NewReader(body))
	must.OK(t, err)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "TrentService.Encrypt")
	// Moto routes by the service this names and checks no signature.
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/kms/aws4_request, SignedHeaders=host, Signature=x")
	resp, err := http.DefaultClient.Do(req)
	must.OK(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	must.OK(t, err)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Moto's KMS Encrypt answered %d: %s", resp.StatusCode, raw)
	}
	var out struct{ CiphertextBlob string }
	must.OKf(t, json.Unmarshal(raw, &out), "Moto's KMS Encrypt answer: %s", raw)
	if out.CiphertextBlob == "" {
		t.Fatalf("Moto's KMS Encrypt answer holds no CiphertextBlob: %s", raw)
	}
	return out.CiphertextBlob
}
