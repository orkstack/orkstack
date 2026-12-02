//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/vaulttest"
)

// vaultAudience is the audience the stack's vault provider declares, which
// its Vault role binds.
const vaultAudience = "vault.internal"

// vaultStack is an identity stack whose engines and Orker declare a vault
// provider, a real Vault development server (vaulttest, the image
// deploy/vault-image.txt pins) that trusts the engines' identity issuer,
// with leased KV, a secret, a policy that reads it and a role that logs in
// as it; and the namespace default grants it to every Orkflow as
// vault-app. A task names it as a credential of grant vault-app.
type vaultStack struct {
	*identityStack
	v *vaulttest.Vault
	// secret is the value of kv/app's password, a canary of this test's.
	secret string
}

func newVaultStack(t *testing.T, more ...string) *vaultStack {
	t.Helper()
	root, err := dextest.RepoRoot(".")
	must.OK(t, err)
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	start, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	v, err := vaulttest.Start(start, vaulttest.Options{Root: root, Dir: t.TempDir(), ProofID: id, Owner: dextest.ProcessOwner(), LeasedKV: true})
	if errors.Is(err, vaulttest.ErrNoImage) && os.Getenv("ORK_REQUIRE_INFRA") != "1" {
		t.Skip(err) // under ORK_REQUIRE_INFRA=1 it fails below
	}
	must.OK(t, err)
	t.Cleanup(func() {
		if t.Failed() {
			if out, err := exec.Command("docker", "logs", "--tail", "60", v.ID).CombinedOutput(); err == nil {
				t.Logf("Vault's log:\n%s", out)
			}
		}
		stop, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := v.Stop(stop); err != nil {
			t.Error(err)
		}
	})
	providers := "ORK_PROVIDERS=providers:\n  vault:\n    type: vault\n    address: " + v.Address + "\n    audience: " + vaultAudience +
		"\n    ca_file: " + v.CAFile + "\n"
	s := newIdentityStack(t, append([]string{providers, "orker:" + providers}, more...)...)

	canary := make([]byte, 12)
	_, _ = rand.Read(canary)
	vs := &vaultStack{identityStack: s, v: v, secret: "vault-canary-" + hex.EncodeToString(canary)}
	vs.do("POST", "sys/auth/jwt", map[string]any{"type": "jwt"})
	vs.do("POST", "auth/jwt/config", map[string]any{"jwt_validation_pubkeys": []string{engineSigningPublicKey(t, filepath.Dir(s.token))},
		"bound_issuer": identityE2EIssuer})
	vs.do("POST", "sys/mounts/kv", map[string]any{"type": "kv", "options": map[string]string{"version": "1"}})
	vs.do("POST", "kv/app", map[string]any{"password": vs.secret, "ttl": "10m"})
	vs.do("PUT", "sys/policies/acl/app", map[string]string{"policy": `path "kv/*" { capabilities = ["read"] }`})
	vs.role("app", nil)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience, "--audience", vaultAudience,
		"--grant", "vault-app=vault:app", "--grant-orkflow", "vault-app=*")
	return vs
}

func (vs *vaultStack) do(method, path string, in any) {
	vs.t.Helper()
	_, err := vs.v.Do(vs.ctx, method, path, in)
	must.OKf(vs.t, err, "vault %s %s", method, path)
}

// role writes Vault role name, which a token of the engines' issuer with the
// provider's audience logs in as, with policy app; more replaces its keys.
func (vs *vaultStack) role(name string, more map[string]any) {
	vs.t.Helper()
	role := map[string]any{"role_type": "jwt", "user_claim": "sub", "bound_audiences": []string{vaultAudience},
		"bound_claims_type": "glob", "bound_claims": map[string]string{"sub": "ork:namespace:default:*"},
		"token_ttl": "10m", "token_max_ttl": "30m", "token_policies": []string{"app", "default"}}
	for k, v := range more {
		role[k] = v
	}
	vs.do("POST", "auth/jwt/role/"+name, role)
}

// engineSigningPublicKey is the PEM public key of the engines' identity
// signing key, which devtoken wrote into dir.
func engineSigningPublicKey(t *testing.T, dir string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "engine-signing.key"))
	must.OK(t, err)
	block, _ := pem.Decode(raw)
	if block == nil {
		t.Fatal("the engines' signing key holds no PEM block")
	}
	var key any
	if key, err = x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
		key, err = x509.ParseECPrivateKey(block.Bytes)
	}
	must.OKf(t, err, "parse the engines' signing key")
	signer, ok := key.(interface{ Public() any })
	if !ok {
		t.Fatalf("the engines' signing key is a %T", key)
	}
	der, err := x509.MarshalPKIXPublicKey(signer.Public())
	must.OK(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

// holdsVaultSecret is a container task that holds credential db, Vault's
// kv/app through grant vault-app, and prints its password, which the logs
// mask, and writes its length as artifact length.txt; then runs script.
func holdsVaultSecret(id, more string, script ...string) string {
	tail := ""
	for _, line := range script {
		tail += "        " + line + "\n"
	}
	return `  - id: ` + id + `
    uses: shell
` + more + `    timeout_seconds: 180
    credentials:
      - name: db
        grant: vault-app
        path: kv/app
    with:
      op: script
      interpreter: sh
      script: |
        password="$(cat /orkstack/credentials/db/password)"
        echo "holding $password"
        printf '%s' "${#password}" > /orkstack/output/artifacts/length.txt
` + tail
}

// TestIntegration_ACredentialFromVault is a task that holds a Vault
// credential, end to end: the Orker logs in to a real Vault with the
// attempt's identity token, reads the leased secret into
// /orkstack/credentials/db/, and the task reads it; its value is masked in
// the task's logs, and the run succeeds.
func TestIntegration_ACredentialFromVault(t *testing.T) {
	vs := newVaultStack(t)
	vs.create("default", "reads", orkflowHeader("reads", "")+holdsVaultSecret("read", ""))
	run := vs.run("default", "reads")
	vs.succeeded(run)
	if got := vs.artifact("default", run.GetId(), "read", "length.txt"); got != strconv.Itoa(len(vs.secret)) {
		t.Fatalf("the task read a password of %s bytes; Vault holds one of %d", got, len(vs.secret))
	}
	logs := vs.cli("-n", "default", "run", "logs", run.GetId(), "--task", "read")
	if !strings.Contains(logs, "holding ***") || strings.Contains(logs, vs.secret) {
		t.Fatalf("the task's logs: %s", strings.ReplaceAll(logs, vs.secret, "<the secret>"))
	}
	if got := taskOf(t, run, "read").GetStatus(); got != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the task is %v", got)
	}
}
