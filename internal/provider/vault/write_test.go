package vault

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/orkstack/orkstack/internal/provider"
)

const writeDeclaration = `address: https://vault.internal:8200
audience: vault.internal
kv2_mounts:
  - secret
write_mounts:
  pki-int: pki
  ssh-client: ssh
  k8s-prod: kubernetes
`

// TestNew_ReadsWriteMounts: the mounts, their kinds, the bound and the
// revoke switch are what an operator is shown; left out, they are the
// defaults.
func TestNew_ReadsWriteMounts(t *testing.T) {
	p, err := declare(t, writeDeclaration+"max_issue_ttl: 12h\nrevoke_issued: true\n")
	if err != nil {
		t.Fatal(err)
	}
	d := p.Describe()
	if d.Fields["write_mounts"] != "k8s-prod=kubernetes, pki-int=pki, ssh-client=ssh" || d.Fields["max_issue_ttl"] != "12h0m0s" || d.Fields["revoke_issued"] != "true" {
		t.Fatalf("described as %+v", d.Fields)
	}
	got := p.(interface{ WriteMounts() []WriteMount }).WriteMounts()
	if want := []WriteMount{{"k8s-prod", "kubernetes"}, {"pki-int", "pki"}, {"ssh-client", "ssh"}}; !slices.Equal(got, want) {
		t.Fatalf("WriteMounts = %v, want %v", got, want)
	}
	vp := testProvider(t).(*vaultProvider)
	if got := vp.WriteMounts(); got == nil || len(got) != 0 {
		t.Fatalf("no write mount = %#v; want an empty list", got)
	}
	if vp.maxIssueTTL != 24*time.Hour || vp.revokeIssued || len(vp.writeMounts) != 0 {
		t.Fatalf("defaults: %s %v %v", vp.maxIssueTTL, vp.revokeIssued, vp.writeMounts)
	}
	if _, ok := testProvider(t).Describe().Fields["write_mounts"]; ok {
		t.Fatal("no write mount is described as one")
	}
}

func TestNew_RefusesWriteMounts(t *testing.T) {
	const ok = "address: https://vault.internal:8200\naudience: vault.internal\n"
	for name, c := range map[string]struct{ body, want string }{
		"a kind it has not":        {ok + "write_mounts:\n  db: database\n", "write_mounts"},
		"a kind in capitals":       {ok + "write_mounts:\n  pki: PKI\n", "write_mounts"},
		"a mount that climbs":      {ok + "write_mounts:\n  a/../b: pki\n", "write_mounts"},
		"a mount with a hash":      {ok + "write_mounts:\n  a#b: pki\n", "write_mounts"},
		"one inside another":       {ok + "write_mounts:\n  pki: pki\n  pki/int: pki\n", "write_mounts"},
		"a KV v2 mount":            {ok + "kv2_mounts:\n  - secret\nwrite_mounts:\n  secret: pki\n", "write_mounts"},
		"inside a KV v2 mount":     {ok + "kv2_mounts:\n  - secret\nwrite_mounts:\n  secret/pki: pki\n", "write_mounts"},
		"Vault's system backend":   {ok + "write_mounts:\n  sys: pki\n", "write_mounts"},
		"under the auth mounts":    {ok + "write_mounts:\n  auth/x: kubernetes\n", "write_mounts"},
		"not a map":                {ok + "write_mounts:\n  - pki\n", "write_mounts"},
		"a bound too short":        {ok + "max_issue_ttl: 10s\n", "max_issue_ttl"},
		"a bound too long":         {ok + "max_issue_ttl: 800h\n", "max_issue_ttl"},
		"a revoke that is no bool": {ok + "revoke_issued: sometimes\n", "revoke_issued"},
	} {
		if _, err := declare(t, c.body); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v; want a refusal naming %s", name, err, c.want)
		}
	}
}

func writeProvider(t testing.TB) provider.Provider {
	t.Helper()
	p, err := declare(t, writeDeclaration)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestParse_WriteMounts: a path under a write mount has its kind's one
// shape, is a credential, and takes only its kind's keys; params anywhere
// else are refused.
func TestParse_WriteMounts(t *testing.T) {
	p := writeProvider(t)
	secret, credential := provider.KindSecret, provider.KindCredential
	params := func(kv ...string) map[string]string {
		m := map[string]string{}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	for _, c := range []struct {
		name string
		ref  provider.Ref
		kind writeKind
	}{
		{"a pki issue", provider.Ref{Kind: credential, Locator: "pki-int/issue/web", Params: params("common_name", "a.internal", "ttl", "12h")}, kindPKI},
		{"a pki issue with no params", provider.Ref{Kind: credential, Locator: "pki-int/issue/web"}, kindPKI},
		{"an ssh sign", provider.Ref{Kind: credential, Locator: "ssh-client/sign/ops", Params: params("valid_principals", "deploy", "cert_type", "user")}, kindSSH},
		{"kubernetes credentials", provider.Ref{Kind: credential, Locator: "k8s-prod/creds/ci", Params: params("kubernetes_namespace", "ci")}, kindKubernetes},
		{"a mount that only begins alike", provider.Ref{Kind: credential, Locator: "pki-internal/creds/x"}, ""},
		{"a pki sign", provider.Ref{Kind: credential, Locator: "pki-int/sign/web"}, refused},
		{"a pki read", provider.Ref{Kind: credential, Locator: "pki-int/cert/ca"}, refused},
		{"a pki issue with no role", provider.Ref{Kind: credential, Locator: "pki-int/issue"}, refused},
		{"a pki issue role with a slash", provider.Ref{Kind: credential, Locator: "pki-int/issue/a/b"}, refused},
		{"the mount itself", provider.Ref{Kind: credential, Locator: "pki-int"}, refused},
		{"an ssh issue", provider.Ref{Kind: credential, Locator: "ssh-client/issue/ops"}, refused},
		{"kubernetes on its sign path", provider.Ref{Kind: credential, Locator: "k8s-prod/sign/ci"}, refused},
		{"a secret under a write mount", provider.Ref{Kind: secret, Locator: "pki-int/issue/web#certificate"}, refused},
		{"a field on a write", provider.Ref{Kind: credential, Locator: "pki-int/issue/web#certificate"}, refused},
		{"a key the provider sets", provider.Ref{Kind: credential, Locator: "pki-int/issue/web", Params: params("format", "der")}, refused},
		{"a private key format", provider.Ref{Kind: credential, Locator: "pki-int/issue/web", Params: params("private_key_format", "der")}, refused},
		{"ssh's own public key", provider.Ref{Kind: credential, Locator: "ssh-client/sign/ops", Params: params("public_key", "ssh-ed25519 AAAA")}, refused},
		{"another kind's key", provider.Ref{Kind: credential, Locator: "k8s-prod/creds/ci", Params: params("common_name", "x")}, refused},
		{"a key of no kind", provider.Ref{Kind: credential, Locator: "pki-int/issue/web", Params: params("role", "admin")}, refused},
		{"a value with a newline", provider.Ref{Kind: credential, Locator: "pki-int/issue/web", Params: params("common_name", "a\nb")}, refused},
		{"params on a lease that is read", provider.Ref{Kind: credential, Locator: "database/creds/app", Params: params("ttl", "1h")}, refused},
	} {
		got, err := p.Parse(c.ref)
		if c.kind == refused {
			if err == nil {
				t.Errorf("%s: accepted", c.name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if d := got.Detail.(detail); d.write != c.kind {
			t.Errorf("%s: kind %q, want %q", c.name, d.write, c.kind)
		}
		if policy, err := provider.Policy(p, c.ref, "app"); err != nil || policy != "vault:"+c.ref.Locator {
			t.Errorf("%s: policy %q, %v", c.name, policy, err)
		}
	}
}

// refused marks a case Parse must refuse.
const refused writeKind = "refused"

// FuzzVaultWriteRef: a write Parse accepts is its kind's one shape under a
// declared mount, and sends no key but its kind's.
func FuzzVaultWriteRef(f *testing.F) {
	for _, s := range []string{"pki-int/issue/web", "ssh-client/sign/ops", "k8s-prod/creds/ci", "pki-int/issue", "pki-int/issue/a/b", "pki-intx/issue/a"} {
		f.Add(s, "common_name", "a.internal")
		f.Add(s, "valid_principals", "deploy")
		f.Add(s, "format", "der")
	}
	p := writeProvider(f)
	allowed := map[writeKind][]string{kindPKI: pkiKeys, kindSSH: sshKeys, kindKubernetes: kubernetesKeys}
	f.Fuzz(func(t *testing.T, locator, key, value string) {
		ref := provider.Ref{Kind: provider.KindCredential, Locator: locator, Params: map[string]string{key: value}}
		got, err := p.Parse(ref)
		if err != nil {
			return
		}
		d := got.Detail.(detail)
		if d.write == "" {
			t.Fatalf("params on %q were accepted for a path that is read", locator)
		}
		mount, verb, role := d.mount, verbs[d.write], d.role
		if locator != mount+"/"+verb+"/"+role || strings.Contains(role, "/") || role == "" {
			t.Fatalf("%q was taken as %s/%s/%s", locator, mount, verb, role)
		}
		found := false
		for _, k := range allowed[d.write] {
			found = found || k == key
		}
		if !found {
			t.Fatalf("%s sends key %q", d.write, key)
		}
	})
}

// --- answers --------------------------------------------------------------

// testCA is a CA and a leaf of it, as Vault's PKI engine would issue one.
type testCA struct {
	ca    *x509.Certificate
	key   *ecdsa.PrivateKey
	caPEM string
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(1000 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(der)
	return &testCA{ca: ca, key: key, caPEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}
}

// issue is the data of an issue that lives for life, with a key of its own
// unless leafKey is given, and the key's PKCS #8 PEM.
func (c *testCA) issue(t *testing.T, life time.Duration, serial int64) (map[string]any, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "a.internal"}, NotBefore: time.Now().Add(-30 * time.Second), NotAfter: time.Now().Add(life)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.ca, key.Public(), c.key)
	if err != nil {
		t.Fatal(err)
	}
	pk, _ := x509.MarshalPKCS8PrivateKey(key)
	keyPEM := strings.TrimSpace(string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk})))
	leaf := strings.TrimSpace(string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	ca := strings.TrimSpace(c.caPEM)
	return map[string]any{"certificate": leaf, "issuing_ca": ca, "ca_chain": []string{ca}, "private_key": keyPEM,
		"private_key_type": "ec", "serial_number": serialText(big.NewInt(serial)), "expiration": tmpl.NotAfter.Unix()}, keyPEM
}

func serialText(n *big.Int) string {
	b := n.Bytes()
	if len(b) == 0 {
		b = []byte{0}
	}
	parts := make([]string, len(b))
	for i, x := range b {
		parts[i] = fmt.Sprintf("%02x", x)
	}
	return strings.Join(parts, ":")
}

func dataBody(t *testing.T, data map[string]any, more string) string {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return `{` + more + `"data":` + string(raw) + `}`
}

func writeFault(t *testing.T, extra string) (*fault, *session) {
	t.Helper()
	f := newFault(t)
	f.on(loginPath, body(loginBody("hvs.w", 3600)))
	f.on(revokePath, status(204))
	ca := faultCA(t, f)
	p, err := declare(t, "address: "+f.server.URL+"\naudience: a\nca_file: "+ca+"\n"+strings.TrimPrefix(writeDeclaration, "address: https://vault.internal:8200\naudience: vault.internal\n")+extra)
	if err != nil {
		t.Fatal(err)
	}
	s, err := p.Login(context.Background(), "app", provider.Attempt{}, identity)
	if err != nil {
		t.Fatal(err)
	}
	return f, s.(*session)
}

// faultCA writes the fault server's certificate where a provider reads it.
func faultCA(t *testing.T, f *fault) string {
	t.Helper()
	p := f.provider().(*vaultProvider)
	return p.caFile
}

func writeRef(t *testing.T, s *session, locator string, params map[string]string) provider.Parsed {
	t.Helper()
	got, err := s.p.Parse(provider.Ref{Kind: provider.KindCredential, Locator: locator, Params: params})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// sent is what a request's body said.
func sent(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	raw, _ := io.ReadAll(r.Body)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Errorf("a request body that is not JSON: %q", raw)
	}
	return m
}

// TestCredential_PKIIssue: an issue is a POST of the task's params with the
// provider's format, and its bundle is the table's files, the key the one
// value certainly secret, and the certificates plain.
func TestCredential_PKIIssue(t *testing.T) {
	f, s := writeFault(t, "")
	ca := newTestCA(t)
	data, keyPEM := ca.issue(t, 2*time.Hour, 0x2a)
	var asked map[string]any
	f.on("POST pki-int/issue/web", func(w http.ResponseWriter, r *http.Request) {
		asked = sent(t, r)
		_, _ = w.Write([]byte(dataBody(t, data, "")))
	})
	b, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", map[string]string{"common_name": "a.internal", "ttl": "2h"}))
	if err != nil {
		t.Fatal(err)
	}
	if asked["common_name"] != "a.internal" || asked["ttl"] != "2h" || asked["format"] != "pem" || asked["private_key_format"] != "pkcs8" || len(asked) != 4 {
		t.Fatalf("sent %v", asked)
	}
	if err := provider.ValidBundle(b); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"private_key.pem": false, "certificate.pem": true, "issuing_ca.pem": true, "ca_chain.pem": true, "bundle.pem": false, "serial_number": true, "secret.json": false}
	for name, plain := range want {
		if _, ok := b.Files[name]; !ok {
			t.Errorf("no file %s", name)
		}
		if b.Plain[name] != plain {
			t.Errorf("%s plain = %v, want %v", name, b.Plain[name], plain)
		}
	}
	if len(b.Files) != len(want) {
		t.Errorf("files %d, want %d", len(b.Files), len(want))
	}
	if !bytes.Equal(bytes.TrimSpace(b.Files["private_key.pem"]), []byte(keyPEM)) || len(b.Secrets) != 1 || !bytes.Equal(bytes.TrimSpace(b.Secrets[0]), []byte(keyPEM)) {
		t.Fatalf("the secret is %q", b.Secrets)
	}
	if bundle := string(b.Files["bundle.pem"]); !strings.HasPrefix(bundle, keyPEM) || !strings.Contains(bundle, data["certificate"].(string)) || !strings.HasSuffix(strings.TrimSpace(bundle), ca.caPEM[:len(ca.caPEM)-1]) {
		t.Fatalf("bundle.pem = %q", bundle)
	}
	if string(b.Files["serial_number"]) != "2a\n" && string(b.Files["serial_number"]) != "2a" {
		t.Fatalf("serial_number = %q", b.Files["serial_number"])
	}
	if b.Lifetime < 2*time.Hour-time.Minute || b.Lifetime > 2*time.Hour {
		t.Fatalf("lifetime %s; want the certificate's", b.Lifetime)
	}
	if _, err := s.Renew(context.Background(), b); err != provider.ErrReissue {
		t.Fatalf("renew of a certificate = %v; it is issued again", err)
	}
}

// TestCredential_AnIssueOverItsBoundIsRevokedAndRefused: a certificate that
// outlives max_issue_ttl is refused with both numbers and the role, revoked
// where the login may; where it may not its serial is logged.
func TestCredential_AnIssueOverItsBoundIsRevokedAndRefused(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	f, s := writeFault(t, "max_issue_ttl: 1h\n")
	ca := newTestCA(t)
	data, keyPEM := ca.issue(t, 48*time.Hour, 0x51)
	f.on("POST pki-int/issue/web", body(dataBody(t, data, "")))
	var revoked map[string]any
	f.on("POST pki-int/revoke", func(w http.ResponseWriter, r *http.Request) { revoked = sent(t, r) })
	_, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil))
	if provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "issue-ttl-") || !strings.Contains(err.Error(), "-over-1h0m0s") || !strings.Contains(err.Error(), "web") {
		t.Fatalf("an over-long certificate = %v", err)
	}
	if revoked["serial_number"] != "51" {
		t.Fatalf("revoked %v", revoked)
	}
	var counted []string
	s.who.Unrevoked = func(kind string) { counted = append(counted, kind) }
	if len(counted) != 0 {
		t.Fatal("a revoked certificate was counted")
	}
	f.on("POST pki-int/revoke", status(403))
	if _, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err == nil {
		t.Fatal("an over-long certificate was used")
	}
	if !slices.Equal(counted, []string{"pki"}) {
		t.Fatalf("counted %v; want the one it could not revoke", counted)
	}
	if out := log.String(); !strings.Contains(out, "51") || strings.Contains(out, keyPEM[40:80]) {
		t.Fatalf("logged %q; want the serial and never the key", out)
	}
}

// TestCredential_APKIAnswerThatIsNotOne: a key that is not the certificate's,
// a certificate that is not PEM, or no key at all is never put in place.
func TestCredential_APKIAnswerThatIsNotOne(t *testing.T) {
	ca := newTestCA(t)
	for name, change := range map[string]func(map[string]any){
		"another key":    func(d map[string]any) { _, other := ca.issue(t, time.Hour, 9); d["private_key"] = other },
		"no key":         func(d map[string]any) { delete(d, "private_key") },
		"no certificate": func(d map[string]any) { delete(d, "certificate") },
		"not PEM":        func(d map[string]any) { d["certificate"] = "MIIB" },
		"a key in PKCS #1": func(d map[string]any) {
			d["private_key"] = "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----"
		},
		"an expired one": func(d map[string]any) {
			fresh, key := ca.issue(t, -time.Minute, 7)
			d["certificate"], d["private_key"] = fresh["certificate"], key
		},
		"a chain not strings": func(d map[string]any) { d["ca_chain"] = 3 },
		"an X25519 key":       func(d map[string]any) { d["private_key"] = x25519PEM(t) },
	} {
		f, s := writeFault(t, "")
		data, _ := ca.issue(t, time.Hour, 3)
		change(data)
		f.on("POST pki-int/issue/web", body(dataBody(t, data, "")))
		if b, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err == nil {
			t.Errorf("%s: put in place %v", name, b.Plain)
		}
	}
}

// signer is the CA of an SSH engine.
func sshSigner(t *testing.T) ssh.Signer {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// signAs answers a sign as the engine does: the public key it was sent,
// certified for life, or another key when other.
func signAs(t *testing.T, ca ssh.Signer, life time.Duration, other bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		in := sent(t, r)
		pub, _, _, _, err := ssh.ParseAuthorizedKey([]byte(fmt.Sprint(in["public_key"])))
		if err != nil {
			t.Errorf("sent no public key: %v", in)
			w.WriteHeader(400)
			return
		}
		if other {
			pub = sshSigner(t).PublicKey()
		}
		before := uint64(time.Now().Add(life).Unix())
		if life == 0 {
			before = ssh.CertTimeInfinity
		}
		cert := &ssh.Certificate{Key: pub, Serial: 77, CertType: ssh.UserCert, KeyId: "k", ValidPrincipals: []string{"deploy"},
			ValidAfter: uint64(time.Now().Add(-30 * time.Second).Unix()), ValidBefore: before}
		if err := cert.SignCert(rand.Reader, ca); err != nil {
			t.Error(err)
		}
		_, _ = w.Write([]byte(dataBody(t, map[string]any{"serial_number": "000000000000004d", "signed_key": string(ssh.MarshalAuthorizedKey(cert))}, "")))
	}
}

// TestCredential_SSHSign: the Orker makes a key pair for each sign, sends its
// public key alone, and hands over the pair and the certificate; the private
// key is the one secret, the public files plain.
func TestCredential_SSHSign(t *testing.T) {
	f, s := writeFault(t, "")
	ca := sshSigner(t)
	f.on("POST ssh-client/sign/ops", signAs(t, ca, time.Hour, false))
	ref := writeRef(t, s, "ssh-client/sign/ops", map[string]string{"valid_principals": "deploy"})
	b, err := s.Credential(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := provider.ValidBundle(b); err != nil {
		t.Fatal(err)
	}
	for name, plain := range map[string]bool{"id_ed25519": false, "id_ed25519.pub": true, "id_ed25519-cert.pub": true, "secret.json": false} {
		if _, ok := b.Files[name]; !ok || b.Plain[name] != plain {
			t.Errorf("%s: present %v plain %v", name, ok, b.Plain[name])
		}
	}
	key, err := ssh.ParseRawPrivateKey(b.Files["id_ed25519"])
	if err != nil {
		t.Fatalf("id_ed25519 is no OpenSSH key: %v", err)
	}
	signer, _ := ssh.NewSignerFromKey(key)
	pub, _, _, _, err := ssh.ParseAuthorizedKey(b.Files["id_ed25519.pub"])
	if err != nil || !bytes.Equal(pub.Marshal(), signer.PublicKey().Marshal()) {
		t.Fatalf("id_ed25519.pub is not the private key's: %v", err)
	}
	certKey, _, _, _, err := ssh.ParseAuthorizedKey(b.Files["id_ed25519-cert.pub"])
	if cert, ok := certKey.(*ssh.Certificate); err != nil || !ok || !bytes.Equal(cert.Key.Marshal(), pub.Marshal()) {
		t.Fatalf("the certificate is not of the key: %v", err)
	}
	if len(b.Secrets) != 1 || !bytes.Equal(b.Secrets[0], b.Files["id_ed25519"]) || bytes.Contains(b.Files["secret.json"], b.Files["id_ed25519"]) {
		t.Fatalf("secrets %d; secret.json holds the key: %v", len(b.Secrets), bytes.Contains(b.Files["secret.json"], b.Files["id_ed25519"]))
	}
	if b.Lifetime < time.Hour-time.Minute || b.Lifetime > time.Hour {
		t.Fatalf("lifetime %s", b.Lifetime)
	}
	again, err := s.Credential(context.Background(), ref)
	if err != nil || bytes.Equal(again.Files["id_ed25519"], b.Files["id_ed25519"]) {
		t.Fatalf("a second sign reused the key pair: %v", err)
	}
	if _, err := s.Renew(context.Background(), b); err != provider.ErrReissue {
		t.Fatalf("renew of an ssh certificate = %v", err)
	}
}

// TestCredential_SSHAnswerThatIsNotOne: a certificate of another key, one
// that never expires and one over the bound are refused; Vault cannot
// revoke one, so its serial is logged.
func TestCredential_SSHAnswerThatIsNotOne(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	ca := sshSigner(t)
	counted := 0
	for name, c := range map[string]struct {
		answer http.HandlerFunc
		class  provider.Class
	}{
		"another key":    {signAs(t, ca, time.Hour, false), 0},
		"never expires":  {signAs(t, ca, 0, false), provider.Refused},
		"over the bound": {signAs(t, ca, 30*time.Hour, false), provider.Refused},
		"not a cert":     {body(`{"data":{"signed_key":"ssh-ed25519 AAAA","serial_number":"1"}}`), provider.Unavailable},
		"no signed key":  {body(`{"data":{"serial_number":"1"}}`), provider.Unavailable},
	} {
		if name == "another key" {
			c.answer, c.class = signAs(t, ca, time.Hour, true), provider.Unavailable
		}
		f, s := writeFault(t, "")
		s.who.Unrevoked = func(kind string) {
			if kind == "ssh" {
				counted++
			}
		}
		f.on("POST ssh-client/sign/ops", c.answer)
		_, err := s.Credential(context.Background(), writeRef(t, s, "ssh-client/sign/ops", nil))
		if err == nil || provider.ClassOf(err) != c.class {
			t.Errorf("%s: %v; want %s", name, err, c.class)
		}
	}
	if !strings.Contains(log.String(), "000000000000004d") {
		t.Fatalf("logged %q; want the serial of the over-long certificate", log.String())
	}
	if counted != 5 {
		t.Fatalf("counted %d; want every answer Vault may have signed something for", counted)
	}
}

// TestCredential_KubernetesCredentials: a leased token, its two names plain,
// renewed as a lease; one whose lease outlives the bound is refused.
func TestCredential_KubernetesCredentials(t *testing.T) {
	f, s := writeFault(t, "")
	answer := `{"lease_id":"k8s-prod/creds/ci/abc","lease_duration":%d,"renewable":true,"data":{"service_account_token":"eyJtoken","service_account_name":"v-ci-x","service_account_namespace":"ci"}}`
	var asked map[string]any
	f.on("POST k8s-prod/creds/ci", func(w http.ResponseWriter, r *http.Request) {
		asked = sent(t, r)
		_, _ = fmt.Fprintf(w, answer, 600)
	})
	b, err := s.Credential(context.Background(), writeRef(t, s, "k8s-prod/creds/ci", map[string]string{"kubernetes_namespace": "ci"}))
	if err != nil {
		t.Fatal(err)
	}
	if asked["kubernetes_namespace"] != "ci" || len(asked) != 1 {
		t.Fatalf("sent %v", asked)
	}
	if string(b.Files["token"]) != "eyJtoken" || !b.Plain["service_account_name"] || !b.Plain["service_account_namespace"] || b.Plain["token"] || b.Plain["secret.json"] {
		t.Fatalf("bundle %v plain %v", b.Files, b.Plain)
	}
	if len(b.Secrets) != 1 || string(b.Secrets[0]) != "eyJtoken" || b.Lifetime != 10*time.Minute || len(b.Files) != 4 {
		t.Fatalf("secrets %q lifetime %s files %d", b.Secrets, b.Lifetime, len(b.Files))
	}
	f.on(leasePath, body(`{"lease_id":"k8s-prod/creds/ci/abc","lease_duration":600,"renewable":true}`))
	if _, err := s.Renew(context.Background(), b); err != nil {
		t.Fatalf("renew = %v", err)
	}
	f.on("POST k8s-prod/creds/ci", func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprintf(w, answer, 48*3600) })
	var revoked map[string]any
	f.on("PUT sys/leases/revoke", func(w http.ResponseWriter, r *http.Request) { revoked = sent(t, r); w.WriteHeader(204) })
	var counted []string
	s.who.Unrevoked = func(kind string) { counted = append(counted, kind) }
	if _, err := s.Credential(context.Background(), writeRef(t, s, "k8s-prod/creds/ci", nil)); provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "over-24h0m0s") {
		t.Fatalf("an over-long lease = %v", err)
	}
	if revoked["lease_id"] != "k8s-prod/creds/ci/abc" || len(counted) != 0 {
		t.Fatalf("revoked %v, counted %v; want the lease revoked", revoked, counted)
	}
	f.on("PUT sys/leases/revoke", status(403))
	if _, err := s.Credential(context.Background(), writeRef(t, s, "k8s-prod/creds/ci", nil)); err == nil {
		t.Fatal("an over-long lease was used")
	}
	if !slices.Equal(counted, []string{"kubernetes"}) {
		t.Fatalf("counted %v; want the lease it could not revoke", counted)
	}
	f.on("POST k8s-prod/creds/ci", body(`{"lease_duration":600,"data":{"service_account_token":"x"}}`))
	if _, err := s.Credential(context.Background(), writeRef(t, s, "k8s-prod/creds/ci", nil)); err == nil {
		t.Fatal("an answer with no lease was put in place")
	}
}

// TestClose_RevokesIssuedCertificates: with revoke_issued, Close revokes every
// serial the session issued before it revokes its login; without, none.
func TestClose_RevokesIssuedCertificates(t *testing.T) {
	ca := newTestCA(t)
	for _, on := range []bool{false, true} {
		extra := ""
		if on {
			extra = "revoke_issued: true\n"
		}
		f, s := writeFault(t, extra)
		serial := int64(0x10)
		f.on("POST pki-int/issue/web", func(w http.ResponseWriter, _ *http.Request) {
			serial++
			data, _ := ca.issue(t, time.Hour, serial)
			_, _ = w.Write([]byte(dataBody(t, data, "")))
		})
		var (
			mu      sync.Mutex
			revoked []string
		)
		f.on("POST pki-int/revoke", func(w http.ResponseWriter, r *http.Request) {
			if f.count(revokePath) > 0 {
				t.Error("a serial was revoked after the login")
			}
			serial := fmt.Sprint(sent(t, r)["serial_number"])
			mu.Lock()
			revoked = append(revoked, serial)
			mu.Unlock()
		})
		for range 2 {
			if _, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		slices.Sort(revoked)
		if want := map[bool]int{false: 0, true: 2}[on]; len(revoked) != want || (on && (revoked[0] != "11" || revoked[1] != "12")) {
			t.Errorf("revoke_issued %v: revoked %v", on, revoked)
		}
	}
}

// x25519PEM is a PKCS #8 key that signs nothing.
func x25519PEM(t *testing.T) string {
	t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

// TestClose_ACertificateItCouldNotRevokeIsLogged: a revoke Vault refuses is
// Close's error and the serial is logged; one that expired is not revoked.
func TestClose_ACertificateItCouldNotRevokeIsLogged(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	ca := newTestCA(t)
	f, s := writeFault(t, "revoke_issued: true\n")
	serial := int64(0x30)
	f.on("POST pki-int/issue/web", func(w http.ResponseWriter, _ *http.Request) {
		serial++
		data, _ := ca.issue(t, time.Hour, serial)
		_, _ = w.Write([]byte(dataBody(t, data, "")))
	})
	f.on("POST pki-int/revoke", status(500))
	for range 2 {
		if _, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	s.issued[0].notAfter = time.Now().Add(-time.Second) // the first has expired
	s.mu.Unlock()
	if err := s.Close(context.Background()); err == nil {
		t.Fatal("a close whose revoke failed succeeded")
	}
	if n := f.count("POST pki-int/revoke"); n != revokeTries {
		t.Fatalf("%d revokes; want the live certificate's alone, tried %d times while Vault does not answer", n, revokeTries)
	}
	if out := log.String(); !strings.Contains(out, "serial=32") || strings.Contains(out, "serial=31") {
		t.Fatalf("logged %q; want the serial of the live certificate", out)
	}
}

// TestClose_ACertificateIssuedDuringTheCloseIsNotLost: an issue whose answer
// comes after the close took its list is revoked or logged by its own issue,
// and never handed over.
func TestClose_ACertificateIssuedDuringTheCloseIsNotLost(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	ca := newTestCA(t)
	f, s := writeFault(t, "revoke_issued: true\n")
	asked, release := make(chan struct{}), make(chan struct{})
	f.on("POST pki-int/issue/web", func(w http.ResponseWriter, _ *http.Request) {
		close(asked)
		<-release
		data, _ := ca.issue(t, time.Hour, 0x44)
		_, _ = w.Write([]byte(dataBody(t, data, "")))
	})
	closed := make(chan struct{})
	f.on(revokePath, func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-closed:
		default:
			close(closed)
		}
		w.WriteHeader(204)
	})
	done := make(chan error, 1)
	go func() {
		_, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil))
		done <- err
	}()
	<-asked
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-closed
	close(release)
	if err := <-done; err == nil {
		t.Fatal("a certificate issued as the session closed was handed over")
	}
	if !strings.Contains(log.String(), "serial=44") {
		t.Fatalf("logged %q; want the serial", log.String())
	}
}

// TestCredential_VaultsWordsAreChecked: an answer that names another serial
// has the certificate's own revoked, never the one it named; text around a
// PEM block is refused; a lease of another path is never revoked.
func TestCredential_VaultsWordsAreChecked(t *testing.T) {
	ca := newTestCA(t)
	t.Run("another serial", func(t *testing.T) {
		f, s := writeFault(t, "")
		data, _ := ca.issue(t, time.Hour, 0x60)
		data["serial_number"] = "aa:bb" // a live certificate of someone else's
		f.on("POST pki-int/issue/web", body(dataBody(t, data, "")))
		var revoked []string
		f.on("POST pki-int/revoke", func(w http.ResponseWriter, r *http.Request) {
			revoked = append(revoked, fmt.Sprint(sent(t, r)["serial_number"]))
		})
		if _, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err == nil {
			t.Fatal("an answer naming another serial was used")
		}
		if !slices.Equal(revoked, []string{"60"}) {
			t.Fatalf("revoked %v; want the certificate's own serial alone", revoked)
		}
	})
	t.Run("text around a certificate", func(t *testing.T) {
		f, s := writeFault(t, "")
		data, _ := ca.issue(t, time.Hour, 0x61)
		data["certificate"] = "an unmasked note\n" + data["certificate"].(string)
		f.on("POST pki-int/issue/web", body(dataBody(t, data, "")))
		f.on("POST pki-int/revoke", status(204))
		if _, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err == nil {
			t.Fatal("a certificate with text before it was used")
		}
	})
	t.Run("a chain that is not certificates", func(t *testing.T) {
		f, s := writeFault(t, "")
		data, _ := ca.issue(t, time.Hour, 0x62)
		data["ca_chain"] = []string{"not a certificate"}
		f.on("POST pki-int/issue/web", body(dataBody(t, data, "")))
		f.on("POST pki-int/revoke", status(204))
		if _, err := s.Credential(context.Background(), writeRef(t, s, "pki-int/issue/web", nil)); err == nil {
			t.Fatal("a chain that is not certificates was handed over plain")
		}
	})
	t.Run("a lease of another path", func(t *testing.T) {
		f, s := writeFault(t, "")
		f.on("POST k8s-prod/creds/ci", body(`{"lease_id":"auth/token/create/xyz","lease_duration":600,"renewable":true,"data":{"service_account_token":"t","service_account_name":"n","service_account_namespace":"ns"}}`))
		f.on("PUT sys/leases/revoke", status(204))
		if _, err := s.Credential(context.Background(), writeRef(t, s, "k8s-prod/creds/ci", nil)); err == nil {
			t.Fatal("a lease of another path was used")
		}
		if n := f.count("PUT sys/leases/revoke"); n != 0 {
			t.Fatalf("revoked a lease of another path %d times", n)
		}
	})
}
