//go:build integration

package vault

import (
	"bytes"
	"crypto/x509"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// writeStand is a stand with a PKI engine at pki, an SSH CA at ssh, and a
// role "issuer" whose login may issue, sign and revoke there.
func writeStand(t *testing.T) *stand {
	t.Helper()
	s := newStand(t)
	s.do("POST", "sys/mounts/pki", map[string]any{"type": "pki", "config": map[string]string{"max_lease_ttl": "72h"}})
	s.do("POST", "pki/root/generate/internal", map[string]any{"common_name": "orkstack test CA", "ttl": "72h"})
	s.do("POST", "pki/roles/web", map[string]any{"allowed_domains": "internal", "allow_subdomains": true, "ttl": "1h", "max_ttl": "2h"})
	s.do("POST", "pki/roles/long", map[string]any{"allowed_domains": "internal", "allow_subdomains": true, "ttl": "3h", "max_ttl": "3h"})
	s.do("POST", "sys/mounts/ssh", map[string]any{"type": "ssh"})
	s.do("POST", "ssh/config/ca", map[string]any{"generate_signing_key": true, "key_type": "ed25519"})
	s.do("POST", "ssh/roles/ops", map[string]any{"key_type": "ca", "allow_user_certificates": true, "allowed_users": "deploy", "default_user": "deploy", "ttl": "1h", "max_ttl": "2h"})
	s.do("POST", "ssh/roles/long", map[string]any{"key_type": "ca", "allow_user_certificates": true, "allowed_users": "deploy", "default_user": "deploy", "ttl": "3h", "max_ttl": "3h"})
	s.do("PUT", "sys/policies/acl/issuer", map[string]string{"policy": `path "pki/issue/*" { capabilities = ["update"] }
path "pki/revoke" { capabilities = ["update"] }
path "ssh/sign/*" { capabilities = ["update"] }`})
	s.role("issuer", map[string]any{"token_ttl": "10m", "token_policies": []string{"issuer"}})
	return s
}

func (s *stand) writeSession(extra string) *session {
	s.t.Helper()
	p, err := declare(s.t, "address: https://"+s.proxy.Addr()+"\naudience: vault.internal\nca_file: "+s.v.CAFile+"\nwrite_mounts:\n  pki: pki\n  ssh: ssh\nmax_issue_ttl: 2h\n"+extra)
	must.OK(s.t, err)
	got, err := p.Login(s.ctx, "issuer", provider.Attempt{Namespace: "payments", RunID: "ork-x", TaskID: "t", Attempt: 1}, s.token)
	must.OK(s.t, err)
	return got.(*session)
}

func (s *stand) issue(sess *session, locator string, params map[string]string) (provider.Bundle, error) {
	s.t.Helper()
	ref, err := sess.p.Parse(provider.Ref{Kind: provider.KindCredential, Locator: locator, Params: params})
	must.OK(s.t, err)
	return sess.Credential(s.ctx, ref)
}

// revoked reports whether Vault holds the certificate of serial as revoked.
func (s *stand) revoked(serial string) bool {
	s.t.Helper()
	raw, err := s.v.Do(s.ctx, http.MethodGet, "pki/cert/"+serial, nil)
	must.OK(s.t, err)
	var a struct {
		Data struct {
			RevocationTime int64 `json:"revocation_time"`
		} `json:"data"`
	}
	must.OK(s.t, json.Unmarshal(raw, &a, json.RejectUnknownMembers(false)))
	return a.Data.RevocationTime != 0
}

// TestIntegration_VaultIssuesACertificate: a real PKI engine's issue is a
// key and a certificate for the task's name that its CA verifies, living as
// long as the role says; a name the role does not allow is Vault's refusal.
func TestIntegration_VaultIssuesACertificate(t *testing.T) {
	s := writeStand(t)
	sess := s.writeSession("")
	b, err := s.issue(sess, "pki/issue/web", map[string]string{"common_name": "payments.internal", "ttl": "30m"})
	must.OK(t, err)
	must.OK(t, provider.ValidBundle(b))
	cert, err := certificateOf(string(b.Files["certificate.pem"]))
	must.OK(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(b.Files["issuing_ca.pem"]) {
		t.Fatal("issuing_ca.pem holds no certificate")
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, DNSName: "payments.internal"}); err != nil {
		t.Fatalf("the certificate does not verify: %v", err)
	}
	if _, ok := keyOf(string(b.Files["private_key.pem"]), cert); !ok || !b.Plain["certificate.pem"] || b.Plain["private_key.pem"] {
		t.Fatal("the key is not the certificate's, or is plain")
	}
	if b.Lifetime < 29*time.Minute || b.Lifetime > 31*time.Minute {
		t.Fatalf("lifetime %s; want the 30m asked for", b.Lifetime)
	}
	if _, err := s.issue(sess, "pki/issue/web", map[string]string{"common_name": "payments.example.com"}); provider.ClassOf(err) != provider.Refused {
		t.Fatalf("a name the role does not allow = %v", err)
	}
	must.OK(t, sess.Close(s.ctx))
	if s.revoked(strings.TrimSpace(string(b.Files["serial_number"]))) {
		t.Fatal("a certificate was revoked without revoke_issued")
	}
}

// TestIntegration_VaultRefusesAnIssueOverItsBound: a role that issues for
// longer than max_issue_ttl is refused with both numbers, and what it issued
// is revoked.
func TestIntegration_VaultRefusesAnIssueOverItsBound(t *testing.T) {
	s := writeStand(t)
	sess := s.writeSession("")
	t.Cleanup(func() { _ = sess.Close(s.ctx) })
	_, err := s.issue(sess, "pki/issue/long", map[string]string{"common_name": "a.internal"})
	if provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "-over-2h0m0s-role-long") {
		t.Fatalf("a 3h certificate under a 2h bound = %v", err)
	}
	raw, err := s.v.Do(s.ctx, "LIST", "pki/certs", nil)
	must.OK(t, err)
	var list struct {
		Data struct {
			Keys []string `json:"keys"`
		} `json:"data"`
	}
	must.OK(t, json.Unmarshal(raw, &list, json.RejectUnknownMembers(false)))
	n := 0
	for _, serial := range list.Data.Keys {
		if s.revoked(serial) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d certificates revoked of %v; want the over-long one", n, list.Data.Keys)
	}
	if _, err := s.issue(sess, "ssh/sign/long", nil); provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "-over-2h0m0s-role-long") {
		t.Fatalf("a 3h ssh certificate under a 2h bound = %v", err)
	}
}

// TestIntegration_VaultRevokesWhatItIssued: with revoke_issued, every
// certificate the session issued is revoked when it closes.
func TestIntegration_VaultRevokesWhatItIssued(t *testing.T) {
	s := writeStand(t)
	sess := s.writeSession("revoke_issued: true\n")
	var serials []string
	for range 2 {
		b, err := s.issue(sess, "pki/issue/web", map[string]string{"common_name": "a.internal"})
		must.OK(t, err)
		serials = append(serials, strings.TrimSpace(string(b.Files["serial_number"])))
	}
	must.OK(t, sess.Close(s.ctx))
	for _, serial := range serials {
		if !s.revoked(serial) {
			t.Errorf("%s was not revoked at the close", serial)
		}
	}
}

// TestIntegration_VaultSignsAnSSHKey: a real SSH CA signs the key pair the
// Orker made, for the principal the task asked, and the certificate is the
// CA's.
func TestIntegration_VaultSignsAnSSHKey(t *testing.T) {
	s := writeStand(t)
	sess := s.writeSession("")
	t.Cleanup(func() { _ = sess.Close(s.ctx) })
	b, err := s.issue(sess, "ssh/sign/ops", map[string]string{"valid_principals": "deploy", "cert_type": "user"})
	must.OK(t, err)
	must.OK(t, provider.ValidBundle(b))
	certKey, _, _, _, err := ssh.ParseAuthorizedKey(b.Files[sshCertFile])
	must.OK(t, err)
	cert := certKey.(*ssh.Certificate)
	raw, err := s.v.Do(s.ctx, http.MethodGet, "ssh/config/ca", nil)
	must.OK(t, err)
	var ca struct {
		Data struct {
			PublicKey string `json:"public_key"`
		} `json:"data"`
	}
	must.OK(t, json.Unmarshal(raw, &ca, json.RejectUnknownMembers(false)))
	caKey, _, _, _, err := ssh.ParseAuthorizedKey([]byte(ca.Data.PublicKey))
	must.OK(t, err)
	checker := ssh.CertChecker{IsUserAuthority: func(k ssh.PublicKey) bool { return bytes.Equal(k.Marshal(), caKey.Marshal()) }}
	if err := checker.CheckCert("deploy", cert); err != nil {
		t.Fatalf("the certificate is not the CA's for deploy: %v", err)
	}
	key, err := ssh.ParseRawPrivateKey(b.Files[sshKeyFile])
	must.OK(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	must.OK(t, err)
	if !bytes.Equal(signer.PublicKey().Marshal(), cert.Key.Marshal()) {
		t.Fatal("the certificate is not of the key handed over")
	}
	if b.Lifetime < 59*time.Minute || b.Lifetime > 61*time.Minute {
		t.Fatalf("lifetime %s; want the role's 1h", b.Lifetime)
	}
	if _, err := s.issue(sess, "ssh/sign/ops", map[string]string{"valid_principals": "root"}); provider.ClassOf(err) != provider.Refused {
		t.Fatalf("a principal the role does not allow = %v", err)
	}
}
