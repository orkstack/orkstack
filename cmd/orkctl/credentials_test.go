package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/jwt"
)

// recordingEngine answers GetSystemInfo and remembers what each request
// presented.
type recordingEngine struct {
	orkstackv1connect.UnimplementedSystemServiceHandler
	mu     sync.Mutex
	bearer []string
}

func (e *recordingEngine) GetSystemInfo(_ context.Context, req *connect.Request[orkstackv1.GetSystemInfoRequest]) (*connect.Response[orkstackv1.GetSystemInfoResponse], error) {
	e.mu.Lock()
	e.bearer = append(e.bearer, req.Header().Get("Authorization"))
	e.mu.Unlock()
	return connect.NewResponse(&orkstackv1.GetSystemInfoResponse{}), nil
}

func writeFile(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCredentials_ATokenFileIsSentAsABearer(t *testing.T) {
	engine := &recordingEngine{}
	mux := http.NewServeMux()
	mux.Handle(orkstackv1connect.NewSystemServiceHandler(engine))
	url := startFakeEngine(t, mux)
	token := writeFile(t, "token", "eyJ.test.token\n")
	var out, errOut strings.Builder
	if code := Execute([]string{"admin", "info", "--server", url, "--token-file", token}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info --token-file = %d: %s", code, errOut.String())
	}
	t.Setenv(tokenFileEnvVar, token)
	if code := Execute([]string{"admin", "info", "--server", url}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info with %s = %d: %s", tokenFileEnvVar, code, errOut.String())
	}
	t.Setenv(tokenFileEnvVar, "")
	if code := Execute([]string{"admin", "info", "--server", url}, &out, &errOut); code != exitOK {
		t.Fatal(errOut.String())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if got := strings.Join(engine.bearer, "|"); got != "Bearer eyJ.test.token|Bearer eyJ.test.token|" {
		t.Fatalf("Authorization headers = %q; want the file's token twice, then none", got)
	}
	errOut.Reset()
	if code := Execute([]string{"admin", "info", "--server", "http://engine.example.com:8080", "--token-file", token}, &out, &errOut); code == exitOK || !strings.Contains(errOut.String(), "clear") {
		t.Fatalf("a token file for a remote plain-http server = %d %q; want a refusal", code, errOut.String())
	}
	empty := writeFile(t, "empty", "\n")
	errOut.Reset()
	if code := Execute([]string{"admin", "info", "--server", url, "--token-file", empty}, &out, &errOut); code == exitOK || !strings.Contains(errOut.String(), "empty") {
		t.Fatalf("an empty token file = %d %q; want a refusal", code, errOut.String())
	}
}

// testCA is a CA and a leaf it signed, for a TLS server and a client.
func testCertificate(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, isCA bool, name string) (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"127.0.0.1"},
		IPAddresses: nil, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, BasicConstraintsValid: true, IsCA: isCA}
	parent, signer := tmpl, key
	if ca != nil {
		parent, signer = ca, caKey
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	keyDER, _ := x509.MarshalPKCS8PrivateKey(key)
	return cert, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func TestCredentials_ACAFileAndAClientCertificate(t *testing.T) {
	ca, caKey, caPEM, _ := testCertificate(t, nil, nil, true, "test-ca")
	var clientName string
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.Handle(orkstackv1connect.NewSystemServiceHandler(&recordingEngine{}))
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			clientName = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		mu.Unlock()
		mux.ServeHTTP(w, r)
	}))
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	server.TLS = &tls.Config{ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: pool}
	server.StartTLS()
	t.Cleanup(server.Close)
	t.Setenv(serverEnvVar, "")
	t.Setenv(namespaceEnvVar, "")
	t.Setenv(principalEnvVar, "")
	t.Setenv(tokenFileEnvVar, "")
	t.Setenv(configEnvVar, t.TempDir()+"/config.json")

	// httptest's own certificate is the server's; trust it by its CA file.
	serverCA := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	caFile := writeFile(t, "server-ca.pem", string(serverCA))
	var out, errOut strings.Builder
	if code := Execute([]string{"admin", "info", "--server", server.URL}, &out, &errOut); code == exitOK {
		t.Fatal("a server whose certificate no trusted root signed was accepted")
	}
	errOut.Reset()
	if code := Execute([]string{"admin", "info", "--server", server.URL, "--ca-file", caFile}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info --ca-file = %d: %s", code, errOut.String())
	}
	_, _, certPEM, keyPEM := testCertificate(t, ca, caKey, false, "orker-1")
	certFile, keyFile := writeFile(t, "client.pem", string(certPEM)), writeFile(t, "client.key", string(keyPEM))
	if code := Execute([]string{"admin", "info", "--server", server.URL, "--ca-file", caFile, "--client-cert", certFile, "--client-key", keyFile}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info --client-cert = %d: %s", code, errOut.String())
	}
	mu.Lock()
	got := clientName
	mu.Unlock()
	if got != "orker-1" {
		t.Fatalf("the server saw client certificate %q; want orker-1", got)
	}
	_ = caPEM
	for name, args := range map[string][]string{
		"a client certificate with no key":         {"--client-cert", certFile},
		"TLS files for a server that is not https": {"--ca-file", caFile, "--server", "http://127.0.0.1:1"},
	} {
		errOut.Reset()
		full := append([]string{"admin", "info", "--server", server.URL}, args...)
		if code := Execute(full, &out, &errOut); code == exitOK {
			t.Errorf("%s was accepted", name)
		}
	}
}

// TestCredentials_AServiceAccountSignsEachRequest: --service-account with
// --service-account-key sends a fresh assertion a request, issued by the
// account; the flags go together, a break-glass key needs its reason, and a
// token file takes precedence.
func TestCredentials_AServiceAccountSignsEachRequest(t *testing.T) {
	engine := &recordingEngine{}
	mux := http.NewServeMux()
	mux.Handle(orkstackv1connect.NewSystemServiceHandler(engine))
	url := startFakeEngine(t, mux)
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(k)
	key := writeFile(t, "sa.pem", string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})))
	var out, errOut strings.Builder
	for range 2 {
		if code := Execute([]string{"admin", "info", "--server", url, "--service-account", "bot", "--service-account-key", key}, &out, &errOut); code != exitOK {
			t.Fatalf("admin info --service-account = %d: %s", code, errOut.String())
		}
	}
	engine.mu.Lock()
	sent := append([]string(nil), engine.bearer...)
	engine.mu.Unlock()
	if len(sent) != 2 || sent[0] == sent[1] {
		t.Fatalf("bearers = %q; want two different assertions", sent)
	}
	for _, b := range sent {
		iss, err := jwt.PeekIssuer(strings.TrimPrefix(b, "Bearer "))
		if err != nil || iss != "serviceaccount:bot" {
			t.Errorf("assertion issuer = %q, %v", iss, err)
		}
	}
	refused := map[string][]string{
		"an account with no key":       {"--service-account", "bot"},
		"a key with no account":        {"--service-account-key", key},
		"break-glass with no reason":   {"--service-account", "break-glass", "--service-account-key", key},
		"a reason for another account": {"--service-account", "bot", "--service-account-key", key, "--break-glass-reason", "x"},
		"a key that is not a key":      {"--service-account", "bot", "--service-account-key", writeFile(t, "bad", "nope")},
		"a remote plain-http server":   {"--service-account", "bot", "--service-account-key", key, "--server", "http://engine.example.com:8080"},
	}
	for name, args := range refused {
		errOut.Reset()
		full := append([]string{"admin", "info", "--server", url}, args...)
		if code := Execute(full, &out, &errOut); code == exitOK {
			t.Errorf("%s: accepted", name)
		}
	}
	token := writeFile(t, "token", "eyJ.test.token\n")
	if code := Execute([]string{"admin", "info", "--server", url, "--service-account", "bot", "--service-account-key", key, "--token-file", token}, &out, &errOut); code != exitOK {
		t.Fatal(errOut.String())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if last := engine.bearer[len(engine.bearer)-1]; last != "Bearer eyJ.test.token" {
		t.Errorf("with a token file the bearer is %q; want the file's token", last)
	}
}

// TestCredentials_ACAFileFromTheEnvironment: ORK_CA_FILE is --ca-file's
// default. It is used for an https server, and, unlike the flag, an http
// server ignores it: an operator who exports it for one engine is not refused
// by another that serves plaintext on loopback.
func TestCredentials_ACAFileFromTheEnvironment(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(orkstackv1connect.NewSystemServiceHandler(&recordingEngine{}))
	tlsServer := httptest.NewTLSServer(mux)
	t.Cleanup(tlsServer.Close)
	plain := httptest.NewUnstartedServer(mux)
	plain.Config.Protocols = new(http.Protocols)
	plain.Config.Protocols.SetHTTP1(true)
	plain.Config.Protocols.SetUnencryptedHTTP2(true)
	plain.Start()
	t.Cleanup(plain.Close)
	t.Setenv(serverEnvVar, "")
	t.Setenv(namespaceEnvVar, "")
	t.Setenv(principalEnvVar, "")
	t.Setenv(tokenFileEnvVar, "")
	t.Setenv(configEnvVar, t.TempDir()+"/config.json")
	caFile := writeFile(t, "server-ca.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsServer.Certificate().Raw})))
	t.Setenv(caFileEnvVar, caFile)

	var out, errOut strings.Builder
	if code := Execute([]string{"admin", "info", "--server", tlsServer.URL}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info with %s = %d: %s", caFileEnvVar, code, errOut.String())
	}
	errOut.Reset()
	if code := Execute([]string{"admin", "info", "--server", plain.URL}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info over plaintext loopback with %s set = %d: %s", caFileEnvVar, code, errOut.String())
	}
}

// TestCredentials_AClientCertificateIsNeverDroppedSilently: a certificate given
// with --client-cert is presented whether or not the server names its issuer,
// so one of another CA is refused at the handshake rather than left out and
// the request sent without it; and a server that asks for none is said to
// have asked for none, on stderr, while the command goes on.
func TestCredentials_AClientCertificateIsNeverDroppedSilently(t *testing.T) {
	ca, caKey, _, _ := testCertificate(t, nil, nil, true, "engine-clients")
	other, otherKey, _, _ := testCertificate(t, nil, nil, true, "another-ca")
	_, _, certPEM, keyPEM := testCertificate(t, other, otherKey, false, "stranger")
	certFile, keyFile := writeFile(t, "client.pem", string(certPEM)), writeFile(t, "client.key", string(keyPEM))
	t.Setenv(serverEnvVar, "")
	t.Setenv(namespaceEnvVar, "")
	t.Setenv(principalEnvVar, "")
	t.Setenv(tokenFileEnvVar, "")
	t.Setenv(caFileEnvVar, "")
	t.Setenv(configEnvVar, t.TempDir()+"/config.json")

	serve := func(clientCAs *x509.CertPool) (*httptest.Server, string) {
		mux := http.NewServeMux()
		mux.Handle(orkstackv1connect.NewSystemServiceHandler(&recordingEngine{}))
		server := httptest.NewUnstartedServer(mux)
		if clientCAs != nil {
			server.TLS = &tls.Config{ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: clientCAs}
		}
		server.StartTLS()
		t.Cleanup(server.Close)
		return server, writeFile(t, "server-ca.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})))
	}

	pool := x509.NewCertPool()
	pool.AddCert(ca)
	asking, askingCA := serve(pool)
	var out, errOut strings.Builder
	if code := Execute([]string{"admin", "info", "--server", asking.URL, "--ca-file", askingCA,
		"--client-cert", certFile, "--client-key", keyFile}, &out, &errOut); code == exitOK {
		t.Fatal("a client certificate the server does not trust was left out and the request sent without it")
	}
	if !strings.Contains(errOut.String(), "certificate") {
		t.Fatalf("the refusal does not come from the certificate: %q", errOut.String())
	}
	// The control, on the same server: a certificate it trusts is accepted,
	// and a server that asked is not said to have asked for none.
	_, _, trustedPEM, trustedKeyPEM := testCertificate(t, ca, caKey, false, "operator")
	trustedCert, trustedKeyFile := writeFile(t, "trusted.pem", string(trustedPEM)), writeFile(t, "trusted.key", string(trustedKeyPEM))
	errOut.Reset()
	if code := Execute([]string{"admin", "info", "--server", asking.URL, "--ca-file", askingCA,
		"--client-cert", trustedCert, "--client-key", trustedKeyFile}, &out, &errOut); code != exitOK {
		t.Fatalf("a client certificate the server trusts = %d: %s", code, errOut.String())
	}
	if strings.Contains(errOut.String(), "did not ask") {
		t.Fatalf("a server that asked is said to have asked for none: %q", errOut.String())
	}

	quiet, quietCA := serve(nil)
	errOut.Reset()
	if code := Execute([]string{"admin", "info", "--server", quiet.URL, "--ca-file", quietCA,
		"--client-cert", certFile, "--client-key", keyFile}, &out, &errOut); code != exitOK {
		t.Fatalf("admin info against a server that asks for no certificate = %d: %s", code, errOut.String())
	}
	if !strings.Contains(errOut.String(), "did not ask for a client certificate") {
		t.Fatalf("no warning that --client-cert was not presented: %q", errOut.String())
	}
	// The warning names the server's host and nothing else of its URL: a
	// password written into --server stays out of a log.
	errOut.Reset()
	withUser := strings.Replace(quiet.URL, "https://", "https://operator:hunter2@", 1)
	Execute([]string{"admin", "info", "--server", withUser, "--ca-file", quietCA,
		"--client-cert", certFile, "--client-key", keyFile}, &out, &errOut)
	if strings.Contains(errOut.String(), "hunter2") || !strings.Contains(errOut.String(), "did not ask") {
		t.Fatalf("the warning is missing, or prints the server URL's password: %q", errOut.String())
	}
}
