package api_test

import (
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/testpki"
	"github.com/orkstack/orkstack/internal/tlsfiles"
)

// The API listener's TLS (engine.tls.*): off by default; with a certificate
// it serves HTTP/1.1 and HTTP/2 over TLS and no plaintext; with a client CA
// it requests a client certificate and refuses one that does not verify,
// but does not require one, since a browser has none.

type listenerPKI struct {
	dir      string
	ca       *testpki.CA
	certFile string
	keyFile  string
}

func newListenerPKI(t *testing.T) listenerPKI {
	t.Helper()
	dir := t.TempDir()
	ca := testpki.NewCA(t, "api")
	leaf := ca.Issue(t, testpki.LeafOptions{Name: "engine", Hosts: []string{"127.0.0.1"}})
	return listenerPKI{
		dir: dir, ca: ca,
		certFile: testpki.Write(t, dir, "tls.crt", leaf.CertPEM),
		keyFile:  testpki.Write(t, dir, "tls.key", leaf.KeyPEM),
	}
}

func TestListenerTLSSettings_BootRules(t *testing.T) {
	p := newListenerPKI(t)
	caFile := testpki.Write(t, p.dir, "ca.crt", p.ca.PEM)
	other := testpki.NewCA(t, "other").Issue(t, testpki.LeafOptions{Name: "x", Hosts: []string{"127.0.0.1"}})
	otherKey := testpki.Write(t, p.dir, "other.key", other.KeyPEM)
	notPEM := testpki.Write(t, p.dir, "garbage", []byte("not a certificate"))
	for _, tc := range []struct {
		name    string
		s       api.ListenerTLSSettings
		setting string // the refusal names it; empty means accepted
	}{
		{name: "nothing set is off", s: api.ListenerTLSSettings{}},
		{name: "a pair", s: api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: p.keyFile}},
		{name: "a pair and a client CA", s: api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: caFile}},
		{name: "a certificate alone", s: api.ListenerTLSSettings{CertFile: p.certFile}, setting: api.SettingTLSKeyFile},
		{name: "a key alone", s: api.ListenerTLSSettings{KeyFile: p.keyFile}, setting: api.SettingTLSCertFile},
		{name: "a client CA alone", s: api.ListenerTLSSettings{ClientCAFile: caFile}, setting: api.SettingTLSClientCAFile},
		{name: "a key of another certificate", s: api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: otherKey}, setting: api.SettingTLSKeyFile},
		{name: "a certificate that does not parse", s: api.ListenerTLSSettings{CertFile: notPEM, KeyFile: p.keyFile}, setting: api.SettingTLSCertFile},
		{name: "a client CA that does not parse", s: api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: notPEM}, setting: api.SettingTLSClientCAFile},
		{name: "a missing file", s: api.ListenerTLSSettings{CertFile: filepath.Join(p.dir, "absent"), KeyFile: p.keyFile}, setting: api.SettingTLSCertFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := api.NewListenerTLS(tc.s, tlsfiles.Options{})
			if tc.setting == "" {
				must.OKf(t, err, "NewListenerTLS")
				if (l == nil) != (tc.s.CertFile == "") {
					t.Fatalf("listener TLS = %v, want it on exactly when a certificate is set", l)
				}
				return
			}
			var refusal *tlsfiles.SettingError
			if !errors.As(err, &refusal) || refusal.Setting != tc.setting {
				t.Fatalf("err = %v, want a refusal of %s", err, tc.setting)
			}
			if strings.Contains(err.Error(), "BEGIN") {
				t.Fatalf("refusal %q holds a file's content", err)
			}
		})
	}
}

func TestListenerTLSSettingsFromEnv(t *testing.T) {
	env := map[string]string{
		api.EnvTLSCertFile:     " /etc/tls/tls.crt ",
		api.EnvTLSKeyFile:      "/etc/tls/tls.key",
		api.EnvTLSClientCAFile: "",
	}
	s, err := api.ListenerTLSSettingsFromEnv(func(k string) string { return env[k] })
	must.OKf(t, err, "ListenerTLSSettingsFromEnv")
	if s != (api.ListenerTLSSettings{CertFile: "/etc/tls/tls.crt", KeyFile: "/etc/tls/tls.key"}) {
		t.Fatalf("settings = %+v", s)
	}
	env[api.EnvTLSClientCAFile] = "  "
	if _, err := api.ListenerTLSSettingsFromEnv(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), api.SettingTLSClientCAFile) {
		t.Fatalf("white space alone: err = %v, want a refusal naming %s", err, api.SettingTLSClientCAFile)
	}
}

// serveTLS serves a handler that answers which protocol it was reached over
// and which client certificate was presented, over the listener's TLS.
func serveTLS(t *testing.T, l *api.ListenerTLS) string {
	t.Helper()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer := "none"
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			peer = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		_, _ = io.WriteString(w, r.Proto+" "+peer)
	})
	server := api.NewServerWith("127.0.0.1:0", handler, api.ServerOptions{TLS: l.Config})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must.OKf(t, err, "listen")
	go func() { _ = api.Serve(server, ln) }()
	t.Cleanup(func() { _ = server.Close() })
	return ln.Addr().String()
}

func get(t *testing.T, addr string, cfg *tls.Config, h2 bool) (string, error) {
	t.Helper()
	transport := &http.Transport{TLSClientConfig: cfg, ForceAttemptHTTP2: h2}
	if !h2 {
		transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	resp, err := client.Get("https://" + addr + "/")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

func TestListenerTLS_ServesHTTP1AndHTTP2AndNoPlaintext(t *testing.T) {
	p := newListenerPKI(t)
	l, err := api.NewListenerTLS(api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: p.keyFile}, tlsfiles.Options{})
	must.OKf(t, err, "NewListenerTLS")
	addr := serveTLS(t, l)

	for _, tc := range []struct {
		h2   bool
		want string
	}{{h2: true, want: "HTTP/2.0 none"}, {h2: false, want: "HTTP/1.1 none"}} {
		got, err := get(t, addr, &tls.Config{RootCAs: p.ca.Pool()}, tc.h2)
		must.OKf(t, err, "GET over TLS (h2=%v)", tc.h2)
		if got != tc.want {
			t.Fatalf("h2=%v: answered %q, want %q", tc.h2, got, tc.want)
		}
	}

	// Plaintext on the same port is not served.
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + addr + "/")
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode < 400 {
			t.Fatalf("plaintext answered %d, want no plaintext service", resp.StatusCode)
		}
	}

	// The minimum is TLS 1.2.
	if _, err := get(t, addr, &tls.Config{RootCAs: p.ca.Pool(), MaxVersion: tls.VersionTLS11}, false); err == nil {
		t.Fatal("a TLS 1.1 client was served")
	}
}

// A client certificate is requested, not required; one that does not verify
// fails the handshake.
func TestListenerTLS_ClientCertificateRequestedNotRequired(t *testing.T) {
	p := newListenerPKI(t)
	caFile := testpki.Write(t, p.dir, "clients.crt", p.ca.PEM)
	l, err := api.NewListenerTLS(api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: caFile}, tlsfiles.Options{})
	must.OKf(t, err, "NewListenerTLS")
	addr := serveTLS(t, l)

	got, err := get(t, addr, &tls.Config{RootCAs: p.ca.Pool()}, true)
	must.OKf(t, err, "GET without a client certificate")
	if got != "HTTP/2.0 none" {
		t.Fatalf("answered %q, want a request served with no client certificate", got)
	}

	client := p.ca.Issue(t, testpki.LeafOptions{Name: "orkctl", Client: true})
	got, err = get(t, addr, &tls.Config{RootCAs: p.ca.Pool(), Certificates: []tls.Certificate{client.TLS(t)}}, true)
	must.OKf(t, err, "GET with a client certificate")
	if got != "HTTP/2.0 orkctl" {
		t.Fatalf("answered %q, want the client certificate seen", got)
	}

	// A Go client offers a certificate only of an issuer the server named,
	// so the stranger's is presented regardless, as another client would.
	stranger := testpki.NewCA(t, "stranger").Issue(t, testpki.LeafOptions{Name: "stranger", Client: true}).TLS(t)
	presents := &tls.Config{RootCAs: p.ca.Pool(), GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &stranger, nil
	}}
	if _, err := get(t, addr, presents, true); err == nil {
		t.Fatal("a client certificate of another CA was accepted")
	}
}

// A certificate and a client CA rotated on disk are used without a restart;
// a half-written pair is not adopted.
func TestListenerTLS_RotationWithoutARestart(t *testing.T) {
	p := newListenerPKI(t)
	caFile := testpki.Write(t, p.dir, "clients.crt", p.ca.PEM)
	now := time.Now()
	clock := func() time.Time { return now }
	l, err := api.NewListenerTLS(api.ListenerTLSSettings{CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: caFile},
		tlsfiles.Options{Now: clock, Logger: slog.New(slog.DiscardHandler)})
	must.OKf(t, err, "NewListenerTLS")
	addr := serveTLS(t, l)

	next := testpki.NewCA(t, "next")
	leaf := next.Issue(t, testpki.LeafOptions{Name: "engine-next", Hosts: []string{"127.0.0.1"}})
	clientNext := next.Issue(t, testpki.LeafOptions{Name: "orkctl-next", Client: true})

	// Half written: a new certificate beside the old key is not adopted.
	must.OKf(t, os.WriteFile(p.certFile, leaf.CertPEM, 0o600), "write certificate")
	now = now.Add(2 * time.Minute)
	l.Refresh()
	if _, err := get(t, addr, &tls.Config{RootCAs: p.ca.Pool()}, true); err != nil {
		t.Fatalf("the old pair stopped being served while the new one was half written: %v", err)
	}

	must.OKf(t, os.WriteFile(p.keyFile, leaf.KeyPEM, 0o600), "write key")
	must.OKf(t, os.WriteFile(caFile, next.PEM, 0o600), "write client CA")
	now = now.Add(2 * time.Minute)
	l.Refresh()
	got, err := get(t, addr, &tls.Config{RootCAs: next.Pool(), Certificates: []tls.Certificate{clientNext.TLS(t)}}, true)
	must.OKf(t, err, "GET after rotation")
	if got != "HTTP/2.0 orkctl-next" {
		t.Fatalf("answered %q, want the rotated server certificate and client CA in use", got)
	}
	if _, err := get(t, addr, &tls.Config{RootCAs: p.ca.Pool()}, true); err == nil {
		t.Fatal("the old server certificate is still served after rotation")
	}
}
