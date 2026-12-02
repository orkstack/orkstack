package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/jwt"
)

// serviceAccountEnvVar and serviceAccountKeyEnvVar name the service account
// orkctl signs each request as, and the file holding its private key.
const (
	serviceAccountEnvVar    = "ORK_SERVICE_ACCOUNT"
	serviceAccountKeyEnvVar = "ORK_SERVICE_ACCOUNT_KEY"
	breakGlassReasonEnvVar  = "ORK_BREAK_GLASS_REASON"
)

// tokenFileEnvVar names a file holding the bearer token orkctl presents: a
// JWT that something else rotates, which is how CI passes a GitHub or
// Kubernetes token (docs/AUTHENTICATION.md, "From orkctl").
const tokenFileEnvVar = "ORK_TOKEN_FILE"

// caFileEnvVar is --ca-file's default. Unlike the flag, it applies only to an
// https server: an http one ignores it rather than refusing.
const caFileEnvVar = "ORK_CA_FILE"

// cliCredentials are how orkctl authenticates and which roots it trusts.
type cliCredentials struct {
	tokenFile  string
	caFile     string
	clientCert string
	clientKey  string
	// serviceAccount and serviceAccountKey sign one assertion a request
	// (authn-authz.md §3.2); reason is Ork-Reason, which break-glass needs.
	serviceAccount    string
	serviceAccountKey string
	reason            string
	signer            *jwt.Signer
	// presented records that a server asked for the client certificate and
	// was given it, at least once.
	presented *atomic.Bool
	// tls is the client TLS configuration an https server gets; nil means
	// the system's roots and no client certificate.
	tls *tls.Config
}

// resolveCredentials checks the credential flags and builds the TLS
// configuration they ask for. A client certificate takes precedence over a
// token file: with both, only the certificate is presented.
func (g *globalFlags) resolveCredentials() error {
	c := &g.creds
	if c.tokenFile == "" {
		c.tokenFile = os.Getenv(tokenFileEnvVar)
	}
	if c.tokenFile != "" && !strings.HasPrefix(g.server, "https://") && !loopbackServer(g.server) {
		return fmt.Errorf("a token file is presented only to an https:// server or a loopback http one: "+
			"%s would carry the token in the clear", g.server)
	}
	if c.caFile == "" && strings.HasPrefix(g.server, "https://") {
		c.caFile = strings.TrimSpace(os.Getenv(caFileEnvVar))
	}
	if (c.clientCert == "") != (c.clientKey == "") {
		return errors.New("--client-cert and --client-key are given together")
	}
	if err := g.resolveServiceAccount(); err != nil {
		return err
	}
	if c.caFile == "" && c.clientCert == "" {
		return nil
	}
	if !strings.HasPrefix(g.server, "https://") {
		return fmt.Errorf("--ca-file and --client-cert are for an https:// server; %s is not one", g.server)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.caFile != "" {
		raw, err := os.ReadFile(c.caFile)
		if err != nil {
			return fmt.Errorf("--ca-file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(raw) {
			return fmt.Errorf("--ca-file %s holds no PEM certificate", c.caFile)
		}
		cfg.RootCAs = pool
	}
	if c.clientCert != "" {
		pair, err := tls.LoadX509KeyPair(c.clientCert, c.clientKey)
		if err != nil {
			return fmt.Errorf("--client-cert and --client-key: %w", err)
		}
		// Presented whenever the server asks, whatever issuers it names: a
		// Go client given Certificates offers none the server's list does not
		// name, and the request would then go without it, silently. Given to
		// the server, a certificate it does not trust fails the handshake,
		// which says so.
		presented := new(atomic.Bool)
		c.presented = presented
		//
		// presented records that a server asked. orkctl keeps no TLS session
		// cache (cfg.ClientSessionCache stays nil), so every connection is a
		// full handshake and a server that wants a certificate always asks;
		// with a cache, a resumed session would ask for none and
		// clientCertNotice would warn falsely.
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			presented.Store(true)
			return &pair, nil
		}
	}
	c.tls = cfg
	return nil
}

// resolveServiceAccount reads --service-account and --service-account-key
// (or their environment variables), which are given together. A client
// certificate or a token file takes precedence: with either, no assertion
// is signed (authn-authz.md §9).
func (g *globalFlags) resolveServiceAccount() error {
	c := &g.creds
	if c.serviceAccount == "" {
		c.serviceAccount = os.Getenv(serviceAccountEnvVar)
	}
	if c.serviceAccountKey == "" {
		c.serviceAccountKey = os.Getenv(serviceAccountKeyEnvVar)
	}
	if c.reason == "" {
		c.reason = os.Getenv(breakGlassReasonEnvVar)
	}
	if (c.serviceAccount == "") != (c.serviceAccountKey == "") {
		return errors.New("--service-account and --service-account-key are given together")
	}
	if c.serviceAccount == "" {
		if c.reason != "" {
			return errors.New("--break-glass-reason is for a break-glass key (--service-account " + authn.BreakGlassAccount + ")")
		}
		return nil
	}
	if c.clientCert != "" || c.tokenFile != "" {
		if g.stderr != nil {
			_, _ = fmt.Fprintln(g.stderr, "warning: a client certificate or token file is given, and is sent instead of the service account")
		}
		return nil
	}
	if c.serviceAccount == authn.BreakGlassAccount && c.reason == "" {
		return errors.New("a break-glass request needs --break-glass-reason: why the key is used")
	}
	if c.serviceAccount != authn.BreakGlassAccount && c.reason != "" {
		return errors.New("--break-glass-reason is for a break-glass key (--service-account " + authn.BreakGlassAccount + ")")
	}
	if !strings.HasPrefix(g.server, "https://") && !loopbackServer(g.server) {
		return fmt.Errorf("a service account signs only for an https:// server or a loopback http one: %s", g.server)
	}
	signer, err := authn.ReadSignerFile(c.serviceAccountKey, "--service-account-key")
	if err != nil {
		return err
	}
	c.signer = signer
	return nil
}

// loopbackServer reports an http:// server on this host: the one place a
// bearer may travel without TLS.
func loopbackServer(server string) bool {
	u, err := url.Parse(server)
	if err != nil {
		return false
	}
	return authn.LoopbackHost(u.Hostname())
}

// clientCertNotice says, once, on stderr, that a server answered over TLS
// without asking for the client certificate --client-cert gave: the request
// then went without it, which the user would otherwise not see.
type clientCertNotice struct {
	Base      http.RoundTripper
	presented *atomic.Bool
	server    string
	warn      io.Writer
	once      sync.Once
}

func (n *clientCertNotice) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := n.Base.RoundTrip(request)
	if err != nil && n.presented.Load() && connectionBroken(err) {
		// Under TLS 1.3 the client finishes its handshake before the server
		// verifies its certificate, so a refused certificate can reach this
		// client as a broken connection rather than the server's alert.
		return response, fmt.Errorf("%w (%s asked for this client's certificate and then closed the connection: "+
			"it may have refused this client's certificate; check that --client-cert is issued by the engine's client CA)",
			err, serverHost(n.server))
	}
	if err == nil && response.TLS != nil && !n.presented.Load() {
		n.once.Do(func() {
			fmt.Fprintf(n.warn, "warning: %s did not ask for a client certificate, so --client-cert was not presented "+
				"(an engine asks for one when engine.tls.client_ca_file is set)\n", serverHost(n.server))
		})
	}
	return response, err
}

// warnWriter is where a warning goes: Execute's stderr, or os.Stderr when unset.
func (g *globalFlags) warnWriter() io.Writer {
	if g.stderr != nil {
		return g.stderr
	}
	return os.Stderr
}

// serverHost is the host and port of a --server URL, for a message: never its
// user information, which may hold a password.
func serverHost(server string) string {
	if u, err := url.Parse(server); err == nil && u.Host != "" {
		return u.Host
	}
	return "the server"
}
