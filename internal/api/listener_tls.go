package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/tlsfiles"
)

// ListenerTLSSettings are the API listener's engine.tls.* settings, as
// written: file paths, never values.
type ListenerTLSSettings struct {
	CertFile     string
	KeyFile      string
	ClientCAFile string
}

// The settings and their variables, by the names a refusal and a metric use.
const (
	SettingTLSCertFile     = "engine.tls.cert_file"
	SettingTLSKeyFile      = "engine.tls.key_file"
	SettingTLSClientCAFile = "engine.tls.client_ca_file"

	EnvTLSCertFile     = "ORK_TLS_CERT_FILE"
	EnvTLSKeyFile      = "ORK_TLS_KEY_FILE"
	EnvTLSClientCAFile = "ORK_TLS_CLIENT_CA_FILE"
)

var listenerTLSEnv = map[string]string{
	SettingTLSCertFile:     EnvTLSCertFile,
	SettingTLSKeyFile:      EnvTLSKeyFile,
	SettingTLSClientCAFile: EnvTLSClientCAFile,
}

// listenerRefusal names a setting and its variable; its reason never holds a
// file's content.
func listenerRefusal(setting, reason string) error {
	return &tlsfiles.SettingError{Setting: setting, Reason: fmt.Sprintf("(%s) %s", listenerTLSEnv[setting], reason)}
}

// ListenerTLSSettingsFromEnv reads the settings from the environment, which
// the configuration file's keys are mapped onto (internal/config). A value
// that is white space alone is refused, never read as unset: read as unset
// it would serve in plaintext without a word.
func ListenerTLSSettingsFromEnv(getenv func(string) string) (ListenerTLSSettings, error) {
	var s ListenerTLSSettings
	for _, f := range []struct {
		setting string
		into    *string
	}{{SettingTLSCertFile, &s.CertFile}, {SettingTLSKeyFile, &s.KeyFile}, {SettingTLSClientCAFile, &s.ClientCAFile}} {
		raw := getenv(listenerTLSEnv[f.setting])
		*f.into = strings.TrimSpace(raw)
		if raw != "" && *f.into == "" {
			return ListenerTLSSettings{}, listenerRefusal(f.setting, "is white space alone; leave it unset or give it a value")
		}
	}
	return s, nil
}

// ListenerTLS is the API listener's TLS: its configuration, and the files it
// keeps re-reading.
type ListenerTLS struct {
	// Config is what ServerOptions.TLS takes.
	Config *tls.Config
	looks  []func()
}

// NewListenerTLS checks the settings as boot does and builds the listener's
// TLS; nil, with no error, when no certificate is set. The rules
// (docs/DEPLOY.md, "The API listener's TLS"): a certificate and its key come
// together; a client CA needs a certificate; every named file must read and
// parse and the key must match its certificate. There is no plaintext beside
// it on the port, and the minimum is TLS 1.2.
//
// With a client CA the listener requests a client certificate and does not
// require one, since a browser has none and signs in; a certificate that is
// presented and does not chain to the CA fails the handshake.
func NewListenerTLS(s ListenerTLSSettings, o tlsfiles.Options) (*ListenerTLS, error) {
	o.Subject, o.Refuse = "API TLS", listenerRefusal
	switch {
	case s.CertFile == "" && s.KeyFile == "" && s.ClientCAFile == "":
		return nil, nil
	case s.CertFile == "" && s.KeyFile != "":
		return nil, listenerRefusal(SettingTLSCertFile, "not set beside "+SettingTLSKeyFile+": a key needs its certificate")
	case s.CertFile != "" && s.KeyFile == "":
		return nil, listenerRefusal(SettingTLSKeyFile, "not set beside "+SettingTLSCertFile+": a certificate needs its key")
	case s.CertFile == "":
		return nil, listenerRefusal(SettingTLSClientCAFile, "set without "+SettingTLSCertFile+": a client certificate is asked for only over TLS")
	}
	pair, err := tlsfiles.Watch(o, []string{SettingTLSCertFile, SettingTLSKeyFile}, []string{s.CertFile, s.KeyFile},
		tlsfiles.LoadPair(listenerRefusal, SettingTLSCertFile, SettingTLSKeyFile))
	if err != nil {
		return nil, err
	}
	base := &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			c := pair.Current().Cert
			return &c, nil
		},
	}
	l := &ListenerTLS{Config: base, looks: []func(){func() { pair.Current() }}}
	if s.ClientCAFile == "" {
		return l, nil
	}
	roots, err := tlsfiles.Watch(o, []string{SettingTLSClientCAFile}, []string{s.ClientCAFile},
		tlsfiles.LoadRoots(listenerRefusal, SettingTLSClientCAFile))
	if err != nil {
		return nil, err
	}
	// The standard library reads ClientCAs once per configuration, so a
	// handshake gets the configuration built for the file's current roots:
	// one per adopted pool, kept until the roots change, so session
	// resumption works across handshakes that share it.
	var (
		mu      sync.Mutex
		forPool *x509.CertPool
		cached  *tls.Config
	)
	base.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		pool := roots.Current().Pool
		mu.Lock()
		defer mu.Unlock()
		if cached == nil || pool != forPool {
			cfg := base.Clone()
			cfg.GetConfigForClient = nil
			cfg.ClientAuth = tls.VerifyClientCertIfGiven
			cfg.ClientCAs = pool
			cached, forPool = cfg, pool
		}
		return cached, nil
	}
	l.looks = append(l.looks, func() { roots.Current() })
	return l, nil
}

// Refresh looks at every file now, as a handshake would.
func (l *ListenerTLS) Refresh() {
	for _, look := range l.looks {
		look()
	}
}

// Watch refreshes once a minute until ctx ends, so a rotation or an
// approaching end is seen while no client connects.
func (l *ListenerTLS) Watch(ctx context.Context) {
	ticker := time.NewTicker(tlsfiles.RereadEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.Refresh()
		}
	}
}
