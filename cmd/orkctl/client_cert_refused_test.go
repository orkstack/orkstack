package main

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
)

type failingRoundTrip struct{ err error }

func (f failingRoundTrip) RoundTrip(*http.Request) (*http.Response, error) { return nil, f.err }

// TestClientCertNotice_ABrokenConnectionAfterTheCertificateSaysSo: a call
// whose connection broke after the server asked for and was given this
// client's certificate says the certificate may have been refused, as TLS
// 1.3 can end a refused handshake with a broken pipe rather than the
// server's alert; one the server never asked a certificate of, and any
// other error, keeps its own words.
func TestClientCertNotice_ABrokenConnectionAfterTheCertificateSaysSo(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		presented bool
		want      bool
	}{
		{"a broken pipe after the certificate", fmt.Errorf("write tcp: %w", syscall.EPIPE), true, true},
		{"a reset after the certificate", fmt.Errorf("read tcp: %w", syscall.ECONNRESET), true, true},
		{"a broken pipe the server asked no certificate for", fmt.Errorf("write tcp: %w", syscall.EPIPE), false, false},
		{"another error after the certificate", errors.New("dial tcp: connection refused"), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			presented := new(atomic.Bool)
			presented.Store(tc.presented)
			n := &clientCertNotice{Base: failingRoundTrip{tc.err}, presented: presented, server: "https://engine:8443", warn: &bytes.Buffer{}}
			req, _ := http.NewRequest(http.MethodPost, "https://engine:8443/x", nil)
			_, err := n.RoundTrip(req)
			if !errors.Is(err, tc.err) {
				t.Fatalf("the error %v no longer wraps %v", err, tc.err)
			}
			if got := strings.Contains(err.Error(), "may have refused this client's certificate"); got != tc.want {
				t.Fatalf("error = %q; names the certificate: %v, want %v", err, got, tc.want)
			}
		})
	}
}
