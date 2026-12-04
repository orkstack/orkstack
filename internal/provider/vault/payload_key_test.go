package vault

import (
	"bytes"
	"encoding/base64"
	"net/http"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/provider"
)

// A payload key at Vault is a Transit mount and a key's name.
func TestProvider_ParsePayloadKey(t *testing.T) {
	p := &vaultProvider{}
	for key, ok := range map[string]bool{
		"transit/ork-payments":    true,
		"kv/transit/ork-payments": true,
		"ork-payments":            false,
		"transit/":                false,
		"/ork-payments":           false,
		"transit/../ork":          false,
		"transit/ork payments":    false,
		"transit//ork":            false,
	} {
		if err := p.ParsePayloadKey(key); (err == nil) != ok {
			t.Errorf("ParsePayloadKey(%q) = %v, want ok %t", key, err, ok)
		}
	}
}

// FuzzTransitKey: a Transit payload key that is accepted splits into a mount
// and a name that join back to it, every segment a plain name.
func FuzzTransitKey(f *testing.F) {
	for _, seed := range []string{"transit/ork-payments", "kv/transit/ork-payments", "transit/", "/x", "transit/../ork", "transit//ork"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		mount, name, err := transitKey(key)
		if err != nil {
			return
		}
		if mount+"/"+name != key || strings.Contains(key, "//") || strings.Contains("/"+key+"/", "/../") || strings.Contains("/"+key+"/", "/./") {
			t.Fatalf("%q split as %q / %q", key, mount, name)
		}
	})
}

// EncryptDataKey wraps a data key under a Transit key: a POST to the key's
// encrypt path with the plaintext in base64. Vault is a fake here for the
// request's shape and for faults; the real round trip is
// TestIntegration_VaultProvider_RewrapsADataKey.
func TestSession_EncryptDataKey(t *testing.T) {
	f := newFault(t)
	f.on(loginPath, body(loginBody("hvs.k", 3600)))
	f.on(revokePath, status(204))
	var asked map[string]any
	f.on("POST transit/encrypt/ork-new", func(w http.ResponseWriter, r *http.Request) {
		asked = sent(t, r)
		_, _ = w.Write([]byte(`{"data":{"ciphertext":"vault:v1:wrapped-again"}}`))
	})
	s := f.mustLogin(f.provider())
	plain := bytes.Repeat([]byte{9}, provider.DataKeySize)
	wrapped, err := s.EncryptDataKey(t.Context(), "transit/ork-new", plain)
	if err != nil || string(wrapped) != "vault:v1:wrapped-again" {
		t.Fatalf("EncryptDataKey = %q, %v", wrapped, err)
	}
	if got, _ := asked["plaintext"].(string); got != base64.StdEncoding.EncodeToString(plain) || len(asked) != 1 {
		t.Errorf("asked %v", asked)
	}
}

// A plaintext that is not a data key, and a reference that is not a Transit
// key, are refused before Vault is asked; an answer with no ciphertext is
// unavailable, and Vault's refusal is classed as the other data key calls'.
func TestSession_EncryptDataKeyRefusals(t *testing.T) {
	f := newFault(t)
	f.on(loginPath, body(loginBody("hvs.k", 3600)))
	f.on(revokePath, status(204))
	f.on("POST transit/encrypt/empty", body(`{"data":{}}`))
	f.on("POST transit/encrypt/denied", status(403))
	s := f.mustLogin(f.provider())
	good := make([]byte, provider.DataKeySize)
	if _, err := s.EncryptDataKey(t.Context(), "transit/ork", []byte("short")); provider.ClassOf(err) != provider.Invalid {
		t.Errorf("a short plaintext: %v", err)
	}
	if _, err := s.EncryptDataKey(t.Context(), "ork", good); provider.ClassOf(err) != provider.Invalid {
		t.Errorf("a key with no mount: %v", err)
	}
	if _, err := s.EncryptDataKey(t.Context(), "transit/empty", good); provider.ClassOf(err) != provider.Unavailable {
		t.Errorf("no ciphertext: %v", err)
	}
	if _, err := s.EncryptDataKey(t.Context(), "transit/denied", good); provider.ClassOf(err) != provider.Refused {
		t.Errorf("a refusal: %v, want class Refused", err)
	}
	if n := f.count("POST transit/encrypt/ork"); n != 0 {
		t.Errorf("Vault was asked %d times for what was refused before it", n)
	}
}
