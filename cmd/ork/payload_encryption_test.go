package main

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/telemetry"
)

func envOf(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func writePayloadKey(t *testing.T, fill byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "engine.key")
	if err := os.WriteFile(p, bytes.Repeat([]byte{fill}, payloadcrypt.KeySize), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// payload_encryption.* (docs/PAYLOAD_ENCRYPTION.md): what the engine reads,
// and every refusal naming its setting. Encryption is enabled by default; a
// key file that is not listed leaves it unavailable, naming the setting,
// and refuses no boot.
func TestPayloadEncryptionFromEnv(t *testing.T) {
	good, other := writePayloadKey(t, 7), writePayloadKey(t, 8)
	for name, tc := range map[string]struct {
		env         map[string]string
		enabled     bool
		keys        int
		unavailable string
		refused     string
	}{
		"unset":                  {env: map[string]string{}, enabled: true, unavailable: "payload_encryption.engine_key_files"},
		"enabled with two keys":  {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good + ", " + other}, enabled: true, keys: 2},
		"turned off":             {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "false"}},
		"not a bool":             {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "maybe"}, refused: "payload_encryption.enabled"},
		"enabled with no key":    {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true"}, enabled: true, unavailable: "payload_encryption.engine_key_files"},
		"a key file not there":   {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good + ",/no/such/key"}, refused: "payload_encryption.engine_key_files"},
		"a relative key file":    {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": "engine.key"}, refused: "absolute"},
		"one key listed twice":   {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good + "," + good}, refused: "listed twice"},
		"keys and not enabled":   {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "false", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good}, keys: 1},
		"a bad key, not enabled": {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": "/no/such/key"}, refused: "payload_encryption.engine_key_files"},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := payloadEncryptionFromEnv(envOf(tc.env))
			if tc.refused != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refused) {
					t.Fatalf("= %v, want a refusal naming %q", err, tc.refused)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.enabled != tc.enabled || len(c.keys.IDs()) != tc.keys {
				t.Fatalf("enabled %t with %d keys, want %t with %d", c.enabled, len(c.keys.IDs()), tc.enabled, tc.keys)
			}
			if (tc.unavailable == "") != (c.unavailable == "") || !strings.Contains(c.unavailable, tc.unavailable) {
				t.Fatalf("unavailable %q, want one naming %q", c.unavailable, tc.unavailable)
			}
		})
	}
}

// Encryption rests on release versioning (an encrypted run must never reach
// a build that cannot read it), on the identity issuer the engine logs in to
// a key provider with, which needs enforce, and on an engine key. Without
// one the engine boots as one with encryption off and says why; with all of
// them and no key allowed it says no namespace may select a key. Short of
// any but the key, it still holds its keys, so a run already sealed stays
// readable.
func TestPayloadEncryption_Settle(t *testing.T) {
	keys, err := payloadEncryptionFromEnv(envOf(map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": writePayloadKey(t, 7)}))
	if err != nil {
		t.Fatal(err)
	}
	allowed := keys
	allowed.allowedKeys, err = api.ParseAllowedPayloadKeys([]string{"aws arn:aws:iam::1:role/ork alias/ork"})
	if err != nil {
		t.Fatal(err)
	}
	noKey, err := payloadEncryptionFromEnv(envOf(map[string]string{}))
	if err != nil {
		t.Fatal(err)
	}
	off := allowed
	off.enabled = false
	const build, issuer = "b1", "https://ork.example"
	for name, tc := range map[string]struct {
		c                   payloadEncryptionConfig
		build, mode, issuer string
		on, holds           bool
		code, says          string
	}{
		"turned off":             {c: off, build: build, mode: authn.ModeEnforce, issuer: issuer, code: payloadcrypt.ReasonPayloadEncryptionDisabled, says: "payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) is false", holds: false},
		"on, with all it needs":  {c: allowed, build: build, mode: authn.ModeEnforce, issuer: issuer, on: true, holds: true},
		"on, no key allowed":     {c: keys, build: build, mode: authn.ModeEnforce, issuer: issuer, on: true, code: payloadcrypt.ReasonPayloadEncryptionNoKeyAllowed, says: "payload_encryption.allowed_keys", holds: true},
		"on, no engine key":      {c: noKey, build: build, mode: authn.ModeEnforce, issuer: issuer, code: payloadcrypt.ReasonPayloadEncryptionNoEngineKey, says: "payload_encryption.engine_key_files", holds: false},
		"on, no build id":        {c: allowed, mode: authn.ModeEnforce, issuer: issuer, code: payloadcrypt.ReasonPayloadEncryptionNoBuildID, says: "ORK_BUILD_ID", holds: true},
		"on, auth observed only": {c: allowed, build: build, mode: authn.ModeObserve, issuer: issuer, code: payloadcrypt.ReasonPayloadEncryptionAuthNotEnforced, says: "auth.mode", holds: true},
		"on, auth asserted":      {c: allowed, build: build, issuer: issuer, code: payloadcrypt.ReasonPayloadEncryptionAuthNotEnforced, says: "auth.mode", holds: true},
		"on, no issuer":          {c: allowed, build: build, mode: authn.ModeEnforce, code: payloadcrypt.ReasonPayloadEncryptionNoIssuer, says: "identity.issuer", holds: true},
	} {
		t.Run(name, func(t *testing.T) {
			got := tc.c.settle(tc.build, tc.mode, tc.issuer)
			if got.on() != tc.on {
				t.Fatalf("on = %t, want %t (%q)", got.on(), tc.on, got.status())
			}
			// An engine short of a prerequisite still holds the keys it was
			// given, so a run already encrypted stays readable; only turning
			// encryption off, or listing no key, leaves it none.
			if (got.engineKeys() != nil) != tc.holds {
				t.Fatalf("the engine holds keys %t, want %t", got.engineKeys() != nil, tc.holds)
			}
			says := got.status()
			if (tc.says == "") != (says == "") || !strings.Contains(says, tc.says) {
				t.Fatalf("status %q, want one naming %q", says, tc.says)
			}
			// A client matches on the reason, which leads the status.
			if tc.code != "" && !strings.HasPrefix(says, tc.code+": ") {
				t.Fatalf("status %q, want it to begin with %s", says, tc.code)
			}
		})
	}
}

// With payload encryption on, the engine dials with the engines' keys: its
// failure converter seals, so an error no run's key marks is withheld rather
// than written in plaintext. Off, it writes errors as it always did.
func TestPayloadEncryption_TheEngineDialsWithItsKeys(t *testing.T) {
	clearTelemetryEnv(t)
	_, sinks, err := telemetry.Boot(telemetry.ServiceEngine)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	keys, err := payloadEncryptionFromEnv(envOf(map[string]string{
		"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": writePayloadKey(t, 7)}))
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		payload  payloadEncryptionConfig
		withheld bool
	}{
		"enabled":             {payload: keys, withheld: true},
		"keys listed, not on": {payload: payloadEncryptionConfig{keys: keys.keys}},
		"off":                 {},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := config{temporalAddress: testAddress, temporalNamespace: "ork-payload", payload: tc.payload}
			got, _ := dialedWith(t, cfg, sinks, logger)
			message := got.FailureConverter.ErrorToFailure(errors.New("the task said " + payloadCanary)).GetMessage()
			if strings.Contains(message, payloadCanary) == tc.withheld {
				t.Fatalf("an unmarked error is written %q; withheld %t", message, tc.withheld)
			}
			// Its activities, PublishEvent first, open a run's sealed
			// arguments with the run's key: the converter asks the run keys
			// of this client, never refuses as one that holds none.
			key, err := payloadcrypt.NewKey(bytes.Repeat([]byte{3}, payloadcrypt.KeySize))
			if err != nil {
				t.Fatal(err)
			}
			sealed, err := engine.NewDataConverter(nil).ToPayload(payloadcrypt.Seal(payloadcrypt.NewScope(key, payloadcrypt.RunContext("ork-sealed")), payloadCanary))
			if err != nil {
				t.Fatal(err)
			}
			var opened string
			err = got.DataConverter.FromPayload(sealed, &opened)
			if keyed := err != nil && !strings.Contains(err.Error(), "outside a run's workflow code"); keyed != tc.withheld || opened == payloadCanary {
				t.Fatalf("a run's sealed payload reads %q, %v; opened through the run's key %t", opened, err, tc.withheld)
			}
		})
	}
}

const payloadCanary = "canary-pk-w1"

// payload_encryption.rotate_every and allowed_keys: a duration of at least a
// minute (24 h by default), and the entries a namespace may select its key
// from (none by default); each refusal names its setting.
func TestPayloadEncryptionFromEnv_RotationAndAllowedKeys(t *testing.T) {
	c, err := payloadEncryptionFromEnv(envOf(map[string]string{}))
	if err != nil || c.rotateEvery != 24*time.Hour || len(c.allowedKeys) != 0 {
		t.Fatalf("defaults = %v, %d keys, %v; want 24h and none", c.rotateEvery, len(c.allowedKeys), err)
	}
	c, err = payloadEncryptionFromEnv(envOf(map[string]string{"ORK_PAYLOAD_ENCRYPTION_ROTATE_EVERY": "6h",
		"ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS": "kms arn:aws:iam::1:role/ork-* alias/ork-*, transit ork-* transit/ork-*"}))
	if err != nil || c.rotateEvery != 6*time.Hour || !c.allowedKeys.Allows("transit", "ork-a", "transit/ork-a") {
		t.Fatalf("= %v, %v, %v", c.rotateEvery, c.allowedKeys, err)
	}
	for env, raw := range map[string]string{"ORK_PAYLOAD_ENCRYPTION_ROTATE_EVERY": "30s", "ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS": "kms only-two"} {
		if _, err := payloadEncryptionFromEnv(envOf(map[string]string{env: raw})); err == nil || !strings.Contains(err.Error(), env) {
			t.Errorf("%s=%q = %v, want a refusal naming it", env, raw, err)
		}
	}
}
