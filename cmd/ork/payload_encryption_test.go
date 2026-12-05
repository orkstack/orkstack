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
// and every refusal naming its setting.
func TestPayloadEncryptionFromEnv(t *testing.T) {
	good, other := writePayloadKey(t, 7), writePayloadKey(t, 8)
	for name, tc := range map[string]struct {
		env     map[string]string
		enabled bool
		keys    int
		refused string
	}{
		"unset":                  {env: map[string]string{}},
		"enabled with two keys":  {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good + ", " + other}, enabled: true, keys: 2},
		"not a bool":             {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "maybe"}, refused: "payload_encryption.enabled"},
		"enabled with no key":    {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true"}, refused: "payload_encryption.engine_key_files"},
		"a key file not there":   {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good + ",/no/such/key"}, refused: "payload_encryption.engine_key_files"},
		"a relative key file":    {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": "engine.key"}, refused: "absolute"},
		"one key listed twice":   {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENABLED": "true", "ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good + "," + good}, refused: "listed twice"},
		"keys and not enabled":   {env: map[string]string{"ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES": good}, keys: 1},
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
		})
	}
}

// Encryption needs release versioning (an encrypted run must never reach a
// build that cannot read it) and the identity issuer the engine logs in to a
// key provider with, which needs enforce.
func TestPayloadEncryption_CheckBoot(t *testing.T) {
	on := payloadEncryptionConfig{enabled: true}
	for name, tc := range map[string]struct {
		c                   payloadEncryptionConfig
		build, mode, issuer string
		refused             string
	}{
		"off asks nothing":       {c: payloadEncryptionConfig{}},
		"on, with all it needs":  {c: on, build: "b1", mode: authn.ModeEnforce, issuer: "https://ork.example"},
		"on, no build id":        {c: on, mode: authn.ModeEnforce, issuer: "https://ork.example", refused: "ORK_BUILD_ID"},
		"on, auth observed only": {c: on, build: "b1", mode: authn.ModeObserve, issuer: "https://ork.example", refused: "auth.mode"},
		"on, no issuer":          {c: on, build: "b1", mode: authn.ModeEnforce, refused: "identity.issuer"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.c.checkBoot(tc.build, tc.mode, tc.issuer)
			if tc.refused == "" && err != nil {
				t.Fatal(err)
			}
			if tc.refused != "" && (err == nil || !strings.Contains(err.Error(), tc.refused)) {
				t.Fatalf("= %v, want a refusal naming %q", err, tc.refused)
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
