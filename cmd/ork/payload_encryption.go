package main

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// payloadEncryptionConfig is payload_encryption.*, the engine's side of
// payload encryption (docs/PAYLOAD_ENCRYPTION.md).
type payloadEncryptionConfig struct {
	// enabled is payload_encryption.enabled, true by default: the engine
	// holds the engines' payload keys, reads and writes sealed payloads with
	// them, and a namespace may select a key, once everything encryption
	// rests on is there (settle).
	enabled bool
	// unavailable says why encryption is enabled and not in force: what it
	// rests on that is missing. Empty when it is in force or turned off.
	unavailable string
	// keys are payload_encryption.engine_key_files, read at boot; nil when
	// none is listed. They are given to the engine only when enabled.
	keys *payloadcrypt.EngineKeys
	// rotateEvery is payload_encryption.rotate_every: how long an engine
	// derives new runs' keys from one data key before it makes another.
	rotateEvery time.Duration
	// allowedKeys is payload_encryption.allowed_keys: the keys a namespace
	// may select; none by default.
	allowedKeys api.AllowedPayloadKeys
}

// minPayloadKeyRotation is payload_encryption.rotate_every's least.
const minPayloadKeyRotation = time.Minute

// on reports whether encryption is in force: enabled, with everything it
// rests on. Off, the engine is one with encryption turned off.
func (c payloadEncryptionConfig) on() bool {
	return c.enabled && c.unavailable == "" && c.keys != nil
}

// engineKeys is what the engine holds: the keys it was given whenever
// encryption is enabled, also while something else it rests on is missing,
// so that a run already encrypted stays readable. Only on() lets a run start
// encrypted or a namespace select a key. Turned off, it holds none.
func (c payloadEncryptionConfig) engineKeys() *payloadcrypt.EngineKeys {
	if !c.enabled {
		return nil
	}
	return c.keys
}

// status says why no namespace may select a key, naming the setting to
// change; empty when one may. It is what GetSystemInfo, `orkctl admin
// info` and the Admin page show.
func (c payloadEncryptionConfig) status() string {
	switch {
	case !c.enabled:
		return payloadcrypt.ReasonPayloadEncryptionDisabled + ": payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) is false"
	case c.unavailable != "":
		return c.unavailable
	case len(c.allowedKeys) == 0:
		return payloadcrypt.ReasonPayloadEncryptionNoKeyAllowed + ": payload_encryption.allowed_keys (ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS) allows no key"
	}
	return ""
}

// payloadEncryptionFromEnv reads payload_encryption.*. Every listed key file
// is read, enabled or not, so a file the engine could not use refuses the
// boot that lists it rather than the one that turns encryption on. Every
// error refuses the boot, naming its setting.
func payloadEncryptionFromEnv(lookup func(string) (string, bool)) (payloadEncryptionConfig, error) {
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}
	c := payloadEncryptionConfig{enabled: payloadcrypt.DefaultEnabled, rotateEvery: payloadcrypt.DefaultDataKeyRotation}
	if raw := get("ORK_PAYLOAD_ENCRYPTION_ROTATE_EVERY"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minPayloadKeyRotation {
			return c, fmt.Errorf("payload_encryption.rotate_every (ORK_PAYLOAD_ENCRYPTION_ROTATE_EVERY) %q is not a duration of %s or more", raw, minPayloadKeyRotation)
		}
		c.rotateEvery = d
	}
	var entries []string
	for _, e := range strings.Split(get("ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS"), ",") {
		if e = strings.TrimSpace(e); e != "" {
			entries = append(entries, e)
		}
	}
	allowed, err := api.ParseAllowedPayloadKeys(entries)
	if err != nil {
		return c, err
	}
	c.allowedKeys = allowed
	if raw := get("ORK_PAYLOAD_ENCRYPTION_ENABLED"); raw != "" {
		on, err := strconv.ParseBool(raw)
		if err != nil {
			return c, fmt.Errorf("payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) %q is not true or false", raw)
		}
		c.enabled = on
	}
	var files []string
	for _, f := range strings.Split(get("ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES"), ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		if !filepath.IsAbs(f) {
			return c, fmt.Errorf("payload_encryption.engine_key_files (ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES) %q is not an absolute path", f)
		}
		files = append(files, f)
	}
	if len(files) > 0 {
		keys, err := payloadcrypt.LoadEngineKeys(files)
		if err != nil {
			return c, fmt.Errorf("payload_encryption.engine_key_files (ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES): %w", err)
		}
		c.keys = keys
	}
	if c.enabled && c.keys == nil {
		c.unavailable = payloadcrypt.ReasonPayloadEncryptionNoEngineKey + ": payload_encryption.engine_key_files (ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES) lists no engine key"
	}
	return c, nil
}

// settle holds enabled encryption to what it rests on: release versioning,
// so a sealed run never reaches a build that cannot read it, and the
// identity issuer in enforce, which the engine logs in to a namespace's key
// provider with (docs/PAYLOAD_ENCRYPTION.md). What is missing leaves it
// unavailable, naming its setting; it never refuses the boot, so a
// deployment that has not set them up runs as one with encryption off.
func (c payloadEncryptionConfig) settle(buildID, authMode, issuer string) payloadEncryptionConfig {
	if !c.enabled || c.unavailable != "" {
		return c
	}
	switch {
	case buildID == "":
		c.unavailable = payloadcrypt.ReasonPayloadEncryptionNoBuildID + ": ORK_BUILD_ID is not set, so release versioning is off and an encrypted run could reach a build that cannot read it"
	case authMode != authn.ModeEnforce:
		c.unavailable = fmt.Sprintf("%s: auth.mode (ORK_AUTH_MODE) is %q, not enforce: the engine logs in to a namespace's key provider as an identity it issues", payloadcrypt.ReasonPayloadEncryptionAuthNotEnforced, orAsserted(authMode))
	case issuer == "":
		c.unavailable = payloadcrypt.ReasonPayloadEncryptionNoIssuer + ": identity.issuer (ORK_IDENTITY_ISSUER) is not set: the engine logs in to a namespace's key provider as an identity it issues"
	}
	return c
}

// orAsserted names an unset auth mode as the one it means.
func orAsserted(mode string) string {
	if mode == "" {
		return authn.ModeAsserted
	}
	return mode
}
