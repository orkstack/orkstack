package main

import (
	"errors"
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
	// enabled is payload_encryption.enabled: the engine holds the engines'
	// payload keys, reads and writes sealed payloads with them, and a
	// namespace may select a key.
	enabled bool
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

// engineKeys is what the engine holds: the keys when enabled, else none.
func (c payloadEncryptionConfig) engineKeys() *payloadcrypt.EngineKeys {
	if !c.enabled {
		return nil
	}
	return c.keys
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
	c := payloadEncryptionConfig{rotateEvery: payloadcrypt.DefaultDataKeyRotation}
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
		return c, errors.New("payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) is set, and payload_encryption.engine_key_files (ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES) lists no key")
	}
	return c, nil
}

// checkBoot refuses encryption without what it rests on: release versioning,
// so a sealed run never reaches a build that cannot read it, and the identity
// issuer in enforce, which the engine logs in to a namespace's key provider
// with (docs/PAYLOAD_ENCRYPTION.md).
func (c payloadEncryptionConfig) checkBoot(buildID, authMode, issuer string) error {
	if !c.enabled {
		return nil
	}
	if buildID == "" {
		return errors.New("payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) needs release versioning: set ORK_BUILD_ID (docs/DEPLOY.md)")
	}
	if authMode != authn.ModeEnforce {
		return fmt.Errorf("payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) needs auth.mode (ORK_AUTH_MODE) enforce, not %q: the engine logs in to a namespace's key provider as an identity it issues", authMode)
	}
	if issuer == "" {
		return errors.New("payload_encryption.enabled (ORK_PAYLOAD_ENCRYPTION_ENABLED) needs identity.issuer (ORK_IDENTITY_ISSUER): the engine logs in to a namespace's key provider as an identity it issues")
	}
	return nil
}
