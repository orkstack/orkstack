package payloadcrypt

// Why no namespace may select a payload key: the reason that leads an
// engine's GetSystemInfo payload_encryption_unavailable, its boot warning and
// `orkctl admin info` ("REASON: what is missing and the setting that supplies
// it"), so a client can match on it (docs/REASONS.md). None refuses a boot.
const (
	// ReasonPayloadEncryptionDisabled: payload_encryption.enabled is false.
	ReasonPayloadEncryptionDisabled = "PAYLOAD_ENCRYPTION_DISABLED"
	// ReasonPayloadEncryptionNoEngineKey: payload_encryption.engine_key_files
	// lists no key.
	ReasonPayloadEncryptionNoEngineKey = "PAYLOAD_ENCRYPTION_NO_ENGINE_KEY"
	// ReasonPayloadEncryptionNoBuildID: ORK_BUILD_ID is not set, so release
	// versioning is off.
	ReasonPayloadEncryptionNoBuildID = "PAYLOAD_ENCRYPTION_NO_BUILD_ID"
	// ReasonPayloadEncryptionAuthNotEnforced: auth.mode is not enforce.
	ReasonPayloadEncryptionAuthNotEnforced = "PAYLOAD_ENCRYPTION_AUTH_NOT_ENFORCED"
	// ReasonPayloadEncryptionNoIssuer: identity.issuer is not set.
	ReasonPayloadEncryptionNoIssuer = "PAYLOAD_ENCRYPTION_NO_ISSUER"
	// ReasonPayloadEncryptionNoKeyAllowed: encryption is in force and
	// payload_encryption.allowed_keys allows no key.
	ReasonPayloadEncryptionNoKeyAllowed = "PAYLOAD_ENCRYPTION_NO_KEY_ALLOWED"
)
