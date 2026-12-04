package provider

import "context"

// PayloadKeys is a Provider whose type can hold a namespace's payload key
// (docs/PAYLOAD_ENCRYPTION.md): a KMS key, a Transit key. The engine logs in
// as the namespace's key user (Login, with the namespace in Attempt) and asks
// the session for data keys under it (DataKeySession).
type PayloadKeys interface {
	// ParsePayloadKey checks a payload key's reference, as a namespace's
	// policy names it. It does no I/O.
	ParsePayloadKey(key string) error
}

// DataKeySession is a Session that makes and opens data keys under a
// payload key. A data key is 256 random bits made at the provider; its
// wrapped form is what the provider gives back to open it again, bound to
// the session's namespace.
type DataKeySession interface {
	// GenerateDataKey makes a data key under key: its plaintext, which never
	// leaves the engine's memory, and its wrapped form, which is stored.
	GenerateDataKey(ctx context.Context, key string) (plaintext, wrapped []byte, err error)
	// DecryptDataKey opens a wrapped data key made under key.
	DecryptDataKey(ctx context.Context, key string, wrapped []byte) ([]byte, error)
	// EncryptDataKey wraps an existing data key (DataKeySize bytes) under
	// key, bound to the session's namespace as GenerateDataKey binds one, and
	// answers the wrapped form. It is what a re-wrap under another key needs;
	// the plaintext stays the caller's, who clears it.
	EncryptDataKey(ctx context.Context, key string, plaintext []byte) (wrapped []byte, err error)
}

// DataKeySize is the size of a data key, in bytes.
const DataKeySize = 32
