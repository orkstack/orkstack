package artifacts

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// PayloadKeyAlgorithm is the one algorithm a namespace's data key serves:
// AES-256-GCM, under keys derived from it (docs/PAYLOAD_ENCRYPTION.md).
const PayloadKeyAlgorithm = "AES-256-GCM"

// ErrPayloadKeyExists is a data key's id already stored: ids are random,
// so the store that says so has not answered this write.
var ErrPayloadKeyExists = errors.New("artifacts: a payload key of this id is already stored")

// PayloadKeyRecord is one data key of a namespace, as an engine made it:
// wrapped by the namespace's key at its provider, never in plaintext. It is
// the namespace's own way back to the keys of the runs derived from it, so
// it is written once, before its first run's key is derived, and never
// deleted (payload-encryption.md §4).
type PayloadKeyRecord struct {
	ID          string    `json:"id"`
	Namespace   string    `json:"namespace"`
	NamespaceID string    `json:"namespace_id"`
	Provider    string    `json:"provider"`
	Principal   string    `json:"principal"`
	Key         string    `json:"key"`
	Wrapped     []byte    `json:"wrapped"`
	Algorithm   string    `json:"algorithm"`
	CreatedAt   time.Time `json:"created_at"`
	// By is the engine that made it.
	By string `json:"by,omitzero"`
}

// payloadKeyID is a data key's id: pk_ and a lowercase base32 UUIDv7.
var payloadKeyID = regexp.MustCompile(`^pk_[0-9a-z]{26}$`)

// maxPayloadKeyRecord bounds one stored data key.
const maxPayloadKeyRecord = 16 << 10

// PayloadKeyRecordKey is metadata/identity/payload-keys/{ns}/{id}.json.
func PayloadKeyRecordKey(namespace, id string) (string, error) {
	if validNamespaceName(namespace) != nil || !payloadKeyID.MatchString(id) {
		return "", fmt.Errorf("artifacts: payload key %q of namespace %q: %w", id, namespace, ErrInvalidRecordKey)
	}
	return "metadata/identity/payload-keys/" + namespace + "/" + id + ".json", nil
}

// WritePayloadKey stores r once. A record of another shape is
// ErrInvalidRecordKey before the store is asked; an id already stored is
// ErrPayloadKeyExists.
func (s *RecordStore) WritePayloadKey(ctx context.Context, r PayloadKeyRecord) error {
	key, err := PayloadKeyRecordKey(r.Namespace, r.ID)
	if err != nil {
		return err
	}
	if r.NamespaceID == "" || r.Provider == "" || r.Principal == "" || r.Key == "" || len(r.Wrapped) == 0 || r.Algorithm != PayloadKeyAlgorithm {
		return fmt.Errorf("artifacts: payload key %s needs its namespace's id, a provider, a principal, a key, its wrapped bytes and %s: %w",
			r.ID, PayloadKeyAlgorithm, ErrInvalidRecordKey)
	}
	r.CreatedAt = r.CreatedAt.UTC()
	body, err := stablejson.Marshal(r)
	if err != nil || len(body) > maxPayloadKeyRecord {
		return fmt.Errorf("artifacts: payload key %s cannot be stored: %w", r.ID, ErrInvalidRecordKey)
	}
	if err := s.createIn(ctx, key, body); err != nil {
		if errors.Is(err, errBlobExists) {
			return fmt.Errorf("artifacts: payload key %s: %w", key, ErrPayloadKeyExists)
		}
		return err
	}
	return nil
}

// ReadPayloadKey reads one stored data key: found false for none. A stored
// object that is not one of its key is an error, naming it.
func (s *RecordStore) ReadPayloadKey(ctx context.Context, namespace, id string) (PayloadKeyRecord, bool, error) {
	key, err := PayloadKeyRecordKey(namespace, id)
	if err != nil {
		return PayloadKeyRecord{}, false, err
	}
	body, found, err := s.getIn(ctx, key, maxPayloadKeyRecord)
	if err != nil || !found {
		return PayloadKeyRecord{}, false, err
	}
	r, err := decodePayloadKey(body, namespace, id)
	if err != nil {
		return PayloadKeyRecord{}, false, fmt.Errorf("artifacts: %s: %w", key, err)
	}
	return r, true, nil
}

// decodePayloadKey reads one stored data key, strictly: a member it does not
// know, another id or namespace than its key's, or a record WritePayloadKey
// would not store is refused.
func decodePayloadKey(body []byte, namespace, id string) (PayloadKeyRecord, error) {
	var r PayloadKeyRecord
	if err := json.Unmarshal(body, &r, json.RejectUnknownMembers(true)); err != nil {
		return PayloadKeyRecord{}, errors.New("not a payload key")
	}
	if r.ID != id || r.Namespace != namespace || r.NamespaceID == "" || r.Provider == "" || r.Principal == "" || r.Key == "" ||
		len(r.Wrapped) == 0 || r.Algorithm != PayloadKeyAlgorithm {
		return PayloadKeyRecord{}, errors.New("not a payload key of its key")
	}
	return r, nil
}
