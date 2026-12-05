package artifacts

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// PayloadKeyAlgorithm is the one algorithm a namespace's data key serves:
// AES-256-GCM, under keys derived from it (docs/PAYLOAD_ENCRYPTION.md).
const PayloadKeyAlgorithm = "AES-256-GCM"

// ErrPayloadKeyExists is a data key's id already stored: ids are random,
// so the store that says so has not answered this write.
var ErrPayloadKeyExists = errors.New("artifacts: a payload key of this id is already stored")

// ErrPayloadKeyChanged is a rewrite or a stamp whose object changed, or
// was not there, since it was read.
var ErrPayloadKeyChanged = errors.New("artifacts: the payload key changed since it was read")

// ErrTooManyPayloadKeys is a namespace that holds more stored data keys than a
// list reads (MaxListedPayloadKeys).
var ErrTooManyPayloadKeys = errors.New("artifacts: too many payload keys")

// PayloadKeyRecord is one data key of a namespace, as an engine made it:
// wrapped by the namespace's key at its provider, never in plaintext. It is
// the namespace's own way back to the keys of the runs derived from it, so
// it is written once, before its first run's key is derived, and never
// deleted (payload-encryption.md §4). Only RewritePayloadKey changes it
// afterwards, and only the key that wraps it.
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
	// RewrappedAt is when it was last wrapped under another key
	// (RewritePayloadKey); zero for a record never re-wrapped.
	RewrappedAt time.Time `json:"rewrapped_at,omitzero"`
}

// payloadKeyID is a data key's id: pk_ and a lowercase base32 UUIDv7.
var payloadKeyID = regexp.MustCompile(`^pk_[0-9a-z]{26}$`)

// maxPayloadKeyRecord bounds one stored data key.
const maxPayloadKeyRecord = 16 << 10

// maxListedPayloadKeys bounds how many data keys of one namespace a list
// reads: an engine makes one at each rotation, so a namespace that holds more
// has a rotation that went wrong.
//
// It is a variable only so that a test can lower it.
var maxListedPayloadKeys = 10000

// MaxListedPayloadKeys is that cap: ListPayloadKeys refuses a namespace past
// it.
func MaxListedPayloadKeys() int { return maxListedPayloadKeys }

// payloadKeyRotateAfterName is the stamp's name under a namespace's prefix.
// It is no data key: a key's id begins pk_, so no key is named like it.
const payloadKeyRotateAfterName = "rotate-after.json"

// maxPayloadKeyStamp bounds the rotate-after stamp.
const maxPayloadKeyStamp = 1 << 10

// payloadKeyRotateAfterAttempts is how often a stamp's write is tried
// against writers racing it.
const payloadKeyRotateAfterAttempts = 5

func payloadKeyPrefix(namespace string) (string, error) {
	if validNamespaceName(namespace) != nil {
		return "", fmt.Errorf("artifacts: payload keys of namespace %q: %w", namespace, ErrInvalidRecordKey)
	}
	return "metadata/identity/payload-keys/" + namespace + "/", nil
}

// PayloadKeyRotateAfterKey is metadata/identity/payload-keys/{ns}/rotate-after.json.
func PayloadKeyRotateAfterKey(namespace string) (string, error) {
	prefix, err := payloadKeyPrefix(namespace)
	if err != nil {
		return "", err
	}
	return prefix + payloadKeyRotateAfterName, nil
}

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

// ReadPayloadKeyVersion is ReadPayloadKey and the version it read, which
// RewritePayloadKey is held to.
func (s *RecordStore) ReadPayloadKeyVersion(ctx context.Context, namespace, id string) (PayloadKeyRecord, string, bool, error) {
	key, err := PayloadKeyRecordKey(namespace, id)
	if err != nil {
		return PayloadKeyRecord{}, "", false, err
	}
	body, version, found, err := s.getVersioned(ctx, key, maxPayloadKeyRecord)
	if err != nil || !found {
		return PayloadKeyRecord{}, "", false, err
	}
	r, err := decodePayloadKey(body, namespace, id)
	if err != nil {
		return PayloadKeyRecord{}, "", false, fmt.Errorf("artifacts: %s: %w", key, err)
	}
	return r, version, true, nil
}

// getVersioned is getIn and the version the object carries.
func (s *RecordStore) getVersioned(ctx context.Context, key string, max int64) ([]byte, string, bool, error) {
	release, err := s.reader.slots.acquireWithin(ctx, SlotRun, s.reader.spacing.AttemptMargin)
	if err != nil {
		return nil, "", false, err
	}
	defer release()
	body, version, err := s.b.get(ctx, key, max+1)
	if errors.Is(err, errBlobNotFound) {
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, unansweredIn(ctx, err)
	}
	if int64(len(body)) > max {
		return nil, "", false, fmt.Errorf("artifacts: %s is larger than %d bytes: %w", key, max, ErrInvalidRecordKey)
	}
	return body, version, true, nil
}

// replaceIn is a compare-and-swap of key in one of the replica's slots: an
// object that changed or vanished is ErrPayloadKeyChanged.
func (s *RecordStore) replaceIn(ctx context.Context, key string, body []byte, version string) error {
	release, err := s.reader.slots.acquireWithin(ctx, SlotRun, s.reader.spacing.AttemptMargin)
	if err != nil {
		return err
	}
	defer release()
	err = s.b.replace(ctx, key, "application/json", body, version)
	if err == nil {
		return nil
	}
	if errors.Is(err, errBlobChanged) {
		return fmt.Errorf("artifacts: %s: %w", key, ErrPayloadKeyChanged)
	}
	return unansweredIn(ctx, err)
}

// RewritePayloadKey replaces a stored data key by compare-and-swap on the
// version a read of it returned. It is the one way a record is changed after
// it is written, and the change is only the key that wraps it: provider,
// principal, key and wrapped, and when (RewrappedAt, which must be set). Its
// id, namespace, namespace id, algorithm, creation time and maker are those
// of the record it replaces, or ErrInvalidRecordKey; a record that changed or
// is gone is ErrPayloadKeyChanged, and a rewrite never creates one.
func (s *RecordStore) RewritePayloadKey(ctx context.Context, next PayloadKeyRecord, version string) error {
	key, err := PayloadKeyRecordKey(next.Namespace, next.ID)
	if err != nil {
		return err
	}
	if next.NamespaceID == "" || next.Provider == "" || next.Principal == "" || next.Key == "" || len(next.Wrapped) == 0 ||
		next.Algorithm != PayloadKeyAlgorithm || next.RewrappedAt.IsZero() || version == "" {
		return fmt.Errorf("artifacts: payload key %s needs its namespace's id, a provider, a principal, a key, its wrapped bytes, %s, the time of its rewrap and the version it replaces: %w",
			next.ID, PayloadKeyAlgorithm, ErrInvalidRecordKey)
	}
	next.CreatedAt, next.RewrappedAt = next.CreatedAt.UTC(), next.RewrappedAt.UTC()
	cur, there, found, err := s.ReadPayloadKeyVersion(ctx, next.Namespace, next.ID)
	if err != nil {
		return err
	}
	if !found || there != version {
		return fmt.Errorf("artifacts: %s: %w", key, ErrPayloadKeyChanged)
	}
	if cur.NamespaceID != next.NamespaceID || cur.Algorithm != next.Algorithm || !cur.CreatedAt.Equal(next.CreatedAt) || cur.By != next.By {
		return fmt.Errorf("artifacts: payload key %s: a rewrite changes only the key that wraps it: %w", next.ID, ErrInvalidRecordKey)
	}
	body, err := stablejson.Marshal(next)
	if err != nil || len(body) > maxPayloadKeyRecord {
		return fmt.Errorf("artifacts: payload key %s cannot be stored: %w", next.ID, ErrInvalidRecordKey)
	}
	return s.replaceIn(ctx, key, body, version)
}

// ListPayloadKeys lists a namespace's stored data keys, whole, in key order
// (their ids are time-ordered), paged through the store's listing. The
// rotate-after stamp is no key and is not listed. Any other object under the
// prefix that is not a data key of its own key is an error naming it: a
// record is never dropped from the list.
func (s *RecordStore) ListPayloadKeys(ctx context.Context, namespace string) ([]PayloadKeyRecord, error) {
	prefix, err := payloadKeyPrefix(namespace)
	if err != nil {
		return nil, err
	}
	var out []PayloadKeyRecord
	after := ""
	for {
		release, err := s.reader.slots.acquireWithin(ctx, SlotList, s.reader.spacing.AttemptMargin)
		if err != nil {
			return nil, err
		}
		page, err := s.b.list(ctx, blobListInput{Prefix: prefix, StartAfter: after})
		release()
		if err != nil {
			return nil, unansweredIn(ctx, err)
		}
		if page.Truncated && len(page.Objects) == 0 {
			return nil, &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: a listing of %s was cut short with nothing in it", prefix)}
		}
		// Counted before any record of the page is read.
		keys := 0
		for _, o := range page.Objects {
			if o.Key != prefix+payloadKeyRotateAfterName {
				keys++
			}
		}
		if len(out)+keys > maxListedPayloadKeys {
			return nil, fmt.Errorf("artifacts: namespace %q holds more than %d payload keys: %w", namespace, maxListedPayloadKeys, ErrTooManyPayloadKeys)
		}
		for _, o := range page.Objects {
			after = o.Key
			leaf := strings.TrimPrefix(o.Key, prefix)
			if leaf == payloadKeyRotateAfterName {
				continue
			}
			id, ok := strings.CutSuffix(leaf, ".json")
			if !ok || !payloadKeyID.MatchString(id) {
				return nil, fmt.Errorf("artifacts: %s is not a payload key: %w", o.Key, ErrInvalidRecordKey)
			}
			r, found, err := s.ReadPayloadKey(ctx, namespace, id)
			if err != nil {
				return nil, err
			}
			if !found {
				return nil, &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: payload key %s was listed and is gone", o.Key)}
			}
			out = append(out, r)
		}
		if !page.Truncated {
			return out, nil
		}
	}
}

// CountPayloadKeys counts a namespace's stored data keys from the store's
// listing alone: no record is read, and the rotate-after stamp is no key.
func (s *RecordStore) CountPayloadKeys(ctx context.Context, namespace string) (int, error) {
	prefix, err := payloadKeyPrefix(namespace)
	if err != nil {
		return 0, err
	}
	n, after := 0, ""
	for {
		release, err := s.reader.slots.acquireWithin(ctx, SlotList, s.reader.spacing.AttemptMargin)
		if err != nil {
			return 0, err
		}
		page, err := s.b.list(ctx, blobListInput{Prefix: prefix, StartAfter: after})
		release()
		if err != nil {
			return 0, unansweredIn(ctx, err)
		}
		if page.Truncated && len(page.Objects) == 0 {
			return 0, &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: a listing of %s was cut short with nothing in it", prefix)}
		}
		for _, o := range page.Objects {
			after = o.Key
			// The names ListPayloadKeys takes for keys, and no others.
			if id, ok := strings.CutSuffix(strings.TrimPrefix(o.Key, prefix), ".json"); ok && payloadKeyID.MatchString(id) {
				n++
			}
		}
		if !page.Truncated {
			return n, nil
		}
	}
}

// payloadKeyStamp is the rotate-after stamp as it is stored.
type payloadKeyStamp struct {
	RotateAfter time.Time `json:"rotate_after"`
}

// ReadPayloadKeyRotateAfter reads a namespace's rotate-after stamp: the
// instant before which a data key made for it is no longer served
// (RotatePayloadKeyAfter). found false for a namespace never rotated; an
// object that is not a stamp is an error, never read as none.
func (s *RecordStore) ReadPayloadKeyRotateAfter(ctx context.Context, namespace string) (time.Time, bool, error) {
	at, _, found, err := s.readStamp(ctx, namespace)
	return at, found, err
}

func (s *RecordStore) readStamp(ctx context.Context, namespace string) (time.Time, string, bool, error) {
	key, err := PayloadKeyRotateAfterKey(namespace)
	if err != nil {
		return time.Time{}, "", false, err
	}
	body, version, found, err := s.getVersioned(ctx, key, maxPayloadKeyStamp)
	if err != nil || !found {
		return time.Time{}, "", false, err
	}
	var st payloadKeyStamp
	if err := json.Unmarshal(body, &st, json.RejectUnknownMembers(true)); err != nil || st.RotateAfter.IsZero() {
		return time.Time{}, "", false, fmt.Errorf("artifacts: %s is not a rotate-after stamp: %w", key, ErrInvalidRecordKey)
	}
	return st.RotateAfter.UTC(), version, true, nil
}

// RotatePayloadKeyAfter moves a namespace's rotate-after stamp to at, by
// compare-and-swap, and never earlier than the one there: a stamp at or past
// at is left as it is. It answers the stamp now stored. A writer that loses
// its race re-reads and tries again, a few times, and then reports
// ErrPayloadKeyChanged.
func (s *RecordStore) RotatePayloadKeyAfter(ctx context.Context, namespace string, at time.Time) (time.Time, error) {
	key, err := PayloadKeyRotateAfterKey(namespace)
	if err != nil {
		return time.Time{}, err
	}
	at = at.UTC().Truncate(time.Millisecond)
	if at.IsZero() {
		return time.Time{}, fmt.Errorf("artifacts: a rotate-after stamp needs a time: %w", ErrInvalidRecordKey)
	}
	body, err := stablejson.Marshal(payloadKeyStamp{RotateAfter: at})
	if err != nil {
		return time.Time{}, err
	}
	for range payloadKeyRotateAfterAttempts {
		there, version, found, err := s.readStamp(ctx, namespace)
		if err != nil {
			return time.Time{}, err
		}
		if found && !there.Before(at) {
			return there, nil
		}
		if !found {
			err = s.createIn(ctx, key, body)
			if errors.Is(err, errBlobExists) {
				continue
			}
		} else {
			err = s.replaceIn(ctx, key, body, version)
			if errors.Is(err, ErrPayloadKeyChanged) {
				continue
			}
		}
		if err != nil {
			return time.Time{}, err
		}
		return at, nil
	}
	return time.Time{}, fmt.Errorf("artifacts: %s: %w", key, ErrPayloadKeyChanged)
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
