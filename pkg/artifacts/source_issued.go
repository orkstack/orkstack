package artifacts

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The record of what an event source's instance was issued
// (docs/TASK_IDENTITY.md, "An event source's instance"): one object for
// each granted mint of an instance, written before the answer, under the
// source's identity prefix, holding the caller, the instance's attempt and
// each token's claims. Never a token. It goes with the source.

var sourceIssuedKeys = []string{"v", "namespace", "event_source", "event_source_id", "index", "epoch", "attempt", "principal", "orker_id", "issued_at", "tokens"}

// SourceIssuedRecord is what one granted mint of an instance issued.
type SourceIssuedRecord struct {
	Namespace, EventSource, EventSourceID string
	Index                                 int32
	Epoch                                 int64
	Attempt                               int32
	// Principal and OrkerID are the caller's, as the engine verified them.
	Principal, OrkerID string
	IssuedAt           time.Time
	Tokens             []IssuedEntry
}

// SourceIssuedRecordKey renders the key of one record:
// metadata/identity/event-sources/{ns}/{event-source-id}/issued/{index:010}-{epoch:019}/{attempt:05}/{stamp}-{id}.json,
// index and epoch zero-padded so key order is instance, epoch, attempt and
// issue order,
// the stamp the record's time in UTC to the nanosecond and id 16 lowercase
// hex digits.
func SourceIssuedRecordKey(namespace, sourceID string, index int32, epoch int64, attempt int32, at time.Time, id string) (string, error) {
	prefix, err := sourceIssuedAttemptPrefix(namespace, sourceID, index, epoch, attempt)
	if err != nil {
		return "", err
	}
	if at.IsZero() || !issuedIDName.MatchString(id) {
		return "", fmt.Errorf("artifacts: source issued record key: a record needs a time and an id of 16 hex digits: %w", ErrInvalidRecordKey)
	}
	return prefix + at.UTC().Format(issuedStampLayout) + "-" + id + ".json", nil
}

func sourceIssuedPrefix(namespace, sourceID string) (string, error) {
	if err := validNamespaceName(namespace); err != nil {
		return "", fmt.Errorf("artifacts: source issued record key: namespace: %w", errors.Join(ErrInvalidRecordKey, err))
	}
	if !eventsources.ValidID(sourceID) {
		return "", fmt.Errorf("artifacts: source issued record key: %q is not an event source's id: %w", sourceID, ErrInvalidRecordKey)
	}
	return IdentityPrefix + "/event-sources/" + namespace + "/" + sourceID + "/issued/", nil
}

func sourceIssuedInstancePrefix(namespace, sourceID string, index int32, epoch int64) (string, error) {
	prefix, err := sourceIssuedPrefix(namespace, sourceID)
	if err != nil {
		return "", err
	}
	if index < 0 || epoch < 0 {
		return "", fmt.Errorf("artifacts: source issued record key: index %d and epoch %d are not an instance's: %w", index, epoch, ErrInvalidRecordKey)
	}
	return fmt.Sprintf("%s%010d-%019d/", prefix, index, epoch), nil
}

func sourceIssuedAttemptPrefix(namespace, sourceID string, index int32, epoch int64, attempt int32) (string, error) {
	if attempt < 1 || attempt > maxIssuedAttempt {
		return "", fmt.Errorf("artifacts: source issued record key: attempt %d is not 1 to %d: %w", attempt, maxIssuedAttempt, ErrInvalidRecordKey)
	}
	prefix, err := sourceIssuedInstancePrefix(namespace, sourceID, index, epoch)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%05d/", prefix, attempt), nil
}

// WriteSourceIssued writes one record under a key no other mint can have,
// and answers that key. A record that cannot be stored is
// ErrInvalidRecordKey, before the store is asked; a store that does not
// answer is RECORD_STORE_UNANSWERED, and the mint is then
// IDENTITY_UNAVAILABLE.
func (s *RecordStore) WriteSourceIssued(ctx context.Context, r SourceIssuedRecord) (string, error) {
	body, err := encodeSourceIssued(r)
	if err != nil {
		return "", err
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("artifacts: source issued record id: %w", err)
	}
	key, err := SourceIssuedRecordKey(r.Namespace, r.EventSourceID, r.Index, r.Epoch, r.Attempt, r.IssuedAt, hex.EncodeToString(id[:]))
	if err != nil {
		return "", err
	}
	if err := s.createIn(ctx, key, body); err != nil {
		if errors.Is(err, errBlobExists) {
			// 64 random bits under one attempt's instant: never another
			// mint's, so a store that says so has not answered this write.
			return "", &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: source issued record %s already exists", key)}
		}
		return "", err
	}
	return key, nil
}

// SourceIssuedQuery narrows a listing of one source's records to one
// instance (InstanceSet), and continues it after a key a previous page
// ended on.
type SourceIssuedQuery struct {
	Namespace, EventSourceID string
	Instance                 int32
	InstanceSet              bool
	After                    string
	Limit                    int
}

// ListSourceIssued lists a source's records in key order, at most Limit
// (by default DefaultIssuedPage), and answers the key to continue after,
// or "" at the end. An object that is not a record of its key is
// RecordInvalid, naming it, never dropped.
func (s *RecordStore) ListSourceIssued(ctx context.Context, q SourceIssuedQuery) ([]RecordRead[SourceIssuedRecord], string, error) {
	limit := q.Limit
	if limit == 0 {
		limit = DefaultIssuedPage
	}
	if limit < 1 || limit > MaxIssuedPage {
		return nil, "", fmt.Errorf("artifacts: source issued records: a page of %d is not 1 to %d: %w", limit, MaxIssuedPage, ErrInvalidRecordKey)
	}
	prefix, err := sourceIssuedPrefix(q.Namespace, q.EventSourceID)
	if err != nil {
		return nil, "", err
	}
	if q.InstanceSet {
		if q.Instance < 0 {
			return nil, "", fmt.Errorf("artifacts: source issued records: instance %d is no instance: %w", q.Instance, ErrInvalidRecordKey)
		}
		// Every epoch of the instance, its index zero-padded as the key's.
		prefix += fmt.Sprintf("%010d-", q.Instance)
	}
	if q.After != "" && !strings.HasPrefix(q.After, prefix) {
		return nil, "", fmt.Errorf("artifacts: source issued records: the page does not continue this listing: %w", ErrInvalidRecordKey)
	}
	release, err := s.reader.slots.acquireWithin(ctx, SlotList, s.reader.spacing.AttemptMargin)
	if err != nil {
		return nil, "", err
	}
	page, err := s.b.list(ctx, blobListInput{Prefix: prefix, StartAfter: q.After, MaxKeys: int32(limit)})
	release()
	if err != nil {
		return nil, "", unansweredIn(ctx, err)
	}
	if page.Truncated && len(page.Objects) == 0 {
		return nil, "", &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: a listing of %s was cut short with nothing in it", prefix)}
	}
	objects := page.Objects
	if len(objects) > limit {
		objects = objects[:limit]
	}
	out := make([]RecordRead[SourceIssuedRecord], len(objects))
	errs := make([]error, len(objects))
	var wg sync.WaitGroup
	gate := make(chan struct{}, issuedReadsAtOnce)
	for i, o := range objects {
		wg.Add(1)
		gate <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-gate }()
			out[i], errs[i] = s.readSourceIssued(ctx, o.Key)
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, "", err
	}
	next := ""
	if page.Truncated || len(page.Objects) > limit {
		next = objects[len(objects)-1].Key
	}
	return out, next, nil
}

// readSourceIssued reads one listed record and holds it to its key.
func (s *RecordStore) readSourceIssued(ctx context.Context, key string) (RecordRead[SourceIssuedRecord], error) {
	release, err := s.reader.slots.acquireWithin(ctx, SlotList, s.reader.spacing.AttemptMargin)
	if err != nil {
		return RecordRead[SourceIssuedRecord]{}, err
	}
	defer release()
	raw, _, err := s.b.get(ctx, key, maxIssuedBytes+1)
	if errors.Is(err, errBlobNotFound) {
		// Listed, then gone: only the source's removal deletes a record.
		return RecordRead[SourceIssuedRecord]{}, &RecordStoreUnanswered{Class: UnansweredUnavailable, Err: fmt.Errorf("artifacts: source issued record %s was listed and is gone", key)}
	}
	if err != nil {
		return RecordRead[SourceIssuedRecord]{}, unansweredIn(ctx, err)
	}
	r, answer, reason := decodeSourceIssued(raw)
	switch answer {
	case RecordUnsupported:
		return RecordRead[SourceIssuedRecord]{Answer: RecordUnsupported, Object: key}, nil
	case RecordInvalid:
		return invalidRead[SourceIssuedRecord](key, "%s", reason), nil
	}
	leaf := key[strings.LastIndexByte(key, '/')+1:]
	id := strings.TrimSuffix(leaf[strings.LastIndexByte(leaf, '-')+1:], ".json")
	if want, err := SourceIssuedRecordKey(r.Namespace, r.EventSourceID, r.Index, r.Epoch, r.Attempt, r.IssuedAt, id); err != nil || want != key {
		return invalidRead[SourceIssuedRecord](key, "is not the record of its key"), nil
	}
	return RecordRead[SourceIssuedRecord]{Answer: RecordFound, Value: r}, nil
}

type sourceIssuedWire struct {
	V             int64             `json:"v"`
	Namespace     string            `json:"namespace"`
	EventSource   string            `json:"event_source"`
	EventSourceID string            `json:"event_source_id"`
	Index         int32             `json:"index"`
	Epoch         int64             `json:"epoch"`
	Attempt       int32             `json:"attempt"`
	Principal     string            `json:"principal"`
	OrkerID       string            `json:"orker_id"`
	IssuedAt      string            `json:"issued_at"`
	Tokens        []issuedEntryWire `json:"tokens"`
}

// checkSourceIssued says why r cannot be stored, or "".
func checkSourceIssued(r SourceIssuedRecord) string {
	if _, err := sourceIssuedAttemptPrefix(r.Namespace, r.EventSourceID, r.Index, r.Epoch, r.Attempt); err != nil {
		return err.Error()
	}
	if !eventsources.ValidName(r.EventSource) {
		return fmt.Sprintf("%q is not an event source's name", r.EventSource)
	}
	if r.IssuedAt.IsZero() || !bounded(r.Principal) || !bounded(r.OrkerID) {
		return "a record needs a time, a principal and an Orker"
	}
	return checkIssuedEntries(r.Tokens)
}

// checkIssuedEntries says why tokens cannot be a record's, or "".
func checkIssuedEntries(tokens []IssuedEntry) string {
	if len(tokens) < 1 || len(tokens) > MaxIssuedTokens {
		return fmt.Sprintf("%d tokens is not 1 to %d", len(tokens), MaxIssuedTokens)
	}
	for i, t := range tokens {
		if !bounded(t.Name) || !bounded(t.Audience) || !bounded(t.Subject) || !bounded(t.JTI) || !bounded(t.KID) ||
			t.IssuedAtUnix <= 0 || t.ExpiresAtUnix <= t.IssuedAtUnix {
			return fmt.Sprintf("token %d needs a name, audience, subject, jti, kid and an exp after its iat", i)
		}
	}
	return ""
}

// encodeSourceIssued is a record's stored bytes.
func encodeSourceIssued(r SourceIssuedRecord) ([]byte, error) {
	if reason := checkSourceIssued(r); reason != "" {
		return nil, fmt.Errorf("artifacts: source issued record: %s: %w", reason, ErrInvalidRecordKey)
	}
	w := sourceIssuedWire{V: issuedFormat, Namespace: r.Namespace, EventSource: r.EventSource, EventSourceID: r.EventSourceID,
		Index: r.Index, Epoch: r.Epoch, Attempt: r.Attempt, Principal: r.Principal, OrkerID: r.OrkerID,
		IssuedAt: r.IssuedAt.UTC().Format(time.RFC3339Nano), Tokens: make([]issuedEntryWire, len(r.Tokens))}
	for i, t := range r.Tokens {
		w.Tokens[i] = issuedEntryWire{Name: t.Name, Audience: t.Audience, Subject: t.Subject, JTI: t.JTI, KID: t.KID, IAT: t.IssuedAtUnix, EXP: t.ExpiresAtUnix}
	}
	raw, err := json.Marshal(w, json.Deterministic(true))
	if err != nil {
		return nil, fmt.Errorf("artifacts: source issued record: %w", err)
	}
	if len(raw)+1 > maxIssuedBytes {
		return nil, fmt.Errorf("artifacts: source issued record: %d bytes is over %d: %w", len(raw)+1, maxIssuedBytes, ErrInvalidRecordKey)
	}
	return append(raw, '\n'), nil
}

// decodeSourceIssued reads a record. Only the exact bytes
// encodeSourceIssued writes are a record: anything else of format 1 is
// invalid, and a later format is unsupported.
func decodeSourceIssued(raw []byte) (SourceIssuedRecord, RecordAnswer, string) {
	if len(raw) > maxIssuedBytes {
		return SourceIssuedRecord{}, RecordInvalid, "too large"
	}
	version, bad := decodeVersioned(raw, issuedFormat, sourceIssuedKeys)
	switch {
	case bad != "":
		return SourceIssuedRecord{}, RecordInvalid, bad
	case version > issuedFormat:
		return SourceIssuedRecord{}, RecordUnsupported, ""
	case version != issuedFormat:
		return SourceIssuedRecord{}, RecordInvalid, fmt.Sprintf("format %d is no format", version)
	}
	var w sourceIssuedWire
	if err := json.Unmarshal(raw, &w, json.RejectUnknownMembers(true)); err != nil {
		return SourceIssuedRecord{}, RecordInvalid, "does not decode: " + err.Error()
	}
	at, err := time.Parse(time.RFC3339Nano, w.IssuedAt)
	if err != nil {
		return SourceIssuedRecord{}, RecordInvalid, "issued_at is not a time"
	}
	r := SourceIssuedRecord{Namespace: w.Namespace, EventSource: w.EventSource, EventSourceID: w.EventSourceID, Index: w.Index,
		Epoch: w.Epoch, Attempt: w.Attempt, Principal: w.Principal, OrkerID: w.OrkerID, IssuedAt: at.UTC(), Tokens: make([]IssuedEntry, len(w.Tokens))}
	for i, t := range w.Tokens {
		r.Tokens[i] = IssuedEntry{Name: t.Name, Audience: t.Audience, Subject: t.Subject, JTI: t.JTI, KID: t.KID, IssuedAtUnix: t.IAT, ExpiresAtUnix: t.EXP}
	}
	again, err := encodeSourceIssued(r)
	if err != nil {
		return SourceIssuedRecord{}, RecordInvalid, strings.TrimPrefix(err.Error(), "artifacts: source issued record: ")
	}
	if !bytes.Equal(again, raw) {
		return SourceIssuedRecord{}, RecordInvalid, "is not as a record is written"
	}
	return r, RecordFound, ""
}
