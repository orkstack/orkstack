package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// What the engine reads back of an event source's receipts and instance logs,
// for a person: the receipts newest first, from their keys alone, and an
// instance's starts and chunks. The Orker writes both (event_source_records.go).

// ReceiptKeyFacts is what a receipt's key says, without reading the receipt.
type ReceiptKeyFacts struct {
	Key     string
	Taken   time.Time
	Outcome ReceiptOutcome
	// IdentityHash is the first 16 hex digits of the SHA-256 of the
	// message's identity (ReceiptIdentityHash).
	IdentityHash string
}

// ReceiptIdentityHash is what a receipt's key carries of a message's
// identity.
func ReceiptIdentityHash(identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:])[:16]
}

// ErrReceiptUnreadable is a receipt that is not there to be read, or does
// not decode: asking again gives the same answer.
var ErrReceiptUnreadable = errors.New("artifacts: the receipt is gone, or does not decode")

// ErrReceiptScanTooLarge is a listing that would read more keys than its
// scan allows to answer one page.
var ErrReceiptScanTooLarge = errors.New("artifacts: the receipts asked for need more keys read than one page may read")

// ReceiptScan bounds one listing of a source's receipt keys.
type ReceiptScan struct {
	// Before is a cursor: only keys before it are listed. "" lists from the
	// newest.
	Before string
	// NotBefore ends the listing at the first receipt taken before it.
	NotBefore time.Time
	// Budget is how many keys are returned at most.
	Budget int
	// Listed caps the keys read to find them; 0 is 50,000.
	Listed int
	// Keep chooses the keys returned; nil keeps every one.
	Keep func(ReceiptKeyFacts) bool
	// Seen is told every key read before the page is full, newest first,
	// kept or not.
	Seen func(ReceiptKeyFacts)
}

const defaultReceiptListing = 50_000

// ReceiptKeys lists one source's receipt keys newest first, by day: each
// day's keys sort by their instant, so a day is read whole and turned round.
// It returns the cursor to list on from where Budget ran out, or "" where
// nothing is left.
func (s *EventSourceRecordStore) ReceiptKeys(ctx context.Context, namespace, sourceID string, scan ReceiptScan) ([]ReceiptKeyFacts, string, error) {
	prefix, err := ReceiptSourcePrefix(namespace, sourceID)
	if err != nil {
		return nil, "", err
	}
	if scan.Before != "" && !strings.HasPrefix(scan.Before, prefix) {
		return nil, "", fmt.Errorf("artifacts: a cursor %q is not one of this source's receipts", scan.Before)
	}
	if scan.Budget < 1 {
		return nil, "", errors.New("artifacts: a receipt listing returns at least one key")
	}
	listed := scan.Listed
	if listed <= 0 {
		listed = defaultReceiptListing
	}
	days, err := s.receiptDays(ctx, prefix, scan.NotBefore)
	if err != nil {
		return nil, "", err
	}
	var out []ReceiptKeyFacts
	read := 0
	for _, day := range days {
		// A day after the cursor's is passed over; one before NotBefore's
		// ends the listing.
		if scan.Before != "" && day > scan.Before {
			continue
		}
		if !scan.NotBefore.IsZero() && day < prefix+scan.NotBefore.UTC().Format("2006/01/02/") {
			break
		}
		var keys []string
		err := listPages(ctx, s.b, blobListInput{Prefix: day}, func(page blobListPage) (bool, error) {
			for _, o := range page.Objects {
				read++
				if read > listed {
					return true, ErrReceiptScanTooLarge
				}
				keys = append(keys, o.Key)
			}
			return false, nil
		})
		if errors.Is(err, ErrReceiptScanTooLarge) {
			return nil, "", err
		}
		if err != nil {
			return nil, "", fmt.Errorf("artifacts: list receipts %q: %w", s.b.uri(day), err)
		}
		slices.Sort(keys)
		for i := len(keys) - 1; i >= 0; i-- {
			if scan.Before != "" && keys[i] >= scan.Before {
				continue
			}
			facts, ok := ParseReceiptKey(keys[i])
			if !ok {
				continue
			}
			if !scan.NotBefore.IsZero() && facts.Taken.Before(scan.NotBefore) {
				return out, "", nil
			}
			kept := scan.Keep == nil || scan.Keep(facts)
			if kept && len(out) == scan.Budget {
				return out, out[len(out)-1].Key, nil
			}
			if scan.Seen != nil {
				scan.Seen(facts)
			}
			if kept {
				out = append(out, facts)
			}
		}
	}
	return out, "", nil
}

// receiptDays is every day prefix of a source's receipts, newest first, of
// the days from notBefore's on where it is set: a year, a month or a day
// before it is not listed into.
func (s *EventSourceRecordStore) receiptDays(ctx context.Context, prefix string, notBefore time.Time) ([]string, error) {
	level := []string{prefix}
	from := []string{"", "", ""}
	if !notBefore.IsZero() {
		t := notBefore.UTC()
		from = []string{t.Format("2006/"), t.Format("2006/01/"), t.Format("2006/01/02/")}
	}
	for depth := range 3 {
		var next []string
		for _, p := range level {
			err := listPages(ctx, s.b, blobListInput{Prefix: p, Delimiter: "/"}, func(page blobListPage) (bool, error) {
				for _, q := range page.Prefixes {
					if from[depth] == "" || strings.TrimPrefix(q, prefix) >= from[depth] {
						next = append(next, q)
					}
				}
				return false, nil
			})
			if err != nil {
				return nil, fmt.Errorf("artifacts: list receipts %q: %w", s.b.uri(p), err)
			}
		}
		level = next
	}
	slices.Sort(level)
	slices.Reverse(level)
	return level, nil
}

// ParseReceiptKey reads what a receipt's key says: its instant, its outcome
// and its identity's hash.
func ParseReceiptKey(key string) (ReceiptKeyFacts, bool) {
	if !strings.HasPrefix(key, ReceiptPrefix+"/") {
		return ReceiptKeyFacts{}, false
	}
	name, ok := strings.CutSuffix(key[strings.LastIndexByte(key, '/')+1:], ".json")
	if !ok {
		return ReceiptKeyFacts{}, false
	}
	// {stamp}-{delivery}-{epoch}-{lane}-{seq}-{outcome}-{hash}; no part has
	// a dash of its own.
	parts := strings.Split(name, "-")
	if len(parts) != 7 {
		return ReceiptKeyFacts{}, false
	}
	taken, err := time.Parse(receiptStampLayout, parts[0])
	if err != nil {
		return ReceiptKeyFacts{}, false
	}
	for _, n := range parts[1:5] {
		if _, err := strconv.ParseUint(n, 10, 63); err != nil {
			return ReceiptKeyFacts{}, false
		}
	}
	outcome := ReceiptOutcome(parts[5])
	if !receiptOutcomes[outcome] || len(parts[6]) != 16 {
		return ReceiptKeyFacts{}, false
	}
	return ReceiptKeyFacts{Key: key, Taken: taken, Outcome: outcome, IdentityHash: parts[6]}, true
}

// ReadReceipt reads one receipt by its key.
func (s *EventSourceRecordStore) ReadReceipt(ctx context.Context, key string) (*orkstackv1.Receipt, error) {
	if !isUnder(key, ReceiptPrefix) {
		return nil, fmt.Errorf("artifacts: receipt key %q is not under %s", key, ReceiptPrefix)
	}
	raw, _, err := s.b.get(ctx, key, MaxReceiptBytes+1)
	if errors.Is(err, errBlobNotFound) {
		return nil, fmt.Errorf("%w: %s", ErrReceiptUnreadable, s.b.uri(key))
	}
	if err != nil {
		return nil, fmt.Errorf("artifacts: read receipt %s: %w", s.b.uri(key), err)
	}
	r, err := UnmarshalReceiptRecord(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrReceiptUnreadable, s.b.uri(key), err)
	}
	return r, nil
}

// InstanceStarts is every start of one instance whose log has a chunk,
// oldest first: its epochs, and each epoch's attempts.
func (s *BlobLogStore) InstanceStarts(ctx context.Context, sourceID string, index int) ([]InstanceAttempt, error) {
	if err := (InstanceAttempt{SourceID: sourceID, Index: index}).valid(); err != nil {
		return nil, err
	}
	prefix := fmt.Sprintf("%s/%s/%s/%05d/", LogPrefix, sourceID, sourceSegment, index)
	var out []InstanceAttempt
	err := listPages(ctx, s.b, blobListInput{Prefix: prefix, Delimiter: "/"}, func(page blobListPage) (bool, error) {
		for _, p := range page.Prefixes {
			e, a, ok := strings.Cut(strings.TrimSuffix(strings.TrimPrefix(p, prefix), "/"), "-")
			if !ok {
				continue
			}
			epoch, err1 := strconv.ParseInt(e, 10, 64)
			attempt, err2 := strconv.Atoi(a)
			if err1 != nil || err2 != nil {
				continue
			}
			out = append(out, InstanceAttempt{SourceID: sourceID, Index: index, Epoch: epoch, Attempt: attempt})
		}
		return false, nil
	})
	if err != nil {
		return nil, fmt.Errorf("artifacts: list instance logs %q: %w", s.b.uri(prefix), err)
	}
	slices.SortFunc(out, func(x, y InstanceAttempt) int {
		if x.Epoch != y.Epoch {
			return compareInt64(x.Epoch, y.Epoch)
		}
		return x.Attempt - y.Attempt
	})
	return out, nil
}

func compareInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// instanceChunkMax bounds one chunk read: an Orker writes none over 1 MiB
// (internal/orker, logChunkMaxBytes), and a larger object is not one of its.
const instanceChunkMax = 2 << 20

// ReadInstanceLogChunks reads up to limit of a start's chunks after afterSeq,
// in order, and the last seq it listed. A chunk removed between the listing
// and its read (the store's lifecycle rule) is passed over, and listed counts
// what was passed over, so a reader moves on past it and is never stuck.
func (s *BlobLogStore) ReadInstanceLogChunks(ctx context.Context, a InstanceAttempt, afterSeq int64, limit int) (chunks []LogChunk, listed int64, err error) {
	if err := a.valid(); err != nil {
		return nil, afterSeq, err
	}
	prefix := fmt.Sprintf("%s/%s/", LogPrefix, a.path())
	in := blobListInput{Prefix: prefix}
	if afterSeq > 0 {
		in.StartAfter = fmt.Sprintf("%s%0*d", prefix, logSeqWidth, afterSeq)
	}
	var found []LogChunk
	err = listPages(ctx, s.b, in, func(page blobListPage) (bool, error) {
		for _, o := range page.Objects {
			seq, err := strconv.ParseInt(strings.TrimPrefix(o.Key, prefix), 10, 64)
			if err != nil || seq <= afterSeq {
				continue
			}
			found = append(found, LogChunk{Seq: seq})
		}
		return limit > 0 && len(found) >= limit, nil
	})
	if err != nil {
		return nil, afterSeq, fmt.Errorf("artifacts: list instance log %q: %w", s.b.uri(prefix), err)
	}
	slices.SortFunc(found, func(x, y LogChunk) int { return compareInt64(x.Seq, y.Seq) })
	if limit > 0 && len(found) > limit {
		found = found[:limit]
	}
	listed = afterSeq
	if len(found) > 0 {
		listed = found[len(found)-1].Seq
	}
	out := found[:0]
	for _, c := range found {
		key, err := SourceLogKey(a, c.Seq)
		if err != nil {
			return nil, afterSeq, err
		}
		data, _, err := s.b.get(ctx, key, instanceChunkMax)
		if errors.Is(err, errBlobNotFound) {
			continue
		}
		if err != nil {
			return nil, afterSeq, fmt.Errorf("artifacts: read instance log chunk %s: %w", s.b.uri(key), err)
		}
		c.Data = data
		out = append(out, c)
	}
	return out, listed, nil
}
