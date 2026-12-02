package artifacts

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

const readsSource = "evs-0123456789abcdef"

// putReceipts stores one receipt a minute apart, from start, with the
// given outcomes, the message identity m{i}.
func putReceipts(t *testing.T, s *EventSourceRecordStore, start time.Time, outcomes ...ReceiptOutcome) []string {
	t.Helper()
	var keys []string
	for i, o := range outcomes {
		taken := start.Add(time.Duration(i) * time.Minute)
		id := fmt.Sprintf("m%d", i)
		key, err := ReceiptKey(ReceiptKeyParts{Namespace: "default", SourceID: readsSource, Taken: taken, Epoch: 1, Seq: int64(i), Outcome: o, Identity: id})
		if err != nil {
			t.Fatal(err)
		}
		body, err := MarshalReceipt(&orkstackv1.Receipt{Namespace: "default", EventSourceId: readsSource, MessageId: id,
			Outcome: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.PutReceipt(context.Background(), key, body); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	return keys
}

// One source's receipts are listed newest first, across days, from a
// cursor, back to an instant, within a budget of keys; what a key says is
// read without reading the receipt.
func TestReceiptKeys_NewestFirst(t *testing.T) {
	s, err := NewLocalEventSourceRecordStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// 23:58 to 00:02, over midnight: two days' prefixes.
	start := time.Date(2026, 11, 30, 23, 58, 0, 0, time.UTC)
	keys := putReceipts(t, s, start, ReceiptAccepted, ReceiptRejected, ReceiptDuplicate, ReceiptDeadLettered, ReceiptAccepted)
	ctx := context.Background()

	got, cursor, err := s.ReceiptKeys(ctx, "default", readsSource, ReceiptScan{Budget: 100})
	if err != nil || cursor != "" || len(got) != 5 {
		t.Fatalf("%d keys, cursor %q, %v", len(got), cursor, err)
	}
	for i, f := range got {
		want := keys[len(keys)-1-i]
		if f.Key != want {
			t.Fatalf("key %d is %s; want %s", i, f.Key, want)
		}
	}
	if f := got[1]; f.Outcome != ReceiptDeadLettered || !f.Taken.Equal(start.Add(3*time.Minute)) || f.IdentityHash != ReceiptIdentityHash("m3") {
		t.Fatalf("what the key says: %+v", f)
	}

	// From a cursor, and back to an instant only.
	got, _, err = s.ReceiptKeys(ctx, "default", readsSource, ReceiptScan{Budget: 100, Before: keys[3], NotBefore: start.Add(time.Minute)})
	if err != nil || len(got) != 2 || got[0].Key != keys[2] || got[1].Key != keys[1] {
		t.Fatalf("%+v %v", got, err)
	}

	// A budget smaller than the listing ends with a cursor to go on from.
	got, cursor, err = s.ReceiptKeys(ctx, "default", readsSource, ReceiptScan{Budget: 2})
	if err != nil || len(got) != 2 || cursor != keys[3] {
		t.Fatalf("%d keys, cursor %q, %v", len(got), cursor, err)
	}
	rest, cursor, err := s.ReceiptKeys(ctx, "default", readsSource, ReceiptScan{Budget: 100, Before: cursor})
	if err != nil || len(rest) != 3 || cursor != "" || rest[0].Key != keys[2] {
		t.Fatalf("%+v %q %v", rest, cursor, err)
	}

	r, err := s.ReadReceipt(ctx, keys[0])
	if err != nil || r.GetMessageId() != "m0" {
		t.Fatalf("%v %v", r, err)
	}
	if _, err := s.ReadReceipt(ctx, "metadata/logs/x"); err == nil {
		t.Fatal("a key outside the receipts was read")
	}
}

// An instance's starts are its attempts' logs, oldest first, and a start's
// chunks are read in order after a cursor.
func TestInstanceLogs_StartsAndChunks(t *testing.T) {
	s, err := NewLocalLogStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	starts := []InstanceAttempt{{SourceID: readsSource, Index: 1, Epoch: 2, Attempt: 1}, {SourceID: readsSource, Index: 1, Epoch: 2, Attempt: 2},
		{SourceID: readsSource, Index: 1, Epoch: 10, Attempt: 1}}
	for _, a := range starts {
		for seq := int64(1); seq <= 3; seq++ {
			if err := s.PutInstanceLogChunk(ctx, a, seq, fmt.Appendf(nil, "%d-%d-%d\n", a.Epoch, a.Attempt, seq)); err != nil {
				t.Fatal(err)
			}
		}
	}
	other := InstanceAttempt{SourceID: readsSource, Index: 0, Epoch: 1, Attempt: 1}
	if err := s.PutInstanceLogChunk(ctx, other, 1, []byte("x\n")); err != nil {
		t.Fatal(err)
	}
	got, err := s.InstanceStarts(ctx, readsSource, 1)
	if err != nil || len(got) != 3 || got[0] != starts[0] || got[2] != starts[2] {
		t.Fatalf("%+v %v", got, err)
	}
	chunks, listed, err := s.ReadInstanceLogChunks(ctx, starts[2], 1, 10)
	if err != nil || len(chunks) != 2 || chunks[0].Seq != 2 || string(chunks[1].Data) != "10-1-3\n" || listed != 3 {
		t.Fatalf("%+v %d %v", chunks, listed, err)
	}
	if none, err := s.InstanceStarts(ctx, readsSource, 4); err != nil || len(none) != 0 {
		t.Fatalf("%+v %v", none, err)
	}
}

// FuzzParseReceiptKey: a key ReceiptKey writes is read back as it was
// written, and no listed key, whatever it holds, makes the reader panic or
// read a key that is not a receipt's.
func FuzzParseReceiptKey(f *testing.F) {
	f.Add(int64(1796126280), int64(0), 3, int64(7), 1, int64(42), "accepted", "msg-1")
	f.Add(int64(0), int64(999999999), 0, int64(0), 0, int64(0), "dead_lettered", "m")
	f.Add(int64(-1), int64(1), 9999, int64(1), 64, int64(1), "nope", "")
	f.Fuzz(func(t *testing.T, sec, nsec int64, delivery int, epoch int64, lane int, seq int64, outcome, identity string) {
		taken := time.Unix(sec%(1<<35), nsec%1e9).UTC()
		key, err := ReceiptKey(ReceiptKeyParts{Namespace: "default", SourceID: readsSource, Taken: taken, Delivery: delivery,
			Epoch: epoch, Lane: lane, Seq: seq, Outcome: ReceiptOutcome(outcome), Identity: identity})
		if err == nil {
			got, ok := ParseReceiptKey(key)
			if !ok || !got.Taken.Equal(taken) || got.Outcome != ReceiptOutcome(outcome) || got.IdentityHash != ReceiptIdentityHash(identity) || got.Key != key {
				t.Fatalf("%q read back as %+v, %v", key, got, ok)
			}
		}
		for _, raw := range []string{identity, ReceiptPrefix + "/" + identity, ReceiptPrefix + "/x/" + outcome + ".json"} {
			if got, ok := ParseReceiptKey(raw); ok && (!strings.HasPrefix(raw, ReceiptPrefix+"/") || !receiptOutcomes[got.Outcome]) {
				t.Fatalf("%q read as a receipt's key: %+v", raw, got)
			}
		}
	})
}
