package artifacts

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func testSourceIssued(at time.Time) SourceIssuedRecord {
	return SourceIssuedRecord{Namespace: "payments", EventSource: "orders", EventSourceID: testSourceID, Index: 2, Epoch: 7, Attempt: 3,
		Principal: "orker:o1", OrkerID: "o1", IssuedAt: at,
		Tokens: []IssuedEntry{{Name: "broker", Audience: "https://broker.example", Subject: "ork:namespace:payments:event-source:orders",
			JTI: "j1", KID: "k1", IssuedAtUnix: at.Unix(), ExpiresAtUnix: at.Add(time.Hour).Unix()}}}
}

// TestSourceIssuedKey_Shape: an instance's records lie under its source,
// by index and epoch, then attempt, then the instant and an id, so key
// order is time order within an attempt.
func TestSourceIssuedKey_Shape(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 5, time.UTC)
	key, err := SourceIssuedRecordKey("payments", testSourceID, 2, 7, 3, at, "0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	want := "metadata/identity/event-sources/payments/" + testSourceID + "/issued/0000000002-0000000000000000007/00003/20261201T120000.000000005Z-0123456789abcdef.json"
	if key != want {
		t.Fatalf("key = %s\nwant  %s", key, want)
	}
	for name, try := range map[string]func() (string, error){
		"another namespace's form": func() (string, error) {
			return SourceIssuedRecordKey("Pay", testSourceID, 2, 7, 3, at, "0123456789abcdef")
		},
		"no source id": func() (string, error) {
			return SourceIssuedRecordKey("payments", "orders", 2, 7, 3, at, "0123456789abcdef")
		},
		"a negative index": func() (string, error) {
			return SourceIssuedRecordKey("payments", testSourceID, -1, 7, 3, at, "0123456789abcdef")
		},
		"a negative epoch": func() (string, error) {
			return SourceIssuedRecordKey("payments", testSourceID, 2, -7, 3, at, "0123456789abcdef")
		},
		"attempt 0": func() (string, error) {
			return SourceIssuedRecordKey("payments", testSourceID, 2, 7, 0, at, "0123456789abcdef")
		},
		"no time": func() (string, error) {
			return SourceIssuedRecordKey("payments", testSourceID, 2, 7, 3, time.Time{}, "0123456789abcdef")
		},
		"a short id": func() (string, error) { return SourceIssuedRecordKey("payments", testSourceID, 2, 7, 3, at, "0123") },
	} {
		if _, err := try(); !errors.Is(err, ErrInvalidRecordKey) {
			t.Errorf("%s: err = %v, want ErrInvalidRecordKey", name, err)
		}
	}
}

// TestSourceIssued_WriteThenList: what a mint wrote is listed back as
// written, narrowed to one instance when asked, in key order.
func TestSourceIssued_WriteThenList(t *testing.T) {
	ctx := context.Background()
	s := newFastRecordStore(t)
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	first, second, other := testSourceIssued(base), testSourceIssued(base.Add(time.Second)), testSourceIssued(base.Add(2*time.Second))
	other.Index = 3
	for _, r := range []SourceIssuedRecord{second, other, first} {
		if _, err := s.WriteSourceIssued(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	page, next, err := s.ListSourceIssued(ctx, SourceIssuedQuery{Namespace: "payments", EventSourceID: testSourceID})
	if err != nil || next != "" || len(page) != 3 {
		t.Fatalf("list = %d, %q, %v", len(page), next, err)
	}
	for i, want := range []SourceIssuedRecord{first, second, other} {
		got := page[i]
		if got.Answer != RecordFound || !got.Value.IssuedAt.Equal(want.IssuedAt) || got.Value.Index != want.Index ||
			got.Value.EventSource != "orders" || len(got.Value.Tokens) != 1 || got.Value.Tokens[0] != want.Tokens[0] {
			t.Fatalf("row %d = %+v, want %+v", i, got, want)
		}
	}
	one, _, err := s.ListSourceIssued(ctx, SourceIssuedQuery{Namespace: "payments", EventSourceID: testSourceID, Instance: 3, InstanceSet: true})
	if err != nil || len(one) != 1 || one[0].Value.Index != 3 {
		t.Fatalf("one instance = %+v, %v", one, err)
	}
	// Instance 2's prefix is not instance 20's, and epoch 10 sorts after 9.
	twenty := testSourceIssued(base.Add(3 * time.Second))
	twenty.Index = 20
	if _, err := s.WriteSourceIssued(ctx, twenty); err != nil {
		t.Fatal(err)
	}
	two, _, err := s.ListSourceIssued(ctx, SourceIssuedQuery{Namespace: "payments", EventSourceID: testSourceID, Instance: 2, InstanceSet: true})
	if err != nil || len(two) != 2 {
		t.Fatalf("instance 2 = %d rows, %v; want 2", len(two), err)
	}
	for _, epoch := range []int64{10, 9} {
		r := testSourceIssued(base.Add(time.Minute))
		r.Index, r.Epoch = 5, epoch
		if _, err := s.WriteSourceIssued(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	five, _, err := s.ListSourceIssued(ctx, SourceIssuedQuery{Namespace: "payments", EventSourceID: testSourceID, Instance: 5, InstanceSet: true})
	if err != nil || len(five) != 2 || five[0].Value.Epoch != 9 || five[1].Value.Epoch != 10 {
		t.Fatalf("instance 5 = %+v, %v; want epoch 9 before epoch 10", five, err)
	}
}

// TestSourceIssued_RefusedRecords: a record that cannot be stored is
// refused before the store is asked.
func TestSourceIssued_RefusedRecords(t *testing.T) {
	s := newFastRecordStore(t)
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for name, edit := range map[string]func(*SourceIssuedRecord){
		"no tokens":      func(r *SourceIssuedRecord) { r.Tokens = nil },
		"no name":        func(r *SourceIssuedRecord) { r.EventSource = "" },
		"no Orker":       func(r *SourceIssuedRecord) { r.OrkerID = "" },
		"exp before iat": func(r *SourceIssuedRecord) { r.Tokens[0].ExpiresAtUnix = r.Tokens[0].IssuedAtUnix },
		"a long name":    func(r *SourceIssuedRecord) { r.Tokens[0].Name = strings.Repeat("n", 2000) },
	} {
		r := testSourceIssued(at)
		edit(&r)
		if _, err := s.WriteSourceIssued(context.Background(), r); !errors.Is(err, ErrInvalidRecordKey) {
			t.Errorf("%s: err = %v, want ErrInvalidRecordKey", name, err)
		}
	}
}

// FuzzDecodeSourceIssued: whatever the bytes, a decode never panics, and a
// record it accepts encodes back to exactly those bytes.
func FuzzDecodeSourceIssued(f *testing.F) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	good, err := encodeSourceIssued(testSourceIssued(at))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(good)
	f.Add([]byte(`{"v":2}`))
	f.Add([]byte(`{"v":1,"namespace":"payments"}`))
	f.Add([]byte("not json"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		r, answer, _ := decodeSourceIssued(raw)
		if answer != RecordFound {
			return
		}
		again, err := encodeSourceIssued(r)
		if err != nil || string(again) != string(raw) {
			t.Fatalf("accepted bytes do not encode back: %v", err)
		}
	})
}
