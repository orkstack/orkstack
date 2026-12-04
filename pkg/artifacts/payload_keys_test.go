package artifacts

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// A namespace's data key is stored wrapped, once, under its own id: it reads
// back whole, a second write of its id is refused, and an id or a record of
// another shape is never stored.
func TestRecordStore_PayloadKeys(t *testing.T) {
	ctx := context.Background()
	store, err := NewRecordStore(ctx, Config{Backend: "local", LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	rec := PayloadKeyRecord{ID: "pk_01jc9abcdefghjkmnpqrstvwxy", Namespace: "payments", NamespaceID: "ns_x",
		Provider: "kms", Principal: "arn:aws:iam::1:role/ork-payments", Key: "alias/ork-payments",
		Wrapped: []byte{1, 2, 3}, Algorithm: PayloadKeyAlgorithm, CreatedAt: time.Unix(1700000000, 0).UTC(), By: "engine-1"}
	if err := store.WritePayloadKey(ctx, rec); err != nil {
		t.Fatal(err)
	}
	got, found, err := store.ReadPayloadKey(ctx, "payments", rec.ID)
	if err != nil || !found || got.Key != rec.Key || !bytes.Equal(got.Wrapped, rec.Wrapped) || !got.CreatedAt.Equal(rec.CreatedAt) {
		t.Fatalf("ReadPayloadKey = %+v, %t, %v", got, found, err)
	}
	if err := store.WritePayloadKey(ctx, rec); !errors.Is(err, ErrPayloadKeyExists) {
		t.Fatalf("a second write = %v, want ErrPayloadKeyExists", err)
	}
	if _, found, err := store.ReadPayloadKey(ctx, "payments", "pk_01jc9abcdefghjkmnpqrstvw00"); found || err != nil {
		t.Fatalf("a key that is not there = %t, %v", found, err)
	}
	for name, bad := range map[string]PayloadKeyRecord{
		"an id of another shape": {ID: "../x", Namespace: "payments", Provider: "kms", Principal: "p", Key: "k", Wrapped: []byte{1}, Algorithm: PayloadKeyAlgorithm},
		"no wrapped key":         {ID: "pk_01jc9abcdefghjkmnpqrstvwxz", Namespace: "payments", Provider: "kms", Principal: "p", Key: "k", Algorithm: PayloadKeyAlgorithm},
		"a namespace of another shape": {ID: "pk_01jc9abcdefghjkmnpqrstvwx0", Namespace: "Pay", NamespaceID: "ns_x", Provider: "kms", Principal: "p", Key: "k",
			Wrapped: []byte{1}, Algorithm: PayloadKeyAlgorithm},
		"no namespace id": {ID: "pk_01jc9abcdefghjkmnpqrstvwx1", Namespace: "payments", Provider: "kms", Principal: "p", Key: "k",
			Wrapped: []byte{1}, Algorithm: PayloadKeyAlgorithm},
	} {
		if err := store.WritePayloadKey(ctx, bad); !errors.Is(err, ErrInvalidRecordKey) {
			t.Errorf("%s = %v, want ErrInvalidRecordKey", name, err)
		}
	}
}

// FuzzDecodePayloadKey: a stored data key reads back only as one of its own
// key, whole, whatever the bytes.
func FuzzDecodePayloadKey(f *testing.F) {
	good, _ := stablejson.Marshal(PayloadKeyRecord{ID: "pk_01jc9abcdefghjkmnpqrstvwxy", Namespace: "payments", NamespaceID: "ns_x", Provider: "kms",
		Principal: "p", Key: "k", Wrapped: []byte{1}, Algorithm: PayloadKeyAlgorithm})
	for _, seed := range [][]byte{good, []byte("{}"), []byte(`{"id":"pk_01jc9abcdefghjkmnpqrstvwxy","extra":1}`), nil} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		r, err := decodePayloadKey(body, "payments", "pk_01jc9abcdefghjkmnpqrstvwxy")
		if err == nil && (r.ID != "pk_01jc9abcdefghjkmnpqrstvwxy" || r.Namespace != "payments" || len(r.Wrapped) == 0 ||
			r.Algorithm != PayloadKeyAlgorithm) {
			t.Fatalf("decoded %+v as the key's own", r)
		}
	})
}

func testPayloadKey(id string, at time.Time) PayloadKeyRecord {
	return PayloadKeyRecord{ID: id, Namespace: "payments", NamespaceID: "ns_x", Provider: "kms", Principal: "arn:aws:iam::1:role/ork-payments",
		Key: "alias/ork-old", Wrapped: []byte{1, 2, 3}, Algorithm: PayloadKeyAlgorithm, CreatedAt: at.UTC(), By: "engine-1"}
}

func newPayloadKeyStore(t *testing.T) *RecordStore {
	t.Helper()
	store, err := NewRecordStore(context.Background(), Config{Backend: "local", LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// ListPayloadKeys lists one namespace's data keys, whole and in key order,
// never another namespace's whose name begins the same, and never the
// rotate-after stamp, which is no key.
func TestRecordStore_ListPayloadKeys(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	t0 := time.Unix(1700000000, 0)
	a, b := testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxa", t0), testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxb", t0.Add(time.Hour))
	other := testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxc", t0)
	other.Namespace = "payments-eu"
	for _, r := range []PayloadKeyRecord{b, a, other} {
		if err := store.WritePayloadKey(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.RotatePayloadKeyAfter(ctx, "payments", t0.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	got, err := store.ListPayloadKeys(ctx, "payments")
	if err != nil || len(got) != 2 || got[0].ID != a.ID || got[1].ID != b.ID || got[1].Key != "alias/ork-old" {
		t.Fatalf("ListPayloadKeys = %+v, %v", got, err)
	}
	none, err := store.ListPayloadKeys(ctx, "empty")
	if err != nil || len(none) != 0 {
		t.Fatalf("a namespace with none = %+v, %v", none, err)
	}
	if _, err := store.ListPayloadKeys(ctx, "Bad Name"); !errors.Is(err, ErrInvalidRecordKey) {
		t.Fatalf("a namespace of another shape = %v", err)
	}
}

// A listed object that is not a data key of its own key is an error naming
// it, never a record dropped from the list.
func TestRecordStore_ListPayloadKeysRefusesAnObjectThatIsNotAKey(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	if err := store.createIn(ctx, "metadata/identity/payload-keys/payments/pk_01jc9abcdefghjkmnpqrstvwxa.json", []byte(`{"id":"x"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ListPayloadKeys(ctx, "payments"); err == nil || !strings.Contains(err.Error(), "pk_01jc9abcdefghjkmnpqrstvwxa") {
		t.Fatalf("ListPayloadKeys = %v, want an error naming the object", err)
	}
}

// RewritePayloadKey replaces a record by compare-and-swap, changing only the
// key that wraps it (provider, principal, key, wrapped) and when it did.
func TestRecordStore_RewritePayloadKey(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	rec := testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxa", time.Unix(1700000000, 0))
	if err := store.WritePayloadKey(ctx, rec); err != nil {
		t.Fatal(err)
	}
	read, version, found, err := store.ReadPayloadKeyVersion(ctx, "payments", rec.ID)
	if err != nil || !found || version == "" || !read.RewrappedAt.IsZero() {
		t.Fatalf("ReadPayloadKeyVersion = %+v, %q, %t, %v", read, version, found, err)
	}
	next := read
	next.Provider, next.Principal, next.Key, next.Wrapped = "vault", "ork", "transit/ork-new", []byte{9, 9}
	next.RewrappedAt = time.Unix(1700005000, 0).UTC()
	if err := store.RewritePayloadKey(ctx, next, version); err != nil {
		t.Fatal(err)
	}
	got, found, err := store.ReadPayloadKey(ctx, "payments", rec.ID)
	if err != nil || !found || got.Provider != "vault" || got.Key != "transit/ork-new" || !bytes.Equal(got.Wrapped, []byte{9, 9}) ||
		!got.RewrappedAt.Equal(next.RewrappedAt) || !got.CreatedAt.Equal(rec.CreatedAt) || got.By != "engine-1" || got.NamespaceID != "ns_x" {
		t.Fatalf("after the rewrite: %+v, %t, %v", got, found, err)
	}
	// The version it was read at is gone: a second rewrite under it is a conflict.
	if err := store.RewritePayloadKey(ctx, next, version); !errors.Is(err, ErrPayloadKeyChanged) {
		t.Fatalf("a rewrite under a stale version = %v, want ErrPayloadKeyChanged", err)
	}
}

// A rewrite changes nothing but what a rewrap changes: another id, namespace,
// namespace id, creation time or maker, a rewrite with no time of its own, and
// a record that is not there are refused.
func TestRecordStore_RewritePayloadKeyRefusals(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	rec := testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxa", time.Unix(1700000000, 0))
	if err := store.WritePayloadKey(ctx, rec); err != nil {
		t.Fatal(err)
	}
	_, version, _, err := store.ReadPayloadKeyVersion(ctx, "payments", rec.ID)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700005000, 0).UTC()
	for name, mutate := range map[string]func(*PayloadKeyRecord){
		"another namespace id": func(r *PayloadKeyRecord) { r.NamespaceID = "ns_y" },
		"another creation":     func(r *PayloadKeyRecord) { r.CreatedAt = r.CreatedAt.Add(time.Second) },
		"another maker":        func(r *PayloadKeyRecord) { r.By = "engine-2" },
		"another algorithm":    func(r *PayloadKeyRecord) { r.Algorithm = "ROT13" },
		"no rewrap time":       func(r *PayloadKeyRecord) { r.RewrappedAt = time.Time{} },
		"no wrapped bytes":     func(r *PayloadKeyRecord) { r.Wrapped = nil },
	} {
		next := rec
		next.RewrappedAt = at
		mutate(&next)
		if err := store.RewritePayloadKey(ctx, next, version); !errors.Is(err, ErrInvalidRecordKey) {
			t.Errorf("%s = %v, want ErrInvalidRecordKey", name, err)
		}
	}
	gone := rec
	gone.ID, gone.RewrappedAt = "pk_01jc9abcdefghjkmnpqrstvwxz", at
	if err := store.RewritePayloadKey(ctx, gone, version); !errors.Is(err, ErrPayloadKeyChanged) {
		t.Errorf("a record that is not there = %v, want ErrPayloadKeyChanged (a rewrite never creates)", err)
	}
	if got, _, _ := store.ReadPayloadKey(ctx, "payments", rec.ID); !got.RewrappedAt.IsZero() || got.Key != rec.Key {
		t.Errorf("a refused rewrite changed the record: %+v", got)
	}
}

// The rotate-after stamp is written by compare-and-swap and never moves
// earlier; a namespace with none reads as none.
func TestRecordStore_RotatePayloadKeyAfter(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	if _, found, err := store.ReadPayloadKeyRotateAfter(ctx, "payments"); found || err != nil {
		t.Fatalf("no stamp = %t, %v", found, err)
	}
	t1 := time.Unix(1700000000, 0).UTC()
	if got, err := store.RotatePayloadKeyAfter(ctx, "payments", t1); err != nil || !got.Equal(t1) {
		t.Fatalf("first stamp = %v, %v", got, err)
	}
	if got, err := store.RotatePayloadKeyAfter(ctx, "payments", t1.Add(time.Hour)); err != nil || !got.Equal(t1.Add(time.Hour)) {
		t.Fatalf("a later stamp = %v, %v", got, err)
	}
	if got, err := store.RotatePayloadKeyAfter(ctx, "payments", t1); err != nil || !got.Equal(t1.Add(time.Hour)) {
		t.Fatalf("an earlier stamp = %v, %v; want the one there, unchanged", got, err)
	}
	read, found, err := store.ReadPayloadKeyRotateAfter(ctx, "payments")
	if err != nil || !found || !read.Equal(t1.Add(time.Hour)) {
		t.Fatalf("ReadPayloadKeyRotateAfter = %v, %t, %v", read, found, err)
	}
	if other, found, _ := store.ReadPayloadKeyRotateAfter(ctx, "billing"); found {
		t.Fatalf("another namespace's stamp = %v", other)
	}
}

// Stamps written at once, each by its own writer, leave the latest.
func TestRecordStore_RotatePayloadKeyAfterRaces(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	base := time.Unix(1700000000, 0).UTC()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// A writer that loses every race it is given reports it; the stamp
			// is still the latest of those that won.
			_, _ = store.RotatePayloadKeyAfter(ctx, "payments", base.Add(time.Duration(i)*time.Minute))
		}()
	}
	wg.Wait()
	final, err := store.RotatePayloadKeyAfter(ctx, "payments", base.Add(7*time.Minute))
	if err != nil || !final.Equal(base.Add(7*time.Minute)) {
		t.Fatalf("after the race the stamp = %v, %v; want the latest", final, err)
	}
}

// A stamp that is not one is an error naming it, never read as none.
func TestRecordStore_ReadPayloadKeyRotateAfterRefusesAnotherObject(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	if err := store.createIn(ctx, "metadata/identity/payload-keys/payments/rotate-after.json", []byte(`{"rotate_after":"yesterday"}`)); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.ReadPayloadKeyRotateAfter(ctx, "payments"); err == nil || found {
		t.Fatalf("ReadPayloadKeyRotateAfter = %t, %v; want an error", found, err)
	}
}

// A namespace past the cap of listed keys is refused as soon as a page of the
// listing shows it, before any record of it is read: an unreadable record
// listed first does not change the answer.
func TestRecordStore_ListPayloadKeysFailsPastItsCapBeforeReading(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	t0 := time.Unix(1700000000, 0)
	if err := store.createIn(ctx, "metadata/identity/payload-keys/payments/pk_01jc9abcdefghjkmnpqrstvw00.json", []byte(`{"id":"x"}`)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"pk_01jc9abcdefghjkmnpqrstvwxa", "pk_01jc9abcdefghjkmnpqrstvwxb", "pk_01jc9abcdefghjkmnpqrstvwxc"} {
		if err := store.WritePayloadKey(ctx, testPayloadKey(id, t0)); err != nil {
			t.Fatal(err)
		}
	}
	old := maxListedPayloadKeys
	maxListedPayloadKeys = 3
	defer func() { maxListedPayloadKeys = old }()
	_, err := store.ListPayloadKeys(ctx, "payments")
	if err == nil || !strings.Contains(err.Error(), "more than 3 payload keys") || errors.Is(err, ErrInvalidRecordKey) {
		t.Fatalf("ListPayloadKeys = %v, want the cap, not the unreadable record", err)
	}
	if n, err := store.CountPayloadKeys(ctx, "payments"); err != nil || n != 4 {
		t.Fatalf("CountPayloadKeys = %d, %v; want 4 listed, none read", n, err)
	}
}

// CountPayloadKeys counts a namespace's key objects from the listing alone,
// the stamp and other namespaces' keys not among them.
func TestRecordStore_CountPayloadKeys(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	if n, err := store.CountPayloadKeys(ctx, "payments"); err != nil || n != 0 {
		t.Fatalf("empty = %d, %v", n, err)
	}
	t0 := time.Unix(1700000000, 0)
	a, other := testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxa", t0), testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxb", t0)
	other.Namespace = "payments-eu"
	for _, r := range []PayloadKeyRecord{a, other} {
		if err := store.WritePayloadKey(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.RotatePayloadKeyAfter(ctx, "payments", t0); err != nil {
		t.Fatal(err)
	}
	if n, err := store.CountPayloadKeys(ctx, "payments"); err != nil || n != 1 {
		t.Fatalf("CountPayloadKeys = %d, %v; want 1", n, err)
	}
}

// CountPayloadKeys counts the objects ListPayloadKeys would take for keys, and
// no others: an object under the prefix that is no key's name is not counted.
func TestRecordStore_CountPayloadKeysAgreesWithTheListOnWhatIsNoKey(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	if err := store.WritePayloadKey(ctx, testPayloadKey("pk_01jc9abcdefghjkmnpqrstvwxa", time.Unix(1700000000, 0))); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"notes.txt", "pk_short.json", "other.json"} {
		if err := store.createIn(ctx, "metadata/identity/payload-keys/payments/"+name, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := store.CountPayloadKeys(ctx, "payments"); err != nil || n != 1 {
		t.Fatalf("CountPayloadKeys = %d, %v; want 1", n, err)
	}
}

// The cap is a sentinel a caller can tell from an outage.
func TestRecordStore_ListPayloadKeysPastItsCapIsErrTooManyPayloadKeys(t *testing.T) {
	ctx := context.Background()
	store := newPayloadKeyStore(t)
	old := maxListedPayloadKeys
	maxListedPayloadKeys = 1
	defer func() { maxListedPayloadKeys = old }()
	for _, id := range []string{"pk_01jc9abcdefghjkmnpqrstvwxa", "pk_01jc9abcdefghjkmnpqrstvwxb"} {
		if err := store.WritePayloadKey(ctx, testPayloadKey(id, time.Unix(1700000000, 0))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ListPayloadKeys(ctx, "payments"); !errors.Is(err, ErrTooManyPayloadKeys) {
		t.Fatalf("ListPayloadKeys = %v, want ErrTooManyPayloadKeys", err)
	}
}
