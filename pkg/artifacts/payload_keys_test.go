package artifacts

import (
	"bytes"
	"context"
	"errors"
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
