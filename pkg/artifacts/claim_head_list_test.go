package artifacts

import (
	"context"
	"errors"
	"testing"
)

func TestClaimHeadStore_ListHeads(t *testing.T) {
	ctx := context.Background()
	store := NewClaimHeadStoreOn(NewMemoryCAS())
	if keys, err := store.ListHeads(ctx); err != nil || len(keys) != 0 {
		t.Fatalf("empty ListHeads = %v, %v; want none", keys, err)
	}
	mk := func(n byte) (string, string) {
		digest := make([]byte, 64)
		for i := range digest {
			digest[i] = 'a'
		}
		digest[63] = n
		key, err := ClaimHeadKeyFromDigest(string(digest))
		if err != nil {
			t.Fatal(err)
		}
		return key, string(digest)
	}
	k1, _ := mk('1')
	k2, _ := mk('2')
	for _, key := range []string{k2, k1} {
		head := &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: []ClaimSlot{}}
		if _, err := store.PutHead(ctx, key, head, PutConditions{IfAbsent: true}); err != nil {
			t.Fatalf("PutHead: %v", err)
		}
	}
	keys, err := store.ListHeads(ctx)
	if err != nil {
		t.Fatalf("ListHeads: %v", err)
	}
	if len(keys) != 2 || keys[0] != k1 || keys[1] != k2 {
		t.Fatalf("ListHeads = %v, want [%s %s]", keys, k1, k2)
	}
	bad := ClaimHeadPathPrefix() + "/not-a-head.json"
	if _, err := store.blobs.put(ctx, bad, []byte("{}"), PutConditions{IfAbsent: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ListHeads(ctx); !errors.Is(err, ErrClaimHeadUnreadable) {
		t.Fatalf("ListHeads with an invalid key = %v, want ErrClaimHeadUnreadable", err)
	}
}
