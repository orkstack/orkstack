package artifacts

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
	"time"
)

// FuzzClaimHead: a claim head read back either fails closed with
// ErrClaimHeadUnreadable, or is a head this package writes again, at or under
// ClaimHeadMaxBytes, deterministically, and reads back as the same head. The
// seeds are the table tests' valid and invalid documents.
func FuzzClaimHead(f *testing.F) {
	seeds := []*ClaimHead{
		claimValidHead(),
		{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive},
		{
			FormatVersion: ClaimHeadFormatVersion,
			State:         ClaimHeadStateRetired,
			RetiredReason: "legacy_overlap",
			Slots: []ClaimSlot{claimLegacyPoisonedSlot(), func() ClaimSlot {
				s := claimLegacyPoisonedSlot()
				s.Slot = ClaimSlotOwner(claimTestOwnerDigest(2))
				return s
			}()},
		},
		{
			FormatVersion: ClaimHeadFormatVersion,
			State:         ClaimHeadStateRetired,
			RetiredReason: "terminated",
			Slots:         []ClaimSlot{claimPoisonedSlot()},
		},
		{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: []ClaimSlot{claimRebindPendingSlot()}},
		{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: append([]ClaimSlot{claimValidSlot()}, func() []ClaimSlot {
			out := make([]ClaimSlot, ClaimHeadMaxSlots-1)
			for i := range out {
				s := claimValidSlot()
				s.Slot = ClaimSlotOwner(claimTestOwnerDigest(i + 1))
				s.RunID = "ork-0190d0a0000070008000000000000" + string(rune('a'+i%26))
				out[i] = s
			}
			return out
		}()...)},
	}
	for _, head := range seeds {
		body, err := EncodeClaimHead(head)
		if err != nil {
			f.Fatalf("seed head did not encode: %v", err)
		}
		f.Add(body)
	}
	for _, bad := range []string{
		``, `{`, `[]`, `null`, `{}`,
		`{"format_version":2,"state":"active","retired_reason":"","slots":[]}`,
		`{"format_version":1,"state":"active","retired_reason":"","slots":[],"extra":1}`,
		`{"format_version":1,"state":"active","retired_reason":"","slots":[{"slot":"shared"}]}`,
		`{"format_version":1,"format_version":1,"state":"active","retired_reason":"","slots":[]}`,
		`{"format_version":1,"state":"active","retired_reason":"","slots":` + string(bytes.Repeat([]byte("["), 64)) + string(bytes.Repeat([]byte("]"), 64)) + `}`,
	} {
		f.Add([]byte(bad))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		head, err := DecodeClaimHead(body)
		if err != nil {
			if !errors.Is(err, ErrClaimHeadUnreadable) {
				t.Fatalf("DecodeClaimHead error %v does not wrap ErrClaimHeadUnreadable", err)
			}
			return
		}
		if head == nil {
			t.Fatal("DecodeClaimHead returned nil head and nil error")
		}
		if len(body) > ClaimHeadMaxBytes {
			t.Fatalf("accepted a %d-byte body over %d", len(body), ClaimHeadMaxBytes)
		}
		if head.FormatVersion != ClaimHeadFormatVersion || len(head.Slots) > ClaimHeadMaxSlots {
			t.Fatalf("accepted a head outside its bounds: format %d, %d slots", head.FormatVersion, len(head.Slots))
		}
		if err := ValidateClaimHead(head); err != nil {
			t.Fatalf("a decoded head failed validation: %v", err)
		}
		for i := 1; i < len(head.Slots); i++ {
			if head.Slots[i-1].Slot >= head.Slots[i].Slot {
				t.Fatalf("decoded slots are not strictly sorted by slot: %q, %q", head.Slots[i-1].Slot, head.Slots[i].Slot)
			}
		}
		normalized := NormalizeClaimHead(head)
		if !reflect.DeepEqual(head, normalized) {
			t.Fatalf("a decoded head is not normalized:\n got %+v\nwant %+v", head, normalized)
		}
		first, err := EncodeClaimHead(head)
		if err != nil {
			t.Fatalf("accepted head did not encode: %v", err)
		}
		if len(first) > ClaimHeadMaxBytes {
			t.Fatalf("encoded accepted head to %d bytes over %d", len(first), ClaimHeadMaxBytes)
		}
		second, err := EncodeClaimHead(head)
		if err != nil || !bytes.Equal(first, second) {
			t.Fatalf("EncodeClaimHead is not deterministic for an accepted head: %v", err)
		}
		back, err := DecodeClaimHead(first)
		if err != nil {
			t.Fatalf("re-encoded head did not decode: %v", err)
		}
		if !reflect.DeepEqual(head, back) {
			t.Fatalf("re-encoded head read back differently:\n got %+v\nwant %+v", back, head)
		}
		third, err := EncodeClaimHead(back)
		if err != nil || !bytes.Equal(first, third) {
			t.Fatalf("bytes are not stable across decode/encode: %v", err)
		}
		if !timeIsUTC(head) {
			t.Fatalf("decoded head has a timestamp not in UTC: %+v", head)
		}
	})
}

func timeIsUTC(h *ClaimHead) bool {
	for i := range h.Slots {
		s := &h.Slots[i]
		for _, at := range []*time.Time{s.Identity.CreatedAt, s.PoisonedAt} {
			if at != nil && at.Location() != time.UTC {
				return false
			}
		}
	}
	return true
}

// FuzzClaimProtocol: a protocol record read back either fails closed with
// ErrClaimProtocolUnreadable, or re-encodes deterministically under its bound
// and reads back as the same record.
func FuzzClaimProtocol(f *testing.F) {
	seeds := []*ClaimProtocol{
		claimValidProtocol(),
		{FormatVersion: ClaimProtocolFormatVersion, MinProtocol: ClaimProtocolMin, State: ClaimProtocolStatePreProtocol},
		{FormatVersion: ClaimProtocolFormatVersion, MinProtocol: ClaimProtocolMin, State: ClaimProtocolStateActivating},
		func() *ClaimProtocol {
			p := claimValidProtocol()
			r := claimValidReservation()
			r.PriorRoutingRevision = 0
			p.RoutingReservation = &r
			return p
		}(),
		func() *ClaimProtocol {
			p := claimValidProtocol()
			r := claimValidReservation()
			r.PriorRoutingConflictToken = ""
			p.RoutingReservation = &r
			return p
		}(),
	}
	for _, p := range seeds {
		body, err := EncodeClaimProtocol(p)
		if err != nil {
			f.Fatalf("seed protocol did not encode: %v", err)
		}
		f.Add(body)
	}
	for _, bad := range []string{
		``, `{`, `[]`, `null`, `{}`,
		`{"format_version":1,"min_protocol":"claim-head-1","state":"active","routing_epoch":0,"routing_reservation":null,"legacy_census_at":null,"activated_at":null,"extra":1}`,
		`{"format_version":1,"min_protocol":"claim-head-1","state":"paused","routing_epoch":0,"routing_reservation":null,"legacy_census_at":null,"activated_at":null}`,
	} {
		f.Add([]byte(bad))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		p, err := DecodeClaimProtocol(body)
		if err != nil {
			if !errors.Is(err, ErrClaimProtocolUnreadable) {
				t.Fatalf("DecodeClaimProtocol error %v does not wrap ErrClaimProtocolUnreadable", err)
			}
			return
		}
		if p == nil {
			t.Fatal("DecodeClaimProtocol returned nil protocol and nil error")
		}
		if len(body) > ClaimProtocolMaxBytes {
			t.Fatalf("accepted a %d-byte protocol over %d", len(body), ClaimProtocolMaxBytes)
		}
		if err := ValidateClaimProtocol(p); err != nil {
			t.Fatalf("a decoded protocol failed validation: %v", err)
		}
		normalized := NormalizeClaimProtocol(p)
		if !reflect.DeepEqual(p, normalized) {
			t.Fatalf("a decoded protocol is not normalized:\n got %+v\nwant %+v", p, normalized)
		}
		for _, at := range []*time.Time{p.LegacyCensusAt, p.ActivatedAt} {
			if at != nil && at.Location() != time.UTC {
				t.Fatalf("decoded protocol has a timestamp not in UTC: %v", at)
			}
		}
		if p.RoutingReservation != nil && p.RoutingReservation.StartedAt.Location() != time.UTC {
			t.Fatalf("decoded reservation started_at is not UTC: %v", p.RoutingReservation.StartedAt)
		}
		first, err := EncodeClaimProtocol(p)
		if err != nil {
			t.Fatalf("accepted protocol did not encode: %v", err)
		}
		if len(first) > ClaimProtocolMaxBytes {
			t.Fatalf("encoded accepted protocol to %d bytes over %d", len(first), ClaimProtocolMaxBytes)
		}
		second, err := EncodeClaimProtocol(p)
		if err != nil || !bytes.Equal(first, second) {
			t.Fatalf("EncodeClaimProtocol is not deterministic: %v", err)
		}
		back, err := DecodeClaimProtocol(first)
		if err != nil {
			t.Fatalf("re-encoded protocol did not decode: %v", err)
		}
		if !reflect.DeepEqual(p, back) {
			t.Fatalf("re-encoded protocol read back differently:\n got %+v\nwant %+v", back, p)
		}
		third, err := EncodeClaimProtocol(back)
		if err != nil || !bytes.Equal(first, third) {
			t.Fatalf("protocol bytes are not stable across decode/encode: %v", err)
		}
	})
}

// FuzzClaimKeyIdentity: a claim-head or protocol path is either refused with
// no key and no digest, or is a bounded path made of the full lowercase hex
// SHA-256 and the fixed suffix.
func FuzzClaimKeyIdentity(f *testing.F) {
	f.Add("dep", "tns", "ns_default", "default/key")
	f.Add("", "tns", "ns_default", "default/key")
	f.Add("dep", "", "ns_default", "default/key")
	f.Add("dep", "tns", "", "default/key")
	f.Add("dep", "tns", "ns_default", "")
	f.Add("dep\x1fone", "tns", "ns_default", "default/key")
	f.Add("dep", "tns\x1fns", "ns_default", "default/key")
	f.Add("dep", "tns", "ns_default", "ns/key")
	f.Fuzz(func(t *testing.T, deployment, temporalNS, namespaceID, coordinate string) {
		digest, err := ClaimHeadDigest(deployment, temporalNS, namespaceID, coordinate)
		key, keyErr := ClaimHeadKey(deployment, temporalNS, namespaceID, coordinate)
		if err != nil || keyErr != nil {
			if err == nil || keyErr == nil || digest != "" || key != "" {
				t.Fatalf("inconsistent error: digest=%q key=%q errs=%v/%v", digest, key, err, keyErr)
			}
			return
		}
		if len(digest) != 64 || !isLowerHex64(digest) {
			t.Fatalf("digest %q is not 64 lowercase hex digits", digest)
		}
		if want := ClaimHeadPathPrefix() + "/" + digest + ".json"; key != want {
			t.Fatalf("key = %q, want %q", key, want)
		}
		fromDigest, err := ClaimHeadKeyFromDigest(digest)
		if err != nil || fromDigest != key {
			t.Fatalf("ClaimHeadKeyFromDigest(%q) = %q, %v", digest, fromDigest, err)
		}

		pdigest, perr := ClaimProtocolDigest(deployment, temporalNS)
		pkey, pkeyErr := ClaimProtocolKey(deployment, temporalNS)
		if perr != nil || pkeyErr != nil {
			if perr == nil || pkeyErr == nil || pdigest != "" || pkey != "" {
				t.Fatalf("inconsistent protocol error: digest=%q key=%q errs=%v/%v", pdigest, pkey, perr, pkeyErr)
			}
			return
		}
		if len(pdigest) != 64 || !isLowerHex64(pdigest) {
			t.Fatalf("protocol digest %q is not 64 lowercase hex digits", pdigest)
		}
		if want := IdempotencyPrefix + "/" + pdigest + "/protocol.json"; pkey != want {
			t.Fatalf("protocol key = %q, want %q", pkey, want)
		}
	})
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
