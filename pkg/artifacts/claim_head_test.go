package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func claimTestTime() time.Time {
	return time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
}

func claimTestTimePtr() *time.Time {
	at := claimTestTime()
	return &at
}

func claimTestMaxTime() time.Time {
	return time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
}

// claimTestOwnerDigest returns a distinct 64-digit lowercase hex digest for n.
func claimTestOwnerDigest(n int) string {
	return fmt.Sprintf("%064x", n)
}

func claimValidSlot() ClaimSlot {
	return ClaimSlot{
		Slot:            ClaimSlotShared,
		Token:           "0190d0a0-0000-7000-8000-000000000001",
		ClaimWorkflowID: "ork-idem-0123456789abcdef0123456789abcdef",
		ClaimExecution:  "0190d0a0-0000-7000-8000-000000000002",
		RunID:           "ork-0190d0a0000070008000000000000003",
		BindingState:    ClaimBindingSynced,
		Fingerprint:     strings.Repeat("a", 64),
		Identity: ClaimIdentity{
			OrkflowName:    "nightly",
			OrkflowVersion: "1.0.0",
			OriginKind:     "submit",
			OriginID:       "sch-0123456789abcdef",
			CreatedAt:      claimTestTimePtr(),
		},
		SlotState: ClaimSlotStateActive,
	}
}

func claimValidHead() *ClaimHead {
	return &ClaimHead{
		FormatVersion: ClaimHeadFormatVersion,
		State:         ClaimHeadStateActive,
		Slots:         []ClaimSlot{claimValidSlot()},
	}
}

func claimPoisonedSlot() ClaimSlot {
	s := claimValidSlot()
	s.SlotState = ClaimSlotStatePoisoned
	s.PoisonReason = "terminated"
	at := claimTestTime().Add(time.Minute)
	s.PoisonedAt = &at
	return s
}

func claimLegacyPoisonedSlot() ClaimSlot {
	s := claimPoisonedSlot()
	s.Legacy = true
	s.Token = ""
	s.ClaimWorkflowID = ""
	s.ClaimExecution = ""
	s.RunID = ""
	return s
}

func claimRebindPendingSlot() ClaimSlot {
	s := claimValidSlot()
	s.BindingState = ClaimBindingRebindPending
	s.PreviousRunID = "ork-0190d0a0000070008000000000000001"
	return s
}

func claimMaxSlot(id int) ClaimSlot {
	created := claimTestMaxTime()
	poisoned := claimTestMaxTime()
	return ClaimSlot{
		Slot:            ClaimSlotOwner(claimTestOwnerDigest(id)),
		Token:           strings.Repeat("t", 64),
		ClaimWorkflowID: strings.Repeat("w", 128),
		ClaimExecution:  strings.Repeat("e", 64),
		RunID:           strings.Repeat("r", 64),
		PreviousRunID:   strings.Repeat("p", 64),
		BindingState:    ClaimBindingRebindPending,
		Legacy:          false,
		Fingerprint:     strings.Repeat("f", 64),
		Identity: ClaimIdentity{
			OrkflowName:    strings.Repeat("n", 200),
			OrkflowVersion: strings.Repeat("v", 200),
			OriginKind:     strings.Repeat("k", 64),
			OriginID:       strings.Repeat("i", 128),
			CreatedAt:      &created,
		},
		SlotState:    ClaimSlotStatePoisoned,
		PoisonReason: strings.Repeat("z", 64),
		PoisonedAt:   &poisoned,
	}
}

func claimValidProtocol() *ClaimProtocol {
	at := claimTestTimePtr()
	activated := at.Add(2 * time.Minute)
	return &ClaimProtocol{
		FormatVersion:  ClaimProtocolFormatVersion,
		MinProtocol:    ClaimProtocolMin,
		State:          ClaimProtocolStateActive,
		RoutingEpoch:   3,
		LegacyCensusAt: at,
		ActivatedAt:    &activated,
	}
}

func claimValidReservation() ClaimRoutingReservation {
	return ClaimRoutingReservation{
		Token:                     "0190d0a0-0000-7000-8000-000000000009",
		Operation:                 ClaimRoutingOpPromote,
		TargetBuild:               "build-2026-12-18",
		PriorRoutingFingerprint:   strings.Repeat("1", 64),
		TargetRoutingFingerprint:  strings.Repeat("2", 64),
		PriorRoutingRevision:      7,
		PriorRoutingConflictToken: "conflict-token-7",
		StartedAt:                 claimTestTime(),
	}
}

func TestClaimHead_EncodeDecodeAndDeterminism(t *testing.T) {
	owner := claimTestOwnerDigest(41)
	head := claimValidHead()
	head.RetiredReason = ""
	head.Slots = []ClaimSlot{
		claimValidSlot(),
		func() ClaimSlot {
			s := claimValidSlot()
			s.Slot = ClaimSlotOwner(owner)
			s.Token = "0190d0a0-0000-7000-8000-000000000011"
			s.ClaimWorkflowID = "ork-idem-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			s.ClaimExecution = "0190d0a0-0000-7000-8000-000000000012"
			s.RunID = "ork-0190d0a0000070008000000000000013"
			return s
		}(),
	}
	body, err := EncodeClaimHead(head)
	if err != nil {
		t.Fatalf("EncodeClaimHead: %v", err)
	}
	if len(body) > ClaimHeadMaxBytes {
		t.Fatalf("encoded head is %d bytes, over %d", len(body), ClaimHeadMaxBytes)
	}
	// The input must not be reordered or mutated by encoding.
	if head.Slots[0].Slot != ClaimSlotShared || head.Slots[1].Slot != ClaimSlotOwner(owner) {
		t.Fatalf("EncodeClaimHead reordered its input: %q, %q", head.Slots[0].Slot, head.Slots[1].Slot)
	}
	decoded, err := DecodeClaimHead(body)
	if err != nil {
		t.Fatalf("DecodeClaimHead: %v", err)
	}
	if len(decoded.Slots) != 2 || decoded.Slots[0].Slot != ClaimSlotOwner(owner) || decoded.Slots[1].Slot != ClaimSlotShared {
		t.Fatalf("decoded slots are not sorted by slot: %+v", decoded.Slots)
	}
	if !decoded.Slots[0].Identity.CreatedAt.Equal(claimTestTime()) || decoded.Slots[0].Identity.CreatedAt.Location() != time.UTC {
		t.Fatalf("decoded created_at = %v, want the UTC instant", decoded.Slots[0].Identity.CreatedAt)
	}
	if !reflect.DeepEqual(decoded, NormalizeClaimHead(head)) {
		t.Fatalf("decoded head differs from the normalized one:\n got %+v\nwant %+v", decoded, NormalizeClaimHead(head))
	}

	// Slots in another order, and the same instants in another zone, encode
	// to the same bytes.
	otherZone := time.FixedZone("UTC+2", 2*3600)
	reordered := &ClaimHead{
		FormatVersion: ClaimHeadFormatVersion,
		State:         ClaimHeadStateActive,
		Slots: []ClaimSlot{
			head.Slots[1],
			head.Slots[0],
		},
	}
	for i := range reordered.Slots {
		at := reordered.Slots[i].Identity.CreatedAt.In(otherZone)
		reordered.Slots[i].Identity.CreatedAt = &at
	}
	again, err := EncodeClaimHead(reordered)
	if err != nil {
		t.Fatalf("EncodeClaimHead(reordered): %v", err)
	}
	if !bytes.Equal(body, again) {
		t.Fatalf("the same head encoded differently:\n%s\n%s", body, again)
	}
	// Encoding twice produces identical bytes.
	twice, err := EncodeClaimHead(head)
	if err != nil || !bytes.Equal(body, twice) {
		t.Fatalf("EncodeClaimHead is not deterministic: %v", err)
	}

	// A nil slot list and an empty one are the same document.
	nilSlots := &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: nil}
	emptySlots := &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: []ClaimSlot{}}
	nilBody, err := EncodeClaimHead(nilSlots)
	if err != nil {
		t.Fatalf("EncodeClaimHead(nil slots): %v", err)
	}
	emptyBody, err := EncodeClaimHead(emptySlots)
	if err != nil {
		t.Fatalf("EncodeClaimHead(empty slots): %v", err)
	}
	if !bytes.Equal(nilBody, emptyBody) || !bytes.Contains(nilBody, []byte(`"slots":[]`)) {
		t.Fatalf("nil and empty slots encoded differently: %s / %s", nilBody, emptyBody)
	}
	back, err := DecodeClaimHead(nilBody)
	if err != nil || back.Slots == nil || len(back.Slots) != 0 {
		t.Fatalf("decoded empty head = %+v, %v; want a non-nil empty slot slice", back, err)
	}
}

func TestClaimHead_EncodingShape(t *testing.T) {
	head := claimValidHead()
	body, err := EncodeClaimHead(head)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("encoded head is not JSON: %v", err)
	}
	for _, key := range []string{"format_version", "state", "retired_reason", "slots"} {
		if _, ok := doc[key]; !ok {
			t.Errorf("encoded head lacks %q: %s", key, body)
		}
	}
	slots, ok := doc["slots"].([]any)
	if !ok || len(slots) != 1 {
		t.Fatalf("encoded slots = %#v", doc["slots"])
	}
	slot, ok := slots[0].(map[string]any)
	if !ok {
		t.Fatalf("encoded slot = %#v", slots[0])
	}
	for _, key := range []string{"slot", "token", "claim_workflow_id", "claim_execution", "run_id", "binding_state",
		"legacy", "fingerprint", "identity", "slot_state", "poison_reason", "poisoned_at"} {
		if _, ok := slot[key]; !ok {
			t.Errorf("encoded slot lacks %q: %s", key, body)
		}
	}
	if _, ok := slot["previous_run_id"]; ok {
		t.Errorf("an empty previous_run_id was encoded: %s", body)
	}
	if slot["legacy"] != false {
		t.Errorf("legacy = %v, want false", slot["legacy"])
	}
	if slot["poisoned_at"] != nil {
		t.Errorf("poisoned_at = %v, want null", slot["poisoned_at"])
	}
	identity, ok := slot["identity"].(map[string]any)
	if !ok {
		t.Fatalf("encoded identity = %#v", slot["identity"])
	}
	for _, key := range []string{"orkflow_name", "orkflow_version", "origin_kind", "origin_id", "created_at"} {
		if _, ok := identity[key]; !ok {
			t.Errorf("encoded identity lacks %q: %s", key, body)
		}
	}
	for _, forbidden := range []string{"principal", "input", "snapshot", "raw_key", "key"} {
		if _, ok := doc[forbidden]; ok {
			t.Errorf("encoded head holds %q: %s", forbidden, body)
		}
	}
}

func TestClaimHead_SlotLookupAndOwnerName(t *testing.T) {
	h := claimValidHead()
	if h.Slot(ClaimSlotShared) == nil {
		t.Fatal("Slot(shared) = nil")
	}
	if h.Slot("owner:"+strings.Repeat("0", 64)) != nil {
		t.Fatal("Slot(unknown) = non-nil")
	}
	var nilHead *ClaimHead
	if nilHead.Slot(ClaimSlotShared) != nil {
		t.Fatal("Slot on a nil head = non-nil")
	}
	digest := strings.Repeat("ab", 32)
	if got, want := ClaimSlotOwner(digest), ClaimSlotOwnerPrefix+digest; got != want {
		t.Fatalf("ClaimSlotOwner = %q, want %q", got, want)
	}
	for _, bad := range []string{"", strings.ToUpper(digest), digest[:63], digest + "0", strings.Repeat("g", 64)} {
		if got := ClaimSlotOwner(bad); got != "" {
			t.Errorf("ClaimSlotOwner(%q) = %q, want empty", bad, got)
		}
	}
}

func TestClaimHead_ValidCases(t *testing.T) {
	cases := []struct {
		name string
		head *ClaimHead
	}{
		{"active shared", claimValidHead()},
		{"empty active head", &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive}},
		{"retired with reason", &ClaimHead{
			FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateRetired,
			RetiredReason: "legacy_overlap", Slots: []ClaimSlot{claimLegacyPoisonedSlot()},
		}},
		{"poisoned shared", &ClaimHead{
			FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateRetired,
			RetiredReason: "terminated", Slots: []ClaimSlot{claimPoisonedSlot()},
		}},
		{"legacy poisoned without run or token", &ClaimHead{
			FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive,
			Slots: []ClaimSlot{claimLegacyPoisonedSlot()},
		}},
		{"legacy active slot", func() *ClaimHead {
			h := claimValidHead()
			h.Slots[0].Legacy = true
			return h
		}()},
		{"rebind pending", func() *ClaimHead {
			h := claimValidHead()
			h.Slots[0] = claimRebindPendingSlot()
			return h
		}()},
		{"owner slot", func() *ClaimHead {
			h := claimValidHead()
			s := claimValidSlot()
			s.Slot = ClaimSlotOwner(claimTestOwnerDigest(9))
			h.Slots[0] = s
			return h
		}()},
		{"legacy overlap dual slots", &ClaimHead{
			FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateRetired,
			RetiredReason: "legacy_overlap",
			Slots: []ClaimSlot{
				claimLegacyPoisonedSlot(),
				func() ClaimSlot {
					s := claimLegacyPoisonedSlot()
					s.Slot = ClaimSlotOwner(claimTestOwnerDigest(8))
					return s
				}(),
			},
		}},
		{"128 owner slots", func() *ClaimHead {
			slots := make([]ClaimSlot, ClaimHeadMaxSlots)
			for i := range slots {
				s := claimValidSlot()
				s.Slot = ClaimSlotOwner(claimTestOwnerDigest(i + 1))
				slots[i] = s
			}
			return &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: slots}
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateClaimHead(tc.head); err != nil {
				t.Fatalf("ValidateClaimHead: %v", err)
			}
			body, err := EncodeClaimHead(tc.head)
			if err != nil {
				t.Fatalf("EncodeClaimHead: %v", err)
			}
			if len(body) > ClaimHeadMaxBytes {
				t.Fatalf("encoded %d bytes, over %d", len(body), ClaimHeadMaxBytes)
			}
			if _, err := DecodeClaimHead(body); err != nil {
				t.Fatalf("DecodeClaimHead: %v", err)
			}
		})
	}
}

func TestClaimHead_ValidationRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ClaimHead)
	}{
		{"wrong format version", func(h *ClaimHead) { h.FormatVersion = 2 }},
		{"zero format version", func(h *ClaimHead) { h.FormatVersion = 0 }},
		{"empty state", func(h *ClaimHead) { h.State = "" }},
		{"unknown state", func(h *ClaimHead) { h.State = "paused" }},
		{"retired without reason", func(h *ClaimHead) { h.State = ClaimHeadStateRetired }},
		{"active with reason", func(h *ClaimHead) { h.RetiredReason = "terminated" }},
		{"retired reason too long", func(h *ClaimHead) {
			h.State = ClaimHeadStateRetired
			h.RetiredReason = strings.Repeat("r", 65)
		}},
		{"retired reason not plain text", func(h *ClaimHead) {
			h.State = ClaimHeadStateRetired
			h.RetiredReason = "bad\nreason"
		}},
		{"129 slots", func(h *ClaimHead) {
			slots := make([]ClaimSlot, ClaimHeadMaxSlots+1)
			for i := range slots {
				s := claimValidSlot()
				s.Slot = ClaimSlotOwner(claimTestOwnerDigest(i + 1))
				slots[i] = s
			}
			h.Slots = slots
		}},
		{"duplicate slot", func(h *ClaimHead) {
			s := claimValidSlot()
			s.Token = "0190d0a0-0000-7000-8000-000000000022"
			h.Slots = append(h.Slots, s)
		}},
		{"invalid slot name", func(h *ClaimHead) { h.Slots[0].Slot = "sharedx" }},
		{"owner slot short digest", func(h *ClaimHead) { h.Slots[0].Slot = ClaimSlotOwnerPrefix + strings.Repeat("a", 63) }},
		{"owner slot uppercase digest", func(h *ClaimHead) {
			h.Slots[0].Slot = ClaimSlotOwnerPrefix + strings.Repeat("A", 64)
		}},
		{"owner slot non hex", func(h *ClaimHead) {
			h.Slots[0].Slot = ClaimSlotOwnerPrefix + strings.Repeat("g", 64)
		}},
		{"owner slot prefix only", func(h *ClaimHead) { h.Slots[0].Slot = ClaimSlotOwnerPrefix }},
		{"empty token", func(h *ClaimHead) { h.Slots[0].Token = "" }},
		{"token too long", func(h *ClaimHead) { h.Slots[0].Token = strings.Repeat("t", 65) }},
		{"token not plain text", func(h *ClaimHead) { h.Slots[0].Token = "bad token\x00" }},
		{"empty workflow id", func(h *ClaimHead) { h.Slots[0].ClaimWorkflowID = "" }},
		{"workflow id too long", func(h *ClaimHead) { h.Slots[0].ClaimWorkflowID = strings.Repeat("w", 129) }},
		{"empty execution", func(h *ClaimHead) { h.Slots[0].ClaimExecution = "" }},
		{"execution too long", func(h *ClaimHead) { h.Slots[0].ClaimExecution = strings.Repeat("e", 65) }},
		{"empty run id", func(h *ClaimHead) { h.Slots[0].RunID = "" }},
		{"run id too long", func(h *ClaimHead) { h.Slots[0].RunID = strings.Repeat("r", 65) }},
		{"previous run id too long", func(h *ClaimHead) {
			h.Slots[0].BindingState = ClaimBindingRebindPending
			h.Slots[0].PreviousRunID = strings.Repeat("p", 65)
		}},
		{"unknown binding state", func(h *ClaimHead) { h.Slots[0].BindingState = "pending" }},
		{"rebind pending without previous run", func(h *ClaimHead) {
			h.Slots[0].BindingState = ClaimBindingRebindPending
		}},
		{"fingerprint too long", func(h *ClaimHead) { h.Slots[0].Fingerprint = strings.Repeat("f", 65) }},
		{"orkflow name too long", func(h *ClaimHead) { h.Slots[0].Identity.OrkflowName = strings.Repeat("n", 201) }},
		{"orkflow version too long", func(h *ClaimHead) {
			h.Slots[0].Identity.OrkflowVersion = strings.Repeat("v", 201)
		}},
		{"origin kind too long", func(h *ClaimHead) { h.Slots[0].Identity.OriginKind = strings.Repeat("k", 65) }},
		{"origin id too long", func(h *ClaimHead) { h.Slots[0].Identity.OriginID = strings.Repeat("i", 129) }},
		{"identity text not plain text", func(h *ClaimHead) { h.Slots[0].Identity.OriginID = "origin<>&" }},
		{"identity invalid utf8", func(h *ClaimHead) { h.Slots[0].Identity.OrkflowName = string([]byte{0xff, 0xfe}) }},
		{"identity created_at zero", func(h *ClaimHead) {
			zero := time.Time{}
			h.Slots[0].Identity.CreatedAt = &zero
		}},
		{"unknown slot state", func(h *ClaimHead) { h.Slots[0].SlotState = "retired" }},
		{"active slot with poison reason", func(h *ClaimHead) { h.Slots[0].PoisonReason = "terminated" }},
		{"active slot with poisoned_at", func(h *ClaimHead) { h.Slots[0].PoisonedAt = claimTestTimePtr() }},
		{"poisoned slot without reason", func(h *ClaimHead) {
			s := claimPoisonedSlot()
			s.PoisonReason = ""
			h.Slots[0] = s
		}},
		{"poisoned slot with empty reason", func(h *ClaimHead) {
			h.Slots[0] = claimPoisonedSlot()
			h.Slots[0].PoisonReason = ""
			h.Slots[0].PoisonedAt = claimTestTimePtr()
		}},
		{"poisoned slot without poisoned_at", func(h *ClaimHead) {
			s := claimPoisonedSlot()
			s.PoisonedAt = nil
			h.Slots[0] = s
		}},
		{"poisoned slot with zero poisoned_at", func(h *ClaimHead) {
			zero := time.Time{}
			s := claimPoisonedSlot()
			s.PoisonedAt = &zero
			h.Slots[0] = s
		}},
		{"poison reason too long", func(h *ClaimHead) {
			s := claimPoisonedSlot()
			s.PoisonReason = strings.Repeat("z", 65)
			h.Slots[0] = s
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := claimValidHead()
			tc.mutate(h)
			err := ValidateClaimHead(h)
			if err == nil {
				t.Fatal("ValidateClaimHead accepted an invalid head")
			}
			if _, err := EncodeClaimHead(h); !errors.Is(err, ErrClaimHeadInvalid) {
				t.Fatalf("EncodeClaimHead = %v, want ErrClaimHeadInvalid", err)
			}
		})
	}
	t.Run("nil head", func(t *testing.T) {
		if err := ValidateClaimHead(nil); err == nil {
			t.Fatal("ValidateClaimHead(nil) = nil")
		}
		if _, err := EncodeClaimHead(nil); !errors.Is(err, ErrClaimHeadInvalid) {
			t.Fatalf("EncodeClaimHead(nil) = %v, want ErrClaimHeadInvalid", err)
		}
	})
}

func TestClaimHead_DecodeRejects(t *testing.T) {
	valid, err := EncodeClaimHead(claimValidHead())
	if err != nil {
		t.Fatal(err)
	}
	withUnknownTop := `{"format_version":1,"state":"active","retired_reason":"","slots":[],"extra":1}`
	withUnknownSlot := strings.Replace(string(valid), `"binding_state":"synced"`, `"binding_state":"synced","extra":1`, 1)
	withUnknownIdentity := strings.Replace(string(valid), `"origin_kind":"submit"`, `"origin_kind":"submit","extra":1`, 1)
	duplicateKey := `{"format_version":1,"format_version":1,"state":"active","retired_reason":"","slots":[]}`
	duplicateSlot := strings.Replace(string(valid), `"run_id":"ork-0190d0a0000070008000000000000003"`, `"run_id":"ork-0190d0a0000070008000000000000003","run_id":"ork-x"`, 1)
	overDepth := `{"format_version":1,"state":"active","retired_reason":"","slots":` + strings.Repeat("[", 20) + `]` + strings.Repeat("]", 20) + `}`
	cases := []struct {
		name string
		body []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"not json", []byte("not json")},
		{"json null", []byte("null")},
		{"json array", []byte("[]")},
		{"empty object", []byte("{}")},
		{"trailing garbage", append(append([]byte{}, valid...), " garbage"...)},
		{"unknown top level field", []byte(withUnknownTop)},
		{"unknown slot field", []byte(withUnknownSlot)},
		{"unknown identity field", []byte(withUnknownIdentity)},
		{"duplicate object key", []byte(duplicateKey)},
		{"duplicate slot member", []byte(duplicateSlot)},
		{"over-depth JSON", []byte(overDepth)},
		{"unknown state", []byte(`{"format_version":1,"state":"paused","retired_reason":"","slots":[]}`)},
		{"duplicate slot names", []byte(`{"format_version":1,"state":"active","retired_reason":"","slots":[` +
			`{"slot":"shared","token":"t","claim_workflow_id":"w","claim_execution":"e","run_id":"r","binding_state":"synced","fingerprint":"f","identity":{"orkflow_name":"n","orkflow_version":"v","origin_kind":"k","origin_id":"i","created_at":null},"slot_state":"active","poison_reason":"","poisoned_at":null},` +
			`{"slot":"shared","token":"t2","claim_workflow_id":"w","claim_execution":"e","run_id":"r","binding_state":"synced","fingerprint":"f","identity":{"orkflow_name":"n","orkflow_version":"v","origin_kind":"k","origin_id":"i","created_at":null},"slot_state":"active","poison_reason":"","poisoned_at":null}]}`)},
		{"oversize", append(bytes.Clone(valid), bytes.Repeat([]byte(" "), ClaimHeadMaxBytes-len(valid)+1)...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			head, err := DecodeClaimHead(tc.body)
			if err == nil {
				t.Fatalf("DecodeClaimHead accepted %q as %+v", tc.body, head)
			}
			if !errors.Is(err, ErrClaimHeadUnreadable) {
				t.Fatalf("DecodeClaimHead error = %v, want ErrClaimHeadUnreadable", err)
			}
			if head != nil {
				t.Fatalf("DecodeClaimHead returned a head with an error: %+v", head)
			}
		})
	}
}

func TestClaimHead_DecodeAcceptsUnsortedSlotsAndSorts(t *testing.T) {
	owner := claimTestOwnerDigest(77)
	body := []byte(`{"format_version":1,"state":"active","retired_reason":"","slots":[` +
		`{"slot":"shared","token":"t1","claim_workflow_id":"w1","claim_execution":"e1","run_id":"r1","binding_state":"synced","fingerprint":"f1","identity":{"orkflow_name":"n","orkflow_version":"v","origin_kind":"k","origin_id":"i","created_at":null},"slot_state":"active","poison_reason":"","poisoned_at":null},` +
		`{"slot":"owner:` + owner + `","token":"t2","claim_workflow_id":"w2","claim_execution":"e2","run_id":"r2","binding_state":"synced","fingerprint":"f2","identity":{"orkflow_name":"n","orkflow_version":"v","origin_kind":"k","origin_id":"i","created_at":null},"slot_state":"active","poison_reason":"","poisoned_at":null}]}`)
	head, err := DecodeClaimHead(body)
	if err != nil {
		t.Fatalf("DecodeClaimHead: %v", err)
	}
	if len(head.Slots) != 2 || head.Slots[0].Slot != ClaimSlotOwner(owner) || head.Slots[1].Slot != ClaimSlotShared {
		t.Fatalf("slots = %+v; want sorted owner then shared", head.Slots)
	}
}

func TestClaimHead_MaxSlotsFitAndBounds(t *testing.T) {
	if ClaimHeadMaxPendingStarts != 32 {
		t.Fatalf("ClaimHeadMaxPendingStarts = %d, want 32", ClaimHeadMaxPendingStarts)
	}
	if ClaimHeadMaxSlots != 128 {
		t.Fatalf("ClaimHeadMaxSlots = %d, want 128", ClaimHeadMaxSlots)
	}
	slots := make([]ClaimSlot, ClaimHeadMaxSlots)
	for i := range slots {
		slots[i] = claimMaxSlot(i + 1)
	}
	head := &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: slots}
	body, err := EncodeClaimHead(head)
	if err != nil {
		t.Fatalf("a head at the maximum slot metadata did not encode: %v", err)
	}
	if len(body) > ClaimHeadMaxBytes {
		t.Fatalf("the maximum 128-slot head is %d bytes, over %d", len(body), ClaimHeadMaxBytes)
	}
	t.Logf("max 128-slot head encoded = %d bytes (bound %d)", len(body), ClaimHeadMaxBytes)
	decoded, err := DecodeClaimHead(body)
	if err != nil {
		t.Fatalf("the maximum 128-slot head did not decode: %v", err)
	}
	if len(decoded.Slots) != ClaimHeadMaxSlots {
		t.Fatalf("decoded %d slots, want %d", len(decoded.Slots), ClaimHeadMaxSlots)
	}
	// 129 distinct slots are refused.
	over := &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive,
		Slots: append(append([]ClaimSlot{}, slots...), claimMaxSlot(ClaimHeadMaxSlots+1))}
	if _, err := EncodeClaimHead(over); !errors.Is(err, ErrClaimHeadInvalid) {
		t.Fatalf("129 slots encoded with %v, want ErrClaimHeadInvalid", err)
	}

	// Exactly ClaimHeadMaxBytes is accepted when it is valid JSON; one byte
	// more is refused before decoding.
	padded := append(bytes.Clone(body), bytes.Repeat([]byte(" "), ClaimHeadMaxBytes-len(body))...)
	if len(padded) != ClaimHeadMaxBytes {
		t.Fatalf("padded body is %d bytes", len(padded))
	}
	if _, err := DecodeClaimHead(padded); err != nil {
		t.Fatalf("a body of exactly %d bytes was refused: %v", ClaimHeadMaxBytes, err)
	}
	if _, err := DecodeClaimHead(append(bytes.Clone(padded), ' ')); !errors.Is(err, ErrClaimHeadUnreadable) {
		t.Fatalf("a body of %d bytes = %v, want ErrClaimHeadUnreadable", ClaimHeadMaxBytes+1, err)
	}
}

func TestClaimHead_NoRawMaterialInEncodedBytes(t *testing.T) {
	rawKey := "tenant-a/order-123/private-key-material"
	sum := sha256.Sum256([]byte(rawKey))
	slot := claimValidSlot()
	slot.Slot = ClaimSlotOwner(hex.EncodeToString(sum[:]))
	slot.Fingerprint = strings.Repeat("9", 64)
	head := &ClaimHead{FormatVersion: ClaimHeadFormatVersion, State: ClaimHeadStateActive, Slots: []ClaimSlot{slot}}
	body, err := EncodeClaimHead(head)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(body, []byte(rawKey)) {
		t.Fatalf("encoded head contains the raw key: %s", body)
	}
	if !bytes.Contains(body, []byte("owner:"+hex.EncodeToString(sum[:]))) {
		t.Fatalf("encoded head lacks the owner digest slot: %s", body)
	}
	// Every key in the JSON document is one of the schema's own names.
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{"format_version": true, "state": true, "retired_reason": true, "slots": true}
	for key := range doc {
		if !allowed[key] {
			t.Errorf("unexpected head field %q", key)
		}
	}
	if _, ok := doc["slots"].([]any); !ok {
		t.Fatalf("slots = %#v", doc["slots"])
	}
}

func TestClaimHeadKeys_AndDigests(t *testing.T) {
	deployment, temporalNS, namespaceID := "deployment-alpha", "temporal-beta", "ns_0123456789abcdef"
	rawKey := "customer-visible-key"
	shared := "payments/" + rawKey
	wantSum := sha256.Sum256([]byte(deployment + "\x1f" + temporalNS + "\x1f" + namespaceID + "\x1f" + shared))
	wantDigest := hex.EncodeToString(wantSum[:])
	gotDigest, err := ClaimHeadDigest(deployment, temporalNS, namespaceID, shared)
	if err != nil {
		t.Fatal(err)
	}
	if gotDigest != wantDigest || len(gotDigest) != 64 || strings.ToLower(gotDigest) != gotDigest {
		t.Fatalf("ClaimHeadDigest = %q, want %q", gotDigest, wantDigest)
	}
	key, err := ClaimHeadKey(deployment, temporalNS, namespaceID, shared)
	if err != nil {
		t.Fatal(err)
	}
	wantKey := IdempotencyPrefix + "/keys/" + wantDigest + ".json"
	if key != wantKey {
		t.Fatalf("ClaimHeadKey = %q, want %q", key, wantKey)
	}
	for _, raw := range []string{deployment, temporalNS, namespaceID, rawKey, "payments"} {
		if strings.Contains(key, raw) {
			t.Errorf("claim head key %q contains raw component %q", key, raw)
		}
	}
	if ClaimHeadPathPrefix() != IdempotencyPrefix+"/keys" {
		t.Fatalf("ClaimHeadPathPrefix = %q", ClaimHeadPathPrefix())
	}
	back, err := ClaimHeadKeyFromDigest(gotDigest)
	if err != nil || back != key {
		t.Fatalf("ClaimHeadKeyFromDigest = %q, %v; want %q", back, err, key)
	}
	for _, bad := range []string{"", strings.ToUpper(gotDigest), gotDigest[:63], gotDigest + "0", strings.Repeat("z", 64)} {
		if k, err := ClaimHeadKeyFromDigest(bad); err == nil || k != "" {
			t.Errorf("ClaimHeadKeyFromDigest(%q) = %q, %v; want an error", bad, k, err)
		}
	}

	// Different separations of the same text are different digests.
	a, err := ClaimHeadDigest("ab", "c", "d", "e")
	if err != nil {
		t.Fatal(err)
	}
	b, err := ClaimHeadDigest("a", "bc", "d", "e")
	if err != nil || a == b {
		t.Fatalf("separator ambiguity: %q and %q, %v", a, b, err)
	}

	for name, args := range map[string][4]string{
		"empty deployment": {"", temporalNS, namespaceID, shared},
		"empty temporal":   {deployment, "", namespaceID, shared},
		"empty namespace":  {deployment, temporalNS, "", shared},
		"empty coordinate": {deployment, temporalNS, namespaceID, ""},
	} {
		t.Run(name, func(t *testing.T) {
			d, err := ClaimHeadDigest(args[0], args[1], args[2], args[3])
			if err == nil || d != "" {
				t.Fatalf("ClaimHeadDigest = %q, %v; want an error", d, err)
			}
			k, err := ClaimHeadKey(args[0], args[1], args[2], args[3])
			if err == nil || k != "" {
				t.Fatalf("ClaimHeadKey = %q, %v; want an error", k, err)
			}
		})
	}
	protoSum := sha256.Sum256([]byte(deployment + "\x1f" + temporalNS))
	wantProtoDigest := hex.EncodeToString(protoSum[:])
	gotProtoDigest, err := ClaimProtocolDigest(deployment, temporalNS)
	if err != nil || gotProtoDigest != wantProtoDigest {
		t.Fatalf("ClaimProtocolDigest = %q, %v; want %q", gotProtoDigest, err, wantProtoDigest)
	}
	protoKey, err := ClaimProtocolKey(deployment, temporalNS)
	if err != nil {
		t.Fatal(err)
	}
	if want := IdempotencyPrefix + "/" + wantProtoDigest + "/protocol.json"; protoKey != want {
		t.Fatalf("ClaimProtocolKey = %q, want %q", protoKey, want)
	}
	for _, raw := range []string{deployment, temporalNS} {
		if strings.Contains(protoKey, raw) {
			t.Errorf("claim protocol key %q contains raw component %q", protoKey, raw)
		}
	}
	for name, args := range map[string][2]string{
		"empty deployment": {"", temporalNS},
		"empty temporal":   {deployment, ""},
	} {
		t.Run("protocol "+name, func(t *testing.T) {
			if _, err := ClaimProtocolDigest(args[0], args[1]); err == nil {
				t.Fatal("ClaimProtocolDigest accepted an invalid component")
			}
			if _, err := ClaimProtocolKey(args[0], args[1]); err == nil {
				t.Fatal("ClaimProtocolKey accepted an invalid component")
			}
		})
	}
}

func TestClaimProtocol_EncodeDecodeAndShape(t *testing.T) {
	p := claimValidProtocol()
	body, err := EncodeClaimProtocol(p)
	if err != nil {
		t.Fatalf("EncodeClaimProtocol: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("encoded protocol is not JSON: %v", err)
	}
	for _, key := range []string{"format_version", "min_protocol", "state", "routing_epoch", "routing_reservation", "legacy_census_at", "activated_at"} {
		if _, ok := doc[key]; !ok {
			t.Errorf("encoded protocol lacks %q: %s", key, body)
		}
	}
	if doc["routing_reservation"] != nil {
		t.Errorf("routing_reservation = %v, want null", doc["routing_reservation"])
	}
	decoded, err := DecodeClaimProtocol(body)
	if err != nil {
		t.Fatalf("DecodeClaimProtocol: %v", err)
	}
	if !reflect.DeepEqual(decoded, NormalizeClaimProtocol(p)) {
		t.Fatalf("decoded protocol differs:\n got %+v\nwant %+v", decoded, NormalizeClaimProtocol(p))
	}
	if !decoded.ActivatedAt.Equal(*p.ActivatedAt) || decoded.ActivatedAt.Location() != time.UTC {
		t.Fatalf("activated_at = %v, want UTC instant", decoded.ActivatedAt)
	}

	withRes := claimValidProtocol()
	res := claimValidReservation()
	target := time.FixedZone("UTC+5", 5*3600)
	res.StartedAt = res.StartedAt.In(target)
	withRes.RoutingReservation = &res
	bodyRes, err := EncodeClaimProtocol(withRes)
	if err != nil {
		t.Fatalf("EncodeClaimProtocol(reservation): %v", err)
	}
	var docRes map[string]any
	if err := json.Unmarshal(bodyRes, &docRes); err != nil {
		t.Fatal(err)
	}
	reservation, ok := docRes["routing_reservation"].(map[string]any)
	if !ok {
		t.Fatalf("routing_reservation = %#v", docRes["routing_reservation"])
	}
	for _, key := range []string{"token", "operation", "target_build", "prior_routing_fingerprint", "target_routing_fingerprint",
		"prior_routing_revision", "prior_routing_conflict_token", "started_at"} {
		if _, ok := reservation[key]; !ok {
			t.Errorf("encoded reservation lacks %q: %s", key, bodyRes)
		}
	}
	decodedRes, err := DecodeClaimProtocol(bodyRes)
	if err != nil {
		t.Fatalf("DecodeClaimProtocol(reservation): %v", err)
	}
	if decodedRes.RoutingReservation == nil || decodedRes.RoutingReservation.Operation != ClaimRoutingOpPromote ||
		!decodedRes.RoutingReservation.StartedAt.Equal(claimTestTime()) || decodedRes.RoutingReservation.StartedAt.Location() != time.UTC {
		t.Fatalf("decoded reservation = %+v", decodedRes.RoutingReservation)
	}
	normalized := withRes.RoutingReservation.StartedAt.UTC()
	if !normalized.Equal(claimTestTime()) {
		t.Fatalf("normalized started_at = %v", normalized)
	}
	// Determinism: the same instant in UTC produces the same bytes.
	utcRes := claimValidProtocol()
	utc := claimValidReservation()
	utcRes.RoutingReservation = &utc
	bodyUTC, err := EncodeClaimProtocol(utcRes)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bodyRes, bodyUTC) {
		t.Fatalf("the same reservation encoded differently:\n%s\n%s", bodyRes, bodyUTC)
	}
}

func TestClaimProtocol_ValidationRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ClaimProtocol)
	}{
		{"wrong format version", func(p *ClaimProtocol) { p.FormatVersion = 2 }},
		{"wrong min protocol", func(p *ClaimProtocol) { p.MinProtocol = "claim-head-2" }},
		{"empty min protocol", func(p *ClaimProtocol) { p.MinProtocol = "" }},
		{"unknown state", func(p *ClaimProtocol) { p.State = "paused" }},
		{"negative routing epoch", func(p *ClaimProtocol) { p.RoutingEpoch = -1 }},
		{"zero legacy census at", func(p *ClaimProtocol) { z := time.Time{}; p.LegacyCensusAt = &z }},
		{"zero activated at", func(p *ClaimProtocol) { z := time.Time{}; p.ActivatedAt = &z }},
		{"reservation empty token", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.Token = ""
			p.RoutingReservation = &r
		}},
		{"reservation empty operation", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.Operation = ""
			p.RoutingReservation = &r
		}},
		{"reservation empty target build", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.TargetBuild = ""
			p.RoutingReservation = &r
		}},
		{"reservation empty prior fingerprint", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.PriorRoutingFingerprint = ""
			p.RoutingReservation = &r
		}},
		{"reservation empty target fingerprint", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.TargetRoutingFingerprint = ""
			p.RoutingReservation = &r
		}},
		{"reservation negative revision", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.PriorRoutingRevision = -1
			p.RoutingReservation = &r
		}},
		{"reservation revision zero without conflict token", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.PriorRoutingRevision = 0
			r.PriorRoutingConflictToken = ""
			p.RoutingReservation = &r
		}},
		{"reservation zero started at", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.StartedAt = time.Time{}
			p.RoutingReservation = &r
		}},
		{"reservation field too long", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.Token = strings.Repeat("t", 1025)
			p.RoutingReservation = &r
		}},
		{"reservation invalid utf8", func(p *ClaimProtocol) {
			r := claimValidReservation()
			r.TargetBuild = string([]byte{0xff})
			p.RoutingReservation = &r
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := claimValidProtocol()
			tc.mutate(p)
			if err := ValidateClaimProtocol(p); err == nil {
				t.Fatal("ValidateClaimProtocol accepted an invalid protocol")
			}
			if _, err := EncodeClaimProtocol(p); !errors.Is(err, ErrClaimProtocolInvalid) {
				t.Fatalf("EncodeClaimProtocol = %v, want ErrClaimProtocolInvalid", err)
			}
		})
	}
	for _, state := range []string{ClaimProtocolStatePreProtocol, ClaimProtocolStateActivating, ClaimProtocolStateActive} {
		p := claimValidProtocol()
		p.State = state
		if err := ValidateClaimProtocol(p); err != nil {
			t.Errorf("state %q: %v", state, err)
		}
	}
	// Arbitrary nonempty operation names are allowed.
	p := claimValidProtocol()
	r := claimValidReservation()
	r.Operation = "operator_custom-operation.v2"
	p.RoutingReservation = &r
	if err := ValidateClaimProtocol(p); err != nil {
		t.Fatalf("an arbitrary operation name was refused: %v", err)
	}
	// A zero revision with an opaque conflict token is valid; a positive
	// revision may omit the opaque token.
	r = claimValidReservation()
	r.PriorRoutingRevision = 0
	p.RoutingReservation = &r
	if err := ValidateClaimProtocol(p); err != nil {
		t.Fatalf("revision 0 with conflict token: %v", err)
	}
	r = claimValidReservation()
	r.PriorRoutingRevision = 4
	r.PriorRoutingConflictToken = ""
	p.RoutingReservation = &r
	if err := ValidateClaimProtocol(p); err != nil {
		t.Fatalf("revision 4 without conflict token: %v", err)
	}
}

func TestClaimProtocol_DecodeRejects(t *testing.T) {
	valid, err := EncodeClaimProtocol(claimValidProtocol())
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		body []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"not json", []byte("not json")},
		{"json null", []byte("null")},
		{"json array", []byte("[]")},
		{"empty object", []byte("{}")},
		{"trailing garbage", append(append([]byte{}, valid...), " x"...)},
		{"unknown field", []byte(`{"format_version":1,"min_protocol":"claim-head-1","state":"active","routing_epoch":0,"routing_reservation":null,"legacy_census_at":null,"activated_at":null,"extra":1}`)},
		{"unknown reservation field", []byte(`{"format_version":1,"min_protocol":"claim-head-1","state":"active","routing_epoch":0,"routing_reservation":{"token":"t","operation":"activation","target_build":"b","prior_routing_fingerprint":"p","target_routing_fingerprint":"q","prior_routing_revision":1,"prior_routing_conflict_token":"c","started_at":"2026-12-18T10:00:00Z","extra":1},"legacy_census_at":null,"activated_at":null}`)},
		{"duplicate key", []byte(`{"format_version":1,"format_version":1,"min_protocol":"claim-head-1","state":"active","routing_epoch":0,"routing_reservation":null,"legacy_census_at":null,"activated_at":null}`)},
		{"over-depth", []byte(`{"format_version":1,"min_protocol":"claim-head-1","state":"active","routing_epoch":0,"routing_reservation":` + strings.Repeat("[", 20) + strings.Repeat("]", 20) + `,"legacy_census_at":null,"activated_at":null}`)},
		{"oversize", append(bytes.Clone(valid), bytes.Repeat([]byte(" "), ClaimProtocolMaxBytes-len(valid)+1)...)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := DecodeClaimProtocol(tc.body)
			if err == nil {
				t.Fatalf("DecodeClaimProtocol accepted %q as %+v", tc.body, p)
			}
			if !errors.Is(err, ErrClaimProtocolUnreadable) {
				t.Fatalf("error = %v, want ErrClaimProtocolUnreadable", err)
			}
			if p != nil {
				t.Fatalf("DecodeClaimProtocol returned a protocol with an error: %+v", p)
			}
		})
	}
	// Exactly ClaimProtocolMaxBytes is accepted; one byte more is refused.
	padded := append(bytes.Clone(valid), bytes.Repeat([]byte(" "), ClaimProtocolMaxBytes-len(valid))...)
	if _, err := DecodeClaimProtocol(padded); err != nil {
		t.Fatalf("a protocol of exactly %d bytes was refused: %v", ClaimProtocolMaxBytes, err)
	}
	if _, err := DecodeClaimProtocol(append(bytes.Clone(padded), ' ')); !errors.Is(err, ErrClaimProtocolUnreadable) {
		t.Fatalf("oversize protocol error = %v", err)
	}
	if err := ValidateClaimProtocol(nil); err == nil {
		t.Fatal("ValidateClaimProtocol(nil) = nil")
	}
}

func TestClaimHeadStore_MemoryCAS(t *testing.T) {
	ctx := context.Background()
	cas := NewMemoryCAS()
	store := NewClaimHeadStoreOn(cas)
	deployment, temporalNS, namespaceID, shared := "dep", "tns", "ns_default", "default/key"
	key, err := ClaimHeadKey(deployment, temporalNS, namespaceID, shared)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.Location(key); !strings.HasPrefix(got, "memory:") || !strings.HasSuffix(got, key) {
		t.Fatalf("Location = %q", got)
	}
	if head, etag, err := store.GetHead(ctx, key); !errors.Is(err, ErrNotFound) || head != nil || etag != "" {
		t.Fatalf("missing GetHead = %+v, %q, %v; want ErrNotFound", head, etag, err)
	}

	h := claimValidHead()
	etag, err := store.PutHead(ctx, key, h, PutConditions{IfAbsent: true})
	if err != nil || etag == "" {
		t.Fatalf("PutHead IfAbsent = %q, %v", etag, err)
	}
	if _, err := store.PutHead(ctx, key, h, PutConditions{IfAbsent: true}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("second PutHead IfAbsent = %v, want ErrPreconditionFailed", err)
	}
	got, gotETag, err := store.GetHead(ctx, key)
	if err != nil || gotETag != etag || !reflect.DeepEqual(got, NormalizeClaimHead(h)) {
		t.Fatalf("GetHead = %+v, %q, %v; want %+v at %q", got, gotETag, err, NormalizeClaimHead(h), etag)
	}
	updated := claimValidHead()
	updated.State = ClaimHeadStateRetired
	updated.RetiredReason = "legacy_overlap"
	newETag, err := store.PutHead(ctx, key, updated, PutConditions{IfMatch: etag})
	if err != nil || newETag == "" || newETag == etag {
		t.Fatalf("CAS PutHead = %q, %v", newETag, err)
	}
	if _, err := store.PutHead(ctx, key, h, PutConditions{IfMatch: etag}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale CAS = %v, want ErrPreconditionFailed", err)
	}
	got, _, err = store.GetHead(ctx, key)
	if err != nil || got.State != ClaimHeadStateRetired || got.RetiredReason != "legacy_overlap" {
		t.Fatalf("head after stale CAS = %+v, %v", got, err)
	}

	// Corrupt bytes fail closed, carry the etag read, and are not touched or
	// treated as absent.
	corruptKey, err := ClaimHeadKey(deployment, temporalNS, namespaceID, "other")
	if err != nil {
		t.Fatal(err)
	}
	rawCorrupt := []byte(`{"format_version":1,"state":"bogus","slots":[]}`)
	cas.PutRaw(corruptKey, rawCorrupt)
	head, corruptETag, err := store.GetHead(ctx, corruptKey)
	if !errors.Is(err, ErrClaimHeadUnreadable) || head != nil || corruptETag == "" {
		t.Fatalf("corrupt GetHead = %+v, %q, %v; want ErrClaimHeadUnreadable with etag", head, corruptETag, err)
	}
	if now, _ := cas.Raw(corruptKey); !bytes.Equal(now, rawCorrupt) {
		t.Fatal("GetHead rewrote a corrupt head")
	}
	if _, err := store.PutHead(ctx, corruptKey, h, PutConditions{IfAbsent: true}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("PutHead IfAbsent over corrupt = %v, want ErrPreconditionFailed", err)
	}
	// An over-bound raw object is unreadable too.
	oversizeKey, _ := ClaimHeadKey(deployment, temporalNS, namespaceID, "oversize")
	validBody, _ := EncodeClaimHead(h)
	cas.PutRaw(oversizeKey, append(validBody, bytes.Repeat([]byte(" "), ClaimHeadMaxBytes-len(validBody)+1)...))
	if _, _, err := store.GetHead(ctx, oversizeKey); !errors.Is(err, ErrClaimHeadUnreadable) {
		t.Fatalf("over-bound GetHead = %v, want ErrClaimHeadUnreadable", err)
	}

	// Encoding errors are surfaced and store nothing.
	invalidKey, _ := ClaimHeadKey(deployment, temporalNS, namespaceID, "invalid")
	bad := claimValidHead()
	bad.State = "bogus"
	if _, err := store.PutHead(ctx, invalidKey, bad, PutConditions{IfAbsent: true}); !errors.Is(err, ErrClaimHeadInvalid) {
		t.Fatalf("PutHead invalid = %v, want ErrClaimHeadInvalid", err)
	}
	if _, ok := cas.Raw(invalidKey); ok {
		t.Fatal("PutHead stored a head that failed validation")
	}

	// Key shape is held: a head key is not a protocol key and vice versa, and
	// malformed keys are refused without echoing them.
	protoKey, err := ClaimProtocolKey(deployment, temporalNS)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.GetHead(ctx, protoKey); err == nil {
		t.Fatal("GetHead accepted a protocol key")
	}
	if _, err := store.PutHead(ctx, protoKey, h, PutConditions{IfAbsent: true}); err == nil {
		t.Fatal("PutHead accepted a protocol key")
	}
	rawKeyLiteral := "metadata/idempotency/keys/not-a-digest.json"
	if _, _, err := store.GetHead(ctx, rawKeyLiteral); err == nil || strings.Contains(err.Error(), rawKeyLiteral) {
		t.Fatalf("GetHead on a malformed key = %v; want an error that does not echo the key", err)
	}
	if _, _, err := store.GetProtocol(ctx, key); err == nil {
		t.Fatal("GetProtocol accepted a head key")
	}

	// Protocol create/CAS/read.
	p := claimValidProtocol()
	if proto, etag, err := store.GetProtocol(ctx, protoKey); !errors.Is(err, ErrNotFound) || proto != nil || etag != "" {
		t.Fatalf("missing GetProtocol = %+v, %q, %v", proto, etag, err)
	}
	protoETag, err := store.PutProtocol(ctx, protoKey, p, PutConditions{IfAbsent: true})
	if err != nil || protoETag == "" {
		t.Fatalf("PutProtocol IfAbsent = %q, %v", protoETag, err)
	}
	if _, err := store.PutProtocol(ctx, protoKey, p, PutConditions{IfAbsent: true}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("second PutProtocol IfAbsent = %v", err)
	}
	gotP, gotProtoETag, err := store.GetProtocol(ctx, protoKey)
	if err != nil || gotProtoETag != protoETag || !reflect.DeepEqual(gotP, NormalizeClaimProtocol(p)) {
		t.Fatalf("GetProtocol = %+v, %q, %v", gotP, gotProtoETag, err)
	}
	withReservation := claimValidProtocol()
	res := claimValidReservation()
	res.PriorRoutingRevision = 0
	withReservation.RoutingReservation = &res
	newProtoETag, err := store.PutProtocol(ctx, protoKey, withReservation, PutConditions{IfMatch: protoETag})
	if err != nil || newProtoETag == protoETag {
		t.Fatalf("CAS PutProtocol = %q, %v", newProtoETag, err)
	}
	if _, err := store.PutProtocol(ctx, protoKey, p, PutConditions{IfMatch: protoETag}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale protocol CAS = %v", err)
	}
	corruptProtoKey, _ := ClaimProtocolKey("dep2", "tns")
	cas.PutRaw(corruptProtoKey, []byte(`{"format_version":1,"min_protocol":"claim-head-1","state":"bogus","routing_epoch":0,"routing_reservation":null,"legacy_census_at":null,"activated_at":null}`))
	if _, _, err := store.GetProtocol(ctx, corruptProtoKey); !errors.Is(err, ErrClaimProtocolUnreadable) {
		t.Fatalf("corrupt GetProtocol = %v, want ErrClaimProtocolUnreadable", err)
	}

	// Store failures are wrapped and never read as absent.
	down := errors.New("store down")
	cas.SetFailure(down)
	if _, _, err := store.GetHead(ctx, key); err == nil || errors.Is(err, ErrNotFound) || !errors.Is(err, down) {
		t.Fatalf("GetHead with store down = %v", err)
	}
	if _, err := store.PutHead(ctx, key, h, PutConditions{IfMatch: newETag}); err == nil || !errors.Is(err, down) {
		t.Fatalf("PutHead with store down = %v", err)
	}
	if _, _, err := store.GetProtocol(ctx, protoKey); err == nil || !errors.Is(err, down) {
		t.Fatalf("GetProtocol with store down = %v", err)
	}
	cas.SetFailure(nil)
}

func TestClaimHeadStore_S3Double(t *testing.T) {
	ctx := context.Background()
	d := newS3Double(t)
	store, err := NewS3ClaimHeadStore(ctx, d.config())
	if err != nil {
		t.Fatalf("NewS3ClaimHeadStore: %v", err)
	}
	key, err := ClaimHeadKey("dep", "tns", "ns_default", "default/key")
	if err != nil {
		t.Fatal(err)
	}
	if want := "s3://" + d.bucket + "/" + key; store.Location(key) != want {
		t.Fatalf("Location = %q, want %q", store.Location(key), want)
	}
	h := claimValidHead()
	if _, _, err := store.GetHead(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing S3 GetHead = %v, want ErrNotFound", err)
	}
	etag, err := store.PutHead(ctx, key, h, PutConditions{IfAbsent: true})
	if err != nil || etag == "" {
		t.Fatalf("S3 PutHead IfAbsent = %q, %v", etag, err)
	}
	if _, err := store.PutHead(ctx, key, h, PutConditions{IfAbsent: true}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("second S3 PutHead IfAbsent = %v", err)
	}
	got, gotETag, err := store.GetHead(ctx, key)
	if err != nil || gotETag != etag || !reflect.DeepEqual(got, NormalizeClaimHead(h)) {
		t.Fatalf("S3 GetHead = %+v, %q, %v", got, gotETag, err)
	}
	updated := claimValidHead()
	updated.State = ClaimHeadStateRetired
	updated.RetiredReason = "terminated"
	newETag, err := store.PutHead(ctx, key, updated, PutConditions{IfMatch: etag})
	if err != nil || newETag == etag {
		t.Fatalf("S3 CAS PutHead = %q, %v", newETag, err)
	}
	if _, err := store.PutHead(ctx, key, h, PutConditions{IfMatch: etag}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale S3 CAS = %v", err)
	}

	// A corrupt object fails closed.
	corruptKey, _ := ClaimHeadKey("dep", "tns", "ns_default", "corrupt")
	d.mu.Lock()
	d.objects[corruptKey] = []byte("{not json")
	d.mu.Unlock()
	if _, _, err := store.GetHead(ctx, corruptKey); !errors.Is(err, ErrClaimHeadUnreadable) {
		t.Fatalf("corrupt S3 GetHead = %v, want ErrClaimHeadUnreadable", err)
	}

	protoKey, err := ClaimProtocolKey("dep", "tns")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.GetProtocol(ctx, protoKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing S3 GetProtocol = %v", err)
	}
	protoETag, err := store.PutProtocol(ctx, protoKey, claimValidProtocol(), PutConditions{IfAbsent: true})
	if err != nil || protoETag == "" {
		t.Fatalf("S3 PutProtocol = %q, %v", protoETag, err)
	}
	if _, etag, err := store.GetProtocol(ctx, protoKey); err != nil || etag != protoETag {
		t.Fatalf("S3 GetProtocol = %q, %v", etag, err)
	}
	if _, err := store.PutProtocol(ctx, protoKey, claimValidProtocol(), PutConditions{IfMatch: "stale"}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale S3 protocol CAS = %v", err)
	}
}
