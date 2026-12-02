package artifacts

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

const testSourceID = "evs-0123456789abcdef"

func testSourceAdmission() SourceAdmission {
	return SourceAdmission{
		Namespace: "payments", EventSource: "orders", EventSourceID: testSourceID, Pool: "main", Orkflow: "ingest",
		ServiceSpecSHA256: strings.Repeat("a", 64), Save: "sv-01",
		BuiltBy: SourceBuiltBySave,
		Table: []SourceAdmitted{
			{Name: "broker", Audience: "https://broker.example"},
			{Name: "queue", Grant: "sqs-read", Provider: "aws-prod", Principal: "arn:aws:iam::1:role/r"},
		},
		Writer:        "alice",
		WriterBinding: SourceWriterBinding{Name: "payments-writers", Selector: "group:payments", Role: "editor", Scope: "namespace:payments", ScopeID: "ns-1"},
		SubjectFormat: SubjectFormatOrk,
		AdmittedAt:    time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		Build:         "b1",
	}
}

// A source's admission record is written once under its spec's digest and
// its save, and read back as written.
func TestSourceAdmission_WrittenAndReadBack(t *testing.T) {
	ctx := context.Background()
	s := newFastRecordStore(t)
	a := testSourceAdmission()
	key, err := SourceAdmissionKey(a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save)
	if err != nil {
		t.Fatal(err)
	}
	if want := "metadata/identity/event-sources/payments/" + testSourceID + "/admission-" + a.ServiceSpecSHA256 + "-sv-01.json"; key != want {
		t.Fatalf("key = %s, want %s", key, want)
	}
	_, created, err := s.WriteSourceAdmission(ctx, a)
	if err != nil || !created {
		t.Fatalf("write = %t, %v", created, err)
	}
	read, err := s.ReadSourceAdmission(ctx, a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save)
	if err != nil || read.Answer != RecordFound {
		t.Fatalf("read = %+v, %v", read, err)
	}
	got := read.Value
	if got.Writer != "alice" || got.WriterBinding != a.WriterBinding || len(got.Table) != 2 || got.Table[1] != a.Table[1] ||
		!got.AdmittedAt.Equal(a.AdmittedAt) || got.BuiltBy != SourceBuiltBySave {
		t.Fatalf("read back %+v", got)
	}
	none, err := s.ReadSourceAdmission(ctx, a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, "sv-02")
	if err != nil || none.Answer != RecordNone {
		t.Fatalf("an absent record = %+v, %v; want none", none, err)
	}
}

// Two engines writing one record: one whose table, writer and binding equal
// the record there is success, whenever and by whichever build it was
// written; one that differs is a conflict, and the record there stands.
func TestSourceAdmission_SecondWriterMustAgree(t *testing.T) {
	ctx := context.Background()
	s := newFastRecordStore(t)
	a := testSourceAdmission()
	if _, _, err := s.WriteSourceAdmission(ctx, a); err != nil {
		t.Fatal(err)
	}
	same := a
	same.AdmittedAt, same.Build = a.AdmittedAt.Add(time.Minute), "b2"
	same.BuiltBy, same.Restarter = SourceBuiltByRestart, "bob"
	stands, created, err := s.WriteSourceAdmission(ctx, same)
	if err != nil || created {
		t.Fatalf("an equal record = %t, %v; want success, not created", created, err)
	}
	if stands.Build != "b1" || stands.BuiltBy != SourceBuiltBySave || stands.Restarter != "" {
		t.Fatalf("answered %+v; want the record that stands, not the one asked", stands)
	}
	repinned := a
	repinned.SubjectFormat, repinned.TrustDomain = SubjectFormatSPIFFE, "example.org"
	if stands, _, err := s.WriteSourceAdmission(ctx, repinned); err != nil || stands.SubjectFormat != SubjectFormatOrk {
		t.Fatalf("a build after the subject format changed = %+v, %v; want the first record's pins", stands, err)
	}
	for name, change := range map[string]func(*SourceAdmission){
		"table":        func(x *SourceAdmission) { x.Table = x.Table[:1] },
		"writer":       func(x *SourceAdmission) { x.Writer = "mallory" },
		"binding":      func(x *SourceAdmission) { x.WriterBinding.Name = "other" },
		"withdraw-now": func(x *SourceAdmission) { x.WithdrawNow = true },
		"orkflow":      func(x *SourceAdmission) { x.Orkflow = "other" },
	} {
		other := testSourceAdmission()
		other.Table = append([]SourceAdmitted(nil), a.Table...)
		change(&other)
		if _, _, err := s.WriteSourceAdmission(ctx, other); !errors.Is(err, ErrSourceAdmissionConflict) {
			t.Errorf("a record with another %s = %v; want a conflict", name, err)
		}
	}
	read, err := s.ReadSourceAdmission(ctx, a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save)
	if err != nil || read.Value.Writer != "alice" || read.Value.Build != "b1" {
		t.Fatalf("the first record does not stand: %+v, %v", read.Value, err)
	}
}

// A record is refused before it is written when it names no source, spec
// or save as a key can, or holds what no path writes.
func TestSourceAdmission_RefusesAMalformedRecord(t *testing.T) {
	s := newFastRecordStore(t)
	for name, change := range map[string]func(*SourceAdmission){
		"a digest that is not one":      func(x *SourceAdmission) { x.ServiceSpecSHA256 = "abc" },
		"a source id that is not one":   func(x *SourceAdmission) { x.EventSourceID = "orders" },
		"a save that is not one":        func(x *SourceAdmission) { x.Save = "../x" },
		"no save":                       func(x *SourceAdmission) { x.Save = "" },
		"an unknown path":               func(x *SourceAdmission) { x.BuiltBy = "rotation" },
		"a restarter for a save":        func(x *SourceAdmission) { x.Restarter = "bob" },
		"no writer":                     func(x *SourceAdmission) { x.Writer = "" },
		"no writer binding":             func(x *SourceAdmission) { x.WriterBinding = SourceWriterBinding{} },
		"an entry with no name":         func(x *SourceAdmission) { x.Table = []SourceAdmitted{{Audience: "a"}} },
		"an entry neither kind":         func(x *SourceAdmission) { x.Table = []SourceAdmitted{{Name: "n"}} },
		"an entry both kinds":           func(x *SourceAdmission) { x.Table = []SourceAdmitted{{Name: "n", Audience: "a", Grant: "g"}} },
		"a grant entry with no pin":     func(x *SourceAdmission) { x.Table = []SourceAdmitted{{Name: "n", Grant: "g"}} },
		"an unknown subject format":     func(x *SourceAdmission) { x.SubjectFormat = "x" },
		"a namespace that is not one":   func(x *SourceAdmission) { x.Namespace = "Payments" },
		"a source name that is not one": func(x *SourceAdmission) { x.EventSource = "" },
		"spiffe with no trust domain":   func(x *SourceAdmission) { x.SubjectFormat = SubjectFormatSPIFFE },
	} {
		a := testSourceAdmission()
		change(&a)
		if _, _, err := s.WriteSourceAdmission(context.Background(), a); !errors.Is(err, ErrSourceAdmissionInvalid) {
			t.Errorf("%s: write = %v; want refused", name, err)
		}
	}
	restart := testSourceAdmission()
	restart.BuiltBy, restart.Restarter = SourceBuiltByRestart, "bob"
	if _, _, err := s.WriteSourceAdmission(context.Background(), restart); err != nil {
		t.Errorf("a restart naming its restarter = %v", err)
	}
	empty := testSourceAdmission()
	empty.Save, empty.Table = "sv-03", nil
	if _, _, err := s.WriteSourceAdmission(context.Background(), empty); err != nil {
		t.Errorf("a record with the empty table = %v", err)
	}
}

// Bytes found under a key that are another source's, spec's or save's, or
// that do not decode, are invalid, never the record asked for.
func TestSourceAdmission_ReadRefusesAnotherSourcesBytes(t *testing.T) {
	ctx := context.Background()
	s, b := newTestRecordStore(t)
	a := testSourceAdmission()
	other := a
	other.Save = "sv-09"
	raw, err := encodeSourceAdmission(other)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := SourceAdmissionKey(a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save)
	if err := b.create(ctx, key, "application/json", raw); err != nil {
		t.Fatal(err)
	}
	read, err := s.ReadSourceAdmission(ctx, a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, a.Save)
	if err != nil || read.Answer != RecordInvalid {
		t.Fatalf("another save's bytes = %+v, %v; want invalid", read, err)
	}
	key2, _ := SourceAdmissionKey(a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, "sv-10")
	if err := b.create(ctx, key2, "application/json", []byte("{")); err != nil {
		t.Fatal(err)
	}
	read, err = s.ReadSourceAdmission(ctx, a.Namespace, a.EventSourceID, a.ServiceSpecSHA256, "sv-10")
	if err != nil || read.Answer != RecordInvalid {
		t.Fatalf("bytes that do not decode = %+v, %v; want invalid", read, err)
	}
	over := a
	over.Save = "sv-10"
	if _, _, err := s.WriteSourceAdmission(ctx, over); !errors.Is(err, ErrSourceAdmissionUnreadable) {
		t.Fatalf("a write over bytes that do not decode = %v; want unreadable, never a conflict", err)
	}
}

// FuzzDecodeSourceAdmission: whatever bytes a key holds, decoding never
// panics, and what it finds is a record a path writes, in exactly the bytes
// it is written as.
func FuzzDecodeSourceAdmission(f *testing.F) {
	good, err := encodeSourceAdmission(testSourceAdmission())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(good)
	f.Add([]byte(`{"v":2}`))
	f.Add([]byte(`{"v":1}`))
	f.Add([]byte(`{`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		a, answer, _ := decodeSourceAdmission(raw)
		if answer != RecordFound {
			return
		}
		if why := checkSourceAdmission(a); why != "" {
			t.Fatalf("found a record no path writes: %s", why)
		}
		again, err := encodeSourceAdmission(a)
		if err != nil || !bytes.Equal(again, raw) {
			t.Fatalf("found bytes that are not as written: %v", err)
		}
	})
}
