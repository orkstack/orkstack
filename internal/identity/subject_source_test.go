package identity

import (
	"errors"
	"strings"
	"testing"
)

// An event source's instance is issued for its source, in both forms, with
// :grant:<name> for a grant's login; it names no Orkflow and no task, and a
// subject that names both a source and a task is no subject.
func TestSubject_EventSource(t *testing.T) {
	s := Subject{Namespace: "payments", EventSource: "orders"}
	ork, err := s.Ork()
	if err != nil || ork != "ork:namespace:payments:event-source:orders" {
		t.Fatalf("Ork = %q, %v", ork, err)
	}
	id, err := s.SPIFFEID("example.org")
	if err != nil || id != "spiffe://example.org/ork/ns/payments/event-source/orders" {
		t.Fatalf("SPIFFEID = %q, %v", id, err)
	}
	back, td, err := ParseSPIFFEID(id)
	if err != nil || back != s || td != "example.org" {
		t.Fatalf("ParseSPIFFEID = %+v, %q, %v", back, td, err)
	}
	s.Grant = "sqs-read"
	if ork, _ := s.Ork(); ork != "ork:namespace:payments:event-source:orders:grant:sqs-read" {
		t.Fatalf("a grant's Ork = %q", ork)
	}
	if id, _ := s.SPIFFEID("example.org"); id != "spiffe://example.org/ork/ns/payments/event-source/orders/grant/sqs-read" {
		t.Fatalf("a grant's SPIFFEID = %q", id)
	} else if back, _, err := ParseSPIFFEID(id); err != nil || back != s {
		t.Fatalf("ParseSPIFFEID of a grant's = %+v, %v", back, err)
	}
	for name, bad := range map[string]Subject{
		"a source and a task":      {Namespace: "payments", EventSource: "orders", Orkflow: "ingest", Task: "t"},
		"a source and an owner":    {Namespace: "payments", EventSource: "orders", Owner: "platform"},
		"a source that is no name": {Namespace: "payments", EventSource: "Orders"},
	} {
		if _, err := bad.Ork(); err == nil {
			t.Errorf("%s: Ork answered", name)
		}
	}
	long := Subject{Namespace: "payments", EventSource: "o" + strings.Repeat("x", 199)}
	if err := long.Fits(FormatOrk, strings.Repeat("d", 60)); !errors.Is(err, errSubjectTooLong) {
		t.Fatalf("a long source's subject fits: %v", err)
	}
}
