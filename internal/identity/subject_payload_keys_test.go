package identity

import "testing"

// The namespace's key user (payload-encryption.md §4) is a subject of its
// own: the namespace and nothing of a run, in both forms, and the SPIFFE
// form reads back.
func TestSubject_PayloadKeys(t *testing.T) {
	s := Subject{Namespace: "payments", PayloadKeys: true}
	ork, err := s.Ork()
	if err != nil || ork != "ork:namespace:payments:payload-keys" {
		t.Fatalf("Ork = %q, %v", ork, err)
	}
	id, err := s.SPIFFEID("ork.example")
	if err != nil || id != "spiffe://ork.example/ork/ns/payments/payload-keys" {
		t.Fatalf("SPIFFEID = %q, %v", id, err)
	}
	back, domain, err := ParseSPIFFEID(id)
	if err != nil || back != s || domain != "ork.example" {
		t.Fatalf("ParseSPIFFEID = %+v, %q, %v", back, domain, err)
	}
	for _, bad := range []Subject{
		{Namespace: "payments", PayloadKeys: true, Task: "t"},
		{Namespace: "payments", PayloadKeys: true, EventSource: "e"},
		{Namespace: "Pay", PayloadKeys: true},
	} {
		if _, err := bad.Ork(); err == nil {
			t.Errorf("%+v is a subject", bad)
		}
	}
}
