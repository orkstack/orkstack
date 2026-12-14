package artifacts

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/triggers"
)

// leadingStringMember reads one top-level string member from the first bytes
// of a record too large to read whole. It answers only what those bytes
// settle: the member's complete value, seen once, in an object whose bytes are
// well formed as far as they go.
var leadingStringMemberCases = []struct {
	name   string
	prefix string
	want   string
	ok     bool
}{
	{name: "second member", prefix: `{"id":"trg-1","namespace":"team-b","description":"ddd`, want: "team-b", ok: true},
	{name: "indented", prefix: "{\n  \"id\": \"trg-1\",\n  \"namespace\": \"team-b\",\n  \"desc", want: "team-b", ok: true},
	{name: "whole object", prefix: `{"namespace":"a"}`, want: "a", ok: true},
	{name: "escaped value", prefix: `{"namespace":"team","x":"`, want: "team", ok: true},
	{name: "empty value", prefix: `{"namespace":"","x":`, want: "", ok: true},
	{name: "cut inside the value", prefix: `{"id":"trg-1","namespace":"tea`},
	{name: "cut before the member", prefix: `{"id":"trg-1","description":"ddddd`},
	{name: "a nested member of that name", prefix: `{"meta":{"namespace":"x"},"desc`},
	{name: "a value that is not a string", prefix: `{"namespace":7,"x":"`},
	{name: "the member twice", prefix: `{"namespace":"a","namespace":"b","x":"`},
	{name: "the member twice after another", prefix: `{"namespace":"a","x":1,"namespace":"b"`},
	{name: "not an object", prefix: `["namespace","a"]`},
	{name: "not JSON", prefix: `tttttttttttttt`},
	{name: "empty", prefix: ``},
	{name: "malformed after the member", prefix: `{"namespace":"a",}`},
	{name: "trailing bytes after the object", prefix: `{"namespace":"a"}x`},
	{name: "cut inside a multibyte character after the member", prefix: "{\"namespace\":\"a\",\"d\":\"\xc3", want: "a", ok: true},
	{name: "invalid UTF-8 in the value", prefix: "{\"namespace\":\"\xff\",\"d\":\"", ok: false},
	{name: "a name that only starts the same", prefix: `{"namespaces":"a","x":"`},
}

func TestLeadingStringMember(t *testing.T) {
	for _, tt := range leadingStringMemberCases {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := leadingStringMember([]byte(tt.prefix), "namespace")
			if got != tt.want || ok != tt.ok {
				t.Fatalf("leadingStringMember(%q) = %q, %v; want %q, %v", tt.prefix, got, ok, tt.want, tt.ok)
			}
		})
	}
}

// FuzzLeadingStringMember holds the scanner to what it claims on any bytes:
// it never panics; a value it reports for a whole valid object is the one a
// full strict decode reads; and no prefix of such an object reports another.
func FuzzLeadingStringMember(f *testing.F) {
	for _, tt := range leadingStringMemberCases {
		f.Add([]byte(tt.prefix))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		got, ok := leadingStringMember(data, "namespace")
		if !ok && got != "" {
			t.Fatalf("no answer but a value %q", got)
		}
		var whole struct {
			Namespace *string `json:"namespace"`
		}
		if err := json.Unmarshal(data, &whole, jsontext.AllowDuplicateNames(false)); err != nil || whole.Namespace == nil {
			return
		}
		if !ok || got != *whole.Namespace {
			t.Fatalf("whole object %q: got %q, %v; a full decode reads %q", data, got, ok, *whole.Namespace)
		}
		for cut := range len(data) {
			part, partOK := leadingStringMember(data[:cut], "namespace")
			if partOK && part != *whole.Namespace {
				t.Fatalf("prefix %q answers %q; the whole object holds %q", data[:cut], part, *whole.Namespace)
			}
		}
	})
}

// The trigger record every release has written names its namespace within
// the prefix a delete reads, however long the members after it are.
func TestLeadingStringMember_FindsATriggerRecordsNamespace(t *testing.T) {
	ns := strings.Repeat("n", 200)
	raw, err := marshalTriggerRecord(triggers.Trigger{
		ID: "trg-0123456789abcdef", Namespace: ns, OrkflowName: strings.Repeat("o", 200),
		Description: strings.Repeat("d", MaxTriggerBytes+1),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := leadingStringMember(raw[:recordPrefixBytes], "namespace")
	if !ok || got != ns {
		t.Fatalf("namespace from the first %d bytes = %q, %v; want %q", recordPrefixBytes, got, ok, ns)
	}
}
