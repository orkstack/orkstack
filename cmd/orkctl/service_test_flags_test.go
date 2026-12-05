package main

import (
	json "encoding/json/v2"
	"strings"
	"testing"
)

func TestWithDocument(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, in, want, err string
	}{
		{name: "empty", in: "", want: "{}"},
		{name: "a comment only", in: "# nothing\n", want: "{}"},
		{name: "keys", in: "url: nats://10.0.0.1:4222\nstream: ORDERS\nmax_deliver: 5\n",
			want: `{"max_deliver":5,"stream":"ORDERS","url":"nats://10.0.0.1:4222"}`},
		{name: "nested", in: "a:\n  b:\n    - 1\n    - x\n", want: `{"a":{"b":[1,"x"]}}`},
		{name: "a list", in: "- a\n", err: "mapping"},
		{name: "a scalar", in: "hello\n", err: "mapping"},
		{name: "a second document", in: "a: 1\n---\nb: 2\n", err: "second YAML document"},
		{name: "an ambiguous scalar", in: "on: yes\n", err: "yes"},
		{name: "an anchor", in: "a: &x 1\nb: *x\n", err: ""},
		{name: "not YAML", in: "a: [\n", err: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := withDocument([]byte(tt.in))
			if tt.want == "" {
				if err == nil {
					t.Fatalf("withDocument(%q) = %s, want an error", tt.in, got)
				}
				if !strings.Contains(err.Error(), tt.err) {
					t.Errorf("error %q does not say %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatalf("withDocument(%q): %v", tt.in, err)
			}
			if string(got) != tt.want {
				t.Errorf("withDocument(%q) = %s, want %s", tt.in, got, tt.want)
			}
		})
	}
}

// FuzzWithDocument: whatever the file holds, withDocument either refuses it
// or returns one JSON object.
func FuzzWithDocument(f *testing.F) {
	for _, seed := range []string{"", "url: nats://x:4222\nstream: S\n", "a:\n  b: [1, 2]\n", "- a\n", "a: 1\n---\nb: 2\n",
		"a: &x 1\nb: *x\n", "on: yes\n", "a: [\n", "<<: {a: 1}\n"} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, err := withDocument(raw)
		if err != nil {
			return
		}
		var obj map[string]any
		if err := json.Unmarshal(out, &obj); err != nil || obj == nil {
			t.Fatalf("withDocument(%q) = %q, not a JSON object: %v", raw, out, err)
		}
	})
}

func TestParseSecretFlags(t *testing.T) {
	t.Parallel()
	got, err := parseSecretFlags([]string{"aws_access_key_id=/tmp/a", "token=./b=c"})
	if err != nil {
		t.Fatal(err)
	}
	if got["aws_access_key_id"] != "/tmp/a" || got["token"] != "./b=c" || len(got) != 2 {
		t.Errorf("parseSecretFlags = %v", got)
	}
	for _, bad := range [][]string{{"token"}, {"token="}, {"=x"}, {"Token=x"}, {"9a=x"}, {"a-b=x"},
		{strings.Repeat("a", 64) + "=x"}, {"a=x", "a=y"}} {
		if got, err := parseSecretFlags(bad); err == nil {
			t.Errorf("parseSecretFlags(%q) = %v, want an error", bad, got)
		}
	}
	if got, err := parseSecretFlags(nil); err != nil || len(got) != 0 {
		t.Errorf("no flags: %v, %v", got, err)
	}
}
