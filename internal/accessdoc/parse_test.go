package accessdoc_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/accessdoc"
)

const header = "apiVersion: orkstack/v1\nkind: Access\n"

const full = header + `roles:
  - name: release-manager
    description: Promote and roll back, nothing else
    permissions:
      - orkflow.read
      - orkflow.promote
bindings:
  - name: payments-developers
    role: developer
    scope: namespace:payments
    subjects:
      - group:corp:payments-eng
  - name: gpu-orkers
    role: orker
    scope: pool:gpu
    subjects:
      - cert:spiffe://acme.dev/orker/gpu-*
    orker_ids_any: true
service_accounts:
  - name: backup-bot
    description: Nightly evidence export
    keys:
      - public_key_pem: |
          -----BEGIN PUBLIC KEY-----
          AAAA
          -----END PUBLIC KEY-----
    orker_id: orker-7
disabled:
  - user:corp:mallory@acme.dev
`

func TestParse_AFullDocument(t *testing.T) {
	got, err := accessdoc.Parse([]byte(full))
	if err != nil {
		t.Fatal(err)
	}
	want := &orkstackv1.AccessDocument{
		Roles: []*orkstackv1.Role{{Name: "release-manager", Description: "Promote and roll back, nothing else",
			Permissions: []string{"orkflow.read", "orkflow.promote"}}},
		Bindings: []*orkstackv1.Binding{
			{Name: "payments-developers", Role: "developer", Scope: "namespace:payments", Subjects: []string{"group:corp:payments-eng"}},
			{Name: "gpu-orkers", Role: "orker", Scope: "pool:gpu", Subjects: []string{"cert:spiffe://acme.dev/orker/gpu-*"}, OrkerIdsAny: true},
		},
		ServiceAccounts: []*orkstackv1.ServiceAccount{{Name: "backup-bot", Description: "Nightly evidence export",
			Keys:    []*orkstackv1.ServiceAccountKey{{PublicKeyPem: "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"}},
			OrkerId: "orker-7"}},
		Disabled: []string{"user:corp:mallory@acme.dev"},
	}
	if !proto.Equal(got, want) {
		t.Fatalf("Parse =\n%v\nwant\n%v", got, want)
	}
}

func TestParse_AnEmptyDocumentDeclaresNothing(t *testing.T) {
	got, err := accessdoc.Parse([]byte(header))
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, &orkstackv1.AccessDocument{}) {
		t.Fatalf("Parse = %v", got)
	}
}

// TestParse_Refuses: each refusal names where to look, and nothing a store
// keeps (an id, a pin, a revision) can be authored.
func TestParse_Refuses(t *testing.T) {
	for name, tc := range map[string]struct{ doc, want string }{
		"not YAML":                     {"roles: [", "not valid YAML"},
		"empty":                        {"", "empty"},
		"a list":                       {"- a\n", "a mapping"},
		"no header":                    {"roles: []\n", "no apiVersion or kind"},
		"no kind":                      {"apiVersion: orkstack/v1\n", "kind is required"},
		"another apiVersion":           {"apiVersion: orkstack/v2\nkind: Access\n", "not supported"},
		"an Orkflow":                   {"apiVersion: orkstack/v1\nkind: Orkflow\n", "kind: Orkflow is an Orkflow"},
		"an automation document":       {"apiVersion: orkstack/v1\nkind: Automation\n", "automation document"},
		"another kind":                 {"apiVersion: orkstack/v1\nkind: Policy\n", `kind "Policy" is not an access document`},
		"two documents":                {header + "---\n" + header, "one access document per file"},
		"an unknown key":               {header + "revision: 4\n", `unknown key "revision"`},
		"a key twice":                  {header + "roles: []\nroles: []\n", "written twice"},
		"an alias":                     {header + "roles: &r []\nbindings: *r\n", "anchor"},
		"a section of a mapping":       {header + "roles:\n  name: x\n", "roles is a list"},
		"a role's unknown key":         {header + "roles:\n  - name: r\n    built_in: true\n", `roles[0]: unknown key "built_in"`},
		"a binding's pin":              {header + "bindings:\n  - name: b\n    role: viewer\n    scope: namespace:a\n    subjects: [user:x:y]\n    scope_id: ns-1\n", `bindings[0]: unknown key "scope_id"`},
		"a key's added_at":             {header + "service_accounts:\n  - name: s\n    keys:\n      - public_key_pem: x\n        added_at: now\n", `service_accounts[0].keys[0]: unknown key "added_at"`},
		"a name that is a number":      {header + "roles:\n  - name: 7\n", "roles[0].name is a string"},
		"a name that is no slug":       {header + "roles:\n  - name: Release\n", "roles[0].name"},
		"permissions of a string":      {header + "roles:\n  - name: r\n    permissions: run.read\n", "roles[0].permissions is a list"},
		"a null":                       {header + "roles:\n  - name: r\n    description:\n", "roles[0].description is null"},
		"a role named twice":           {header + "roles:\n  - name: r\n  - name: r\n", `roles[1]: role "r" is declared twice`},
		"a binding named twice":        {header + "bindings:\n  - name: b\n  - name: b\n", `bindings[1]: binding "b" is declared twice`},
		"a principal twice":            {header + "disabled:\n  - user:a:b\n  - user:a:b\n", `disabled[1]: "user:a:b" is listed twice`},
		"orker_ids_any a string":       {header + "bindings:\n  - name: b\n    orker_ids_any: \"yes\"\n", "bindings[0].orker_ids_any is a boolean"},
		"a string YAML reads two ways": {header + "disabled:\n  - yes\n", "disabled[0]"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := accessdoc.Parse([]byte(tc.doc))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse = %v; want an error containing %q", err, tc.want)
			}
		})
	}
}
