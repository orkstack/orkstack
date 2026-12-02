package accessdoc

import (
	"bytes"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v4"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
)

// Export renders the stored document as the kind: Access document an apply
// would make no change from: its roles, bindings, service accounts and
// disabled principals, block style, and none of what the store keeps (a
// revision, an etag, a pin, a key's id or date). An empty section is left
// out.
func Export(stored *orkstackv1.AccessDocument) (string, error) {
	root := mapping()
	put(root, "apiVersion", scalar(dsl.APIVersion))
	put(root, "kind", scalar(dsl.KindAccess))
	if roles := stored.GetRoles(); len(roles) > 0 {
		list := sequence()
		for _, r := range roles {
			m := mapping()
			put(m, "name", scalar(r.GetName()))
			putStr(m, "description", r.GetDescription())
			putList(m, "permissions", r.GetPermissions())
			list.Content = append(list.Content, m)
		}
		put(root, "roles", list)
	}
	if bindings := stored.GetBindings(); len(bindings) > 0 {
		list := sequence()
		for _, b := range bindings {
			m := mapping()
			put(m, "name", scalar(b.GetName()))
			putStr(m, "role", b.GetRole())
			putStr(m, "scope", b.GetScope())
			putList(m, "subjects", b.GetSubjects())
			if b.GetOrkerIdsAny() {
				put(m, "orker_ids_any", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(true)})
			}
			list.Content = append(list.Content, m)
		}
		put(root, "bindings", list)
	}
	if accounts := stored.GetServiceAccounts(); len(accounts) > 0 {
		list := sequence()
		for _, sa := range accounts {
			m := mapping()
			put(m, "name", scalar(sa.GetName()))
			putStr(m, "description", sa.GetDescription())
			if keys := sa.GetKeys(); len(keys) > 0 {
				kl := sequence()
				for _, k := range keys {
					km := mapping()
					put(km, "public_key_pem", scalar(k.GetPublicKeyPem()))
					kl.Content = append(kl.Content, km)
				}
				put(m, "keys", kl)
			}
			putStr(m, "orker_id", sa.GetOrkerId())
			list.Content = append(list.Content, m)
		}
		put(root, "service_accounts", list)
	}
	putList(root, "disabled", stored.GetDisabled())
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(root); err != nil {
		return "", err
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func mapping() *yaml.Node  { return &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"} }
func sequence() *yaml.Node { return &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"} }

// scalar is a string, written as a literal block when it spans lines (a PEM
// key), and quoted wherever the strict mapping would not read the plain
// scalar back as this same string ("yes", "0755", "1:30").
func scalar(v string) *yaml.Node {
	n := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v}
	switch {
	case strings.Contains(v, "\n"):
		n.Style = yaml.LiteralStyle
	case !readsAsItself(v):
		n.Style = yaml.DoubleQuotedStyle
	}
	return n
}

// readsAsItself says the plain scalar v, read back through the strict
// mapping, is the string v.
func readsAsItself(v string) bool {
	var node yaml.Node
	if err := yaml.Unmarshal([]byte("v: "+v+"\n"), &node); err != nil || len(node.Content) == 0 || len(node.Content[0].Content) != 2 {
		return false
	}
	plain := node.Content[0].Content[1]
	if plain.Kind != yaml.ScalarNode || plain.Style != 0 {
		return false
	}
	got, err := dsl.AuthoredJSON(plain, "v")
	return err == nil && got == v
}

func put(m *yaml.Node, key string, value *yaml.Node) {
	m.Content = append(m.Content, scalar(key), value)
}

func putStr(m *yaml.Node, key, value string) {
	if value != "" {
		put(m, key, scalar(value))
	}
}

func putList(m *yaml.Node, key string, values []string) {
	if len(values) == 0 {
		return
	}
	list := sequence()
	for _, v := range values {
		list.Content = append(list.Content, scalar(v))
	}
	put(m, key, list)
}
