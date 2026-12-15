// Package accessdoc reads, plans and exports the authored access document
// (`kind: Access`, docs/ACCESS.md): the roles, bindings, service accounts and
// disabled principals of the deployment's access document, written by people
// and kept in Git. An apply is the client's: the engine plans the writes that
// make the stored document match (AccessService.PlanAccess), as it plans an
// automation document's (docs/AUTOMATION.md). The authored document holds no
// id, pin or revision: those are the store's.
package accessdoc

import (
	"fmt"
	"strings"

	"go.yaml.in/yaml/v4"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/dsl"
)

// header names the two lines an access document begins with.
var header = fmt.Sprintf("%q and %q", "apiVersion: "+dsl.APIVersion, "kind: "+dsl.KindAccess)

// sections are the document's keys beside its header, in the order Export
// writes them.
var sections = []string{"roles", "bindings", "service_accounts", "disabled"}

// The keys of each kind of entry: what a person writes, and never what the
// store keeps (a role's built_in, a binding's scope_id, pin, pinned_at and
// from_configuration, a key's added_at).
var (
	roleKeys    = []string{"name", "description", "permissions"}
	bindingKeys = []string{"name", "role", "scope", "subjects", "orker_ids_any"}
	accountKeys = []string{"name", "description", "keys", "orker_id"}
	keyKeys     = []string{"kid", "public_key_pem"}
)

// Parse reads an access document into the AccessDocument it declares: its
// roles, bindings, service accounts and disabled principals, and nothing
// else. Every value passes the strict mapping of authored data
// (docs/JSON.md), each refusal names its path and line, and a name declared
// twice is refused. Whether the document is valid as an access document
// (known permissions, roles and scopes, subjects) is authz.Validate's, which
// the plan asks of the document it would store.
func Parse(source []byte) (*orkstackv1.AccessDocument, error) {
	if line, found := dsl.SecondDocumentLine(source); found {
		return nil, fmt.Errorf("line %d: %s", line, dsl.SecondDocumentMessage("access document"))
	}
	var root yaml.Node
	if err := yaml.Unmarshal(source, &root); err != nil {
		return nil, fmt.Errorf("the document is not valid YAML: %w", err)
	}
	if len(root.Content) == 0 {
		return nil, fmt.Errorf("the document is empty: an access document begins with %s", header)
	}
	body := root.Content[0]
	if body.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("an access document is a mapping that begins with %s, got %s", header, dsl.DescribeNode(body))
	}
	for i := 0; i+1 < len(body.Content); i += 2 {
		if key := body.Content[i]; !dsl.PlainTopLevelKey(key) {
			return nil, fmt.Errorf("line %d: a top-level key must be a plain string, not %s: write each key out, "+
				"with no merge key (<<), alias, anchor or tag", key.Line, dsl.DescribeTopLevelKey(key))
		}
	}
	if err := kindOf(body); err != nil {
		return nil, err
	}
	allowed := map[string]bool{"apiVersion": true, "kind": true}
	for _, s := range sections {
		allowed[s] = true
	}
	doc := &orkstackv1.AccessDocument{}
	seen := map[string]bool{}
	for i := 0; i+1 < len(body.Content); i += 2 {
		key, value := body.Content[i], body.Content[i+1]
		if !allowed[key.Value] {
			return nil, fmt.Errorf("line %d: unknown key %q; allowed: apiVersion, kind, %s", key.Line, key.Value, strings.Join(sections, ", "))
		}
		if seen[key.Value] {
			return nil, fmt.Errorf("line %d: %s is written twice", key.Line, key.Value)
		}
		seen[key.Value] = true
		if key.Value == "apiVersion" || key.Value == "kind" {
			continue
		}
		// The strict mapping first, over the whole section: a tag, an
		// anchor, an alias or a scalar YAML readers resolve two ways is
		// refused at its path before any field is read.
		if _, err := dsl.AuthoredJSON(value, key.Value); err != nil {
			return nil, err
		}
		if value.Kind != yaml.SequenceNode {
			return nil, fieldError(value, key.Value, "%s is a list, got %s", key.Value, dsl.DescribeNode(value))
		}
		var err error
		switch key.Value {
		case "roles":
			doc.Roles, err = readList(value.Content, "roles", "role", readRole)
		case "bindings":
			doc.Bindings, err = readList(value.Content, "bindings", "binding", readBinding)
		case "service_accounts":
			doc.ServiceAccounts, err = readList(value.Content, "service_accounts", "service account", readAccount)
		case "disabled":
			doc.Disabled, err = readDisabled(value.Content)
		}
		if err != nil {
			return nil, err
		}
	}
	return doc, nil
}

// named is an entry with a name, which a document declares once.
type named interface{ GetName() string }

// readList reads each entry of a section, refusing a name declared twice.
func readList[T named](items []*yaml.Node, section, what string, read func(*yaml.Node, string) (T, error)) ([]T, error) {
	out := make([]T, 0, len(items))
	at := map[string]bool{}
	for i, item := range items {
		path := fmt.Sprintf("%s[%d]", section, i)
		entry, err := read(item, path)
		if err != nil {
			return nil, err
		}
		if at[entry.GetName()] {
			return nil, fieldError(item, path, "%s %q is declared twice", what, entry.GetName())
		}
		at[entry.GetName()] = true
		out = append(out, entry)
	}
	return out, nil
}

func readRole(node *yaml.Node, path string) (*orkstackv1.Role, error) {
	f, err := fieldsOf(node, path, roleKeys)
	if err != nil {
		return nil, err
	}
	r := &orkstackv1.Role{}
	if r.Name, err = f.name("role"); err != nil {
		return nil, err
	}
	if r.Description, err = f.str("description"); err != nil {
		return nil, err
	}
	if r.Permissions, err = f.strs("permissions"); err != nil {
		return nil, err
	}
	return r, nil
}

func readBinding(node *yaml.Node, path string) (*orkstackv1.Binding, error) {
	f, err := fieldsOf(node, path, bindingKeys)
	if err != nil {
		return nil, err
	}
	b := &orkstackv1.Binding{}
	if b.Name, err = f.name("binding"); err != nil {
		return nil, err
	}
	if b.Role, err = f.str("role"); err != nil {
		return nil, err
	}
	if b.Scope, err = f.str("scope"); err != nil {
		return nil, err
	}
	if b.Subjects, err = f.strs("subjects"); err != nil {
		return nil, err
	}
	if b.OrkerIdsAny, err = f.boolean("orker_ids_any"); err != nil {
		return nil, err
	}
	return b, nil
}

func readAccount(node *yaml.Node, path string) (*orkstackv1.ServiceAccount, error) {
	f, err := fieldsOf(node, path, accountKeys)
	if err != nil {
		return nil, err
	}
	sa := &orkstackv1.ServiceAccount{}
	if sa.Name, err = f.accountName(); err != nil {
		return nil, err
	}
	if sa.Description, err = f.str("description"); err != nil {
		return nil, err
	}
	if sa.OrkerId, err = f.str("orker_id"); err != nil {
		return nil, err
	}
	if keys, ok := f.values["keys"]; ok {
		if keys.Kind != yaml.SequenceNode {
			return nil, fieldError(keys, path+".keys", "%s.keys is a list, got %s", path, dsl.DescribeNode(keys))
		}
		for i, item := range keys.Content {
			kp := fmt.Sprintf("%s.keys[%d]", path, i)
			kf, err := fieldsOf(item, kp, keyKeys)
			if err != nil {
				return nil, err
			}
			k := &orkstackv1.ServiceAccountKey{}
			if k.Kid, err = kf.str("kid"); err != nil {
				return nil, err
			}
			if k.PublicKeyPem, err = kf.str("public_key_pem"); err != nil {
				return nil, err
			}
			sa.Keys = append(sa.Keys, k)
		}
	}
	return sa, nil
}

func readDisabled(items []*yaml.Node) ([]string, error) {
	out := make([]string, 0, len(items))
	at := map[string]bool{}
	for i, item := range items {
		path := fmt.Sprintf("disabled[%d]", i)
		if !dsl.IsStringScalar(item) {
			return nil, fieldError(item, path, "%s is a principal's id, a string, got %s", path, dsl.DescribeNode(item))
		}
		if at[item.Value] {
			return nil, fieldError(item, path, "%q is listed twice", item.Value)
		}
		at[item.Value] = true
		out = append(out, item.Value)
	}
	return out, nil
}

// fields is one entry's mapping, its keys checked against the ones it may
// have.
type fields struct {
	path   string
	node   *yaml.Node
	values map[string]*yaml.Node
}

func fieldsOf(node *yaml.Node, path string, keys []string) (fields, error) {
	if node.Kind != yaml.MappingNode {
		return fields{}, fieldError(node, path, "%s is a mapping, got %s", path, dsl.DescribeNode(node))
	}
	f := fields{path: path, node: node, values: map[string]*yaml.Node{}}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		known := false
		for _, k := range keys {
			known = known || k == key.Value
		}
		if !known {
			return fields{}, fieldError(key, path, "unknown key %q; allowed: %s", key.Value, strings.Join(keys, ", "))
		}
		if value.Kind == yaml.ScalarNode && value.Tag == "!!null" {
			return fields{}, fieldError(value, path+"."+key.Value, "%s.%s is null: write a value, or leave the key out", path, key.Value)
		}
		f.values[key.Value] = value
	}
	return f, nil
}

func (f fields) str(key string) (string, error) {
	v, ok := f.values[key]
	if !ok {
		return "", nil
	}
	if !dsl.IsStringScalar(v) {
		return "", fieldError(v, f.path+"."+key, "%s.%s is a string, got %s", f.path, key, dsl.DescribeNode(v))
	}
	return v.Value, nil
}

// accountName is a service account's name: the principal-name rule
// (authz.ValidServiceAccountName), never sanitized. A service account keeps
// its hyphenated rule because its name is part of a principal (E158-D12).
func (f fields) accountName() (string, error) {
	name, err := f.str("name")
	if err != nil {
		return "", err
	}
	if err := authz.ValidServiceAccountName(name); err != nil {
		return "", fieldError(f.node, f.path+".name", "%s.name: %v", f.path, err)
	}
	return name, nil
}

// name is the entry's name (pkg/names), never sanitized.
func (f fields) name(what string) (string, error) {
	name, err := f.str("name")
	if err != nil {
		return "", err
	}
	if err := dsl.ValidSlug(what+" name", name); err != nil {
		return "", fieldError(f.node, f.path+".name", "%s.name: %v", f.path, err)
	}
	return name, nil
}

func (f fields) strs(key string) ([]string, error) {
	v, ok := f.values[key]
	if !ok {
		return nil, nil
	}
	if v.Kind != yaml.SequenceNode {
		return nil, fieldError(v, f.path+"."+key, "%s.%s is a list of strings, got %s", f.path, key, dsl.DescribeNode(v))
	}
	out := make([]string, 0, len(v.Content))
	for i, item := range v.Content {
		if !dsl.IsStringScalar(item) {
			return nil, fieldError(item, fmt.Sprintf("%s.%s[%d]", f.path, key, i), "%s.%s[%d] is a string, got %s", f.path, key, i, dsl.DescribeNode(item))
		}
		out = append(out, item.Value)
	}
	return out, nil
}

func (f fields) boolean(key string) (bool, error) {
	v, ok := f.values[key]
	if !ok {
		return false, nil
	}
	if v.Kind != yaml.ScalarNode || v.Tag != "!!bool" {
		return false, fieldError(v, f.path+"."+key, "%s.%s is a boolean, true or false, got %s", f.path, key, dsl.DescribeNode(v))
	}
	return v.Value == "true", nil
}

func fieldError(node *yaml.Node, path, format string, args ...any) error {
	return &dsl.AuthoredDataError{Path: path, Line: node.Line, Reason: fmt.Sprintf(format, args...)}
}

// kindOf is the header check for kind: Access: the two lines, each refusal
// naming the line to write, and a document of another kind named for what
// it is.
func kindOf(body *yaml.Node) error {
	var apiVersion, kind *yaml.Node
	for i := 0; i+1 < len(body.Content); i += 2 {
		switch body.Content[i].Value {
		case "apiVersion":
			if apiVersion == nil {
				apiVersion = body.Content[i+1]
			}
		case "kind":
			if kind == nil {
				kind = body.Content[i+1]
			}
		}
	}
	switch {
	case apiVersion == nil && kind == nil:
		return fmt.Errorf("the document has no apiVersion or kind: an access document begins with %s; add them at the top, after any leading comments", header)
	case apiVersion == nil:
		return fmt.Errorf("line %d: apiVersion is required: add the line %q above %q", kind.Line, "apiVersion: "+dsl.APIVersion, "kind: "+dsl.KindAccess)
	case kind == nil:
		return fmt.Errorf("line %d: kind is required: add the line %q below %q", apiVersion.Line, "kind: "+dsl.KindAccess, "apiVersion: "+dsl.APIVersion)
	case !dsl.IsStringScalar(apiVersion):
		return fmt.Errorf("line %d: apiVersion must be the string %s, got %s", apiVersion.Line, dsl.APIVersion, dsl.DescribeNode(apiVersion))
	case apiVersion.Value != dsl.APIVersion:
		return fmt.Errorf("line %d: apiVersion %q is not supported: this release reads apiVersion: %s", apiVersion.Line, apiVersion.Value, dsl.APIVersion)
	case !dsl.IsStringScalar(kind):
		return fmt.Errorf("line %d: kind must be the string %s, got %s", kind.Line, dsl.KindAccess, dsl.DescribeNode(kind))
	case kind.Value == dsl.KindOrkflow:
		return fmt.Errorf("line %d: kind: %s is an Orkflow, not an access document: create it with orkctl orkflow create; an access document says kind: %s",
			kind.Line, dsl.KindOrkflow, dsl.KindAccess)
	case kind.Value == dsl.KindAutomation:
		return fmt.Errorf("line %d: kind: %s is an automation document, not an access document: apply it with orkctl automation apply; "+
			"an access document says kind: %s", kind.Line, dsl.KindAutomation, dsl.KindAccess)
	case kind.Value == dsl.KindEventSource:
		return fmt.Errorf("line %d: kind: %s is an event source, not an access document: create it with orkctl event-source create --file; "+
			"an access document says kind: %s", kind.Line, dsl.KindEventSource, dsl.KindAccess)
	case kind.Value == dsl.KindActivityInterface, kind.Value == dsl.KindServiceInterface:
		return fmt.Errorf("line %d: kind: %s is an image's interface, not an access document: pack it with orkctl activity interface pack; "+
			"an access document says kind: %s", kind.Line, kind.Value, dsl.KindAccess)
	case kind.Value != dsl.KindAccess:
		return fmt.Errorf("line %d: kind %q is not an access document: an access document says kind: %s", kind.Line, kind.Value, dsl.KindAccess)
	}
	return nil
}
