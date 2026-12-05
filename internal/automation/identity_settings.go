package automation

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v4"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// settings.identity is the namespace's identity policy
// (docs/TASK_IDENTITY.md, "A namespace's identity policy"): audiences,
// grants, identities_current_only, attempts_extra and payload_encryption. The server writes it
// in an update of its own, so a plan that changes it beside other settings
// has two steps (plan.go).

var identitySubKeys = []string{"attempts_extra", "audiences", "grants", "identities_current_only", "payload_encryption"}

// payloadKeySubKeys are the keys of identity.payload_encryption: the
// namespace's payload key at a provider (docs/PAYLOAD_ENCRYPTION.md).
var payloadKeySubKeys = []string{"key", "principal", "provider"}

var grantSubKeys = []string{"current_only", "event_sources", "orkflows", "origins", "principal", "provider"}

// grantSourceKeys are the keys of one entry of a grant's event_sources.
var grantSourceKeys = []string{"orkflow", "source"}

func parseIdentity(node *yaml.Node, ns *orkstackv1.Namespace) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("identity must be a mapping of %s", joinKeys(identitySubKeys))
	}
	id := &orkstackv1.NamespaceIdentity{}
	seen := map[string]bool{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i].Value, node.Content[i+1]
		if seen[key] {
			return fmt.Errorf("line %d: identity.%s is written twice", node.Content[i].Line, key)
		}
		seen[key] = true
		switch key {
		case "audiences":
			values, err := stringList(value)
			if err != nil {
				return fmt.Errorf("identity.audiences: %w", err)
			}
			id.Audiences = values
		case "identities_current_only":
			b, err := boolNode("identity.identities_current_only", value)
			if err != nil {
				return err
			}
			id.IdentitiesCurrentOnly = b
		case "attempts_extra":
			text, ok := integerText(value)
			n, err := strconv.ParseInt(text, 0, 32)
			if !ok || err != nil || n < 0 {
				return fmt.Errorf("identity.attempts_extra must be an integer of at least 0, got %s", describeNode(value))
			}
			v := int32(n)
			id.AttemptsExtra = &v
		case "grants":
			grants, err := parseGrants(value)
			if err != nil {
				return err
			}
			id.Grants = grants
		case "payload_encryption":
			pe, err := parsePayloadKey(value)
			if err != nil {
				return err
			}
			id.PayloadEncryption = pe
		default:
			return fmt.Errorf("line %d: identity.%s is not a key; the keys are %s", node.Content[i].Line, key, joinKeys(identitySubKeys))
		}
	}
	ns.Identity = id
	return nil
}

// parsePayloadKey reads identity.payload_encryption: provider, principal and
// key, each a non-empty string. Whether the deployment allows that key is the
// server's check, at apply.
func parsePayloadKey(node *yaml.Node) (*orkstackv1.PayloadEncryption, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("identity.payload_encryption must be a mapping of %s, got %s", joinKeys(payloadKeySubKeys), describeNode(node))
	}
	values := map[string]string{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i].Value, node.Content[i+1]
		at := "identity.payload_encryption." + key
		if !slices.Contains(payloadKeySubKeys, key) {
			return nil, fmt.Errorf("line %d: %s is not a key; the keys are %s", node.Content[i].Line, at, joinKeys(payloadKeySubKeys))
		}
		if _, ok := values[key]; ok {
			return nil, fmt.Errorf("line %d: %s is written twice", node.Content[i].Line, at)
		}
		if value.Kind != yaml.ScalarNode || value.Tag != "!!str" || value.Value == "" {
			return nil, fmt.Errorf("%s must be a non-empty string, got %s", at, describeNode(value))
		}
		values[key] = value.Value
	}
	for _, key := range payloadKeySubKeys {
		if values[key] == "" {
			return nil, fmt.Errorf("identity.payload_encryption needs %s", key)
		}
	}
	return &orkstackv1.PayloadEncryption{Provider: values["provider"], Principal: values["principal"], Key: values["key"]}, nil
}

func parseGrants(node *yaml.Node) (map[string]*orkstackv1.Grant, error) {
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("identity.grants must be a mapping of grant names")
	}
	out := map[string]*orkstackv1.Grant{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		name, value := node.Content[i].Value, node.Content[i+1]
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("line %d: identity.grants.%s is written twice", node.Content[i].Line, name)
		}
		if value.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("identity.grants.%s must be a mapping of %s", name, joinKeys(grantSubKeys))
		}
		g := &orkstackv1.Grant{}
		seen := map[string]bool{}
		for j := 0; j+1 < len(value.Content); j += 2 {
			key, v := value.Content[j].Value, value.Content[j+1]
			at := "identity.grants." + name + "." + key
			if seen[key] {
				return nil, fmt.Errorf("line %d: %s is written twice", value.Content[j].Line, at)
			}
			seen[key] = true
			var err error
			switch key {
			case "provider":
				g.Provider, err = stringScalar(v)
			case "principal":
				g.Principal, err = stringScalar(v)
			case "orkflows":
				g.Orkflows, err = stringList(v)
			case "origins":
				g.Origins, err = stringList(v)
			case "current_only":
				g.CurrentOnly, err = boolNode(at, v)
			case "event_sources":
				g.EventSources, err = grantEventSources(at, v)
			default:
				return nil, fmt.Errorf("line %d: %s is not a key; a grant's keys are %s", value.Content[j].Line, at, joinKeys(grantSubKeys))
			}
			if err != nil {
				return nil, fmt.Errorf("%s: %w", at, err)
			}
		}
		out[name] = g
	}
	return out, nil
}

// grantEventSources reads a grant's event_sources: a list of mappings, each
// naming a source and the Orkflow it binds, both required.
func grantEventSources(at string, node *yaml.Node) ([]*orkstackv1.GrantEventSource, error) {
	if node.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("must be a list of mappings of %s, got %s", joinKeys(grantSourceKeys), describeNode(node))
	}
	var out []*orkstackv1.GrantEventSource
	for i, item := range node.Content {
		entry := fmt.Sprintf("%s[%d]", at, i)
		if item.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s must be a mapping of %s, got %s", entry, joinKeys(grantSourceKeys), describeNode(item))
		}
		e := &orkstackv1.GrantEventSource{}
		seen := map[string]bool{}
		for j := 0; j+1 < len(item.Content); j += 2 {
			key, v := item.Content[j].Value, item.Content[j+1]
			if seen[key] {
				return nil, fmt.Errorf("line %d: %s.%s is written twice", item.Content[j].Line, entry, key)
			}
			seen[key] = true
			var err error
			switch key {
			case "source":
				e.Source, err = stringScalar(v)
			case "orkflow":
				e.Orkflow, err = stringScalar(v)
			default:
				return nil, fmt.Errorf("line %d: %s.%s is not a key; an entry's keys are %s", item.Content[j].Line, entry, key, joinKeys(grantSourceKeys))
			}
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", entry, key, err)
			}
		}
		if e.GetSource() == "" || e.GetOrkflow() == "" {
			return nil, fmt.Errorf("%s names its source and the Orkflow it binds", entry)
		}
		out = append(out, e)
	}
	return out, nil
}

func boolNode(at string, node *yaml.Node) (bool, error) {
	if node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
		return false, fmt.Errorf("%s must be true or false, got %s", at, describeNode(node))
	}
	return strconv.ParseBool(node.Value)
}

// identityKey is a policy's comparable form.
func identityKey(id *orkstackv1.NamespaceIdentity) string {
	id = orNoIdentity(id)
	var b strings.Builder
	fmt.Fprintf(&b, "aud=%q;cur=%t;", id.GetAudiences(), id.GetIdentitiesCurrentOnly())
	if id.AttemptsExtra != nil {
		fmt.Fprintf(&b, "extra=%d;", id.GetAttemptsExtra())
	}
	if pe := id.GetPayloadEncryption(); pe != nil {
		fmt.Fprintf(&b, "payload=%q:%q:%q;", pe.GetProvider(), pe.GetPrincipal(), pe.GetKey())
	}
	names := make([]string, 0, len(id.GetGrants()))
	for name := range id.GetGrants() {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		g := id.GetGrants()[name]
		fmt.Fprintf(&b, "grant %q=%q:%q orkflows=%q origins=%q current=%t;", name, g.GetProvider(), g.GetPrincipal(),
			g.GetOrkflows(), g.GetOrigins(), g.GetCurrentOnly())
		for _, e := range g.GetEventSources() {
			fmt.Fprintf(&b, "source %q=%q;", e.GetSource(), e.GetOrkflow())
		}
	}
	return b.String()
}

func renderIdentity(ns *orkstackv1.Namespace) string {
	id := orNoIdentity(ns.GetIdentity())
	if len(id.GetAudiences())+len(id.GetGrants()) == 0 && id.AttemptsExtra == nil && !id.GetIdentitiesCurrentOnly() && id.GetPayloadEncryption() == nil {
		return "none"
	}
	parts := []string{}
	if len(id.GetAudiences()) > 0 {
		parts = append(parts, "audiences "+strings.Join(id.GetAudiences(), ", "))
	}
	names := make([]string, 0, len(id.GetGrants()))
	for name := range id.GetGrants() {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		g := id.GetGrants()[name]
		uses := slices.Clone(g.GetOrkflows())
		for _, e := range g.GetEventSources() {
			uses = append(uses, fmt.Sprintf("event source %s (%s)", e.GetSource(), e.GetOrkflow()))
		}
		parts = append(parts, fmt.Sprintf("grant %s (%s:%s; %s)", name, g.GetProvider(), g.GetPrincipal(), strings.Join(uses, ", ")))
	}
	if id.AttemptsExtra != nil {
		parts = append(parts, fmt.Sprintf("attempts_extra %d", id.GetAttemptsExtra()))
	}
	if id.GetIdentitiesCurrentOnly() {
		parts = append(parts, "current version only")
	}
	if pe := id.GetPayloadEncryption(); pe != nil {
		parts = append(parts, fmt.Sprintf("payload key %s:%s %s", pe.GetProvider(), pe.GetPrincipal(), pe.GetKey()))
	}
	return strings.Join(parts, "; ")
}

func exportIdentity(ns *orkstackv1.Namespace) *yaml.Node {
	id := orNoIdentity(ns.GetIdentity())
	var pairs []*yaml.Node
	if id.AttemptsExtra != nil {
		pairs = append(pairs, plainNode("attempts_extra"), &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.Itoa(int(id.GetAttemptsExtra()))})
	}
	if len(id.GetAudiences()) > 0 {
		pairs = append(pairs, plainNode("audiences"), listNode(id.GetAudiences()))
	}
	if len(id.GetGrants()) > 0 {
		names := make([]string, 0, len(id.GetGrants()))
		for name := range id.GetGrants() {
			names = append(names, name)
		}
		sort.Strings(names)
		var grants []*yaml.Node
		for _, name := range names {
			g := id.GetGrants()[name]
			var fields []*yaml.Node
			if g.GetCurrentOnly() {
				fields = append(fields, plainNode("current_only"), trueNode())
			}
			if len(g.GetEventSources()) > 0 {
				var entries []*yaml.Node
				for _, e := range g.GetEventSources() {
					entries = append(entries, mapping(plainNode("orkflow"), strNode(e.GetOrkflow()), plainNode("source"), strNode(e.GetSource())))
				}
				fields = append(fields, plainNode("event_sources"), &yaml.Node{Kind: yaml.SequenceNode, Content: entries})
			}
			if len(g.GetOrkflows()) > 0 || len(g.GetEventSources()) == 0 {
				fields = append(fields, plainNode("orkflows"), listNode(g.GetOrkflows()))
			}
			if len(g.GetOrigins()) > 0 {
				fields = append(fields, plainNode("origins"), listNode(g.GetOrigins()))
			}
			fields = append(fields, plainNode("principal"), strNode(g.GetPrincipal()), plainNode("provider"), strNode(g.GetProvider()))
			grants = append(grants, plainNode(name), mapping(fields...))
		}
		pairs = append(pairs, plainNode("grants"), mapping(grants...))
	}
	if id.GetIdentitiesCurrentOnly() {
		pairs = append(pairs, plainNode("identities_current_only"), trueNode())
	}
	if pe := id.GetPayloadEncryption(); pe != nil {
		pairs = append(pairs, plainNode("payload_encryption"), mapping(plainNode("key"), strNode(pe.GetKey()),
			plainNode("principal"), strNode(pe.GetPrincipal()), plainNode("provider"), strNode(pe.GetProvider())))
	}
	return mapping(pairs...)
}

// keepLiveIdentity carries what of live's identity field the server keeps
// (its id, etag and revision) into desired, whose policy the document set.
func keepLiveIdentity(live, desired *orkstackv1.Namespace) {
	if live.GetIdentity() == nil {
		return
	}
	if desired.Identity == nil {
		desired.Identity = &orkstackv1.NamespaceIdentity{}
	}
	desired.Identity.NamespaceId = live.GetIdentity().GetNamespaceId()
	desired.Identity.Etag = live.GetIdentity().GetEtag()
	desired.Identity.Revision = live.GetIdentity().GetRevision()
}

// orNoIdentity is id, or an empty policy when there is none.
func orNoIdentity(id *orkstackv1.NamespaceIdentity) *orkstackv1.NamespaceIdentity {
	if id == nil {
		return &orkstackv1.NamespaceIdentity{}
	}
	return id
}
