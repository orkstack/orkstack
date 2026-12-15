package accessdoc

import (
	"fmt"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/dsl"
)

// Schema is the JSON Schema of a kind: Access document, built from the key
// tables Parse reads, so the two allow the same keys. It checks only a
// document's shape: whether a role, a scope or a permission exists is
// decided by `orkctl access apply --dry-run` (docs/ACCESS.md).
func Schema() (map[string]any, error) {
	name := func(text string) map[string]any {
		return map[string]any{"type": "string", "pattern": dsl.SlugPattern(), "maxLength": dsl.MaxSlug, "description": text}
	}
	str := func(text string) map[string]any { return map[string]any{"type": "string", "description": text} }
	strs := func(text string) map[string]any {
		return map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": text}
	}
	described := map[string]map[string]any{
		"role.name":             name("the role's name, unique among roles"),
		"role.description":      str("what the role is for"),
		"role.permissions":      strs("the permissions the role grants (docs/ACCESS.md)"),
		"binding.name":          name("the binding's name, unique among bindings"),
		"binding.role":          str("the role it grants: a built-in role or one of roles"),
		"binding.scope":         str("where it grants it: `deployment`, `namespace:NAME`, `orkflow:NAMESPACE/NAME` or `pool:NAME`"),
		"binding.subjects":      strs("the principals it grants it to, such as `user:ISSUER:SUBJECT` or `group:ISSUER:GROUP`"),
		"binding.orker_ids_any": {"type": "boolean", "description": "a binding to the `orker` role for a credential a pool's Orkers share, which names no Orker"},
		"account.name":          {"type": "string", "pattern": authz.PrincipalNamePattern(), "maxLength": authz.MaxServiceAccountNameBytes, "description": "the service account's name, unique among service accounts"},
		"account.description":   str("what the service account is for"),
		"account.keys":          {"type": "array", "items": map[string]any{"$ref": "#/definitions/accessServiceAccountKey"}, "description": "the public keys its assertions are signed with, at most four"},
		"account.orker_id":      str("the one Orker this account's credential names"),
		"key.kid":               str("the key's id, its RFC 7638 thumbprint; absent means computed from the key"),
		"key.public_key_pem":    str("the public key, PEM encoded"),
	}
	object := func(prefix string, keys []string, required ...string) (map[string]any, error) {
		properties := map[string]any{}
		for _, key := range keys {
			schema, ok := described[prefix+"."+key]
			if !ok {
				return nil, fmt.Errorf("access schema: key %s.%s has no schema", prefix, key)
			}
			properties[key] = schema
		}
		req := make([]any, 0, len(required))
		for _, r := range required {
			req = append(req, r)
		}
		return map[string]any{"type": "object", "additionalProperties": false, "properties": properties, "required": req}, nil
	}
	definitions := map[string]any{}
	for _, def := range []struct {
		name, prefix string
		keys         []string
		required     []string
	}{
		{"accessRole", "role", roleKeys, []string{"name"}},
		{"accessBinding", "binding", bindingKeys, []string{"name"}},
		{"accessServiceAccount", "account", accountKeys, []string{"name"}},
		{"accessServiceAccountKey", "key", keyKeys, nil},
	} {
		obj, err := object(def.prefix, def.keys, def.required...)
		if err != nil {
			return nil, err
		}
		definitions[def.name] = obj
	}
	list := func(def, text string) map[string]any {
		return map[string]any{"type": "array", "items": map[string]any{"$ref": "#/definitions/" + def}, "description": text}
	}
	properties := map[string]any{
		"apiVersion":       map[string]any{"const": dsl.APIVersion, "description": "always `" + dsl.APIVersion + "`"},
		"kind":             map[string]any{"const": dsl.KindAccess, "description": "always `" + dsl.KindAccess + "`"},
		"roles":            list("accessRole", "the deployment's own roles; a built-in role is never declared"),
		"bindings":         list("accessBinding", "who holds which role, and where"),
		"service_accounts": list("accessServiceAccount", "callers that sign their own assertions"),
		"disabled":         strs("principals refused whatever they are bound to"),
	}
	for _, section := range sections {
		if _, ok := properties[section]; !ok {
			return nil, fmt.Errorf("access schema: section %s has no schema", section)
		}
	}
	return map[string]any{
		"$schema":  dsl.SchemaDialect,
		"$comment": dsl.SchemaComment,
		"title":    "OrkStack access document (" + dsl.APIVersion + ")",
		"description": "The deployment's roles, bindings, service accounts and disabled principals, declared by name (docs/ACCESS.md). " +
			"`orkctl access apply --dry-run` plans it against the stored access document; a schema checks only its shape.",
		"type": "object", "additionalProperties": false, "properties": properties,
		"required":    []any{"apiVersion", "kind"},
		"definitions": definitions,
	}, nil
}
