package accessdoc

import (
	"reflect"
	"slices"
	"testing"

	"github.com/orkstack/orkstack/internal/dsl"
)

// TestSchema_HoldsTheParsersKeys: the schema is built from the key tables
// the parser reads, so a key the parser accepts is one the schema allows,
// and no other.
func TestSchema_HoldsTheParsersKeys(t *testing.T) {
	s, err := Schema()
	if err != nil {
		t.Fatal(err)
	}
	keysOf := func(obj map[string]any) []string {
		var out []string
		for k := range obj["properties"].(map[string]any) {
			out = append(out, k)
		}
		slices.Sort(out)
		return out
	}
	sorted := func(in ...string) []string { out := slices.Clone(in); slices.Sort(out); return out }
	if got, want := keysOf(s), sorted(append([]string{"apiVersion", "kind"}, sections...)...); !reflect.DeepEqual(got, want) {
		t.Errorf("root keys %v, want %v", got, want)
	}
	if s["additionalProperties"] != false {
		t.Error("the root allows unknown keys")
	}
	defs := s["definitions"].(map[string]any)
	for def, keys := range map[string][]string{"accessRole": roleKeys, "accessBinding": bindingKeys,
		"accessServiceAccount": accountKeys, "accessServiceAccountKey": keyKeys} {
		obj, ok := defs[def].(map[string]any)
		if !ok {
			t.Errorf("no definition %s", def)
			continue
		}
		if got := keysOf(obj); !reflect.DeepEqual(got, sorted(keys...)) {
			t.Errorf("%s keys %v, want %v", def, got, sorted(keys...))
		}
		if obj["additionalProperties"] != false {
			t.Errorf("%s allows unknown keys", def)
		}
	}
	kind := s["properties"].(map[string]any)["kind"].(map[string]any)["const"]
	if kind != dsl.KindAccess {
		t.Errorf("kind const %v", kind)
	}
}
