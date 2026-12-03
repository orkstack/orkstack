package vault

import (
	"strings"
	"testing"
)

// A payload key at Vault is a Transit mount and a key's name.
func TestProvider_ParsePayloadKey(t *testing.T) {
	p := &vaultProvider{}
	for key, ok := range map[string]bool{
		"transit/ork-payments":    true,
		"kv/transit/ork-payments": true,
		"ork-payments":            false,
		"transit/":                false,
		"/ork-payments":           false,
		"transit/../ork":          false,
		"transit/ork payments":    false,
		"transit//ork":            false,
	} {
		if err := p.ParsePayloadKey(key); (err == nil) != ok {
			t.Errorf("ParsePayloadKey(%q) = %v, want ok %t", key, err, ok)
		}
	}
}

// FuzzTransitKey: a Transit payload key that is accepted splits into a mount
// and a name that join back to it, every segment a plain name.
func FuzzTransitKey(f *testing.F) {
	for _, seed := range []string{"transit/ork-payments", "kv/transit/ork-payments", "transit/", "/x", "transit/../ork", "transit//ork"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		mount, name, err := transitKey(key)
		if err != nil {
			return
		}
		if mount+"/"+name != key || strings.Contains(key, "//") || strings.Contains("/"+key+"/", "/../") || strings.Contains("/"+key+"/", "/./") {
			t.Fatalf("%q split as %q / %q", key, mount, name)
		}
	})
}
