package aws

import (
	"strings"
	"testing"
)

// A payload key at KMS is a key's id, its alias, or the ARN of either, in
// the provider's own region.
func TestProvider_ParsePayloadKey(t *testing.T) {
	p := &Provider{region: "us-east-1"}
	for key, ok := range map[string]bool{
		"alias/ork-payments":                   true,
		"1234abcd-12ab-34cd-56ef-1234567890ab": true,
		"arn:aws:kms:us-east-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab": true,
		"arn:aws:kms:us-east-1:123456789012:alias/ork-payments":                       true,
		"arn:aws:kms:eu-west-1:123456789012:alias/ork-payments":                       false,
		"":              false,
		"ork-payments":  false,
		"alias/../etc":  false,
		"transit/ork-a": false,
	} {
		if err := p.ParsePayloadKey(key); (err == nil) != ok {
			t.Errorf("ParsePayloadKey(%q) = %v, want ok %t", key, err, ok)
		}
	}
}

// FuzzParsePayloadKey: a KMS payload key that is accepted is the key's id,
// its alias or an ARN of this region, and never holds "..".
func FuzzParsePayloadKey(f *testing.F) {
	for _, seed := range []string{"alias/ork-payments", "1234abcd-12ab-34cd-56ef-1234567890ab",
		"arn:aws:kms:us-east-1:123456789012:alias/ork-payments", "arn:aws:kms:eu-west-1:123456789012:alias/x", "alias/../etc", ""} {
		f.Add(seed)
	}
	p := &Provider{region: "us-east-1"}
	f.Fuzz(func(t *testing.T, key string) {
		if p.ParsePayloadKey(key) != nil {
			return
		}
		if !kmsKey.MatchString(key) || strings.Contains(key, "..") || otherRegion(key, p.region) {
			t.Fatalf("%q accepted", key)
		}
	})
}
