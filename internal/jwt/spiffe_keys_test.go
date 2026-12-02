package jwt

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
	"testing"

	jose "github.com/go-jose/go-jose/v4"
)

// spiffeHelperBundle is the JWT bundle file spiffe-helper 0.12.1 wrote in
// E63-0's run 2 of TestIntegration_SPIREWritesJWTSVIDs: a JSON object of
// trust domain to the standard base64 of a JWK set whose one key carries no
// use. Its README describes another shape; this is what it writes.
const spiffeHelperBundle = `{"orkstack.test":"eyJrZXlzIjpbeyJrdHkiOiJFQyIsImtpZCI6IkRjMTRTZVdmeEVyM2tmZGszVzhENGN3S1NtMHVkR216IiwiY3J2IjoiUC0yNTYiLCJ4IjoiaWZIYXpvVnZMQl9HQW5fdHhaemtsYVFvY0VuUEk0NjhKbDdTdDBXVFlzVSIsInkiOiJVNEt2QnVpX1NQT1VHM210Uk1UWXVMQXFHZS1VRXE1YmpiQXJHRDVsdjBZIn1dfQ=="}`

const spiffeHelperKid = "Dc14SeWfxEr3kfdk3W8D4cwKSm0udGmz"

// withUse rewrites a JWK entry's use, or drops it when use is empty.
func withUse(entry, use string) string {
	if use == "" {
		return strings.Replace(entry, `"use":"sig",`, "", 1)
	}
	return strings.Replace(entry, `"use":"sig"`, `"use":"`+use+`"`, 1)
}

func wrapped(td, jwks string) string {
	return `{"` + td + `":"` + base64.StdEncoding.EncodeToString([]byte(jwks)) + `"}`
}

func TestParseSPIFFEKeySet(t *testing.T) {
	t.Run("reads the file spiffe-helper writes", func(t *testing.T) {
		set, err := ParseSPIFFEKeySet([]byte(spiffeHelperBundle), "orkstack.test")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := set.Lookup(spiffeHelperKid); !ok || set.Len() != 1 {
			t.Fatalf("kept %v; want only %s", set.KeyIDs(), spiffeHelperKid)
		}
	})

	jwtSVID := withUse(jwkEntry(t, "jwt", ""), "jwt-svid")
	noUse := withUse(jwkEntry(t, "none", ""), "")
	sig := jwkEntry(t, "sig", "")
	x509SVID := withUse(jwkEntry(t, "x509", ""), "x509-svid")
	enc := withUse(jwkEntry(t, "enc", ""), "enc")
	inner := `{"keys":[` + strings.Join([]string{jwtSVID, noUse, sig, x509SVID, enc}, ",") + `]}`
	wantKept := []string{"jwt", "none", "sig"}
	federated := `{"other.org":"` + base64.StdEncoding.EncodeToString([]byte(`{"keys":[`+withUse(jwkEntry(t, "fed", ""), "")+`]}`)) + `",` +
		strings.TrimPrefix(wrapped("example.org", inner), "{")

	for name, doc := range map[string]string{
		"a SPIFFE bundle, as SPIRE's bundle endpoint serves it": inner,
		"spiffe-helper's base64 wrapper":                        wrapped("example.org", inner),
		"the wrapper beside a federated trust domain":           federated,
	} {
		t.Run(name, func(t *testing.T) {
			set, err := ParseSPIFFEKeySet([]byte(doc), "example.org")
			if err != nil {
				t.Fatal(err)
			}
			wantKept := wantKept
			if !strings.Contains(name, "wrapper") {
				wantKept = []string{"jwt", "sig"} // a bundle's key says its use
			}
			if set.Len() != len(wantKept) {
				t.Fatalf("kept %v; want %v", set.KeyIDs(), wantKept)
			}
			for _, kid := range wantKept {
				if _, ok := set.Lookup(kid); !ok {
					t.Errorf("%s not kept", kid)
				}
			}
			for _, kid := range []string{"x509", "enc", "fed"} {
				if _, ok := set.Lookup(kid); ok {
					t.Errorf("%s kept: an x509-svid key, another use or another trust domain's key never verifies a token", kid)
				}
			}
		})
	}

	t.Run("refuses", func(t *testing.T) {
		for name, tc := range map[string]struct{ doc, td string }{
			"no trust domain asked":           {spiffeHelperBundle, ""},
			"the trust domain absent":         {spiffeHelperBundle, "example.org"},
			"an empty object":                 {`{}`, "orkstack.test"},
			"the value not a string":          {`{"orkstack.test":{"keys":[]}}`, "orkstack.test"},
			"the value not standard base64":   {`{"orkstack.test":"` + base64.RawURLEncoding.EncodeToString([]byte(inner)) + `"}`, "orkstack.test"},
			"the value not base64":            {`{"orkstack.test":"%%%"}`, "orkstack.test"},
			"the decoded value not a key set": {wrapped("orkstack.test", `{}`), "orkstack.test"},
			"a wrapper inside the wrapper":    {wrapped("orkstack.test", spiffeHelperBundle), "orkstack.test"},
			"private key material inside":     {wrapped("orkstack.test", `{"keys":[{"kty":"oct","kid":"h","k":"AyM1SysPpbyDfgZld3umj1qzKObwVMkoqQ-EstJQLr8"}]}`), "orkstack.test"},
			"duplicate trust domains":         {`{"orkstack.test":"","orkstack.test":""}`, "orkstack.test"},
			"not an object":                   {`[]`, "orkstack.test"},
			"too many bytes":                  {`{"orkstack.test":"` + strings.Repeat("A", MaxKeySetBytes) + `"}`, "orkstack.test"},
		} {
			_, err := ParseSPIFFEKeySet([]byte(tc.doc), tc.td)
			if err == nil {
				t.Errorf("%s: accepted", name)
				continue
			}
			if name == "the trust domain absent" && !strings.Contains(err.Error(), `"example.org"`) {
				t.Errorf("%s: %v does not name the trust domain", name, err)
			}
		}
	})

	t.Run("the plain parser still refuses spiffe-helper's file", func(t *testing.T) {
		if _, err := ParseKeySet([]byte(spiffeHelperBundle)); err == nil {
			t.Fatal("ParseKeySet read the wrapper; only an attests: spiffe entry may")
		}
	})
}

// FuzzParseSPIFFEKeySet holds the SPIFFE parser to its one promise: every key
// it keeps is the key of an entry, under the same kid, whose use is
// "jwt-svid", "sig" or absent, in the set it was asked to read. So an
// x509-svid key, another use's key or another trust domain's key never
// verifies a token, whatever the document. Seeded with spiffe-helper 0.12.1's
// file from E63-0's run 2.
func FuzzParseSPIFFEKeySet(f *testing.F) {
	f.Add([]byte(spiffeHelperBundle), "orkstack.test")
	f.Add([]byte(spiffeHelperBundle), "example.org")
	f.Add([]byte(wrapped("example.org", `{"keys":[{"kty":"EC","kid":"x","use":"x509-svid","crv":"P-256","x":"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU","y":"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"}]}`)), "example.org")
	f.Add([]byte(rfcA3Key), "example.org")
	f.Add([]byte(`{"keys":[{"kty":"EC","kid":"a3","use":"jwt-svid","crv":"P-256","x":"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU","y":"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"},{"kty":"EC","kid":"a3","use":"x509-svid","crv":"P-256","x":"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU","y":"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"}]}`), "example.org")
	f.Add([]byte(`{}`), "")
	f.Fuzz(func(t *testing.T, raw []byte, td string) {
		set, err := ParseSPIFFEKeySet(raw, td)
		if err != nil {
			return
		}
		if td == "" {
			t.Fatal("read a key set for no trust domain")
		}
		if set.Len() > MaxKeySetKeys {
			t.Fatalf("kept %d keys", set.Len())
		}
		doc := raw
		members, err := decodeObject(raw)
		if err != nil {
			t.Fatalf("accepted a document that is not one object: %v", err)
		}
		_, bundle := members["keys"]
		if !bundle {
			encoded, _, err := stringMember(members, td)
			if err != nil {
				t.Fatal(err)
			}
			if doc, err = base64.StdEncoding.Strict().DecodeString(encoded); err != nil {
				t.Fatalf("accepted a bundle that is not standard base64: %v", err)
			}
		}
		allowed := map[string][]string{} // kid -> thumbprints of entries with a use that counts
		var top map[string]jsontext.Value
		if err := json.Unmarshal(doc, &top); err != nil {
			t.Fatal(err)
		}
		var entries []jsontext.Value
		if err := json.Unmarshal(top["keys"], &entries); err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			fields, err := decodeObject(entry)
			if err != nil {
				continue
			}
			kid, _, _ := stringMember(fields, "kid")
			use, _, uErr := stringMember(fields, "use")
			if uErr != nil || (use != "" && use != "sig" && use != "jwt-svid") || (bundle && use == "") {
				continue
			}
			var jwk jose.JSONWebKey
			if jwk.UnmarshalJSON(entry) != nil {
				continue
			}
			if tp, err := (PublicKey{key: jwk.Key}).Thumbprint(); err == nil {
				allowed[kid] = append(allowed[kid], tp)
			}
		}
		for kid, k := range set.keys {
			if kid == "" || checkPublic(k.key) != nil {
				t.Fatalf("kept unusable key %q", kid)
			}
			tp, err := k.Thumbprint()
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, want := range allowed[kid] {
				found = found || want == tp
			}
			if !found {
				t.Fatalf("kept %q, a key no entry of a counting use published under that kid", kid)
			}
		}
	})
}

// TestParseSPIFFEKeySet_Uses: a SPIFFE bundle's keys say their use, so in the
// bundle form a key with none is not a JWT authority (an x509 authority with
// its use stripped never verifies a token); spiffe-helper's wrapper holds JWT
// authorities only, with no use. A use that is not a string is never kept.
func TestParseSPIFFEKeySet_Uses(t *testing.T) {
	noUse := withUse(jwkEntry(t, "none", ""), "")
	jwtSVID := withUse(jwkEntry(t, "jwt", ""), "jwt-svid")
	bundle := `{"keys":[` + noUse + "," + jwtSVID + `]}`
	set, err := ParseSPIFFEKeySet([]byte(bundle), "example.org")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := set.Lookup("none"); ok || set.Len() != 1 {
		t.Fatalf("bundle form kept %v; want only jwt", set.KeyIDs())
	}
	set, err = ParseSPIFFEKeySet([]byte(wrapped("example.org", bundle)), "example.org")
	if err != nil || set.Len() != 2 {
		t.Fatalf("wrapper form kept %v, %v; want both", set.KeyIDs(), err)
	}
	odd := strings.Replace(jwkEntry(t, "odd", ""), `"use":"sig"`, `"use":7`, 1)
	plain, err := ParseKeySet([]byte(`{"keys":[` + odd + `]}`))
	if err != nil || plain.Len() != 0 {
		t.Fatalf("a use that is not a string: kept %v, %v", plain.KeyIDs(), err)
	}
}
