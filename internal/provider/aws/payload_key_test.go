package aws

import (
	"bytes"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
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

// EncryptDataKey wraps a data key under a KMS key with the same encryption
// context GenerateDataKey binds it by, so DecryptDataKey opens it. KMS is a
// fake here for the request's shape and for faults; Moto answers the real
// round trip (TestIntegration_AWSProvider_RewrapsADataKey).
func TestSession_EncryptDataKey(t *testing.T) {
	var target, auth string
	var sent struct {
		KeyID             string `json:"KeyId"`
		Plaintext         []byte
		EncryptionContext map[string]string
	}
	p := against(t, func(w http.ResponseWriter, r *http.Request) {
		target, auth = r.Header.Get("X-Amz-Target"), r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &sent); err != nil {
			t.Errorf("request body %q: %v", raw, err)
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		fmt.Fprintf(w, `{"CiphertextBlob":%q}`, base64.StdEncoding.EncodeToString([]byte("wrapped-again")))
	})
	s := &session{p: p, who: testAttempt, now: time.Now, keys: keys{id: "ASIASESSION", secret: "b", token: "c", life: time.Hour, asked: time.Now()}}
	plain := bytes.Repeat([]byte{7}, provider.DataKeySize)
	wrapped, err := s.EncryptDataKey(t.Context(), "alias/ork-new", plain)
	if err != nil || string(wrapped) != "wrapped-again" {
		t.Fatalf("EncryptDataKey = %q, %v", wrapped, err)
	}
	if target != "TrentService.Encrypt" || sent.KeyID != "alias/ork-new" || !bytes.Equal(sent.Plaintext, plain) ||
		sent.EncryptionContext[namespaceContext] != "payments" || len(sent.EncryptionContext) != 1 {
		t.Errorf("asked %s %+v", target, sent)
	}
	if !strings.Contains(auth, "ASIASESSION/") {
		t.Error("the call was not signed with the session's keys")
	}
}

// A wrap is refused before KMS is asked for a plaintext that is not a data
// key, and a session of no namespace wraps nothing.
func TestSession_EncryptDataKeyRefusals(t *testing.T) {
	p := against(t, func(http.ResponseWriter, *http.Request) { t.Error("KMS was asked") })
	s := &session{p: p, who: testAttempt, now: time.Now, keys: keys{id: "a", secret: "b", token: "c", life: time.Hour, asked: time.Now()}}
	_, err := s.EncryptDataKey(t.Context(), "alias/a", []byte("short"))
	wantError(t, err, opDataKey, provider.Invalid, codeBadDataKey)
	none := &session{p: p, now: time.Now, keys: keys{id: "a", secret: "b", token: "c", life: time.Hour, asked: time.Now()}}
	_, err = none.EncryptDataKey(t.Context(), "alias/a", make([]byte, provider.DataKeySize))
	wantError(t, err, opDataKey, provider.Invalid, codeNoNamespace)
}

// KMS's faults are classified as a data key's other calls are, and an answer
// with no ciphertext is unavailable, never an empty wrap.
func TestSession_EncryptDataKeyFaults(t *testing.T) {
	for _, tc := range []struct {
		code  string
		class provider.Class
	}{{"AccessDeniedException", provider.Refused}, {"NotFoundException", provider.NotFound}, {"SomethingNew", provider.Unavailable}} {
		code, class := tc.code, tc.class
		p := against(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			w.WriteHeader(400)
			fmt.Fprintf(w, `{"__type":%q,"message":"User: %s on secret-value"}`, code, testRole)
		})
		s := &session{p: p, who: testAttempt, now: time.Now, keys: keys{id: "a", secret: "b", token: "c", life: time.Hour, asked: time.Now()}}
		_, err := s.EncryptDataKey(t.Context(), "alias/a", make([]byte, provider.DataKeySize))
		if got := provider.ClassOf(err); got != class {
			t.Errorf("%s: class %v, want %v (%v)", code, got, class, err)
		}
		if strings.Contains(err.Error(), "role/") || strings.Contains(err.Error(), "secret-value") {
			t.Errorf("the error holds AWS's message: %v", err)
		}
	}
	p := against(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		io.WriteString(w, `{}`)
	})
	s := &session{p: p, who: testAttempt, now: time.Now, keys: keys{id: "a", secret: "b", token: "c", life: time.Hour, asked: time.Now()}}
	_, err := s.EncryptDataKey(t.Context(), "alias/a", make([]byte, provider.DataKeySize))
	wantError(t, err, opDataKey, provider.Unavailable, codeIncomplete)
}
