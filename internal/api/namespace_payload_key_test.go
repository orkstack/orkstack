package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// keyType is a provider type named as a real one, for the payload key's
// check of which types may hold one.
type keyType struct {
	provider.Type
	name string
}

func (k keyType) Name() string { return k.name }

func (k keyType) New(name string, c *provider.Config) (provider.Provider, error) {
	audience, _ := c.String("audience")
	return typedProvider{name: name, typ: k.name, audience: audience}, nil
}

type typedProvider struct {
	provider.Provider
	name, typ, audience string
}

func (p typedProvider) Name() string        { return p.name }
func (p typedProvider) Type() string        { return p.typ }
func (p typedProvider) Audience() string    { return p.audience }
func (p typedProvider) LoginScheme() string { return "auth" }

// payloadKeyProviders declares kms (aws), transit (vault) and certs (a type
// that holds no payload key).
func payloadKeyProviders(t *testing.T) provider.Set {
	t.Helper()
	set, err := provider.ParseWith([]byte("providers:\n"+
		"  kms:\n    type: aws\n    audience: sts.amazonaws.com\n"+
		"  transit:\n    type: vault\n    audience: vault\n"+
		"  certs:\n    type: other\n    audience: certs\n"),
		map[string]provider.Type{"aws": keyType{name: "aws"}, "vault": keyType{name: "vault"}, "other": keyType{name: "other"}})
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// withPayloadKey is ns asking for key, with nothing else changed.
func withPayloadKey(ns *orkstackv1.Namespace, key *orkstackv1.PayloadEncryption) *orkstackv1.Namespace {
	next := proto.Clone(ns).(*orkstackv1.Namespace)
	if next.Identity == nil {
		next.Identity = &orkstackv1.NamespaceIdentity{}
	}
	next.Identity.PayloadEncryption = key
	return next
}

// A namespace selects a payload key in its identity policy: one the
// deployment's payload_encryption.allowed_keys lists, of a declared provider
// that can hold one, with encryption enabled. It reads back, and clearing
// it is an update with none. Every refusal names what to change.
func TestUpdateNamespace_SelectsAPayloadKey(t *testing.T) {
	ctx := context.Background()
	s, _, _ := policyService(t)
	s.providers = payloadKeyProviders(t)
	s.payloadEncryptionEnabled = true
	allowed, err := ParseAllowedPayloadKeys([]string{"kms arn:aws:iam::123456789012:role/ork-* alias/ork-*", "transit ork-* transit/ork-*"})
	if err != nil {
		t.Fatal(err)
	}
	s.allowedPayloadKeys = allowed
	update := func(key *orkstackv1.PayloadEncryption) (*orkstackv1.Namespace, error) {
		resp, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
			Namespace: withPayloadKey(getNS(t, s, "payments"), key)}))
		if err != nil {
			return nil, err
		}
		return resp.Msg.GetNamespace(), nil
	}

	for name, tc := range map[string]struct {
		key     *orkstackv1.PayloadEncryption
		code    connect.Code
		refused string
	}{
		"not a declared provider": {key: &orkstackv1.PayloadEncryption{Provider: "nope", Principal: "ork-a", Key: "transit/ork-a"},
			code: connect.CodeInvalidArgument, refused: "not a declared provider"},
		"a provider that holds no payload key": {key: &orkstackv1.PayloadEncryption{Provider: "certs", Principal: "ork-a", Key: "x"},
			code: connect.CodeInvalidArgument, refused: "aws or vault"},
		"a key the deployment does not list": {key: &orkstackv1.PayloadEncryption{Provider: "transit", Principal: "ork-a", Key: "transit/other"},
			code: connect.CodeFailedPrecondition, refused: "payload_encryption.allowed_keys"},
		"a principal the deployment does not list": {key: &orkstackv1.PayloadEncryption{Provider: "kms",
			Principal: "arn:aws:iam::999999999999:role/ork-a", Key: "alias/ork-a"},
			code: connect.CodeFailedPrecondition, refused: "payload_encryption.allowed_keys"},
		"a field left empty": {key: &orkstackv1.PayloadEncryption{Provider: "transit", Key: "transit/ork-a"},
			code: connect.CodeInvalidArgument, refused: "principal"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := update(tc.key)
			if connect.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("= %v, want %v naming %q", err, tc.code, tc.refused)
			}
		})
	}

	key := &orkstackv1.PayloadEncryption{Provider: "kms", Principal: "arn:aws:iam::123456789012:role/ork-payments", Key: "alias/ork-payments"}
	if _, err := update(key); err != nil {
		t.Fatal(err)
	}
	got := getNS(t, s, "payments").GetIdentity().GetPayloadEncryption()
	if got.GetProvider() != key.Provider || got.GetPrincipal() != key.Principal || got.GetKey() != key.Key {
		t.Fatalf("read back %v, want %v", got, key)
	}
	if _, err := update(nil); err != nil {
		t.Fatal(err)
	}
	if got := getNS(t, s, "payments").GetIdentity().GetPayloadEncryption(); got != nil {
		t.Fatalf("cleared, it reads back %v", got)
	}

	s.payloadEncryptionEnabled = false
	if _, err := update(key); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "payload_encryption.enabled") {
		t.Fatalf("with encryption off = %v, want FailedPrecondition naming payload_encryption.enabled", err)
	}
}

// payload_encryption.allowed_keys: each entry is a provider, a principal
// pattern and a key pattern, in the `*` grammar secrets use; an entry of
// another shape refuses the boot, naming it.
func TestParseAllowedPayloadKeys(t *testing.T) {
	for _, bad := range []string{"kms", "kms role", "kms role key extra", " ", "Kms role key"} {
		if _, err := ParseAllowedPayloadKeys([]string{bad}); err == nil || !strings.Contains(err.Error(), "payload_encryption.allowed_keys") {
			t.Errorf("%q = %v, want a refusal naming the setting", bad, err)
		}
	}
	keys, err := ParseAllowedPayloadKeys([]string{"kms role/* key/*"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		provider, principal, key string
		ok                       bool
	}{
		{"kms", "role/a", "key/b", true},
		{"kms", "role/a/b", "key/b", false}, // * never crosses /
		{"other", "role/a", "key/b", false},
		{"kms", "role/a", "nokey", false},
	} {
		if got := keys.Allows(tc.provider, tc.principal, tc.key); got != tc.ok {
			t.Errorf("Allows(%q, %q, %q) = %t, want %t", tc.provider, tc.principal, tc.key, got, tc.ok)
		}
	}
}

// A namespace's read shows its payload key's state as this engine has it:
// whether it admits new runs, its current data key, and since when.
func TestGetNamespace_ShowsThePayloadKeysState(t *testing.T) {
	ctx := context.Background()
	s, _, _ := policyService(t)
	s.providers = payloadKeyProviders(t)
	s.payloadEncryptionEnabled = true
	s.allowedPayloadKeys, _ = ParseAllowedPayloadKeys([]string{"kms * alias/*"})
	key := &orkstackv1.PayloadEncryption{Provider: "kms", Principal: "role", Key: "alias/ork-payments"}
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: withPayloadKey(getNS(t, s, "payments"), key)})); err != nil {
		t.Fatal(err)
	}
	w := newDataKeysWorld(t)
	s.payloadDataKeys = w.keys
	if got := getNS(t, s, "payments").GetIdentity().GetPayloadEncryption(); got.GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_UNSPECIFIED {
		t.Fatalf("before any key was asked for: %v", got)
	}
	id, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatal(err)
	}
	got := getNS(t, s, "payments").GetIdentity().GetPayloadEncryption()
	if got.GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_ADMITS || got.GetCurrentKeyId() != id || got.GetKey() != key.Key {
		t.Fatalf("read back %v", got)
	}
}

// The token the engine logs in to a namespace's provider with is its key
// user's, signed by the engine's issuer: the namespace's subject and id and
// the provider's audience, for ten minutes.
func TestService_SignsTheKeyUsersToken(t *testing.T) {
	s := newAccessService(t)
	s.issuer = signingIssuer(t)
	tok, err := s.keyUserToken(context.Background(), "payments", "ns_x", "sts.amazonaws.com")
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("token %q is not a JWS", tok)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"sub":"ork:namespace:payments:payload-keys"`, `"aud":"sts.amazonaws.com"`, `"ork_namespace_id":"ns_x"`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("claims %s lack %s", raw, want)
		}
	}
	s.issuer = nil
	if _, err := s.keyUserToken(context.Background(), "payments", "ns_x", "aud"); err == nil {
		t.Fatal("an engine with no issuer signed a token")
	}
}

// signingIssuer is an issuer whose key signs at once: no activation delay,
// and nothing published to verify first.
func signingIssuer(t *testing.T) *identity.Issuer {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(k)
	if err != nil {
		t.Fatal(err)
	}
	store, err := artifacts.NewPublishedKeysStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	i, err := identity.New(identity.Config{URL: "https://ork-id.acme.dev", Keys: []*jwt.Signer{signer}, Algorithm: jwt.ES256,
		Engine: "e1"}, store, noLiveIssuer{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := i.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := i.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	return i
}

// An update that leaves the namespace's payload key as it is is not held to
// allowed_keys again: a key the deployment stopped listing does not block
// the rest of the namespace's policy.
func TestUpdateNamespace_AnUnchangedPayloadKeyIsNotCheckedAgain(t *testing.T) {
	ctx := context.Background()
	s, _, _ := policyService(t)
	s.providers = payloadKeyProviders(t)
	s.payloadEncryptionEnabled = true
	s.allowedPayloadKeys, _ = ParseAllowedPayloadKeys([]string{"kms * alias/*"})
	key := &orkstackv1.PayloadEncryption{Provider: "kms", Principal: "role", Key: "alias/ork-payments"}
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: withPayloadKey(getNS(t, s, "payments"), key)})); err != nil {
		t.Fatal(err)
	}
	s.allowedPayloadKeys = nil
	next := getNS(t, s, "payments")
	next.Identity.Audiences = []string{"vault"}
	if _, err := s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{Namespace: next})); err != nil {
		t.Fatalf("an update of the audiences alone = %v", err)
	}
}

// FuzzParseAllowedPayloadKeys: an entry is three fields, the first a
// provider's name, or it is refused; one accepted allows its own fields.
func FuzzParseAllowedPayloadKeys(f *testing.F) {
	for _, seed := range []string{"kms role/* key/*", "kms", "kms role key extra", " ", "Kms role key", "transit ork-* transit/ork-*"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, entry string) {
		keys, err := ParseAllowedPayloadKeys([]string{entry})
		if err != nil {
			return
		}
		if len(keys) != 1 || !providerName.MatchString(keys[0].Provider) || keys[0].Principal == "" || keys[0].Key == "" {
			t.Fatalf("%q parsed as %+v", entry, keys)
		}
		if !strings.Contains(keys[0].Principal, "*") && !strings.Contains(keys[0].Key, "*") &&
			!keys.Allows(keys[0].Provider, keys[0].Principal, keys[0].Key) {
			t.Fatalf("%q does not allow its own literal fields", entry)
		}
	})
}

// listedSchedules is a schedule controller that lists what a test says and
// is asked nothing else.
type listedSchedules struct {
	ScheduleController
	names []string
	err   error
}

func (l listedSchedules) List(context.Context, string, func(id, name, orkflow string) bool) ([]engine.ScheduleView, error) {
	views := make([]engine.ScheduleView, 0, len(l.names))
	for _, n := range l.names {
		views = append(views, engine.ScheduleView{Name: n})
	}
	return views, l.err
}

// A namespace that holds schedules cannot select a payload key: their
// stored actions keep their runs' input in plaintext. The refusal names
// them; a list that cannot be read refuses too; one with none selects.
func TestUpdateNamespace_AKeyIsNotSelectedOverSchedules(t *testing.T) {
	ctx := context.Background()
	key := &orkstackv1.PayloadEncryption{Provider: "transit", Principal: "ork-a", Key: "transit/ork-a"}
	for name, tc := range map[string]struct {
		schedules listedSchedules
		code      connect.Code
		words     []string
	}{
		"two schedules": {schedules: listedSchedules{names: []string{"nightly", "hourly"}},
			code: connect.CodeFailedPrecondition, words: []string{reasonScheduleNotEncrypted, "nightly", "hourly"}},
		"twelve schedules": {schedules: listedSchedules{names: []string{"s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10", "s11", "s12"}},
			code: connect.CodeFailedPrecondition, words: []string{"s10", "and 2 more"}},
		"a list that cannot be read": {schedules: listedSchedules{err: errors.New("cluster away")},
			code: connect.CodeUnavailable, words: []string{"could not be listed"}},
		"none": {},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, _ := policyService(t)
			s.providers = payloadKeyProviders(t)
			s.payloadEncryptionEnabled = true
			allowed, err := ParseAllowedPayloadKeys([]string{"transit ork-* transit/ork-*"})
			if err != nil {
				t.Fatal(err)
			}
			s.allowedPayloadKeys = allowed
			s.schedules = tc.schedules
			_, err = s.UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
				Namespace: withPayloadKey(getNS(t, s, "payments"), key)}))
			if tc.code == 0 {
				if err != nil {
					t.Fatalf("a namespace with no schedules is refused: %v", err)
				}
				return
			}
			if connect.CodeOf(err) != tc.code {
				t.Fatalf("= %v, want %v", err, tc.code)
			}
			for _, w := range tc.words {
				if !strings.Contains(err.Error(), w) {
					t.Fatalf("= %v, want it to name %q", err, w)
				}
			}
		})
	}
}
