package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// payloadKeyTypes are the provider types that can hold a namespace's
// payload key: a KMS key, or a Transit key (docs/PAYLOAD_ENCRYPTION.md).
var payloadKeyTypes = []string{"aws", "vault"}

// AllowedPayloadKey is one entry of payload_encryption.allowed_keys: a
// declared provider, and patterns of the principal and the key a namespace
// may select there, in the `*` grammar secrets use (dsl.MatchPattern).
type AllowedPayloadKey struct {
	Provider, Principal, Key string
}

// AllowedPayloadKeys is payload_encryption.allowed_keys. Empty allows none.
type AllowedPayloadKeys []AllowedPayloadKey

// providerName is a declared provider's name, as an entry names it.
var providerName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

// ParseAllowedPayloadKeys reads payload_encryption.allowed_keys: each entry
// is three fields separated by spaces, the provider, the principal pattern
// and the key pattern (an ARN holds ":" but no space). An entry of another
// shape is refused, naming it.
func ParseAllowedPayloadKeys(entries []string) (AllowedPayloadKeys, error) {
	var out AllowedPayloadKeys
	for _, e := range entries {
		f := strings.Fields(e)
		if len(f) != 3 || !providerName.MatchString(f[0]) {
			return nil, fmt.Errorf("payload_encryption.allowed_keys (ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS): %q is not "+
				"a provider, a principal pattern and a key pattern, separated by spaces", e)
		}
		out = append(out, AllowedPayloadKey{Provider: f[0], Principal: f[1], Key: f[2]})
	}
	return out, nil
}

// Allows reports whether an entry lists the provider, principal and key.
func (a AllowedPayloadKeys) Allows(provider, principal, key string) bool {
	return slices.ContainsFunc(a, func(e AllowedPayloadKey) bool {
		return e.Provider == provider && dsl.MatchPattern(e.Principal, principal) && dsl.MatchPattern(e.Key, key)
	})
}

// payloadKeyOf is the payload key a namespace's identity field asks for;
// nil for none, which is how one is cleared.
func payloadKeyOf(p *orkstackv1.PayloadEncryption) *artifacts.PayloadKey {
	if p == nil || p.GetProvider() == "" && p.GetPrincipal() == "" && p.GetKey() == "" {
		return nil
	}
	return &artifacts.PayloadKey{Provider: p.GetProvider(), Principal: p.GetPrincipal(), Key: p.GetKey()}
}

// checkPayloadKey refuses a payload key the deployment does not allow:
// encryption off, a provider not declared or of a type that holds none, a
// field left empty, or a key payload_encryption.allowed_keys does not list.
// None is always allowed, so a key can always be cleared.
func (s *Service) checkPayloadKey(namespace string, k *artifacts.PayloadKey) error {
	if k == nil {
		return nil
	}
	if !s.payloadEncryptionEnabled {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"namespace %q: selecting a payload key needs payload encryption in force on the engines, and this one says %s (docs/PAYLOAD_ENCRYPTION.md)", namespace, s.payloadUnavailable()))
	}
	if k.Provider == "" || k.Principal == "" || k.Key == "" {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"namespace %q: a payload key needs a provider, a principal and a key", namespace))
	}
	p, ok := s.providers.ByName(k.Provider)
	if !ok {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"namespace %q: payload key provider %q is not a declared provider (ORK_PROVIDERS)", namespace, k.Provider))
	}
	if !slices.Contains(payloadKeyTypes, p.Type()) {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf(
			"namespace %q: payload key provider %q is of type %s; a payload key is held by a provider of type aws or vault",
			namespace, k.Provider, p.Type()))
	}
	if pk, ok := p.(provider.PayloadKeys); ok {
		if err := pk.ParsePayloadKey(k.Key); err != nil {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace %q: payload key %q: %w", namespace, k.Key, err))
		}
	}
	if !s.allowedPayloadKeys.Allows(k.Provider, k.Principal, k.Key) {
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"namespace %q: payload key %s %s %s is not one the deployment's payload_encryption.allowed_keys lists",
			namespace, k.Provider, k.Principal, k.Key))
	}
	return nil
}

// fillPayloadKeyState sets the output fields of ns's payload key from this
// engine's data keys (PayloadDataKeys.State): nothing before it asked for
// one, or where it holds none.
func (s *Service) fillPayloadKeyState(ns *orkstackv1.Namespace) {
	pe := ns.GetIdentity().GetPayloadEncryption()
	if pe == nil || s.payloadDataKeys == nil {
		return
	}
	st := s.payloadDataKeys.State(ns.GetName())
	if st == nil {
		return
	}
	pe.State, pe.StateCode, pe.StateSince = st.GetState(), st.GetStateCode(), st.GetStateSince()
	pe.CurrentKeyId, pe.CurrentKeySince = st.GetCurrentKeyId(), st.GetCurrentKeySince()
}

// PayloadKeyStore keeps the namespaces' wrapped data keys (artifacts.RecordStore):
// written once, read back, listed, and rewritten by compare-and-swap by a
// rewrap alone; and each namespace's rotate-after stamp.
type PayloadKeyStore interface {
	WritePayloadKey(ctx context.Context, r artifacts.PayloadKeyRecord) error
	ReadPayloadKey(ctx context.Context, namespace, id string) (artifacts.PayloadKeyRecord, bool, error)
	ListPayloadKeys(ctx context.Context, namespace string) ([]artifacts.PayloadKeyRecord, error)
	CountPayloadKeys(ctx context.Context, namespace string) (int, error)
	ReadPayloadKeyVersion(ctx context.Context, namespace, id string) (artifacts.PayloadKeyRecord, string, bool, error)
	RewritePayloadKey(ctx context.Context, next artifacts.PayloadKeyRecord, version string) error
	ReadPayloadKeyRotateAfter(ctx context.Context, namespace string) (time.Time, bool, error)
	RotatePayloadKeyAfter(ctx context.Context, namespace string, at time.Time) (time.Time, error)
}

// newPayloadDataKeys is the data keys of an engine with payload encryption
// on: nil when it is off, or with no issuer to sign the key user's token or
// no store for the keys, since then no key can be made.
func (s *Service) newPayloadDataKeys(store PayloadKeyStore, rotate time.Duration) *PayloadDataKeys {
	if !s.payloadEncryptionEnabled || s.issuer == nil || store == nil {
		return nil
	}
	allowed := func(k artifacts.PayloadKey) bool { return s.allowedPayloadKeys.Allows(k.Provider, k.Principal, k.Key) }
	return &PayloadDataKeys{Policy: s.payloadKeyPolicy, Provider: s.providers.ByName, Allowed: allowed, Token: s.keyUserToken,
		Store: store, Rotate: rotate, By: s.engineBuild, Now: time.Now, Log: s.logger,
		PolicyRead: func(ctx context.Context, namespace string) (*artifacts.PayloadKey, string, error) {
			return s.payloadKeyPolicyOf(ctx, namespace, false)
		}}
}

// payloadKeyPolicy is a namespace's payload key and its id, made if it has
// none: a run of it is about to be admitted.
func (s *Service) payloadKeyPolicy(ctx context.Context, namespace string) (*artifacts.PayloadKey, string, error) {
	return s.payloadKeyPolicyOf(ctx, namespace, true)
}

// payloadKeyPolicyOf is payloadKeyPolicy, and with ensure false a read that
// makes no namespace id: the id is then the one stored, or empty.
func (s *Service) payloadKeyPolicyOf(ctx context.Context, namespace string, ensure bool) (*artifacts.PayloadKey, string, error) {
	ns, err := s.namespace(ctx, namespace)
	if err != nil {
		return nil, "", err
	}
	policy, err := s.namespacePolicy(ctx, ns)
	if err != nil {
		return nil, "", err
	}
	// The id is made only for a namespace whose runs are sealed: one that
	// selects no key writes nothing on a submit.
	if policy.PayloadKey == nil {
		return nil, "", nil
	}
	id, err := s.namespaceID(ctx, ns.GetName(), ensure)
	if err != nil {
		return nil, "", err
	}
	return policy.PayloadKey, id, nil
}

// keyUserToken signs the namespace's key user a token for audience with the
// engine's issuer (identity.BuildPayloadKeyClaims).
func (s *Service) keyUserToken(_ context.Context, namespace, namespaceID, audience string) (string, error) {
	if s.issuer == nil {
		return "", errors.New("payload encryption needs identity.issuer: no issuer signs the key user's token")
	}
	signer, err := s.issuer.Signer()
	if err != nil {
		return "", fmt.Errorf("no signing key is eligible: %w", err)
	}
	var jti [16]byte
	if _, err := rand.Read(jti[:]); err != nil {
		return "", err
	}
	claims, err := identity.BuildPayloadKeyClaims(identity.PayloadKeyClaimsInput{Issuer: s.issuer.URL(),
		Deployment: s.system.DeploymentName, Namespace: namespace, NamespaceID: namespaceID, Audience: audience,
		SubjectFormat: string(s.issuer.SubjectFormat()), TrustDomain: s.issuer.TrustDomain(), Now: time.Now(),
		JTI: hex.EncodeToString(jti[:])})
	if err != nil {
		return "", err
	}
	return signer.Sign("JWT", claims)
}

// payloadUnavailable is this engine's reason no namespace may select a key,
// as GetSystemInfo reports it: what is missing and the setting that supplies
// it (docs/REASONS.md). A Service that was given none says encryption is off.
func (s *Service) payloadUnavailable() string {
	if why := s.system.PayloadEncryptionUnavailable; why != "" {
		return why
	}
	return "payload encryption is off"
}
