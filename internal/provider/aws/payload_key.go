package aws

import (
	"context"
	"errors"
	"strings"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	kmssdk "github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"

	"github.com/orkstack/orkstack/internal/provider"
)

// opDataKey is the operation of a data key's make or open.
const opDataKey = "data-key"

var (
	_ provider.PayloadKeys    = (*Provider)(nil)
	_ provider.DataKeySession = (*session)(nil)
)

// ParsePayloadKey checks a KMS payload key: a key's id, its alias, or the
// ARN of either, in this provider's region.
func (p *Provider) ParsePayloadKey(key string) error {
	if !kmsKey.MatchString(key) || hasDotSegment(key) || strings.Contains(key, "..") {
		return errors.New("a KMS payload key is a key's id, its alias (alias/…), or the ARN of either")
	}
	if otherRegion(key, p.region) {
		return errors.New("a KMS payload key's ARN names another region than its provider's")
	}
	return nil
}

// GenerateDataKey makes a 256-bit data key under key, bound to the
// session's namespace by the encryption context ork:namespace.
func (s *session) GenerateDataKey(ctx context.Context, key string) ([]byte, []byte, error) {
	c, binding, err := s.kms(ctx)
	if err != nil {
		return nil, nil, err
	}
	out, err := c.GenerateDataKey(ctx, &kmssdk.GenerateDataKeyInput{KeyId: awssdk.String(key), KeySpec: types.DataKeySpecAes256,
		EncryptionContext: binding})
	if err != nil {
		return nil, nil, classify(opDataKey, err, readClasses)
	}
	if len(out.Plaintext) != provider.DataKeySize || len(out.CiphertextBlob) == 0 {
		clear(out.Plaintext)
		return nil, nil, &provider.Error{Class: provider.Unavailable, Op: opDataKey, Code: codeIncomplete}
	}
	return out.Plaintext, out.CiphertextBlob, nil
}

// codeBadDataKey is a plaintext that is not a data key: it is never sent.
const codeBadDataKey = "InvalidDataKey"

// EncryptDataKey wraps a data key under key with the encryption context
// GenerateDataKey binds a data key by, so that DecryptDataKey opens it for
// the session's namespace. The plaintext is the caller's to clear.
// The request body the SDK builds from it holds a base64 copy that cannot be
// cleared.
func (s *session) EncryptDataKey(ctx context.Context, key string, plaintext []byte) ([]byte, error) {
	if len(plaintext) != provider.DataKeySize {
		return nil, &provider.Error{Class: provider.Invalid, Op: opDataKey, Code: codeBadDataKey}
	}
	c, binding, err := s.kms(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.Encrypt(ctx, &kmssdk.EncryptInput{KeyId: awssdk.String(key), Plaintext: plaintext, EncryptionContext: binding})
	if err != nil {
		return nil, classify(opDataKey, err, readClasses)
	}
	if len(out.CiphertextBlob) == 0 {
		return nil, &provider.Error{Class: provider.Unavailable, Op: opDataKey, Code: codeIncomplete}
	}
	return out.CiphertextBlob, nil
}

// DecryptDataKey opens a data key made under key for the session's
// namespace.
func (s *session) DecryptDataKey(ctx context.Context, key string, wrapped []byte) ([]byte, error) {
	c, binding, err := s.kms(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.Decrypt(ctx, &kmssdk.DecryptInput{KeyId: awssdk.String(key), CiphertextBlob: wrapped, EncryptionContext: binding})
	if err != nil {
		return nil, classify(opDataKey, err, readClasses)
	}
	if len(out.Plaintext) != provider.DataKeySize {
		clear(out.Plaintext)
		return nil, &provider.Error{Class: provider.Unavailable, Op: opDataKey, Code: codeIncomplete}
	}
	return out.Plaintext, nil
}

// kms is a KMS client with the session's keys, and the encryption context
// that binds a data key to its namespace; a session of no namespace makes
// none, since its context would bind a key to none.
func (s *session) kms(ctx context.Context) (*kmssdk.Client, map[string]string, error) {
	if s.who.Namespace == "" {
		return nil, nil, &provider.Error{Class: provider.Invalid, Op: opDataKey, Code: codeNoNamespace}
	}
	k, err := s.young(ctx, opDataKey)
	if err != nil {
		return nil, nil, err
	}
	c := kmssdk.New(kmssdk.Options{Region: s.p.region, BaseEndpoint: override(s.p.endpoint), HTTPClient: s.p.http,
		Retryer: awssdk.NopRetryer{}, Credentials: k.credentials()})
	return c, map[string]string{namespaceContext: s.who.Namespace}, nil
}
