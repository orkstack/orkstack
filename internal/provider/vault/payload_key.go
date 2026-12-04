package vault

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/orkstack/orkstack/internal/provider"
)

// opDataKey is the operation of a data key's make or open.
const opDataKey = "data-key"

var (
	_ provider.PayloadKeys    = (*vaultProvider)(nil)
	_ provider.DataKeySession = (*session)(nil)
)

// transitSegment is one segment of a Transit mount's path or a key's name.
var transitSegment = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}$`)

// transitKey splits a Transit payload key, `<mount>/<name>`, at its last
// "/"; every segment is a plain name.
func transitKey(key string) (mount, name string, err error) {
	i := strings.LastIndex(key, "/")
	if i <= 0 || len(key) > 512 {
		return "", "", errors.New("a Transit payload key is its mount and the key's name, mount/name")
	}
	mount, name = key[:i], key[i+1:]
	for _, seg := range append(strings.Split(mount, "/"), name) {
		if !transitSegment.MatchString(seg) || seg == "." || seg == ".." {
			return "", "", errors.New("a Transit payload key's mount and name are plain names separated by /")
		}
	}
	return mount, name, nil
}

// ParsePayloadKey checks a Transit payload key: its mount and the key's
// name.
func (p *vaultProvider) ParsePayloadKey(key string) error {
	_, _, err := transitKey(key)
	return err
}

// GenerateDataKey makes a 256-bit data key under the Transit key: its
// plaintext and Transit's ciphertext of it, which only that key opens.
func (s *session) GenerateDataKey(ctx context.Context, key string) ([]byte, []byte, error) {
	mount, name, err := transitKey(key)
	if err != nil {
		return nil, nil, failed(provider.Invalid, opDataKey, "reference", err)
	}
	body, err := s.as(ctx, opDataKey, http.MethodPost, mount+"/datakey/plaintext/"+name, map[string]any{"bits": 256})
	if err != nil {
		return nil, nil, err
	}
	var answer struct {
		Data struct {
			Plaintext  string `json:"plaintext"`
			Ciphertext string `json:"ciphertext"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.Data.Ciphertext == "" {
		return nil, nil, failed(provider.Unavailable, opDataKey, "incomplete-answer", nil)
	}
	plain, err := dataKeyOf(answer.Data.Plaintext)
	if err != nil {
		return nil, nil, err
	}
	return plain, []byte(answer.Data.Ciphertext), nil
}

// DecryptDataKey opens a data key the Transit key made.
func (s *session) DecryptDataKey(ctx context.Context, key string, wrapped []byte) ([]byte, error) {
	mount, name, err := transitKey(key)
	if err != nil {
		return nil, failed(provider.Invalid, opDataKey, "reference", err)
	}
	body, err := s.as(ctx, opDataKey, http.MethodPost, mount+"/decrypt/"+name, map[string]any{"ciphertext": string(wrapped)})
	if err != nil {
		return nil, err
	}
	var answer struct {
		Data struct {
			Plaintext string `json:"plaintext"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil {
		return nil, failed(provider.Unavailable, opDataKey, "incomplete-answer", nil)
	}
	return dataKeyOf(answer.Data.Plaintext)
}

// EncryptDataKey wraps a data key under the Transit key: Transit's
// ciphertext of it, which only that key opens. The plaintext is the
// caller's to clear.
func (s *session) EncryptDataKey(ctx context.Context, key string, plaintext []byte) ([]byte, error) {
	mount, name, err := transitKey(key)
	if err != nil {
		return nil, failed(provider.Invalid, opDataKey, "reference", err)
	}
	if len(plaintext) != provider.DataKeySize {
		return nil, failed(provider.Invalid, opDataKey, "data-key-size", nil)
	}
	// The plaintext is the caller's to clear. The base64 string made from it
	// here, and the request body that carries it, are immutable Go strings
	// and cannot be cleared: they live until the garbage collector takes them.
	encoded := base64.StdEncoding.EncodeToString(plaintext)
	body, err := s.as(ctx, opDataKey, http.MethodPost, mount+"/encrypt/"+name, map[string]any{"plaintext": encoded})
	if err != nil {
		return nil, err
	}
	var answer struct {
		Data struct {
			Ciphertext string `json:"ciphertext"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.Data.Ciphertext == "" {
		return nil, failed(provider.Unavailable, opDataKey, "incomplete-answer", nil)
	}
	return []byte(answer.Data.Ciphertext), nil
}

// dataKeyOf is a data key Transit gave in base64: exactly DataKeySize bytes.
func dataKeyOf(encoded string) ([]byte, error) {
	plain, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(plain) != provider.DataKeySize {
		clear(plain)
		return nil, failed(provider.Unavailable, opDataKey, "incomplete-answer", nil)
	}
	return plain, nil
}
