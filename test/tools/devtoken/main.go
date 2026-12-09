// Command devtoken is the development stack's token issuer, for
// `make up` (CONTRIBUTING.md, "The development stack"): a key pair
// made once under a directory, its public half published as a JWK set the
// engine trusts as the issuer `dev` (auth.issuers with jwks_file), and tokens
// signed with it.
//
//	devtoken init -dir .data/identity
//	devtoken sign -dir .data/identity -iss orkstack-dev -aud orkstack \
//		-sub dev-admin -ttl 720h -out .data/identity/admin.token
//	devtoken sign ... -sub orker-1 -claim orker_id=orker-1 -out .data/identity/orker.token
//	devtoken quickstart -dir /identity -admin-dir /admin -orker-dir /orker \
//		-dex-dir /dex -public-dir /public -orker-id quickstart -uid 65532
//
// It is a development tool: its key lives on the developer's disk and
// signs whatever it is asked to.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/jwt"
)

const (
	keyFile  = "dev-issuer.key"
	jwksFile = "dev-issuer.jwks.json"
	// engineKeyFile is the engine's own signing key
	// (identity.signing.key_files), which enforce requires.
	engineKeyFile = "engine-signing.key"
	// enginePublicFile is that key's public half as PEM: what the stack's
	// Vault verifies task identity tokens with (scripts/dev-seed.sh).
	enginePublicFile = "engine-signing.pub.pem"
)

func main() {
	if len(os.Args) < 2 {
		fail(errors.New("usage: devtoken init|sign|quickstart [flags]"))
	}
	switch os.Args[1] {
	case "init":
		fs := flag.NewFlagSet("init", flag.ExitOnError)
		dir := fs.String("dir", "", "the directory that holds the key pair")
		_ = fs.Parse(os.Args[2:])
		fail(initKeys(*dir))
	case "sign":
		fs := flag.NewFlagSet("sign", flag.ExitOnError)
		var o signOptions
		dir := fs.String("dir", "", "the directory that holds the key pair")
		fs.StringVar(&o.issuer, "iss", "", "the token's iss")
		fs.StringVar(&o.audience, "aud", "", "the token's aud")
		fs.StringVar(&o.subject, "sub", "", "the token's sub")
		fs.DurationVar(&o.ttl, "ttl", 30*24*time.Hour, "how long the token lives")
		fs.StringVar(&o.out, "out", "", "the file the token is written to, mode 0600")
		var extra multi
		fs.Var(&extra, "claim", "a further claim as name=value (repeatable)")
		_ = fs.Parse(os.Args[2:])
		o.claims = map[string]string{}
		for _, kv := range extra {
			name, value, ok := strings.Cut(kv, "=")
			if !ok || name == "" {
				fail(fmt.Errorf("-claim %q is not name=value", kv))
			}
			o.claims[name] = value
		}
		fail(signToken(*dir, o))
	case "quickstart":
		fs := flag.NewFlagSet("quickstart", flag.ExitOnError)
		var o quickstartOptions
		fs.StringVar(&o.dir, "dir", "", "the directory that holds the keys and the sign-in key, the engine's alone")
		fs.StringVar(&o.adminDir, "admin-dir", "", "the directory the admin's token is written to")
		fs.StringVar(&o.orkerDir, "orker-dir", "", "the directory the Orker's token is written to")
		fs.StringVar(&o.dexDir, "dex-dir", "", "the directory that holds Dex's CA, certificate and web client secret")
		fs.StringVar(&o.publicDir, "public-dir", "", "the directory the engine's public signing key is written to, for any reader")
		fs.StringVar(&o.orkerID, "orker-id", "", "the Orker's id, the subject and orker_id of its token")
		fs.IntVar(&o.uid, "uid", -1, "the user that owns every file made (-1: leave it)")
		_ = fs.Parse(os.Args[2:])
		fail(quickstart(o, os.Stdout))
	default:
		fail(fmt.Errorf("unknown command %q: init, sign or quickstart", os.Args[1]))
	}
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "devtoken:", err)
		os.Exit(1)
	}
}

// initKeys makes the issuer's key pair and the engine's signing key under
// dir, each unless it is there already (a key replaced would invalidate
// every token, or decision, signed before it), and publishes the signing
// key's public half beside them.
func initKeys(dir string) error {
	if dir == "" {
		return errors.New("-dir is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := initKeysOwned(dir, -1); err != nil {
		return err
	}
	return writeEnginePublic(dir, dir, -1)
}

// initKeysOwned is initKeys with every file it writes given to uid (-1:
// left to this process).
func initKeysOwned(dir string, uid int) error {
	for _, name := range []string{keyFile, engineKeyFile} {
		if err := makeKey(filepath.Join(dir, name), uid); err != nil {
			return err
		}
	}
	return writeJWKS(dir, uid)
}

// makeKey writes a P-256 private key to keyPath, 0600, unless one is there
// already. A file that holds no key (a write cut short) is replaced: no
// token can have been signed with it.
func makeKey(keyPath string, uid int) error {
	raw, err := os.ReadFile(keyPath)
	switch {
	case err == nil:
		if _, perr := jwt.ParsePrivateKeyPEM(raw); perr == nil {
			return nil
		}
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	return writeFileAtomic(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600, uid)
}

// writeFileAtomic writes data to path through a temporary file beside it,
// with its mode and owner (uid, unless -1) set and synced before the rename:
// a reader sees the old file or the whole new one, never a part, and never
// one it may not read.
func writeFileAtomic(path string, data []byte, mode os.FileMode, uid int) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() {
		if err != nil {
			_ = os.Remove(tmp)
		}
	}()
	if _, err = f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Chmod(mode); err != nil {
		_ = f.Close()
		return err
	}
	if uid >= 0 {
		if err = f.Chown(uid, uid); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func loadSigner(dir string) (*jwt.Signer, error) {
	raw, err := os.ReadFile(filepath.Join(dir, keyFile))
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, fmt.Errorf("%s holds no PEM key", keyFile)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	ec, ok := key.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%s is not a P-256 key", keyFile)
	}
	return jwt.NewSigner(ec)
}

// writeEnginePublic writes the public half of the engine's signing key under
// keyDir to outDir, as PEM, 0644, and gives it to uid (unless -1). It is
// written at every call, so it follows the key.
func writeEnginePublic(keyDir, outDir string, uid int) error {
	raw, err := os.ReadFile(filepath.Join(keyDir, engineKeyFile))
	if err != nil {
		return err
	}
	signer, err := jwt.ParsePrivateKeyPEM(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", engineKeyFile, err)
	}
	der, err := x509.MarshalPKIXPublicKey(signer.Public().Public())
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(outDir, enginePublicFile), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0o644, uid)
}

// writeJWKS publishes the key pair's public half as a one-key JWK set.
func writeJWKS(dir string, uid int) error {
	signer, err := loadSigner(dir)
	if err != nil {
		return err
	}
	jwk, err := signer.Public().MarshalJWK(signer.KeyID())
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, jwksFile), []byte(`{"keys":[`+string(jwk)+`]}`+"\n"), 0o644, uid)
}

type signOptions struct {
	issuer, audience, subject, out string
	ttl                            time.Duration
	claims                         map[string]string
	// owner, when set, is the uid (and gid) the token file is given.
	owner *int
}

// signToken writes one token signed with the key pair under dir.
func signToken(dir string, o signOptions) error {
	if o.issuer == "" || o.audience == "" || o.subject == "" || o.out == "" || o.ttl <= 0 {
		return errors.New("sign needs -iss, -aud, -sub, -out and a positive -ttl")
	}
	signer, err := loadSigner(dir)
	if err != nil {
		return err
	}
	now := time.Now().Truncate(time.Second)
	claims := map[string]any{"iss": o.issuer, "aud": o.audience, "sub": o.subject,
		"iat": now.Unix(), "exp": now.Add(o.ttl).Unix()}
	for name, value := range o.claims {
		if _, reserved := claims[name]; reserved {
			return fmt.Errorf("-claim %s would replace a registered claim", name)
		}
		claims[name] = value
	}
	token, err := signer.Sign("JWT", claims)
	if err != nil {
		return err
	}
	uid := -1
	if o.owner != nil {
		uid = *o.owner
	}
	return writeFileAtomic(o.out, []byte(token+"\n"), 0o600, uid)
}
