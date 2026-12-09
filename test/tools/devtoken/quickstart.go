package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/dextest"
)

// The quickstart's identity step (compose.yaml's identity service,
// docs/GETTING_STARTED.md): what scripts/stack.sh's setup_identity and
// start_dex make for `make up`, made once in the quickstart's volumes, with
// the two tokens signed afresh at every `docker compose up`.

const (
	signinKeyFile = "signin.key"
	// payloadKeyFile is the engine's payload key
	// (payload_encryption.engine_key_files), as `make up` makes it.
	payloadKeyFile = "engine-payload.key"
	adminTokenFile = "admin.token"
	orkerTokenFile = "orker.token"
	webSecretFile  = "web-client.secret"
	// orkerStoreSecretFile is the secret of the Orker's own object-store key,
	// which compose.yaml's orker-store-key step grants the documented Orker
	// policy on the stack's bucket (docs/DEPLOY.md, "An Orker's own storage
	// credential"), as `make up` grants its Orker one.
	orkerStoreSecretFile = "store.secret"
	// orkerStoreSecretBytes is that secret's length before it is written in
	// hex: text, so the store's s3.configure takes it as it is.
	orkerStoreSecretBytes = 24
	// randomKeyBytes is the length of the sign-in key
	// (auth.signin.key_files) and of the engine's payload key.
	randomKeyBytes = 32
	// tokenTTL is how long each token lives: a stack left up longer signs
	// new ones at its next `up`.
	tokenTTL = 720 * time.Hour
)

// quickstartOptions name one directory per reader, each a volume of its
// own, so that a service mounts only what it needs: the keys (the engine),
// the admin's token (orkctl and the release step), the Orker's token (the
// Orker) and Dex's certificate and web client secret (Dex and the engine).
type quickstartOptions struct {
	dir, adminDir, orkerDir, dexDir, orkerID string
	// publicDir holds the engine's public signing key alone, for any reader
	// (the seed step, which configures the stack's Vault).
	publicDir string
	uid       int
}

// quickstart makes the keys, Dex's certificate and web client secret once,
// signs the admin's and the Orker's tokens, gives every file to uid, and
// prints the admin token with how to use it.
func quickstart(o quickstartOptions, out io.Writer) error {
	if o.dir == "" || o.adminDir == "" || o.orkerDir == "" || o.dexDir == "" || o.publicDir == "" || o.orkerID == "" {
		return errors.New("quickstart needs -dir, -admin-dir, -orker-dir, -dex-dir, -public-dir and -orker-id")
	}
	dirs := []string{o.dir, o.adminDir, o.orkerDir, o.dexDir}
	// The public directory is made readable by anyone: it shares no path
	// with a directory that holds a key or a token.
	for _, dir := range dirs {
		shared, err := nested(o.publicDir, dir)
		if err != nil {
			return fmt.Errorf("-public-dir %s: %w", o.publicDir, err)
		}
		if shared {
			return fmt.Errorf("-public-dir %s shares a path with %s, which holds keys or tokens", o.publicDir, dir)
		}
	}
	// Each directory is its reader's alone before anything is written in it.
	for _, dir := range dirs {
		if err := ownDir(dir, o.uid); err != nil {
			return err
		}
	}
	if err := initKeysOwned(o.dir, o.uid); err != nil {
		return err
	}
	if err := publicDir(o.publicDir, o.uid); err != nil {
		return err
	}
	if err := writeEnginePublic(o.dir, o.publicDir, o.uid); err != nil {
		return err
	}
	for _, f := range []string{signinKeyFile, payloadKeyFile} {
		if err := ensureRandomFile(filepath.Join(o.dir, f), randomKeyBytes, o.uid); err != nil {
			return err
		}
	}
	if err := ensureHexSecret(filepath.Join(o.orkerDir, orkerStoreSecretFile), orkerStoreSecretBytes, o.uid); err != nil {
		return err
	}
	if _, err := dextest.EnsureTLS(o.dexDir); err != nil {
		return err
	}
	if _, err := dextest.EnsureSecret(filepath.Join(o.dexDir, webSecretFile)); err != nil {
		return err
	}
	// dextest writes as this process; its files are given to uid here, before
	// Dex or the engine, which wait for this step, read them.
	if o.uid >= 0 {
		if err := chownTree(o.dexDir, o.uid); err != nil {
			return err
		}
	}
	var owner *int
	if o.uid >= 0 {
		owner = &o.uid
	}
	tokens := []struct {
		path string
		opts signOptions
	}{
		{filepath.Join(o.adminDir, adminTokenFile), signOptions{subject: "dev-admin"}},
		{filepath.Join(o.orkerDir, orkerTokenFile), signOptions{subject: o.orkerID, claims: map[string]string{"orker_id": o.orkerID}}},
	}
	for _, tok := range tokens {
		tok.opts.issuer, tok.opts.audience, tok.opts.ttl = "orkstack-dev", "orkstack", tokenTTL
		// Renamed over the token whole and already its reader's, so a reader
		// that reads it at every request never sees half of one or one it
		// may not open.
		tok.opts.out, tok.opts.owner = tok.path, owner
		if err := signToken(o.dir, tok.opts); err != nil {
			return err
		}
	}
	admin, err := os.ReadFile(filepath.Join(o.adminDir, adminTokenFile))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, `The quickstart's admin token, valid for %s (docs/GETTING_STARTED.md):

%s

orkctl in this stack (docker compose run --rm --no-deps orkctl) presents it
already. For an orkctl of your own, save the line above to a file and
  export ORK_TOKEN_FILE=<that file>
The web UI signs you in at Dex: dev@example.test, password "password".
`, tokenTTL, strings.TrimSpace(string(admin)))
	return err
}

// nested reports whether a and b are the same directory or one lies in the
// other, compared as absolute paths with every link of their existing part
// resolved; a pair it cannot compare is an error, never "apart".
func nested(a, b string) (bool, error) {
	a, err := resolved(a)
	if err != nil {
		return false, err
	}
	if b, err = resolved(b); err != nil {
		return false, err
	}
	within := func(in, of string) (bool, error) {
		rel, err := filepath.Rel(of, in)
		if err != nil {
			return false, err
		}
		return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)), nil
	}
	if in, err := within(a, b); err != nil || in {
		return in, err
	}
	return within(b, a)
}

// resolved is path made absolute, with the links of its longest existing
// prefix resolved and the rest, which does not exist yet, joined unchanged.
func resolved(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	var rest []string
	for p := path; ; p = filepath.Dir(p) {
		real, err := filepath.EvalSymlinks(p)
		if err == nil {
			return filepath.Join(append([]string{real}, rest...)...), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if parent := filepath.Dir(p); parent == p {
			return "", err
		}
		rest = append([]string{filepath.Base(p)}, rest...)
	}
}

// publicDir makes dir, mode 0755, and gives it to uid (unless -1): what it
// holds is public.
func publicDir(dir string, uid int) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		return err
	}
	if uid >= 0 {
		return os.Lchown(dir, uid, uid)
	}
	return nil
}

// ownDir makes dir, mode 0700, and gives it to uid (unless -1).
func ownDir(dir string, uid int) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// A volume's root already exists, made 0755 by the container runtime.
	if err := os.Chmod(dir, 0o700); err != nil {
		return err
	}
	if uid >= 0 {
		return os.Lchown(dir, uid, uid)
	}
	return nil
}

// ensureHexSecret writes n random bytes to path in lowercase hex, 0600,
// unless a regular file of exactly that is there already, which it keeps and
// makes 0600 and uid's, so a key the store was given stays the one the Orker
// presents; anything else there (cut short, a link, not hex) is written
// again.
func ensureHexSecret(path string, n, uid int) error {
	if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() && info.Size() == int64(2*n) {
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if _, err := hex.DecodeString(string(b)); err == nil && strings.ToLower(string(b)) == string(b) {
			if err := os.Chmod(path, 0o600); err != nil {
				return err
			}
			if uid >= 0 {
				return os.Lchown(path, uid, uid)
			}
			return nil
		}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return err
	}
	return writeFileAtomic(path, []byte(hex.EncodeToString(buf)), 0o600, uid)
}

// ensureRandomFile writes n random bytes to path, 0600, unless a regular file
// of exactly n bytes is there already, which it keeps and makes 0600 and
// uid's: one cut short, or a link, is written again.
func ensureRandomFile(path string, n, uid int) error {
	if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() && info.Size() == int64(n) {
		// Kept, so what was sealed under it stays readable, and made its
		// reader's alone: the engine refuses a key file others may read.
		if err := os.Chmod(path, 0o600); err != nil {
			return err
		}
		if uid >= 0 {
			return os.Lchown(path, uid, uid)
		}
		return nil
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return err
	}
	return writeFileAtomic(path, buf, 0o600, uid)
}

// chownTree gives dir and everything under it to uid (and the group of the
// same number), following no link.
func chownTree(dir string, uid int) error {
	return filepath.WalkDir(dir, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return os.Lchown(path, uid, uid)
	})
}
