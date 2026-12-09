package main

import (
	"crypto/rand"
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
	uid                                      int
}

// quickstart makes the keys, Dex's certificate and web client secret once,
// signs the admin's and the Orker's tokens, gives every file to uid, and
// prints the admin token with how to use it.
func quickstart(o quickstartOptions, out io.Writer) error {
	if o.dir == "" || o.adminDir == "" || o.orkerDir == "" || o.dexDir == "" || o.orkerID == "" {
		return errors.New("quickstart needs -dir, -admin-dir, -orker-dir, -dex-dir and -orker-id")
	}
	dirs := []string{o.dir, o.adminDir, o.orkerDir, o.dexDir}
	// Each directory is its reader's alone before anything is written in it.
	for _, dir := range dirs {
		if err := ownDir(dir, o.uid); err != nil {
			return err
		}
	}
	if err := initKeysOwned(o.dir, o.uid); err != nil {
		return err
	}
	for _, f := range []string{signinKeyFile, payloadKeyFile} {
		if err := ensureRandomFile(filepath.Join(o.dir, f), randomKeyBytes, o.uid); err != nil {
			return err
		}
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
