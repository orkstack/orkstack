package main

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/jwt"
)

// TestDevtoken: init makes one key pair and the engine's signing key, and
// keeps them; sign writes a token
// the published key set verifies, with the claims asked for.
func TestDevtoken(t *testing.T) {
	dir := t.TempDir()
	if err := initKeys(dir); err != nil {
		t.Fatal(err)
	}
	key, err := os.ReadFile(filepath.Join(dir, keyFile))
	if err != nil {
		t.Fatal(err)
	}
	if info, _ := os.Stat(filepath.Join(dir, keyFile)); info.Mode().Perm() != 0o600 {
		t.Fatalf("the private key has mode %v; want 0600", info.Mode().Perm())
	}
	if err := initKeys(dir); err != nil {
		t.Fatal(err)
	}
	again, _ := os.ReadFile(filepath.Join(dir, keyFile))
	if string(again) != string(key) {
		t.Fatal("a second init replaced the key: every token signed before would stop verifying")
	}
	engineKey, err := os.ReadFile(filepath.Join(dir, engineKeyFile))
	if err != nil {
		t.Fatal(err)
	}
	if signer, err := jwt.ParsePrivateKeyPEM(engineKey); err != nil || signer.Algorithm() != jwt.ES256 {
		t.Fatalf("the engine's signing key = %v, %v; want an ES256 key", signer, err)
	}
	if info, _ := os.Stat(filepath.Join(dir, engineKeyFile)); info.Mode().Perm() != 0o600 || string(engineKey) == string(key) {
		t.Fatalf("the engine's signing key has mode %v, or is the issuer's", info.Mode().Perm())
	}
	out := filepath.Join(dir, "admin.token")
	if err := signToken(dir, signOptions{issuer: "orkstack-dev", audience: "orkstack", subject: "dev-admin", ttl: 720 * time.Hour,
		claims: map[string]string{"orker_id": "orker-1"}, out: out}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	set, err := os.ReadFile(filepath.Join(dir, jwksFile))
	if err != nil {
		t.Fatal(err)
	}
	keys, err := jwt.ParseKeySet(set)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := jwt.Verify(context.Background(), strings.TrimSpace(string(raw)), jwt.Policy{Issuer: "orkstack-dev", Audiences: []string{"orkstack"},
		Algorithms: []jwt.Algorithm{jwt.ES256}, MaxLifetime: 720 * time.Hour}, jwt.StaticFromSet(keys), time.Now())
	if err != nil {
		t.Fatalf("the signed token does not verify: %v", err)
	}
	if claims.Subject != "dev-admin" {
		t.Fatalf("claims = %+v", claims)
	}
}

// quickstartDirs is one quickstart's four directories under a fresh root.
func quickstartDirs(t *testing.T) quickstartOptions {
	t.Helper()
	root := t.TempDir()
	return quickstartOptions{dir: filepath.Join(root, "identity"), adminDir: filepath.Join(root, "admin"),
		orkerDir: filepath.Join(root, "orker"), dexDir: filepath.Join(root, "dex"), publicDir: filepath.Join(root, "public"),
		orkerID: "quickstart", uid: os.Getuid()}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// verifyTokens checks the admin's and the Orker's tokens against the key set
// the engine reads, and returns them.
func verifyTokens(t *testing.T, o quickstartOptions) map[string]string {
	t.Helper()
	keys, err := jwt.ParseKeySet([]byte(readFile(t, filepath.Join(o.dir, jwksFile))))
	if err != nil {
		t.Fatal(err)
	}
	policy := jwt.Policy{Issuer: "orkstack-dev", Audiences: []string{"orkstack"},
		Algorithms: []jwt.Algorithm{jwt.ES256}, MaxLifetime: tokenTTL}
	got := map[string]string{}
	for _, tc := range []struct {
		path, sub, orkerID string
	}{
		{filepath.Join(o.adminDir, adminTokenFile), "dev-admin", ""},
		{filepath.Join(o.orkerDir, orkerTokenFile), "quickstart", "quickstart"},
	} {
		token := strings.TrimSpace(readFile(t, tc.path))
		claims, err := jwt.Verify(context.Background(), token, policy, jwt.StaticFromSet(keys), time.Now())
		if err != nil {
			t.Fatalf("%s does not verify: %v", tc.path, err)
		}
		if claims.Subject != tc.sub {
			t.Errorf("%s names %s, want %s", tc.path, claims.Subject, tc.sub)
		}
		if id, _ := claims.String("orker_id"); id != tc.orkerID {
			t.Errorf("%s has orker_id %q, want %q", tc.path, id, tc.orkerID)
		}
		got[tc.path] = token
	}
	return got
}

// TestQuickstart: one call makes everything the quickstart's engine, Orker,
// orkctl and Dex read, each in its reader's own directory, private and owned
// by the uid asked for; a second keeps the keys and the secrets and signs
// tokens afresh that the same key set verifies.
func TestQuickstart(t *testing.T) {
	o := quickstartDirs(t)
	// A volume's root exists before the step runs, made 0755 by the runtime.
	for _, dir := range []string{o.dir, o.adminDir, o.orkerDir, o.dexDir} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	var out strings.Builder
	if err := quickstart(o, &out); err != nil {
		t.Fatal(err)
	}
	modes := []struct {
		path string
		mode os.FileMode
	}{
		{o.dir, 0o700 | os.ModeDir}, {o.adminDir, 0o700 | os.ModeDir}, {o.orkerDir, 0o700 | os.ModeDir}, {o.dexDir, 0o700 | os.ModeDir},
		{filepath.Join(o.dir, keyFile), 0o600}, {filepath.Join(o.dir, engineKeyFile), 0o600},
		{filepath.Join(o.dir, signinKeyFile), 0o600}, {filepath.Join(o.dir, jwksFile), 0o644},
		{filepath.Join(o.dir, payloadKeyFile), 0o600},
		{filepath.Join(o.adminDir, adminTokenFile), 0o600}, {filepath.Join(o.orkerDir, orkerTokenFile), 0o600},
		{filepath.Join(o.orkerDir, orkerStoreSecretFile), 0o600},
		{filepath.Join(o.dexDir, "tls.key"), 0o600}, {filepath.Join(o.dexDir, webSecretFile), 0o600},
	}
	for _, m := range modes {
		info, err := os.Lstat(m.path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode() != m.mode {
			t.Errorf("%s has mode %v, want %v", m.path, info.Mode(), m.mode)
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok && int(st.Uid) != o.uid {
			t.Errorf("%s is owned by %d, want %d", m.path, st.Uid, o.uid)
		}
	}
	// Each reader's directory holds its own file and nothing else of the
	// others': the Orker never sees a key or the admin's token.
	for dir, want := range map[string][]string{
		o.adminDir: {adminTokenFile}, o.orkerDir: {orkerStoreSecretFile, orkerTokenFile},
		o.dir: {engineKeyFile, keyFile, jwksFile, signinKeyFile, payloadKeyFile},
	} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		if !slices.Equal(names, sorted(want)) {
			t.Errorf("%s holds %v, want %v (a temporary file left, or another reader's file)", dir, names, sorted(want))
		}
	}
	// The Orker's store secret is text the store's s3.configure takes as it
	// is: lowercase hex, of its whole length.
	if s := readFile(t, filepath.Join(o.orkerDir, orkerStoreSecretFile)); !regexp.MustCompile(`^[0-9a-f]{48}$`).MatchString(s) {
		t.Errorf("the Orker's store secret is %q, want 48 lowercase hex digits", s)
	}
	first := verifyTokens(t, o)
	if admin := first[filepath.Join(o.adminDir, adminTokenFile)]; !strings.Contains(out.String(), admin) {
		t.Errorf("the output does not print the admin token:\n%s", out.String())
	}
	kept := []string{filepath.Join(o.dir, keyFile), filepath.Join(o.dir, engineKeyFile), filepath.Join(o.dir, signinKeyFile), filepath.Join(o.dir, payloadKeyFile),
		filepath.Join(o.dexDir, "ca.pem"), filepath.Join(o.dexDir, "tls.key"), filepath.Join(o.dexDir, webSecretFile),
		filepath.Join(o.orkerDir, orkerStoreSecretFile)}
	before := map[string]string{}
	for _, f := range kept {
		before[f] = readFile(t, f)
	}
	if err := quickstart(o, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, f := range kept {
		if readFile(t, f) != before[f] {
			t.Errorf("a second quickstart replaced %s", f)
		}
	}
	// The second run's tokens verify against the key set as it stands.
	verifyTokens(t, o)
}

// TestQuickstart_ReplacesFilesCutShort: a key or the sign-in key left
// partly written by an earlier run that died is made again, so the stack
// does not stay broken until its volume is deleted.
func TestQuickstart_ReplacesFilesCutShort(t *testing.T) {
	for _, tc := range []struct {
		name, file, content string
	}{
		{"empty issuer key", keyFile, ""},
		{"truncated issuer key", keyFile, "-----BEGIN PRIVATE KEY-----\nMIGH"},
		{"truncated engine key", engineKeyFile, "-----BEGIN PRIV"},
		{"short sign-in key", signinKeyFile, "abc"},
		{"short engine payload key", payloadKeyFile, "abc"},
		{"short Orker store secret", orkerStoreSecretFile, "abc"},
		{"Orker store secret not hex", orkerStoreSecretFile, strings.Repeat("Z", 48)},
		{"Orker store secret in capitals", orkerStoreSecretFile, strings.Repeat("A", 48)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := quickstartDirs(t)
			if err := os.MkdirAll(o.dir, 0o700); err != nil {
				t.Fatal(err)
			}
			dir := o.dir
			if tc.file == orkerStoreSecretFile {
				dir = o.orkerDir
			}
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := quickstart(o, io.Discard); err != nil {
				t.Fatalf("a quickstart after a cut-short %s: %v", tc.file, err)
			}
			if got := readFile(t, path); got == tc.content {
				t.Fatalf("%s was kept as it was cut short", tc.file)
			}
			if tc.file == signinKeyFile || tc.file == payloadKeyFile {
				if n := len(readFile(t, path)); n != randomKeyBytes {
					t.Fatalf("%s is %d bytes, want %d", tc.file, n, randomKeyBytes)
				}
			}
			verifyTokens(t, o)
		})
	}
}

// TestQuickstart_RefusesMissingOptions: every directory and the Orker's id
// are required.
func TestQuickstart_RefusesMissingOptions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		unset func(*quickstartOptions)
	}{
		{"dir", func(o *quickstartOptions) { o.dir = "" }},
		{"admin-dir", func(o *quickstartOptions) { o.adminDir = "" }},
		{"orker-dir", func(o *quickstartOptions) { o.orkerDir = "" }},
		{"dex-dir", func(o *quickstartOptions) { o.dexDir = "" }},
		{"public-dir", func(o *quickstartOptions) { o.publicDir = "" }},
		{"orker-id", func(o *quickstartOptions) { o.orkerID = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := quickstartDirs(t)
			tc.unset(&o)
			if err := quickstart(o, io.Discard); err == nil || !strings.Contains(err.Error(), "-"+tc.name) {
				t.Fatalf("a quickstart without -%s: %v, want a refusal naming it", tc.name, err)
			}
		})
	}
}

// TestQuickstart_RefusesAPublicDirBesideKeys: the directory made readable by
// anyone shares no path with one that holds keys or tokens.
func TestQuickstart_RefusesAPublicDirBesideKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*testing.T, *quickstartOptions)
	}{
		{"the key directory", func(_ *testing.T, o *quickstartOptions) { o.publicDir = o.dir }},
		{"inside the admin's", func(_ *testing.T, o *quickstartOptions) { o.publicDir = filepath.Join(o.adminDir, "public") }},
		{"around the Orker's", func(_ *testing.T, o *quickstartOptions) { o.publicDir = filepath.Dir(o.orkerDir) }},
		// A relative path is the same directory as the absolute one it names.
		{"the key directory, relative", func(t *testing.T, o *quickstartOptions) {
			wd, err := os.Getwd()
			if err != nil {
				t.Fatal(err)
			}
			rel, err := filepath.Rel(wd, o.dir)
			if err != nil {
				t.Fatal(err)
			}
			o.publicDir = rel
		}},
		// A link is the directory it leads to.
		{"a link to the key directory", func(t *testing.T, o *quickstartOptions) {
			if err := os.MkdirAll(o.dir, 0o700); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(t.TempDir(), "public")
			if err := os.Symlink(o.dir, link); err != nil {
				t.Fatal(err)
			}
			o.publicDir = link
		}},
		{"a key directory reached through a link", func(t *testing.T, o *quickstartOptions) {
			public := filepath.Join(t.TempDir(), "public")
			if err := os.MkdirAll(public, 0o755); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(t.TempDir(), "keys")
			if err := os.Symlink(public, link); err != nil {
				t.Fatal(err)
			}
			o.publicDir, o.dir = public, filepath.Join(link, "identity")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := quickstartDirs(t)
			tc.set(t, &o)
			if err := quickstart(o, io.Discard); err == nil || !strings.Contains(err.Error(), "-public-dir") {
				t.Fatalf("a public directory %s: %v, want a refusal naming -public-dir", tc.name, err)
			}
		})
	}
}

func sorted(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}

// TestQuickstart_KeepsAKeyAndMakesItTheEnginesAlone: a key of the right
// length that a reader other than its owner may open is kept, so runs sealed
// under it stay readable, and made 0600, since the engine refuses its boot
// on a key file others may read.
func TestQuickstart_KeepsAKeyAndMakesItTheEnginesAlone(t *testing.T) {
	for _, file := range []string{signinKeyFile, payloadKeyFile} {
		t.Run(file, func(t *testing.T) {
			o := quickstartDirs(t)
			if err := os.MkdirAll(o.dir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(o.dir, file)
			key := strings.Repeat("k", randomKeyBytes)
			if err := os.WriteFile(path, []byte(key), 0o644); err != nil {
				t.Fatal(err)
			}
			// WriteFile's mode passes through the umask; set it outright.
			if err := os.Chmod(path, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := quickstart(o, io.Discard); err != nil {
				t.Fatal(err)
			}
			if got := readFile(t, path); got != key {
				t.Fatalf("%s was replaced; want the key kept", file)
			}
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode() != 0o600 {
				t.Fatalf("%s has mode %v, want 0600", file, info.Mode())
			}
		})
	}
}

// TestQuickstart_ReplacesALinkAtAKeyPath: a link at a key's path is never
// kept nor followed, whatever its target holds: the key is written again as
// a regular file of its own, and the target is left as it was.
func TestQuickstart_ReplacesALinkAtAKeyPath(t *testing.T) {
	for _, file := range []string{signinKeyFile, payloadKeyFile} {
		t.Run(file, func(t *testing.T) {
			o := quickstartDirs(t)
			if err := os.MkdirAll(o.dir, 0o700); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(t.TempDir(), "elsewhere")
			planted := strings.Repeat("t", randomKeyBytes)
			if err := os.WriteFile(target, []byte(planted), 0o644); err != nil {
				t.Fatal(err)
			}
			// WriteFile's mode passes through the umask; set it outright.
			if err := os.Chmod(target, 0o644); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(o.dir, file)
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
			if err := quickstart(o, io.Discard); err != nil {
				t.Fatal(err)
			}
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatal(err)
			}
			if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
				t.Fatalf("%s is %v, want a regular file of mode 0600", file, info.Mode())
			}
			if got := readFile(t, path); got == planted {
				t.Fatalf("%s kept the link's target's bytes; want a key of its own", file)
			}
			if got := readFile(t, target); got != planted {
				t.Fatal("the link's target was written")
			}
			if ti, err := os.Stat(target); err != nil || ti.Mode().Perm() != 0o644 {
				t.Fatalf("the link's target is %v (%v), want it left 0644", ti.Mode(), err)
			}
		})
	}
}

// TestEnginePublicKey: init and quickstart publish the engine's signing key's
// public half as PEM, the key a relying party such as the stack's Vault
// verifies task identity tokens with; it is that key's, readable by anyone,
// and in quickstart it lies in a directory of its own, so a reader of it
// never mounts the engine's keys.
func TestEnginePublicKey(t *testing.T) {
	matches := func(t *testing.T, keyPath, pubPath string) {
		t.Helper()
		signer, err := jwt.ParsePrivateKeyPEM([]byte(readFile(t, keyPath)))
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode([]byte(readFile(t, pubPath)))
		if block == nil || block.Type != "PUBLIC KEY" {
			t.Fatalf("%s holds no PUBLIC KEY block", pubPath)
		}
		pub, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		want, err := x509.MarshalPKIXPublicKey(signer.Public().Public())
		if err != nil {
			t.Fatal(err)
		}
		got, err := x509.MarshalPKIXPublicKey(pub)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Fatalf("%s is not the public half of %s", pubPath, keyPath)
		}
		if info, err := os.Stat(pubPath); err != nil || info.Mode().Perm() != 0o644 {
			t.Fatalf("%s: %v; want mode 0644", pubPath, err)
		}
	}
	t.Run("init", func(t *testing.T) {
		dir := t.TempDir()
		if err := initKeys(dir); err != nil {
			t.Fatal(err)
		}
		matches(t, filepath.Join(dir, engineKeyFile), filepath.Join(dir, enginePublicFile))
	})
	t.Run("quickstart", func(t *testing.T) {
		o := quickstartDirs(t)
		if err := quickstart(o, io.Discard); err != nil {
			t.Fatal(err)
		}
		matches(t, filepath.Join(o.dir, engineKeyFile), filepath.Join(o.publicDir, enginePublicFile))
		entries, err := os.ReadDir(o.publicDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != enginePublicFile {
			t.Fatalf("%s holds %v; want %s alone", o.publicDir, entries, enginePublicFile)
		}
		if info, err := os.Stat(o.publicDir); err != nil || info.Mode().Perm() != 0o755 {
			t.Fatalf("%s: %v (mode %v); want 0755, for any reader", o.publicDir, err, info)
		}
	})
}
