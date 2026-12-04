//go:build integration

package main

import (
	"context"
	"io/fs"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

var generationDir = regexp.MustCompile(`/credentials/db/(\.v[0-9]+)$`)

// TestIntegration_AnOrkerKilledWhileItReplacesACredential is AGENTS.md
// §11's (A8) Orker killed while it replaces a credential: what a container
// could read is one whole generation, old or new. A task reads its Vault
// credential in a loop, each time through the generation `current` names,
// and checks the generation whole (its password file is the password its
// secret.json holds). Vault's lease cannot be extended, so the Orker reads
// a new one, of a new value; the Orker is killed the moment the new
// generation's directory appears beside the old. The container, left
// running, reads on, and never reads a generation that is not whole. The
// positive controls are the kill made while the new generation was being
// put in place, and the reads counted after it.
func TestIntegration_AnOrkerKilledWhileItReplacesACredential(t *testing.T) {
	// The credential's files under the Orker's work root, which the test
	// watches, not its memory-backed identity directory.
	vs := newVaultStack(t, "orker:ORK_ORKER_IDENTITY_DIR=workroot")
	// A lease the mount will not extend past a minute: each refresh reads
	// the secret again.
	vs.do("POST", "sys/mounts/kv/tune", map[string]any{"max_lease_ttl": "60s", "default_lease_ttl": "60s"})
	vs.do("POST", "kv/app", map[string]any{"password": vs.secret, "ttl": "60s"})
	loop := []string{
		`gen=""`,
		`n=0`,
		`end=$(( $(date +%s) + 300 ))`,
		`while [ "$(date +%s)" -lt "$end" ]; do`,
		`  d="$(readlink /orkstack/credentials/db/current)"`,
		`  p="$(cat "/orkstack/credentials/db/$d/password")"`,
		`  s="$(cat "/orkstack/credentials/db/$d/secret.json")"`,
		`  case "$s" in *"$p"*) [ -n "$p" ] || echo "BAD empty $d" ;; *) echo "BAD $d" ;; esac`,
		`  if [ "$d" != "$gen" ]; then echo "generation $d"; gen="$d"; fi`,
		`  n=$((n+1)); [ $((n % 200)) -eq 0 ] && echo "reads $n"`,
		`done`,
	}
	vs.create("default", "swap", orkflowHeader("swap", "")+
		strings.Replace(holdsVaultSecret("hold", "", loop...), "timeout_seconds: 180", "timeout_seconds: 600", 1))
	id := parseRunID(t, vs.cli("-n", "default", "run", "submit", "swap"))
	vs.await("the task to run with its credential", func() (bool, string) {
		got := rowIn(vs.get("default", id), "hold").GetStatus()
		return got == orkstackv1.Status_STATUS_RUNNING, got.String()
	})
	generations := func() []string {
		var out []string
		_ = filepath.WalkDir(bindableOrkerWorkRoot(t), func(path string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				if m := generationDir.FindStringSubmatch(filepath.ToSlash(path)); m != nil {
					out = append(out, m[1])
				}
			}
			return nil
		})
		return out
	}
	// RUNNING says the activity started, not that the Orker has written the
	// credential: that follows its commit check, its identity's mint, the
	// login and the first read.
	var first []string
	vs.await("the Orker to write the credential's first generation", func() (bool, string) {
		first = generations()
		return len(first) > 0, strconv.Itoa(len(first)) + " generations"
	})
	// The next read is of a new value.
	vs.do("POST", "kv/app", map[string]any{"password": vs.secret + "-next", "ttl": "60s"})
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if now := generations(); len(now) > len(first) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no new generation of the credential within three minutes; it holds %v", first)
		}
		time.Sleep(50 * time.Millisecond)
	}
	must.OK(t, vs.orker.process.Kill())

	container := func() string {
		out, err := exec.CommandContext(vs.ctx, "docker", "ps", "-q", "--filter", "label=ork.run="+id).Output()
		must.OK(t, err)
		return strings.TrimSpace(string(out))
	}
	cid := container()
	if cid == "" {
		t.Fatal("the task's container did not outlive its Orker")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "docker", "stop", "-t", "2", cid).Run()
	})
	// Counts only: the container's own output holds the secret unmasked.
	read := func() (reads int, bad int, gens int) {
		out, err := exec.CommandContext(vs.ctx, "docker", "logs", cid).CombinedOutput()
		must.OK(t, err)
		for _, line := range strings.Split(string(out), "\n") {
			switch {
			case strings.HasPrefix(line, "BAD"):
				bad++
			case strings.HasPrefix(line, "generation "):
				gens++
			case strings.HasPrefix(line, "reads "):
				reads, _ = strconv.Atoi(strings.TrimPrefix(line, "reads "))
			}
		}
		return reads, bad, gens
	}
	atKill, _, _ := read()
	vs.await("the container to read on after its Orker was killed", func() (bool, string) {
		reads, _, _ := read()
		return reads >= atKill+1000, strconv.Itoa(reads-atKill) + " reads since"
	})
	reads, bad, gens := read()
	if bad != 0 {
		t.Fatalf("of %d reads over %d generations, %d were of a generation that was not whole", reads, gens, bad)
	}
	// Old or new: the kill fell before `current` moved (one generation
	// read), or after it (two). Either is the bullet's; which is reported.
	t.Logf("%d reads after the kill, over %d generation(s) the container saw", reads-atKill, gens)
}
