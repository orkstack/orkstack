package dist_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// releaseWaitFor extracts the wait_for function of release.yml's signing step.
func releaseWaitFor(t *testing.T) string {
	t.Helper()
	src := string(readRepoFile(t, ".github/workflows/release.yml"))
	m := regexp.MustCompile(`(?s)# retry-until-seen\n(.*?)# end retry-until-seen`).FindStringSubmatch(src)
	if m == nil {
		t.Fatal("release.yml has no retry-until-seen block")
	}
	// Drop the YAML indentation of the run block.
	lines := strings.Split(m[1], "\n")
	for i, l := range lines {
		lines[i] = strings.TrimPrefix(l, "          ")
	}
	return strings.Join(lines, "\n")
}

func runWaitFor(t *testing.T, body string) (string, error) {
	t.Helper()
	script := "set -euo pipefail\n" + releaseWaitFor(t) + "\n" + body
	cmd := exec.Command("bash", "-c", script)
	cmd.Env = append(cmd.Environ(), "REGISTRY_WAIT_DELAYS=0 0 0")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// TestRelease_SignatureReadBackWaitsThenSucceeds: a read that fails twice and
// then sees the signature passes.
func TestRelease_SignatureReadBackWaitsThenSucceeds(t *testing.T) {
	t.Parallel()
	n := filepath.Join(t.TempDir(), "n")
	out, err := runWaitFor(t, `
n=`+n+`
flaky() { c=$(cat "$n" 2>/dev/null || echo 0); echo $((c+1)) >"$n"; [ "$c" -ge 2 ] || { echo "no signatures found"; return 1; }; }
wait_for "ref: verify" flaky
`)
	if err != nil {
		t.Fatalf("wait_for failed: %v\n%s", err, out)
	}
}

// TestRelease_SignatureReadBackFailsWithRealErrorWhenNeverSeen: a signature
// that never appears fails the step after a bounded number of tries (the
// delays plus one), with the command's own error.
func TestRelease_SignatureReadBackFailsWithRealErrorWhenNeverSeen(t *testing.T) {
	t.Parallel()
	n := filepath.Join(t.TempDir(), "n")
	start := time.Now()
	out, err := runWaitFor(t, `
n=`+n+`
never() { echo x >>"$n"; echo "Error: no signatures found" >&2; return 1; }
wait_for "ref: verify" never
echo "REACHED AFTER FAILURE"
`)
	if err == nil {
		t.Fatalf("a signature that never appears passed:\n%s", out)
	}
	if strings.Contains(out, "REACHED AFTER FAILURE") {
		t.Fatalf("the script went on after the failure:\n%s", out)
	}
	if !strings.Contains(out, "Error: no signatures found") {
		t.Fatalf("the real error is lost:\n%s", out)
	}
	if got := strings.Count(string(mustRead(t, n)), "x"); got != 4 {
		t.Fatalf("tried %d times, want 4 (3 delays + 1)", got)
	}
	if time.Since(start) > 30*time.Second {
		t.Fatal("not bounded")
	}
}

// TestRelease_SigningStepReadsBackThroughWaitFor: the step's two reads of the
// registry go through wait_for, so nobody reverts one to a bare read.
func TestRelease_SigningStepReadsBackThroughWaitFor(t *testing.T) {
	t.Parallel()
	src := string(readRepoFile(t, ".github/workflows/release.yml"))
	for _, want := range []string{`wait_for "$ref: verify" verify_ref`, `wait_for "$ref: signature read-back" fetch_sigs`} {
		if !strings.Contains(src, want) {
			t.Fatalf("release.yml lacks %q", want)
		}
	}
	if strings.Contains(src, "            cos download signature") {
		t.Fatal("a bare cos download signature sits in the loop")
	}
}

func mustRead(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestRelease_SignatureWaitDefaultBounds: the shipped spacing is six waits
// (seven tries) of 195 s in all, as release.yml's comment and docs/PROOFS.md say.
func TestRelease_SignatureWaitDefaultBounds(t *testing.T) {
	t.Parallel()
	m := regexp.MustCompile(`REGISTRY_WAIT_DELAYS:-([0-9 ]+)\}`).FindStringSubmatch(string(readRepoFile(t, ".github/workflows/release.yml")))
	if m == nil {
		t.Fatal("no default delays in release.yml")
	}
	fields := strings.Fields(m[1])
	total := 0
	for _, f := range fields {
		n, err := strconv.Atoi(f)
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	if len(fields) != 6 || total != 195 {
		t.Fatalf("default delays %v: %d waits, %d s; want 6 waits, 195 s", fields, len(fields), total)
	}
}
