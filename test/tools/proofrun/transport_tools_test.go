package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

var plantedTransportMessages = []struct {
	text string
	kind string // refusal, offline, unmatched
}{
	{"fatal: Authentication failed for 'https://github.com/orkstack/orkstack'", "refusal"},
	{"git@github.com: Permission denied (publickey).", "refusal"},
	{"remote: Repository not found.", "refusal"},
	{"fatal: could not read Username for 'https://github.com': terminal prompts disabled", "refusal"},
	{"remote: returned error: 401", "refusal"},
	{"remote: returned error: 403", "refusal"},
	{"remote: returned error: 404", "refusal"},
	{"fatal: write error: No space left on device", "refusal"},
	{"fatal: index-pack failed", "refusal"},
	{"fatal: pack has bad object at offset 100", "refusal"},
	{"error: unable to write loose object", "refusal"},
	{"ssh: Could not resolve hostname github.com: Name or service not known", "offline"},
	{"fatal: unable to access 'https://github.com/orkstack/orkstack': Could not resolve host: github.com", "offline"},
	{"ssh: connect to host github.com port 22: Connection refused", "offline"},
	{"fatal: unable to access: Failed to connect to github.com port 443: Connection timed out", "offline"},
	{"error: Connection reset by peer", "offline"},
	{"fatal: the remote end hung up unexpectedly", "offline"},
	{"fatal: the remote end hung up unexpectedly\nearly EOF", "offline"},
	{"error: RPC failed; curl 56 GnuTLS recv error", "offline"},
	{"fatal: remote error: was not closed cleanly", "offline"},
	{"SSL_ERROR_SYSCALL in connection", "offline"},
	{"gnutls_handshake() failed", "offline"},
	{"kex_exchange_identification: Connection closed by remote host", "offline"},
	{"Broken pipe", "offline"},
	{"Operation timed out", "offline"},
	{"Resolving timed out after 15000 milliseconds", "offline"},
	{"SSL connection timeout", "offline"},
	{"Network is unreachable", "offline"},
	{"No route to host", "offline"},
	{"fatal: unable to access: Could not connect to server", "offline"},
	{"git: returned error: 500", "offline"},
	{"git: returned error: 501", "offline"},
	{"git: returned error: 502", "offline"},
	{"git: returned error: 503", "offline"},
	{"git: returned error: 504", "offline"},
	{"git: returned error: 429", "offline"},
	{"fatal: unable to access: Received HTTP code 502 from proxy after CONNECT", "offline"},
	{"fatal: unable to access: Received HTTP code 503 from proxy after CONNECT", "offline"},
	{"fatal: unable to access: Received HTTP code 504 from proxy after CONNECT", "offline"},
	{"go: verifying example.com/x: dial tcp 1.2.3.4:443: i/o timeout", "offline"},
	{"lookup proxy.golang.org: no such host", "offline"},
	{"connection reset by peer", "offline"},
	{"TLS handshake timeout", "offline"},
	{"context deadline exceeded", "offline"},
	{"unexpected EOF", "offline"},
	{"broken pipe", "offline"},
	{"Client.Timeout exceeded while awaiting headers", "offline"},
	{"http2: client connection lost", "offline"},
	{"429 Too Many Requests", "offline"},
	{"500 Internal Server Error", "offline"},
	{"501 Not Implemented", "offline"},
	{"502 Bad Gateway", "offline"},
	{"503 Service Unavailable", "offline"},
	{"504 Gateway Timeout", "offline"},
	{"fatal: some message nothing matches", "unmatched"},
}

func TestTransportErrors_EveryPhraseHasACase(t *testing.T) {
	s, err := readTransportErrors(repoScriptPath("transport-errors.txt"))
	if err != nil {
		t.Fatal(err)
	}
	all := append(append(append([]string{}, s.Refusals...), s.Git...), s.Go...)
	saw502 := false
	for _, phrase := range all {
		matched := false
		for _, m := range plantedTransportMessages {
			if containsCaseInsensitive(m.text, phrase) {
				matched = true
				if strings.Contains(strings.ToLower(phrase), "502") {
					saw502 = true
				}
			}
		}
		if !matched {
			t.Errorf("phrase %q has no planted message", phrase)
		}
	}
	if !saw502 {
		t.Error("no planted message for 502")
	}
	// Every planted message classifies as its table says.
	for _, m := range plantedTransportMessages {
		got := matchTransportError(m.text, s)
		want := transportUnclassified
		switch m.kind {
		case "refusal":
			want = transportRefused
		case "offline":
			want = transportOffline
		}
		if got != want {
			t.Errorf("planted %q = %v, want %v", m.text, got, want)
		}
	}
}

func TestTransportErrors_RefusalBeatsTransport(t *testing.T) {
	s, err := readTransportErrors(repoScriptPath("transport-errors.txt"))
	if err != nil {
		t.Fatal(err)
	}
	text := "fatal: Authentication failed\ndial tcp 1.2.3.4:443: i/o timeout\nConnection refused"
	if got := matchTransportError(text, s); got != transportRefused {
		t.Errorf("refusal + transport = %v, want refused", got)
	}
}

func fakeGoInstall(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "go")
	script := "#!/bin/sh\n" + body
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return dir
}

func runToolsBuf(t *testing.T, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command("bash", append([]string{repoScriptPath("tools-buf.sh")}, args...)...)
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			t.Fatalf("tools-buf.sh: %v", err)
		}
	}
	return code, string(out)
}

func TestTransportErrors_BothMatchersAgree(t *testing.T) {
	s, err := readTransportErrors(repoScriptPath("transport-errors.txt"))
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range plantedTransportMessages {
		msg := m.text
		fakeGoInstall(t, "echo '"+strings.ReplaceAll(msg, "'", "'\\''")+"' >&2\nexit 1\n")
		code, _ := runToolsBuf(t, "download")
		goOffline := matchTransportError(msg, s) == transportOffline
		if (code == 77) != goOffline {
			t.Errorf("message %q: script exit %d, Go offline=%v", msg, code, goOffline)
		}
	}
}

func TestToolsBuf_TransportPhraseIs77EvenUnderVerifying(t *testing.T) {
	fakeGoInstall(t, "echo 'go: verifying github.com/bufbuild/buf v1.75.0: dial tcp 1.2.3.4:443: i/o timeout' >&2\nexit 1\n")
	if code, out := runToolsBuf(t, "download"); code != 77 {
		t.Errorf("verifying + dial tcp = %d, want 77: %s", code, out)
	}
}

func TestToolsBuf_ChecksumMismatchIs1EvenBesideATransportLine(t *testing.T) {
	fakeGoInstall(t, "echo 'verifying example.com/m v1.0.0: checksum mismatch' >&2\necho 'dial tcp 1.2.3.4:443: i/o timeout' >&2\nexit 1\n")
	if code, out := runToolsBuf(t, "download"); code != 1 {
		t.Errorf("checksum mismatch beside transport = %d, want 1: %s", code, out)
	}
	fakeGoInstall(t, "echo 'SECURITY ERROR' >&2\necho 'Connection refused' >&2\nexit 1\n")
	if code, _ := runToolsBuf(t, "download"); code != 1 {
		t.Errorf("SECURITY ERROR beside transport = %d, want 1", code)
	}
}

func TestToolsBuf_OldHostGoIs77(t *testing.T) {
	fakeGoInstall(t, "echo 'go: module github.com/bufbuild/buf requires go >= 1.28 (running go 1.27.5)' >&2\nexit 1\n")
	code, out := runToolsBuf(t, "download")
	if code != 77 {
		t.Errorf("old Go = %d, want 77: %s", code, out)
	}
	if !strings.Contains(out, "requires go >=") {
		t.Errorf("output lacks the version line: %s", out)
	}
	fakeGoInstall(t, "echo 'go: module x requires go >= 1.28' >&2\nexit 1\n")
	if code, _ := runToolsBuf(t, "build", filepath.Join(t.TempDir(), "buf")); code != 77 {
		t.Errorf("old Go on build = %d, want 77", code)
	}
}

func TestToolsBuf_EveryTransportPhraseIs77(t *testing.T) {
	s, err := readTransportErrors(repoScriptPath("transport-errors.txt"))
	if err != nil {
		t.Fatal(err)
	}
	for _, phrase := range append(append([]string{}, s.Git...), s.Go...) {
		msg := phrase
		for _, m := range plantedTransportMessages {
			if containsCaseInsensitive(m.text, phrase) {
				msg = m.text
				break
			}
		}
		fakeGoInstall(t, "echo '"+strings.ReplaceAll(msg, "'", "'\\''")+"' >&2\nexit 1\n")
		if code, out := runToolsBuf(t, "download"); code != 77 {
			t.Errorf("phrase %q (message %q) = %d, want 77: %s", phrase, msg, code, out)
		}
	}
}

func TestToolsBuf_DownloadFetchesTheBuildGraph(t *testing.T) {
	log := filepath.Join(t.TempDir(), "go.log")
	fakeGoInstall(t, "printf '%s\\n' \"$*\" >> \""+log+"\"\nexit 0\n")
	if code, out := runToolsBuf(t, "download"); code != 0 {
		t.Fatalf("download = %d: %s", code, out)
	}
	b, _ := os.ReadFile(log)
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "-C ") || !strings.Contains(lines[0], "mod download") ||
		!strings.Contains(lines[1], "list -deps github.com/bufbuild/buf/cmd/buf") {
		t.Errorf("go calls:\n%s", b)
	}
}

func TestToolsBuf_SetsItsGoEnvExplicitly(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, "goenv")
	if err := os.WriteFile(envFile, []byte("GOPRIVATE=example.com/private\nGONOSUMDB=example.com/private\nGOINSECURE=example.com\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOENV", envFile)
	log := filepath.Join(dir, "env.log")
	fakeGoInstall(t, "env > \""+log+"\"\nexit 0\n")
	if code, out := runToolsBuf(t, "download"); code != 0 {
		t.Fatalf("download = %d: %s", code, out)
	}
	b, _ := os.ReadFile(log)
	env := string(b)
	for _, want := range []string{
		"GOWORK=off", "GOENV=off", "GOFLAGS=-mod=readonly",
		"GOPROXY=https://proxy.golang.org", "GOSUMDB=sum.golang.org",
		"GONOSUMDB=\n", "GOPRIVATE=\n", "GOINSECURE=\n", "GOTOOLCHAIN=local",
	} {
		if !strings.Contains(env, want) {
			t.Errorf("go env lacks %q:\n%s", want, env)
		}
	}
	if strings.Contains(env, "GONOSUMCHECK") {
		t.Errorf("GONOSUMCHECK leaked into go env:\n%s", env)
	}
	fakeGoInstall(t, "env > \""+log+"\"\nexit 0\n")
	if code, out := runToolsBuf(t, "build", filepath.Join(dir, "buf")); code != 0 {
		t.Fatalf("build = %d: %s", code, out)
	}
	b, _ = os.ReadFile(log)
	if !strings.Contains(string(b), "GOPROXY=off") {
		t.Errorf("build did not set GOPROXY=off:\n%s", b)
	}
}

func FuzzMatchTransportError(f *testing.F) {
	s, err := readTransportErrors(repoScriptPath("transport-errors.txt"))
	if err != nil {
		f.Fatal(err)
	}
	for _, m := range plantedTransportMessages {
		f.Add(m.text)
	}
	f.Add("FATAL: AUTHENTICATION FAILED")
	f.Add("")
	containsInsensitive := func(hay, needle string) bool {
		n := strings.ToLower(needle)
		return strings.Contains(strings.ToLower(hay), n) ||
			strings.Contains(strings.ToLower(strings.ToUpper(hay)), n)
	}
	ref := func(text string) transportMatch {
		for _, p := range s.Refusals {
			if containsInsensitive(text, p) {
				return transportRefused
			}
		}
		for _, p := range append(append([]string{}, s.Git...), s.Go...) {
			if containsInsensitive(text, p) {
				return transportOffline
			}
		}
		return transportUnclassified
	}
	f.Fuzz(func(t *testing.T, text string) {
		got := matchTransportError(text, s)
		if got != ref(text) {
			t.Fatalf("match(%q) = %v, pure reference = %v", text, got, ref(text))
		}
		if got != matchTransportError(strings.ToLower(text), s) || got != matchTransportError(strings.ToUpper(text), s) {
			t.Fatalf("case-insensitive mismatch for %q: %v / %v / %v", text, got, matchTransportError(strings.ToLower(text), s), matchTransportError(strings.ToUpper(text), s))
		}
		// A refusal anywhere wins over every transport phrase.
		hasRefusal := false
		for _, p := range s.Refusals {
			if containsCaseInsensitive(text, p) {
				hasRefusal = true
			}
		}
		if hasRefusal && got != transportRefused {
			t.Fatalf("refusal input %q = %v", text, got)
		}
	})
}
