package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

const (
	pickA = "0123456789abcdef0123456789abcdef01234567"
	pickB = "89abcdef0123456789abcdef0123456789abcdef"
)

func TestReleasePickTrailer(t *testing.T) {
	t.Parallel()
	env := testGitEnv(os.Environ())
	tests := []struct {
		name string
		msg  string
		want string
		err  string
	}{
		{"the trailer alone", "fix(engine): a fix\n\nA body.\n\nCherry-picked-from: " + pickA + "\n", pickA, ""},
		{"mixed with Signed-off-by", "fix: x\n\nbody\n\nSigned-off-by: a <a@a>\nCherry-picked-from: " + pickA + "\nSigned-off-by: b <b@b>\n", pickA, ""},
		{"odd case", "fix: x\n\ncherry-PICKED-From: " + pickA + "\n", pickA, ""},
		{"a proof quote with a divider above the trailers", "fix: x\n\nproof:\n---\nResult: PASS\n\nCherry-picked-from: " + pickA + "\n", pickA, ""},
		{"not in the last paragraph", "fix: x\n\nCherry-picked-from: " + pickA + "\n\nA paragraph after it.\n", "", "no Cherry-picked-from trailer"},
		{"missing", "fix: x\n\nSigned-off-by: a <a@a>\n", "", "no Cherry-picked-from trailer"},
		{"two of them", "fix: x\n\nCherry-picked-from: " + pickA + "\nCherry-picked-from: " + pickB + "\n", "", "2 Cherry-picked-from trailers"},
		{"a short sha", "fix: x\n\nCherry-picked-from: 0123456\n", "", "not a whole commit"},
		{"upper-case hex", "fix: x\n\nCherry-picked-from: " + strings.ToUpper(pickA) + "\n", "", "not a whole commit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := pickTrailer(env, tt.msg)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("pickTrailer = %q, %v; want an error containing %q", got, err, tt.err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("pickTrailer = %q, %v; want %s", got, err, tt.want)
			}
		})
	}
}

// FuzzReleaseTrailerLines: trailerValues, the reader of `git
// interpret-trailers --parse` output, is held to two properties without a
// second reading of its own: a Cherry-picked-from line added after the output
// (in any case of the key) adds exactly that one value, last, and a line of
// another key added before it changes no value.
func FuzzReleaseTrailerLines(f *testing.F) {
	for _, seed := range []string{
		"Cherry-picked-from: " + pickA + "\n",
		"Signed-off-by: a <a@a>\ncherry-picked-from: " + pickA + "\n",
		"Cherry-picked-from:" + pickA,
		"Cherry-picked-from-x: y\n",
		": \n\n",
		"CHERRY-PICKED-FROM:   spaced  \r\n",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, out string) {
		before := trailerValues(out, pickTrailerKey)
		for _, v := range before {
			if v != strings.TrimSpace(v) {
				t.Fatalf("%q: value %q is not trimmed", out, v)
			}
		}
		after := trailerValues(out+"\ncHeRrY-pIcKeD-fRoM:  "+pickB+" \n", pickTrailerKey)
		if len(after) != len(before)+1 || after[len(after)-1] != pickB || !slices.Equal(after[:len(before)], before) {
			t.Fatalf("%q: a trailer line added after it read %q, before %q", out, after, before)
		}
		if other := trailerValues("Signed-off-by: "+pickB+"\n"+out, pickTrailerKey); !slices.Equal(other, before) {
			t.Fatalf("%q: a line of another key added before it read %q, before %q", out, other, before)
		}
	})
}

// FuzzBundleMessagePickTrailer: whatever the message, bundle-message either
// refuses it or writes one whose trailer release-candidate and release-check
// read back as exactly the pick, and whose subject is the message's own.
func FuzzBundleMessagePickTrailer(f *testing.F) {
	for _, seed := range []string{
		"fix(engine): a fix\n",
		"fix: x\n\nA body.\n\nproof: proof/run-1 PASS\n\nSigned-off-by: a <a@a>\n",
		"fix: x\n\n---\nResult: PASS\n",
		"fix: x\n\n#123 is the issue\n",
		"fix: x\n\nCherry-picked-from: " + pickA + "\n",
		"fix: x\n\n(cherry picked from commit " + pickA + ")\n",
		"fix: x\n\nCherry-picked-from: " + pickB + "\n",
		"fix: x\n\nCherry-picked-from: " + pickA + "\n\nA paragraph after it.\n",
		"\n \n",
	} {
		f.Add(seed)
	}
	env := testGitEnv(os.Environ())
	f.Fuzz(func(t *testing.T, msg string) {
		out, err := bundleMessage(env, pickA, msg)
		if err != nil {
			return
		}
		got, err := pickTrailer(env, out)
		if err != nil || got != pickA {
			t.Fatalf("bundleMessage(%q) wrote %q, which reads back as %q, %v", msg, out, got, err)
		}
	})
}

func TestBundleMessage(t *testing.T) {
	t.Parallel()
	env := testGitEnv(os.Environ())
	tests := []struct {
		name string
		msg  string
		want string
		err  string
	}{
		{"a subject alone", "fix(engine): a fix\n", "fix(engine): a fix\n\nCherry-picked-from: " + pickA + "\n", ""},
		{"after the other trailers", "fix: x\n\nA body.\n\nproof: proof/run-1 PASS\n\nSigned-off-by: a <a@a>\n",
			"fix: x\n\nA body.\n\nproof: proof/run-1 PASS\n\nSigned-off-by: a <a@a>\nCherry-picked-from: " + pickA + "\n", ""},
		{"a proof quote with a divider", "fix: x\n\n---\nResult: PASS\n",
			"fix: x\n\n---\nResult: PASS\n\nCherry-picked-from: " + pickA + "\n", ""},
		{"a line that opens with a hash kept", "fix: x\n\n#123 is the issue\n", "fix: x\n\n#123 is the issue\n\nCherry-picked-from: " + pickA + "\n", ""},
		{"already carrying the same trailer", "fix: x\n\nCherry-picked-from: " + pickA + "\n", "fix: x\n\nCherry-picked-from: " + pickA + "\n", ""},
		{"a cherry-pick -x line", "fix: x\n\n(cherry picked from commit " + pickA + ")\n", "", "cherry-pick -x"},
		{"another pick's trailer", "fix: x\n\nCherry-picked-from: " + pickB + "\n", "", pickB},
		{"an empty message", "\n \n", "", "empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := bundleMessage(env, pickA, tt.msg)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("bundleMessage = %q, %v; want an error containing %q", got, err, tt.err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("bundleMessage = %q, %v; want %q", got, err, tt.want)
			}
			if pick, err := pickTrailer(env, got); err != nil || pick != pickA {
				t.Fatalf("the message it wrote parses as %q, %v", pick, err)
			}
		})
	}
}

// TestBundleMessage_Command: the subcommand writes the message to -out, and
// refuses a pick that is not a whole commit and missing flags.
func TestBundleMessage_Command(t *testing.T) {
	isolateReleaseGit(t)
	dir := t.TempDir()
	in := filepath.Join(dir, "in")
	out := filepath.Join(dir, "out")
	must.OK(t, os.WriteFile(in, []byte("fix: x\n"), 0o644))
	if code := cmdBundleMessage([]string{"-pick", pickA, "-message-file", in, "-out", out}); code != 0 {
		t.Fatalf("bundle-message exited %d", code)
	}
	got, err := os.ReadFile(out)
	must.OK(t, err)
	if want := "fix: x\n\nCherry-picked-from: " + pickA + "\n"; string(got) != want {
		t.Fatalf("wrote %q, want %q", got, want)
	}
	for _, args := range [][]string{
		{"-pick", "abc", "-message-file", in, "-out", out},
		{"-message-file", in, "-out", out},
		{"-pick", pickA, "-out", out},
		{"-pick", pickA, "-message-file", in},
	} {
		if code := cmdBundleMessage(args); code != 2 {
			t.Errorf("bundle-message %q exited %d, want 2", args, code)
		}
	}
	must.OK(t, os.WriteFile(in, []byte("fix: x\n\n(cherry picked from commit "+pickA+")\n"), 0o644))
	if code := cmdBundleMessage([]string{"-pick", pickA, "-message-file", in, "-out", out}); code != 1 {
		t.Errorf("bundle-message of a -x message exited %d, want 1", code)
	}
}

// isolateReleaseGit gives the git a command-level test runs the same
// isolation testGitEnv gives: no developer configuration and a fixed
// identity. It sets the process environment, so its test is not parallel.
func isolateReleaseGit(t *testing.T) {
	t.Helper()
	for _, kv := range testGitEnv(nil) {
		k, v, _ := strings.Cut(kv, "=")
		t.Setenv(k, v)
	}
	for _, k := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_TEMPLATE_DIR"} {
		t.Setenv(k, "")
		must.OK(t, os.Unsetenv(k))
	}
}

// TestReleaseTrailers_RepositoryConfigDoesNotApply: a repository's trailer.*
// configuration (here a trailer command, which adds a line to every message
// it writes) never reaches the trailer the release commands write or read,
// whatever directory they run in. It changes the working directory, so it is
// not parallel.
func TestReleaseTrailers_RepositoryConfigDoesNotApply(t *testing.T) {
	r := newRelRepo(t)
	r.git("config", "trailer.injected.command", "echo injected")
	r.git("config", "trailer.ifexists", "replace")
	t.Chdir(r.dir)
	got, err := bundleMessage(r.env, pickA, "fix: x\n")
	if err != nil || got != "fix: x\n\nCherry-picked-from: "+pickA+"\n" {
		t.Fatalf("bundleMessage in a configured repository = %q, %v", got, err)
	}
	if _, err := pickTrailer(r.env, "fix: x\n\nCherry-picked-from: "+pickA+"\nCherry-picked-from: "+pickB+"\n"); err == nil {
		t.Fatal("two trailers read as one in a configured repository")
	}
}
