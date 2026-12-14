package main

// release-main's tests push to a smart-HTTP remote: `git http-backend`, git's
// own server, run through net/http/cgi from the standard library. No
// third-party server was needed: git ships the server, and the standard
// library runs a CGI program, so the test speaks exactly the protocol
// GitHub does (fetch with --filter=blob:none, push) against real git.

import (
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// httpRemote serves a bare copy of r's origin/develop, origin/main and tags
// over smart HTTP and returns its URL and the bare repository's directory.
func httpRemote(t *testing.T, r *relRepo) (url, bare string) {
	t.Helper()
	root := t.TempDir()
	bare = filepath.Join(root, "repo.git")
	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = r.env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run(root, "init", "-q", "--bare", "-b", "main", bare)
	for _, kv := range [][2]string{{"http.receivepack", "true"}, {"uploadpack.allowFilter", "true"}, {"uploadpack.allowAnySHA1InWant", "true"}} {
		run(bare, "config", kv[0], kv[1])
	}
	run(r.dir, "push", "-q", bare, originDevelop+":refs/heads/develop", originMain+":refs/heads/main", "refs/tags/*:refs/tags/*")
	backend := filepath.Join(run(root, "--exec-path"), "git-http-backend")
	srv := httptest.NewServer(&cgi.Handler{
		Path: backend,
		Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=" + os.DevNull, "HOME=" + root},
		InheritEnv: []string{"PATH"},
	})
	t.Cleanup(srv.Close)
	return srv.URL + "/repo.git", bare
}

// remoteRef reads ref in the bare remote.
func remoteRef(t *testing.T, r *relRepo, bare, ref string) string {
	t.Helper()
	out, err := releaseGit{dir: bare, env: r.env}.line("rev-parse", ref)
	must.OK(t, err)
	return out
}

// mainRun runs release-main for tag against url.
func (r *relRepo) mainRun(tag, url string, rels []ghRelease, workdir string) (string, error) {
	r.t.Helper()
	return releaseMain(releaseMainOptions{Tag: tag, Remote: url, Releases: rels, AppLogin: testAppLogin, Workdir: workdir, Env: r.env})
}

func wantMoved(t *testing.T, got string, err error, want string) {
	t.Helper()
	if err != nil {
		t.Fatalf("release-main refused: %v", err)
	}
	if !strings.HasPrefix(got, "moved: "+want+" (") {
		t.Fatalf("release-main said %q, want moved: %s (…)", got, want)
	}
}

func TestReleaseMain_FastForwardRepeated(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.tag("v0.5.0", s.d3)
	url, bare := httpRemote(t, s.relRepo)
	rels := releases("v0.4.0", "v0.4.1", "v0.5.0")
	work := filepath.Join(t.TempDir(), "work")
	got, err := s.mainRun("v0.5.0", url, rels, work)
	wantMoved(t, got, err, "fast-forward")
	if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != s.d3 {
		t.Fatalf("main is %s, want %s", main, s.d3)
	}
	// It worked in a partial clone: a blob of R's tree is not there.
	w := releaseGit{dir: work, env: append(s.env, "GIT_NO_LAZY_FETCH=1")}
	if promisor, _ := w.line("config", "remote.origin.promisor"); promisor != "true" {
		t.Fatalf("remote.origin.promisor = %q, want true", promisor)
	}
	if ok, _ := w.yes("cat-file", "-e", s.d3+":fix2.txt"); ok {
		t.Fatal("a blob was fetched; release-main fetches with --filter=blob:none")
	}
	got, err = s.mainRun("v0.5.0", url, rels, "")
	wantMoved(t, got, err, "none")
	if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != s.d3 {
		t.Fatalf("a repeat moved main to %s", main)
	}
}

func TestReleaseMain_MergeRepeated(t *testing.T) {
	t.Parallel()
	// main holds a picked v0.4.2, which develop's d4 does not descend from:
	// main is not an ancestor of R, so main moves by a merge, not a failure.
	s := newScenario(t)
	p := s.pick(s.d1, s.d3)
	s.tag("v0.4.2", p)
	d4 := s.commit(s.d3, "feat: later", map[string]string{"later.txt": "later\n"})
	s.tag("v0.5.0", d4)
	s.origin(d4, p)
	url, bare := httpRemote(t, s.relRepo)
	rels := releases("v0.4.0", "v0.4.1", "v0.4.2", "v0.5.0")
	got, err := s.mainRun("v0.5.0", url, rels, "")
	wantMoved(t, got, err, "merge")
	main := remoteRef(t, s.relRepo, bare, "refs/heads/main")
	if parents := remoteRef(t, s.relRepo, bare, main+"^1") + " " + remoteRef(t, s.relRepo, bare, main+"^2"); parents != p+" "+d4 {
		t.Fatalf("main's parents are %s, want %s %s", parents, p, d4)
	}
	if tree, want := remoteRef(t, s.relRepo, bare, main+"^{tree}"), remoteRef(t, s.relRepo, bare, d4+"^{tree}"); tree != want {
		t.Fatalf("main's tree is %s, want R's %s", tree, want)
	}
	msg, err := releaseGit{dir: bare, env: s.env}.line("log", "-1", "--format=%s", main)
	must.OK(t, err)
	if msg != "chore(release): v0.5.0" {
		t.Fatalf("the merge's subject is %q", msg)
	}
	if tag := remoteRef(t, s.relRepo, bare, "refs/tags/v0.5.0^{commit}"); tag != d4 {
		t.Fatalf("the tag moved to %s", tag)
	}
	got, err = s.mainRun("v0.5.0", url, rels, "")
	wantMoved(t, got, err, "none")
	if again := remoteRef(t, s.relRepo, bare, "refs/heads/main"); again != main {
		t.Fatalf("a repeat moved main to %s", again)
	}
}

func TestReleaseMain_BackportMovesNothing(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.tag("v0.5.0", s.d3)
	s.origin(s.d3, s.d3)
	s.tag("v0.4.2", s.pick(s.d1, s.d3))
	url, bare := httpRemote(t, s.relRepo)
	got, err := s.mainRun("v0.4.2", url, releases("v0.4.0", "v0.4.1", "v0.4.2", "v0.5.0"), "")
	wantMoved(t, got, err, "none")
	if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != s.d3 {
		t.Fatalf("a backport moved main to %s", main)
	}
}

func TestReleaseMain_OvertakenMovesNothing(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.tag("v0.5.0", s.d2)
	s.tag("v0.5.1", s.d3)
	url, bare := httpRemote(t, s.relRepo)
	got, err := s.mainRun("v0.5.0", url, releases("v0.4.0", "v0.4.1", "v0.5.0", "v0.5.1"), "")
	wantMoved(t, got, err, "none")
	if !strings.Contains(got, "v0.5.1") {
		t.Fatalf("the reason does not name the release that overtook it: %q", got)
	}
	if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != s.d1 {
		t.Fatalf("an overtaken release moved main to %s", main)
	}
}

func TestReleaseMain_StrandedReachedThroughTheNextHighest(t *testing.T) {
	t.Parallel()
	// v0.4.2 published, but its release-main never ran: main stayed at d1.
	s := newScenario(t)
	p := s.pick(s.d1, s.d3)
	s.tag("v0.4.2", p)
	d4 := s.commit(s.d3, "feat: later", map[string]string{"later.txt": "later\n"})
	s.tag("v0.5.0", d4)
	s.origin(d4, s.d1)
	url, bare := httpRemote(t, s.relRepo)
	rels := releases("v0.4.0", "v0.4.1", "v0.4.2", "v0.5.0")
	got, err := s.mainRun("v0.5.0", url, rels, "")
	wantMoved(t, got, err, "fast-forward")
	if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != d4 {
		t.Fatalf("main is %s, want %s", main, d4)
	}
	// The stranded tag's tree is in main's: fix2.txt as v0.4.2 shipped it.
	if got, want := remoteRef(t, s.relRepo, bare, "refs/heads/main:fix2.txt"), remoteRef(t, s.relRepo, bare, p+":fix2.txt"); got != want {
		t.Fatalf("main's fix2.txt is %s, v0.4.2's %s", got, want)
	}
	got, err = s.mainRun("v0.4.2", url, rels, "")
	wantMoved(t, got, err, "none")
}

func TestReleaseMain_TagRunReleaseStates(t *testing.T) {
	t.Parallel()
	draft := publishedRelease("v0.5.0")
	draft.Draft = true
	tests := []struct {
		name string
		rels []ghRelease
		want string // "" moves main
	}{
		{"a published release moves main", releases("v0.4.0", "v0.4.1", "v0.5.0"), ""},
		{"no release is refused", releases("v0.4.0", "v0.4.1"), "v0.5.0 has no published release"},
		{"a draft is refused", append(releases("v0.4.0", "v0.4.1"), draft), "v0.5.0 has no published release"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := newScenario(t)
			s.tag("v0.5.0", s.d3)
			url, bare := httpRemote(t, s.relRepo)
			got, err := s.mainRun("v0.5.0", url, tt.rels, "")
			if tt.want == "" {
				wantMoved(t, got, err, "fast-forward")
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("release-main = %q, %v; want a refusal containing %q", got, err, tt.want)
			}
			if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != s.d1 {
				t.Fatalf("a refused release-main moved main to %s", main)
			}
		})
	}
	t.Run("a lightweight tag is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.git("tag", "v0.5.0", s.d3)
		url, _ := httpRemote(t, s.relRepo)
		if _, err := s.mainRun("v0.5.0", url, releases("v0.5.0"), ""); err == nil || !strings.Contains(err.Error(), "not an annotated tag") {
			t.Fatalf("release-main of a lightweight tag: %v", err)
		}
	})
}

func TestReleaseMain_Command(t *testing.T) {
	for _, args := range [][]string{
		{"-remote", "x", "-releases", "r", "-app-login", "a"},
		{"-tag", "v0.5.0", "-releases", "r", "-app-login", "a"},
		{"-tag", "v0.5.0", "-remote", "x", "-app-login", "a"},
		{"-tag", "v0.5.0", "-remote", "x", "-releases", "r"},
		{"-tag", "main", "-remote", "x", "-releases", "r", "-app-login", "a"},
	} {
		if code := cmdReleaseMain(args); code != 2 {
			t.Errorf("release-main %q exited %d, want 2", args, code)
		}
	}
}

// TestReleaseMain_ABackportBelowAHigherUnpublishedTagMovesNothing: main holds
// v0.4.2, v0.5.0 is tagged and not published, and the backport v0.4.3 is
// published. v0.4.3 is above everything main reaches and every published
// tag, and main is its ancestor, yet it is no highest release: a backport
// never moves main.
func TestReleaseMain_ABackportBelowAHigherUnpublishedTagMovesNothing(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	p2 := s.pick(s.d1, s.d3)
	s.tag("v0.4.2", p2)
	s.tag("v0.5.0", s.d3)
	f := s.commit(s.d3, "fix: three", map[string]string{"fix3.txt": "three\n"})
	s.origin(f, p2)
	p3 := s.pick(p2, f)
	s.tag("v0.4.3", p3)
	url, bare := httpRemote(t, s.relRepo)
	got, err := s.mainRun("v0.4.3", url, releases("v0.4.0", "v0.4.1", "v0.4.2", "v0.4.3"), "")
	wantMoved(t, got, err, "none")
	if !strings.Contains(got, "v0.5.0") {
		t.Fatalf("the reason does not name the higher tag: %q", got)
	}
	if main := remoteRef(t, s.relRepo, bare, "refs/heads/main"); main != p2 {
		t.Fatalf("a backport moved main to %s", main)
	}
}

// TestReleaseMain_ARemoteThatIsAnOptionIsRefused: a -remote that git would
// read as an option is never handed to git.
func TestReleaseMain_ARemoteThatIsAnOptionIsRefused(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.tag("v0.5.0", s.d3)
	_, err := s.mainRun("v0.5.0", "--upload-pack=touch pwned", releases("v0.5.0"), "")
	if err == nil || !strings.Contains(err.Error(), "-remote") {
		t.Fatalf("release-main with an option for -remote: %v", err)
	}
	if code := cmdReleaseMain([]string{"-tag", "v0.5.0", "-remote", "-x", "-releases", "r", "-app-login", "a"}); code != 2 {
		t.Fatalf("release-main -remote -x exited %d, want 2", code)
	}
}

// TestReleaseMain_TheMergeIdentityIsWholeOrTheTaggers: the merge commit is
// written by the tagger unless the environment names both its author and its
// committer; naming one alone never leaves the other to git's guess.
func TestReleaseMain_TheMergeIdentityIsWholeOrTheTaggers(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.tag("v0.5.0", s.d3)
	g := releaseGit{dir: s.dir, env: s.env}
	var committerOnly []string
	for _, kv := range s.env {
		if !strings.HasPrefix(kv, "GIT_AUTHOR_") {
			committerOnly = append(committerOnly, kv)
		}
	}
	got, err := taggerIdentity(g, "refs/tags/v0.5.0", committerOnly)
	must.OK(t, err)
	for _, want := range []string{"GIT_AUTHOR_NAME=t", "GIT_COMMITTER_NAME=t"} {
		if !slicesContains(got, want) {
			t.Fatalf("with only a committer named, the identity is %q; want the tagger's (%s)", got, want)
		}
	}
	if got, err := taggerIdentity(g, "refs/tags/v0.5.0", s.env); err != nil || got != nil {
		t.Fatalf("with author and committer named, the identity is %q; want the environment's", got)
	}
}

func slicesContains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// TestReleaseMain_ATagWithNoTaggerIsAnError: an identity that cannot be read
// from the tag is an error, never left to git's guess.
func TestReleaseMain_ATagWithNoTaggerIsAnError(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	var noAuthor []string
	for _, kv := range s.env {
		if !strings.HasPrefix(kv, "GIT_AUTHOR_") {
			noAuthor = append(noAuthor, kv)
		}
	}
	if got, err := taggerIdentity(releaseGit{dir: s.dir, env: s.env}, "refs/tags/v9.9.9", noAuthor); err == nil {
		t.Fatalf("taggerIdentity of a missing tag = %q, nil; want an error", got)
	}
}
