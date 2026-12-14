package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The release commands' tests build real git repositories: develop, main,
// tags, picks and backports, each a commit of its own in t.TempDir(), and
// run the commands on them. origin/develop and origin/main are set as the
// remote-tracking refs a fetch-depth 0 checkout has.

const testAppLogin = "orkstack-release[bot]"

// relRepo is one test's repository.
type relRepo struct {
	t   *testing.T
	dir string
	env []string
}

func newRelRepo(t *testing.T) *relRepo {
	t.Helper()
	r := &relRepo{t: t, dir: t.TempDir(), env: testGitEnv(os.Environ())}
	r.git("init", "-q", "-b", "develop")
	return r
}

// git runs git in the repository and returns its trimmed output.
func (r *relRepo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = r.dir
	cmd.Env = r.env
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// commit makes a commit on parent ("" for a root) changing files: a value
// of "" deletes the file. It returns the commit.
func (r *relRepo) commit(parent, msg string, files map[string]string) string {
	r.t.Helper()
	if parent == "" {
		r.git("checkout", "-q", "--orphan", "root-"+filepath.Base(r.t.TempDir()))
		r.git("rm", "-rfq", "--ignore-unmatch", ".")
	} else {
		r.git("checkout", "-q", "--detach", parent)
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		path := filepath.Join(r.dir, name)
		if files[name] == "" {
			must.OK(r.t, os.Remove(path))
			continue
		}
		must.OK(r.t, os.MkdirAll(filepath.Dir(path), 0o755))
		must.OK(r.t, os.WriteFile(path, []byte(files[name]), 0o644))
	}
	r.git("add", "-A")
	r.git("commit", "-q", "--allow-empty", "-m", msg)
	return r.git("rev-parse", "HEAD")
}

// pick makes a pick of dev on onto, as release-candidate does: a real
// cherry-pick, its message rebuilt by bundle-message.
func (r *relRepo) pick(onto, dev string) string {
	r.t.Helper()
	r.git("checkout", "-q", "--detach", onto)
	r.git("cherry-pick", dev)
	msg, err := bundleMessage(r.env, dev, r.git("log", "-1", "--format=%B")+"\n")
	must.OK(r.t, err)
	r.git("commit", "-q", "--amend", "-m", msg)
	return r.git("rev-parse", "HEAD")
}

// adaptedPick makes a pick of dev on onto that carries files instead of
// dev's own change, as a pick adapted by hand does.
func (r *relRepo) adaptedPick(onto, dev string, files map[string]string) string {
	r.t.Helper()
	return r.commit(onto, "fix: adapted\n\n"+pickTrailerKey+": "+dev, files)
}

// tag makes the annotated tag name on commit.
func (r *relRepo) tag(name, commit string) {
	r.t.Helper()
	r.git("tag", "-a", "-m", name, name, commit)
}

// origin points origin/develop and origin/main at develop and main.
func (r *relRepo) origin(develop, main string) {
	r.t.Helper()
	r.git("update-ref", originDevelop, develop)
	r.git("update-ref", originMain, main)
}

// changelog is a CHANGELOG.md with one section per entry, newest first:
// {"0.4.1", "- a fix"}.
func changelog(sections ...[2]string) string {
	var b strings.Builder
	b.WriteString("# Changelog\n\nAll notable changes.\n\n## [Unreleased]\n")
	for _, s := range sections {
		b.WriteString("\n## [" + s[0] + "] - 2026-12-01\n\n" + s[1] + "\n")
	}
	return b.String()
}

// releases is the GitHub releases list: each tag published by the release
// App with every asset a release uploads.
func releases(tags ...string) []ghRelease {
	var out []ghRelease
	for _, tag := range tags {
		out = append(out, publishedRelease(tag))
	}
	return out
}

func publishedRelease(tag string) ghRelease {
	rel := ghRelease{TagName: tag}
	rel.Author.Login = testAppLogin
	rel.Assets = append(rel.Assets, ghAsset{Name: dist.SumsFile})
	for _, target := range dist.Targets() {
		rel.Assets = append(rel.Assets, ghAsset{Name: target.Asset()})
	}
	return rel
}

// scenario is the history most tests start from:
//
//	c0  v0.4.0, the first release
//	d1  v0.4.1, a release from develop; main is here; both published
//	d2  a feature on develop
//	d3  a fix on develop, with its [0.4.2] section (and v0.5.0's); origin/develop
type scenario struct {
	*relRepo
	c0, d1, d2, d3 string
}

var (
	cl040 = [2]string{"0.4.0", "- the first release"}
	cl041 = [2]string{"0.4.1", "- fix one"}
	cl042 = [2]string{"0.4.2", "- fix two"}
	cl050 = [2]string{"0.5.0", "- v5"}
	// clD3 is d3's CHANGELOG.md: the [0.5.0] section is there too, so a
	// release from develop at d3 is v0.5.0.
	clD3 = changelog(cl050, cl042, cl041, cl040)
)

func newScenario(t *testing.T) *scenario {
	t.Helper()
	r := newRelRepo(t)
	s := &scenario{relRepo: r}
	s.c0 = r.commit("", "feat: the first release", map[string]string{
		"CHANGELOG.md": changelog(cl040), "app.txt": "line1\nline2\nline3\nline4\nline5\nline6\nline7\n",
	})
	r.tag("v0.4.0", s.c0)
	s.d1 = r.commit(s.c0, "fix: one", map[string]string{"CHANGELOG.md": changelog(cl041, cl040), "fix1.txt": "one\n"})
	r.tag("v0.4.1", s.d1)
	s.d2 = r.commit(s.d1, "feat: a feature", map[string]string{"feature.txt": "feature\n"})
	s.d3 = r.commit(s.d2, "fix: two", map[string]string{"CHANGELOG.md": clD3, "fix2.txt": "two\n"})
	r.origin(s.d3, s.d1)
	return s
}

// check runs release-check on the repository with o, filling in the
// repository, its environment and the App's login.
func (r *relRepo) check(o releaseCheckOptions) (releaseOutputs, string, error) {
	r.t.Helper()
	o.Repo, o.Env, o.AppLogin = r.dir, r.env, testAppLogin
	if o.Releases == nil {
		o.Releases = []ghRelease{}
	}
	return releaseCheck(o)
}

// candidate is the options of a candidate run of version on commit.
func candidate(version, sha string, rels []ghRelease) releaseCheckOptions {
	return releaseCheckOptions{Kind: "candidate", RefName: candidatePrefix + version, SHA: sha, Version: version, Releases: rels}
}

// tagRun is the options of a tag run of version on commit.
func tagRun(version, sha string, rels []ghRelease) releaseCheckOptions {
	return releaseCheckOptions{Kind: "tag", RefName: version, SHA: sha, Releases: rels}
}

// wantRefused fails unless err is a refusal containing every want.
func wantRefused(t *testing.T, err error, summary string, want ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("passed; want a refusal containing %q\nsummary:\n%s", want, summary)
	}
	for _, w := range want {
		if !strings.Contains(err.Error(), w) {
			t.Fatalf("refused with %q; want it to contain %q", err, w)
		}
	}
}

// wantPassed fails unless err is nil.
func wantPassed(t *testing.T, err error, summary string) {
	t.Helper()
	if err != nil {
		t.Fatalf("refused: %v\nsummary:\n%s", err, summary)
	}
}
