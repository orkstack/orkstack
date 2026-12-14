package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// baseRefRepo is a repository laid out as the release model finds one
// (design 10.1): develop's first-parent line, a side commit merged into it,
// a stale main and origin/main behind develop, and picked releases built on
// the tags of their series, off develop.
type baseRefRepo struct {
	t   *testing.T
	dir string
	// c is every named commit.
	c map[string]string
}

func newBaseRefRepo(t *testing.T) *baseRefRepo {
	t.Helper()
	r := &baseRefRepo{t: t, dir: t.TempDir(), c: map[string]string{}}
	r.git("init", "-q", "-b", "develop")
	r.commit("c0", "chore: v0.4.0")
	r.git("tag", "-a", "v0.4.0", "-m", "v0.4.0")
	// main and origin/main stay here, behind develop: a check that reads
	// them instead of origin/develop decides differently.
	r.git("branch", "main")
	r.git("update-ref", "refs/remotes/origin/main", r.c["c0"])
	r.commit("c1", "feat: v0.5.0")
	r.git("tag", "v0.5.0") // lightweight: a tag is a tag either way
	// s1 is on develop, but only as a merge's second parent.
	r.git("checkout", "-q", "-b", "side")
	r.commit("s1", "fix: on the side")
	r.git("checkout", "-q", "develop")
	r.commit("c2", "chore: develop moves")
	r.git("merge", "-q", "--no-ff", "-m", "chore: merge side", "side")
	r.c["m"] = r.git("rev-parse", "HEAD")
	r.commit("c3", "chore: develop's tip")
	r.git("update-ref", "refs/remotes/origin/develop", r.c["c3"])
	// Picked releases of the 0.4 series, on its tags.
	r.git("checkout", "-q", "-b", "picks", "v0.4.0")
	r.commit("p1", "fix: picked into v0.4.1")
	r.git("tag", "-a", "v0.4.1", "-m", "v0.4.1")
	r.commit("p2", "fix: picked into v0.4.2")
	// v0.4.10 sorts below v0.4.2 as a string; it is above it as a version.
	r.git("checkout", "-q", "-b", "far", "v0.4.0")
	r.commit("f1", "fix: far")
	r.git("tag", "-a", "v0.4.10", "-m", "v0.4.10")
	r.git("checkout", "-q", "develop")
	return r
}

func (r *baseRefRepo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = r.dir
	cmd.Env = testGitEnv(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (r *baseRefRepo) commit(name, message string) {
	r.t.Helper()
	must.OK(r.t, os.WriteFile(filepath.Join(r.dir, name), []byte(name), 0o644))
	r.git("add", name)
	r.git("commit", "-q", "-m", message)
	r.c[name] = r.git("rev-parse", "HEAD")
}

// TestBaseRefFor: every row of design 10.9's table, read against a repository
// in which main and origin/main are stale, so a mapping that reads either
// instead of origin/develop fails a row.
func TestBaseRefFor(t *testing.T) {
	r := newBaseRefRepo(t)
	tests := []struct {
		name                     string
		refName, refType, commit string
		prBase, mergeGroupBase   string
		want                     string
		wantErr                  string
	}{
		{name: "develop itself", refName: "develop", refType: "branch", commit: "c3", want: "develop"},
		{name: "a validate/full branch", refName: "validate/full/train-a", refType: "branch", commit: "c3", want: "develop"},
		{name: "any other branch", refName: "feature/foo", refType: "branch", commit: "p1", want: "develop"},
		{name: "main is any other branch", refName: "main", refType: "branch", commit: "c0", want: "develop"},
		{name: "a branch named like a tag is a branch", refName: "v0.4.1", refType: "branch", commit: "p1", want: "develop"},
		{name: "a tag that is no version", refName: "nightly-1", refType: "tag", commit: "p1", want: "develop"},
		{name: "a candidate on develop's first-parent line, not yet on main", refName: "validate/release/v0.6.0", refType: "branch", commit: "c3", want: "develop"},
		{name: "a release tag on develop's first-parent line", refName: "v0.5.0", refType: "tag", commit: "c1", want: "develop"},
		{name: "a picked tag takes its series' newest tag below it", refName: "v0.4.1", refType: "tag", commit: "p1", want: "v0.4.0"},
		{name: "a picked candidate takes v0.4.1, not v0.4.10", refName: "validate/release/v0.4.2", refType: "branch", commit: "p2", want: "v0.4.1"},
		{name: "a commit on develop only through a merge's second parent is picked", refName: "validate/release/v0.5.1", refType: "branch", commit: "s1", want: "v0.5.0"},
		{name: "a pull request into develop", refName: "12/merge", refType: "branch", commit: "c3", prBase: "develop", want: "develop"},
		{name: "a merge group into develop", refName: "gh-readonly-queue/develop/pr-1", refType: "branch", commit: "c3", mergeGroupBase: "refs/heads/develop", want: "develop"},
		{name: "a pull request into main", refName: "12/merge", refType: "branch", commit: "c3", prBase: "main", wantErr: "a pull request lands on develop"},
		{name: "a merge group into main", refName: "gh-readonly-queue/main/pr-1", refType: "branch", commit: "c3", mergeGroupBase: "refs/heads/main", wantErr: "a pull request lands on develop"},
		{name: "a picked minor has no tag of its series below it", refName: "validate/release/v0.7.0", refType: "branch", commit: "p1", wantErr: "no tag of the v0.7 series below v0.7.0"},
		{name: "a picked candidate not built on its base tag", refName: "validate/release/v0.5.1", refType: "branch", commit: "p1", wantErr: "is not built on v0.5.0"},
		{name: "a candidate branch whose name is no version", refName: "validate/release/v0.04.1", refType: "branch", commit: "c3", wantErr: "is not validate/release/vX.Y.Z"},
		{name: "an unknown commit", refName: "validate/release/v0.4.2", refType: "branch", commit: "unknown", wantErr: "is not a commit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			commit := tt.commit
			if c, ok := r.c[commit]; ok {
				commit = c
			}
			got, err := baseRefFor(baseRefInput{
				RefName: tt.refName, RefType: tt.refType, PRBase: tt.prBase,
				MergeGroupBase: tt.mergeGroupBase, Commit: commit, Repo: r.dir,
			})
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("baseRefFor = %q, %v; want an error containing %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("baseRefFor = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

// TestBaseRefFor_NoOriginDevelopIsARefusal: a release ref in a clone with no
// origin/develop cannot be placed, and is never given a base by guessing.
func TestBaseRefFor_NoOriginDevelopIsARefusal(t *testing.T) {
	r := newBaseRefRepo(t)
	r.git("update-ref", "-d", "refs/remotes/origin/develop")
	_, err := baseRefFor(baseRefInput{RefName: "v0.5.0", RefType: "tag", Commit: r.c["c1"], Repo: r.dir})
	if err == nil || !strings.Contains(err.Error(), "origin/develop") {
		t.Fatalf("err = %v, want a refusal naming origin/develop", err)
	}
}

// TestCmdBaseRef: the command prints the one line, refuses on stderr with
// exit 1, and refuses bad usage with exit 2.
func TestCmdBaseRef(t *testing.T) {
	r := newBaseRefRepo(t)
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantOut    string
		wantStderr string
	}{
		{"a picked tag", []string{"-ref-name", "v0.4.1", "-ref-type", "tag", "-commit", r.c["p1"], "-repo", r.dir}, 0, "v0.4.0\n", ""},
		{"develop", []string{"-ref-name", "develop", "-ref-type", "branch", "-commit", r.c["c3"], "-repo", r.dir}, 0, "develop\n", ""},
		{"a pull request into main", []string{"-ref-name", "1/merge", "-ref-type", "branch", "-pr-base", "main", "-commit", r.c["c3"], "-repo", r.dir}, 1, "", "a pull request lands on develop"},
		{"no ref type", []string{"-ref-name", "develop", "-commit", r.c["c3"]}, 2, "", "-ref-type"},
		{"a ref type that is neither", []string{"-ref-name", "develop", "-ref-type", "sha", "-commit", r.c["c3"]}, 2, "", "-ref-type"},
		{"no ref name", []string{"-ref-type", "branch", "-commit", r.c["c3"]}, 2, "", "-ref-name"},
		{"no commit", []string{"-ref-name", "develop", "-ref-type", "branch"}, 2, "", "-commit"},
		{"a stray argument", []string{"-ref-name", "develop", "-ref-type", "branch", "-commit", r.c["c3"], "extra"}, 2, "", "extra"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := runBaseRef(tt.args, &out, &errOut)
			if code != tt.wantCode {
				t.Fatalf("exit %d, want %d (stdout %q, stderr %q)", code, tt.wantCode, out.String(), errOut.String())
			}
			if out.String() != tt.wantOut {
				t.Errorf("stdout %q, want %q", out.String(), tt.wantOut)
			}
			if !strings.Contains(errOut.String(), tt.wantStderr) {
				t.Errorf("stderr %q lacks %q", errOut.String(), tt.wantStderr)
			}
		})
	}
}

// TestBaseRefRelease: which refs name a release, and which version. A
// candidate branch must be exactly validate/release/vX.Y.Z; a tag is a release
// only when it is exactly vX.Y.Z, and any other tag or branch is not one.
func TestBaseRefRelease(t *testing.T) {
	tests := []struct {
		refName, refType string
		want             string // "" when no release
		wantErr          bool
	}{
		{"validate/release/v0.4.1", "branch", "v0.4.1", false},
		{"validate/release/v12.0.0", "branch", "v12.0.0", false},
		{"v0.4.1", "tag", "v0.4.1", false},
		{"v0.4.1", "branch", "", false},
		{"validate/release/v0.4.1", "tag", "", false},
		{"develop", "branch", "", false},
		{"validate/full/v0.4.1", "branch", "", false},
		{"v0.04.1", "tag", "", false},
		{"v0.4.1-rc1", "tag", "", false},
		{"refs/tags/v0.4.1", "tag", "", false},
		{"validate/release/v0.04.1", "branch", "", true},
		{"validate/release/v0.4.1-rc1", "branch", "", true},
		{"validate/release/x/v0.4.1", "branch", "", true},
		{"validate/release/", "branch", "", true},
	}
	for _, tt := range tests {
		v, ok, err := baseRefRelease(tt.refName, tt.refType)
		if (err != nil) != tt.wantErr {
			t.Errorf("baseRefRelease(%q, %q) error = %v, want error %v", tt.refName, tt.refType, err, tt.wantErr)
			continue
		}
		got := ""
		if ok {
			got = v.String()
		}
		if got != tt.want {
			t.Errorf("baseRefRelease(%q, %q) = %q, want %q", tt.refName, tt.refType, got, tt.want)
		}
	}
}

// FuzzBaseRefRelease: a ref taken for a release names exactly the version it
// gives, as a candidate branch or a tag, so a ref and its version never
// differ; and only a candidate branch is ever refused.
func FuzzBaseRefRelease(f *testing.F) {
	for _, s := range []string{"validate/release/v0.4.1", "v0.4.1", "refs/tags/v0.4.1", "validate/release/v0.4.1-rc1",
		"v0.04.1", "validate/release/", "validate/release/v1.2.3\n", "v99999999999999999999.0.0", "develop", ""} {
		f.Add(s, "branch")
		f.Add(s, "tag")
	}
	f.Fuzz(func(t *testing.T, refName, refType string) {
		v, ok, err := baseRefRelease(refName, refType)
		if err != nil {
			if refType != "branch" || !strings.HasPrefix(refName, baseRefReleasePrefix) {
				t.Fatalf("baseRefRelease(%q, %q) refused a ref that is no candidate branch: %v", refName, refType, err)
			}
			return
		}
		if !ok {
			return
		}
		switch refType {
		case "branch":
			if refName != baseRefReleasePrefix+v.String() {
				t.Fatalf("branch %q taken as release %s", refName, v)
			}
		case "tag":
			if refName != v.String() {
				t.Fatalf("tag %q taken as release %s", refName, v)
			}
		default:
			t.Fatalf("ref type %q taken as a release", refType)
		}
	})
}

// TestProofScript_TakesItsBaseRefAsGiven: scripts/proof.sh takes the base ref
// it records from --base-ref, refuses one that names nothing before it writes
// anything, and passes it to the integration plan, local and CI, never
// deriving a name from a commit.
func TestProofScript_TakesItsBaseRefAsGiven(t *testing.T) {
	script := filepath.Join("..", "..", "..", "scripts", "proof.sh")
	for _, tt := range []struct {
		name, want string
		args       []string
	}{
		{"an empty base ref", "--base-ref names no ref", []string{"--base-ref", "", "e109-probe"}},
		{"a base ref that is no commit", "--base-ref no-such-ref-e109 is not a commit", []string{"--base-ref=no-such-ref-e109", "e109-probe"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			out, err := exec.Command("bash", append([]string{script}, tt.args...)...).CombinedOutput()
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() != 2 || !strings.Contains(string(out), tt.want) {
				t.Fatalf("proof.sh %v: %v, %s; want exit 2 naming %q", tt.args, err, out, tt.want)
			}
		})
	}
	for _, f := range []string{"proof.sh", "proof-part.sh"} {
		b, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", f))
		must.OK(t, err)
		if !strings.Contains(string(b), `-base-ref "$BASE" -base-commit "$BASE_COMMIT"`) {
			t.Errorf("scripts/%s does not pass its base ref to the integration plan", f)
		}
		if strings.Contains(string(b), "--abbrev-ref") {
			t.Errorf("scripts/%s derives a ref name from a commit", f)
		}
	}
}

// TestBaseRefFor_TheBaseIsReadAsATag: a ref that git would resolve before
// the tag of the same name (refs/v0.4.1) never stands in for the base tag.
func TestBaseRefFor_TheBaseIsReadAsATag(t *testing.T) {
	r := newBaseRefRepo(t)
	r.git("update-ref", "refs/v0.4.1", r.c["c3"])
	got, err := baseRefFor(baseRefInput{RefName: "validate/release/v0.4.2", RefType: "branch", Commit: r.c["p2"], Repo: r.dir})
	if err != nil || got != "v0.4.1" {
		t.Fatalf("baseRefFor = %q, %v; want v0.4.1", got, err)
	}
}

// TestBaseRefFor_AgreesWithTheReleaseCommands: proof.yml's base and the
// base release-check and release-candidate pick onto are one function's
// answer, for every version of the repository's series.
func TestBaseRefFor_AgreesWithTheReleaseCommands(t *testing.T) {
	r := newBaseRefRepo(t)
	g := releaseGit{dir: r.dir, env: testGitEnv(os.Environ())}
	r.git("update-ref", "refs/remotes/origin/develop", r.c["c3"])
	st, err := loadReleaseState(g, nil)
	must.OK(t, err)
	for _, ver := range []string{"v0.4.1", "v0.4.2", "v0.4.11", "v0.5.1", "v0.7.0"} {
		v, err := dist.ParseVersion(ver)
		must.OK(t, err)
		want, ok := st.baseOf(v)
		got, err := baseRefTag(g, v)
		if !ok {
			if err == nil {
				t.Errorf("%s: base-ref names %s, release commands none", ver, got.Name())
			}
			continue
		}
		if err != nil || got.Name() != want.Name() {
			t.Errorf("%s: base-ref %s, %v; release commands %s", ver, got.Name(), err, want.Name())
		}
	}
}
