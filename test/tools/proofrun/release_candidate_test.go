package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// candidateRun runs release-candidate on the repository with o.
func (r *relRepo) candidateRun(o releaseCandidateOptions) (string, error) {
	r.t.Helper()
	o.Repo, o.Env, o.AppLogin = r.dir, r.env, testAppLogin
	return releaseCandidate(o)
}

func TestReleaseCandidate_FromDevelop(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	sum, err := s.candidateRun(releaseCandidateOptions{Version: "v0.5.0", From: s.d3[:12]})
	wantPassed(t, err, sum)
	if head := s.git("rev-parse", "HEAD"); head != s.d3 {
		t.Fatalf("HEAD is %s, want the develop commit %s", head, s.d3)
	}
	if _, code, _, _ := (releaseGit{dir: s.dir, env: s.env}).run("", "symbolic-ref", "-q", "HEAD"); code == 0 {
		t.Fatal("HEAD is on a branch; a candidate is built detached")
	}
	if !strings.Contains(sum, "a release from develop") || !strings.Contains(sum, "push") {
		t.Fatalf("the summary does not say what it is and what to push:\n%s", sum)
	}
}

func TestReleaseCandidate_Picked(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	sum, err := s.candidateRun(releaseCandidateOptions{Version: "v0.4.2", From: "v0.4.1", Picks: s.d3})
	wantPassed(t, err, sum)
	if parent := s.git("rev-parse", "HEAD^"); parent != s.d1 {
		t.Fatalf("HEAD^ is %s, want the base v0.4.1 %s", parent, s.d1)
	}
	got, err := pickTrailer(s.env, s.git("log", "-1", "--format=%B")+"\n")
	if err != nil || got != s.d3 {
		t.Fatalf("the pick's trailer is %q, %v; want %s", got, err, s.d3)
	}
	if strings.Contains(s.git("log", "-1", "--format=%B"), "cherry picked from") {
		t.Fatal("the pick carries a cherry-pick -x line")
	}
}

func TestReleaseCandidate_ConflictThenContinue(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	e1 := s.commit(s.d3, "refactor: line2", map[string]string{"app.txt": "line1\nLINE2\nline3\nline4\nline5\nline6\nline7\n"})
	e2 := s.commit(e1, "fix: line2 again", map[string]string{"app.txt": "line1\nLINE2!\nline3\nline4\nline5\nline6\nline7\n"})
	s.origin(e2, s.d1)
	s.git("checkout", "-q", "--detach", s.d1)
	o := releaseCandidateOptions{Version: "v0.4.2", From: "v0.4.1", Picks: e2 + " " + s.d3}
	sum, err := s.candidateRun(o)
	wantRefused(t, err, sum, e2, "conflict", "-continue")
	must.OK(t, os.WriteFile(filepath.Join(s.dir, "app.txt"), []byte("line1\nline2!\nline3\nline4\nline5\nline6\nline7\n"), 0o644))
	s.git("add", "app.txt")
	o.Continue = true
	sum, err = s.candidateRun(o)
	wantPassed(t, err, sum)
	var devs []string
	for _, c := range strings.Fields(s.git("rev-list", "--reverse", "HEAD", "^"+s.d1)) {
		dev, err := pickTrailer(s.env, s.git("log", "-1", "--format=%B", c)+"\n")
		must.OK(t, err)
		devs = append(devs, dev)
	}
	if strings.Join(devs, " ") != e2+" "+s.d3 {
		t.Fatalf("the picks are %q, want %s then %s", devs, e2, s.d3)
	}
	if !strings.Contains(sum, "conflicts when replayed") {
		t.Fatalf("the summary does not list the adapted pick:\n%s", sum)
	}
}

func TestReleaseCandidate_Refusals(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		o    func(s *scenario) releaseCandidateOptions
		want []string
	}{
		{"a version whose tag exists", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "v0.4.1", From: s.d3}
		}, []string{"tag v0.4.1 already exists"}},
		{"a release from develop that is not highest", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "v0.3.9", From: s.d3}
		}, []string{"not highest"}},
		{"a release from a commit not on develop", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "v0.5.0", From: s.commit(s.d1, "chore: side", map[string]string{"s": "s\n"})}
		}, []string{"not on origin/develop's first-parent history"}},
		{"a picked version that is not the newest tag plus one", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "v0.4.3", From: "v0.4.1", Picks: s.d3}
		}, []string{"plus one is v0.4.2"}},
		{"picks onto a tag that is not the series' newest", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "v0.4.2", From: "v0.4.0", Picks: s.d3}
		}, []string{"v0.4.0 is not", "newest tag v0.4.1"}},
		{"an unsupported series", func(s *scenario) releaseCandidateOptions {
			s.tag("v0.3.0", s.c0)
			return releaseCandidateOptions{Version: "v0.3.1", From: "v0.3.0", Picks: s.d3}
		}, []string{"predates the release model"}},
		{"a version that is not one", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "0.5.0", From: s.d3}
		}, []string{"not vMAJOR.MINOR.PATCH"}},
		{"a pick that is no commit", func(s *scenario) releaseCandidateOptions {
			return releaseCandidateOptions{Version: "v0.4.2", From: "v0.4.1", Picks: "deadbeef"}
		}, []string{`"deadbeef"`}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := newScenario(t)
			o := tt.o(s)
			s.git("checkout", "-q", "--detach", s.d1)
			sum, err := s.candidateRun(o)
			wantRefused(t, err, sum, tt.want...)
		})
	}
	t.Run("a dirty worktree", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		must.OK(t, os.WriteFile(filepath.Join(s.dir, "app.txt"), []byte("edited\n"), 0o644))
		sum, err := s.candidateRun(releaseCandidateOptions{Version: "v0.5.0", From: s.d3})
		wantRefused(t, err, sum, "uncommitted changes")
	})
}

func TestReleaseCandidate_Command(t *testing.T) {
	isolateReleaseGit(t)
	s := newScenario(t)
	if code := cmdReleaseCandidate([]string{"-version", "v0.5.0", "-from", s.d3, "-repo", s.dir}); code != 0 {
		t.Fatalf("release-candidate exited %d", code)
	}
	if code := cmdReleaseCandidate([]string{"-version", "v0.4.1", "-from", s.d3, "-repo", s.dir}); code != 1 {
		t.Fatalf("a refused release-candidate exited %d, want 1", code)
	}
	for _, args := range [][]string{{"-from", s.d3}, {"-version", "v0.5.0"}, {"-version", "v0.5.0", "-from", s.d3, "extra"}} {
		if code := cmdReleaseCandidate(args); code != 2 {
			t.Errorf("release-candidate %q exited %d, want 2", args, code)
		}
	}
}

// TestReleaseCandidate_ContinueWithoutPicksIsRefused: -continue resumes a
// picked candidate; with no picks it would skip the checkout and the clean
// check and offer whatever HEAD is for pushing.
func TestReleaseCandidate_ContinueWithoutPicksIsRefused(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	s.git("checkout", "-q", "--detach", s.d1)
	must.OK(t, os.WriteFile(filepath.Join(s.dir, "app.txt"), []byte("edited\n"), 0o644))
	sum, err := s.candidateRun(releaseCandidateOptions{Version: "v0.5.0", From: s.d3, Continue: true})
	wantRefused(t, err, sum, "-continue", "picks")
	if strings.Contains(sum, "git push") {
		t.Fatalf("a refused -continue offered a push:\n%s", sum)
	}
}
