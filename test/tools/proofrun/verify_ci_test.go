package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// ciCandidateRepo is a repository whose develop carries a non-empty nightly
// list and whose HEAD is a squash candidate one commit above develop's tip, as
// AGENTS.md §11.3(b) builds one. Its main is stale, behind develop, so a check
// that reads main instead of develop refuses. It returns develop's tip, its
// tree and HEAD's tree.
func ciCandidateRepo(t *testing.T) (dir, developTip, developTree, headTree string) {
	t.Helper()
	dir = t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = testGitEnv(os.Environ())
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(name, text string) {
		t.Helper()
		must.OK(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755))
		must.OK(t, os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644))
	}
	git("init", "-q", "-b", "develop")
	git("commit", "-q", "--allow-empty", "-m", "the last release")
	git("branch", "main")
	write("scripts/proof-nightly-tests.txt", developNightlyList)
	git("add", ".")
	git("commit", "-q", "-m", "develop")
	developTip, developTree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
	git("checkout", "-q", "-b", "candidate")
	write("f", "change")
	git("add", ".")
	git("commit", "-q", "-m", "feat: the candidate")
	return dir, developTip, developTree, git("rev-parse", "HEAD^{tree}")
}

// gitInRepo runs git in a fixture repository.
func gitInRepo(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = testGitEnv(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// ciMerged merges a CI-shaped proof — the parts proof.yml or nightly.yml
// uploads, with the run identity their merge job passes — of tree over base,
// and returns the directory a `gh run download` of its proof-<run>-a<n>
// artifact holds. repo is the repository the proved commit lives in (empty for
// the nightly tier, which has no proto gate); a full proof records the actual
// HEAD commit and a v0.4.0 root tag so verify's local proto binding holds.
func ciMerged(t *testing.T, repo, tier, tree, base string) string {
	t.Helper()
	f := newMergeFixture(t, tier, true)
	f.tree, f.base = tree, base
	commit := "c-" + tier
	var bases *protoBasesFile
	if tier == tierFull || tier == tierRelease {
		commit = gitInRepo(t, repo, "rev-parse", "HEAD^{commit}")
		tagCommit := ""
		if out, err := exec.Command("git", "-C", repo, "rev-parse", "--verify", "--quiet", "refs/tags/v0.4.0^{commit}").Output(); err == nil {
			tagCommit = strings.TrimSpace(string(out))
		}
		if tagCommit == "" {
			root := strings.Fields(gitInRepo(t, repo, "rev-list", "--max-parents=0", "HEAD"))[0]
			gitInRepo(t, repo, "tag", "-a", "v0.4.0", "-m", "v0.4.0", root)
			tagCommit = root
		}
		bases = &protoBasesFile{At: commit, Bases: []protoBase{{Tag: "v0.4.0", Commit: tagCommit}}}
	}
	f.plan.Tree, f.plan.BaseCommit, f.plan.Commit = tree, base, commit
	if bases != nil {
		f.protoBases = bases
		f.plan.ProtoBases = bases
	}
	// The plan job's start date, which the merged quarantine record carries.
	f.plan.CheckedOn = todayUTC().Format("2006-01-02")
	f.save()
	if tier == tierNightly {
		f.writePart(f.basePart("plan"), nil)
		build := f.basePart("build")
		build.Gates = []gateRecord{{Gate: "images", Result: "pass"}}
		build.Images = map[string]string{"activity-shell": "sha256:aaa"}
		f.writePart(build, nil)
		f.writeNightlyLanes()
	} else {
		f.writeCI()
	}
	f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
	r, code := f.merge("-ci-run-id", "4242", "-ci-attempt", "1", "-ci-event", "push", "-ci-url", "https://github.com/o/r/actions/runs/4242")
	if code != 0 || r.Result != "pass" {
		t.Fatalf("the %s CI proof did not pass: exit %d result %s: %v", tier, code, r.Result, r.Ineligible)
	}
	if r.CI == nil || r.CI.RunID != "4242" || len(r.Parts) < 2 {
		t.Fatalf("the %s proof is not CI-shaped: ci %+v parts %v", tier, r.CI, r.Parts)
	}
	if r.Quarantine == nil || r.Quarantine.CheckedOn == "" {
		t.Fatalf("the %s proof records no quarantine check date: %+v", tier, r.Quarantine)
	}
	return f.out
}

// TestVerify_ADownloadedCIProofIsMergeEvidence proves the local merge path
// takes a CI proof as its evidence (AGENTS.md §11.3(b), docs/PROOFS.md §10):
// a merged CI full proof of HEAD's exact tree over develop's tip passes
// `verify -proof`, a merged CI nightly proof of develop's tip passes
// `verify -nightly`, and both stop passing once develop moves.
func TestVerify_ADownloadedCIProofIsMergeEvidence(t *testing.T) {
	dir, developTip, developTree, headTree := ciCandidateRepo(t)
	full := ciMerged(t, dir, tierFull, headTree, developTip)
	nightly := ciMerged(t, "", tierNightly, developTree, developTip)
	t.Chdir(dir)
	quiet(t)
	if code := cmdVerify([]string{"-proof", full, "-nightly", nightly}); code != 0 {
		t.Fatalf("verify refused a CI full proof of HEAD's tree and a CI nightly proof of develop's tip: exit %d", code)
	}
	// Without a nightly proof the merge is not refused, whatever develop's
	// lists hold: the nightly of develop is GitHub's, and merge-check verifies a
	// nightly proof only when it is given one (AGENTS.md §11).
	if code := cmdVerify([]string{"-proof", full}); code != 0 {
		t.Errorf("verify without NIGHTLY= exited %d, want 0: develop's non-empty nightly list asks for no proof now", code)
	}
	// A CI full proof of another tree is no evidence for HEAD.
	other := ciMerged(t, dir, tierFull, developTree, developTip)
	if code := cmdVerify([]string{"-proof", other, "-nightly", nightly}); code != 1 {
		t.Errorf("verify of another tree's CI proof exited %d, want 1", code)
	}
	// A merge that moves develop invalidates both: the candidate's base and
	// the nightly proof's tree are no longer develop's tip.
	moved := exec.Command("git", "-C", dir, "update-ref", "refs/heads/develop", "HEAD")
	if out, err := moved.CombinedOutput(); err != nil {
		t.Fatalf("move develop: %v: %s", err, out)
	}
	if p := strings.Join(verifyNightlyProblems(nightly, strings.TrimSpace(mustGit("rev-parse", "develop"))), "\n"); !strings.Contains(p, "the nightly proof measured tree") {
		t.Errorf("a nightly proof of develop's old tip was accepted after develop moved: %q", p)
	}
	if code := cmdVerify([]string{"-proof", full, "-nightly", nightly}); code != 1 {
		t.Errorf("verify after develop moved exited %d, want 1", code)
	}
}

// A nightly proof asked for by name must exist: `-nightly ""` is a proof
// directory that is not there, never "no proof asked for". merge-check passes
// the flag only when NIGHTLY is set, but a script that passes it from an unset
// variable must not make the check it asked for vanish.
func TestVerify_AnEmptyNightlyValueIsNotAnAbsentFlag(t *testing.T) {
	dir, developTip, _, headTree := ciCandidateRepo(t)
	full := ciMerged(t, dir, tierFull, headTree, developTip)
	t.Chdir(dir)
	quiet(t)
	if code := cmdVerify([]string{"-proof", full}); code != 0 {
		t.Fatalf("verify with no -nightly flag exited %d, want 0", code)
	}
	if code := cmdVerify([]string{"-proof", full, "-nightly", ""}); code != 1 {
		t.Errorf("verify with an empty -nightly exited %d, want 1: the check it asked for was skipped", code)
	}
}

// TestVerify_ACandidateOnMainIsNoEvidence: a candidate built on main's tip,
// with a passing CI full proof based on main's tip, is not merge evidence: a
// change lands on develop, and merge-check judges it against develop's tip.
func TestVerify_ACandidateOnMainIsNoEvidence(t *testing.T) {
	dir, _, _, _ := ciCandidateRepo(t)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = testGitEnv(os.Environ())
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("checkout", "-q", "-b", "on-main", "main")
	must.OK(t, os.WriteFile(filepath.Join(dir, "g"), []byte("change"), 0o644))
	git("add", ".")
	git("commit", "-q", "-m", "feat: a candidate on main")
	mainTip := git("rev-parse", "main")
	full := ciMerged(t, dir, tierFull, git("rev-parse", "HEAD^{tree}"), mainTip)
	t.Chdir(dir)
	quiet(t)
	out := captureStdout(t, func() {
		if code := cmdVerify([]string{"-proof", full}); code != 1 {
			t.Errorf("verify of a candidate on main exited %d, want 1", code)
		}
	})
	if !strings.Contains(out, "is not develop's current tip") {
		t.Errorf("the refusal does not name develop's tip:\n%s", out)
	}
}

// captureStdout runs fn with os.Stdout sent to a file, and returns what it
// printed: verify reports on stdout with fmt.Printf.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "stdout")
	must.OK(t, err)
	prev := os.Stdout
	os.Stdout = f
	func() {
		defer func() { os.Stdout = prev }()
		fn()
	}()
	must.OK(t, f.Close())
	b, err := os.ReadFile(f.Name())
	must.OK(t, err)
	return string(b)
}
