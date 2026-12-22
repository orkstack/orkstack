package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The tests in this file guard the places that enforce the GPU-host rule,
// which the rule's own paths: header does not name: cmdVerify's call of
// mergeGPUProblems (merge-check), merger.merge's call of mergeGPU (every
// merged proof), and the Makefile's GPU= pass-through to -gpu. Widening the
// header to all of proofrun and the Makefile would make every harness change
// need a GPU-host proof, which is the user's decision; instead a change that
// removes or weakens any of these call sites fails the merge gate here.

// gpuCandidateList is develop's GPU-host list in the call-site tests: one row and
// a header naming one covered file.
const gpuCandidateList = "# paths: internal/orker/gpu_boot.go\n" +
	gpuPkg + "\tTestIntegrationGPU_A\tTestCover\t2026-11-18 Daniel Santos\tbecause\n"

// gpuCandidateRepo is a repository whose develop carries gpuCandidateList and
// the covered file, and a candidate branch, one commit on develop's tip, that
// writes content to file. Its main is stale: one commit behind develop, with
// no list. It returns the repository, develop's tip and the candidate's tree.
func gpuCandidateRepo(t *testing.T, file, content string) (dir, developTip, headTree string) {
	t.Helper()
	r := &squashRepo{t: t, dir: t.TempDir()}
	r.git("init", "-q", "-b", "develop")
	r.git("commit", "-q", "--allow-empty", "-m", "chore: the last release")
	r.git("branch", "main")
	must.OK(t, os.MkdirAll(filepath.Join(r.dir, "scripts"), 0o755))
	must.OK(t, os.MkdirAll(filepath.Join(r.dir, "internal/orker"), 0o755))
	must.OK(t, os.WriteFile(filepath.Join(r.dir, gpuListFile), []byte(gpuCandidateList), 0o644))
	r.commit("internal/orker/gpu_boot.go", "x", "chore: the tip of develop")
	developTip = r.git("rev-parse", "develop")
	r.git("checkout", "-q", "-b", "candidate")
	must.OK(t, os.MkdirAll(filepath.Dir(filepath.Join(r.dir, file)), 0o755))
	r.commit(file, content, "feat(orker): the candidate")
	return r.dir, developTip, r.git("rev-parse", "HEAD^{tree}")
}

// TestVerify_GPURuleIsEnforcedByMergeCheck drives merge-check's entry point,
// cmdVerify: a candidate that changes a covered path is refused without
// -gpu, and accepted with a passing GPU-host-tier proof of its tree; one that
// changes no covered path needs none.
func TestVerify_GPURuleIsEnforcedByMergeCheck(t *testing.T) {
	dir, developTip, headTree := gpuCandidateRepo(t, "internal/orker/gpu_boot.go", "changed")
	full := ciMerged(t, dir, tierFull, headTree, developTip)
	gpu := writeGPUProof(t, passingGPUProof(tierGPU, headTree))
	other := writeGPUProof(t, passingGPUProof(tierGPU, "another-tree"))
	// The merges run before either Chdir: a merge reads the list in its
	// working directory, and these proofs are of trees whose lists are not
	// the candidates'.
	untouched, tip2, tree2 := gpuCandidateRepo(t, "README.md", "changed")
	full2 := ciMerged(t, untouched, tierFull, tree2, tip2)
	t.Chdir(dir)
	quiet(t)
	if code := cmdVerify([]string{"-proof", full}); code != 1 {
		t.Fatalf("merge-check of a change to a covered path without -gpu exited %d, want 1", code)
	}
	if code := cmdVerify([]string{"-proof", full, "-gpu", other}); code != 1 {
		t.Fatalf("merge-check with a GPU-host proof of another tree exited %d, want 1", code)
	}
	if code := cmdVerify([]string{"-proof", full, "-gpu", gpu}); code != 0 {
		t.Fatalf("merge-check with a passing GPU-host-tier proof of the tree exited %d, want 0", code)
	}
	t.Chdir(untouched)
	if code := cmdVerify([]string{"-proof", full2}); code != 0 {
		t.Fatalf("merge-check of a change to no covered path exited %d, want 0", code)
	}
}

// TestVerify_AnAddedGPUTestMergesOnACIProofAndAGPUProof: a full proof off the
// GPU host passes with the entry a change adds host-deferred, so merge-check is
// what makes the change run it: it refuses the full proof alone and one beside a
// GPU-host proof of another tree, and accepts both proofs of the one tree.
func TestVerify_AnAddedGPUTestMergesOnACIProofAndAGPUProof(t *testing.T) {
	dir, developTip, tree := gpuCandidateRepo(t, gpuListFile, gpuCandidateList+gpuRow("TestIntegrationGPU_New", "TestCover")+"\n")
	full := ciMerged(t, dir, tierFull, tree, developTip)
	gpu := writeGPUProof(t, passingGPUProof(tierGPU, tree))
	other := writeGPUProof(t, passingGPUProof(tierGPU, "another-tree"))
	t.Chdir(dir)
	quiet(t)
	for _, c := range []struct {
		name string
		args []string
		want int
	}{
		{"the full proof alone", []string{"-proof", full}, 1},
		{"a GPU-host proof of another tree", []string{"-proof", full, "-gpu", other}, 1},
		{"both proofs of the tree", []string{"-proof", full, "-gpu", gpu}, 0},
	} {
		if code := cmdVerify(c.args); code != c.want {
			t.Errorf("%s: merge-check exited %d, want %d", c.name, code, c.want)
		}
	}
}

// TestMerge_WritesAndJudgesTheGPULedger drives a whole CI merge (cmdMerge,
// merger.merge): with the tree's list and the base's copy anchored, the
// proof carries a gpu ledger of host-deferred entries and passes; without the
// base's copy beside the plan, which entries are added is not known and it fails.
func TestMerge_WritesAndJudgesTheGPULedger(t *testing.T) {
	for _, tt := range []struct {
		name     string
		baseCopy bool
		wantPass bool
	}{
		{"anchored lists", true, true},
		{"no base copy beside the plan", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			repo := t.TempDir()
			base := gitRepo(t, repo, map[string]string{gpuListFile: gpuCandidateList})
			f := newMergeFixture(t, tierFull, true)
			f.base, f.plan.BaseCommit = base, base
			sha := bytesSHA256([]byte(gpuCandidateList))
			f.plan.GPU = gpuListRef{File: gpuListFile, SHA256: sha, BaseSHA256: sha}
			if tt.baseCopy {
				must.OK(t, os.WriteFile(filepath.Join(f.dir, gpuBaseFileName), []byte(gpuCandidateList), 0o644))
			}
			f.save()
			f.writeCI()
			f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
			f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
			t.Chdir(repo)
			r, code := f.merge()
			var l ledger
			must.OK(t, readJSON(filepath.Join(f.out, suiteGPU+"-tests.json"), &l))
			if tt.wantPass {
				if code != 0 || r.Result != "pass" {
					t.Fatalf("merge exited %d, result %s: %v", code, r.Result, r.Ineligible)
				}
				if len(l.Tests) != 1 || l.Tests[0].Outcome != outcomeHostDeferred {
					t.Fatalf("gpu ledger tests = %+v, want TestIntegrationGPU_A host-deferred", l.Tests)
				}
				if ledgers, _ := r.Ledgers.(map[string]any); ledgers[suiteGPU] == nil {
					t.Fatalf("proof.json's ledgers carry no gpu ledger: %v", r.Ledgers)
				}
				return
			}
			if code == 0 || r.Result == "pass" {
				t.Fatalf("merge without the base's GPU list passed (exit %d, result %s)", code, r.Result)
			}
		})
	}
}

// TestMerge_GitHubsOwnMergeRefusesAnAddedGPUSpec: GitHub merges on its proof
// check alone, which cannot see GPU=, so a pull request's or merge group's
// proof fails for a GPU spec the change adds. The same proof of a pushed branch
// passes: merge-check asks for the GPU proof. What is added comes from the list
// files, so a plan that claims the base held the spec changes nothing.
func TestMerge_GitHubsOwnMergeRefusesAnAddedGPUSpec(t *testing.T) {
	for _, tt := range []struct {
		name, event string
		baseHasRow  bool
		noBaseCopy  bool
		forgePlan   bool
		wantRefused bool
	}{
		{name: "a pull request that adds it", event: "pull_request", wantRefused: true},
		{name: "a merge group that adds it", event: "merge_group", wantRefused: true},
		{name: "a plan that claims the base held it", event: "pull_request", forgePlan: true, wantRefused: true},
		{name: "no base copy beside the plan", event: "pull_request", baseHasRow: true, noBaseCopy: true, wantRefused: true},
		{name: "a pull request whose base holds it", event: "pull_request", baseHasRow: true},
		{name: "a pushed branch that adds it", event: "push"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := gpuSpecMerge(t, tt.baseHasRow, true)
			if tt.forgePlan {
				f.uiPlan.GPUSpecs.BaseEntries = f.uiPlan.GPUSpecs.Entries
				f.save()
			}
			if tt.noBaseCopy {
				must.OK(t, os.Remove(filepath.Join(f.dir, gpuSpecBaseFileName)))
			}
			f.writeLocalUI(hostDeferredUILedger(), fullGateRecords())
			r, code := f.merge("-ci-event", tt.event)
			if pass := code == 0 && r.Result == "pass"; pass == tt.wantRefused {
				t.Errorf("merge exited %d, result %s, want refused %t: %v", code, r.Result, tt.wantRefused, r.Ineligible)
			}
			if got := strings.Contains(joined(r), "the change adds ui/e2e/orker-gpu.spec.ts to a GPU-host list"); got != tt.wantRefused {
				t.Errorf("the verdict names the added spec: %t, want %t: %v", got, tt.wantRefused, r.Ineligible)
			}
		})
	}
}

// TestMerge_AnAddedGPUTestByEvent drives the whole merge, from the lists on
// disk: the one tree's proof fails as a pull request's and passes as a push's.
func TestMerge_AnAddedGPUTestByEvent(t *testing.T) {
	tree := gpuCandidateList + gpuRow("TestIntegrationGPU_New", "TestCover") + "\n"
	for event, wantPass := range map[string]bool{"pull_request": false, "merge_group": false, "push": true} {
		t.Run(event, func(t *testing.T) {
			repo := t.TempDir()
			base := gitRepo(t, repo, map[string]string{gpuListFile: gpuCandidateList})
			must.OK(t, os.WriteFile(filepath.Join(repo, gpuListFile), []byte(tree), 0o644))
			f := newMergeFixture(t, tierFull, true)
			f.base, f.plan.BaseCommit = base, base
			f.plan.GPU = gpuListRef{File: gpuListFile, SHA256: bytesSHA256([]byte(tree)), BaseSHA256: bytesSHA256([]byte(gpuCandidateList))}
			must.OK(t, os.WriteFile(filepath.Join(f.dir, gpuBaseFileName), []byte(gpuCandidateList), 0o644))
			f.save()
			f.writeCI()
			f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
			f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
			t.Chdir(repo)
			r, code := f.merge("-ci-run-id", "4242", "-ci-attempt", "1", "-ci-event", event)
			if pass := code == 0 && r.Result == "pass" && r.MergeEligible; pass != wantPass {
				t.Fatalf("merge exited %d, result %s, want pass %t: %v", code, r.Result, wantPass, r.Ineligible)
			}
			if got := joined(r); !wantPass && !strings.Contains(got, "TestIntegrationGPU_New") {
				t.Errorf("the verdict does not name the added test: %s", got)
			}
		})
	}
}

// TestMakefile_PassesGPUThrough runs the repository's Makefile: merge-check
// and release-tag hand GPU= to proofrun's -gpu, and release-tag refuses to
// run without GPU=. The child make never inherits the outer make's variables:
// under `make merge-check GPU=X` MAKEFLAGS carries GPU=X into every make this
// test starts, and release-tag would then never refuse. The polluted case
// runs the refusal with GPU set in the outer environment, so the test cannot
// pass only because it happened to start in a clean one.
func TestMakefile_PassesGPUThrough(t *testing.T) {
	root, err := repoRoot()
	must.OK(t, err)
	if _, err := exec.LookPath("make"); err != nil {
		t.Fatalf("make is not on PATH: %v", err)
	}
	makeN := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.Command("make", append([]string{"--no-print-directory", "-C", root}, args...)...)
		cmd.Env = childMakeEnv(os.Environ())
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	// -n prints the recipe without running it; -o leaves merge-check's
	// prerequisites (build, lint, test) unmade.
	out, err := makeN("-n", "-o", "build", "-o", "lint", "-o", "test", "merge-check", "PROOF=proof/p", "GPU=proof/g")
	must.OKf(t, err, "make -n merge-check: %s", out)
	if !strings.Contains(out, "verify -proof proof/p") || !strings.Contains(out, "-gpu proof/g") {
		t.Fatalf("merge-check does not hand GPU= to proofrun verify -gpu:\n%s", out)
	}
	out, err = makeN("-n", "release-tag", "VERSION=v9.9.9", "PROOF=proof/p", "GPU=proof/g")
	must.OKf(t, err, "make -n release-tag: %s", out)
	if !strings.Contains(out, "verify -release -tag v9.9.9 -proof proof/p -gpu proof/g") {
		t.Fatalf("release-tag does not hand GPU= to proofrun verify -gpu:\n%s", out)
	}
	// Run for real: the GPU= check is the recipe's third line, before
	// anything is verified or tagged.
	out, err = makeN("release-tag", "VERSION=v9.9.9", "PROOF=proof/p")
	if err == nil || !strings.Contains(out, "release-tag needs GPU=") {
		t.Fatalf("release-tag without GPU= = %v:\n%s", err, out)
	}

	t.Run("an outer make's GPU= does not reach the child", func(t *testing.T) {
		t.Setenv("MAKEFLAGS", " -- GPU=/tmp/outer PROOF=/tmp/outer")
		t.Setenv("MFLAGS", "")
		t.Setenv("MAKELEVEL", "1")
		t.Setenv("GPU", "/tmp/outer")
		t.Setenv("PROOF", "/tmp/outer")
		out, err := makeN("release-tag", "VERSION=v9.9.9", "PROOF=proof/p")
		if err == nil || !strings.Contains(out, "release-tag needs GPU=") {
			t.Fatalf("release-tag without GPU=, under an outer GPU=/tmp/outer = %v:\n%s", err, out)
		}
	})
}

// childMakeEnv is env without what a make started under another make
// inherits from it: its flags and level, and the GPU= and PROOF= it was given.
func childMakeEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case "MAKEFLAGS", "MFLAGS", "MAKELEVEL", "GPU", "PROOF":
			continue
		}
		out = append(out, kv)
	}
	return out
}
