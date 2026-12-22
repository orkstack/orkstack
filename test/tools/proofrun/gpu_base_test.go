package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// proofWorkflow is .github/workflows/proof.yml, decoded enough to read a
// job's steps.
type proofWorkflow struct {
	Jobs map[string]struct {
		Steps []struct {
			Name string            `yaml:"name"`
			Uses string            `yaml:"uses"`
			With map[string]string `yaml:"with"`
			Run  string            `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

func readProofWorkflow(t *testing.T) proofWorkflow {
	t.Helper()
	root, err := repoRoot()
	must.OK(t, err)
	raw, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "proof.yml"))
	must.OK(t, err)
	var w proofWorkflow
	must.OK(t, yaml.Unmarshal(raw, &w))
	return w
}

// TestProofWorkflow_MergeJobHasTheBaseCommit: the merge job checks the
// base's copy of the GPU-host list against the base commit itself
// (gpuBaseCopyProblems), so its checkout holds the whole history; a shallow
// one fails every proof whose tree carries the list.
func TestProofWorkflow_MergeJobHasTheBaseCommit(t *testing.T) {
	w := readProofWorkflow(t)
	job, ok := w.Jobs["proof"]
	if !ok {
		t.Fatal("proof.yml has no proof job")
	}
	for _, step := range job.Steps {
		if strings.HasPrefix(step.Uses, "actions/checkout@") {
			if step.With["fetch-depth"] != "0" {
				t.Fatalf("the proof job's checkout has fetch-depth %q; want 0, the whole history", step.With["fetch-depth"])
			}
			if step.With["fetch-tags"] != "true" {
				t.Fatalf("the proof job's checkout has fetch-tags %q; want true, every release tag", step.With["fetch-tags"])
			}
			return
		}
	}
	t.Fatal("the proof job checks out nothing")
}

// baseStepScript is proof.yml's base step, the one place a proof's base is
// decided.
func baseStepScript(t *testing.T) string {
	t.Helper()
	w := readProofWorkflow(t)
	for _, step := range w.Jobs["base"].Steps {
		if step.Name == "base" {
			return step.Run
		}
	}
	t.Fatal("proof.yml's base job has no base step")
	return ""
}

// baseFixture is a repository whose HEAD is two commits on develop's B, while
// origin/develop has moved on to D and origin/main is the stale tag commit A:
//
//	A (v0.4.0, origin/main) - B - D (origin/develop)
//	                           \- C1 - C2 (HEAD)
type baseFixture struct {
	dir, a, b, head string
}

func newBaseFixture(t *testing.T) baseFixture {
	t.Helper()
	dir := t.TempDir()
	git := gitIn(t, dir)
	commit := func(m string) string {
		git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", m)
		return git("rev-parse", "HEAD")
	}
	git("init", "-q", "-b", "develop")
	a := commit("v0.4.0")
	git("tag", "-a", "--no-sign", "-m", "v0.4.0", "v0.4.0")
	git("update-ref", "refs/remotes/origin/main", a)
	b := commit("B")
	d := commit("D")
	git("update-ref", "refs/remotes/origin/develop", d)
	git("checkout", "-q", "-b", "work", b)
	commit("C1")
	head := commit("C2")
	return baseFixture{dir: dir, a: a, b: b, head: head}
}

// runBaseStep runs the base step with a stand-in for `go` that records how
// proofrun base-ref was asked and answers as told: the step's own logic is
// under test here, and base-ref's mapping in baseref_test.go.
func runBaseStep(t *testing.T, f baseFixture, answer string, exit int, env ...string) (out, outputs, asked string, err error) {
	t.Helper()
	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "go.log")
	must.OK(t, os.WriteFile(filepath.Join(bin, "go"), []byte(`#!/usr/bin/env bash
echo "$*" >>"$GO_LOG"
if [ "$GO_EXIT" != 0 ]; then echo "a pull request lands on develop" >&2; exit "$GO_EXIT"; fi
echo "$GO_ANSWER"
`), 0o755))
	env = append(env, "PATH="+bin+":"+os.Getenv("PATH"), "GO_LOG="+log, "GO_ANSWER="+answer, "GO_EXIT="+strconv.Itoa(exit))
	out, outputs, err = runStep(t, baseStepScript(t), f.dir, env...)
	b, _ := os.ReadFile(log)
	return out, outputs, string(b), err
}

// TestProofWorkflow_PushBaseIsTheMergeBaseWithDevelop: a push to
// validate/full/** is based on develop's commit the branch is built on, its
// merge base with origin/develop, never the pushed commit's parent nor
// develop's later tip, and never main.
func TestProofWorkflow_PushBaseIsTheMergeBaseWithDevelop(t *testing.T) {
	f := newBaseFixture(t)
	out, outputs, asked, err := runBaseStep(t, f, "develop", 0, "GITHUB_EVENT_NAME=push", "GITHUB_REF_NAME=validate/full/x", "GITHUB_REF_TYPE=branch", "BASE_INPUT=")
	must.OKf(t, err, "the base step failed: %s", out)
	if !strings.Contains(outputs, "base="+f.b+"\n") || !strings.Contains(outputs, "ref=develop\n") {
		t.Fatalf("the base step wrote\n%s\nwant base=%s (B) and ref=develop", outputs, f.b)
	}
	if want := "run ./test/tools/proofrun base-ref -ref-name validate/full/x -ref-type branch -commit " + f.head; strings.TrimSpace(asked) != want {
		t.Errorf("proofrun was asked %q, want %q", asked, want)
	}
}

// TestProofWorkflow_BaseOfEachRef: a dispatch or a call takes base-ref's
// answer unless it named a base, a commit given as the base is taken as the
// commit, a release's tag base resolves to the tag, and a pull request or a
// merge group whose target is not develop fails.
func TestProofWorkflow_BaseOfEachRef(t *testing.T) {
	f := newBaseFixture(t)
	for _, c := range []struct {
		name, answer string
		exit         int
		env          []string
		wantOK       bool
		base, ref    string
		asked        []string
	}{
		{"a release's call with a tag base", "v0.4.0", 0,
			[]string{"GITHUB_EVENT_NAME=workflow_dispatch", "GITHUB_REF_NAME=v0.4.1", "GITHUB_REF_TYPE=tag", "BASE_INPUT="},
			true, f.a, "v0.4.0", []string{"-ref-name v0.4.1 -ref-type tag"}},
		{"a release's call from develop", "develop", 0,
			[]string{"GITHUB_EVENT_NAME=workflow_dispatch", "GITHUB_REF_NAME=validate/release/v0.4.1", "GITHUB_REF_TYPE=branch", "BASE_INPUT="},
			true, f.b, "develop", []string{"-ref-name validate/release/v0.4.1 -ref-type branch"}},
		{"the daily full proof's commit", "develop", 0,
			[]string{"GITHUB_EVENT_NAME=schedule", "GITHUB_REF_NAME=develop", "GITHUB_REF_TYPE=branch", "BASE_INPUT=" + f.b},
			true, f.b, "develop", []string{"-ref-name develop"}},
		{"a dispatch naming main", "", 0,
			[]string{"GITHUB_EVENT_NAME=workflow_dispatch", "GITHUB_REF_NAME=validate/full/x", "GITHUB_REF_TYPE=branch", "BASE_INPUT=main"},
			true, f.a, "main", nil},
		{"a pull request into main", "", 1,
			[]string{"GITHUB_EVENT_NAME=pull_request", "GITHUB_REF_NAME=7/merge", "GITHUB_REF_TYPE=branch", "GITHUB_BASE_REF=main", "BASE_INPUT=develop"},
			false, "", "", []string{"-pr-base main"}},
		{"a merge group into main", "", 1,
			[]string{"GITHUB_EVENT_NAME=merge_group", "GITHUB_REF_NAME=gh-readonly-queue/main/pr-7", "GITHUB_REF_TYPE=branch", "MG_BASE_REF=refs/heads/main", "MG_BASE_SHA=" + f.a},
			false, "", "", []string{"-merge-group-base refs/heads/main"}},
		{"a merge group into develop", "develop", 0,
			[]string{"GITHUB_EVENT_NAME=merge_group", "GITHUB_REF_NAME=gh-readonly-queue/develop/pr-7", "GITHUB_REF_TYPE=branch", "MG_BASE_REF=refs/heads/develop", "MG_BASE_SHA=" + f.b},
			true, f.b, "develop", []string{"-merge-group-base refs/heads/develop"}},
		{"a base that names nothing", "nowhere", 0,
			[]string{"GITHUB_EVENT_NAME=workflow_dispatch", "GITHUB_REF_NAME=x", "GITHUB_REF_TYPE=branch", "BASE_INPUT="},
			false, "", "", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			out, outputs, asked, err := runBaseStep(t, f, c.answer, c.exit, c.env...)
			if (err == nil) != c.wantOK {
				t.Fatalf("err=%v, want ok=%v\n%s", err, c.wantOK, out)
			}
			for _, a := range c.asked {
				if !strings.Contains(asked, a) {
					t.Errorf("proofrun was asked %q, want %q in it", asked, a)
				}
			}
			if c.asked == nil && c.answer == "" && asked != "" {
				t.Errorf("proofrun was asked %q for a named base", asked)
			}
			if !c.wantOK {
				if strings.Contains(outputs, "base=") {
					t.Errorf("a refused base step wrote\n%s", outputs)
				}
				return
			}
			if !strings.Contains(outputs, "base="+c.base+"\n") || !strings.Contains(outputs, "ref="+c.ref+"\n") {
				t.Errorf("the base step wrote\n%s\nwant base=%s and ref=%s", outputs, c.base, c.ref)
			}
		})
	}
}

// TestGPUBaseCopyProblems_MissingCommitFailsClosed: a base commit the
// repository does not hold is a problem naming it, never a copy taken on
// trust.
func TestGPUBaseCopyProblems_MissingCommitFailsClosed(t *testing.T) {
	copyFile := filepath.Join(t.TempDir(), gpuBaseFileName)
	must.OK(t, os.WriteFile(copyFile, nil, 0o644))
	const absent = "0123456789abcdef0123456789abcdef01234567"
	problems := gpuBaseCopyProblems(copyFile, absent)
	if len(problems) != 1 || !strings.Contains(problems[0], absent) || !strings.Contains(problems[0], "not in this repository") {
		t.Fatalf("problems = %q; want one naming the missing commit", problems)
	}
}
