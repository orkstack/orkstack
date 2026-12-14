package main

// The costs refresh trusts a CI proof only for what GitHub says about its run.
// A cost is advisory, since it only balances shards and a wrong one can never
// pass or fail a proof, but a downloaded artifact is a file anyone with write
// access could have made, so a refresh from CI names the run it read and has
// GitHub confirm it. The `gh` CLI is the established client; no API library is
// added for two reads.

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// ciRunInfo is what GitHub says about one workflow run.
type ciRunInfo struct {
	Path     string // the workflow file that ran, as GitHub names it
	Repo     string // the repository the run belongs to
	HeadRepo string // the repository its commit came from
	Event    string // what started the run
	HeadSHA  string
	Tree     string // the tree of HeadSHA, as GitHub holds that commit
	ProofJob string // the conclusion of the workflow's one proof job, or ""
}

// costWorkflows are the workflows whose proofs measure tests in full, each
// with the name GitHub gives its proof job: a workflow that calls proof.yml
// has the job named for its own caller job ("nightly / proof"). full-main.yml
// is full-develop.yml's name before develop existed: its runs stay sources.
var costWorkflows = map[string]string{
	".github/workflows/proof.yml":        "proof",
	".github/workflows/nightly.yml":      "nightly / proof",
	".github/workflows/full-develop.yml": "full / proof",
	".github/workflows/full-main.yml":    "full / proof",
	".github/workflows/release.yml":      "gate / proof",
}

// verifyCIRun checks a downloaded proof against GitHub's record of run id:
// the proof says it is that run, the run is one of the proof workflows of this
// repository for the proof's own commit, the run's `proof` job concluded
// success (the verdict is that job's, not the run's colour), and the proof's
// own result is pass. onDevelop says whether the proof's tree is the tree of a
// first-parent commit of develop; a tree not yet landed is refused unless the
// caller says so, because the costs would then be read from code develop never
// held.
func verifyCIRun(info ciRunInfo, id string, rec proofRecord, onDevelop, allowUnlanded bool) error {
	if rec.CI == nil {
		return fmt.Errorf("the proof records no CI run: it was not made by GitHub")
	}
	if rec.CI.Event == "pull_request" || info.Event == "pull_request" {
		return fmt.Errorf("a pull_request proof is not read: it proves a merge commit GitHub makes, not a commit of the repository")
	}
	if rec.Tree == "" {
		return fmt.Errorf("the proof records no tree")
	}
	if rec.CI.RunID != id {
		return fmt.Errorf("the proof records run id %q, not %q", rec.CI.RunID, id)
	}
	if _, ok := costWorkflows[info.Path]; !ok {
		return fmt.Errorf("run %s is of workflow %q, not a proof workflow", id, info.Path)
	}
	if info.Repo == "" || info.HeadRepo != info.Repo {
		return fmt.Errorf("run %s took its commit from repository %q, not %q", id, info.HeadRepo, info.Repo)
	}
	if info.HeadSHA == "" || info.HeadSHA != rec.Commit {
		return fmt.Errorf("run %s ran commit %q, the proof says %q", id, info.HeadSHA, rec.Commit)
	}
	if info.Tree == "" || info.Tree != rec.Tree {
		return fmt.Errorf("run %s: commit %s has tree %q on GitHub, the proof says %q", id, short(info.HeadSHA), info.Tree, rec.Tree)
	}
	if info.ProofJob != "success" {
		return fmt.Errorf("run %s: its proof job concluded %q, not success", id, info.ProofJob)
	}
	if rec.Result != "pass" {
		return fmt.Errorf("the proof's own result is %q, not pass", rec.Result)
	}
	if !onDevelop && !allowUnlanded {
		return fmt.Errorf("the proof's tree %s is not a tree of develop (git fetch origin develop first; -allow-unlanded reads costs from a branch proof)", short(rec.Tree))
	}
	return nil
}

// parseRunInfo reads GitHub's answers for a run, for its jobs and for its
// commit. The workflow's proof job is a verdict only when exactly one job has
// the name costWorkflows gives it.
func parseRunInfo(run, jobs, commit []byte) (ciRunInfo, error) {
	var r struct {
		Path     string `json:"path"`
		Event    string `json:"event"`
		HeadSHA  string `json:"head_sha"`
		HeadRepo struct {
			FullName string `json:"full_name"`
		} `json:"head_repository"`
		Repository struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
	}
	if err := json.Unmarshal(run, &r); err != nil {
		return ciRunInfo{}, fmt.Errorf("run: %w", err)
	}
	var j struct {
		Jobs []struct {
			Name       string `json:"name"`
			Conclusion string `json:"conclusion"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal(jobs, &j); err != nil {
		return ciRunInfo{}, fmt.Errorf("jobs: %w", err)
	}
	var cm struct {
		Tree struct {
			SHA string `json:"sha"`
		} `json:"tree"`
	}
	if err := json.Unmarshal(commit, &cm); err != nil {
		return ciRunInfo{}, fmt.Errorf("commit: %w", err)
	}
	info := ciRunInfo{Path: r.Path, Repo: r.Repository.FullName, HeadRepo: r.HeadRepo.FullName, Event: r.Event, HeadSHA: r.HeadSHA, Tree: cm.Tree.SHA}
	want := costWorkflows[r.Path]
	n := 0
	for _, job := range j.Jobs {
		if want != "" && job.Name == want {
			n++
			info.ProofJob = job.Conclusion
		}
	}
	if n != 1 {
		info.ProofJob = ""
	}
	return info, nil
}

var (
	runIDPattern = regexp.MustCompile(`^[0-9]+$`)
	repoPattern  = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
)

// validRunArgs refuses a run id or repository that would change which API
// path is read.
func validRunArgs(id, repo string) error {
	if !runIDPattern.MatchString(id) {
		return fmt.Errorf("run id %q is not a number", id)
	}
	if !repoPattern.MatchString(repo) || strings.Contains(repo, "..") {
		return fmt.Errorf("repository %q is not owner/name", repo)
	}
	return nil
}

// fetchRunInfo asks GitHub, through the gh CLI, about attempt of run id of
// repo: the run, that attempt's jobs, and the tree of the commit it ran.
func fetchRunInfo(repo, id string, attempt int) (ciRunInfo, error) {
	if err := validRunArgs(id, repo); err != nil {
		return ciRunInfo{}, err
	}
	if attempt < 1 {
		return ciRunInfo{}, fmt.Errorf("the proof records no run attempt")
	}
	get := func(path string) ([]byte, error) {
		out, err := exec.Command("gh", "api", path).Output()
		if err != nil {
			return nil, fmt.Errorf("gh api %s: %w", path, withStderr(err))
		}
		return out, nil
	}
	base := "repos/" + repo + "/actions/runs/" + id + "/attempts/" + strconv.Itoa(attempt)
	run, err := get(base)
	if err != nil {
		return ciRunInfo{}, err
	}
	jobs, err := get(base + "/jobs?per_page=100")
	if err != nil {
		return ciRunInfo{}, err
	}
	var head struct {
		HeadSHA string `json:"head_sha"`
	}
	if err := json.Unmarshal(run, &head); err != nil || !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(head.HeadSHA) {
		return ciRunInfo{}, fmt.Errorf("run %s: GitHub names no commit it ran", id)
	}
	commit, err := get("repos/" + repo + "/git/commits/" + head.HeadSHA)
	if err != nil {
		return ciRunInfo{}, err
	}
	return parseRunInfo(run, jobs, commit)
}

// treeOnDevelop reports whether tree is the tree of a first-parent commit of
// the fetched origin/develop. develop starts at main's history, so every tree
// that was on main before develop existed is on it too.
func treeOnDevelop(tree string) (bool, error) {
	if out, err := exec.Command("git", "rev-parse", "--is-shallow-repository").Output(); err != nil || strings.TrimSpace(string(out)) != "false" {
		return false, fmt.Errorf("this clone is shallow or its depth is unknown: develop's history is cut short, so a tree cannot be placed on it")
	}
	out, err := exec.Command("git", "log", "--first-parent", "--format=%T", "origin/"+integrationBranch, "--").Output()
	if err != nil {
		return false, fmt.Errorf("git log origin/%s: %w", integrationBranch, withStderr(err))
	}
	for _, l := range strings.Fields(string(out)) {
		if l == tree {
			return true, nil
		}
	}
	return false, nil
}

// withStderr adds what a failed command printed to its error, which
// exec's "exit status 1" leaves out.
func withStderr(err error) error {
	var ee *exec.ExitError
	if errors.As(err, &ee) && len(ee.Stderr) > 0 {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(ee.Stderr)))
	}
	return err
}

// medianSeconds is the median of v, the mean of the middle two for an even
// count. v is not changed.
func medianSeconds(v []float64) float64 {
	s := append([]float64{}, v...)
	sort.Float64s(s)
	n := len(s)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// mergeUIFiles merges the spec files' measured walls: per file, the newest
// source that measured it wins; a committed row no source measured is kept
// while its spec file still exists, and dropped (with a note) when it does not.
func mergeUIFiles(committed map[string]float64, sources [][]uiFileEntry, exists func(string) bool) ([]uiFileEntry, []string) {
	wall := map[string]float64{}
	for _, files := range sources {
		for _, f := range files {
			wall[f.File] = f.WallSeconds
		}
	}
	var notes []string
	for f, s := range committed {
		if _, ok := wall[f]; ok {
			continue
		}
		if exists(f) {
			wall[f] = s
		} else {
			notes = append(notes, fmt.Sprintf("%s: no longer exists, its row is dropped", f))
		}
	}
	out := make([]uiFileEntry, 0, len(wall))
	for f, s := range wall {
		out = append(out, uiFileEntry{File: f, WallSeconds: s})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].File < out[j].File })
	sort.Strings(notes)
	return out, notes
}

// writeFileAtomic writes path through a temporary file beside it and renames
// it into place, so a failed or interrupted write leaves the old file.
func writeFileAtomic(path string, write func(io.Writer) error) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() {
		if err != nil {
			_ = os.Remove(tmp)
		}
	}()
	if err = write(f); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Chmod(tmp, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// integrationStepLimitSeconds is the timeout of the integration shard step in
// proof.yml for a tier (a test holds the two together).
func integrationStepLimitSeconds(tier string) float64 {
	switch tier {
	case tierNightly, tierRelease:
		return 105 * 60
	}
	return 45 * 60
}

// stepLimitPercent is the share of the step limit a shard's estimate may use
// before the plan says so: an estimate is only an estimate.
const stepLimitPercent = 70

// shardLimitNotes names every shard whose estimated makespan is over the share
// of the tier's step limit. It is a note, never a failure.
func shardLimitNotes(shards []planShard, tier string) []string {
	limit := integrationStepLimitSeconds(tier)
	var out []string
	for _, s := range shards {
		if s.EstimatedMakespan*100 > stepLimitPercent*limit {
			out = append(out, fmt.Sprintf("shard %d is estimated at %.0f s, over %.0f%% of the %.0f s step limit",
				s.Index, s.EstimatedMakespan, float64(stepLimitPercent), limit))
		}
	}
	return out
}
