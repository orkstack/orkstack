package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// ---- release.yml and the release's GitHub side (E109, design §10) -----------
//
// These tests read the workflow files as data and run the shell steps the
// design marks testable locally against local repositories: the † values
// (main's SHA and the tag-set digest), the run-attempt and ref guards, and
// the release-notes ancestor mode. What only GitHub can answer (an
// environment's approval, a ruleset's enforcement, an App token) is held to
// its text here and proved by the first real release.

type ghStep struct {
	ID    string            `yaml:"id"`
	Name  string            `yaml:"name"`
	If    string            `yaml:"if"`
	Uses  string            `yaml:"uses"`
	Run   string            `yaml:"run"`
	Shell string            `yaml:"shell"`
	With  map[string]any    `yaml:"with"`
	Env   map[string]string `yaml:"env"`
}

type ghJob struct {
	If          string            `yaml:"if"`
	Needs       any               `yaml:"needs"`
	Uses        string            `yaml:"uses"`
	With        map[string]any    `yaml:"with"`
	Environment any               `yaml:"environment"`
	Concurrency any               `yaml:"concurrency"`
	Permissions map[string]string `yaml:"permissions"`
	Outputs     map[string]string `yaml:"outputs"`
	Steps       []ghStep          `yaml:"steps"`
}

type ghWorkflow struct {
	On          map[string]any    `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Concurrency any               `yaml:"concurrency"`
	Jobs        map[string]ghJob  `yaml:"jobs"`
}

func workflowPath(name string) string {
	return filepath.Join("..", "..", "..", ".github", "workflows", name)
}

func readGHWorkflow(t *testing.T, name string) (ghWorkflow, string) {
	t.Helper()
	b, err := os.ReadFile(workflowPath(name))
	must.OK(t, err)
	var w ghWorkflow
	if err := yaml.Unmarshal(b, &w); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return w, string(b)
}

func (j ghJob) needs() []string {
	switch n := j.Needs.(type) {
	case string:
		return []string{n}
	case []any:
		var out []string
		for _, v := range n {
			out = append(out, v.(string))
		}
		return out
	}
	return nil
}

func (j ghJob) group() string {
	if m, ok := j.Concurrency.(map[string]any); ok {
		g, _ := m["group"].(string)
		return g
	}
	s, _ := j.Concurrency.(string)
	return s
}

func (j ghJob) environment() string {
	if m, ok := j.Environment.(map[string]any); ok {
		n, _ := m["name"].(string)
		return n
	}
	s, _ := j.Environment.(string)
	return s
}

func (j ghJob) step(t *testing.T, name string) (int, ghStep) {
	t.Helper()
	for i, s := range j.Steps {
		if s.Name == name || (s.ID != "" && s.ID == name) || strings.HasPrefix(s.Uses, name+"@") {
			return i, s
		}
	}
	t.Fatalf("no step %q", name)
	return -1, ghStep{}
}

// requireAll fails for every fragment the text lacks.
func requireAll(t *testing.T, what, text string, fragments ...string) {
	t.Helper()
	for _, f := range fragments {
		if !strings.Contains(text, f) {
			t.Errorf("%s lacks %q", what, f)
		}
	}
}

func refuseAny(t *testing.T, what, text string, fragments ...string) {
	t.Helper()
	for _, f := range fragments {
		if strings.Contains(text, f) {
			t.Errorf("%s holds %q", what, f)
		}
	}
}

// runStep runs a step's script with bash in dir, with env added to the
// process's own, and returns its combined output and GITHUB_OUTPUT.
func runStep(t *testing.T, script, dir string, env ...string) (string, string, error) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "github-output")
	must.OK(t, os.WriteFile(out, nil, 0o644))
	cmd := exec.Command("bash", "-c", script)
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "GITHUB_OUTPUT="+out, "GITHUB_STEP_SUMMARY="+filepath.Join(t.TempDir(), "summary"), "GIT_CONFIG_GLOBAL=/dev/null"), env...)
	b, err := cmd.CombinedOutput()
	got, rerr := os.ReadFile(out)
	must.OK(t, rerr)
	return string(b), string(got), err
}

// ---- triggers, inputs and permissions ---------------------------------------

func TestReleaseWorkflow_IsDispatchedWithOptionalVersionAbandonAndAcceptLost(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	if len(w.On) != 1 {
		t.Fatalf("on = %v, want workflow_dispatch alone", w.On)
	}
	d, ok := w.On["workflow_dispatch"].(map[string]any)
	if !ok {
		t.Fatal("release.yml is not dispatched")
	}
	inputs, _ := d["inputs"].(map[string]any)
	for _, name := range []string{"version", "abandon", "accept_lost"} {
		in, ok := inputs[name].(map[string]any)
		if !ok {
			t.Errorf("no %s input", name)
			continue
		}
		if req, _ := in["required"].(bool); req {
			t.Errorf("input %s is required: a tag run takes its version from the tag, and abandon and accept_lost are rare", name)
		}
	}
	if len(w.Permissions) != 1 || w.Permissions["contents"] != "read" {
		t.Errorf("workflow permissions = %v, want contents: read alone", w.Permissions)
	}
}

// No job is guarded to main any more: a release is dispatched on its
// candidate branch or its tag, and main is moved only by release-main.
func TestReleaseWorkflow_NoJobIsGuardedToMain(t *testing.T) {
	w, src := readGHWorkflow(t, "release.yml")
	refuseAny(t, "release.yml", src, "refs/heads/main'", "--branch main", "base: main", "--ref main")
	for name, j := range w.Jobs {
		if strings.Contains(j.If, "github.ref ==") {
			t.Errorf("job %s is guarded by github.ref: %q", name, j.If)
		}
	}
}

// ---- validate ------------------------------------------------------------------

func TestReleaseWorkflow_ValidateRefusesARerunFirst(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	for _, job := range []string{"validate", "publish"} {
		j := w.Jobs[job]
		if len(j.Steps) == 0 {
			t.Fatalf("%s has no steps", job)
		}
		first := j.Steps[0]
		if first.Uses != "" || first.If != "" {
			t.Fatalf("%s's first step is %q, want the unconditional run-attempt guard", job, first.Name)
		}
		script := first.Run
		for attempt, wantOK := range map[string]bool{"1": true, "2": false, "7": false} {
			out, _, err := runStep(t, script, t.TempDir(), "RUN_ATTEMPT="+attempt, "GITHUB_REF_NAME=validate/release/v0.4.1")
			if (err == nil) != wantOK {
				t.Errorf("%s at attempt %s: err=%v, want ok=%v\n%s", job, attempt, err, wantOK, out)
			}
			if !wantOK && !strings.Contains(out, "dispatch release.yml on the tag") {
				t.Errorf("%s at attempt %s refuses without naming the tag dispatch:\n%s", job, attempt, out)
			}
		}
		if first.Env["RUN_ATTEMPT"] != "${{ github.run_attempt }}" {
			t.Errorf("%s's guard reads RUN_ATTEMPT from %q", job, first.Env["RUN_ATTEMPT"])
		}
	}
}

// The ref step decides the kind of run: a candidate branch, its tag, or a dry
// run for anything else, and refuses what no kind takes.
func TestReleaseWorkflow_TheRefStepDecidesTheKindOfRun(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	_, step := w.Jobs["validate"].step(t, "ref")
	for _, c := range []struct {
		name, refName, refType, version, abandon string
		wantOK                                   bool
		want                                     []string
	}{
		{"candidate", "validate/release/v0.4.1", "branch", "", "", true, []string{"kind=candidate\n"}},
		{"candidate with abandon", "validate/release/v0.5.0", "branch", "v0.5.0", "v0.4.9", true, []string{"kind=candidate\n"}},
		{"tag", "v0.4.1", "tag", "", "", true, []string{"kind=tag\n"}},
		{"a tag run refuses abandon", "v0.4.1", "tag", "", "v0.4.0", false, nil},
		{"a branch named like a tag is a dry run", "v0.4.1", "branch", "v0.4.1", "", true, []string{"kind=dry\n", "version=v0.4.1\n", "published=not published\n", "latest=false\n"}},
		{"develop is a dry run", "develop", "branch", "v0.4.1", "", true, []string{"kind=dry\n", "version=v0.4.1\n"}},
		{"a dry run needs a version", "develop", "branch", "", "", false, nil},
		{"a dry run refuses a malformed version", "develop", "branch", "0.4.1", "", false, nil},
		{"a malformed candidate is a dry run", "validate/release/v0.4", "branch", "v0.4.1", "", true, []string{"kind=dry\n"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			out, got, err := runStep(t, step.Run, t.TempDir(), "GITHUB_REF_NAME="+c.refName, "GITHUB_REF_TYPE="+c.refType,
				"VERSION_INPUT="+c.version, "ABANDON="+c.abandon)
			if (err == nil) != c.wantOK {
				t.Fatalf("err=%v, want ok=%v\n%s", err, c.wantOK, out)
			}
			for _, want := range c.want {
				if !strings.Contains(got, want) {
					t.Errorf("GITHUB_OUTPUT\n%s\nlacks %q", got, want)
				}
			}
		})
	}
	requireAll(t, "the ref step's env", step.Env["VERSION_INPUT"]+step.Env["ABANDON"], "inputs.version", "inputs.abandon")
}

// validate calls `proofrun release-check` exactly as the interface names it,
// with the releases listed through the paginated list endpoint, and outputs
// what the later jobs read.
func TestReleaseWorkflow_ValidateRunsReleaseCheck(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	v := w.Jobs["validate"]
	if v.Permissions["contents"] != "read" || v.Permissions["actions"] != "read" || len(v.Permissions) != 2 {
		t.Errorf("validate's permissions = %v, want contents: read and actions: read (check 7)", v.Permissions)
	}
	_, check := v.step(t, "check")
	requireAll(t, "the release-check step", check.Run,
		"go run ./test/tools/proofrun release-check", "-kind \"$KIND\"", "-ref-name \"$GITHUB_REF_NAME\"", "-sha \"$GITHUB_SHA\"",
		"-version \"$VERSION_INPUT\"", "-abandon \"$ABANDON\"", "-accept-lost \"$ACCEPT_LOST\"", "-releases \"$RUNNER_TEMP/releases.json\"",
		"-app-login \"$APP_LOGIN\"", "-repo .", "-output \"$GITHUB_OUTPUT\"", "-summary \"$GITHUB_STEP_SUMMARY\"")
	if !strings.Contains(check.If, "kind != 'dry'") {
		t.Errorf("release-check runs on a dry run: if %q", check.If)
	}
	_, rel := v.step(t, "releases")
	requireAll(t, "the releases step", rel.Run, "gh api --paginate", "/releases?per_page=100", "tag_name", "draft", "author", "assets")
	_, co := v.step(t, "actions/checkout")
	if co.With["fetch-depth"] != 0 {
		t.Errorf("validate's checkout has fetch-depth %v, want 0: release-check reads origin/develop, origin/main and every tag", co.With["fetch-depth"])
	}
	for _, out := range []string{"version", "kind", "latest", "published", "main_sha", "tags_digest", "abandon", "highest", "base_tag"} {
		if v.Outputs[out] == "" {
			t.Errorf("validate does not output %s", out)
		}
	}
	// Check 7: one status per call, every status a run can wait in.
	_, others := v.step(t, "no other release run")
	for _, status := range []string{"in_progress", "queued", "requested", "waiting", "pending"} {
		if !strings.Contains(others.Run, status) {
			t.Errorf("check 7 does not ask for runs %s", status)
		}
	}
	requireAll(t, "check 7", others.Run, "status=$status", "select(.id != $RUN_ID)")
	if !strings.Contains(others.If, "published") {
		t.Errorf("check 7 runs on a published tag run: if %q", others.If)
	}
	// The catalog and changelog checks are checks 2-8's: skipped on a published tag run.
	_, cat := v.step(t, "the catalog and the changelog name this version")
	if !strings.Contains(cat.If, "published") {
		t.Errorf("the catalog check runs on a published tag run: if %q", cat.If)
	}
}

// ---- the † values ---------------------------------------------------------------

var releaseRefsBlock = regexp.MustCompile(`(?s)# release-refs\n(.*?)# end release-refs`)

// releaseRefsBlocks returns every release-refs block of release.yml with its
// YAML indentation removed.
func releaseRefsBlocks(t *testing.T, src string) []string {
	t.Helper()
	var out []string
	for _, m := range releaseRefsBlock.FindAllStringSubmatch(src, -1) {
		lines := strings.Split(m[1], "\n")
		for i, l := range lines {
			lines[i] = strings.TrimLeft(l, " ")
		}
		out = append(out, strings.Join(lines, "\n"))
	}
	return out
}

// TestReleaseWorkflow_TheDaggerValuesAreTheSameShellInValidateAndTheTagStep:
// validate and the tag step read the remote with one block of shell, so the
// tag step's comparison means "nothing changed".
func TestReleaseWorkflow_TheDaggerValuesAreTheSameShellInValidateAndTheTagStep(t *testing.T) {
	w, src := readGHWorkflow(t, "release.yml")
	blocks := releaseRefsBlocks(t, src)
	if len(blocks) != 2 {
		t.Fatalf("release.yml has %d release-refs blocks, want 2 (validate and the tag step)", len(blocks))
	}
	if blocks[0] != blocks[1] {
		t.Fatalf("the two release-refs blocks differ:\n%s\n----\n%s", blocks[0], blocks[1])
	}
	_, refs := w.Jobs["validate"].step(t, "refs")
	if !releaseRefsBlock.MatchString(refs.Run) {
		t.Error("validate's refs step does not hold the release-refs block")
	}
	_, tag := w.Jobs["publish"].step(t, "tag")
	if !releaseRefsBlock.MatchString(tag.Run) {
		t.Error("the tag step does not hold the release-refs block")
	}
	requireAll(t, "the tag step", tag.Run, `[ "$main_sha" = "$VALIDATED_MAIN_SHA" ]`, `[ "$tags_digest" = "$VALIDATED_TAGS_DIGEST" ]`)
	if tag.Env["VALIDATED_MAIN_SHA"] != "${{ needs.validate.outputs.main_sha }}" || tag.Env["VALIDATED_TAGS_DIGEST"] != "${{ needs.validate.outputs.tags_digest }}" {
		t.Errorf("the tag step compares with %q and %q, want validate's outputs", tag.Env["VALIDATED_MAIN_SHA"], tag.Env["VALIDATED_TAGS_DIGEST"])
	}
	requireAll(t, "the release-refs block", blocks[0], "git ls-remote --refs", "LC_ALL=C sort", "sha256sum")
}

// TestReleaseWorkflow_TheDaggerValuesReadARemote runs the block against a
// local bare remote: main's SHA exactly, and a digest that moves with any v*
// tag and with nothing else.
func TestReleaseWorkflow_TheDaggerValuesReadARemote(t *testing.T) {
	_, src := readGHWorkflow(t, "release.yml")
	blocks := releaseRefsBlocks(t, src)
	if len(blocks) == 0 {
		t.Fatal("no release-refs block")
	}
	work, remote := t.TempDir(), filepath.Join(t.TempDir(), "remote.git")
	git := gitIn(t, work)
	git("init", "-q", "-b", "develop")
	git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "one")
	one := git("rev-parse", "HEAD")
	git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "two")
	two := git("rev-parse", "HEAD")
	git("tag", "-a", "--no-sign", "-m", "v0.1.0", "v0.1.0", one)
	git("tag", "v0.2.0", two)
	git("tag", "x1", two)
	git("init", "-q", "--bare", remote)
	git("push", "-q", remote, "develop", one+":refs/heads/main", two+":refs/heads/feature/refs/heads/main", "--tags")
	read := func() (string, string) {
		t.Helper()
		out, _, err := runStep(t, "set -euo pipefail\nremote="+remote+"\n"+blocks[0]+"\nprintf '%s %s\\n' \"$main_sha\" \"$tags_digest\"", work)
		must.OKf(t, err, "the release-refs block: %s", out)
		f := strings.Fields(strings.TrimSpace(out))
		if len(f) != 2 {
			t.Fatalf("the release-refs block printed %q", out)
		}
		return f[0], f[1]
	}
	want := func() string {
		t.Helper()
		var lines []string
		for _, l := range strings.Split(git("ls-remote", "--refs", remote), "\n") {
			if f := strings.Split(l, "\t"); len(f) == 2 && strings.HasPrefix(f[1], "refs/tags/v") {
				lines = append(lines, l)
			}
		}
		sort.Strings(lines)
		sum := sha256.Sum256([]byte(strings.Join(lines, "\n") + "\n"))
		return hex.EncodeToString(sum[:])
	}
	mainSHA, digest := read()
	if mainSHA != one {
		t.Errorf("main_sha = %s, want %s (refs/heads/main exactly, never a ref that merely ends in it)", mainSHA, one)
	}
	if digest != want() {
		t.Errorf("tags_digest = %s, want %s", digest, want())
	}
	git("tag", "x2", one)
	git("push", "-q", remote, "x2")
	if _, d := read(); d != digest {
		t.Error("a tag outside v* moved the digest")
	}
	git("tag", "v0.3.0", one)
	git("push", "-q", remote, "v0.3.0")
	if _, d := read(); d == digest {
		t.Error("a new v* tag left the digest unchanged")
	} else {
		digest = d
	}
	git("push", "-q", "-f", remote, one+":refs/tags/v0.2.0")
	if _, d := read(); d == digest {
		t.Error("a moved v* tag left the digest unchanged")
	}
	git("push", "-q", remote, two+":refs/heads/main")
	if m, _ := read(); m != two {
		t.Errorf("main_sha = %s after main moved to %s", m, two)
	}
}

// gitIn runs git in dir with a fixed identity and no user configuration.
func gitIn(t *testing.T, dir string) func(args ...string) string {
	return func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t",
			"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
		out, err := cmd.CombinedOutput()
		must.OKf(t, err, "git %v: %s", args, out)
		return strings.TrimSpace(string(out))
	}
}

// ---- the jobs a published tag run skips -----------------------------------------

func TestReleaseWorkflow_APublishedTagRunSkipsEverythingButReleaseMain(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	for _, job := range []string{"gate", "artifacts", "verify", "nightly", "publish"} {
		if !strings.Contains(w.Jobs[job].If, "needs.validate.outputs.published != 'published'") {
			t.Errorf("%s does not skip a published tag run: if %q", job, w.Jobs[job].If)
		}
	}
	for _, job := range []string{"verify", "nightly", "publish"} {
		if !strings.Contains(w.Jobs[job].If, "!cancelled()") || !strings.Contains(w.Jobs[job].If, "needs.validate.result == 'success'") {
			t.Errorf("%s lost its result conditions: if %q", job, w.Jobs[job].If)
		}
	}
	g := w.Jobs["gate"]
	if g.Uses != "./.github/workflows/proof.yml" || g.With["tier"] != "release" {
		t.Errorf("gate = %s with %v, want proof.yml at the release tier", g.Uses, g.With)
	}
	if _, ok := g.With["base"]; ok {
		t.Errorf("gate passes base %v: proof.yml's base-ref decides a release's base", g.With["base"])
	}
	for _, job := range []string{"nightly", "publish"} {
		if !strings.Contains(w.Jobs[job].If, "needs.validate.outputs.kind != 'dry'") {
			t.Errorf("%s runs on a dry run: if %q", job, w.Jobs[job].If)
		}
	}
}

// The nightly is looked up by commit, from the events a nightly runs on,
// never by branch.
func TestReleaseWorkflow_TheNightlyIsLookedUpByCommit(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	_, fetch := w.Jobs["nightly"].step(t, "fetch the nightly of this commit, waiting for one still running")
	requireAll(t, "the nightly lookup", fetch.Run, `--commit "$SHA"`, `--event "$event"`, "schedule workflow_dispatch")
	refuseAny(t, "the nightly lookup", fetch.Run, "--branch", "re-run this job")
	_, judge := w.Jobs["nightly"].step(t, "the nightly of this commit passed")
	requireAll(t, "the nightly verdict", judge.Run, `verify -commit "$SHA" -nightly`)
}

// ---- publish ------------------------------------------------------------------------

// publish holds the only package write and the signing key, so it runs no
// repository code: it checks out nothing and runs only fixed commands.
func TestReleaseWorkflow_PublishRunsNoRepositoryCode(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	p := w.Jobs["publish"]
	repoCode := regexp.MustCompile(`\bgo (run|build|test|generate)\b|\bmake\b|scripts/|\bsource\s|\bbash\s+\S+\.sh`)
	for _, s := range p.Steps {
		switch {
		case s.Uses == "":
		case strings.HasPrefix(s.Uses, "actions/download-artifact@"), strings.HasPrefix(s.Uses, "actions/create-github-app-token@"):
		default:
			t.Errorf("publish step %q uses %s: it runs no action but the download and the App token", s.Name, s.Uses)
		}
		if m := repoCode.FindString(s.Run); m != "" {
			t.Errorf("publish step %q runs repository code (%q)", s.Name, m)
		}
	}
	if p.environment() != "release" {
		t.Errorf("publish runs in environment %q, want release", p.environment())
	}
	if p.group() != "release-publish" {
		t.Errorf("publish's group is %q, want the global release-publish", p.group())
	}
	want := map[string]string{"contents": "read", "packages": "write"}
	if len(p.Permissions) != len(want) || p.Permissions["contents"] != "read" || p.Permissions["packages"] != "write" {
		t.Errorf("publish's permissions = %v, want %v: the App's token tags and creates the release", p.Permissions, want)
	}
}

func TestReleaseWorkflow_TheTagStep(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	p := w.Jobs["publish"]
	ti, mint := p.step(t, "tag-token")
	with := map[string]string{}
	for k, v := range mint.With {
		with[k], _ = v.(string)
	}
	if with["permission-contents"] != "write" || with["permission-workflows"] != "write" {
		t.Errorf("the tag token asks %v, want contents: write and workflows: write", with)
	}
	i, tag := p.step(t, "tag")
	if ti > i {
		t.Error("the tag token is minted after the tag step")
	}
	src := tag.Run
	requireAll(t, "the tag step", src,
		`gh api --paginate "repos/$REPO/releases?per_page=100"`, `proof: %s`, `"$RUN_URL"`, `"$KIND" = tag`,
		"Finish a half-published release", "has a GitHub release")
	// Every refusal comes before the one push.
	push := strings.Index(src, "git push")
	if push < 0 {
		t.Fatal("the tag step pushes nothing")
	}
	for _, before := range []string{"# release-refs", `[ "$tags_digest" = "$VALIDATED_TAGS_DIGEST" ]`, "has a GitHub release", "Finish a half-published release"} {
		if j := strings.Index(src, before); j < 0 || j > push {
			t.Errorf("%q does not come before the push", before)
		}
	}
	if strings.Contains(src, "--force") || strings.Contains(src, " -f ") {
		t.Error("the tag push may force")
	}
	if !strings.Contains(src, `tag -a "$VERSION"`) || !strings.Contains(src, `"$SHA"`) {
		t.Error("the tag step does not tag github.sha")
	}
	if tag.Env["SHA"] != "${{ github.sha }}" || tag.Env["KIND"] != "${{ needs.validate.outputs.kind }}" || tag.Env["ABANDON"] != "${{ needs.validate.outputs.abandon }}" {
		t.Errorf("the tag step's env = %v", tag.Env)
	}
	// The App's login is the one validate judged releases by.
	_, login := p.step(t, "the App is the release App")
	requireAll(t, "the App login check", login.Run, `"$SLUG[bot]"`, `"$APP_LOGIN"`)
}

func TestReleaseWorkflow_ThePublishOrder(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	p := w.Jobs["publish"]
	tag, _ := p.step(t, "tag")
	push, pushStep := p.step(t, "push the images to ghcr.io, byte for byte")
	sign, _ := p.step(t, "sign each image by digest and verify the signature")
	xy, _ := p.step(t, "move the X.Y tags to the signed images")
	rmint, _ := p.step(t, "release-token")
	create, createStep := p.step(t, "create the GitHub release")
	if !(tag < push && push < sign && sign < xy && xy < rmint && rmint < create) {
		t.Errorf("publish order: tag %d, push %d, sign %d, X.Y %d, release token %d, release %d", tag, push, sign, xy, rmint, create)
	}
	// An image tag a failed attempt left is overwritten only on a tag run,
	// which no GitHub release announced (validate's published output).
	requireAll(t, "the image push", pushStep.Run, `[ "$KIND" = tag ]`, "sk copy --all --preserve-digests")
	if pushStep.Env["KIND"] != "${{ needs.validate.outputs.kind }}" {
		t.Errorf("the image push reads KIND from %q", pushStep.Env["KIND"])
	}
	requireAll(t, "the release", createStep.Run, `--latest="$LATEST"`, "--verify-tag")
	if createStep.Env["LATEST"] != "${{ needs.validate.outputs.latest }}" {
		t.Errorf("--latest comes from %q, want validate's output", createStep.Env["LATEST"])
	}
	if createStep.Env["GH_TOKEN"] != "${{ steps.release-token.outputs.token }}" {
		t.Errorf("the release is created with %q, want the App's token, so its author is the release App", createStep.Env["GH_TOKEN"])
	}
}

// On a candidate run, an image tag of the version that cannot be read for
// any reason but "manifest unknown" stops the push: a failed read is never
// taken for an absent tag that may then be overwritten.
func TestReleaseWorkflow_ACandidateRunTreatsOnlyAnUnknownManifestAsAbsent(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	_, push := w.Jobs["publish"].step(t, "push the images to ghcr.io, byte for byte")
	requireAll(t, "the image push", push.Run, `inspect_err="$RUNNER_TEMP/inspect.err"`, "manifest unknown|name unknown", `[ "$KIND" = tag ]`,
		"a candidate run never overwrites")
	refuseAny(t, "the image push", push.Run, `"docker://$ref:$full" >"$RUNNER_TEMP/have.json" 2>/dev/null`, "is taken for \"absent\"")
}

// publish downloads the artifacts job's build by the id its upload step
// reported, never by a name another upload could also carry.
func TestReleaseWorkflow_PublishDownloadsTheBuildByItsArtifactID(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	a := w.Jobs["artifacts"]
	var upload ghStep
	for _, st := range a.Steps {
		if strings.HasPrefix(st.Uses, "actions/upload-artifact@") {
			upload = st
		}
	}
	if upload.ID == "" {
		t.Fatal("the artifacts job's upload step has no id")
	}
	if got, want := a.Outputs["artifact_id"], "${{ steps."+upload.ID+".outputs.artifact-id }}"; got != want {
		t.Errorf("artifacts' artifact_id output = %q, want %q", got, want)
	}
	var found bool
	for _, st := range w.Jobs["publish"].Steps {
		if !strings.HasPrefix(st.Uses, "actions/download-artifact@") || st.With["path"] != "${{ runner.temp }}/release" {
			continue
		}
		found = true
		if st.With["artifact-ids"] != "${{ needs.artifacts.outputs.artifact_id }}" || st.With["name"] != nil {
			t.Errorf("publish downloads the build with %v, want artifact-ids from artifacts' artifact_id and no name", st.With)
		}
		if st.With["merge-multiple"] != true {
			t.Errorf("publish's download by id does not merge into its path: %v", st.With)
		}
	}
	if !found {
		t.Fatal("publish downloads no build into $RUNNER_TEMP/release")
	}
}

// The tag token is revoked right after the tag step, however it ended, and
// no later step is handed it: the image pushes use the job's own token.
func TestReleaseWorkflow_TheTagTokenIsRevokedAfterTheTagStep(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	p := w.Jobs["publish"]
	tagAt, _ := p.step(t, "tag")
	revokeAt, revoke := p.step(t, "revoke the tag token")
	if revokeAt != tagAt+1 {
		t.Errorf("the revoke step is step %d, want %d, right after the tag step", revokeAt, tagAt+1)
	}
	requireAll(t, "the revoke step's guard", revoke.If, "always()", "steps.tag-token.outputs.token != ''")
	requireAll(t, "the revoke step", revoke.Run, "--method DELETE", "/installation/token")
	if revoke.Env["GH_TOKEN"] != "${{ steps.tag-token.outputs.token }}" {
		t.Errorf("the revoke step's GH_TOKEN is %q, want the tag token itself", revoke.Env["GH_TOKEN"])
	}
	for _, st := range p.Steps[revokeAt+1:] {
		for k, v := range st.Env {
			if strings.Contains(v, "steps.tag-token.outputs.token") {
				t.Errorf("step %q is handed the revoked tag token in %s", st.Name, k)
			}
		}
	}
	_, push := p.step(t, "push the images to ghcr.io, byte for byte")
	if push.Env["GH_TOKEN"] != "${{ github.token }}" {
		t.Errorf("the image push uses %q, want the job's own token", push.Env["GH_TOKEN"])
	}
	_, mint := p.step(t, "tag-token")
	if mint.With["skip-token-revoke"] != true {
		t.Errorf("the tag token's mint does not skip the action's own revoke (it is revoked explicitly): %v", mint.With)
	}
}

// Every App token is revoked by a step right after the one step that uses it,
// however that step ended, authenticated as the token itself.
func TestReleaseWorkflow_EveryAppTokenIsRevokedAfterItsStep(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	for _, c := range []struct{ job, id, user, revoke string }{
		{"publish", "tag-token", "tag", "revoke the tag token"},
		{"publish", "release-token", "create the GitHub release", "revoke the release token"},
		{"release-main", "main-token", "move main", "revoke the main token"},
	} {
		j := w.Jobs[c.job]
		userAt, _ := j.step(t, c.user)
		at, st := j.step(t, c.revoke)
		if at != userAt+1 {
			t.Errorf("%s: %q is step %d, want %d, right after %q", c.job, c.revoke, at, userAt+1, c.user)
		}
		requireAll(t, c.revoke+"'s guard", st.If, "always()", "steps."+c.id+".outputs.token != ''")
		requireAll(t, c.revoke, st.Run, "--method DELETE", "/installation/token")
		if st.Env["GH_TOKEN"] != "${{ steps."+c.id+".outputs.token }}" {
			t.Errorf("%s: %q authenticates as %q, want the token itself", c.job, c.revoke, st.Env["GH_TOKEN"])
		}
		_, mint := j.step(t, c.id)
		if mint.With["skip-token-revoke"] != true {
			t.Errorf("%s: %s's mint does not skip the action's own revoke: %v", c.job, c.id, mint.With)
		}
	}
}

// Every version-keyed concurrency group names the kind of run too, so a dry
// run of a version never cancels a real run's pending job of it.
func TestReleaseWorkflow_VersionGroupsNameTheKindOfRun(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	n := 0
	for name, j := range w.Jobs {
		g := j.group()
		if !strings.Contains(g, "needs.validate.outputs.version") {
			continue
		}
		n++
		if !strings.Contains(g, "needs.validate.outputs.kind }}-${{ needs.validate.outputs.version") {
			t.Errorf("job %s's group %q does not name the kind of run before the version", name, g)
		}
	}
	if n < 4 {
		t.Errorf("%d version-keyed groups, want gate, artifacts, verify and nightly", n)
	}
}

// ---- release-main --------------------------------------------------------------

func TestReleaseWorkflow_ReleaseMainMovesMainAfterPublish(t *testing.T) {
	w, _ := readGHWorkflow(t, "release.yml")
	j, ok := w.Jobs["release-main"]
	if !ok {
		t.Fatal("release.yml has no release-main job")
	}
	needs := j.needs()
	for _, n := range []string{"validate", "publish"} {
		if !slices.Contains(needs, n) {
			t.Errorf("release-main does not need %s: %v", n, needs)
		}
	}
	requireAll(t, "release-main's guard", j.If, "!cancelled()", "needs.validate.result == 'success'",
		"needs.validate.outputs.kind == 'candidate' && needs.publish.result == 'success'",
		"needs.validate.outputs.kind == 'tag' && (needs.publish.result == 'success' || needs.validate.outputs.published == 'published')")
	if j.environment() != "release" {
		t.Errorf("release-main runs in environment %q, want release (its own approval)", j.environment())
	}
	if j.group() != "release-publish" {
		t.Errorf("release-main's group is %q, want release-publish", j.group())
	}
	if len(j.Permissions) != 1 || j.Permissions["contents"] != "read" {
		t.Errorf("release-main's permissions = %v, want contents: read: the App's token moves main", j.Permissions)
	}
	_, mint := j.step(t, "main-token")
	if mint.With["permission-contents"] != "write" || mint.With["permission-workflows"] != "write" {
		t.Errorf("release-main's token asks %v, want contents and workflows write", mint.With)
	}
	_, run := j.step(t, "move main")
	requireAll(t, "release-main's step", run.Run, "release-main -tag \"$VERSION\"", "-remote \"$SERVER_URL/$REPO.git\"",
		"-releases \"$RUNNER_TEMP/releases.json\"", "-app-login \"$APP_LOGIN\"", "-workdir", "http.$SERVER_URL/.extraHeader")
	refuseAny(t, "release-main's step", run.Run, " -token", "--force")
}

// ---- the site deploys only the latest release ---------------------------------

func TestSiteWorkflow_DeploysOnlyTheLatestReleaseOfACandidateOrTagRun(t *testing.T) {
	w, _ := readGHWorkflow(t, "site.yml")
	push, _ := w.On["push"].(map[string]any)
	if b, _ := push["branches"].([]any); len(b) != 1 || b[0] != "develop" {
		t.Errorf("site.yml builds on a push to %v, want develop", push["branches"])
	}
	r := w.Jobs["release"]
	requireAll(t, "site.yml's release job", r.If, "startsWith(github.event.workflow_run.head_branch, 'validate/release/v')",
		"startsWith(github.event.workflow_run.head_branch, 'v')")
	refuseAny(t, "site.yml's release job", r.If, "conclusion", "'main'")
	_, find := r.step(t, "find")
	requireAll(t, "site.yml's find step", find.Run, "releases/latest")
	// A commit read that fails stops the job; it never reads as "not this
	// run's commit, nothing to deploy".
	requireAll(t, "site.yml's find step", find.Run, `latest_sha="$(gh api "repos/$REPO/commits/$latest" --jq '.sha')" ||`, `[[ "$latest_sha" != "$RUN_SHA" ]]`)
	refuseAny(t, "site.yml's find step", find.Run, `[[ "$(gh api`)
}

// ---- nightly.yml, proof.yml, proof-label.yml --------------------------------------

func TestNightlyWorkflow_PassesNoBaseAndChecksAncestorNotesOffDevelop(t *testing.T) {
	w, _ := readGHWorkflow(t, "nightly.yml")
	if _, ok := w.Jobs["nightly"].With["base"]; ok {
		t.Errorf("nightly.yml passes base %v", w.Jobs["nightly"].With["base"])
	}
	rn := w.Jobs["release-notes"]
	_, co := rn.step(t, "actions/checkout")
	if co.With["fetch-depth"] != 0 {
		t.Errorf("release-notes' checkout has fetch-depth %v, want 0: the ancestor mode reads every tag", co.With["fetch-depth"])
	}
	_, step := rn.step(t, "release-notes")
	requireAll(t, "the release-notes step", step.Run, "refs/heads/develop", "ANCESTORS_ONLY=1")
}

func TestProofWorkflow_BaseDefaultsAreEmptyAndCandidatesAreNotPushed(t *testing.T) {
	w, src := readGHWorkflow(t, "proof.yml")
	refuseAny(t, "proof.yml", src, "|| 'main'", "default: main")
	push, _ := w.On["push"].(map[string]any)
	for _, b := range push["branches"].([]any) {
		if strings.HasPrefix(b.(string), "validate/release") {
			t.Errorf("proof.yml runs on a push to %s: a candidate needs no full proof", b)
		}
	}
	base := w.Jobs["base"]
	found := false
	for _, s := range base.Steps {
		if strings.HasPrefix(s.Uses, "actions/setup-go@") {
			found = true
		}
	}
	if !found {
		t.Error("the base job sets up no Go: it runs proofrun base-ref")
	}
	if base.Outputs["ref"] == "" {
		t.Error("the base job does not output the base ref")
	}
	_, plan := w.Jobs["plan"].step(t, "plan")
	requireAll(t, "the plan step", plan.Run, `--base-ref "$BASE_REF"`)
	pl, _ := readGHWorkflow(t, "proof-label.yml")
	if pl.Jobs["prove"].With["base"] != "develop" {
		t.Errorf("proof-label.yml passes base %v, want develop", pl.Jobs["prove"].With["base"])
	}
}

// ---- rulesets ----------------------------------------------------------------------

type rulesetFile struct {
	Name        string `json:"name"`
	Target      string `json:"target"`
	Enforcement string `json:"enforcement"`
	Conditions  struct {
		RefName struct {
			Include []string `json:"include"`
			Exclude []string `json:"exclude"`
		} `json:"ref_name"`
	} `json:"conditions"`
	BypassActors []struct {
		ActorID    *int   `json:"actor_id"`
		ActorType  string `json:"actor_type"`
		BypassMode string `json:"bypass_mode"`
	} `json:"bypass_actors"`
	Rules []struct {
		Type string `json:"type"`
	} `json:"rules"`
}

func readRuleset(t *testing.T, file string) rulesetFile {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", "github", file))
	must.OK(t, err)
	var r rulesetFile
	must.OK(t, json.Unmarshal(b, &r))
	return r
}

func TestRulesets_DevelopAndTheReleaseRulesetsAreExplicit(t *testing.T) {
	for _, c := range []struct {
		file, name, target, include string
		rules                       []string
		bypass                      string // "", "app" or "admin"
	}{
		{"ruleset-develop.json", "develop-proof-gate", "branch", "refs/heads/develop", []string{"deletion", "non_fast_forward", "pull_request", "required_status_checks"}, ""},
		{"ruleset-develop-queue.json", "develop-proof-gate", "branch", "refs/heads/develop", []string{"merge_queue"}, ""},
		{"ruleset-owners.json", "gate-files-owner-review", "branch", "refs/heads/develop", []string{"pull_request"}, "admin-pr"},
		{"ruleset-main-history.json", "main-history", "branch", "refs/heads/main", []string{"deletion", "non_fast_forward"}, ""},
		{"ruleset-main-release.json", "main-release", "branch", "refs/heads/main", []string{"update"}, "app"},
		{"ruleset-develop-history.json", "develop-history", "branch", "refs/heads/develop", []string{"deletion", "non_fast_forward"}, ""},
		{"ruleset-release-candidates.json", "release-candidates", "branch", "refs/heads/validate/release/**", []string{"creation", "update", "deletion"}, "admin"},
		{"ruleset-release-tags.json", "release tags", "tag", "refs/tags/v*", []string{"creation", "update", "deletion"}, "app"},
	} {
		t.Run(c.file, func(t *testing.T) {
			r := readRuleset(t, c.file)
			if r.Name != c.name || r.Target != c.target || r.Enforcement != "active" {
				t.Errorf("name %q target %q enforcement %q, want %q %q active", r.Name, r.Target, r.Enforcement, c.name, c.target)
			}
			if len(r.Conditions.RefName.Include) != 1 || r.Conditions.RefName.Include[0] != c.include {
				t.Errorf("include = %v, want exactly %s (never ~DEFAULT_BRANCH)", r.Conditions.RefName.Include, c.include)
			}
			var types []string
			for _, rule := range r.Rules {
				types = append(types, rule.Type)
			}
			if !slices.Equal(types, c.rules) {
				t.Errorf("rules = %v, want %v", types, c.rules)
			}
			if slices.Contains(types, "required_linear_history") {
				t.Error("required_linear_history: main moves by a merge after an out-of-band patch")
			}
			switch c.bypass {
			case "":
				if len(r.BypassActors) != 0 {
					t.Errorf("bypass = %v: a no-bypass rule sits in a ruleset of its own", r.BypassActors)
				}
			case "app":
				if len(r.BypassActors) != 1 || r.BypassActors[0].ActorType != "Integration" || r.BypassActors[0].BypassMode != "always" || r.BypassActors[0].ActorID != nil {
					t.Errorf("bypass = %+v, want the release App alone (actor_id null, filled at apply)", r.BypassActors)
				}
			case "admin", "admin-pr":
				mode := map[string]string{"admin": "always", "admin-pr": "pull_request"}[c.bypass]
				if len(r.BypassActors) != 1 || r.BypassActors[0].ActorType != "RepositoryRole" || r.BypassActors[0].ActorID == nil || *r.BypassActors[0].ActorID != 5 || r.BypassActors[0].BypassMode != mode {
					t.Errorf("bypass = %+v, want the repository admin role (5), %s", r.BypassActors, mode)
				}
			}
		})
	}
	for _, gone := range []string{"ruleset-main.json", "ruleset-queue.json"} {
		if _, err := os.Stat(filepath.Join("..", "..", "..", "scripts", "github", gone)); err == nil {
			t.Errorf("scripts/github/%s still exists", gone)
		}
	}
}

// fakeBin writes an executable script named name into dir.
func fakeBin(t *testing.T, dir, name, body string) {
	t.Helper()
	must.OK(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/usr/bin/env bash\n"+body), 0o755))
}

// TestGitHubReleaseRulesets_DryRunWritesNothing runs `make
// github-release-rulesets`'s script against a gh that answers reads and logs
// every write: the default is a dry run, it names every ruleset, adopts the
// existing "release tags" ruleset by name and takes the App from it.
func TestGitHubReleaseRulesets_DryRunWritesNothing(t *testing.T) {
	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "gh.log")
	fakeBin(t, bin, "gh", `
echo "$*" >>"$GH_LOG"
case "$*" in
*--method*|*"-X "*) echo "WRITE $*" >>"$GH_LOG"; exit 0 ;;
"auth status") exit 0 ;;
"repo view --json owner --jq .owner.login") echo o ;;
"repo view --json name --jq .name") echo r ;;
"api repos/o/r/rulesets") echo '[{"id":7,"name":"release tags"},{"id":8,"name":"develop-proof-gate"}]' ;;
"api repos/o/r/rulesets/7") echo '{"id":7,"name":"release tags","bypass_actors":[{"actor_id":999,"actor_type":"Integration","bypass_mode":"always"}]}' ;;
*) echo "unexpected gh $*" >&2; exit 3 ;;
esac
`)
	cmd := exec.Command("bash", filepath.Join("..", "..", "..", "scripts", "github-merge-gate.sh"), "--release-rulesets")
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "GH_LOG="+log, "APPLY=0", "RELEASE_APP_ID=")
	out, err := cmd.CombinedOutput()
	must.OKf(t, err, "the dry run failed:\n%s", out)
	b, _ := os.ReadFile(log)
	if strings.Contains(string(b), "WRITE") {
		t.Fatalf("the dry run wrote:\n%s", b)
	}
	for _, want := range []string{"would create main-history", "would create main-release", "would create develop-history",
		"would create release-candidates", "would update release tags", `"actor_id": 999`, "APPLY=1"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("the dry run's output lacks %q:\n%s", want, out)
		}
	}
}

// TestGitHubMergeGate_ARefusalSaysWhy: a gh read that fails keeps gh's own
// words in the message, so a refusal shows its reason.
func TestGitHubMergeGate_ARefusalSaysWhy(t *testing.T) {
	bin := t.TempDir()
	fakeBin(t, bin, "gh", `
case "$*" in
"auth status") exit 0 ;;
"repo view --json owner --jq .owner.login") echo o ;;
"repo view --json name --jq .name") echo r ;;
"api repos/o/r/rulesets") echo "HTTP 403: Resource not accessible by integration" >&2; exit 1 ;;
*) echo "unexpected gh $*" >&2; exit 3 ;;
esac
`)
	cmd := exec.Command("bash", filepath.Join("..", "..", "..", "scripts", "github-merge-gate.sh"), "--release-rulesets")
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "APPLY=0", "RELEASE_APP_ID=")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("a failed read passed:\n%s", out)
	}
	if !strings.Contains(string(out), "cannot read the rulesets of o/r: HTTP 403: Resource not accessible by integration") {
		t.Errorf("the refusal does not carry gh's reason:\n%s", out)
	}
}

// TestGitHubMergeGate_ARulesetReadThatFailedIsNotNotApplied: when the rulesets
// cannot be read, the check says so once instead of reporting every release
// ruleset as not applied.
func TestGitHubMergeGate_ARulesetReadThatFailedIsNotNotApplied(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", "github-merge-gate.sh"))
	must.OK(t, err)
	text := string(src)
	i := strings.LastIndex(text, `for file in $release_rulesets; do`)
	// The read, the loop and the else that says the read failed lie together.
	if i < 0 {
		t.Fatal("github-merge-gate.sh has no release ruleset loop")
	}
	requireAll(t, "the release ruleset report", text[max(0, i-600):min(len(text), i+900)], `rulesets_read=false`, `cannot tell which release rulesets are applied`)
}

// TestReleaseSigningSetup_AdminsCannotBypassTheEnvironment: the release
// environment it writes binds administrators too.
func TestReleaseSigningSetup_AdminsCannotBypassTheEnvironment(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", "release-signing-setup.sh"))
	must.OK(t, err)
	requireAll(t, "the environment body", string(src), `"can_admins_bypass":false`)
}

// ---- scripts ------------------------------------------------------------------------

// TestReleaseNotes_AncestorModeChecksOnlyTagsInHEAD runs release-notes.sh in
// a repository of its own, with gh and the dist binary faked: off develop, a
// published release whose tag is not an ancestor of HEAD (a newer series, for
// a backport's tree) is not checked, and one whose tag was never fetched fails.
func TestReleaseNotes_AncestorModeChecksOnlyTagsInHEAD(t *testing.T) {
	root := t.TempDir()
	git := gitIn(t, root)
	must.OK(t, os.MkdirAll(filepath.Join(root, "scripts"), 0o755))
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", "release-notes.sh"))
	must.OK(t, err)
	must.OK(t, os.WriteFile(filepath.Join(root, "scripts", "release-notes.sh"), src, 0o755))
	git("init", "-q", "-b", "develop")
	git("add", "-A")
	git("commit", "-q", "--no-gpg-sign", "-m", "one")
	git("tag", "v0.1.0")
	git("checkout", "-q", "-b", "newer")
	git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "newer series")
	git("tag", "v0.2.0")
	git("checkout", "-q", "develop")
	git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "backport")

	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "dist.log")
	// gh answers as the real one does: --json's array, filtered by --jq
	// when it is given; FAKE_GH_FAIL makes the list fail as a GitHub outage.
	fakeBin(t, bin, "gh", `
case "$1 $2" in
"release list")
	[ -z "${FAKE_GH_FAIL:-}" ] || { echo "HTTP 502: Bad Gateway" >&2; exit 1; }
	expr=""; prev=""
	for a in "$@"; do [ "$prev" = --jq ] && expr="$a"; prev="$a"; done
	if [ -n "$expr" ]; then printf '%s' "$FAKE_RELEASES" | jq -r "$expr"; else printf '%s' "$FAKE_RELEASES"; fi ;;
"release view") echo "body of $3" ;;
*) echo "unexpected gh $*" >&2; exit 3 ;;
esac
`)
	// git answers merge-base --is-ancestor with 128, as for an object it
	// cannot read, when FAKE_GIT_BROKEN is set; it is real git otherwise.
	realGit, err := exec.LookPath("git")
	must.OK(t, err)
	fakeBin(t, bin, "git", `
if [ -n "${FAKE_GIT_BROKEN:-}" ] && [ "$1 $2" = "merge-base --is-ancestor" ]; then
	echo "fatal: bad object" >&2; exit 128
fi
exec "`+realGit+`" "$@"
`)
	rels := func(tags ...string) string {
		var items []string
		for _, tag := range tags {
			items = append(items, `{"tagName":"`+tag+`","isDraft":false}`)
		}
		return "[" + strings.Join(items, ",") + "]"
	}
	fakeBin(t, bin, "go", `
[ "$1" = build ] && [ "$2" = -o ] || { echo "unexpected go $*" >&2; exit 3; }
printf '#!/usr/bin/env bash\necho "$*" >>"%s"\n' "$DIST_LOG" >"$3"
chmod +x "$3"
`)
	var runEnv func(env []string, releases string, args ...string) (string, string, error)
	run := func(releases string, args ...string) (string, string, error) {
		return runEnv(nil, releases, args...)
	}
	runEnv = func(env []string, releases string, args ...string) (string, string, error) {
		t.Helper()
		must.OK(t, os.WriteFile(log, nil, 0o644))
		cmd := exec.Command("bash", append([]string{filepath.Join(root, "scripts", "release-notes.sh")}, args...)...)
		cmd.Env = append(append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "FAKE_RELEASES="+releases, "DIST_LOG="+log, "GIT_CONFIG_GLOBAL=/dev/null"), env...)
		out, err := cmd.CombinedOutput()
		b, _ := os.ReadFile(log)
		return string(out), string(b), err
	}
	out, checked, err := run(rels("v0.1.0", "v0.2.0"), "check")
	must.OKf(t, err, "check: %s", out)
	if !strings.Contains(checked, "-version v0.1.0") || !strings.Contains(checked, "-version v0.2.0") {
		t.Errorf("check on develop checked:\n%s\nwant every published release", checked)
	}
	out, checked, err = run(rels("v0.1.0", "v0.2.0", "v0.2.1-rc1"), "check", "--ancestors-only")
	must.OKf(t, err, "check --ancestors-only: %s", out)
	if !strings.Contains(checked, "-version v0.1.0") || strings.Contains(checked, "-version v0.2.0") {
		t.Errorf("check --ancestors-only checked:\n%s\nwant v0.1.0 alone (v0.2.0 is not an ancestor of HEAD)", checked)
	}
	out, _, err = run(rels("v0.1.0", "v0.3.0"), "check", "--ancestors-only")
	if err == nil || !strings.Contains(out, "v0.3.0") {
		t.Errorf("a published tag this checkout lacks passed the ancestor mode: err=%v\n%s", err, out)
	}
	if _, _, err := run(rels("v0.1.0"), "check", "--bogus"); err == nil {
		t.Error("an unknown flag was accepted")
	}
	// No release at all passes, and only when gh's answer is an empty list.
	if out, _, err := run(`[]`, "check"); err != nil || !strings.Contains(out, "no published") {
		t.Errorf("an empty list: err=%v\n%s", err, out)
	}
	// A list gh could not read, or did not answer with, checks nothing and
	// never passes.
	for _, c := range []struct {
		name, releases string
		env            []string
	}{
		{"gh fails", rels("v0.1.0"), []string{"FAKE_GH_FAIL=1"}},
		{"gh answers no JSON", "not json", nil},
		{"gh answers no list", `{"tagName":"v0.1.0"}`, nil},
		{"gh answers nothing", "", nil},
	} {
		out, checked, err := runEnv(c.env, c.releases, "check")
		if err == nil {
			t.Errorf("%s: check passed:\n%s", c.name, out)
		}
		if checked != "" {
			t.Errorf("%s: check compared notes from a list it could not read:\n%s", c.name, checked)
		}
	}
	// merge-base answering anything but yes (0) or no (1) is a failure,
	// never "not an ancestor".
	out, _, err = runEnv([]string{"FAKE_GIT_BROKEN=1"}, rels("v0.1.0"), "check", "--ancestors-only")
	if err == nil || !strings.Contains(out, "v0.1.0") {
		t.Errorf("a merge-base that failed passed the ancestor mode: err=%v\n%s", err, out)
	}
}

// TestReleaseSigningSetup_TheEnvironmentAdmitsExactlyTheCandidateBranchAndTheTags
// runs the setup script against a gh that answers its reads: the environment's
// deployment policies are compared by name and type, and any other policy is
// refused before anything is written or a password asked for.
func TestReleaseSigningSetup_TheEnvironmentAdmitsExactlyTheCandidateBranchAndTheTags(t *testing.T) {
	bin := t.TempDir()
	log := filepath.Join(t.TempDir(), "gh.log")
	fakeBin(t, bin, "gh", `
case "$*" in
*"-X "*|*--method*|"secret set"*) echo "WRITE $*" >>"$GH_LOG"; exit 0 ;;
"auth status") exit 0 ;;
*permissions.admin*) echo true ;;
"api user "*) echo "me 42" ;;
*deployment-branch-policies*) printf '%b' "$FAKE_POLICIES" ;;
"api repos/o/r/environments/release "*) echo "User 42" ;;
"secret list"*) ;;
*) echo "unexpected gh $*" >&2; exit 3 ;;
esac
`)
	fakeBin(t, bin, "cosign", `echo "unexpected cosign $*" >&2; exit 3`)
	for _, c := range []struct {
		name, policies string
		admitted       bool
	}{
		{"none yet", ``, true},
		{"both", `validate/release/v* branch\nv* tag\n`, true},
		{"main", `main branch\n`, false},
		{"the candidate pattern as a tag", `validate/release/v* tag\n`, false},
		{"the tag pattern as a branch", `v* branch\n`, false},
		{"another branch beside both", `validate/release/v* branch\nv* tag\ndevelop branch\n`, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			must.OK(t, os.WriteFile(log, nil, 0o644))
			cmd := exec.Command("bash", filepath.Join("..", "..", "..", "scripts", "release-signing-setup.sh"),
				"--repo", "o/r", "--dir", filepath.Join(t.TempDir(), "key"), "--rotate")
			cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "GH_LOG="+log, "FAKE_POLICIES="+c.policies)
			cmd.Stdin = strings.NewReader("")
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("the setup ran through with no password:\n%s", out)
			}
			admitted := strings.Contains(string(out), "an empty password")
			if admitted != c.admitted {
				t.Errorf("admitted = %v, want %v:\n%s", admitted, c.admitted, out)
			}
			if !c.admitted && !strings.Contains(string(out), "admits") {
				t.Errorf("the refusal does not name what the environment admits:\n%s", out)
			}
			if b, _ := os.ReadFile(log); strings.Contains(string(b), "WRITE") {
				t.Errorf("the setup wrote before it had a password:\n%s", b)
			}
		})
	}
}

func TestQuickstartSmoke_ClonesMain(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "scripts", "quickstart-smoke.sh"))
	must.OK(t, err)
	if !strings.Contains(string(b), "clone='git clone -b main https://github.com/orkstack/orkstack.git && cd orkstack'") {
		t.Error("quickstart-smoke.sh does not hold the README's clone of main (D4)")
	}
}

func TestMakefile_ReleaseTargets(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "Makefile"))
	must.OK(t, err)
	mk := string(b)
	recipe := func(target string) string {
		t.Helper()
		_, rest, ok := strings.Cut(mk, "\n"+target+":")
		if !ok {
			t.Fatalf("no make target %s", target)
		}
		if end := regexp.MustCompile(`\n[^\t\n#]`).FindStringIndex(rest); end != nil {
			rest = rest[:end[0]]
		}
		return rest
	}
	requireAll(t, "release-candidate", recipe("release-candidate"), "go run ./test/tools/proofrun release-candidate", "-version $(VERSION)", "-from $(FROM)",
		"-picks", "-abandon", "-accept-lost", "-continue")
	rr := recipe("github-release-rulesets")
	requireAll(t, "github-release-rulesets", rr, "--release-rulesets", "$(or $(APPLY),0)")
	rt := recipe("release-tag")
	requireAll(t, "release-tag", rt, "verify -release", "git tag -a")
	refuseAny(t, "release-tag", rt, "git push", "main")
	requireAll(t, "release-notes-check", recipe("release-notes-check"), "--ancestors-only")
	refuseAny(t, "merge-check's help", recipe("merge-check"), "main's tip")
}
