package main

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func TestBufYAML_IsExactlyTheCheckedShape(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(testRepoRoot(t), "buf.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	wantBreaking := map[string]any{"use": []any{"WIRE_JSON"}}
	if !reflect.DeepEqual(doc["breaking"], wantBreaking) {
		t.Errorf("buf.yaml breaking = %#v, want exactly %#v", doc["breaking"], wantBreaking)
	}
	if _, hasDeps := doc["deps"]; hasDeps {
		t.Errorf("buf.yaml must have no deps: %#v", doc["deps"])
	}
	mods, ok := doc["modules"].([]any)
	if !ok || len(mods) == 0 {
		t.Fatalf("buf.yaml modules = %#v", doc["modules"])
	}
	for i, m := range mods {
		mm, ok := m.(map[string]any)
		if !ok {
			t.Fatalf("module %d = %#v", i, m)
		}
		for k := range mm {
			if k != "path" {
				t.Errorf("module %d holds %q; modules may hold only path", i, k)
			}
		}
		if _, ok := mm["path"]; !ok {
			t.Errorf("module %d names no path", i)
		}
	}
	// buf.gen.yaml must still declare no dependency modules either.
	gb, err := os.ReadFile(filepath.Join(testRepoRoot(t), "buf.gen.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var gen map[string]any
	if err := yaml.Unmarshal(gb, &gen); err != nil {
		t.Fatal(err)
	}
	if _, has := gen["deps"]; has {
		t.Errorf("buf.gen.yaml must have no deps")
	}
}

func TestToolsBufGoMod_PinsOnlyBuf(t *testing.T) {
	root := testRepoRoot(t)
	b, err := os.ReadFile(filepath.Join(root, "tools", "buf", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	var (
		inRequire bool
		seenBuf   bool
		tools     []string
		toolchain string
	)
	for n, raw := range strings.Split(string(b), "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(raw, "\r"))
		if line == "" || strings.HasPrefix(line, "//") {
			continue
		}
		for _, forbidden := range []string{"replace ", "exclude ", "godebug "} {
			if strings.HasPrefix(line, forbidden) {
				t.Errorf("tools/buf/go.mod:%d: forbidden directive %q", n+1, line)
			}
		}
		if strings.HasPrefix(line, "replace") || strings.HasPrefix(line, "exclude") || strings.HasPrefix(line, "godebug") {
			t.Errorf("tools/buf/go.mod:%d: forbidden directive %q", n+1, line)
		}
		if strings.HasPrefix(line, "toolchain ") {
			toolchain = strings.TrimPrefix(line, "toolchain ")
			continue
		}
		if strings.HasPrefix(line, "tool ") {
			tools = append(tools, strings.TrimSpace(strings.TrimPrefix(line, "tool ")))
			continue
		}
		if line == "require (" {
			inRequire = true
			continue
		}
		if line == ")" {
			inRequire = false
			continue
		}
		if strings.HasPrefix(line, "require ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "require "))
			inRequire = true
		}
		if strings.HasPrefix(line, "module ") || strings.HasPrefix(line, "go ") {
			inRequire = false
			continue
		}
		if !inRequire || !strings.Contains(line, " ") {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) < 2 {
			continue
		}
		pkg, ver := parts[0], parts[1]
		indirect := strings.HasSuffix(line, "// indirect")
		if pkg == "github.com/bufbuild/buf" {
			if seenBuf {
				t.Errorf("buf required twice")
			}
			seenBuf = true
			if ver != "v1.75.0" {
				t.Errorf("buf version = %s, want v1.75.0", ver)
			}
			if indirect {
				t.Errorf("buf must be a direct require, not // indirect")
			}
			continue
		}
		if !indirect {
			t.Errorf("direct require %s %s; only github.com/bufbuild/buf may be direct", pkg, ver)
		}
	}
	if !seenBuf {
		t.Error("tools/buf/go.mod requires no github.com/bufbuild/buf")
	}
	if len(tools) != 1 || tools[0] != "github.com/bufbuild/buf/cmd/buf" {
		t.Errorf("tool directives = %v, want exactly github.com/bufbuild/buf/cmd/buf", tools)
	}
	if toolchain != "" {
		// Compare against develop's go.mod toolchain or go line.
		rootMod, _ := os.ReadFile(filepath.Join(root, "go.mod"))
		m := regexp.MustCompile(`(?m)^toolchain go([0-9.]+)`).FindSubmatch(rootMod)
		if m == nil {
			m = regexp.MustCompile(`(?m)^go ([0-9.]+)`).FindSubmatch(rootMod)
		}
		got := strings.TrimPrefix(toolchain, "go")
		if m != nil && compareGoVersion(got, string(m[1])) > 0 {
			t.Errorf("tools/buf toolchain %s is newer than develop's %s", got, m[1])
		}
	}
}

func compareGoVersion(a, b string) int {
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(as) || i < len(bs); i++ {
		var ai, bi int
		if i < len(as) {
			ai = atoiSafe(as[i])
		}
		if i < len(bs) {
			bi = atoiSafe(bs[i])
		}
		if ai != bi {
			if ai < bi {
				return -1
			}
			return 1
		}
	}
	return 0
}

func atoiSafe(s string) int {
	n := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			break
		}
		n = n*10 + int(r-'0')
	}
	return n
}

func TestMakefile_UIBufMatchesToolsBuf(t *testing.T) {
	root := testRepoRoot(t)
	gomod, err := os.ReadFile(filepath.Join(root, "tools", "buf", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`github\.com/bufbuild/buf v([0-9.]+)`).FindSubmatch(gomod)
	if m == nil {
		t.Fatal("tools/buf/go.mod pins no buf version")
	}
	bufVersion := string(m[1])
	pkg, err := os.ReadFile(filepath.Join(root, "ui", "package.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		DevDependencies map[string]string `json:"devDependencies"`
	}
	if err := json.Unmarshal(pkg, &manifest); err != nil {
		t.Fatal(err)
	}
	if got := manifest.DevDependencies["@bufbuild/buf"]; got != bufVersion {
		t.Errorf("ui/package.json pins @bufbuild/buf %q, tools/buf pins %s", got, bufVersion)
	}
	mk, _ := os.ReadFile(filepath.Join(root, "Makefile"))
	if !strings.Contains(string(mk), "tools/buf/go.mod") {
		t.Errorf("Makefile does not read BUF_VERSION from tools/buf/go.mod")
	}
	if strings.Contains(string(mk), "BUF_IMAGE") || strings.Contains(string(mk), "deploy/buf-image.txt") {
		t.Errorf("Makefile still names BUF_IMAGE/deploy/buf-image.txt")
	}
	if _, err := os.Stat(filepath.Join(root, "deploy", "buf-image.txt")); !os.IsNotExist(err) {
		t.Errorf("deploy/buf-image.txt still exists")
	}
}

type workflowDoc struct {
	Jobs map[string]struct {
		Outputs map[string]string `yaml:"outputs"`
		If      string            `yaml:"if"`
		Steps   []struct {
			ID   string         `yaml:"id"`
			Name string         `yaml:"name"`
			Uses string         `yaml:"uses"`
			Run  string         `yaml:"run"`
			If   string         `yaml:"if"`
			With map[string]any `yaml:"with"`
			Env  map[string]any `yaml:"env"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

func readWorkflowT(t *testing.T, root, file string) workflowDoc {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, ".github", "workflows", file))
	if err != nil {
		t.Fatal(err)
	}
	var doc workflowDoc
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestWorkflows_EveryLintOrProtoJobHasFullHistory(t *testing.T) {
	root := testRepoRoot(t)
	files, _ := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.yml"))
	for _, file := range files {
		doc := readWorkflowT(t, root, filepath.Base(file))
		for name, job := range doc.Jobs {
			needs, protoTags := false, false
			for _, s := range job.Steps {
				if strings.Contains(s.Run, "make lint") || strings.Contains(s.Run, "go tool staticcheck") {
					needs = true
				}
				for _, needle := range []string{
					"proto-bases", "proto-check", "make proto-breaking", "--part fast",
					"verify -release", "verify -proof", "release-check", "proofrun merge",
				} {
					if strings.Contains(s.Run, needle) {
						needs, protoTags = true, true
					}
				}
			}
			if !needs {
				continue
			}
			found := false
			for _, s := range job.Steps {
				if strings.Contains(s.Uses, "actions/checkout") {
					found = true
					fd, ok := s.With["fetch-depth"]
					if !ok || fmt.Sprint(fd) != "0" {
						t.Errorf("%s › %s: checkout fetch-depth = %v (present %v), want 0", filepath.Base(file), name, fd, ok)
					}
					if protoTags {
						ft, ok := s.With["fetch-tags"]
						if !ok || fmt.Sprint(ft) != "true" {
							t.Errorf("%s › %s: checkout fetch-tags = %v (present %v), want true: the proto binding reads local release tags", filepath.Base(file), name, ft, ok)
						}
					}
				}
			}
			if !found {
				t.Errorf("%s › %s: runs lint/proto and has no checkout", filepath.Base(file), name)
			}
		}
	}
}

func anyString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// TestWorkflows_ProtoBindingCheckoutsHaveHistoryAndTags: every job whose steps
// run the proto base set, proto-check, proto verify, or the proto-breaking
// check must check out the whole history and every tag: the binding resolves
// each recorded release tag locally and recomputes its base set from ancestry.
func TestWorkflows_ProtoBindingCheckoutsHaveHistoryAndTags(t *testing.T) {
	root := testRepoRoot(t)
	cases := []struct{ file, job string }{
		{"proof.yml", "base"},
		{"proof.yml", "fast"},
		{"proof.yml", "proof"},
		{"ci.yml", "proto"},
		{"release.yml", "validate"},
		{"release.yml", "verify"},
	}
	for _, tc := range cases {
		doc := readWorkflowT(t, root, tc.file)
		job, ok := doc.Jobs[tc.job]
		if !ok {
			t.Fatalf("%s has no %s job", tc.file, tc.job)
		}
		found := false
		for _, s := range job.Steps {
			if !strings.Contains(s.Uses, "actions/checkout") {
				continue
			}
			found = true
			if fmt.Sprint(s.With["fetch-depth"]) != "0" {
				t.Errorf("%s › %s: checkout fetch-depth = %v, want 0", tc.file, tc.job, s.With["fetch-depth"])
			}
			if fmt.Sprint(s.With["fetch-tags"]) != "true" {
				t.Errorf("%s › %s: checkout fetch-tags = %v, want true: the proto binding resolves local release tags", tc.file, tc.job, s.With["fetch-tags"])
			}
		}
		if !found {
			t.Errorf("%s › %s: has no checkout", tc.file, tc.job)
		}
	}
}

func TestProofWorkflow_FastReadsProtoBasesFromBase(t *testing.T) {
	root := testRepoRoot(t)
	doc := readWorkflowT(t, root, "proof.yml")
	base, ok := doc.Jobs["base"]
	if !ok {
		t.Fatal("proof.yml has no base job")
	}
	if v := base.Outputs["proto_bases"]; !strings.Contains(v, "steps.proto-bases.outputs.proto_bases") {
		t.Errorf("base job output proto_bases = %q", v)
	}
	tagsStep, basesStep := -1, -1
	for i, s := range base.Steps {
		if s.ID == "proto-tags" {
			tagsStep = i
		}
		if s.ID == "proto-bases" {
			basesStep = i
		}
	}
	if tagsStep < 0 || basesStep < 0 {
		t.Fatal("proof.yml base job has no proto-tags/proto-bases steps")
	}
	// The base checkout must hold every commit and every tag: the tag listing
	// is derived from the local checkout, never from a token-bearing step.
	baseCheckout := false
	for _, s := range base.Steps {
		if strings.Contains(s.Uses, "actions/checkout") {
			baseCheckout = true
			if fmt.Sprint(s.With["fetch-depth"]) != "0" || fmt.Sprint(s.With["fetch-tags"]) != "true" {
				t.Errorf("base checkout with = %v, want fetch-depth 0 and fetch-tags true", s.With)
			}
		}
	}
	if !baseCheckout {
		t.Fatal("proof.yml base job has no checkout")
	}
	// No base-job step may carry a token, git header config, or secret: the
	// candidate-built proofrun runs with no token and makes no network call.
	for i, s := range base.Steps {
		text := s.Run + "\n" + fmt.Sprint(s.Env)
		for _, needle := range []string{"GH_TOKEN", "github.token", "GIT_CONFIG", "extraheader", "secrets."} {
			if strings.Contains(text, needle) {
				t.Errorf("base step %d (%s) carries %s: the tag listing is local and token-free", i, s.Name, needle)
			}
		}
	}
	tagsS := base.Steps[tagsStep]
	tagsRun := tagsS.Run
	basesS := base.Steps[basesStep]
	basesRun := basesS.Run
	wantIf := "(inputs.tier || 'full') == 'full' || (inputs.tier || 'full') == 'release'"
	for _, step := range []string{tagsS.If, basesS.If} {
		if !strings.Contains(step, wantIf) {
			t.Errorf("proto tag/base step if = %q, want only full and release tiers (not nightly or GPU-host)", step)
		}
		if strings.Contains(step, "gpu") || strings.Contains(step, "nightly") {
			t.Errorf("proto tag/base step runs on a tier without the proto gate: if = %q", step)
		}
	}
	if !strings.Contains(tagsRun, "git show-ref --tags -d") {
		t.Errorf("proto-tags step does not list local tags with git show-ref: %s", tagsRun)
	}
	if !strings.Contains(tagsRun, "awk") || !strings.Contains(tagsRun, `refs\/tags`) {
		t.Errorf("proto-tags step does not sanitize the local tag listing: %s", tagsRun)
	}
	for _, needle := range []string{"ls-remote", "git fetch", "curl", "wget", "GIT_CONFIG",
		"GH_TOKEN", "github.token", "extraheader", "go build -o", `"$RUNNER_TEMP/proofrun"`} {
		if strings.Contains(tagsRun, needle) {
			t.Errorf("proto-tags step uses %q: it must derive tags only from the checkout", needle)
		}
	}
	if !strings.Contains(basesRun, "go build") || !strings.Contains(basesRun, "proto-bases -at") || !strings.Contains(basesRun, "-tags") {
		t.Errorf("proto-bases step does not build and run proofrun against the pre-fetched local tags: %s", basesRun)
	}
	if basesS.Env != nil {
		for k := range basesS.Env {
			if strings.Contains(k, "TOKEN") || strings.Contains(k, "GIT_CONFIG") {
				t.Errorf("proto-bases step exposes %s to candidate-built proofrun", k)
			}
		}
	}
	for n, line := range strings.Split(basesRun, "\n") {
		if strings.Contains(line, "GH_TOKEN") || strings.Contains(line, "GIT_CONFIG") || strings.Contains(line, "extraheader") || strings.Contains(line, "git ls-remote") || strings.Contains(line, "curl") {
			t.Errorf("proto-bases line %d carries a token or a network command: %s", n+1, line)
		}
		if strings.Contains(line, `"$RUNNER_TEMP/proofrun" proto-bases`) && !strings.Contains(line, "-tags") {
			t.Errorf("proofrun line %d does not consume the pre-fetched tags: %s", n+1, line)
		}
	}
	for _, jobName := range []string{"plan", "fast"} {
		job := doc.Jobs[jobName]
		seenEnv := false
		for _, s := range job.Steps {
			if s.Env == nil {
				continue
			}
			if anyString(s.Env["PROTO_BASES"]) == "${{ needs.base.outputs.proto_bases }}" {
				seenEnv = true
			}
		}
		if !seenEnv {
			t.Errorf("%s job does not read PROTO_BASES from needs.base", jobName)
		}
	}
	fast := doc.Jobs["fast"]
	download, fastStep := -1, -1
	for i, s := range fast.Steps {
		if strings.Contains(s.Run, "tools-buf.sh download") {
			download = i
		}
		if s.ID == "fast" {
			fastStep = i
		}
	}
	if download < 0 || fastStep < 0 || download > fastStep {
		t.Errorf("fast job: buf download step (%d) must run before proof step (%d)", download, fastStep)
	}
	// ci proto and release validate run the check too.
	ci := readWorkflowT(t, root, "ci.yml")
	if _, ok := ci.Jobs["proto"]; !ok {
		t.Error("ci.yml has no proto job")
	}
	rel := readWorkflowT(t, root, "release.yml")
	found := false
	for _, s := range rel.Jobs["validate"].Steps {
		if strings.Contains(s.Run, "make proto-breaking") {
			found = true
		}
	}
	if !found {
		t.Error("release.yml validate does not run proto-breaking")
	}
}

// TestCodeowners_CoversProtoGateCoordinatedFiles: the proto gate relies on
// these coordinated files being code-owned (design E119-D3), so each must
// name an owner in .github/CODEOWNERS.
func TestCodeowners_CoversProtoGateCoordinatedFiles(t *testing.T) {
	root := testRepoRoot(t)
	b, err := os.ReadFile(filepath.Join(root, ".github", "CODEOWNERS"))
	if err != nil {
		t.Fatal(err)
	}
	owners := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			owners[fields[0]] = strings.Join(fields[1:], " ")
		}
	}
	for _, path := range []string{
		"/scripts/proto-removals.txt",
		"/scripts/orker-rpcs.txt",
		"/scripts/engine-served-rpcs.txt",
		"/scripts/transport-errors.txt",
		"/scripts/tools-buf.sh",
		"/buf.yaml",
		"/buf.gen.yaml",
		"/tools/",
		"/Makefile",
		"/.github/",
		"/test/tools/proofrun/",
	} {
		if owners[path] == "" {
			t.Errorf(".github/CODEOWNERS has no owner for %s", path)
		}
	}
}

// TestProofWorkflow_MergeRechecksFreshProtoBases: the CI merge job computes a
// fresh base set from its full-history, all-tags checkout with no token and
// passes it to proofrun merge, so a release tag published during the proof
// cannot pass a stale proof.
func TestProofWorkflow_MergeRechecksFreshProtoBases(t *testing.T) {
	doc := readWorkflowT(t, testRepoRoot(t), "proof.yml")
	job := doc.Jobs["proof"]
	baseStep, mergeStep := -1, -1
	for i, s := range job.Steps {
		if s.Name == "proto base set for merge" {
			baseStep = i
		}
		if s.Name == "merge" {
			mergeStep = i
		}
	}
	if baseStep < 0 || mergeStep < 0 {
		t.Fatal("proof job has no merge-time proto base step or merge step")
	}
	s := job.Steps[baseStep]
	if !strings.Contains(s.If, "(inputs.tier || 'full') == 'full'") || !strings.Contains(s.If, "(inputs.tier || 'full') == 'release'") || strings.Contains(s.If, "nightly") || strings.Contains(s.If, "gpu") {
		t.Errorf("merge proto base step if = %q, want only full and release tiers", s.If)
	}
	for _, want := range []string{"git show-ref --tags -d", "awk", "proto-bases -at", "-tags", "$RUNNER_TEMP/ci/proto-bases-merge.json"} {
		if !strings.Contains(s.Run, want) {
			t.Errorf("merge proto base step does not have %q: %s", want, s.Run)
		}
	}
	for _, bad := range []string{"GH_TOKEN", "github.token", "GIT_CONFIG", "extraheader", "secrets.", "ls-remote", "git fetch", "curl", "wget"} {
		if strings.Contains(s.Run, bad) || strings.Contains(fmt.Sprint(s.Env), bad) {
			t.Errorf("merge proto base step contains %q: it must derive tags locally with no token", bad)
		}
	}
	mergeRun := job.Steps[mergeStep].Run
	for _, want := range []string{`case "$TIER" in`, "full | release)", `-proto-bases "$RUNNER_TEMP/ci/proto-bases-merge.json"`} {
		if !strings.Contains(mergeRun, want) {
			t.Errorf("merge step does not pass the fresh base set (%q): %s", want, mergeRun)
		}
	}
}

// TestProofWorkflow_CancelSkipsForkPullRequests: the cancel job alone holds
// actions: write; it checks out nothing and must not run for a fork pull
// request (whose token is read-only), while same-repository pull requests and
// trusted refs keep the cancel path.
func TestProofWorkflow_CancelSkipsForkPullRequests(t *testing.T) {
	doc := readWorkflowT(t, testRepoRoot(t), "proof.yml")
	cancel, ok := doc.Jobs["cancel"]
	if !ok {
		t.Fatal("proof.yml has no cancel job")
	}
	if !strings.Contains(cancel.If, "github.event.pull_request.head.repo.full_name == github.repository") {
		t.Errorf("cancel job does not skip fork pull requests: if = %q", cancel.If)
	}
	for _, s := range cancel.Steps {
		if strings.Contains(s.Uses, "actions/checkout") {
			t.Errorf("cancel job checks out repository code: %+v", s)
		}
	}
}

func TestProofSh_LocalPlanRecordsProtoBasesBeforeAnyGate(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(testRepoRoot(t), "scripts", "proof.sh"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	idx := func(s string) int { return strings.Index(doc, s) }
	prereq := idx(`if runs proto; then`)
	if prereq < 0 {
		t.Fatal("proof.sh has no runs proto prerequisite block")
	}
	if !(idx(`proto-bases -at "$rev"`) > prereq && idx(`proto-bases -at "$rev"`) < idx("# ---- what dead proofs left")) {
		t.Error("proto-bases is not run in the prerequisite block before cleanup and any gate")
	}
	if idx(`scripts/tools-buf.sh" download`) > idx("# ---- what dead proofs left") {
		t.Error("tools-buf.sh download is not in the prerequisite block")
	}
	if !(idx(`cp "$PROTO_BASES" "$DIR/proto-bases.json"`) > 0 && idx(`cp "$PROTO_BASES" "$DIR/proto-bases.json"`) < strings.LastIndex(doc, `rm -rf "$PR_TMP"`)) {
		t.Error("proto-bases.json is not copied into the proof directory before PR_TMP is removed")
	}
	if !strings.Contains(doc, `-proto-bases "$DIR/proto-bases.json"`) {
		t.Error("the local integration plan is not given -proto-bases")
	}
	lint, proto, build := idx("step lint lint.log make lint"), idx(`step proto proto.log`), idx("step build build.log go build")
	if !(lint >= 0 && proto > lint && proto < build) {
		t.Errorf("proto gate order: lint %d, proto %d, build %d (want lint, proto, build)", lint, proto, build)
	}
}

func TestProofSh_ProtoPrerequisitesOnlyForTiersWithTheProtoGate(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(testRepoRoot(t), "scripts", "proof.sh"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	if !strings.Contains(doc, "for g in lint proto build unit") {
		t.Error("full proof's default RUN does not include proto")
	}
	ni := idxOr(t, doc, "if [ \"$TIER\" = nightly ]; then", "nightly")
	gi := idxOr(t, doc, "if [ \"$TIER\" = gpu ]; then", "gpu")
	if gi < ni {
		t.Fatal("gpu block precedes nightly block")
	}
	nightly, gpu := doc[ni:gi], doc[gi:gi+400]
	if strings.Contains(nightly, "RUN[proto]") || strings.Contains(gpu, "RUN[proto]") {
		t.Error("nightly or GPU tier enables the proto gate")
	}
	prereq := idxOr(t, doc, `if runs proto; then`, "prereq")
	if !strings.Contains(doc[prereq:], "proto-bases") {
		t.Error("proto prerequisites are not guarded by runs proto")
	}
	proofPart, err := os.ReadFile(filepath.Join(testRepoRoot(t), "scripts", "proof-part.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(proofPart), "part_run proto proto.log") {
		t.Error("proof-part fast part does not run and record the proto gate")
	}
	if !strings.Contains(string(proofPart), "part_run proto proto.log env PROOF_PROTO_SHA256_OUT=") {
		t.Error("proof-part proto gate does not record the checked-set sha256")
	}
}

func idxOr(t *testing.T, s, sub, name string) int {
	t.Helper()
	i := strings.Index(s, sub)
	if i < 0 {
		t.Fatalf("%s not found", name)
	}
	return i
}

func TestProofPart_BufBuildFailureIsARecordedProtoGateFailure(t *testing.T) {
	root := newTestRoot(t, "", "", "/orkstack.v1.A/B", "/orkstack.v1.A/B")
	script := filepath.Join(t.TempDir(), "tools-buf.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho 'tools/buf build failed: tree fault' >&2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	bases := filepath.Join(t.TempDir(), "bases.json")
	writeFileT(t, bases, `{"at":"`+strings.Repeat("a", 40)+`","bases":[{"tag":"v0.4.0","commit":"`+strings.Repeat("b", 40)+`"}]}`)
	o := protoCheckOptions{
		Root: root, BasesFile: bases, ToolsBufScript: script,
		RemovalsFile: filepath.Join(root, "scripts", "proto-removals.txt"),
		Changelog:    filepath.Join(root, "CHANGELOG.md"),
		OrkerRPCs:    filepath.Join(root, "scripts", "orker-rpcs.txt"),
		EngineServed: filepath.Join(root, "scripts", "engine-served-rpcs.txt"),
	}
	code := runProtoCheck(o)
	if code == 0 {
		t.Errorf("a tools/buf build failure returned 0; the proto gate would record a pass")
	}
	proofPart, _ := os.ReadFile(filepath.Join(testRepoRoot(t), "scripts", "proof-part.sh"))
	if !strings.Contains(string(proofPart), "part_run proto proto.log") {
		t.Error("proof-part does not run proto through part_run, so a build failure is not recorded as a gate failure")
	}
}

func TestLint_NoSA1019IgnoreInOrkerCode(t *testing.T) {
	root := testRepoRoot(t)
	dirs := []string{filepath.Join(root, "internal", "orker"), filepath.Join(root, "cmd", "orker")}
	// No staticcheck.conf in those directories, their descendants, or an
	// ancestor up to the module root.
	for _, base := range []string{root, filepath.Join(root, "internal"), filepath.Join(root, "cmd")} {
		if _, err := os.Stat(filepath.Join(base, "staticcheck.conf")); err == nil {
			t.Errorf("staticcheck.conf found at %s", base)
		}
	}
	for _, dir := range dirs {
		filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "staticcheck.conf" {
					t.Errorf("staticcheck.conf found at %s", p)
				}
				return nil
			}
			if d.Name() == "staticcheck.conf" {
				t.Errorf("staticcheck.conf found at %s", p)
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			for n, line := range strings.Split(string(b), "\n") {
				re := regexp.MustCompile(`//lint:(?:file-)?ignore\s+([^\s]+)`)
				m := re.FindStringSubmatch(line)
				if m == nil {
					continue
				}
				for _, tok := range strings.Split(m[1], ",") {
					tok = strings.TrimSpace(tok)
					bad := tok == "*" || tok == "SA1019"
					if !bad {
						if ok, _ := path.Match(tok, "SA1019"); ok {
							bad = true
						}
					}
					if bad {
						t.Errorf("%s:%d: lint ignore names SA1019: %s", p, n+1, strings.TrimSpace(line))
					}
				}
			}
			return nil
		})
	}
}

var _ = sort.Strings
