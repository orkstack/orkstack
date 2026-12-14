package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func okInfo() ciRunInfo {
	return ciRunInfo{Path: ".github/workflows/proof.yml", Repo: "o/r", HeadRepo: "o/r", HeadSHA: "abc123", Tree: "t1", ProofJob: "success"}
}

func okRecord() proofRecord {
	return proofRecord{Commit: "abc123", Tree: "t1", Result: "pass", CI: &ciRecord{RunID: "42", Attempt: 1}}
}

func TestVerifyCIRun(t *testing.T) {
	tests := []struct {
		name     string
		mut      func(*ciRunInfo, *proofRecord)
		onMain   bool
		unlanded bool
		wantErr  string
	}{
		{name: "landed tree", onMain: true},
		{name: "unlanded tree refused", wantErr: "not a tree of develop"},
		{name: "unlanded tree allowed", unlanded: true},
		{name: "other run id", onMain: true, mut: func(_ *ciRunInfo, r *proofRecord) { r.CI.RunID = "7" }, wantErr: "run id"},
		{name: "no ci record", onMain: true, mut: func(_ *ciRunInfo, r *proofRecord) { r.CI = nil }, wantErr: "no CI run"},
		{name: "foreign workflow", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.Path = ".github/workflows/evil.yml" }, wantErr: "workflow"},
		{name: "fork", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.HeadRepo = "x/r" }, wantErr: "repository"},
		{name: "other commit", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.HeadSHA = "def" }, wantErr: "commit"},
		{name: "pull request", onMain: true, mut: func(_ *ciRunInfo, r *proofRecord) { r.CI.Event = "pull_request" }, wantErr: "pull_request"},
		{name: "pull request by GitHub's word", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.Event = "pull_request" }, wantErr: "pull_request"},
		{name: "empty tree", onMain: true, unlanded: true, mut: func(i *ciRunInfo, r *proofRecord) { i.Tree, r.Tree = "", "" }, wantErr: "no tree"},
		{name: "other tree", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.Tree = "t2" }, wantErr: "tree"},
		{name: "proof job failed", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.ProofJob = "failure" }, wantErr: "proof job"},
		{name: "proof job missing", onMain: true, mut: func(i *ciRunInfo, _ *proofRecord) { i.ProofJob = "" }, wantErr: "proof job"},
		{name: "record says fail", onMain: true, mut: func(_ *ciRunInfo, r *proofRecord) { r.Result = "fail" }, wantErr: "result"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info, rec := okInfo(), okRecord()
			if tt.mut != nil {
				tt.mut(&info, &rec)
			}
			err := verifyCIRun(info, "42", rec, tt.onMain, tt.unlanded)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want one naming %q", err, tt.wantErr)
			}
		})
	}
}

func TestParseRunInfo(t *testing.T) {
	run := func(path string) string {
		return `{"path":"` + path + `","head_sha":"abc","head_repository":{"full_name":"o/r"},"repository":{"full_name":"o/r"}}`
	}
	commit := `{"tree":{"sha":"t1"}}`
	jobs := func(name string) string {
		return `{"jobs":[{"name":"fast","conclusion":"success"},{"name":"` + name + `","conclusion":"success"}]}`
	}
	// A called workflow's jobs carry its caller's job name.
	for path, name := range map[string]string{
		".github/workflows/proof.yml":        "proof",
		".github/workflows/nightly.yml":      "nightly / proof",
		".github/workflows/full-main.yml":    "full / proof",
		".github/workflows/full-develop.yml": "full / proof",
		".github/workflows/release.yml":      "gate / proof",
	} {
		got, err := parseRunInfo([]byte(run(path)), []byte(jobs(name)), []byte(commit))
		if err != nil {
			t.Fatal(err)
		}
		want := ciRunInfo{Path: path, Repo: "o/r", HeadRepo: "o/r", HeadSHA: "abc", Tree: "t1", ProofJob: "success"}
		if got != want {
			t.Errorf("%s: got %+v, want %+v", path, got, want)
		}
		if err := verifyCIRun(got, "42", proofRecord{Commit: "abc", Tree: "t1", Result: "pass", CI: &ciRecord{RunID: "42"}}, true, false); err != nil {
			t.Errorf("%s: a real run of it is refused: %v", path, err)
		}
	}
	// The name of another workflow's job is not this workflow's verdict.
	if got, _ := parseRunInfo([]byte(run(".github/workflows/nightly.yml")), []byte(jobs("proof")), []byte(commit)); got.ProofJob != "" {
		t.Errorf("a job named proof in the nightly run is not its proof job: %+v", got)
	}
	for _, bad := range [][3]string{{"{", jobs("proof"), commit}, {run(".github/workflows/proof.yml"), "[", commit}, {"", jobs("proof"), commit}, {run(".github/workflows/proof.yml"), jobs("proof"), "{"}} {
		if _, err := parseRunInfo([]byte(bad[0]), []byte(bad[1]), []byte(bad[2])); err == nil {
			t.Errorf("accepted %q / %q / %q", bad[0], bad[1], bad[2])
		}
	}
	// A proof job listed twice (a reused name) is not a verdict.
	dup := `{"jobs":[{"name":"proof","conclusion":"success"},{"name":"proof","conclusion":"failure"}]}`
	if got, err := parseRunInfo([]byte(run(".github/workflows/proof.yml")), []byte(dup), []byte(commit)); err != nil || got.ProofJob != "" {
		t.Errorf("duplicate proof job: got %+v, %v; want no verdict", got, err)
	}
}

func TestValidRunArgs(t *testing.T) {
	for _, ok := range [][2]string{{"49030238878", "orkstack/orkstack"}, {"1", "a.b/c_d-e"}} {
		if err := validRunArgs(ok[0], ok[1]); err != nil {
			t.Errorf("%v refused: %v", ok, err)
		}
	}
	for _, bad := range [][2]string{{"1/../x", "o/r"}, {"12?x=1", "o/r"}, {"", "o/r"}, {"1", "o/r/extra"}, {"1", "o"}, {"1", "../r"}, {"1", "o/r?x"}} {
		if err := validRunArgs(bad[0], bad[1]); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

func TestMedianSeconds(t *testing.T) {
	for _, tt := range []struct {
		in   []float64
		want float64
	}{
		{[]float64{3}, 3},
		{[]float64{9, 1, 5}, 5},
		{[]float64{1, 2, 10, 20}, 6},
		{[]float64{100, 1, 1}, 1},
	} {
		if got := medianSeconds(tt.in); got != tt.want {
			t.Errorf("median(%v) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

func TestMergeCosts_TakesTheMedianOfEverySourceThatMeasured(t *testing.T) {
	mk := func(name string, s float64) costSource {
		k := testKey{"p", "TestA"}
		return costSource{name: name, measured: []costLine{{"p", "TestA", s}}, listed: map[testKey]bool{k: true}}
	}
	lines, _ := mergeCosts(costs{}, []costSource{mk("a", 100), mk("b", 2), mk("c", 4)})
	if len(lines) != 1 || lines[0].Seconds != 4 {
		t.Fatalf("got %+v, want one row of 4 s (the median, not the newest or the slowest)", lines)
	}
}

func TestMergeUIFiles(t *testing.T) {
	exists := func(f string) bool { return f != "gone.spec.ts" }
	committed := map[string]float64{"a.spec.ts": 10, "kept.spec.ts": 7, "gone.spec.ts": 9}
	older := []uiFileEntry{{File: "a.spec.ts", WallSeconds: 20}, {File: "b.spec.ts", WallSeconds: 30}}
	newer := []uiFileEntry{{File: "a.spec.ts", WallSeconds: 40}}
	got, notes := mergeUIFiles(committed, [][]uiFileEntry{older, newer}, exists)
	want := map[string]float64{"a.spec.ts": 40, "b.spec.ts": 30, "kept.spec.ts": 7}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %v", got, want)
	}
	for _, f := range got {
		if want[f.File] != f.WallSeconds {
			t.Errorf("%s = %v, want %v", f.File, f.WallSeconds, want[f.File])
		}
	}
	if len(notes) != 1 || !strings.Contains(notes[0], "gone.spec.ts") {
		t.Errorf("notes = %v, want one naming gone.spec.ts", notes)
	}
}

func TestUIFilesFrom_ACISourceNeverFallsBackToTheReport(t *testing.T) {
	dir := t.TempDir()
	report := `{"suites":[]}`
	if err := os.WriteFile(filepath.Join(dir, "ui-e2e-report.json"), []byte(report), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ui-e2e-tests.json"), []byte(`{"tests":[]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	files, why := uiFilesFrom(dir, true)
	if len(files) != 0 || !strings.Contains(why, "CI") {
		t.Errorf("got %v, %q; want nothing and a reason naming CI", files, why)
	}
}

func TestWriteFileAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "costs.tsv")
	if err := os.WriteFile(path, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	if err := writeFileAtomic(path, func(w io.Writer) error { _, _ = io.WriteString(w, "half"); return boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the writer's", err)
	}
	if b, _ := os.ReadFile(path); string(b) != "old\n" {
		t.Errorf("a failed write changed the file: %q", b)
	}
	if err := writeFileAtomic(path, func(w io.Writer) error { _, err := io.WriteString(w, "new\n"); return err }); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "new\n" {
		t.Errorf("got %q", b)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("a temp file was left behind: %v", entries)
	}
}

// The integration shard step's limit is written in proof.yml; the plan's
// 70% note reads the same numbers, so the two must agree.
func TestStepLimit_MatchesTheWorkflow(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "..", ".github", "workflows", "proof.yml"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`timeout-minutes: \$\{\{ env\.TIER == 'nightly' && (\d+) \|\| \(env\.TIER == 'release' && (\d+) \|\| (\d+)\) \}\}`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("the integration shard step's timeout expression is not in the form the plan note reads")
	}
	min := func(s string) float64 { n, _ := strconv.Atoi(s); return float64(n) * 60 }
	for tier, want := range map[string]float64{tierNightly: min(m[1]), tierRelease: min(m[2]), tierFull: min(m[3])} {
		if got := integrationStepLimitSeconds(tier); got != want {
			t.Errorf("%s: limit %v s, workflow says %v s", tier, got, want)
		}
	}
}

func TestShardLimitNotes(t *testing.T) {
	shards := []planShard{{Index: 1, EstimatedMakespan: 2700 * 0.7}, {Index: 2, EstimatedMakespan: 2700*0.7 + 1}}
	notes := shardLimitNotes(shards, tierFull)
	if len(notes) != 1 || !strings.Contains(notes[0], "shard 2") {
		t.Errorf("got %v, want one note naming shard 2", notes)
	}
	if got := shardLimitNotes(shards, tierNightly); len(got) != 0 {
		t.Errorf("nightly's limit is longer: got %v", got)
	}
}

// cmdCosts writes nothing unless it can write both files: a refusal after
// the first would leave the two out of step.
func TestCmdCosts_ARefusalLeavesBothFilesAsTheyWere(t *testing.T) {
	src := costSourceDir(t, tierFull, map[string]float64{"TestA": 12}, []string{"TestA"}, false)
	if err := os.WriteFile(filepath.Join(src, "ui-e2e-tests.json"), []byte(`{"tests":[],"files":[{"file":"a.spec.ts","wall_seconds":5}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	costsFile, uiFile := filepath.Join(dir, "costs.tsv"), filepath.Join(dir, "ui.tsv")
	oldCosts := "# header\np\tTestA\t1.00\n"
	badUI := "a.spec.ts\tnot-a-number\n"
	if err := os.WriteFile(costsFile, []byte(oldCosts), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(uiFile, []byte(badUI), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := cmdCosts([]string{"-from", src, "-costs-out", costsFile, "-ui-costs-out", uiFile}); code == 0 {
		t.Fatal("a malformed committed UI file was accepted")
	}
	if b, _ := os.ReadFile(costsFile); string(b) != oldCosts {
		t.Errorf("the costs file changed although the refresh was refused: %q", b)
	}
	if b, _ := os.ReadFile(uiFile); string(b) != badUI {
		t.Errorf("the UI file changed: %q", b)
	}
}

func TestCmdCosts_ACIProofNeedsItsRunId(t *testing.T) {
	src := costSourceDir(t, tierFull, map[string]float64{"TestA": 12}, []string{"TestA"}, false)
	rec := `{"tier":"full","name":"pr-ci-9","commit":"abc","tree":"t","result":"pass","ci":{"run_id":"9","run_attempt":1}}`
	if err := os.WriteFile(filepath.Join(src, "proof.json"), []byte(rec), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if code := cmdCosts([]string{"-from", src, "-costs-out", filepath.Join(dir, "c.tsv"), "-ui-costs-out", filepath.Join(dir, "u.tsv")}); code == 0 {
		t.Error("a CI proof was read with no run id for GitHub to confirm")
	}
	if _, err := os.Stat(filepath.Join(dir, "c.tsv")); err == nil {
		t.Error("a file was written")
	}
}

// A directory with its parts beside it is GitHub's, whatever its proof.json
// says about itself.
func TestReadCostSource_PartsMeanACIProof(t *testing.T) {
	src := costSourceDir(t, tierFull, map[string]float64{"TestA": 1}, []string{"TestA"}, false)
	if err := os.Mkdir(filepath.Join(src, "parts"), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := readCostSource(src)
	if err != nil {
		t.Fatal(err)
	}
	if !got.ci {
		t.Error("a directory with parts/ was read as a local proof")
	}
}

// TestTreeOnDevelop: a cost source's tree must be on origin/develop's
// first-parent line. The repository's origin/main holds a release tree that
// develop never held, so a check that reads origin/main instead accepts it.
func TestTreeOnDevelop(t *testing.T) {
	r := newBaseRefRepo(t)
	// origin/main moves to a release commit off develop's line: a picked one.
	r.git("update-ref", "refs/remotes/origin/main", r.c["p1"])
	t.Chdir(r.dir)
	for _, tt := range []struct {
		name, commit string
		want         bool
	}{
		{"develop's tip", "c3", true},
		{"an earlier commit of develop's first-parent line", "c1", true},
		{"a commit only on develop's merged side", "s1", false},
		{"a release on main that develop never held", "p1", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := treeOnDevelop(r.git("rev-parse", r.c[tt.commit]+"^{tree}"))
			if err != nil || got != tt.want {
				t.Fatalf("treeOnDevelop = %v, %v; want %v", got, err, tt.want)
			}
		})
	}
	r.git("update-ref", "-d", "refs/remotes/origin/develop")
	if _, err := treeOnDevelop("x"); err == nil || !strings.Contains(err.Error(), "origin/develop") {
		t.Fatalf("with no origin/develop: err = %v, want one naming origin/develop", err)
	}
}
