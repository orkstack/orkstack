package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

const mPkg = "example.com/m"

type mergeFixture struct {
	t                   *testing.T
	dir                 string
	parts               string
	jobsDir             string
	out                 string
	planPath            string
	uiPlanPath          string
	plan                *integrationPlan
	planSHA             string
	uiPlan              uiPlan
	protoBases          *protoBasesFile
	protoBasesPath      string
	omitFreshProtoBases bool
	// tree and base are what every part records it measured: the plan's
	// own unless a test proves a real tree.
	tree, base string
}

// emptySHA is what fileSHA256 gives an absent or empty list.
var emptySHA = bytesSHA256(nil)

// mListing is the fixture package's listing hash, as a binary records it.
var mListing = sha256String("TestA\nTestB")

func fullGateRecords() []gateRecord {
	var g []gateRecord
	for _, name := range fullGates {
		rec := gateRecord{Gate: name, Result: "pass"}
		if name == "proto" {
			rec.ProtoBasesSHA256 = testProtoHash(testProtoBases())
		}
		g = append(g, rec)
	}
	return g
}

func unitLedger() ledger {
	return ledger{Suite: "unit", Tests: []entry{{Package: mPkg, Test: "TestUnit", Outcome: outcomePass, Seconds: 1}}, Problems: []string{}}
}

// raceLedger is the race gate's ledger of the fixture package: the unit
// ledger's one test, run under the detector.
func raceLedger() ledger {
	return ledger{Suite: suiteRace, Tests: []entry{{Package: mPkg, Test: "TestUnit", Outcome: outcomePass, Seconds: 1}}, Problems: []string{}}
}

// raceRepeatLedger and fuzzLedger are the nightly tier's two extra lanes.
func raceRepeatLedger() ledger {
	return ledger{Suite: suiteRaceRepeat, Tests: []entry{{Package: mPkg, Test: "TestUnit", Outcome: outcomePass, Seconds: 3}}, Problems: []string{}}
}

func fuzzLedger() ledger {
	return ledger{Suite: suiteFuzz, Tests: []entry{{Package: mPkg, Test: "FuzzUnit", Job: suiteFuzz, Outcome: outcomePass, Seconds: 120}}, Problems: []string{}}
}

// nightlyGateRecords is what a nightly part records: the integration gate and
// the two lanes the nightly tier adds to it.
func nightlyGateRecords() []gateRecord {
	return []gateRecord{{Gate: "integration", Result: "pass"}, {Gate: suiteRaceRepeat, Result: "pass"}, {Gate: suiteFuzz, Result: "pass"}}
}

func uiPlanFixture() uiPlan {
	p := uiPlan{Format: 1}
	p.Tests = []uiPlanTest{{File: "a.spec.ts", Title: "t", Project: "chromium"}}
	p.Files = []uiPlanFile{{File: "a.spec.ts", Tests: 1, Shard: 1}}
	p.Shards = []uiShard{{Index: 1, Files: []string{"a.spec.ts"}}}
	return p
}

func uiLedgerFixture() uiLedger {
	return uiLedger{
		Suite: "ui-e2e", Listed: 1, Pass: 1, GuardRetryCeiling: 3,
		Tests: []uiEntry{{File: "a.spec.ts", Title: "t", Project: "chromium", Outcome: outcomePass, Seconds: 10}},
		Files: []uiFileEntry{{File: "a.spec.ts", Shard: 1, Tests: 1, Seconds: 10, WallSeconds: 10}},
	}
}

func newMergeFixture(t *testing.T, tier string, ci bool) *mergeFixture {
	t.Helper()
	dir := t.TempDir()
	f := &mergeFixture{t: t, dir: dir, parts: filepath.Join(dir, "parts"), out: filepath.Join(dir, "out"), tree: "tree1", base: "base1"}
	f.plan = &integrationPlan{
		Format: planFormat, Tree: "tree1", Commit: "c1", Tier: tier, ProofID: "pr-ci-1",
		BaseRef: integrationBranch, BaseCommit: "base1",
		Expected: []testRef{{mPkg, "TestA"}, {mPkg, "TestB"}},
		Jobs: []job{
			{ID: "m-001", Package: mPkg, Tests: []string{"TestA"}, Cost: 10, Shard: 1, TimeoutSeconds: 600},
			{ID: "m-002", Package: mPkg, Tests: []string{"TestB"}, Cost: 10, Shard: 2, TimeoutSeconds: 600},
		},
		Shards: []planShard{{Index: 1, Jobs: []string{"m-001"}}, {Index: 2, Jobs: []string{"m-002"}}},
		Packages: []planPackage{{ImportPath: mPkg, Dir: ".", Binary: "m.test", Listed: []string{"TestA", "TestB"},
			ListingSHA256: mListing, BinarySHA256: "planbin"}},
		Nightly:   nightlyRef{Mode: tierNightlyMode[tier], SHA256: emptySHA, BaseSHA256: emptySHA},
		Complete:  true,
		CheckedOn: "2026-10-21",
		// Every anchor is pinned, as writePlan pins it: the lists are absent
		// in the fixture, which hashes as empty.
		AllowedSkips: fileRef{File: "", SHA256: emptySHA},
		Quarantine:   quarantineRef{File: filepath.Join(dir, "quarantine.txt"), SHA256: emptySHA, BaseSHA256: emptySHA},
	}
	uiShards := 1
	if tier == tierNightly {
		// A nightly proof runs a UI part only for a listed spec file.
		uiShards = 0
	}
	f.plan.PartsExpected = partsExpected(tier, !ci, 2, uiShards)
	f.protoBases = testProtoBases()
	if tier == tierFull || tier == tierRelease {
		f.plan.ProtoBases = f.protoBases
	}
	f.protoBasesPath = filepath.Join(dir, "proto-bases-fresh.json")
	f.planPath = filepath.Join(dir, "integration-plan.json")
	f.uiPlanPath = filepath.Join(dir, "ui-plan.json")
	f.uiPlan = uiPlanFixture()
	f.save()
	must.OK(t, os.MkdirAll(f.parts, 0o755))
	return f
}

// save writes the plans; parts written after it carry the plan's hash.
func (f *mergeFixture) save() {
	f.t.Helper()
	must.OK(f.t, writeJSON(f.planPath, f.plan))
	f.planSHA, _ = fieldSHA256(f.planPath)
	must.OK(f.t, writeJSON(f.uiPlanPath, f.uiPlan))
	if (f.plan.Tier == tierFull || f.plan.Tier == tierRelease) && f.plan.ProtoBases != nil && f.protoBasesPath != "" {
		must.OK(f.t, writeJSON(f.protoBasesPath, f.plan.ProtoBases))
	}
}

// writeFile writes a file beside the plan (the plan artifact's directory).
func (f *mergeFixture) writeFile(name, text string) string {
	f.t.Helper()
	p := filepath.Join(f.dir, name)
	must.OK(f.t, os.WriteFile(p, []byte(text), 0o644))
	return p
}

// mBinaries is what a part that ran the fixture package records.
func mBinaries() map[string]binaryRecord {
	return map[string]binaryRecord{mPkg: {SHA256: "planbin", ListingSHA256: mListing}}
}

func (f *mergeFixture) basePart(part string) partRecord {
	r := partRecord{
		Part: part, Attempt: 1, Tier: f.plan.Tier, Tree: f.tree, TreeEnd: f.tree,
		CleanStart: true, CleanEnd: true, BaseRef: integrationBranch, BaseCommit: f.base,
		ImageTag: f.plan.ProofID, ImageTagOwn: true, PlanSHA256: f.planSHA,
		UIPlanSHA256: sha256File(f.uiPlanPath),
		Runner:       runnerRecord{OS: "linux", CPUs: 16},
	}
	if isStackPart(part) {
		r.Temporal.Mode = "own"
	}
	if partUsesImages(part) {
		r.Images = map[string]string{"activity-shell": "sha256:aaa"}
	}
	return r
}

func (f *mergeFixture) writePart(rec partRecord, files map[string]any) {
	f.t.Helper()
	dir := filepath.Join(f.parts, strings.NewReplacer(":", "-").Replace(rec.Part)+"-a"+itoa(rec.Attempt))
	must.OK(f.t, os.MkdirAll(dir, 0o755))
	must.OK(f.t, writeJSON(filepath.Join(dir, "part.json"), rec))
	for name, v := range files {
		must.OK(f.t, writeJSON(filepath.Join(dir, name), v))
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// passingIntegration is the integration ledger of a local part that ran the
// fixture package's two tests and passed both.
func passingIntegration() ledger {
	return ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), passEntry("TestB")}}
}

// writePassingShards writes the two integration shards of a CI proof, each
// passing the one fixture test the plan gives it.
func (f *mergeFixture) writePassingShards() {
	f.t.Helper()
	f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
}

func (f *mergeFixture) writeLocal(integration ledger) {
	f.t.Helper()
	if integration.Binaries == nil {
		integration.Binaries = mBinaries()
	}
	rec := f.basePart("local")
	rec.Gates = f.withProtoHash(fullGateRecords())
	rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(rec, map[string]any{
		"integration-tests.json": integration,
		"unit-tests.json":        unitLedger(),
		"race-tests.json":        raceLedger(),
		"ui-e2e-tests.json":      uiLedgerFixture(),
	})
}

// fastGateRecords is what scripts/proof-part.sh's fast part records: every
// fast gate of the full proof, passing.
func fastGateRecords() []gateRecord {
	var g []gateRecord
	for _, name := range []string{"lint", "proto", "build", "unit", "vet-integration", "ui-check", "ui-unit", "alerts"} {
		rec := gateRecord{Gate: name, Result: "pass"}
		if name == "proto" {
			rec.ProtoBasesSHA256 = testProtoHash(testProtoBases())
		}
		g = append(g, rec)
	}
	return g
}

// raceGateRecords is what the CI race part records: the race gate alone.
func raceGateRecords() []gateRecord { return []gateRecord{{Gate: suiteRace, Result: "pass"}} }

// writeRace writes the CI race part with the gates and ledger it recorded.
func (f *mergeFixture) writeRace(gates []gateRecord, l ledger) {
	f.t.Helper()
	race := f.basePart("race")
	race.Gates = gates
	f.writePart(race, map[string]any{"race-tests.json": l})
}

// withProtoHash rewrites the proto gate's checked-set hash from the fixture's
// recorded proto base set, so a test's custom bases match its gates.
func (f *mergeFixture) withProtoHash(gates []gateRecord) []gateRecord {
	out := append([]gateRecord{}, gates...)
	if f.protoBases == nil {
		return out
	}
	h := testProtoHash(f.protoBases)
	for i := range out {
		if out[i].Gate == "proto" {
			out[i].ProtoBasesSHA256 = h
		}
	}
	return out
}

// writeFast writes the CI fast part with the gates it recorded.
func (f *mergeFixture) writeFast(gates []gateRecord) {
	f.t.Helper()
	fast := f.basePart("fast")
	fast.Gates = f.withProtoHash(gates)
	f.writePart(fast, map[string]any{"unit-tests.json": unitLedger()})
}

func (f *mergeFixture) writeCI() {
	f.t.Helper()
	plan := f.basePart("plan")
	f.writePart(plan, nil)
	build := f.basePart("build")
	build.Gates = []gateRecord{{Gate: "images", Result: "pass"}}
	build.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(build, nil)
	f.writeFast(fastGateRecords())
	f.writeRace(raceGateRecords(), raceLedger())
	ui := f.basePart("ui-e2e:1")
	ui.Gates = []gateRecord{{Gate: "ui-e2e", Result: "pass"}}
	ui.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(ui, map[string]any{"ui-e2e-tests.json": uiLedgerFixture()})
	for _, a := range fixtureActivities {
		fix := f.basePart("activity-fixture:" + a)
		fix.Gates = []gateRecord{{Gate: "activity-fixture", Result: "pass"}}
		fix.Images = map[string]string{"activity-shell": "sha256:aaa"}
		f.writePart(fix, nil)
	}
	obs := f.basePart("observability")
	obs.Gates = []gateRecord{{Gate: "observability", Result: "pass"}}
	obs.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(obs, nil)
}

func (f *mergeFixture) writeShard(n int, tests []entry, problems []string, attempt int) {
	f.t.Helper()
	rec := f.basePart("integration:" + itoa(n))
	rec.Attempt = attempt
	rec.Gates = []gateRecord{{Gate: "integration", Result: "pass"}}
	rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(rec, map[string]any{"integration-tests.json": ledger{Suite: "integration", Tests: tests, Problems: problems, Binaries: mBinaries()}})
}

func (f *mergeFixture) writeAttemptEvents(dirName string, lines ...string) {
	f.t.Helper()
	dir := filepath.Join(f.parts, dirName)
	must.OK(f.t, os.MkdirAll(dir, 0o755))
	must.OK(f.t, os.WriteFile(filepath.Join(dir, "integration.events.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644))
}

func (f *mergeFixture) writeJobs(attempt int, jobs ...githubJob) {
	f.t.Helper()
	if f.jobsDir == "" {
		f.jobsDir = filepath.Join(f.dir, "jobs")
	}
	must.OK(f.t, os.MkdirAll(f.jobsDir, 0o755))
	must.OK(f.t, writeJSON(filepath.Join(f.jobsDir, "attempt-"+itoa(attempt)+".json"), githubAttempt{Attempt: attempt, Jobs: jobs}))
}

func (f *mergeFixture) merge(extra ...string) (proofRecord, int) {
	f.t.Helper()
	quiet(f.t)
	args := []string{"-plan", f.planPath, "-parts", f.parts, "-out", f.out, "-name", "test"}
	if f.plan.Tier != tierNightly {
		args = append(args, "-ui-plan", f.uiPlanPath)
	}
	if f.jobsDir != "" {
		args = append(args, "-jobs", f.jobsDir)
	}
	if (f.plan.Tier == tierFull || f.plan.Tier == tierRelease) && !f.omitFreshProtoBases && f.protoBasesPath != "" {
		args = append(args, "-proto-bases", f.protoBasesPath)
	}
	args = append(args, extra...)
	code := cmdMerge(args)
	var r proofRecord
	must.OK(f.t, readJSON(filepath.Join(f.out, "proof.json"), &r))
	return r, code
}

func passEntry(test string) entry {
	return entry{Package: mPkg, Test: test, Outcome: outcomePass, Seconds: 1}
}

func TestMerge_ALocalProofPasses(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.writeLocal(passingIntegration())
	r, code := f.merge()
	if code != 0 || r.Result != "pass" || !r.MergeEligible {
		t.Fatalf("code %d, result %s eligible %v: %v", code, r.Result, r.MergeEligible, r.Ineligible)
	}
	b, _ := os.ReadFile(filepath.Join(f.out, "README.md"))
	if !strings.HasSuffix(string(b), "Result: **PASS**\n") {
		t.Errorf("README does not close with the full tier's result line:\n%s", b)
	}
}

// The alerts gate is one of the merge gate's required fast gates, wherever the
// proof ran it: a full or release proof whose gates lack a passing alerts gate
// is refused, with a reason that names the gate.
func TestMerge_AProofWithoutAPassingAlertsGateIsRefused(t *testing.T) {
	for _, c := range []struct {
		name   string
		gates  func() []gateRecord
		reason string
		result string
	}{
		{"missing", func() []gateRecord { return withoutGate(fullGateRecords(), "alerts") }, "gate alerts did not run", "fail"},
		{"failed", func() []gateRecord {
			g := fullGateRecords()
			setGate(g, "alerts", "fail")
			return g
		}, "gate alerts failed", "fail"},
		{"stopped", func() []gateRecord {
			g := fullGateRecords()
			for i := range g {
				if g[i].Gate == "alerts" {
					g[i] = gateRecord{Gate: "alerts", Result: gateNotStarted, Log: "-", Command: "not started: unit failed"}
				}
			}
			return g
		}, "gate alerts was not started: not started: unit failed", "fail"},
	} {
		t.Run("local "+c.name, func(t *testing.T) {
			f := newMergeFixture(t, tierFull, false)
			f.writeLocalWith(func(r *partRecord) { r.Gates = c.gates() },
				passingIntegration())
			r, code := f.merge()
			if code != 1 || r.Result != c.result || r.MergeEligible {
				t.Fatalf("code %d, result %s, eligible %v: a proof without a passing alerts gate must not be merge-eligible", code, r.Result, r.MergeEligible)
			}
			if !strings.Contains(joined(r), c.reason) {
				t.Errorf("ineligible = %v, want a reason containing %q", r.Ineligible, c.reason)
			}
		})
	}
	// A sharded proof: the fast part carries the alerts gate.
	for _, c := range []struct {
		name   string
		gates  []gateRecord
		reason string
	}{
		{"CI missing", withoutGate(fastGateRecords(), "alerts"), "gate alerts did not run"},
		{"CI failed", func() []gateRecord { g := fastGateRecords(); setGate(g, "alerts", "fail"); return g }(), "gate alerts failed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newMergeFixture(t, tierFull, true)
			f.writeCI()
			f.writeFast(c.gates)
			f.writePassingShards()
			r, code := f.merge()
			if code != 1 || r.Result != "fail" || r.MergeEligible || !strings.Contains(joined(r), c.reason) {
				t.Errorf("code %d, result %s, eligible %v: %v", code, r.Result, r.MergeEligible, r.Ineligible)
			}
		})
	}
	t.Run("release", func(t *testing.T) {
		f := newMergeFixture(t, tierRelease, false)
		f.plan.Nightly.Mode = nightlyInclude
		f.save()
		f.writeLocalWith(func(r *partRecord) {
			r.Gates = append(withoutGate(fullGateRecords(), "alerts"), gateRecord{Gate: "observability", Result: "pass"})
		}, passingIntegration())
		r, code := f.merge()
		if code != 1 || !strings.Contains(joined(r), "gate alerts did not run") {
			t.Errorf("code %d, result %s: %v", code, r.Result, r.Ineligible)
		}
	})
}

// The nightly tier runs the deferred tests and nothing else: it is not held to
// the alerts gate, and a nightly proof that ran only the integration gate passes.
func TestMerge_ANightlyProofIsNotHeldToTheAlertsGate(t *testing.T) {
	f := newMergeFixture(t, tierNightly, false)
	f.writeLocalWith(func(r *partRecord) { r.Gates = []gateRecord{{Gate: "integration", Result: "pass"}} },
		passingIntegration())
	r, _ := f.merge()
	if strings.Contains(joined(r), "gate alerts") {
		t.Errorf("a nightly proof is held to the alerts gate: %v", r.Ineligible)
	}
}

func TestMerge_ALocalProofIsOnePart(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.writeLocal(passingIntegration())
	r, code := f.merge()
	if code != 0 || len(r.Parts) != 1 || r.Parts[0] != "local" {
		t.Fatalf("exit %d, parts %v: a local proof is exactly one part, local", code, r.Parts)
	}
}

func TestProof_ALocalOnePartProofAndAOneShardCIProofAgree(t *testing.T) {
	local := newMergeFixture(t, tierFull, false)
	local.writeLocal(passingIntegration())
	lp, lcode := local.merge()

	sharded := newMergeFixture(t, tierFull, true)
	sharded.writeCI()
	sharded.writePassingShards()
	sp, scode := sharded.merge()

	if lcode != scode || lp.Result != sp.Result || lp.MergeEligible != sp.MergeEligible {
		t.Fatalf("local exit %d result %s eligible %v; CI exit %d result %s eligible %v",
			lcode, lp.Result, lp.MergeEligible, scode, sp.Result, sp.MergeEligible)
	}
	if !reflect.DeepEqual(lp.Ineligible, sp.Ineligible) {
		t.Errorf("ineligible reasons differ: local %v, CI %v", lp.Ineligible, sp.Ineligible)
	}
	if !reflect.DeepEqual(lp.Ledgers, sp.Ledgers) {
		t.Errorf("ledgers differ: local %v, CI %v", lp.Ledgers, sp.Ledgers)
	}
	strip := func(gates []gateRecord) []gateRecord {
		out := append([]gateRecord{}, gates...)
		for i := range out {
			out[i].Log = ""
		}
		return out
	}
	if !reflect.DeepEqual(strip(lp.Gates), strip(sp.Gates)) {
		t.Errorf("gates differ: local %v, CI %v", lp.Gates, sp.Gates)
	}
}

func TestMerge_AMissingTestFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA")}})
	r, code := f.merge()
	if code != 1 || r.Result != "fail" {
		t.Fatalf("code %d, result %s: a missing test must fail the proof", code, r.Result)
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "TestB has no outcome: no shard reported it") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
	if r.MergeEligible {
		t.Error("a proof with a missing test is merge-eligible")
	}
}

func TestMerge_ATestReportedByTwoShardsFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA"), passEntry("TestB")}, nil, 1)
	f.writeShard(2, []entry{passEntry("TestA")}, nil, 1)
	r, code := f.merge()
	if code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "TestA has outcomes from shards integration:1 and integration:2") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_AMissingPartFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA"), passEntry("TestB")}, nil, 1)
	r, code := f.merge()
	if code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "part integration:2 left no result") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_AllowedSkipsBehave(t *testing.T) {
	allowed := passEntry("TestB")
	allowed.Outcome, allowed.AllowedSkip = outcomeSkip, "opt-in recorder"
	f := newMergeFixture(t, tierFull, false)
	f.pinAllowlist("integration\t" + mPkg + "\tTestB\topt-in recorder\n")
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), allowed}})
	if r, code := f.merge(); code != 0 || !r.MergeEligible {
		t.Fatalf("an allowed skip failed the proof: code %d, %v", code, r.Ineligible)
	}

	// A bare skip is a shard problem, and the merger carries it verbatim.
	f2 := newMergeFixture(t, tierFull, false)
	bare := passEntry("TestB")
	bare.Outcome = outcomeSkip
	f2.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), bare},
		Problems: []string{"example.com/m.TestB skipped (job m-002)"}})
	r, code := f2.merge()
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "local: example.com/m.TestB skipped") {
		t.Fatalf("a bare skip was not carried: code %d, %v", code, r.Ineligible)
	}
}

func TestMerge_ALostRunnerRerunIsRecordedAndEligible(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
	f.writeAttemptEvents("integration-2-a1",
		`{"Action":"run","Package":"example.com/m","Test":"TestB"}`,
		`{"Action":"pass","Package":"example.com/m","Test":"TestB","Elapsed":1}`,
		`{"Action":"run","Package":"example.com/m","Test":"TestC"}`)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 2)
	f.writeJobs(1, githubJob{Name: "integration (2)", Conclusion: "failure", RunnerLost: true,
		Annotations: []string{"The runner has received a shutdown signal"},
		Log:         "proofrun: start example.com/m TestB\nproofrun: outcome pass example.com/m TestB 1.00\nproofrun: start example.com/m TestC\n"})
	r, code := f.merge()
	if code != 0 || r.Result != "pass" || !r.MergeEligible {
		t.Fatalf("code %d, result %s eligible %v: %v", code, r.Result, r.MergeEligible, r.Ineligible)
	}
	if len(r.Reruns) != 1 || r.Reruns[0].Reason != "lost-runner" || r.Reruns[0].Attempt != 2 {
		t.Fatalf("reruns = %+v", r.Reruns)
	}
	if got := strings.Join(r.Reruns[0].LostAttempt.Unfinished, ","); got != "example.com/m.TestC" {
		t.Errorf("unfinished = %q", got)
	}
	if r.Reruns[0].LostAttempt.PassedBeforeLoss != 1 {
		t.Errorf("passed before loss = %d, want 1", r.Reruns[0].LostAttempt.PassedBeforeLoss)
	}
}

func TestMerge_ARerunAfterAResultIsIneligible(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
	f.writeAttemptEvents("integration-2-a1",
		`{"Action":"run","Package":"example.com/m","Test":"TestB"}`,
		`{"Action":"fail","Package":"example.com/m","Test":"TestB","Elapsed":1}`)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 2)
	f.writeJobs(1, githubJob{Name: "integration (2)", Conclusion: "failure"})
	r, code := f.merge()
	if code != 0 || r.Result != "pass" {
		t.Fatalf("code %d, result %s: the second attempt passed", code, r.Result)
	}
	if r.MergeEligible {
		t.Fatal("a proof built from a rerun of a failing test is merge-eligible")
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "part integration:2 was run again (attempt 2) after attempt 1 recorded its result") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
	if len(r.Reruns) != 0 {
		t.Errorf("a rerun after a result was recorded as an allowed rerun: %+v", r.Reruns)
	}
}

func TestMerge_ACancelledAttemptWithAStartedTestIsAResult(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
	f.writeAttemptEvents("integration-2-a1", `{"Action":"run","Package":"example.com/m","Test":"TestB"}`)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 2)
	f.writeJobs(1, githubJob{Name: "integration (2)", Conclusion: "cancelled", Log: "proofrun: start example.com/m TestB\n"})
	r, _ := f.merge()
	if r.MergeEligible {
		t.Fatal("a cancel with a test running is rerun-eligible")
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "was run again") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_AShardOutcomeForADeferredTestFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", nightlyLine("TestB")+"\n")
	f.writeLocal(passingIntegration())
	r, code := f.merge()
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "which the plan deferred") {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

func TestMerge_DeferredTestsAreRecordedNotRun(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", nightlyLine("TestB")+"\n")
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA")}})
	r, code := f.merge()
	if code != 0 || !r.MergeEligible {
		t.Fatalf("code %d, eligible %v: %v", code, r.MergeEligible, r.Ineligible)
	}
	var l ledger
	must.OK(t, readJSON(filepath.Join(f.out, "integration-tests.json"), &l))
	found := false
	for _, e := range l.Tests {
		if e.Test == "TestB" {
			found = true
			if e.Outcome != "deferred" || e.Reason != nightlyLine("TestB") {
				t.Errorf("deferred entry = %+v", e)
			}
		}
	}
	if !found || l.Summary.Deferred != 1 {
		t.Errorf("the deferred test is not in the merged ledger: %+v", l.Summary)
	}
}

// A local run records each deferred test itself, as `deferred` with its list
// entry (run.go, planAndMaybeRun): the merged ledger carries it once, from the
// plan, and the proof stays eligible.
func TestMerge_ALocalLedgerThatRecordsItsDeferredTestsIsEligible(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", nightlyLine("TestB")+"\n")
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{
		passEntry("TestA"),
		{Package: mPkg, Test: "TestB", Outcome: "deferred", Reason: nightlyLine("TestB")},
	}})
	r, code := f.merge()
	if code != 0 || r.Result != "pass" || !r.MergeEligible {
		t.Fatalf("code %d, result %s eligible %v: %v", code, r.Result, r.MergeEligible, r.Ineligible)
	}
	var l ledger
	must.OK(t, readJSON(filepath.Join(f.out, "integration-tests.json"), &l))
	n := 0
	for _, e := range l.Tests {
		if e.Test == "TestB" {
			n++
			if e.Outcome != "deferred" || e.Reason != nightlyLine("TestB") {
				t.Errorf("deferred entry = %+v", e)
			}
		}
	}
	if n != 1 || l.Summary.Deferred != 1 || len(l.Problems) != 0 {
		t.Errorf("TestB entries %d, summary %+v, problems %v; want one deferred entry and no problem", n, l.Summary, l.Problems)
	}
}

// Only the plan decides what is deferred: a part's deferred entry for a test
// the plan runs is a problem, not an outcome.
func TestMerge_ADeferredEntryForATestThePlanRunsFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", nightlyLine("TestB")+"\n")
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{
		{Package: mPkg, Test: "TestA", Outcome: "deferred", Reason: nightlyLine("TestA")},
		{Package: mPkg, Test: "TestB", Outcome: "deferred", Reason: nightlyLine("TestB")},
	}})
	r, code := f.merge()
	if code != 1 || r.MergeEligible {
		t.Fatalf("code %d, eligible %v: a deferred entry for a test the plan runs passed", code, r.MergeEligible)
	}
	if got := strings.Join(r.Ineligible, "\n"); !strings.Contains(got, "wrote a deferred entry for "+mPkg+".TestA") || strings.Contains(got, ".TestB") {
		t.Errorf("ineligible = %v; want TestA's entry refused and TestB's accepted", r.Ineligible)
	}
}

// A wall-clock miss of a UI spec on a CI shard is a failure like any other:
// no table excuses it (the spec scales its own bound to the runner).
func TestMerge_AUITimingMissOnACIShardFails(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	r, code := mergeUIShard(t, f, 2, "fail", uiShardLedger(outcomeFail, timingDetail,
		[]string{"a.spec.ts › t [chromium] failed (" + timingDetail + ")"}))
	if code == 0 || r.Result != "fail" || r.MergeEligible {
		t.Fatalf("an unlisted UI failure passed: code %d, %+v", code, r.Ineligible)
	}
}

func (f *mergeFixture) writeLocalWith(mutate func(*partRecord), integration ledger) {
	f.t.Helper()
	if integration.Binaries == nil {
		integration.Binaries = mBinaries()
	}
	rec := f.basePart("local")
	rec.Gates = f.withProtoHash(fullGateRecords())
	rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
	if mutate != nil {
		mutate(&rec)
	}
	f.writePart(rec, map[string]any{
		"integration-tests.json": integration,
		"unit-tests.json":        unitLedger(),
		"race-tests.json":        raceLedger(),
		"ui-e2e-tests.json":      uiLedgerFixture(),
	})
}

func TestMerge_EveryStackPartRanItsOwnTemporal(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.writeLocalWith(func(r *partRecord) { r.Temporal = temporalRecord{Mode: "shared", Address: "localhost:7233"} },
		passingIntegration())
	r, _ := f.merge()
	if r.MergeEligible {
		t.Fatal("a local proof on a shared Temporal is merge-eligible")
	}
	joined := strings.Join(r.Ineligible, "\n")
	if !strings.Contains(joined, "Temporal was shared, not its own") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
	if r.Temporal.Mode != "shared" {
		t.Errorf("the merged proof says Temporal %q, want the part's shared", r.Temporal.Mode)
	}
}

func TestMerge_TheImageTagIsThePlansOwn(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.writeLocalWith(func(r *partRecord) { r.ImageTag, r.ImageTagOwn = "borrowed-tag", false },
		passingIntegration())
	r, _ := f.merge()
	if r.MergeEligible {
		t.Fatal("a local proof on an outside image tag is merge-eligible")
	}
	joined := strings.Join(r.Ineligible, "\n")
	if !strings.Contains(joined, "activity images were tag \"borrowed-tag\" (own: false)") ||
		!strings.Contains(joined, "ORK_TEST_IMAGE_TAG was supplied from outside") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_AProofGatesOverrideIsIneligible(t *testing.T) {
	// Naming every gate does not make the override invisible: the part records
	// that PROOF_GATES chose them, and the merged proof is ineligible whatever
	// it names.
	f := newMergeFixture(t, tierFull, false)
	f.writeLocalWith(func(r *partRecord) { r.GatesOverride = strings.Join(fullGates, ",") },
		passingIntegration())
	r, code := f.merge()
	if code != 0 || r.Result != "pass" {
		t.Fatalf("code %d, result %s: every gate ran and passed", code, r.Result)
	}
	if r.MergeEligible {
		t.Fatal("a proof whose gates PROOF_GATES chose is merge-eligible")
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "PROOF_GATES="+strings.Join(fullGates, ",")+" chose the gates") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_ImageDigestsAreIdenticalAcrossParts(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writePassingShards()
	// The second shard ran an image whose digest is not the build's.
	rec := f.basePart("integration:2")
	rec.Gates = []gateRecord{{Gate: "integration", Result: "pass"}}
	rec.Images = map[string]string{"activity-shell": "sha256:bbb"}
	f.writePart(rec, map[string]any{"integration-tests.json": ledger{Suite: "integration", Tests: []entry{passEntry("TestB")}}})
	r, _ := f.merge()
	if r.MergeEligible {
		t.Fatal("parts that ran different image digests are merge-eligible")
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "activity-shell resolved to sha256:bbb") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_ShardListingsMatchThePlan(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.plan.Packages[0].ListingSHA256 = "plan-listing"
	must.OK(t, writeJSON(f.planPath, f.plan))
	f.planSHA, _ = fieldSHA256(f.planPath)
	f.writeCI()
	// The shard compiled the package and its listing differs from the plan's.
	rec := f.basePart("integration:1")
	rec.Gates = []gateRecord{{Gate: "integration", Result: "pass"}}
	rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(rec, map[string]any{
		"integration-tests.json": ledger{
			Suite: "integration", Tests: []entry{passEntry("TestA")},
			Binaries: map[string]binaryRecord{mPkg: {SHA256: "sha", ListingSHA256: "other-listing"}},
		},
	})
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
	r, _ := f.merge()
	if r.MergeEligible {
		t.Fatal("a shard whose listing differs from the plan is merge-eligible")
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "listed "+mPkg+" differently from the plan") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_AQuarantinedFailureIsRecordedAndDoesNotFailTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	q := f.writeQuarantine(quarantineRow("2026-11-18"), quarantineRow("2026-11-18"))
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), q}})
	r, code := f.merge()
	if code != 0 || r.Result != "pass" || !r.MergeEligible {
		t.Fatalf("code %d, result %s eligible %v: %v", code, r.Result, r.MergeEligible, r.Ineligible)
	}
	if len(r.Quarantined) != 1 || r.Quarantine.CheckedOn != "2026-10-21" {
		t.Fatalf("quarantined = %v, quarantine = %+v", r.Quarantined, r.Quarantine)
	}
	b, _ := os.ReadFile(filepath.Join(f.out, "README.md"))
	if !strings.Contains(string(b), "## Quarantined") {
		t.Errorf("the README does not list the quarantined test:\n%s", b)
	}
}

func TestMerge_ADeferredEntryTheBaseListLacksFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	// The change adds TestB to the tree's list; the base's list is empty.
	f.deferB(nightlyLine("TestB")+"\n", "")
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA")}})
	r, code := f.merge()
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"),
		"TestB was deferred, but the base's nightly list does not carry it") {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

func TestMerge_ATamperedBaseListFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", nightlyLine("TestB")+"\n")
	// The plan artifact's copy is edited after the plan hashed it.
	f.writeFile("nightly-base.txt", nightlyLine("TestB")+"\n"+nightlyLine("TestA")+"\n")
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA")}})
	r, code := f.merge()
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "base's nightly list in the plan artifact is not the one the plan hashed") {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

// pinAllowlist writes the allowed-skips list and pins its hash in the plan.
func (f *mergeFixture) pinAllowlist(text string) {
	f.t.Helper()
	file := f.writeFile("allowed-skips.txt", text)
	sha, _ := fileSHA256(file)
	f.plan.AllowedSkips = fileRef{File: file, SHA256: sha}
	f.save()
}

func TestMerge_TheAllowedSkipListMustBeThePlans(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	allow := filepath.Join(f.dir, "allowed-skips.txt")
	must.OK(t, os.WriteFile(allow, []byte(""), 0o644))
	f.plan.AllowedSkips = fileRef{File: allow, SHA256: "a-hash-of-other-bytes"}
	must.OK(t, writeJSON(f.planPath, f.plan))
	f.planSHA, _ = fieldSHA256(f.planPath)
	f.writeLocal(passingIntegration())
	r, _ := f.merge()
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "is not the one the plan read") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_AGateThatDidNotRunIsIneligible(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	rec := f.basePart("local")
	rec.Gates = fullGateRecords()
	rec.Gates = rec.Gates[1:] // drop "lint"
	rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(rec, map[string]any{
		"integration-tests.json": passingIntegration(),
		"unit-tests.json":        unitLedger(),
		"ui-e2e-tests.json":      uiLedgerFixture(),
	})
	r, _ := f.merge()
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "gate lint did not run") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

// nightlyLine is a well-formed nightly-list row deferring test.

func nightlyLine(test string) string {
	return mPkg + "\t" + test + "\tTestA\t2026-10-18 Daniel Santos\tsoak"
}

// deferB pins a defer-mode plan whose two hashed nightly lists both carry

// TestB, as writePlan writes one: TestB is deferred.

func (f *mergeFixture) deferB(treeText, baseText string) {
	f.t.Helper()
	treeFile := f.writeFile("nightly.txt", treeText)
	baseFile := f.writeFile("nightly-base.txt", baseText)
	tree, err := readNightlyList(treeFile)
	must.OK(f.t, err)
	base, err := readNightlyList(baseFile)
	must.OK(f.t, err)
	treeSHA, _ := fileSHA256(treeFile)
	baseSHA, _ := fileSHA256(baseFile)
	f.plan.Nightly = nightlyRef{File: treeFile, SHA256: treeSHA, Mode: nightlyDefer, Entries: entryLines(tree),
		BaseSHA256: baseSHA, BaseEntries: entryLines(base)}
	f.plan.Deferred = []deferredRef{{Package: mPkg, Test: "TestB", Entry: nightlyLine("TestB")}}
	f.save()
}

// The deferral is re-derived from the hashed files themselves: a plan whose

// embedded copy claims the base carries an entry its hashed file lacks does

// not defer it (item 4 of review round 2).

func TestMerge_DeferralIsDecidedFromTheHashedFilesNotThePlansCopy(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", "")
	f.plan.Nightly.BaseEntries = []string{mPkg + "\tTestB"} // the plan's copy says otherwise
	f.save()
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA")}})
	r, code := f.merge()
	joined := strings.Join(r.Ineligible, "\n")
	if code != 1 || !strings.Contains(joined, "TestB was deferred, but the base's nightly list does not carry it") ||
		!strings.Contains(joined, "the nightly entries the plan embeds are not the hashed files' entries") {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

// A plan that defers and pinned no base hash cannot have its deferral

// re-derived: it fails closed.

func TestMerge_ADeferringPlanWithoutTheBaseHashFailsClosed(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.deferB(nightlyLine("TestB")+"\n", nightlyLine("TestB")+"\n")
	f.plan.Nightly.BaseSHA256 = ""
	f.save()
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA")}})
	r, code := f.merge()
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "recorded no hash of the tree's nightly list or of the base's copy") {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

func TestMerge_ADeferredEntryOutsideThePlanFailsTheProof(t *testing.T) {
	cases := []struct {
		name  string
		setup func(f *mergeFixture) []entry
		want  string
	}{
		{"a shard writes a deferred entry", func(f *mergeFixture) []entry {
			d := passEntry("TestB")
			d.Outcome, d.Reason = "deferred", nightlyLine("TestB")
			return []entry{passEntry("TestA"), d}
		}, "only the plan's deferred set is deferred"},
		{"the plan defers outside defer mode", func(f *mergeFixture) []entry {
			f.plan.Nightly.Mode = nightlyInclude
			f.plan.Deferred = []deferredRef{{Package: mPkg, Test: "TestB", Entry: nightlyLine("TestB")}}
			f.save()
			return []entry{passEntry("TestA")}
		}, "only defer leaves a test out"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newMergeFixture(t, tierFull, false)
			tests := c.setup(f)
			f.writeLocal(ledger{Suite: "integration", Tests: tests})
			r, code := f.merge()
			if code != 1 || r.Result != "fail" || !strings.Contains(strings.Join(r.Ineligible, "\n"), c.want) {
				t.Errorf("code %d result %s, ineligible = %v", code, r.Result, r.Ineligible)
			}
		})
	}
}

func TestMerge_AnUnplannedEntryFailsTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA"), passEntry("TestZ")}, nil, 1)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
	r, code := f.merge()
	if code != 1 || r.Result != "fail" || r.MergeEligible {
		t.Fatalf("code %d result %s eligible %v", code, r.Result, r.MergeEligible)
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "shard integration:1 reported example.com/m.TestZ, which the plan did not expect") {
		t.Errorf("ineligible = %v", r.Ineligible)
	}
}

func TestMerge_ShardProblemsAreCarriedVerbatim(t *testing.T) {
	const skip = "example.com/m.TestA/inner skipped; a skip is never a pass — fix the prerequisite, or allow it in scripts/proof-allowed-skips.txt with its reason"
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA")}, []string{skip}, 1)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
	r, code := f.merge()
	if code != 1 || !containsString(r.Ineligible, "integration:1: "+skip) {
		t.Fatalf("code %d, the shard's problem is not carried verbatim: %v", code, r.Ineligible)
	}
	var l ledger
	must.OK(t, readJSON(filepath.Join(f.out, "integration-tests.json"), &l))
	if !containsString(l.Problems, "integration:1: "+skip) {
		t.Errorf("the merged ledger lacks the shard's problem: %v", l.Problems)
	}
}

// Identity is an eligibility rule (AGENTS.md §11.2): a part measured on

// another tree, an unclean tree, or another base leaves the result alone and

// makes the proof ineligible.

func TestMerge_EveryPartMeasuredOneTreeAndOneBase(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*partRecord)
		want   string
	}{
		{"another tree", func(r *partRecord) { r.Tree, r.TreeEnd = "tree2", "tree2" }, "it measured tree tree2 → tree2, and the plan's tree is tree1"},
		{"a tree that moved", func(r *partRecord) { r.TreeEnd = "tree2" }, "it measured tree tree1 → tree2"},
		{"a dirty start", func(r *partRecord) { r.CleanStart = false }, "its tree was not clean (start false, end true)"},
		{"a dirty end", func(r *partRecord) { r.CleanEnd = false }, "its tree was not clean (start true, end false)"},
		{"another base", func(r *partRecord) { r.BaseCommit = "base2" }, "it diffed against base2, and the plan's base is base1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newMergeFixture(t, tierFull, true)
			f.writeCI()
			f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
			rec := f.basePart("integration:2")
			rec.Gates = []gateRecord{{Gate: "integration", Result: "pass"}}
			rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
			c.mutate(&rec)
			f.writePart(rec, map[string]any{"integration-tests.json": ledger{Suite: "integration", Tests: []entry{passEntry("TestB")}, Binaries: mBinaries()}})
			r, code := f.merge()
			if code != 0 || r.Result != "pass" {
				t.Errorf("code %d result %s: identity is eligibility, not a gate result (%v)", code, r.Result, r.Ineligible)
			}
			if r.MergeEligible || !strings.Contains(strings.Join(r.Ineligible, "\n"), "part integration:2 (attempt 1): "+c.want) {
				t.Errorf("eligible %v, ineligible = %v", r.MergeEligible, r.Ineligible)
			}
		})
	}
}

// Shared Temporal and an outside image tag are ineligibility, never a FAIL

// (AGENTS.md §11.2): the tests may all have passed.

func TestMerge_IdentityProblemsAreIneligibleNotFailures(t *testing.T) {
	for name, mutate := range map[string]func(*partRecord){
		"shared Temporal":      func(r *partRecord) { r.Temporal = temporalRecord{Mode: "shared"} },
		"an outside image tag": func(r *partRecord) { r.ImageTag, r.ImageTagOwn = "borrowed", false },
	} {
		t.Run(name, func(t *testing.T) {
			f := newMergeFixture(t, tierFull, false)
			f.writeLocalWith(mutate, passingIntegration())
			r, code := f.merge()
			if code != 0 || r.Result != "pass" || r.MergeEligible {
				t.Errorf("code %d result %s eligible %v: %v", code, r.Result, r.MergeEligible, r.Ineligible)
			}
		})
	}
}

func TestMerge_ABinaryDigestMismatchIsANoteNotAFailure(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	rec := f.basePart("integration:1")
	rec.Gates = []gateRecord{{Gate: "integration", Result: "pass"}}
	rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
	f.writePart(rec, map[string]any{"integration-tests.json": ledger{Suite: "integration", Tests: []entry{passEntry("TestA")},
		Binaries: map[string]binaryRecord{mPkg: {SHA256: "another-compile", ListingSHA256: mListing}}}})
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
	r, code := f.merge()
	if code != 0 || r.Result != "pass" || !r.MergeEligible {
		t.Fatalf("a binary digest mismatch with an equal listing failed the proof: code %d, %v", code, r.Ineligible)
	}
	if len(r.BinaryDigestNotes) != 1 || !strings.Contains(r.BinaryDigestNotes[0], "separate compiles need not agree") {
		t.Errorf("binary_digest_notes = %v", r.BinaryDigestNotes)
	}
	b, _ := os.ReadFile(filepath.Join(f.out, "README.md"))
	if !strings.Contains(string(b), "## Notes") || !strings.Contains(string(b), "another-comp") {
		t.Errorf("the README lacks the note:\n%s", b)
	}
}

// A part that ran a package's jobs and recorded no listing of its binary

// fails closed, the local part included: before, a local ledger carried no

// binaries and the listing check silently never ran.

func TestMerge_AShardWithoutItsListingFailsClosed(t *testing.T) {
	for _, ci := range []bool{false, true} {
		f := newMergeFixture(t, tierFull, ci)
		tests := []entry{passEntry("TestA"), passEntry("TestB")}
		if ci {
			f.writeCI()
			rec := f.basePart("integration:1")
			rec.Gates = []gateRecord{{Gate: "integration", Result: "pass"}}
			rec.Images = map[string]string{"activity-shell": "sha256:aaa"}
			f.writePart(rec, map[string]any{"integration-tests.json": ledger{Suite: "integration", Tests: tests[:1], Binaries: map[string]binaryRecord{}}})
			f.writeShard(2, tests[1:], nil, 1)
		} else {
			f.writeLocal(ledger{Suite: "integration", Tests: tests, Binaries: map[string]binaryRecord{}})
		}
		r, code := f.merge()
		if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "recorded no listing of "+mPkg) {
			t.Errorf("ci=%v: code %d, ineligible = %v", ci, code, r.Ineligible)
		}
	}
}

func TestMerge_AnUnpinnedAllowlistFailsClosed(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.plan.AllowedSkips = fileRef{File: "scripts/proof-allowed-skips.txt"}
	f.save()
	f.writeLocal(passingIntegration())
	r, code := f.merge()
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "recorded no hash of its allowed-skips list") {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

// The plan part's own problems (a stale nightly entry, say) reach the

// verdict in CI, where no shard ledger carries them.

func TestMerge_ThePlansOwnProblemsFailTheProof(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.plan.Problems = []string{"nightly list line 3 names example.com/m.TestGone, which its package does not list: remove the stale entry"}
	f.save()
	f.writeCI()
	f.writePassingShards()
	r, code := f.merge()
	if code != 1 || !containsString(r.Ineligible, "plan: "+f.plan.Problems[0]) {
		t.Errorf("code %d, ineligible = %v", code, r.Ineligible)
	}
}

func TestMerge_ThePullRequestRecordIsCarried(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.plan.PR = &prRecord{Number: 12, HeadSHA: "head1", BaseSHA: "base1", ContainsBase: true}
	f.save()
	f.writeCI()
	f.writePassingShards()
	r, code := f.merge()
	if code != 0 || r.PR == nil || !reflect.DeepEqual(*r.PR, *f.plan.PR) {
		t.Errorf("code %d, pr = %+v, want %+v", code, r.PR, f.plan.PR)
	}
}

func TestMerge_ListsChangedAreCarriedIntoProofJSON(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.plan.ListsChanged = []listChange{
		{File: "scripts/proof-quarantine.txt", Added: []string{"unit\tm\tTestA\towner\t2026-11-01\t2026-11-30\tnew"}},
		{File: "scripts/proof.sh"},
	}
	f.save()
	f.writeCI()
	f.writePassingShards()
	r, code := f.merge()
	if code != 0 || !r.MergeEligible || !reflect.DeepEqual(r.ListsChanged, f.plan.ListsChanged) {
		t.Fatalf("code %d eligible %v, lists_changed = %+v", code, r.MergeEligible, r.ListsChanged)
	}
	b, _ := os.ReadFile(filepath.Join(f.out, "README.md"))
	if !strings.Contains(string(b), "added: `unit\tm\tTestA") {
		t.Errorf("the README does not itemise the added row:\n%s", b)
	}

	// A failure to compute them is recorded, and never reads as "none".
	g := newMergeFixture(t, tierFull, true)
	g.plan.ListsChanged = []listChange{{Error: "base \"main\" is not a commit"}}
	g.save()
	g.writeCI()
	g.writePassingShards()
	r, _ = g.merge()
	if r.MergeEligible || !strings.Contains(strings.Join(r.Ineligible, "\n"), "the gate files this change edits could not be listed") {
		t.Errorf("an unlisted change is eligible: %v", r.Ineligible)
	}
	b, _ = os.ReadFile(filepath.Join(g.out, "README.md"))
	if !strings.Contains(string(b), "the gate files could not be listed") {
		t.Errorf("the README does not print the error:\n%s", b)
	}
}

// The observability gate runs in every full and release proof: a plan of
// either tier expects its part, and a proof without it is not merge-eligible
// (a full one) or not a release proof (a release one).
func TestMerge_TheFullAndReleaseTiersRequireTheObservabilityPart(t *testing.T) {
	for _, tier := range []string{tierFull, tierRelease} {
		if p := partsExpected(tier, false, 2, 1); !containsString(p, "observability") {
			t.Fatalf("a %s plan's parts %v lack observability", tier, p)
		}
		for _, withObs := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/observability=%v", tier, withObs), func(t *testing.T) {
				f := newMergeFixture(t, tier, true)
				f.writeCI()
				f.writePassingShards()
				if !withObs {
					must.OK(t, os.RemoveAll(filepath.Join(f.parts, "observability-a1")))
				}
				r, code := f.merge()
				joined := strings.Join(r.Ineligible, "\n")
				if withObs {
					ok := r.MergeEligible
					if tier == tierRelease {
						ok = r.EligibleButForTier
					}
					if code != 0 || r.Result != "pass" || !ok {
						t.Errorf("with the observability part: code %d result %s, %v", code, r.Result, r.Ineligible)
					}
					return
				}
				if code != 1 || !strings.Contains(joined, "part observability left no result") || !strings.Contains(joined, "gate observability did not run") {
					t.Errorf("without the observability part: code %d, %v", code, r.Ineligible)
				}
			})
		}
	}
}

func TestMerge_ReRunningEveryJobIsIneligible(t *testing.T) {
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writePassingShards()
	// "Re-run all jobs": every part runs again, and passes again.
	entries, _ := os.ReadDir(f.parts)
	for _, e := range entries {
		var rec partRecord
		dir := filepath.Join(f.parts, e.Name())
		must.OK(t, readJSON(filepath.Join(dir, "part.json"), &rec))
		rec.Attempt = 2
		files := map[string]any{}
		for _, name := range []string{"integration-tests.json", "unit-tests.json", "race-tests.json", "ui-e2e-tests.json"} {
			var v any
			if readJSON(filepath.Join(dir, name), &v) == nil {
				files[name] = v
			}
		}
		f.writePart(rec, files)
	}
	var jobs1, jobs2 []githubJob
	for _, part := range f.plan.PartsExpected {
		jobs1 = append(jobs1, githubJob{Part: part, Conclusion: "success"})
		jobs2 = append(jobs2, githubJob{Part: part, Conclusion: "success"})
	}
	f.writeJobs(1, jobs1...)
	f.writeJobs(2, jobs2...)
	r, code := f.merge()
	if code != 0 || r.Result != "pass" {
		t.Fatalf("code %d result %s: every attempt passed (%v)", code, r.Result, r.Ineligible)
	}
	if r.MergeEligible || len(r.Reruns) != 0 {
		t.Fatalf("re-running every job is eligible (%v) or recorded as allowed reruns (%+v)", r.MergeEligible, r.Reruns)
	}
	for _, part := range f.plan.PartsExpected {
		if !strings.Contains(strings.Join(r.Ineligible, "\n"), "part "+part+" was run again (attempt 2) after attempt 1 recorded its result") {
			t.Errorf("no reason for part %s: %v", part, r.Ineligible)
		}
	}
}

// timingDetail is how buildUILedger records a Playwright
// toBeLessThanOrEqual failure: the message, its newlines folded.
const timingDetail = "Error: live run page; ; expect(received).toBeLessThanOrEqual(expected); ; Expected: <= 5000; Received:    8123"

// uiShardLedger is a shard ledger whose one test has the given outcome.

func uiShardLedger(outcome, detail string, problems []string) uiLedger {
	l := uiLedger{
		Suite: "ui-e2e", Listed: 1, GuardRetryCeiling: 3,
		Files:    []uiFileEntry{{File: "a.spec.ts", Shard: 1, Tests: 1, Seconds: 8.1, WallSeconds: 8.1}},
		Problems: problems,
	}
	if outcome != outcomeNone {
		l.Tests = []uiEntry{{File: "a.spec.ts", Title: "t", Project: "chromium", Outcome: outcome, Seconds: 8.1, Detail: detail}}
	} else {
		l.Tests = []uiEntry{{File: "a.spec.ts", Title: "t", Project: "chromium", Outcome: outcomeNone}}
	}
	return l
}

// mergeUIShard merges a CI proof whose one UI shard ran on cpus CPUs and left

// shard as its ledger, with gate as its ui-e2e gate result.

func mergeUIShard(t *testing.T, f *mergeFixture, cpus int, gate string, shard uiLedger) (proofRecord, int) {
	t.Helper()
	f.writeCI()
	f.writePassingShards()
	ui := f.basePart("ui-e2e:1")
	ui.Gates = []gateRecord{{Gate: "ui-e2e", Result: gate}}
	ui.Runner = runnerRecord{OS: "linux", CPUs: cpus}
	f.writePart(ui, map[string]any{"ui-e2e-tests.json": shard})
	return f.merge()
}

// writeQuarantine pins a quarantine list and the base's copy, both carrying

// text, and returns a quarantined-fail entry for TestB's failing leaf.

func (f *mergeFixture) writeQuarantine(tree, base string) entry {
	f.t.Helper()
	f.writeFile("quarantine.txt", tree)
	f.writeFile("quarantine-base.txt", base)
	f.plan.Quarantine.SHA256, _ = fileSHA256(filepath.Join(f.dir, "quarantine.txt"))
	f.plan.Quarantine.BaseSHA256, _ = fileSHA256(filepath.Join(f.dir, "quarantine-base.txt"))
	f.save()
	q := passEntry("TestB")
	q.Outcome = outcomeQuarantinedFail
	q.Failures = []string{"TestB/a_pin"}
	q.Quarantine = "Daniel Santos <danlsgiga@gmail.com>, review by 2026-11-18: known flake"
	return q
}

func quarantineRow(reviewBy string) string {
	return "integration\t" + mPkg + "\tTestB/a_pin\tDaniel Santos <danlsgiga@gmail.com>\t2026-10-19\t" + reviewBy + "\tknown flake\n"
}

// The merger re-checks every quarantined-fail a shard wrote, judged on the

// proof's start date (the plan's checked_on), never the merge's own date.

func TestMerge_AQuarantinedFailureIsReCheckedAgainstTheAnchor(t *testing.T) {
	cases := []struct {
		name, tree, base string
		tamper           bool
		want             string
	}{
		{"an entry the base lacks", quarantineRow("2026-11-18"), "", false, "no current entry the base carries"},
		{"an entry expired on the proof's date", quarantineRow("2026-10-20"), quarantineRow("2026-10-20"), false, "no current entry the base carries"},
		{"a list that is not the plan's", quarantineRow("2026-11-18"), quarantineRow("2026-11-18"), true, "is not the one the plan read"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newMergeFixture(t, tierFull, false)
			q := f.writeQuarantine(c.tree, c.base)
			if c.tamper {
				f.writeFile("quarantine.txt", c.tree+quarantineRow("2026-11-01"))
			}
			f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), q}})
			r, code := f.merge()
			if code != 1 || r.Result != "fail" || !strings.Contains(strings.Join(r.Ineligible, "\n"), c.want) {
				t.Errorf("code %d result %s, ineligible = %v", code, r.Result, r.Ineligible)
			}
		})
	}
	// Judged on the proof's date: an entry current on 2026-10-21 still
	// excuses, whatever day the merge runs.
	f := newMergeFixture(t, tierFull, false)
	q := f.writeQuarantine(quarantineRow("2026-10-21"), quarantineRow("2026-10-21"))
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), q}})
	if r, code := f.merge(); code != 0 || !r.MergeEligible {
		t.Errorf("an entry current on the proof's date did not excuse: code %d, %v", code, r.Ineligible)
	}
}

func TestMerge_AQuarantineEntryWithinSevenDaysWarnsInTheREADME(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	q := f.writeQuarantine(quarantineRow("2026-10-25"), quarantineRow("2026-10-25"))
	f.writeLocal(ledger{Suite: "integration", Tests: []entry{passEntry("TestA"), q}})
	r, code := f.merge()
	if code != 0 || !r.MergeEligible {
		t.Fatalf("a warning changed the verdict: code %d, %v", code, r.Ineligible)
	}
	want := "WARNING: quarantine entry for example.com/m.TestB/a_pin expires on 2026-10-25"
	if len(r.QuarantineWarnings) != 1 || !strings.HasPrefix(r.QuarantineWarnings[0], want) {
		t.Fatalf("quarantine_warnings = %v", r.QuarantineWarnings)
	}
	b, _ := os.ReadFile(filepath.Join(f.out, "README.md"))
	if !strings.Contains(string(b), "## Warnings") || !strings.Contains(string(b), want) {
		t.Errorf("the README lacks the warning:\n%s", b)
	}
}

// twoUIShards is a UI plan of two files on two shards.

func twoUIShards() uiPlan {
	p := uiPlan{Format: 1}
	p.Tests = []uiPlanTest{{File: "a.spec.ts", Title: "t", Project: "chromium"}, {File: "b.spec.ts", Title: "u", Project: "chromium"}}
	p.Files = []uiPlanFile{{File: "a.spec.ts", Tests: 1, Shard: 1}, {File: "b.spec.ts", Tests: 1, Shard: 2}}
	p.Shards = []uiShard{{Index: 1, Files: []string{"a.spec.ts"}}, {Index: 2, Files: []string{"b.spec.ts"}}}
	return p
}

func uiFileLedger(file, title string, retries int) uiLedger {
	return uiLedger{
		Suite: "ui-e2e", Listed: 1, Pass: 1, GuardRetries: retries, GuardRetryCeiling: 3, Problems: []string{},
		Tests: []uiEntry{{File: file, Title: title, Project: "chromium", Outcome: outcomePass, Seconds: 10}},
		Files: []uiFileEntry{{File: file, Tests: 1, Seconds: 10, WallSeconds: 12}},
	}
}

// mergeTwoUIShards merges a CI proof with two UI shards leaving a and b.

func mergeTwoUIShards(t *testing.T, a, b *uiLedger) (proofRecord, int, *mergeFixture) {
	t.Helper()
	f := newMergeFixture(t, tierFull, true)
	f.uiPlan = twoUIShards()
	f.plan.PartsExpected = partsExpected(tierFull, false, 2, 2)
	f.save()
	f.writeCI()
	f.writePassingShards()
	for i, l := range []*uiLedger{a, b} {
		rec := f.basePart("ui-e2e:" + itoa(i+1))
		rec.Gates = []gateRecord{{Gate: "ui-e2e", Result: "pass"}}
		files := map[string]any{}
		if l != nil {
			files["ui-e2e-tests.json"] = *l
		}
		f.writePart(rec, files)
	}
	r, code := f.merge()
	return r, code, f
}

func TestMerge_UIListingIsCoveredExactlyOnce(t *testing.T) {
	a, b := uiFileLedger("a.spec.ts", "t", 0), uiFileLedger("b.spec.ts", "u", 0)
	if r, code, _ := mergeTwoUIShards(t, &a, &b); code != 0 || !r.MergeEligible {
		t.Fatalf("every listed test once: code %d, %v", code, r.Ineligible)
	}
	empty := uiLedger{Suite: "ui-e2e", GuardRetryCeiling: 3, Problems: []string{}}
	r, code, f := mergeTwoUIShards(t, &a, &empty)
	var l uiLedger
	_ = readJSON(filepath.Join(f.out, "ui-e2e-tests.json"), &l)
	if code != 1 || !containsString(l.Problems, "b.spec.ts › u [chromium] has no outcome") {
		t.Errorf("a missing test: code %d, problems %v (%v)", code, l.Problems, r.Ineligible)
	}
	dup := uiFileLedger("a.spec.ts", "t", 0)
	dup.Tests = append(dup.Tests, b.Tests...)
	r, code, _ = mergeTwoUIShards(t, &a, &dup)
	if code != 1 || !strings.Contains(strings.Join(r.Ineligible, "\n"), "has outcomes from shards ui-e2e:1 and ui-e2e:2") {
		t.Errorf("a duplicate test: code %d, %v", code, r.Ineligible)
	}
}

func TestMerge_TheGuardCeilingAppliesPerHost(t *testing.T) {
	// Each runner is its own host: two shards at the ceiling are within it,
	// though together they repeated twice as many navigations.
	a, b := uiFileLedger("a.spec.ts", "t", 3), uiFileLedger("b.spec.ts", "u", 3)
	r, code, _ := mergeTwoUIShards(t, &a, &b)
	if code != 0 || !r.MergeEligible || r.GuardRetries == nil || *r.GuardRetries != 3 {
		t.Fatalf("two shards at the ceiling: code %d, retries %v, %v", code, r.GuardRetries, r.Ineligible)
	}
	over := uiFileLedger("b.spec.ts", "u", 4)
	r, _, _ = mergeTwoUIShards(t, &a, &over)
	if r.MergeEligible || !strings.Contains(strings.Join(r.Ineligible, "\n"), "network-change retries above the ceiling") {
		t.Errorf("one host above the ceiling is eligible: %v", r.Ineligible)
	}
}

func TestMerge_CarriesEachSpecFilesWall(t *testing.T) {
	a, b := uiFileLedger("a.spec.ts", "t", 0), uiFileLedger("b.spec.ts", "u", 0)
	_, code, f := mergeTwoUIShards(t, &a, &b)
	if code != 0 {
		t.Fatalf("code %d", code)
	}
	var l uiLedger
	must.OK(t, readJSON(filepath.Join(f.out, "ui-e2e-tests.json"), &l))
	want := []uiFileEntry{
		{File: "a.spec.ts", Shard: 1, Tests: 1, Seconds: 10, WallSeconds: 12},
		{File: "b.spec.ts", Shard: 2, Tests: 1, Seconds: 10, WallSeconds: 12},
	}
	if !reflect.DeepEqual(l.Files, want) {
		t.Errorf("files = %+v, want %+v", l.Files, want)
	}
}

// TestMerge_TheProofRecordsThePlansBaseRef: the merged proof's base is the
// one the plan recorded, never a constant, so a proof dispatched with base
// main, local or CI, is not merge evidence, and one based on develop is.
func TestMerge_TheProofRecordsThePlansBaseRef(t *testing.T) {
	for _, ci := range []bool{false, true} {
		for _, base := range []string{integrationBranch, "main"} {
			t.Run(fmt.Sprintf("ci=%v base=%s", ci, base), func(t *testing.T) {
				f := newMergeFixture(t, tierFull, ci)
				f.plan.BaseRef = base
				f.save()
				if ci {
					f.writeCI()
					f.writePassingShards()
				} else {
					f.writeLocal(passingIntegration())
				}
				r, code := f.merge()
				if code != 0 || r.Result != "pass" {
					t.Fatalf("code %d, result %s: %v", code, r.Result, r.Ineligible)
				}
				if r.BaseRef != base {
					t.Errorf("the proof records base %q, and the plan's is %q", r.BaseRef, base)
				}
				if want := base == integrationBranch; r.MergeEligible != want {
					t.Errorf("base %s: eligible %v, want %v (%v)", base, r.MergeEligible, want, r.Ineligible)
				}
				if base != integrationBranch && !strings.Contains(strings.Join(r.Ineligible, "\n"), "the full proof diffed against main, not develop") {
					t.Errorf("ineligible = %v", r.Ineligible)
				}
			})
		}
	}
}
