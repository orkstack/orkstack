package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
)

// proof.json is the machine-readable record of a proof (AGENTS.md §11.2):
// what tree it measured, which gates ran and how they ended, and whether it
// may gate a merge — with every reason it may not. Workflow scripts read it;
// nothing should grep the README.

// A gate's result is pass or fail; a proof that stopped at the first failing
// gate (scripts/proof.sh, PROOF_FAIL_FAST) also records the gates it stopped
// while they ran and the ones it never started. Neither is a pass: a proof
// with one is a failing proof, and its Command column says why.
const (
	gateStopped    = "stopped"
	gateNotStarted = "not-started"
)

type gateRecord struct {
	Gate             string  `json:"gate"`
	Result           string  `json:"result"`
	Seconds          float64 `json:"seconds"`
	Log              string  `json:"log"`
	Command          string  `json:"command"`
	ProtoBasesSHA256 string  `json:"proto_bases_sha256,omitempty"`
}

type proofRecord struct {
	Tier        string       `json:"tier"`
	Name        string       `json:"name"`
	Commit      string       `json:"commit"`
	Branch      string       `json:"branch"`
	Tree        string       `json:"tree"`
	TreeEnd     string       `json:"tree_end"`
	CleanStart  bool         `json:"clean_start"`
	CleanEnd    bool         `json:"clean_end"`
	BaseRef     string       `json:"base_ref,omitempty"`
	BaseCommit  string       `json:"base_commit,omitempty"`
	MergeBase   string       `json:"merge_base,omitempty"`
	Gates       []gateRecord `json:"gates"`
	Ledgers     any          `json:"ledgers"`
	ImageTag    string       `json:"image_tag,omitempty"`
	ImageTagOwn bool         `json:"image_tag_own"`
	Images      any          `json:"image_digests,omitzero"`
	Temporal    struct {
		Mode    string `json:"mode"`
		Image   string `json:"image,omitempty"`
		Address string `json:"address,omitempty"`
	} `json:"temporal"`
	ProofJobs     int      `json:"proof_jobs"`
	UIWorkers     int      `json:"proof_ui_workers"`
	GuardRetries  *int     `json:"network_change_retries,omitzero"`
	GuardCeiling  *int     `json:"network_change_retry_ceiling,omitzero"`
	GatesOverride string   `json:"proof_gates_override,omitempty"`
	Result        string   `json:"result"`
	MergeEligible bool     `json:"merge_eligible"`
	Ineligible    []string `json:"ineligible_reasons"`
	// EligibleButForTier says that the only ineligible reason is the tier's
	// own ("only a full proof is merge evidence"): every identity and
	// completeness rule held. A release tag needs it (verify -release).
	EligibleButForTier bool `json:"eligible_but_for_tier"`

	// Merged proofs: the parts they were built from, the reruns GitHub caused,
	// and the plan, lists and gaps the merger recorded (plan §2.6).
	Parts             []string          `json:"parts,omitempty"`
	Reruns            []rerunRecord     `json:"reruns,omitempty"`
	Plan              *planSummary      `json:"plan,omitzero"`
	UIPlan            *uiPlanSummary    `json:"ui_plan,omitzero"`
	Quarantined       []string          `json:"quarantined,omitempty"`
	Quarantine        *quarantineRecord `json:"quarantine,omitzero"`
	Nightly           *nightlyRecord    `json:"nightly,omitzero"`
	BinaryDigestNotes []string          `json:"binary_digest_notes,omitempty"`
	// SetupRetries are the fetches a part's runner needed a second attempt
	// for, from the parts' setup logs (.github/actions/proof-fetch): every
	// attempt line of each such fetch, prefixed with the part. A retry
	// within one attempt of a part is not a rerun and costs no eligibility;
	// it is recorded so a slow blob store or registry is seen, not guessed.
	SetupRetries []string     `json:"setup_retries,omitempty"`
	ListsChanged []listChange `json:"lists_changed,omitempty"`
	// ProtoBases is the base set the proof's proto gate checked, the same
	// object the plan recorded (design PROTO-BREAKING point 4).
	ProtoBases *protoBasesFile `json:"proto_bases,omitempty"`
	// SetupFailures is every part attempt whose job failed before its proof
	// step started, whether or not the part ran again: such an attempt ran no
	// test, and may run again.
	SetupFailures []setupFailure `json:"setup_failures,omitempty"`
	// CarriedForward is every part attempt whose job "Re-run failed jobs"
	// did not run again (carriedForward): the attempt is not one of the
	// part's, and its result is the attempt the job ran in.
	CarriedForward []carriedJob `json:"carried_forward,omitempty"`
	// QuarantineWarnings are the entries within seven days of their date.
	QuarantineWarnings []string  `json:"quarantine_warnings,omitempty"`
	PR                 *prRecord `json:"pr,omitzero"`
	CI                 *ciRecord `json:"ci,omitzero"`
	// GPUHost and GPUGateRan say whether the proof ran on the GPU host
	// (ORK_PROOF_GPU_HOST=1) and whether its GPU gate ran (gpu.go): a proof
	// of the GPU-host tier has both.
	GPUHost    bool `json:"gpu_host"`
	GPUGateRan bool `json:"gpu_gate_ran"`
	// GPUSpecsGateRan says whether the GPU gate's Playwright half ran
	// (gpuspecs.go): the specs scripts/proof-gpu-specs.txt lists, on the GPU
	// host, after the gpuhost Go tests. It is part of the GPU gate, so it
	// is set exactly where the gate ran, with no rows too.
	GPUSpecsGateRan bool `json:"gpu_specs_gate_ran"`
}

// integrationBranch is the branch a merge candidate fast-forwards, and the
// only base a full proof diffs against (AGENTS.md §11.3). main is the release
// line: only a release moves it, and no change lands on it.
const integrationBranch = "develop"

// fullGates is every gate the merge gate runs. The alerts gate runs right
// after the UI's fast gates (scripts/proof.sh), ui-e2e after the integration
// gate, and observability last. The nightly tier is
// held to the integration gate and the two lanes of nightlyGates (merge.go).
var fullGates = []string{"lint", "proto", "build", "unit", suiteRace, "vet-integration", "images", "integration", "activity-fixture", "ui-check", "ui-unit", "alerts", "ui-e2e", "observability"}

// nightlyGates are the gates the nightly tier is held to besides the
// integration gate (and ui-e2e, when the tree lists a spec file): the race
// repeat and the fuzz lane. Each leaves a ledger of its own.
var nightlyGates = []string{suiteRaceRepeat, suiteFuzz}

// laneLedgers are the ledgers a proof reads besides the Playwright one: one
// per suite, <suite>-tests.json, named for the gate that wrote it.
var laneLedgers = []string{suiteUnit, suiteRace, suiteRaceRepeat, suiteFuzz, "integration", suiteGPU}

func readGates(file string) ([]gateRecord, error) {
	f, err := os.Open(file)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []gateRecord
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.SplitN(sc.Text(), "\t", 6)
		if len(fields) < 5 {
			continue
		}
		s, _ := strconv.ParseFloat(fields[2], 64)
		rec := gateRecord{Gate: fields[0], Result: fields[1], Seconds: s, Log: fields[3], Command: fields[4]}
		if len(fields) == 6 {
			rec.ProtoBasesSHA256 = strings.TrimSpace(fields[5])
		}
		out = append(out, rec)
	}
	return out, sc.Err()
}

// verdict decides a record's result and merge eligibility.
func verdict(r *proofRecord, status int, ledgersOK map[string]bool) {
	// A merger seeds Ineligible with its own rules before this runs; they are
	// never discarded, so each condition is written once (plan §2.6 rule 12).
	r.Ineligible = append([]string{}, r.Ineligible...)
	ran := map[string]string{}
	pass := status == 0
	for _, g := range r.Gates {
		ran[g.Gate] = g.Result
		if g.Result != "pass" {
			pass = false
		}
	}
	for name, ok := range ledgersOK {
		if !ok {
			pass = false
			r.Ineligible = append(r.Ineligible, "the "+name+" ledger is incomplete or has problems")
		}
	}
	r.Result = "fail"
	if pass {
		r.Result = "pass"
	}
	tierOnly := 0
	if r.Tier != "full" {
		r.Ineligible = append(r.Ineligible, tierIneligible(r.Tier))
		tierOnly = 1
	}
	if !pass {
		r.Ineligible = append(r.Ineligible, "the proof did not pass")
	}
	if r.Tier == "full" {
		for _, g := range fullGates {
			if _, ok := ran[g]; !ok {
				r.Ineligible = append(r.Ineligible, "gate "+g+" did not run")
			}
		}
	}
	if r.GatesOverride != "" {
		r.Ineligible = append(r.Ineligible, "PROOF_GATES="+r.GatesOverride+" chose the gates")
	}
	// The full tier defers only the nightly entries develop's lists carry
	// too; any other base could have deferred an entry the change itself
	// added. The rule is the full tier's alone: a release proof binds to its
	// commit, and its base may be a tag (a picked release).
	if r.Tier == tierFull && r.BaseRef != integrationBranch {
		r.Ineligible = append(r.Ineligible, "the full proof diffed against "+orDash(r.BaseRef)+", not "+integrationBranch+", so it may have deferred a nightly entry the change itself added")
	}
	if !r.CleanStart {
		r.Ineligible = append(r.Ineligible, "the working tree was not clean when the proof started")
	}
	if !r.CleanEnd {
		r.Ineligible = append(r.Ineligible, "the working tree was not clean when the proof ended")
	}
	if r.Tree == "" || r.Tree != r.TreeEnd {
		r.Ineligible = append(r.Ineligible, "the tree changed while the proof ran ("+short(r.Tree)+" → "+short(r.TreeEnd)+")")
	}
	if r.Temporal.Mode != "own" && (ran["integration"] != "" || ran["ui-e2e"] != "") {
		r.Ineligible = append(r.Ineligible, "PROOF_TEMPORAL="+r.Temporal.Mode+": the proof did not run its own Temporal")
	}
	if r.ImageTag != "" && !r.ImageTagOwn {
		r.Ineligible = append(r.Ineligible, "ORK_TEST_IMAGE_TAG was supplied from outside the proof")
	}
	if r.GuardRetries != nil && r.GuardCeiling != nil && *r.GuardRetries > *r.GuardCeiling {
		r.Ineligible = append(r.Ineligible, "network-change retries above the ceiling")
	}
	r.MergeEligible = len(r.Ineligible) == 0
	r.EligibleButForTier = len(r.Ineligible) == tierOnly
}

// tierIneligible is the one reason a passing release or nightly proof is not
// merge evidence; verdict counts it apart, so nothing matches its text.
func tierIneligible(tier string) string {
	return "tier " + tier + ": only a full proof is merge evidence"
}

func cmdRecord(args []string) int {
	fs := flag.NewFlagSet("record", flag.ContinueOnError)
	var r proofRecord
	dir := fs.String("dir", "", "the proof directory")
	part := fs.String("part", "local", "the part this part.json is of")
	attempt := fs.Int("attempt", 1, "this part's attempt (1-based)")
	planFile := fs.String("plan", "", "the integration plan the part read")
	uiPlanFile := fs.String("ui-plan", "", "the UI plan the part read")
	outDir := fs.String("out-dir", "", "where part.json goes (default -dir)")
	fs.StringVar(&r.Tier, "tier", "full", "full, release or nightly")
	fs.StringVar(&r.Name, "name", "", "proof name")
	fs.StringVar(&r.Commit, "commit", "", "HEAD")
	fs.StringVar(&r.Branch, "branch", "", "branch")
	fs.StringVar(&r.Tree, "tree-start", "", "tree hash at start")
	fs.StringVar(&r.TreeEnd, "tree-end", "", "tree hash at end")
	fs.BoolVar(&r.CleanStart, "clean-start", false, "clean at start")
	fs.BoolVar(&r.CleanEnd, "clean-end", false, "clean at end")
	fs.StringVar(&r.BaseRef, "base-ref", "", "the ref the proof's lists are compared with")
	fs.StringVar(&r.BaseCommit, "base-commit", "", "that ref's commit")
	fs.StringVar(&r.MergeBase, "merge-base", "", "the merge base of that commit and HEAD")
	fs.StringVar(&r.ImageTag, "image-tag", "", "activity image tag")
	fs.BoolVar(&r.ImageTagOwn, "image-tag-own", false, "the tag is this proof's own")
	imagesFile := fs.String("images", "", "name<TAB>reference<TAB>index digest per activity image")
	fs.StringVar(&r.Temporal.Mode, "temporal", "none", "own, shared or none")
	fs.StringVar(&r.Temporal.Image, "temporal-image", "", "the proof Temporal's image")
	fs.StringVar(&r.Temporal.Address, "temporal-address", "", "the Temporal the proof used")
	fs.IntVar(&r.ProofJobs, "jobs", 0, "PROOF_JOBS")
	fs.IntVar(&r.UIWorkers, "ui-workers", 0, "PROOF_UI_WORKERS")
	fs.StringVar(&r.GatesOverride, "gates-override", "", "PROOF_GATES, when set")
	setupLog := fs.String("setup-log", "", "the runner's setup log: every fetch attempt made before this part")
	status := fs.Int("status", 0, "the proof script's own status")
	if err := fs.Parse(args); err != nil || *dir == "" || *part == "" || *attempt < 1 {
		fmt.Fprintln(os.Stderr, "proofrun record -dir DIR -tier TIER ...")
		return 2
	}
	// Every tier has one verdict path: the merger. A record writes a part,
	// always, locally too (plan §2.7).
	if *outDir == "" {
		*outDir = *dir
	}
	gates, err := readGates(filepath.Join(*dir, "gates.tsv"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	r.Gates = gates
	if r.Gates == nil {
		r.Gates = []gateRecord{}
	}
	ledgers := map[string]any{}
	ledgerFiles := map[string]string{}
	for _, name := range laneLedgers {
		var l ledger
		if readJSON(filepath.Join(*dir, name+"-tests.json"), &l) == nil {
			ledgers[name] = map[string]any{"summary": l.Summary, "problems": len(l.Problems)}
			ledgerFiles[name] = name + "-tests.json"
		}
	}
	// A gate that ran without leaving its ledger is the merger's to refuse:
	// the part carries the ledgers it found, and the merger reads them.
	var ul uiLedger
	if readJSON(filepath.Join(*dir, "ui-e2e-tests.json"), &ul) == nil {
		ledgers["ui-e2e"] = map[string]any{"listed": ul.Listed, "pass": ul.Pass, "deferred": ul.Deferred, "problems": len(ul.Problems)}
		ledgerFiles["ui-e2e"] = "ui-e2e-tests.json"
		r.GuardRetries, r.GuardCeiling = &ul.GuardRetries, &ul.GuardRetryCeiling
	}
	// The GPU gate's Playwright half writes its own ledger beside the gpu
	// one (gpuspecs.go); the merger reads it from the part.
	var sl uiLedger
	if readJSON(filepath.Join(*dir, suiteGPUSpecs+"-tests.json"), &sl) == nil {
		ledgers[suiteGPUSpecs] = map[string]any{"listed": sl.Listed, "pass": sl.Pass, "problems": len(sl.Problems)}
		ledgerFiles[suiteGPUSpecs] = suiteGPUSpecs + "-tests.json"
	}
	r.Ledgers = ledgers
	if *imagesFile != "" {
		if b, err := os.ReadFile(*imagesFile); err == nil {
			digests := map[string]string{}
			for _, l := range strings.Split(string(b), "\n") {
				f := strings.Split(l, "\t")
				if len(f) == 3 {
					digests[f[1]] = f[2]
				}
			}
			r.Images = digests
		}
	}
	{
		rec := partRecord{
			Part: *part, Attempt: *attempt, Tier: r.Tier, Name: r.Name, Commit: r.Commit,
			Branch: r.Branch, Tree: r.Tree, TreeEnd: r.TreeEnd, CleanStart: r.CleanStart,
			CleanEnd: r.CleanEnd, BaseRef: r.BaseRef, BaseCommit: r.BaseCommit,
			MergeBase: r.MergeBase, Gates: r.Gates, Temporal: temporalRecord(r.Temporal),
			Images: imageDigests(r.Images), ImageTag: r.ImageTag, ImageTagOwn: r.ImageTagOwn,
			ProofJobs: r.ProofJobs, UIWorkers: r.UIWorkers, GatesOverride: r.GatesOverride,
			GuardRetries: r.GuardRetries, GuardCeiling: r.GuardCeiling,
			Runner: currentRunner(), Ledgers: ledgerFiles,
		}
		// A plan the part names and cannot hash is an error, never an empty
		// hash the merger would read as "no plan was read".
		var hashErr error
		if rec.PlanSHA256, hashErr = fieldSHA256(*planFile); hashErr != nil && *planFile != "" {
			fmt.Fprintln(os.Stderr, "proofrun record: -plan:", hashErr)
			return 2
		}
		if rec.UIPlanSHA256, hashErr = fieldSHA256(*uiPlanFile); hashErr != nil && *uiPlanFile != "" {
			fmt.Fprintln(os.Stderr, "proofrun record: -ui-plan:", hashErr)
			return 2
		}
		if *setupLog != "" {
			// A setup log the part names and cannot read is an error, never
			// a part that reads as if its runner's setup went unrecorded.
			b, err := os.ReadFile(*setupLog)
			if err != nil {
				fmt.Fprintln(os.Stderr, "proofrun record: -setup-log:", err)
				return 2
			}
			for _, l := range strings.Split(string(b), "\n") {
				if l = strings.TrimSpace(l); l != "" {
					rec.Setup = append(rec.Setup, l)
				}
			}
		}
		if err := os.MkdirAll(*outDir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		for _, f := range ledgerFiles {
			if filepath.Clean(*dir) == filepath.Clean(*outDir) {
				continue
			}
			if b, err := os.ReadFile(filepath.Join(*dir, f)); err == nil {
				if err := os.WriteFile(filepath.Join(*outDir, f), b, 0o644); err != nil {
					fmt.Fprintln(os.Stderr, err)
					return 1
				}
			}
		}
		if err := writeJSON(filepath.Join(*outDir, "part.json"), rec); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		readme := fmt.Sprintf("# PART — NOT EVIDENCE ON ITS OWN\n\n- part: %s\n- attempt: %d\n- tier: %s\n- tree: %s\n\nThe merger decides this proof's result and merge eligibility.\n", rec.Part, rec.Attempt, rec.Tier, rec.Tree)
		_ = os.WriteFile(filepath.Join(*outDir, "README.md"), []byte(readme), 0o644)
		fmt.Printf("part %s attempt %d -> %s\n", rec.Part, rec.Attempt, filepath.Join(*outDir, "part.json"))
		if *status != 0 {
			return 1
		}
		return 0
	}
}

func imageDigests(v any) map[string]string {
	m, _ := v.(map[string]string)
	return m
}

// currentRunner records the host a part ran on.
func currentRunner() runnerRecord {
	r := runnerRecord{OS: runtime.GOOS}
	r.CPUs = runtime.NumCPU()
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				f := strings.Fields(line)
				if len(f) >= 2 {
					kb, _ := strconv.Atoi(f[1])
					r.MemMB = kb / 1024
				}
			}
		}
	}
	return r
}

// writeVerdict is the README's closing section. The full tier's result
// lines are byte-identical to every earlier proof's.
func writeVerdict(w io.Writer, r *proofRecord) {
	fmt.Fprintf(w, "## Verdict\n\n")
	if r.MergeEligible {
		fmt.Fprintf(w, "- merge-eligible: **yes** — tree %s\n", r.Tree)
	} else {
		fmt.Fprintf(w, "- merge-eligible: **no**\n")
		for _, reason := range r.Ineligible {
			fmt.Fprintf(w, "  - %s\n", reason)
		}
	}
	fmt.Fprintln(w)
	if r.Result == "pass" {
		fmt.Fprintln(w, "Result: **PASS**")
	} else {
		fmt.Fprintln(w, "Result: **FAIL**")
	}
}

// cmdVerify is `proofrun verify`, behind `make merge-check PROOF=`: it
// refuses unless the proof is a full, passing, merge-eligible proof of
// exactly HEAD's tree, the worktree is clean, HEAD is one commit whose parent
// is develop's current tip with a Conventional Commit for its subject,
// and the proof's own base was that same tip.
//
// -release is the pre-release gate: a passing release proof of the exact
// commit the tag names (or HEAD, before the tag exists). -nightly is optional:
// a merge needs no nightly proof (the nightly of develop is GitHub's, AGENTS.md
// §11), but one that is named must be a passing nightly proof of develop's tip.
//
// With -commit instead of -proof it is release.yml's nightly check, before
// the release asks for its approval: -nightly is the proof of the latest
// completed nightly.yml run whose head is that commit, and
// -nightly-jobs lists that run's jobs and their conclusions.
func cmdVerify(args []string) int {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	dir := fs.String("proof", "", "the proof directory")
	release := fs.Bool("release", false, "verify a pre-release proof for a tag")
	tag := fs.String("tag", "", "with -release: the tag the proof must cover")
	nightlyDir := fs.String("nightly", "", "optional: a nightly proof of develop's tip, verified when given (a merge needs none)")
	commit := fs.String("commit", "", "instead of -proof: the commit a release names, whose nightly proof -nightly is")
	jobsFile := fs.String("nightly-jobs", "", "with -commit: the nightly run's jobs, one name<TAB>conclusion per line")
	gpuDir := fs.String("gpu", "", "a GPU-host-tier proof of the same tree: required for a merge whose diff touches a path scripts/proof-gpu-tests.txt's paths: header names, checked whenever given")
	protoBasesFile := fs.String("proto-bases", "", "a proto base set recomputed from origin (proto-bases -o); refuse a proof whose recorded proto_bases differs")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || (*dir == "") == (*commit == "") ||
		(*commit != "" && (*release || *tag != "" || *nightlyDir == "" || *jobsFile == "" || *gpuDir != "" || *protoBasesFile != "")) {
		fmt.Fprintln(os.Stderr, "proofrun verify -proof proof/<name> [-release -tag vX.Y.Z] [-nightly DIR] [-gpu DIR] [-proto-bases FILE]")
		fmt.Fprintln(os.Stderr, "proofrun verify -commit SHA -nightly DIR -nightly-jobs FILE")
		return 2
	}
	if *commit != "" {
		return verifyNightlyOf(*nightlyDir, *commit, *jobsFile)
	}
	if *release {
		return verifyRelease(*dir, *tag, *gpuDir)
	}
	// A flag given with an empty value names a proof that is not there; it is
	// not the flag left out. Only the latter asks for no nightly proof.
	nightlyGiven := false
	fs.Visit(func(f *flag.Flag) { nightlyGiven = nightlyGiven || f.Name == "nightly" })
	var r proofRecord
	if err := readJSON(filepath.Join(*dir, "proof.json"), &r); err != nil {
		fmt.Printf("merge-check: %v\n", err)
		return 1
	}
	for _, w := range r.QuarantineWarnings {
		fmt.Printf("merge-check: %s\n", w)
	}
	if len(r.ListsChanged) > 0 {
		fmt.Printf("merge-check: this proof's change edits the gate's own files:\n")
		for _, c := range r.ListsChanged {
			fmt.Printf("  - %s (%d added, %d removed)\n", c.File, len(c.Added), len(c.Removed))
		}
		fmt.Println()
	}
	head := strings.TrimSpace(mustGit("rev-parse", "HEAD^{tree}"))
	parent := strings.TrimSpace(mustGit("rev-parse", "--verify", "--quiet", "HEAD^1"))
	// The branch is not a choice: a candidate fast-forwards develop, and
	// naming an older commit instead would let a proof outlive the tip it was
	// taken on.
	developTip := strings.TrimSpace(mustGit("rev-parse", "--verify", "--quiet", integrationBranch+"^{commit}"))
	status := mustGit("status", "--porcelain", "--untracked-files=all")
	problems := verifyProblems(r, head, parent, developTip, status, integrationBranch)
	problems = append(problems, protoProofBindingProblems(r, "")...)
	if *protoBasesFile != "" {
		origin, err := readProtoBasesFile(*protoBasesFile)
		if err != nil {
			problems = append(problems, "the proto base set recomputed from origin cannot be read: "+err.Error())
		} else {
			problems = append(problems, protoBasesOriginProblems(r, origin)...)
		}
	}
	problems = append(problems, candidateCommitProblems(
		strings.Fields(mustGit("show", "-s", "--format=%P", "HEAD")),
		strings.TrimSpace(mustGit("show", "-s", "--format=%s", "HEAD")),
		integrationBranch)...)
	if nightlyGiven && *nightlyDir == "" {
		problems = append(problems, "-nightly names no proof directory: leave the flag out to ask for no nightly proof, or name the one to verify")
	}
	problems = append(problems, verifyNightlyProblems(*nightlyDir, developTip)...)
	gpuGiven := false
	fs.Visit(func(f *flag.Flag) { gpuGiven = gpuGiven || f.Name == "gpu" })
	if gpuGiven && *gpuDir == "" {
		problems = append(problems, "-gpu names no proof directory: leave the flag out, or name the GPU-host-tier proof to verify")
	}
	problems = append(problems, mergeGPUProblems(*gpuDir, head, developTip)...)
	if len(problems) > 0 {
		fmt.Printf("merge-check: %s is not merge evidence for HEAD:\n", *dir)
		for _, p := range problems {
			fmt.Println("  -", p)
		}
		return 1
	}
	fmt.Printf("merge-check: %s is a full, passing, merge-eligible proof of tree %s; HEAD is one commit on %s's tip. Fast-forward with git merge --ff-only.\n", *dir, head, integrationBranch)
	return 0
}

// verifyRelease is the tag precondition: a passing release proof, of the exact
// commit the tag names (or of HEAD, before the tag is created), clean, whose
// every identity and eligibility rule held.
func verifyRelease(dir, tag, gpuDir string) int {
	var r proofRecord
	if err := readJSON(filepath.Join(dir, "proof.json"), &r); err != nil {
		fmt.Printf("release-check: %v\n", err)
		return 1
	}
	target := strings.TrimSpace(mustGit("rev-parse", "--verify", "--quiet", "HEAD^{commit}"))
	if tag != "" {
		if t := strings.TrimSpace(mustGit("rev-parse", "--verify", "--quiet", tag+"^{commit}")); t != "" {
			target = t
		}
	}
	tree := ""
	if target != "" {
		tree = strings.TrimSpace(mustGit("rev-parse", target+"^{tree}"))
	}
	problems := releaseProofProblems(r, target, tree)
	problems = append(problems, protoProofBindingProblems(r, "")...)
	if gpuDir != "" {
		problems = append(problems, gpuProofProblems(gpuDir, tree)...)
	}
	if len(problems) > 0 {
		fmt.Printf("release-check: %s cannot tag %s:\n", dir, orDash(tag))
		for _, p := range problems {
			fmt.Println("  -", p)
		}
		return 1
	}
	fmt.Printf("release-check: %s is a passing release proof of %s (tree %s).\n", dir, short(r.Commit), r.Tree)
	if gpuDir != "" {
		fmt.Printf("release-check: %s is a passing GPU-host-tier proof of the same tree.\n", gpuDir)
	} else {
		fmt.Println("release-check: GPU-host proof not checked: a release requires one of this commit (make release-tag GPU=proof/<name>, AGENTS.md §11.2).")
	}
	return 0
}

// releaseProofProblems is verify -release's rule, pure: tier release, a pass,
// the exact target commit and its tree, clean, and no ineligible reason but
// the release tier's own. A shared Temporal, an outside image tag, a
// PROOF_GATES override, parts that ran other image digests: each is an
// ineligible reason verdict() or the merger recorded, so each refuses a tag.
func releaseProofProblems(r proofRecord, target, tree string) []string {
	var problems []string
	if r.Tier != tierRelease {
		problems = append(problems, "it is a "+orDash(r.Tier)+" proof; a tag needs the release tier")
	}
	if r.Result != "pass" {
		problems = append(problems, "its result is "+orDash(r.Result))
	}
	if r.Commit == "" || r.Commit != target {
		problems = append(problems, fmt.Sprintf("it proved commit %s, and the tag is %s", orDash(short(r.Commit)), orDash(short(target))))
	}
	if r.Tree == "" || r.Tree != tree {
		problems = append(problems, fmt.Sprintf("it proved tree %s, and the commit's tree is %s", orDash(short(r.Tree)), orDash(short(tree))))
	}
	if !r.CleanStart || !r.CleanEnd || r.Tree != r.TreeEnd {
		problems = append(problems, "the tree was not clean at the proof's start and end")
	}
	if !r.EligibleButForTier {
		var reasons []string
		for _, reason := range r.Ineligible {
			if reason != tierIneligible(r.Tier) {
				reasons = append(reasons, reason)
			}
		}
		if len(reasons) == 0 {
			reasons = []string{"its proof.json does not record that every identity rule held (eligible_but_for_tier)"}
		}
		problems = append(problems, "it is not eligible evidence: "+strings.Join(reasons, "; "))
	}
	problems = append(problems, protoProofProblems(r, "release-check")...)
	return problems
}

// verifyNightlyProblems judges the nightly proof a merge was given against
// develop's tip tree. A merge needs none: the interim rule that it did, while the
// nightly did not yet run on GitHub, is retired (AGENTS.md §11), so with no
// proof named nothing is asked and nothing is read.
func verifyNightlyProblems(nightlyDir, developTip string) []string {
	if nightlyDir == "" {
		return nil
	}
	if developTip == "" {
		return []string{fmt.Sprintf("%s's tip tree cannot be read, so the nightly proof %s cannot be judged against it: no such commit", integrationBranch, nightlyDir)}
	}
	tree, err := gitOut("rev-parse", developTip+"^{tree}")
	if err != nil {
		return []string{fmt.Sprintf("%s's tip tree cannot be read, so the nightly proof %s cannot be judged against it: %v", integrationBranch, nightlyDir, err)}
	}
	return nightlyProofProblems(nightlyDir, strings.TrimSpace(tree))
}

// nightlyProofProblems is verifyNightlyProblems, pure over the nightly proof's
// directory and develop's tip tree: a nightly proof that passed, held every
// identity rule but its tier, was clean, and measured develop's tip tree. No
// directory is no proof asked for.
func nightlyProofProblems(nightlyDir, developTree string) []string {
	return nightlyProofOfTreeProblems(nightlyDir, developTree, integrationBranch+"'s tip tree")
}

// nightlyProofOfTreeProblems is nightlyProofProblems against any tree, named
// in its refusal as treeName.
func nightlyProofOfTreeProblems(nightlyDir, tree, treeName string) []string {
	if nightlyDir == "" {
		return nil
	}
	var r proofRecord
	if err := readJSON(filepath.Join(nightlyDir, "proof.json"), &r); err != nil {
		return []string{fmt.Sprintf("the nightly proof %s is unreadable: %v", nightlyDir, err)}
	}
	var p []string
	if r.Tier != tierNightly {
		p = append(p, "the nightly proof is tier "+orDash(r.Tier))
	}
	if r.Result != "pass" {
		p = append(p, "the nightly proof did not pass")
	}
	if !r.EligibleButForTier {
		var reasons []string
		for _, reason := range r.Ineligible {
			if reason != tierIneligible(r.Tier) {
				reasons = append(reasons, reason)
			}
		}
		p = append(p, "the nightly proof is not eligible evidence: "+orDash(strings.Join(reasons, "; ")))
	}
	if r.Tree == "" || r.Tree != tree {
		p = append(p, fmt.Sprintf("the nightly proof measured tree %s, and %s is %s", orDash(short(r.Tree)), treeName, orDash(short(tree))))
	}
	if !r.CleanStart || !r.CleanEnd || r.Tree != r.TreeEnd {
		p = append(p, "the nightly proof's tree was not clean")
	}
	return p
}

// nightlyRunJobs are the jobs of nightly.yml outside its proof, whose own
// conclusion is their verdict: the vulnerability scan's three lanes (the Go
// module, the JavaScript dependencies, the release images), the published
// releases' notes against their CHANGELOG.md sections, the table of NVIDIA's
// CDI hook builds against NVIDIA's signed repository (E91-N1), and the
// README's Quickstart. The proof's own jobs are judged by its proof.json, never by
// their colour (an excused timing miss leaves a part red while the proof
// passes); `flakes` reports and gates nothing.
var nightlyRunJobs = []string{"vuln", "vuln-js", "vuln-images", "release-notes", "cdi-hook-table", "quickstart"}

// verifyNightlyOf is release.yml's nightly check: the release is not tagged
// while the nightly of its commit is red (AGENTS.md §11).
func verifyNightlyOf(nightlyDir, commit, jobsFile string) int {
	tree, err := gitOut("rev-parse", "--verify", "--quiet", commit+"^{tree}")
	if err != nil {
		fmt.Printf("release-nightly: the tree of %s cannot be read: %v\n", commit, err)
		return 1
	}
	jobs, err := readNightlyJobs(jobsFile)
	if err != nil {
		fmt.Printf("release-nightly: %v\n", err)
		return 1
	}
	if problems := nightlyReleaseProblems(nightlyDir, strings.TrimSpace(tree), jobs); len(problems) > 0 {
		fmt.Printf("release-nightly: the nightly of %s did not pass; a release of it is not tagged until a later nightly of it passes (dispatch one: gh workflow run nightly.yml --ref develop, or on the release's candidate branch):\n", short(commit))
		for _, p := range problems {
			fmt.Println("  -", p)
		}
		return 1
	}
	fmt.Printf("release-nightly: %s is a passing nightly proof of %s (tree %s), and its run's %s passed.\n",
		nightlyDir, short(commit), short(strings.TrimSpace(tree)),
		strings.Join(nightlyRunJobs[:len(nightlyRunJobs)-1], ", ")+" and "+nightlyRunJobs[len(nightlyRunJobs)-1])
	return 0
}

// readNightlyJobs reads `name<TAB>conclusion` lines, as `gh run view --json
// jobs` prints them through release.yml's jq.
func readNightlyJobs(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the nightly run's jobs: %w", err)
	}
	jobs := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if line == "" {
			continue
		}
		name, conclusion, ok := strings.Cut(line, "\t")
		if !ok {
			return nil, fmt.Errorf("the nightly run's jobs: %q is not name<TAB>conclusion", line)
		}
		jobs[name] = conclusion
	}
	return jobs, nil
}

// nightlyReleaseProblems is verifyNightlyOf's rule, pure: a passing nightly
// proof of the release commit's tree, and every job of nightlyRunJobs
// concluded success in the run that made it. A release always asks for one,
// so no directory is a refusal.
func nightlyReleaseProblems(nightlyDir, tree string, jobs map[string]string) []string {
	if nightlyDir == "" {
		return []string{"no nightly proof was named"}
	}
	p := nightlyProofOfTreeProblems(nightlyDir, tree, "the release commit's tree")
	for _, name := range nightlyRunJobs {
		switch c, ok := jobs[name]; {
		case !ok:
			p = append(p, "the nightly run has no "+name+" job")
		case c != "success":
			p = append(p, fmt.Sprintf("the nightly run's %s job concluded %s", name, orDash(c)))
		}
	}
	return p
}

// maxQuarantineAgeDays is how old a proof's quarantine check date may be: the
// merged proof artifact's private retention (docs/PROOFS.md §7), so a proof
// older than the artifact that carries it is not judged by a stale review-by
// date.
const maxQuarantineAgeDays = 30

// quarantineAgeProblem refuses a proof whose quarantine list was checked more
// than maxQuarantineAgeDays before today. time.Now is allowed here, in verify,
// and never in the merger.
func quarantineAgeProblem(r proofRecord, today time.Time) string {
	if r.Quarantine == nil || r.Quarantine.CheckedOn == "" {
		// A merge gate's proof always records when its quarantine list was
		// checked; an absent date cannot be judged, so it is not fresh.
		if r.Tier == "full" || r.Tier == "release" {
			return "it records no quarantine check date: prove the candidate again"
		}
		return ""
	}
	on, err := time.Parse("2006-01-02", r.Quarantine.CheckedOn)
	if err != nil {
		return fmt.Sprintf("its quarantine check date %q is not a date", r.Quarantine.CheckedOn)
	}
	if age := int(today.Sub(on).Hours() / 24); age > maxQuarantineAgeDays {
		return fmt.Sprintf("its quarantine list was checked on %s, %d days ago (more than %d): prove the candidate again", r.Quarantine.CheckedOn, age, maxQuarantineAgeDays)
	}
	return ""
}

func verifyProblems(r proofRecord, headTree, parent, tip, status, branch string) []string {
	var p []string
	if msg := quarantineAgeProblem(r, todayUTC()); msg != "" {
		p = append(p, msg)
	}
	if r.Tier != "full" {
		p = append(p, "it is a "+orDash(r.Tier)+" proof; only a full proof gates a merge")
	}
	if r.Result != "pass" {
		p = append(p, "its result is "+orDash(r.Result))
	}
	if !r.MergeEligible {
		p = append(p, "it is not merge-eligible: "+strings.Join(r.Ineligible, "; "))
	}
	if r.Tree != headTree {
		p = append(p, fmt.Sprintf("it proved tree %s, and HEAD's tree is %s", orDash(r.Tree), headTree))
	}
	if strings.TrimSpace(status) != "" {
		p = append(p, "the worktree is not clean")
	}
	if r.BaseCommit == "" || r.BaseCommit != tip {
		p = append(p, fmt.Sprintf("it diffed against %s, not %s's current tip (%s), so whether the observability gate was due was decided against another base: prove the candidate again", orDash(short(r.BaseCommit)), branch, orDash(short(tip))))
	}
	if parent == "" || parent != tip {
		p = append(p, fmt.Sprintf("HEAD^1 (%s) is not %s's current tip (%s): rebuild the candidate on it and prove it again", orDash(short(parent)), branch, orDash(short(tip))))
	}
	p = append(p, protoProofProblems(r, "merge-check")...)
	return p
}

// protoProofProblems holds a full or release proof to the proto gate's
// recorded base set: both the proof's recorded proto_bases and the sha256 the
// proto gate recorded of the canonical bytes it checked must be present and
// equal, the set must be for the proved commit, and the recorded entries must
// be well formed and unique. Local tag resolution and recomputation of the
// required base set are protoProofBindingProblems. Nightly and GPU-host proofs
// have no proto gate and are not held to it.
func protoProofProblems(r proofRecord, who string) []string {
	p := protoProofHeaderProblems(r, who)
	if len(p) == 0 && hexIDRE.MatchString(r.Commit) && r.ProtoBases.At == r.Commit {
		p = append(p, protoProofBindingProblems(r, "")...)
	}
	return p
}

// protoProofHeaderProblems is protoProofProblems without the local git tag and
// ancestry binding: the recorded set, its proved commit, its canonical hash
// tie to the proto gate, and its entries. The merger uses this and then
// checkProtoMergeBases compares the recorded set with the fresh set computed
// at merge time; verify adds the local binding and can compare with origin's
// recomputed set.
func protoProofHeaderProblems(r proofRecord, who string) []string {
	if r.Tier != tierFull && r.Tier != tierRelease {
		return nil
	}
	if r.ProtoBases == nil || len(r.ProtoBases.Bases) == 0 || strings.TrimSpace(r.ProtoBases.At) == "" {
		return []string{"it records no proto_bases: the proto gate's base set is missing or empty"}
	}
	var p []string
	if r.Commit == "" {
		p = append(p, "it records no proved commit to bind proto_bases.at to")
	} else if r.ProtoBases.At != r.Commit {
		p = append(p, fmt.Sprintf("proto_bases.at is %s, not the proved commit %s", r.ProtoBases.At, r.Commit))
	}
	seen := map[string]bool{}
	for _, pb := range r.ProtoBases.Bases {
		if !releaseTagNameRE.MatchString(pb.Tag) {
			p = append(p, fmt.Sprintf("proto_bases names tag %q, which is not vMAJOR.MINOR.PATCH", pb.Tag))
		}
		if seen[pb.Tag] {
			p = append(p, fmt.Sprintf("proto_bases lists tag %s twice", pb.Tag))
		}
		seen[pb.Tag] = true
	}
	canonical, err := canonicalProtoBasesJSON(*r.ProtoBases)
	if err != nil {
		p = append(p, "the recorded proto_bases cannot be hashed: "+err.Error())
		return p
	}
	sum := sha256.Sum256(canonical)
	want := hex.EncodeToString(sum[:])
	var got []string
	for _, g := range r.Gates {
		if g.Gate == "proto" {
			got = append(got, g.ProtoBasesSHA256)
		}
	}
	if len(got) == 0 {
		p = append(p, "the proto gate did not record the base set it checked")
	}
	for _, h := range got {
		if h == "" {
			p = append(p, "the proto gate recorded no checked-set sha256")
			continue
		}
		if h != want {
			p = append(p, fmt.Sprintf("the proto gate checked a different base set (%s) than the proof's recorded proto_bases (%s)", short(h), short(want)))
		}
	}
	return p
}

// protoProofBindingProblems binds the recorded proto base set to the proved
// commit and to local git: proto_bases.at must name the proved commit, every
// recorded release tag must resolve locally to the recorded peeled commit, and
// the recorded base set must equal the set computed from local release tags and
// ancestry for the proved commit. A release tag not fetched locally is outside
// this local check; make merge-check's origin recomputation covers that.
func protoProofBindingProblems(r proofRecord, dir string) []string {
	if r.Tier != tierFull && r.Tier != tierRelease || r.ProtoBases == nil || len(r.ProtoBases.Bases) == 0 || r.Commit == "" {
		return nil
	}
	var p []string
	shallow, scode, sstderr, serr := localGit(dir, "rev-parse", "--is-shallow-repository")
	if serr != nil || scode != 0 {
		p = append(p, fmt.Sprintf("cannot tell whether the repository is shallow for proto_bases: %v %s", serr, strings.TrimSpace(sstderr)))
	} else if strings.TrimSpace(shallow) == "true" {
		p = append(p, "the repository is shallow: proto_bases ancestry cannot be checked; fetch the full history")
	}
	atOut, code, stderr, err := localGit(dir, "rev-parse", "--verify", "--quiet", r.ProtoBases.At+"^{commit}")
	if err != nil || code != 0 {
		msg := fmt.Sprintf("proto_bases.at %s does not resolve to a local commit", r.ProtoBases.At)
		if s := strings.TrimSpace(stderr); s != "" {
			msg += ": " + s
		} else if err != nil {
			msg += ": " + err.Error()
		}
		p = append(p, msg)
	} else if resolved := strings.TrimSpace(atOut); resolved != r.Commit {
		p = append(p, fmt.Sprintf("proto_bases.at %s resolves to %s, not the proved commit %s", r.ProtoBases.At, resolved, r.Commit))
	}
	for _, pb := range r.ProtoBases.Bases {
		out, code, _, err := localGit(dir, "rev-parse", "--verify", "--quiet", "refs/tags/"+pb.Tag+"^{commit}")
		if err != nil || code != 0 {
			p = append(p, fmt.Sprintf("recorded proto base tag %s is not a local release tag", pb.Tag))
			continue
		}
		if local := strings.TrimSpace(out); local != pb.Commit {
			p = append(p, fmt.Sprintf("recorded proto base tag %s peels to %s, not its recorded commit %s", pb.Tag, local, pb.Commit))
		}
	}
	tags, err := localProtoReleaseTags(dir)
	if err != nil {
		p = append(p, "local release tags cannot be read to check the proto base set: "+err.Error())
		return p
	}
	expected, _, err := computeProtoBases(dir, r.Commit, tags)
	if err != nil {
		p = append(p, fmt.Sprintf("the required proto base set for %s cannot be computed from local release tags: %v", short(r.Commit), err))
		return p
	}
	if !sameProtoBases(expected.Bases, r.ProtoBases.Bases) {
		p = append(p, fmt.Sprintf("the required proto base set for %s is %s, and the proof records %s", short(r.Commit), formatProtoBases(expected.Bases), formatProtoBases(r.ProtoBases.Bases)))
	}
	return p
}

// localProtoReleaseTags lists the local vMAJOR.MINOR.PATCH tags, peeled to
// their commits, in the shape computeProtoBases reads.
func localProtoReleaseTags(dir string) ([]remoteReleaseTag, error) {
	g := releaseGit{dir: dir}
	tags, err := g.listReleaseTags()
	if err != nil {
		return nil, err
	}
	out := make([]remoteReleaseTag, 0, len(tags))
	for _, t := range tags {
		out = append(out, remoteReleaseTag{Tag: t.Name(), Commit: t.Commit, Ver: t.Version})
	}
	return out, nil
}

func sameProtoBases(a, b []protoBase) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]string, len(a))
	for _, pb := range a {
		m[pb.Tag] = pb.Commit
	}
	for _, pb := range b {
		if m[pb.Tag] != pb.Commit {
			return false
		}
	}
	return true
}

func formatProtoBases(bases []protoBase) string {
	if len(bases) == 0 {
		return "none"
	}
	parts := make([]string, len(bases))
	for i, pb := range bases {
		parts[i] = pb.Tag + "=" + short(pb.Commit)
	}
	return strings.Join(parts, ", ")
}

// protoBasesOriginProblems compares a proof's recorded base set with the set
// recomputed from origin by the caller (make merge-check's precheck). It binds
// the tag/commit pairs, not proto_bases.at, so a proof whose commit message was
// amended with the same tree stays valid while a changed required set does not.
func protoBasesOriginProblems(r proofRecord, expected protoBasesFile) []string {
	if r.Tier != tierFull && r.Tier != tierRelease {
		return nil
	}
	if r.ProtoBases == nil || len(r.ProtoBases.Bases) == 0 {
		return []string{"it records no proto_bases to compare with origin's required base set"}
	}
	if len(expected.Bases) == 0 {
		return []string{"the origin proto base set is empty"}
	}
	if !sameProtoBases(expected.Bases, r.ProtoBases.Bases) {
		return []string{fmt.Sprintf("the required proto base set from origin is %s, and the proof records %s", formatProtoBases(expected.Bases), formatProtoBases(r.ProtoBases.Bases))}
	}
	return nil
}

// candidateCommitProblems holds a candidate to what develop takes: one commit, a
// squash whatever branches it folds, with a Conventional Commit for its subject.
// Its tree is untouched by either fix, so a proof of it still stands.
func candidateCommitProblems(parents []string, subject, branch string) []string {
	var p []string
	if len(parents) > 1 {
		p = append(p, fmt.Sprintf("HEAD has %d parents, and %s moves by one squash commit: git reset --soft %s && git commit folds it into one and keeps the tree the proof is bound to", len(parents), branch, branch))
	}
	if _, err := parseConventionalTitle(subject); err != nil {
		p = append(p, fmt.Sprintf("HEAD's subject is not a Conventional Commit: %v; git commit --amend keeps the tree the proof is bound to", err))
	}
	return p
}

func mustGit(args ...string) string {
	out, err := exec.Command("git", args...).Output()
	if err != nil {
		return ""
	}
	return string(out)
}

// composeTemporal reads the temporal service's image and command from
// `docker compose config --format json`.
func composeTemporal(b []byte) (image string, args []string, err error) {
	var doc struct {
		Services map[string]struct {
			Image   string             `json:"image"`
			Command stablejson.RawJSON `json:"command"`
		} `json:"services"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return "", nil, err
	}
	svc, ok := doc.Services["temporal"]
	if !ok || svc.Image == "" {
		return "", nil, fmt.Errorf("the compose file has no temporal service with an image")
	}
	if len(svc.Command) > 0 && string(svc.Command) != "null" {
		if err := json.Unmarshal(svc.Command, &args); err != nil {
			var s string
			if json.Unmarshal(svc.Command, &s) != nil {
				return "", nil, fmt.Errorf("temporal command: %v", err)
			}
			args = strings.Fields(s)
		}
	}
	return svc.Image, args, nil
}

func cmdTemporalArgs(args []string) int {
	fs := flag.NewFlagSet("temporal-args", flag.ContinueOnError)
	compose := fs.String("compose", "deploy/docker-compose.yml", "the compose file")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	out, err := exec.Command("docker", "compose", "-f", *compose, "config", "--format", "json").Output()
	if err != nil {
		fmt.Fprintln(os.Stderr, "proofrun temporal-args: docker compose config:", err)
		return 1
	}
	image, cargs, err := composeTemporal(out)
	if err != nil {
		fmt.Fprintln(os.Stderr, "proofrun temporal-args:", err)
		return 1
	}
	fmt.Println(image)
	for _, a := range cargs {
		fmt.Println(a)
	}
	return 0
}

func cmdCosts(args []string) int {
	fs := flag.NewFlagSet("costs", flag.ContinueOnError)
	var from multiFlag
	fs.Var(&from, "from", "a full, release or nightly proof's directory, or a merged CI proof's (repeatable; each test's cost is the median over the sources that measured it, a spec file's wall comes from the last source that measured it)")
	costsOut := fs.String("costs-out", "scripts/proof-test-costs.tsv", "where to write the cost ledger (its committed rows are kept where no source measured)")
	uiCostsOut := fs.String("ui-costs-out", "scripts/proof-ui-costs.tsv", "where to write the spec files' measured walls")
	runID := fs.String("run-id", "", "the GitHub run a single merged CI proof came from: GitHub confirms it (workflow, repository, commit, proof job) before any cost is read")
	repo := fs.String("repo", "", "the repository of -run-id, owner/name (default: the one gh resolves)")
	allowUnlanded := fs.Bool("allow-unlanded", false, "accept a -run-id proof whose tree is not a tree of develop (costs from a branch proof)")
	if err := fs.Parse(args); err != nil || len(from) == 0 {
		fmt.Fprintln(os.Stderr, "proofrun costs -from proof/<name> [-from proof/<newer>]... [-run-id N [-repo owner/name] [-allow-unlanded]]")
		return 2
	}
	var sources []costSource
	for _, dir := range from {
		src, err := readCostSource(dir)
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun costs:", err)
			return 2
		}
		sources = append(sources, src)
	}
	// A proof made by GitHub is read only once GitHub confirms its run.
	var ciSources []*costSource
	for i := range sources {
		if sources[i].ci {
			ciSources = append(ciSources, &sources[i])
		}
	}
	switch {
	case len(ciSources) > 1:
		fmt.Fprintln(os.Stderr, "proofrun costs: one CI proof at a time: -run-id names one run")
		return 2
	case len(ciSources) == 1 && *runID == "":
		fmt.Fprintf(os.Stderr, "proofrun costs: %s is a CI proof: give -run-id so GitHub confirms its run\n", ciSources[0].dir)
		return 2
	case len(ciSources) == 0 && *runID != "":
		fmt.Fprintln(os.Stderr, "proofrun costs: -run-id names a CI proof, and none of the sources is one")
		return 2
	case len(ciSources) == 1:
		if err := verifyCostSource(ciSources[0], *runID, *repo, *allowUnlanded); err != nil {
			fmt.Fprintln(os.Stderr, "proofrun costs:", err)
			return 2
		}
	}
	committed, err := readCosts(*costsOut)
	if err != nil {
		fmt.Fprintln(os.Stderr, "proofrun costs:", err)
		return 2
	}
	lines, notes := mergeCosts(committed, sources)
	if len(lines) == 0 {
		fmt.Fprintln(os.Stderr, "proofrun costs: no measured test")
		return 2
	}
	var names []string
	for _, src := range sources {
		names = append(names, src.name)
	}
	source := strings.Join(names, "; ")
	for _, n := range notes {
		fmt.Println("note:", n)
	}
	// Everything is decided and rendered before either file is written, so a
	// refusal leaves both as they were; each write goes through a temporary
	// file, so a failed one leaves its own file as it was.
	var costsBuf bytes.Buffer
	writeCosts(&costsBuf, append([]costLine{}, lines...), source)
	for _, n := range notes {
		fmt.Fprintf(&costsBuf, "# note: %s\n", n)
	}
	var uiFiles [][]uiFileEntry
	var uiNames []string
	for _, src := range sources {
		files, why := uiFilesFrom(src.dir, src.ci)
		if len(files) == 0 {
			fmt.Printf("%s: %s\n", src.name, why)
			continue
		}
		if err := validUIFiles(files); err != nil {
			fmt.Fprintf(os.Stderr, "proofrun costs: %s: %v\n", src.dir, err)
			return 2
		}
		uiFiles = append(uiFiles, files)
		uiNames = append(uiNames, src.name)
	}
	var uiBuf bytes.Buffer
	uiCount := 0
	if len(uiFiles) > 0 {
		committedUI, _, err := readUICosts(*uiCostsOut)
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun costs:", err)
			return 2
		}
		root, err := repoRoot()
		if err == nil {
			if fi, serr := os.Stat(filepath.Join(root, "ui", "e2e")); serr != nil || !fi.IsDir() {
				err = fmt.Errorf("%s has no ui/e2e directory: run this from the repository", root)
			}
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "proofrun costs:", err)
			return 2
		}
		merged, uiNotes := mergeUIFiles(committedUI, uiFiles, func(f string) bool {
			_, err := os.Stat(filepath.Join(root, "ui", "e2e", f))
			return err == nil
		})
		for _, n := range uiNotes {
			fmt.Println("note:", n)
		}
		if err := validUIFiles(merged); err != nil {
			fmt.Fprintln(os.Stderr, "proofrun costs:", err)
			return 2
		}
		writeUICosts(&uiBuf, merged, strings.Join(uiNames, "; "))
		uiCount = len(merged)
	}
	if err := writeFileAtomic(*costsOut, func(w io.Writer) error { _, err := w.Write(costsBuf.Bytes()); return err }); err != nil {
		fmt.Fprintln(os.Stderr, "proofrun costs:", err)
		return 2
	}
	fmt.Printf("wrote %s from %s (%d tests)\n", *costsOut, source, len(lines))
	if uiCount == 0 {
		fmt.Printf("left %s as it is: no source has a Playwright ledger with file walls\n", *uiCostsOut)
		return 0
	}
	if err := writeFileAtomic(*uiCostsOut, func(w io.Writer) error { _, err := w.Write(uiBuf.Bytes()); return err }); err != nil {
		fmt.Fprintln(os.Stderr, "proofrun costs:", err)
		return 2
	}
	fmt.Printf("wrote %s from %s (%d spec files)\n", *uiCostsOut, strings.Join(uiNames, "; "), uiCount)
	return 0
}

// verifyCostSource has GitHub confirm that src is the CI proof of run id, and
// records the run in the source's name, which heads both files.
func verifyCostSource(src *costSource, id, repo string, allowUnlanded bool) error {
	var rec proofRecord
	if err := readJSON(filepath.Join(src.dir, "proof.json"), &rec); err != nil {
		return fmt.Errorf("%s: %w", src.dir, err)
	}
	if repo == "" {
		out, err := exec.Command("gh", "repo", "view", "--json", "nameWithOwner", "-q", ".nameWithOwner").Output()
		if err != nil {
			return fmt.Errorf("gh repo view: %w", withStderr(err))
		}
		repo = strings.TrimSpace(string(out))
	}
	if rec.CI == nil {
		return fmt.Errorf("%s: the proof records no CI run", src.dir)
	}
	if err := validRunArgs(id, repo); err != nil {
		return err
	}
	info, err := fetchRunInfo(repo, id, rec.CI.Attempt)
	if err != nil {
		return err
	}
	if !strings.EqualFold(info.Repo, repo) {
		return fmt.Errorf("run %s belongs to %q, not %q", id, info.Repo, repo)
	}
	onDevelop, err := treeOnDevelop(rec.Tree)
	if err != nil {
		return err
	}
	if err := verifyCIRun(info, id, rec, onDevelop, allowUnlanded); err != nil {
		return err
	}
	src.name += fmt.Sprintf(", GitHub run %s", id)
	if !onDevelop {
		src.name += ", tree not yet on develop"
	}
	return nil
}

// costSource is one proof a costs refresh reads: what it measured, and what
// its plan listed.
type costSource struct {
	dir, name string
	measured  []costLine
	// listed is every test the source's plan lists (packages[].listed); for
	// a format-1 plan, or none, the source's ledger entries.
	listed   map[testKey]bool
	fallback bool
	// ci is a merged CI proof: its proof.json records a GitHub run.
	ci bool
	// failed is every test the source ran and failed: it has no row from it.
	failed []testKey
}

// readCostSource reads one source directory: a local proof, or a merged CI
// proof whose plan is under parts/.
func readCostSource(dir string) (costSource, error) {
	src := costSource{dir: dir, name: filepath.Base(dir), listed: map[testKey]bool{}}
	var r proofRecord
	rerr := readJSON(filepath.Join(dir, "proof.json"), &r)
	if _, statErr := os.Stat(filepath.Join(dir, "proof.json")); statErr == nil && rerr != nil {
		return src, fmt.Errorf("%s: proof.json cannot be read: %v", dir, rerr)
	}
	if rerr == nil {
		if r.Tier != tierFull && r.Tier != tierRelease && r.Tier != tierNightly {
			return src, fmt.Errorf("%s: only a full, release or nightly proof measures tests in full; this is a %s proof", dir, r.Tier)
		}
		src.name = fmt.Sprintf("proof/%s (commit %s)", r.Name, short(r.Commit))
		src.ci = r.CI != nil
	}
	// A merged CI proof has its parts beside it: a directory that has them is
	// read as GitHub's, whatever its proof.json says about itself.
	if fi, err := os.Stat(filepath.Join(dir, "parts")); err == nil && fi.IsDir() {
		src.ci = true
	}
	var l ledger
	if err := readJSON(filepath.Join(dir, "integration-tests.json"), &l); err == nil {
		src.measured, src.failed = costsFromLedgerFailed(l)
		for _, e := range l.Tests {
			if e.Outcome != "deferred" {
				src.listed[testKey{e.Package, e.Test}] = true
			}
		}
	} else {
		f, err := os.Open(filepath.Join(dir, "integration.log"))
		if err != nil {
			return src, fmt.Errorf("%s: neither integration-tests.json nor integration.log: %v", dir, err)
		}
		defer f.Close()
		if src.measured, err = costsFromGoTestLog(f); err != nil {
			return src, err
		}
		for _, c := range src.measured {
			src.listed[testKey{c.Package, c.Test}] = true
		}
		if src.name == filepath.Base(dir) {
			src.name = "proof/" + src.name + readmeCommit(filepath.Join(dir, "README.md"))
		}
	}
	for _, c := range src.measured {
		if err := validCostLine(c); err != nil {
			return src, fmt.Errorf("%s: %v", dir, err)
		}
	}
	if listed, ok := planListing(dir); ok {
		src.listed = listed
	} else {
		src.fallback = true
	}
	return src, nil
}

// planListing reads a source's format-2 plan (beside it, or in a merged CI
// proof's parts/) and returns every test its packages list. A format-1 plan
// (a bare array of jobs) or no plan lists nothing.
func planListing(dir string) (map[testKey]bool, bool) {
	candidates := []string{filepath.Join(dir, "integration-plan.json")}
	if more, err := filepath.Glob(filepath.Join(dir, "parts", "*", "integration-plan.json")); err == nil {
		candidates = append(candidates, more...)
	}
	for _, file := range candidates {
		b, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		if t := strings.TrimSpace(string(b)); strings.HasPrefix(t, "[") {
			return nil, false
		}
		var p integrationPlan
		if json.Unmarshal(b, &p) != nil || p.Format != planFormat {
			continue
		}
		listed := map[testKey]bool{}
		for _, pk := range p.Packages {
			for _, t := range pk.Listed {
				listed[testKey{pk.ImportPath, t}] = true
			}
		}
		return listed, true
	}
	return nil, false
}

// mergeCosts is the costs refresh (plan §2.1, costs): per test, every
// source that measured it counts and its cost is the median of their
// measurements; a test some source's plan lists and no source measured keeps its committed row; a committed test no source lists is
// dropped, because it no longer exists. So a nightly proof alone rewrites only
// the rows it measured.
func mergeCosts(committed costs, sources []costSource) ([]costLine, []string) {
	var notes []string
	all := map[testKey][]float64{}
	listed := map[testKey]bool{}
	for _, src := range sources {
		for _, c := range src.measured {
			k := testKey{c.Package, c.Test}
			all[k] = append(all[k], c.Seconds)
		}
		for k := range src.listed {
			listed[k] = true
		}
		if src.fallback {
			notes = append(notes, src.name+" has no format-2 plan: the tests it lists are its ledger's entries")
		}
	}
	// A failed test has no row from the source that failed it. It is noted
	// only when no source measured it at all, because otherwise the others'
	// median is its cost.
	for _, src := range sources {
		for _, k := range src.failed {
			if _, ok := all[k]; ok {
				continue
			}
			if _, ok := committed[k]; ok {
				notes = append(notes, fmt.Sprintf("%s: %s failed in %s: it keeps its older cost", k.Package, k.Test, src.name))
			} else {
				notes = append(notes, fmt.Sprintf("%s: %s failed in %s and has no older cost: it stays unmeasured", k.Package, k.Test, src.name))
			}
		}
	}
	measured := map[testKey]float64{}
	for k, v := range all {
		measured[k] = medianSeconds(v)
	}
	var out []costLine
	for k := range listed {
		if s, ok := measured[k]; ok {
			out = append(out, costLine{k.Package, k.Test, s})
		} else if s, ok := committed[k]; ok {
			out = append(out, costLine{k.Package, k.Test, s})
		}
	}
	for k, s := range measured {
		if !listed[k] {
			out = append(out, costLine{k.Package, k.Test, s})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Package != out[j].Package {
			return out[i].Package < out[j].Package
		}
		return out[i].Test < out[j].Test
	})
	return out, notes
}

// readmeCommit finds "- commit: <sha>" in a proof README written before
// proof.json existed, as " (commit <short sha>)".
func readmeCommit(file string) string {
	b, err := os.ReadFile(file)
	if err != nil {
		return ""
	}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "- commit: ") {
			f := strings.Fields(strings.TrimPrefix(l, "- commit: "))
			if len(f) > 0 {
				return " (commit " + short(f[0]) + ")"
			}
		}
	}
	return ""
}
