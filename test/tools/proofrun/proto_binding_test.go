package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

type bindingFixture struct {
	repo               *protoBasesRepo
	c0, c1, side, head string
}

func newBindingFixture(t *testing.T) bindingFixture {
	t.Helper()
	r := newProtoBasesRepo(t)
	c0 := r.commit("a")
	r.tag("v0.4.0", c0)
	r.git("checkout", "-q", "-b", "side")
	side := r.commit("side")
	r.tag("v0.4.2", side)
	r.git("checkout", "-q", "develop")
	c1 := r.commit("b")
	r.tag("v0.4.1", c1)
	head := r.commit("head")
	return bindingFixture{repo: r, c0: c0, c1: c1, side: side, head: head}
}

func proofWithProtoBases(commit string, bases []protoBase) proofRecord {
	r := passingFull()
	r.Commit = commit
	r.ProtoBases = &protoBasesFile{At: commit, Bases: bases}
	for i := range r.Gates {
		if r.Gates[i].Gate == "proto" {
			r.Gates[i].ProtoBasesSHA256 = testProtoHash(r.ProtoBases)
		}
	}
	return r
}

func TestVerify_ProtoBasesBindToProofCommitAndTags(t *testing.T) {
	goodBases := func(f bindingFixture) []protoBase {
		return []protoBase{{Tag: "v0.4.1", Commit: f.c1}, {Tag: "v0.4.2", Commit: f.side}}
	}
	t.Run("the set for the proved commit passes", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, goodBases(f))
		if p := protoProofProblems(r, "test"); len(p) != 0 {
			t.Fatalf("pure problems: %v", p)
		}
		if p := protoProofBindingProblems(r, ""); len(p) != 0 {
			t.Fatalf("binding problems: %v", p)
		}
	})
	t.Run("wrong at is refused", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, goodBases(f))
		r.ProtoBases.At = f.c1
		r.Gates = append([]gateRecord{}, r.Gates...)
		for i := range r.Gates {
			if r.Gates[i].Gate == "proto" {
				r.Gates[i].ProtoBasesSHA256 = testProtoHash(r.ProtoBases)
			}
		}
		p := strings.Join(protoProofProblems(r, "test"), "\n")
		if !strings.Contains(p, "proto_bases.at is "+f.c1+", not the proved commit "+f.head) {
			t.Errorf("wrong at not refused: %q", p)
		}
		if q := strings.Join(protoProofBindingProblems(r, ""), "\n"); !strings.Contains(q, "not the proved commit") {
			t.Errorf("binding wrong at not refused: %q", q)
		}
	})
	t.Run("tag to commit mismatch is refused", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, []protoBase{{Tag: "v0.4.1", Commit: f.c0}, {Tag: "v0.4.2", Commit: f.side}})
		if p := strings.Join(protoProofProblems(r, "test"), "\n"); !strings.Contains(p, "peels to "+f.c1+", not its recorded commit "+f.c0) {
			t.Fatalf("protoProofProblems did not refuse the tag/commit mismatch: %q", p)
		}
		p := strings.Join(protoProofBindingProblems(r, ""), "\n")
		if !strings.Contains(p, "peels to "+f.c1+", not its recorded commit "+f.c0) {
			t.Errorf("tag/commit mismatch not refused: %q", p)
		}
	})
	t.Run("a missing base is refused", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, []protoBase{{Tag: "v0.4.1", Commit: f.c1}})
		p := strings.Join(protoProofBindingProblems(r, ""), "\n")
		if !strings.Contains(p, "required proto base set") || !strings.Contains(p, "v0.4.2") {
			t.Errorf("missing base not refused: %q", p)
		}
	})
	t.Run("a missing local tag is refused", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, goodBases(f))
		f.repo.git("tag", "-d", "v0.4.1")
		p := strings.Join(protoProofBindingProblems(r, ""), "\n")
		if !strings.Contains(p, "recorded proto base tag v0.4.1 is not a local release tag") {
			t.Errorf("missing local tag not refused: %q", p)
		}
	})
	t.Run("a moved local tag is refused", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, goodBases(f))
		f.repo.git("tag", "-f", "-a", "v0.4.1", "-m", "moved", f.c0)
		p := strings.Join(protoProofBindingProblems(r, ""), "\n")
		if !strings.Contains(p, "recorded proto base tag v0.4.1 peels to "+f.c0+", not its recorded commit "+f.c1) {
			t.Errorf("moved local tag not refused: %q", p)
		}
	})
	t.Run("a newer release tag changes the set and is refused", func(t *testing.T) {
		f := newBindingFixture(t)
		t.Chdir(f.repo.dir)
		r := proofWithProtoBases(f.head, goodBases(f))
		f.repo.git("checkout", "-q", "-b", "side2", f.c0)
		c3 := f.repo.commit("side2")
		f.repo.tag("v0.4.3", c3)
		p := strings.Join(protoProofBindingProblems(r, ""), "\n")
		if !strings.Contains(p, "required proto base set") || !strings.Contains(p, "v0.4.3") {
			t.Errorf("changed base set not refused: %q", p)
		}
	})
}

func TestVerify_ProtoBasesChangedFromOriginAreRefused(t *testing.T) {
	r := passingFull()
	same := protoBasesFile{At: r.Commit, Bases: []protoBase{{Tag: "v0.4.0", Commit: testProtoBaseCommit}}}
	if p := protoBasesOriginProblems(r, same); len(p) != 0 {
		t.Errorf("matching origin set refused: %v", p)
	}
	changed := protoBasesFile{At: r.Commit, Bases: []protoBase{
		{Tag: "v0.4.0", Commit: testProtoBaseCommit},
		{Tag: "v0.4.1", Commit: "c2"},
	}}
	if p := strings.Join(protoBasesOriginProblems(r, changed), "\n"); !strings.Contains(p, "required proto base set from origin") || !strings.Contains(p, "v0.4.1") {
		t.Errorf("changed origin set accepted: %q", p)
	}

	// Through cmdVerify -proto-bases: the same set passes, a newer release tag
	// at origin refuses the proof.
	sq := newSquashRepo(t)
	sq.branch("feature")
	featureTree := sq.git("rev-parse", "feature^{tree}")
	sq.squashOne("feature", "feat(engine): a thing")
	proof := sq.proof(featureTree)
	t.Chdir(sq.dir)
	head := sq.git("rev-parse", "HEAD^{commit}")
	tagCommit := sq.git("rev-parse", "v0.4.0^{commit}")
	write := func(name string, bs []protoBase) string {
		p := filepath.Join(t.TempDir(), name)
		must.OK(t, writeJSON(p, protoBasesFile{At: head, Bases: bs}))
		return p
	}
	if code := cmdVerify([]string{"-proof", proof, "-proto-bases", write("same.json", []protoBase{{Tag: "v0.4.0", Commit: tagCommit}})}); code != 0 {
		t.Errorf("verify with matching origin proto-bases exited %d, want 0", code)
	}
	changedFile := write("changed.json", []protoBase{{Tag: "v0.4.0", Commit: tagCommit}, {Tag: "v0.4.1", Commit: head}})
	if code := cmdVerify([]string{"-proof", proof, "-proto-bases", changedFile}); code != 1 {
		t.Errorf("verify with changed origin proto-bases exited %d, want 1", code)
	}
}

func TestProtoCheck_TagCommitMismatchIsInfrastructure(t *testing.T) {
	f := newProtoCheckFixture(t)
	f.writeImage("tree", orkerTestImage(t, true, false, true))
	f.writeImage("base-v0.4.0", orkerTestImage(t, true, false, true))
	writeFileT(t, filepath.Join(f.root, "note"), "second")
	runGitT(t, f.root, "add", "note")
	runGitT(t, f.root, "commit", "-q", "-m", "second")
	c2 := runGitT(t, f.root, "rev-parse", "HEAD^{commit}")
	p := filepath.Join(t.TempDir(), "bases.json")
	writeFileT(t, p, `{"at":"`+c2+`","bases":[{"tag":"v0.4.0","commit":"`+c2+`"}]}`)
	if code := runProtoCheck(f.options(p)); code != 3 {
		t.Errorf("a recorded tag whose local tag peels elsewhere exited %d, want 3", code)
	}
}

func TestMerge_RefusesUnboundProtoBaseSet(t *testing.T) {
	f := newMergeFixture(t, tierFull, false)
	f.plan.ProtoBases.At = "wrong-commit"
	f.protoBases = f.plan.ProtoBases
	f.save()
	f.writeLocal(passingIntegration())
	r, code := f.merge()
	if code == 0 || r.Result != "fail" {
		t.Fatalf("merge with wrong proto_bases.at: code %d result %s (%v)", code, r.Result, r.Ineligible)
	}
	if !strings.Contains(strings.Join(r.Ineligible, "\n"), "proto_bases.at is wrong-commit, not the proved commit") {
		t.Errorf("merge did not refuse the unbound base set: %v", r.Ineligible)
	}
}

func ciMergeFixture(t *testing.T) *mergeFixture {
	t.Helper()
	f := newMergeFixture(t, tierFull, true)
	f.writeCI()
	f.writeShard(1, []entry{passEntry("TestA")}, nil, 1)
	f.writeShard(2, []entry{passEntry("TestB")}, nil, 1)
	return f
}

func TestMerge_CIProofChecksFreshProtoBaseSet(t *testing.T) {
	t.Run("consistent fresh set passes", func(t *testing.T) {
		f := ciMergeFixture(t)
		r, code := f.merge("-ci-run-id", "4242", "-ci-attempt", "1", "-ci-event", "push", "-ci-url", "https://github.com/o/r/actions/runs/4242")
		if code != 0 || r.Result != "pass" {
			t.Fatalf("CI merge with matching fresh bases: code %d result %s (%v)", code, r.Result, r.Ineligible)
		}
	})
	t.Run("a release tag published during the proof refuses the stale set", func(t *testing.T) {
		f := ciMergeFixture(t)
		stale := protoBasesFile{At: f.plan.Commit, Bases: []protoBase{
			{Tag: "v0.4.0", Commit: testProtoBaseCommit},
			{Tag: "v0.4.1", Commit: strings.Repeat("c", 40)},
		}}
		must.OK(t, writeJSON(f.protoBasesPath, stale))
		r, code := f.merge("-ci-run-id", "4242", "-ci-attempt", "1", "-ci-event", "push", "-ci-url", "https://github.com/o/r/actions/runs/4242")
		if code == 0 || r.Result != "fail" || r.MergeEligible {
			t.Fatalf("stale proto bases accepted: code %d result %s eligible %v (%v)", code, r.Result, r.MergeEligible, r.Ineligible)
		}
		joined := strings.Join(r.Ineligible, "\n")
		if !strings.Contains(joined, "the required proto base set from origin") || !strings.Contains(joined, "v0.4.1") {
			t.Errorf("stale set refusal does not name the changed base set: %s", joined)
		}
	})
	t.Run("a CI merge with no fresh set fails closed", func(t *testing.T) {
		f := ciMergeFixture(t)
		f.omitFreshProtoBases = true
		r, code := f.merge("-ci-run-id", "4242", "-ci-attempt", "1", "-ci-event", "push", "-ci-url", "https://github.com/o/r/actions/runs/4242")
		if code == 0 || r.Result != "fail" {
			t.Fatalf("CI merge without fresh proto bases: code %d result %s (%v)", code, r.Result, r.Ineligible)
		}
		if !strings.Contains(strings.Join(r.Ineligible, "\n"), "no fresh proto base set was supplied") {
			t.Errorf("missing fresh set was not named: %v", r.Ineligible)
		}
	})
	t.Run("missing or unreadable fresh set fails closed", func(t *testing.T) {
		for name, disturb := range map[string]func(*mergeFixture){
			"missing file":   func(f *mergeFixture) { must.OK(t, os.Remove(f.protoBasesPath)) },
			"malformed JSON": func(f *mergeFixture) { must.OK(t, os.WriteFile(f.protoBasesPath, []byte("{"), 0o644)) },
			"empty base set": func(f *mergeFixture) { must.OK(t, writeJSON(f.protoBasesPath, protoBasesFile{At: f.plan.Commit})) },
			"missing at field": func(f *mergeFixture) {
				must.OK(t, writeJSON(f.protoBasesPath, protoBasesFile{Bases: []protoBase{{Tag: "v0.4.0", Commit: testProtoBaseCommit}}}))
			},
		} {
			t.Run(name, func(t *testing.T) {
				f := ciMergeFixture(t)
				disturb(f)
				r, code := f.merge("-ci-run-id", "4242", "-ci-attempt", "1", "-ci-event", "push", "-ci-url", "https://github.com/o/r/actions/runs/4242")
				if code == 0 || r.Result != "fail" {
					t.Fatalf("unusable fresh proto bases: code %d result %s (%v)", code, r.Result, r.Ineligible)
				}
				if !strings.Contains(strings.Join(r.Ineligible, "\n"), "fresh proto base set cannot be read") &&
					!strings.Contains(strings.Join(r.Ineligible, "\n"), "fresh proto base set is empty") {
					t.Errorf("unusable fresh set was not named: %v", r.Ineligible)
				}
			})
		}
	})
}
