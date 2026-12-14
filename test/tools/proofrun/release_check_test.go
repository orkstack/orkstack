package main

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// Check 1: the run's ref, its version and its tag.
func TestReleaseCheck_Ref(t *testing.T) {
	t.Parallel()
	t.Run("a candidate whose tag exists is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(candidate("v0.4.1", s.d3, releases("v0.4.0", "v0.4.1")))
		wantRefused(t, err, sum, "tag v0.4.1 already exists")
	})
	t.Run("a version input that differs from the branch's is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		o := candidate("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1"))
		o.Version = "v0.5.1"
		_, sum, err := s.check(o)
		wantRefused(t, err, sum, `version input "v0.5.1"`, "v0.5.0")
	})
	t.Run("a candidate takes the branch's version when the input is empty", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		o := candidate("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1"))
		o.Version = ""
		out, sum, err := s.check(o)
		wantPassed(t, err, sum)
		if out.Version != "v0.5.0" || out.Kind != "candidate" {
			t.Fatalf("outputs %+v", out)
		}
	})
	t.Run("a branch that is not a candidate is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		o := candidate("v0.5.0", s.d3, nil)
		o.RefName = "validate/full/v0.5.0"
		_, sum, err := s.check(o)
		wantRefused(t, err, sum, "is not a candidate branch")
	})
	t.Run("a tag run on a lightweight tag is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.git("tag", "v0.5.0", s.d3)
		_, sum, err := s.check(tagRun("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1")))
		wantRefused(t, err, sum, "v0.5.0 is not an annotated tag")
	})
	t.Run("a tag run on a missing tag is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(tagRun("v0.5.0", s.d3, nil))
		wantRefused(t, err, sum, "no tag v0.5.0")
	})
	t.Run("a tag run whose commit is not the tag's is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.tag("v0.5.0", s.d3)
		_, sum, err := s.check(tagRun("v0.5.0", s.d2, nil))
		wantRefused(t, err, sum, "peels to "+s.d3)
	})
	t.Run("a tag run refuses any abandon input", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.tag("v0.5.0", s.d3)
		o := tagRun("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1"))
		o.Abandon = "v0.4.9"
		_, sum, err := s.check(o)
		wantRefused(t, err, sum, "a tag run takes no abandon")
	})
	t.Run("a superseded tag run is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		p := s.pick(s.d1, s.d3)
		s.tag("v0.4.2", p)
		s.tag("v0.4.3", s.adaptedPick(p, s.d3, map[string]string{"x.txt": "x\n"}))
		_, sum, err := s.check(tagRun("v0.4.2", p, releases("v0.4.0", "v0.4.1")))
		wantRefused(t, err, sum, "v0.4.3", "superseded")
	})
	t.Run("a tag run ignores its own tag", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		p := s.pick(s.d1, s.d3)
		s.tag("v0.4.2", p)
		out, sum, err := s.check(tagRun("v0.4.2", p, releases("v0.4.0", "v0.4.1")))
		wantPassed(t, err, sum)
		if !out.Highest || !out.Latest || out.BaseTag != "v0.4.1" || out.Published || out.Kind != "tag" {
			t.Fatalf("outputs %+v; want highest and latest, base v0.4.1, not published", out)
		}
	})
	t.Run("a published tag run runs only check 1", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		// A tag no check 2 would pass: no trailer on its commit.
		bad := s.commit(s.d1, "fix: no trailer", map[string]string{"fix2.txt": "two\n"})
		s.tag("v0.4.2", bad)
		out, sum, err := s.check(tagRun("v0.4.2", bad, releases("v0.4.0", "v0.4.1", "v0.4.2")))
		wantPassed(t, err, sum)
		if !out.Published || out.Version != "v0.4.2" || !out.Highest {
			t.Fatalf("outputs %+v; want published, highest", out)
		}
		_, sum, err = s.check(tagRun("v0.4.2", bad, releases("v0.4.0", "v0.4.1")))
		wantRefused(t, err, sum, "no Cherry-picked-from trailer")
	})
}

// Check 2: what the candidate is.
func TestReleaseCheck_Shape(t *testing.T) {
	t.Parallel()
	rels := releases("v0.4.0", "v0.4.1")
	t.Run("a release from develop at a highest version", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		out, sum, err := s.check(candidate("v0.5.0", s.d3, rels))
		wantPassed(t, err, sum)
		if !out.Highest || !out.Latest || out.BaseTag != "" {
			t.Fatalf("outputs %+v", out)
		}
		if !strings.Contains(sum, "a release from develop") {
			t.Fatalf("the summary does not say what the candidate is:\n%s", sum)
		}
	})
	t.Run("a release from develop that is not highest is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(candidate("v0.3.9", s.d3, rels))
		wantRefused(t, err, sum, "not highest", "v0.4.1")
	})
	t.Run("a picked patch of the newest series", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		out, sum, err := s.check(candidate("v0.4.2", s.pick(s.d1, s.d3), rels))
		wantPassed(t, err, sum)
		if !out.Highest || out.BaseTag != "v0.4.1" {
			t.Fatalf("outputs %+v", out)
		}
	})
	t.Run("a merge commit among the picks is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		p := s.pick(s.d1, s.d3)
		side := s.commit(s.d1, "chore: side", map[string]string{"side.txt": "s\n"})
		s.git("checkout", "-q", "--detach", p)
		s.git("merge", "-q", "--no-ff", "-m", "merge\n\n"+pickTrailerKey+": "+s.d3, side)
		_, sum, err := s.check(candidate("v0.4.2", s.git("rev-parse", "HEAD"), rels))
		wantRefused(t, err, sum, "merge")
	})
	t.Run("a pick without a trailer is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		bad := s.commit(s.d1, "fix: two", map[string]string{"fix2.txt": "two\n"})
		_, sum, err := s.check(candidate("v0.4.2", bad, rels))
		wantRefused(t, err, sum, "no Cherry-picked-from trailer")
	})
	t.Run("a trailer above the last paragraph is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		bad := s.commit(s.d1, "fix: two\n\n"+pickTrailerKey+": "+s.d3+"\n\nmore text", map[string]string{"fix2.txt": "two\n"})
		_, sum, err := s.check(candidate("v0.4.2", bad, rels))
		wantRefused(t, err, sum, "no Cherry-picked-from trailer")
	})
	t.Run("a forged trailer naming a commit not on develop is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		stray := s.commit(s.d1, "fix: never landed", map[string]string{"stray.txt": "s\n"})
		bad := s.adaptedPick(s.d1, stray, map[string]string{"stray.txt": "s\n"})
		_, sum, err := s.check(candidate("v0.4.2", bad, rels))
		wantRefused(t, err, sum, stray, "not on origin/develop")
	})
	t.Run("a picked version that is not its base plus one is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(candidate("v0.4.3", s.pick(s.d1, s.d3), rels))
		wantRefused(t, err, sum, "v0.4.1 plus one is v0.4.2")
	})
	t.Run("picks not on top of their base are refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(candidate("v0.4.2", s.adaptedPick(s.c0, s.d3, map[string]string{"fix2.txt": "two\n"}), rels))
		wantRefused(t, err, sum, "not on top of its base v0.4.1")
	})
	t.Run("a backport onto a base that predates the release model is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.tag("v0.3.0", s.c0)
		_, sum, err := s.check(candidate("v0.3.1", s.adaptedPick(s.c0, s.d3, map[string]string{"fix2.txt": "two\n"}), rels))
		wantRefused(t, err, sum, "v0.3.0 predates the release model")
	})
}

// Check 3's first half: in flight, abandon and stranded.
func TestReleaseCheck_InFlight(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*scenario, string) {
		s := newScenario(t)
		p := s.pick(s.d1, s.d3)
		s.tag("v0.4.2", p)
		return s, p
	}
	t.Run("a highest release is refused while one is in flight", func(t *testing.T) {
		t.Parallel()
		s, _ := setup(t)
		_, sum, err := s.check(candidate("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1")))
		wantRefused(t, err, sum, "v0.4.2 is in flight", "dispatch release.yml on that tag")
	})
	for name, rel := range map[string]func() ghRelease{
		"a draft": func() ghRelease { r := publishedRelease("v0.4.2"); r.Draft = true; return r },
		"a release someone else made": func() ghRelease {
			r := publishedRelease("v0.4.2")
			r.Author.Login = "someone"
			return r
		},
		"a release without its assets": func() ghRelease { r := publishedRelease("v0.4.2"); r.Assets = r.Assets[:1]; return r },
	} {
		t.Run(name+" is not published, so the tag is still in flight", func(t *testing.T) {
			t.Parallel()
			s, _ := setup(t)
			_, sum, err := s.check(candidate("v0.5.0", s.d3, append(releases("v0.4.0", "v0.4.1"), rel())))
			wantRefused(t, err, sum, "v0.4.2 is in flight")
		})
	}
	t.Run("an abandoned tag is not in flight", func(t *testing.T) {
		t.Parallel()
		s, _ := setup(t)
		o := candidate("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1"))
		o.Abandon = " v0.4.2 ,"
		out, sum, err := s.check(o)
		wantPassed(t, err, sum)
		if strings.Join(out.Abandon, ",") != "v0.4.2" {
			t.Fatalf("abandon output %q", out.Abandon)
		}
	})
	t.Run("a backport is not held by a release in flight", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		// v0.5.0 from develop is in flight; a backport v0.4.2 is not held.
		s.tag("v0.5.0", s.d3)
		out, sum, err := s.check(candidate("v0.4.2", s.pick(s.d1, s.d3), releases("v0.4.0", "v0.4.1")))
		wantPassed(t, err, sum)
		if out.Highest || out.Latest {
			t.Fatalf("a backport is highest: %+v", out)
		}
	})
	t.Run("a published tag main cannot reach is stranded, not in flight", func(t *testing.T) {
		t.Parallel()
		s, _ := setup(t)
		out, sum, err := s.check(candidate("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1", "v0.4.2")))
		wantPassed(t, err, sum)
		if strings.Join(out.Stranded, " ") != "v0.4.2" {
			t.Fatalf("stranded %q, want v0.4.2", out.Stranded)
		}
	})
	refusals := []struct {
		name, abandon string
		rels          []ghRelease
		want          string
	}{
		{"a tag below main's release", "v0.4.0", releases("v0.4.0", "v0.4.1"), "v0.4.0 is not above main's release v0.4.1"},
		{"a tag main reaches", "v0.4.1", releases("v0.4.0"), "v0.4.1 is not above main's release v0.4.1"},
		{"a published tag", "v0.4.2", releases("v0.4.0", "v0.4.1", "v0.4.2"), "v0.4.2 is published"},
		{"a missing tag", "v0.4.2,v0.4.7", releases("v0.4.0", "v0.4.1"), "no tag v0.4.7"},
		{"what is not a tag", "main", releases("v0.4.0", "v0.4.1"), `"main"`},
	}
	for _, tt := range refusals {
		t.Run("abandoning "+tt.name+" is refused", func(t *testing.T) {
			t.Parallel()
			s, _ := setup(t)
			o := candidate("v0.5.0", s.d3, tt.rels)
			o.Abandon = tt.abandon
			_, sum, err := s.check(o)
			wantRefused(t, err, sum, tt.want)
		})
	}
}

// Check 3's second half: the develop-first check against main and every
// stranded tag.
func TestReleaseCheck_DevelopFirst(t *testing.T) {
	t.Parallel()
	// v0.4.2 is a pick of d3 that main holds; d4 is develop after it.
	setup := func(t *testing.T, files map[string]string) (*scenario, string, string) {
		s := newScenario(t)
		var p string
		if files == nil {
			p = s.pick(s.d1, s.d3)
		} else {
			p = s.adaptedPick(s.d1, s.d3, files)
		}
		s.tag("v0.4.2", p)
		d4 := s.commit(s.d3, "feat: later", map[string]string{"later.txt": "later\n"})
		s.origin(d4, p)
		return s, p, d4
	}
	rels := releases("v0.4.0", "v0.4.1", "v0.4.2")
	withD3 := map[string]string{"CHANGELOG.md": clD3, "fix2.txt": "two\n"}
	plus := func(extra map[string]string) map[string]string {
		out := map[string]string{}
		for k, v := range withD3 {
			out[k] = v
		}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}
	t.Run("a merge that writes R's tree passes", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, nil)
		_, sum, err := s.check(candidate("v0.5.0", d4, rels))
		wantPassed(t, err, sum)
	})
	t.Run("a merge that writes another tree is refused", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, plus(map[string]string{"adapt.txt": "only on main\n"}))
		_, sum, err := s.check(candidate("v0.5.0", d4, rels))
		wantRefused(t, err, sum, "adapt.txt", "origin/main")
	})
	t.Run("a merge that conflicts is refused", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, plus(map[string]string{"fix2.txt": "two, adapted\n"}))
		_, sum, err := s.check(candidate("v0.5.0", d4, rels))
		wantRefused(t, err, sum, "conflict", "fix2.txt")
	})
	t.Run("accept_lost naming exactly what differs passes, its diff in the summary", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, plus(map[string]string{"adapt.txt": "only on main\n"}))
		o := candidate("v0.5.0", d4, rels)
		o.AcceptLost = "adapt.txt"
		_, sum, err := s.check(o)
		wantPassed(t, err, sum)
		if !strings.Contains(sum, "adapt.txt") || !strings.Contains(sum, "+only on main") {
			t.Fatalf("the summary does not show the lost path's diff:\n%s", sum)
		}
	})
	t.Run("accept_lost naming more than what differs is refused", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, plus(map[string]string{"adapt.txt": "only on main\n"}))
		o := candidate("v0.5.0", d4, rels)
		o.AcceptLost = "adapt.txt,other.txt"
		_, sum, err := s.check(o)
		wantRefused(t, err, sum, "accept_lost", "other.txt")
	})
	t.Run("accept_lost naming less than what differs is refused", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, plus(map[string]string{"adapt.txt": "a\n", "adapt2.txt": "b\n"}))
		o := candidate("v0.5.0", d4, rels)
		o.AcceptLost = "adapt.txt"
		_, sum, err := s.check(o)
		wantRefused(t, err, sum, "adapt2.txt")
	})
	t.Run("a CHANGELOG.md that differs passes when its sections are develop's", func(t *testing.T) {
		t.Parallel()
		cl := strings.Replace(clD3, "All notable changes.", "All notable changes, picked.", 1)
		s, _, d4 := setup(t, plus(map[string]string{"CHANGELOG.md": cl}))
		_, sum, err := s.check(candidate("v0.5.0", d4, rels))
		wantPassed(t, err, sum)
		if !strings.Contains(sum, "CHANGELOG.md") {
			t.Fatalf("the summary does not name CHANGELOG.md:\n%s", sum)
		}
	})
	t.Run("a stranded tag's lost change is refused", func(t *testing.T) {
		t.Parallel()
		s, _, d4 := setup(t, plus(map[string]string{"adapt.txt": "only on the stranded tag\n"}))
		s.origin(d4, s.d1) // main never reached v0.4.2
		_, sum, err := s.check(candidate("v0.5.0", d4, rels))
		wantRefused(t, err, sum, "adapt.txt", "v0.4.2")
	})
	t.Run("accept_lost on a backport is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.tag("v0.5.0", s.d3)
		s.origin(s.d3, s.d3)
		o := candidate("v0.4.2", s.pick(s.d1, s.d3), releases("v0.4.0", "v0.4.1", "v0.5.0"))
		o.AcceptLost = "x.txt"
		_, sum, err := s.check(o)
		wantRefused(t, err, sum, "accept_lost applies only to a highest release")
	})
}

// Check 4: the carry check.
func TestReleaseCheck_Carry(t *testing.T) {
	t.Parallel()
	// v0.5.0 is released from develop at d3 and main is there; d5 is a fix
	// on develop after it, backported to v0.4 as v0.4.2.
	setup := func(t *testing.T) (*scenario, string, string) {
		s := newScenario(t)
		s.tag("v0.5.0", s.d3)
		d4 := s.commit(s.d3, "feat: later", map[string]string{"later.txt": "later\n"})
		cl := changelog([2]string{"0.6.0", "- six"}, [2]string{"0.5.1", "- fix five"}, [2]string{"0.4.2", "- fix five, backported"}, cl050, cl041, cl040)
		d5 := s.commit(d4, "fix: five", map[string]string{"CHANGELOG.md": cl, "fix5.txt": "five\n"})
		// The backport's CHANGELOG is the v0.4 line's, with its own section.
		bp := s.adaptedPick(s.d1, d5, map[string]string{
			"CHANGELOG.md": changelog([2]string{"0.4.2", "- fix five, backported"}, cl041, cl040), "fix5.txt": "five\n"})
		s.tag("v0.4.2", bp)
		s.origin(d5, s.d3)
		return s, d4, d5
	}
	rels := releases("v0.4.0", "v0.4.1", "v0.4.2", "v0.5.0")
	t.Run("a newer patch without the backport's pick is refused", func(t *testing.T) {
		t.Parallel()
		s, d4, d5 := setup(t)
		r := s.pick(s.d3, d4)
		_, sum, err := s.check(candidate("v0.5.1", r, rels))
		wantRefused(t, err, sum, d5, "v0.4.2", "add them as picks")
	})
	t.Run("a newer patch that picks it passes", func(t *testing.T) {
		t.Parallel()
		s, _, d5 := setup(t)
		_, sum, err := s.check(candidate("v0.5.1", s.pick(s.d3, d5), rels))
		wantPassed(t, err, sum)
	})
	t.Run("a release from develop cut before the fix is refused", func(t *testing.T) {
		t.Parallel()
		s, d4, d5 := setup(t)
		_, sum, err := s.check(candidate("v0.6.0", d4, rels))
		wantRefused(t, err, sum, d5, "choose a later develop commit")
	})
	t.Run("a release from develop after the fix passes", func(t *testing.T) {
		t.Parallel()
		s, _, d5 := setup(t)
		_, sum, err := s.check(candidate("v0.6.0", d5, rels))
		wantPassed(t, err, sum)
	})
	t.Run("an older tag's develop base that is not an ancestor is refused", func(t *testing.T) {
		t.Parallel()
		// A v0.4 tag cut from develop at d4, after v0.5.0's develop base.
		s, d4, d5 := setup(t)
		s.tag("v0.4.3", d4)
		_, sum, err := s.check(candidate("v0.5.1", s.pick(s.d3, d5), releases("v0.4.0", "v0.4.1", "v0.4.2", "v0.4.3", "v0.5.0")))
		wantRefused(t, err, sum, d4, "v0.4.3")
	})
	t.Run("a revert of a carried fix is listed, not refused", func(t *testing.T) {
		t.Parallel()
		s, _, d5 := setup(t)
		d6 := s.commit(d5, "Revert \"fix: five\"\n\nThis reverts commit "+d5+".", map[string]string{"fix5.txt": ""})
		s.origin(d6, s.d3)
		_, sum, err := s.check(candidate("v0.6.0", d6, rels))
		wantPassed(t, err, sum)
		if !strings.Contains(sum, d6) || !strings.Contains(sum, "reverts") {
			t.Fatalf("the summary does not list the revert %s:\n%s", d6, sum)
		}
	})
	t.Run("an abandoned tag is not carried", func(t *testing.T) {
		t.Parallel()
		s, d4, d5 := setup(t)
		st, err := loadReleaseState(releaseGit{dir: s.dir, env: s.env}, nil)
		must.OK(t, err)
		r := s.pick(s.d3, d4)
		missing, _, err := st.carryMissingFor(r, dist.Version{Major: 0, Minor: 5, Patch: 1}, nil)
		must.OK(t, err)
		if len(missing) != 1 || missing[0].Commit != d5 {
			t.Fatalf("without abandon: missing %+v, want %s", missing, d5)
		}
		missing, _, err = st.carryMissingFor(r, dist.Version{Major: 0, Minor: 5, Patch: 1}, []string{"v0.4.2"})
		must.OK(t, err)
		if len(missing) != 0 {
			t.Fatalf("with v0.4.2 abandoned: missing %+v, want none", missing)
		}
	})
}

// Check 5: the CHANGELOG sections.
func TestReleaseCheck_Changelog(t *testing.T) {
	t.Parallel()
	rels := releases("v0.4.0", "v0.4.1")
	t.Run("equal sections pass", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(candidate("v0.4.2", s.pick(s.d1, s.d3), rels))
		wantPassed(t, err, sum)
	})
	t.Run("a section that differs from develop's is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		r := s.adaptedPick(s.d1, s.d3, map[string]string{
			"CHANGELOG.md": changelog([2]string{"0.4.2", "- fix two, reworded"}, cl041, cl040), "fix2.txt": "two\n"})
		_, sum, err := s.check(candidate("v0.4.2", r, rels))
		wantRefused(t, err, sum, `"## [0.4.2]"`, "differs", "- fix two, reworded")
	})
	t.Run("a section missing on develop is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		d3b := s.commit(s.d2, "fix: two, no section", map[string]string{"fix2.txt": "two\n"})
		s.origin(d3b, s.d1)
		r := s.adaptedPick(s.d1, d3b, map[string]string{"CHANGELOG.md": changelog(cl042, cl041, cl040), "fix2.txt": "two\n"})
		_, sum, err := s.check(candidate("v0.4.2", r, rels))
		wantRefused(t, err, sum, `"## [0.4.2]"`, "missing on origin/develop")
	})
	t.Run("a section missing in R is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		r := s.adaptedPick(s.d1, s.d3, map[string]string{"fix2.txt": "two\n"})
		_, sum, err := s.check(candidate("v0.4.2", r, rels))
		wantRefused(t, err, sum, `"## [0.4.2]"`, "missing in the candidate")
	})
	t.Run("a published ancestor's section that differs is refused", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		d4 := s.commit(s.d3, "docs: reword 0.4.1", map[string]string{"CHANGELOG.md": changelog(cl042, [2]string{"0.4.1", "- fix one, reworded"}, cl040)})
		s.origin(d4, s.d1)
		_, sum, err := s.check(candidate("v0.4.2", s.pick(s.d1, s.d3), rels))
		wantRefused(t, err, sum, `"## [0.4.1]"`)
	})
	t.Run("an abandoned version's section passes", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		p := s.pick(s.d1, s.d3)
		s.tag("v0.4.2", p)
		gone := [2]string{"0.4.2", "Not released: abandoned, superseded by v0.4.3.\n\n- fix two"}
		cl := changelog([2]string{"0.4.3", "- fix three"}, gone, cl041, cl040)
		d4 := s.commit(s.d3, "fix: three", map[string]string{"CHANGELOG.md": cl, "fix3.txt": "three\n"})
		s.origin(d4, s.d1)
		o := candidate("v0.4.3", s.pick(p, d4), rels)
		o.Abandon = "v0.4.2"
		_, sum, err := s.check(o)
		wantPassed(t, err, sum)
	})
	t.Run("a backport's tree needs only its own line's sections", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		s.tag("v0.5.0", s.d3)
		cl := changelog([2]string{"0.4.2", "- fix four, backported"}, cl042, cl041, cl040)
		d4 := s.commit(s.d3, "fix: four", map[string]string{"CHANGELOG.md": cl, "fix4.txt": "four\n"})
		s.origin(d4, s.d3)
		bp := s.adaptedPick(s.d1, d4, map[string]string{
			"CHANGELOG.md": changelog([2]string{"0.4.2", "- fix four, backported"}, cl041, cl040), "fix4.txt": "four\n"})
		_, sum, err := s.check(candidate("v0.4.2", bp, releases("v0.4.0", "v0.4.1", "v0.5.0")))
		wantPassed(t, err, sum)
	})
}

// Check 8: the picks replayed onto the base.
func TestReleaseCheck_Replay(t *testing.T) {
	t.Parallel()
	rels := releases("v0.4.0", "v0.4.1")
	t.Run("a clean pick replays to R's tree", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		_, sum, err := s.check(candidate("v0.4.2", s.pick(s.d1, s.d3), rels))
		wantPassed(t, err, sum)
		if !strings.Contains(sum, "The picks replay to the candidate's tree exactly") {
			t.Fatalf("summary:\n%s", sum)
		}
	})
	t.Run("an adapted pick is listed with its diff", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		r := s.adaptedPick(s.d1, s.d3, map[string]string{"CHANGELOG.md": clD3, "fix2.txt": "two, adapted\n"})
		_, sum, err := s.check(candidate("v0.4.2", r, rels))
		wantPassed(t, err, sum)
		if !strings.Contains(sum, "fix2.txt") || !strings.Contains(sum, "+two, adapted") {
			t.Fatalf("the summary does not show the adaptation:\n%s", sum)
		}
	})
	t.Run("a pick that conflicts stops the replay and the rest is adapted", func(t *testing.T) {
		t.Parallel()
		s := newScenario(t)
		// On develop e1 rewrites line2, which the base never saw, and e2 fixes it.
		e1 := s.commit(s.d3, "refactor: line2", map[string]string{"app.txt": "line1\nLINE2\nline3\nline4\nline5\nline6\nline7\n"})
		e2 := s.commit(e1, "fix: line2 again", map[string]string{"app.txt": "line1\nLINE2!\nline3\nline4\nline5\nline6\nline7\n"})
		e3 := s.commit(e2, "fix: other", map[string]string{"other.txt": "o\n"})
		s.origin(e3, s.d1)
		p1 := s.adaptedPick(s.d1, e2, map[string]string{"app.txt": "line1\nline2!\nline3\nline4\nline5\nline6\nline7\n"})
		p2 := s.pick(p1, e3)
		p3 := s.pick(p2, s.d3)
		_, sum, err := s.check(candidate("v0.4.2", p3, rels))
		wantPassed(t, err, sum)
		if !strings.Contains(sum, "conflicts") || !strings.Contains(sum, e2) || !strings.Contains(sum, s.d3) {
			t.Fatalf("the summary does not list the conflict and the rest:\n%s", sum)
		}
	})
}

// TestReleaseCheck_Command: the subcommand writes its outputs in
// GITHUB_OUTPUT's format and appends its summary, and a refusal exits 1.
func TestReleaseCheck_Command(t *testing.T) {
	isolateReleaseGit(t)
	s := newScenario(t)
	dir := t.TempDir()
	rels := filepath.Join(dir, "releases.json")
	must.OK(t, os.WriteFile(rels, []byte(`[{"tag_name":"v0.4.0","draft":false,"author":{"login":"`+testAppLogin+`"},"assets":[]}]`), 0o644))
	out := filepath.Join(dir, "output")
	sum := filepath.Join(dir, "summary")
	must.OK(t, os.WriteFile(sum, []byte("# before\n"), 0o644))
	args := []string{"-kind", "candidate", "-ref-name", candidatePrefix + "v0.5.0", "-sha", s.d3, "-version", "v0.5.0",
		"-abandon", "", "-accept-lost", "", "-releases", rels, "-app-login", testAppLogin, "-repo", s.dir, "-output", out, "-summary", sum}
	if code := cmdReleaseCheck(args); code != 0 {
		t.Fatalf("release-check exited %d", code)
	}
	got, err := os.ReadFile(out)
	must.OK(t, err)
	want := "version=v0.5.0\nkind=candidate\nhighest=true\nlatest=true\npublished=not published\nbase_tag=\nstranded=\nabandon=\n"
	if string(got) != want {
		t.Fatalf("outputs:\n%s\nwant:\n%s", got, want)
	}
	text, err := os.ReadFile(sum)
	must.OK(t, err)
	if !strings.HasPrefix(string(text), "# before\n") || !strings.Contains(string(text), "v0.5.0") {
		t.Fatalf("summary not appended:\n%s", text)
	}
	bad := append([]string{}, args...)
	bad[3] = candidatePrefix + "v0.4.1" // a version whose tag exists
	bad[7] = "v0.4.1"
	if code := cmdReleaseCheck(bad); code != 1 {
		t.Fatalf("a refused release-check exited %d, want 1", code)
	}
	if code := cmdReleaseCheck([]string{"-kind", "branch"}); code != 2 {
		t.Fatalf("a bad invocation exited %d, want 2", code)
	}
}

// TestReleaseCheck_AcceptLostNeverNamesTheChangelog: CHANGELOG.md's
// differences are judged by check 5 alone, so accept_lost naming it is
// refused in words that say so.
func TestReleaseCheck_AcceptLostNeverNamesTheChangelog(t *testing.T) {
	t.Parallel()
	s := newScenario(t)
	o := candidate("v0.5.0", s.d3, releases("v0.4.0", "v0.4.1"))
	o.AcceptLost = "CHANGELOG.md"
	_, sum, err := s.check(o)
	wantRefused(t, err, sum, "accept_lost names CHANGELOG.md", "never accepted as lost")
}

// TestReadReleases: the releases list is one or more JSON arrays of
// releases, and anything else is an error, never an empty list.
func TestReadReleases(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, data string
		want       int
		err        bool
	}{
		{"one empty page", `[]`, 0, false},
		{"one page", `[{"tag_name":"v0.4.0"}]`, 1, false},
		{"two pages", "[{\"tag_name\":\"v0.4.0\"}]\n[{\"tag_name\":\"v0.4.1\"}]\n", 2, false},
		{"empty", ``, 0, true},
		{"whitespace", " \n", 0, true},
		{"a closing bracket", `]`, 0, true},
		{"a page and a closing bracket", `[]]`, 0, true},
		{"null", `null`, 0, true},
		{"an object", `{}`, 0, true},
		{"a number in a page", `[1]`, 0, true},
		{"a page and garbage", `[] x`, 0, true},
		{"a truncated page", `[{"tag_name":"v0.4.0"}`, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "releases.json")
			must.OK(t, os.WriteFile(path, []byte(tt.data), 0o644))
			rels, err := readReleases(path)
			if tt.err {
				if err == nil {
					t.Fatalf("readReleases(%q) = %d releases, nil; want an error", tt.data, len(rels))
				}
				return
			}
			if err != nil || len(rels) != tt.want {
				t.Fatalf("readReleases(%q) = %d releases, %v; want %d", tt.data, len(rels), err, tt.want)
			}
		})
	}
}

// FuzzParseReleases: whatever the bytes, the releases list reader never
// panics; it accepts only JSON arrays of releases (so what it accepts opens
// with "[" and closes with "]"), and what it accepts reads back the same
// when written as one array.
func FuzzParseReleases(f *testing.F) {
	for _, seed := range []string{
		`[]`, `[{"tag_name":"v0.4.0"}]`, "[{\"tag_name\":\"v0.4.0\"}]\n[{\"tag_name\":\"v0.4.1\"}]\n",
		``, " \n", `]`, `[]]`, `null`, `{}`, `[1]`, `[] x`, `[{"tag_name":"v0.4.0"}`,
		`[{"tag_name":"v0.4.0","draft":true,"author":{"login":"a"},"assets":[{"name":"SHA256SUMS"}]}]`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		rels, err := parseReleases(data)
		if err != nil {
			return
		}
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
			t.Fatalf("parseReleases(%q) accepted bytes that are not JSON arrays", data)
		}
		again, err := json.Marshal(rels)
		if err != nil {
			t.Fatalf("parseReleases(%q) = %v, which does not write: %v", data, rels, err)
		}
		back, err := parseReleases(again)
		if err != nil {
			t.Fatalf("parseReleases(%q) = %v, written as %s, which does not read back: %v", data, rels, again, err)
		}
		if twice, err := json.Marshal(back); err != nil || !bytes.Equal(twice, again) {
			t.Fatalf("parseReleases(%q) = %s, which reads back as %s, %v", data, again, twice, err)
		}
	})
}

// failTrailers makes every interpret-trailers run fail, as a git that cannot
// run would, for the rest of the test. It sets a package variable, so its
// test is not parallel.
func failTrailers(t *testing.T) {
	t.Helper()
	saved := runTrailers
	runTrailers = func([]string, string, ...string) (string, error) {
		return "", errors.New("git interpret-trailers: signal: killed")
	}
	t.Cleanup(func() { runTrailers = saved })
}

// TestReleaseCheck_ATrailerReadThatFailsIsNoMissingTrailer: a pick whose
// trailer cannot be read is an error, never a commit that names nothing, so
// the carry check cannot pass without a pick a tag shipped.
func TestReleaseCheck_ATrailerReadThatFailsIsNoMissingTrailer(t *testing.T) {
	s := newScenario(t)
	p := s.pick(s.d1, s.d3)
	st, err := loadReleaseState(releaseGit{dir: s.dir, env: s.env}, nil)
	must.OK(t, err)
	failTrailers(t)
	if got, err := st.picksBelowDevelop(p); err == nil {
		t.Fatalf("picksBelowDevelop with a failing git = %q, nil; want the error", got)
	}
	if _, err := pickTrailer(s.env, "fix: x\n"); err == nil || errors.Is(err, errNoPickTrailer) {
		t.Fatalf("pickTrailer with a failing git = %v; want an error that is not errNoPickTrailer", err)
	}
}
