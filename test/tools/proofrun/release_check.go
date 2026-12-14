package main

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
)

// release-check is release.yml's validate: checks 1 to 8 of the release
// model (docs/PROOFS.md, "Make a release") on the commit a run proves, before
// anything is built. release-candidate runs checks 2 to 5 and 8 through the
// same functions on a candidate it builds locally.

// releaseCheckOptions is one release-check run.
type releaseCheckOptions struct {
	Repo       string
	Env        []string
	Kind       string // candidate or tag
	RefName    string // GITHUB_REF_NAME
	SHA        string // github.sha
	Version    string // the dispatch input, empty allowed on a tag run
	Abandon    string // csv
	AcceptLost string // csv
	Releases   []ghRelease
	AppLogin   string
}

// releaseOutputs is what validate hands the later jobs.
type releaseOutputs struct {
	Version, Kind              string
	Highest, Latest, Published bool
	BaseTag                    string
	Stranded, Abandon          []string
}

// githubOutput is the outputs in GITHUB_OUTPUT's name=value form.
func (o releaseOutputs) githubOutput() string {
	published := "not published"
	if o.Published {
		published = "published"
	}
	return fmt.Sprintf("version=%s\nkind=%s\nhighest=%t\nlatest=%t\npublished=%s\nbase_tag=%s\nstranded=%s\nabandon=%s\n",
		o.Version, o.Kind, o.Highest, o.Latest, published, o.BaseTag, strings.Join(o.Stranded, " "), strings.Join(o.Abandon, ","))
}

// releasePlan is what the checks learn about one candidate commit R.
type releasePlan struct {
	version    dist.Version
	r          string
	abandon    []string
	acceptLost []string
	highest    bool
	picked     bool
	base       releaseTag   // a picked release's
	picks      []pickCommit // oldest first
	stranded   []releaseTag
}

// pickCommit is one pick of a picked candidate and the develop commit it names.
type pickCommit struct {
	Commit, Dev string
}

// refusal is a check that refused the release.
type refusal struct{ msg string }

func (r *refusal) Error() string { return r.msg }

func refuse(format string, args ...any) error { return &refusal{fmt.Sprintf(format, args...)} }

// releaseCheck runs checks 1 to 8 and returns the outputs and the approval
// summary. A refusal is an error; the summary holds what was learned before it.
func releaseCheck(o releaseCheckOptions) (releaseOutputs, string, error) {
	var sum strings.Builder
	out := releaseOutputs{Kind: o.Kind}
	g := releaseGit{dir: o.Repo, env: o.Env}
	if o.Kind != "candidate" && o.Kind != "tag" {
		return out, "", refuse("-kind %q is neither candidate nor tag", o.Kind)
	}
	if err := g.requireGit(2, 40, "release-check (git merge-tree --merge-base)"); err != nil {
		return out, "", err
	}
	st, err := loadReleaseState(g, o.Releases)
	if err != nil {
		return out, "", err
	}
	st.appLogin = o.AppLogin

	// Check 1: the ref, its version and its tag.
	v, err := releaseVersionFromRef(o.Kind, o.RefName)
	if err != nil {
		return out, "", refuse("%v", err)
	}
	out.Version = v.String()
	if o.Version != "" && o.Version != v.String() {
		return out, "", refuse("the version input %q differs from the %s's version %s", o.Version, o.Kind, v)
	}
	fmt.Fprintf(&sum, "## Release check: %s (%s run)\n\n", v, o.Kind)
	p := &releasePlan{version: v, acceptLost: parseCSV(o.AcceptLost)}
	tagRef := "refs/tags/" + v.String()
	exists, err := g.yes("rev-parse", "--verify", "--quiet", tagRef)
	if err != nil {
		return out, "", err
	}
	switch o.Kind {
	case "candidate":
		if exists {
			return out, "", refuse("tag %s already exists: a candidate is for a version not yet tagged; to finish that release, dispatch release.yml on its tag", v)
		}
		if p.r, err = g.commit(o.SHA); err != nil || o.SHA == "" {
			return out, "", refuse("the run's commit %q is not a commit of the repository", o.SHA)
		}
		if p.abandon, err = parseAbandon(o.Abandon); err != nil {
			return out, "", refuse("%v", err)
		}
	case "tag":
		if strings.TrimSpace(o.Abandon) != "" {
			return out, "", refuse("a tag run takes no abandon input (%q): name an abandoned tag on the next candidate's run", o.Abandon)
		}
		if !exists {
			return out, "", refuse("no tag %s: a tag run finishes a tagged release", v)
		}
		if kind, err := g.line("cat-file", "-t", tagRef); err != nil {
			return out, "", fmt.Errorf("read the kind of %s: %w", tagRef, err)
		} else if kind != "tag" {
			return out, "", refuse("%s is not an annotated tag; only release.yml's tag step tags a release", v)
		}
		if p.r, err = g.commit(tagRef); err != nil {
			return out, "", refuse("tag %s names no commit", v)
		}
		if o.SHA != "" {
			if sha, err := g.commit(o.SHA); err != nil || sha != p.r {
				return out, "", refuse("tag %s peels to %s, not the run's commit %s", v, p.r, o.SHA)
			}
		}
		for _, t := range st.others(v) {
			if sameSeries(t.Version, v) && compareVersions(t.Version, v) > 0 {
				return out, "", refuse("%s is superseded by %s of its series: a dead version is never published, and %s never moves back", v, t.Name(), v.Series())
			}
		}
	}
	out.Abandon = p.abandon
	fmt.Fprintf(&sum, "- Commit: `%s`\n", p.r)
	p.highest, _ = st.highest(v)
	out.Highest, out.Latest = p.highest, p.highest
	if base, ok := st.baseOf(v); ok {
		if fromDevelop, err := st.onDevelopFirstParent(p.r); err != nil {
			return out, "", err
		} else if !fromDevelop {
			out.BaseTag = base.Name()
		}
	}
	if o.Kind == "tag" && st.published(v.String()) {
		out.Published = true
		if p.stranded, err = st.stranded(v, nil); err != nil {
			return out, "", err
		}
		out.Stranded = tagNames(p.stranded)
		fmt.Fprintf(&sum, "- %s is published: only check 1 runs, and release-main alone follows.\n", v)
		return out, sum.String(), nil
	}

	if err := st.runChecks(p, &sum); err != nil {
		out.Stranded = tagNames(p.stranded)
		return out, sum.String(), err
	}
	out.Stranded = tagNames(p.stranded)
	return out, sum.String(), nil
}

// runChecks runs checks 2 to 5 and 8 on p, release-check's and
// release-candidate's shared path.
func (st *releaseState) runChecks(p *releasePlan, sum *strings.Builder) error {
	if err := st.checkAbandon(p); err != nil {
		return err
	}
	if err := st.checkShape(p, sum); err != nil {
		return err
	}
	var err error
	if p.stranded, err = st.stranded(p.version, p.abandon); err != nil {
		return err
	}
	changelogErr := st.checkChangelog(p, sum)
	if err := st.checkHighest(p, sum, changelogErr == nil); err != nil {
		return err
	}
	if err := st.checkCarry(p, sum); err != nil {
		return err
	}
	if changelogErr != nil {
		return changelogErr
	}
	return st.replayPicks(p, sum)
}

// checkAbandon refuses an abandon input naming anything but an unpublished
// tag above main's release that origin/main does not reach.
func (st *releaseState) checkAbandon(p *releasePlan) error {
	for _, name := range p.abandon {
		v, _ := dist.ParseVersion(name)
		t, ok := st.tag(v)
		if !ok {
			return refuse("abandon names no tag %s", name)
		}
		if st.main != nil && compareVersions(v, st.main.Version) <= 0 {
			return refuse("abandon: %s is not above main's release %s: a failed backport is finished by dispatching on its tag, or left behind by cutting its series' next patch from it", name, st.main.Name())
		}
		reached, err := st.mainReaches(t.Commit)
		if err != nil {
			return err
		}
		if reached {
			return refuse("abandon: origin/main reaches %s", name)
		}
		if st.published(name) {
			return refuse("abandon: %s is published", name)
		}
	}
	return nil
}

// checkShape is check 2: a release from develop is a commit on develop's
// first-parent history at a highest version; a picked release is picks only
// down to its base, the newest tag of its series, at the base plus one.
func (st *releaseState) checkShape(p *releasePlan, sum *strings.Builder) error {
	fromDevelop, err := st.onDevelopFirstParent(p.r)
	if err != nil {
		return err
	}
	if fromDevelop {
		if !p.highest {
			_, top := st.highest(p.version)
			return refuse("a release from develop must be highest, and %s is not highest: tag %s exists; a lower version is a picked release on its series' newest tag", p.version, top)
		}
		fmt.Fprintf(sum, "- What it is: a release from develop, at a highest version.\n")
		return nil
	}
	base, ok := st.baseOf(p.version)
	if !ok {
		return refuse("%s is not on origin/develop's first-parent history, so it is a picked release, and no tag of the series %s below it is there to pick onto", p.r, p.version.Series())
	}
	p.picked, p.base = true, base
	next := dist.Version{Major: base.Version.Major, Minor: base.Version.Minor, Patch: base.Version.Patch + 1}
	if next != p.version {
		return refuse("a picked release is its base plus one: its base %s plus one is %s, not %s", base.Name(), next, p.version)
	}
	if compareVersions(base.Version, firstModelRelease) < 0 {
		return refuse("the base %s predates the release model (its first release is %s): a backport onto it is refused, because its own release.yml does not hold the model", base.Name(), firstModelRelease)
	}
	if ok, err := st.g.isAncestor(base.Commit, p.r); err != nil {
		return err
	} else if !ok {
		return refuse("the candidate %s is not on top of its base %s", p.r, base.Name())
	}
	out, err := st.g.out("rev-list", "--reverse", "--parents", p.r, "^"+base.Commit)
	if err != nil {
		return err
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if strings.TrimSpace(out) == "" {
		return refuse("the candidate is its base %s: a picked release has at least one pick", base.Name())
	}
	for _, line := range lines {
		if f := strings.Fields(line); len(f) != 2 {
			return refuse("commit %s on top of the base %s is a merge: a pick has one parent", f[0], base.Name())
		}
	}
	p.picks = nil
	for _, line := range lines {
		f := strings.Fields(line)
		msg, err := st.g.out("log", "-1", "--format=%B", f[0])
		if err != nil {
			return err
		}
		dev, err := pickTrailer(st.g.env, msg)
		if errors.Is(err, errNoPickTrailer) {
			return refuse("pick %s: %v", f[0], err)
		} else if err != nil {
			return fmt.Errorf("pick %s: %w", f[0], err)
		}
		if _, err := st.g.commit(dev); err != nil {
			return refuse("pick %s names %s, which is not on origin/develop (no such commit)", f[0], dev)
		}
		if ok, err := st.g.isAncestor(dev, originDevelop); err != nil {
			return err
		} else if !ok {
			return refuse("pick %s names %s, which is not on origin/develop", f[0], dev)
		}
		p.picks = append(p.picks, pickCommit{Commit: f[0], Dev: dev})
	}
	what := "a patch of the newest series"
	if !p.highest {
		what = "a backport"
	}
	fmt.Fprintf(sum, "- What it is: a picked release, %s: %d pick(s) on %s.\n", what, len(p.picks), base.Name())
	for _, pk := range p.picks {
		fmt.Fprintf(sum, "  - `%s` picks `%s`\n", pk.Commit, pk.Dev)
	}
	return nil
}

// checkHighest is check 3, for a highest release: no release in flight, and
// the develop-first check against origin/main and every stranded tag. It
// refuses accept_lost on any other release.
func (st *releaseState) checkHighest(p *releasePlan, sum *strings.Builder, changelogOK bool) error {
	if slices.Contains(p.acceptLost, dist.ChangelogFile) {
		return refuse("accept_lost names %s, and its differences are never accepted as lost: they are judged by the CHANGELOG check (check 5) alone; leave it out of accept_lost", dist.ChangelogFile)
	}
	if !p.highest {
		if len(p.acceptLost) > 0 {
			return refuse("accept_lost applies only to a highest release, and %s is not highest", p.version)
		}
		fmt.Fprintf(sum, "- Highest: no. It moves no image tag of a newer series and never moves main.\n")
		return nil
	}
	fmt.Fprintf(sum, "- Highest: yes, and latest.\n")
	others := slices.DeleteFunc(st.others(p.version), func(t releaseTag) bool { return slices.Contains(p.abandon, t.Name()) })
	if len(others) > 0 {
		top := others[len(others)-1]
		reached, err := st.mainReaches(top.Commit)
		if err != nil {
			return err
		}
		if !reached && !st.published(top.Name()) {
			return refuse("%s is in flight: it is tagged, origin/main does not reach it and it has no published release; dispatch release.yml on that tag to finish it, or name it in abandon on a candidate run if it can never be finished", top.Name())
		}
	}
	if len(p.abandon) > 0 {
		fmt.Fprintf(sum, "- Abandoned: %s\n", strings.Join(p.abandon, ", "))
	}
	targets := []struct{ label, rev string }{{"origin/main", originMain}}
	for _, t := range p.stranded {
		targets = append(targets, struct{ label, rev string }{"stranded tag " + t.Name(), t.Commit})
	}
	if len(p.stranded) > 0 {
		fmt.Fprintf(sum, "- Stranded (published, main does not reach them): %s\n", strings.Join(tagNames(p.stranded), ", "))
	}
	rTree, err := st.g.tree(p.r)
	if err != nil {
		return err
	}
	differ := map[string]bool{}
	var problems []string
	fmt.Fprintf(sum, "\n### Develop-first\n\n")
	for _, target := range targets {
		paths, conflicted, written, err := st.developFirst(p.r, target.rev)
		if err != nil {
			return err
		}
		if len(paths) == 0 {
			fmt.Fprintf(sum, "- Merging the candidate with %s writes its tree exactly.\n", target.label)
			continue
		}
		var listed []string
		for _, path := range paths {
			differ[path] = true
			mark := path
			if slices.Contains(conflicted, path) {
				mark += " (conflict)"
			}
			listed = append(listed, mark)
		}
		fmt.Fprintf(sum, "- Merging the candidate with %s changes: %s\n", target.label, strings.Join(listed, ", "))
		for _, path := range paths {
			diff, err := st.g.out("diff", "--no-renames", rTree, written, "--", path)
			if err != nil {
				return err
			}
			fmt.Fprintf(sum, "\n<details><summary>%s, against %s</summary>\n\n```diff\n%s```\n\n</details>\n", path, target.label, diff)
		}
		problems = append(problems, fmt.Sprintf("against %s: %s", target.label, strings.Join(listed, ", ")))
	}
	if len(differ) == 0 && len(p.acceptLost) == 0 {
		return nil
	}
	if differ[dist.ChangelogFile] && changelogOK {
		delete(differ, dist.ChangelogFile)
		fmt.Fprintf(sum, "- %s differs, and its sections are develop's (check 5): accepted.\n", dist.ChangelogFile)
	}
	var lost []string
	for path := range differ {
		lost = append(lost, path)
	}
	slices.Sort(lost)
	if !slices.Equal(lost, p.acceptLost) {
		if len(p.acceptLost) == 0 {
			return refuse("the develop-first check refused %s: merging it into what main and the stranded tags hold would change %s. Pick the commits that carry those changes (or, for a release from develop, choose a develop commit that has them); accept_lost naming exactly those paths is the last resort",
				p.version, strings.Join(problems, "; "))
		}
		return refuse("accept_lost names %s, and the develop-first check finds %s: accept_lost must name exactly the paths that differ (%s)",
			strings.Join(p.acceptLost, ", "), strings.Join(lost, ", "), strings.Join(problems, "; "))
	}
	if len(lost) > 0 {
		fmt.Fprintf(sum, "- Accepted as lost by accept_lost (their diffs are above): %s\n", strings.Join(lost, ", "))
	}
	return nil
}

// developFirst merges r with against (`git merge-tree --write-tree`) and
// returns the paths whose content in the written tree differs from r's, the
// conflicted ones among them, and the written tree.
func (st *releaseState) developFirst(r, against string) (paths, conflicted []string, written string, err error) {
	out, code, stderr, err := st.g.run("", "merge-tree", "--write-tree", "--name-only", "--no-messages", r, against)
	if err != nil {
		return nil, nil, "", err
	}
	if code != 0 && code != 1 {
		return nil, nil, "", fmt.Errorf("git merge-tree --write-tree %s %s: exit %d: %s", r, against, code, strings.TrimSpace(stderr))
	}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	written = lines[0]
	if code == 1 {
		for _, l := range lines[1:] {
			if l != "" && !slices.Contains(conflicted, l) {
				conflicted = append(conflicted, l)
			}
		}
	}
	rTree, err := st.g.tree(r)
	if err != nil {
		return nil, nil, "", err
	}
	diff, err := st.g.out("diff", "--no-renames", "--name-only", "-z", rTree, written)
	if err != nil {
		return nil, nil, "", err
	}
	set := map[string]bool{}
	for _, path := range strings.Split(diff, "\x00") {
		if path != "" {
			set[path] = true
		}
	}
	for _, path := range conflicted {
		set[path] = true
	}
	for path := range set {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths, conflicted, written, nil
}

// missingCommit is a develop commit an older series' tag shipped that the
// candidate does not contain.
type missingCommit struct {
	Commit string
	Tags   []string
}

// revertNote is a develop commit in the candidate's history that reverts a
// carried fix.
type revertNote struct {
	Commit, Reverts string
}

var revertsPattern = regexp.MustCompile(`This reverts commit ([0-9a-f]{40})`)

// carryMissingFor is the carry check's arithmetic for a candidate r of
// version v: for every tag of a series below v's, abandoned ones excepted,
// the develop commits it shipped (its develop base, and every commit its
// picks name) that r does not contain (as an ancestor, or named by one of
// its own picks). It also returns every develop commit in r's history that
// reverts a carried one.
func (st *releaseState) carryMissingFor(r string, v dist.Version, abandon []string) ([]missingCommit, []revertNote, error) {
	own, err := st.picksBelowDevelop(r)
	if err != nil {
		return nil, nil, err
	}
	shippedBy := map[string][]string{}
	var order []string
	for _, t := range st.tags {
		if !lowerSeries(t.Version, v) || slices.Contains(abandon, t.Name()) {
			continue
		}
		base, err := st.g.line("merge-base", t.Commit, originDevelop)
		if err != nil {
			return nil, nil, fmt.Errorf("%s shares no history with origin/develop: %w", t.Name(), err)
		}
		picks, err := st.picksBelowDevelop(t.Commit)
		if err != nil {
			return nil, nil, err
		}
		for _, c := range append([]string{base}, picks...) {
			if _, seen := shippedBy[c]; !seen {
				order = append(order, c)
			}
			if !slices.Contains(shippedBy[c], t.Name()) {
				shippedBy[c] = append(shippedBy[c], t.Name())
			}
		}
	}
	var missing []missingCommit
	carried := map[string]bool{}
	for _, c := range order {
		ok := slices.Contains(own, c)
		if !ok {
			if ok, err = st.g.isAncestor(c, r); err != nil {
				return nil, nil, err
			}
		}
		if ok {
			carried[c] = true
			continue
		}
		missing = append(missing, missingCommit{Commit: c, Tags: shippedBy[c]})
	}
	var reverts []revertNote
	if len(carried) > 0 {
		base, found, err := st.mergeBase(r, originDevelop)
		if err != nil {
			return nil, nil, err
		}
		if found {
			log, err := st.g.out("log", "--format=%H%x00%B%x1e", "--grep=This reverts commit", base)
			if err != nil {
				return nil, nil, err
			}
			for _, entry := range strings.Split(log, "\x1e") {
				commit, body, ok := strings.Cut(strings.TrimSpace(entry), "\x00")
				if !ok {
					continue
				}
				for _, m := range revertsPattern.FindAllStringSubmatch(body, -1) {
					if carried[m[1]] {
						reverts = append(reverts, revertNote{Commit: commit, Reverts: m[1]})
					}
				}
			}
		}
	}
	return missing, reverts, nil
}

// picksBelowDevelop is every develop commit a Cherry-picked-from trailer
// names in `git rev-list rev ^origin/develop`. A commit there without one
// names nothing.
func (st *releaseState) picksBelowDevelop(rev string) ([]string, error) {
	log, err := st.g.out("log", "--format=%H%x00%B%x1e", rev, "^"+originDevelop)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, entry := range strings.Split(log, "\x1e") {
		_, body, ok := strings.Cut(strings.TrimSpace(entry), "\x00")
		if !ok {
			continue
		}
		dev, err := pickTrailer(st.g.env, body+"\n")
		switch {
		case errors.Is(err, errNoPickTrailer):
			// A commit with no pick trailer names nothing.
		case err != nil:
			return nil, err
		case !slices.Contains(out, dev):
			out = append(out, dev)
		}
	}
	return out, nil
}

// checkCarry is check 4, for every release.
func (st *releaseState) checkCarry(p *releasePlan, sum *strings.Builder) error {
	missing, reverts, err := st.carryMissingFor(p.r, p.version, p.abandon)
	if err != nil {
		return err
	}
	fmt.Fprintf(sum, "\n### Carry\n\n")
	if len(reverts) > 0 {
		fmt.Fprintf(sum, "Develop commits in the candidate's history that revert a carried fix (the reviewer decides):\n\n")
		for _, rv := range reverts {
			fmt.Fprintf(sum, "- `%s` reverts `%s`\n", rv.Commit, rv.Reverts)
		}
		sum.WriteString("\n")
	}
	if len(missing) == 0 {
		fmt.Fprintf(sum, "- Every develop commit an older series' tag shipped is in the candidate.\n")
		return nil
	}
	var lines []string
	for _, m := range missing {
		subject, err := st.g.line("log", "-1", "--format=%s", m.Commit)
		if err != nil {
			return err
		}
		lines = append(lines, fmt.Sprintf("%s %q (shipped by %s)", m.Commit, subject, strings.Join(m.Tags, ", ")))
	}
	remedy := "add them as picks"
	if !p.picked {
		remedy = "choose a later develop commit that contains them (a release from develop takes no picks)"
	}
	fmt.Fprintf(sum, "Missing:\n\n- %s\n", strings.Join(lines, "\n- "))
	return refuse("the carry check refused %s: it lacks develop commits an older series' release shipped: %s; %s",
		p.version, strings.Join(lines, "; "), remedy)
}

// checkChangelog is check 5: the candidate's own section, and those of
// every published tag it descends from (and, for a highest release, every
// published tag main reaches and every stranded tag), are in the candidate
// and equal to origin/develop's. An abandoned version's section is skipped.
func (st *releaseState) checkChangelog(p *releasePlan, sum *strings.Builder) error {
	rCL, err := st.fileAt(p.r, dist.ChangelogFile)
	if err != nil {
		return err
	}
	dCL, err := st.fileAt(originDevelop, dist.ChangelogFile)
	if err != nil {
		return err
	}
	versions := []dist.Version{p.version}
	for _, t := range st.others(p.version) {
		if slices.Contains(p.abandon, t.Name()) || !st.publishedForSections(t.Name()) {
			continue
		}
		in, err := st.g.isAncestor(t.Commit, p.r)
		if err != nil {
			return err
		}
		if !in && p.highest {
			if in, err = st.mainReaches(t.Commit); err != nil {
				return err
			}
			in = in || slices.ContainsFunc(p.stranded, func(s releaseTag) bool { return s.Version == t.Version })
		}
		if in {
			versions = append(versions, t.Version)
		}
	}
	fmt.Fprintf(sum, "\n### CHANGELOG\n\n")
	for _, v := range versions {
		heading := fmt.Sprintf("%q", "## ["+v.Plain()+"]")
		dBody, dFound := dist.Section([]byte(dCL), v)
		rBody, rFound := dist.Section([]byte(rCL), v)
		if v != p.version && dFound && dist.AbandonedSection(dBody) {
			continue
		}
		switch {
		case !dFound:
			return refuse("the %s section of %s is missing on origin/develop: every release's section lands on develop first", heading, dist.ChangelogFile)
		case !rFound:
			return refuse("the %s section of %s is missing in the candidate; pick the develop commit that carries it", heading, dist.ChangelogFile)
		case dBody != rBody:
			return refuse("the %s section of %s differs from origin/develop's, first at %s", heading, dist.ChangelogFile, firstDifference(rBody, dBody))
		}
	}
	fmt.Fprintf(sum, "- The sections of %s are origin/develop's.\n", versionList(versions))
	return nil
}

// fileAt is path's content in rev's tree, "" when the tree holds no such
// file. A git that fails is an error, never a missing file.
func (st *releaseState) fileAt(rev, path string) (string, error) {
	entry, err := st.g.line("ls-tree", "--format=%(objecttype) %(objectname)", rev, "--", path)
	if err != nil {
		return "", fmt.Errorf("read %s at %s: %w", path, rev, err)
	}
	if entry == "" {
		return "", nil
	}
	kind, blob, _ := strings.Cut(entry, " ")
	if kind != "blob" {
		return "", fmt.Errorf("%s at %s is a %s, not a file", path, rev, kind)
	}
	text, err := st.g.out("cat-file", "blob", blob)
	if err != nil {
		return "", fmt.Errorf("read %s at %s: %w", path, rev, err)
	}
	return text, nil
}

// mergeBase is a and b's merge base; found is false when they share no
// history (git exits 1), and any other failure is an error.
func (st *releaseState) mergeBase(a, b string) (base string, found bool, err error) {
	out, code, stderr, err := st.g.run("", "merge-base", a, b)
	switch {
	case err != nil:
		return "", false, err
	case code == 1:
		return "", false, nil
	case code != 0:
		return "", false, fmt.Errorf("git merge-base %s %s: exit %d: %s", a, b, code, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(out), true, nil
}

// firstDifference names the first line where got and want differ.
func firstDifference(got, want string) string {
	g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(g) || i < len(w); i++ {
		var gl, wl string
		if i < len(g) {
			gl = g[i]
		}
		if i < len(w) {
			wl = w[i]
		}
		if gl != wl {
			return fmt.Sprintf("line %d: the candidate has %q, develop %q", i+1, gl, wl)
		}
	}
	return "no line"
}

// replayPicks is check 8: replay the picks in order onto the base, each a
// `git merge-tree --write-tree --merge-base=<pick>^ <prev> <pick>` chained
// through throwaway commits, and list where the result differs from the
// candidate's tree. A conflicting pick stops the replay; it and the rest are
// listed as adapted. It lists, never refuses.
func (st *releaseState) replayPicks(p *releasePlan, sum *strings.Builder) error {
	if !p.picked {
		return nil
	}
	fmt.Fprintf(sum, "\n### Picks replayed onto %s\n\n", p.base.Name())
	prev := p.base.Commit
	writer := releaseGit{dir: st.g.dir, env: identityEnv(st.g.env)}
	for i, pk := range p.picks {
		parent, err := st.g.commit(pk.Dev + "^")
		if err != nil {
			return refuse("pick %s names %s, which has no parent to replay it from", pk.Commit, pk.Dev)
		}
		out, code, stderr, err := st.g.run("", "merge-tree", "--write-tree", "--no-messages", "--merge-base="+parent, prev, pk.Dev)
		if err != nil {
			return err
		}
		if code == 1 {
			var rest []string
			for _, r := range p.picks[i:] {
				rest = append(rest, "`"+r.Dev+"`")
			}
			fmt.Fprintf(sum, "- `%s` conflicts when replayed; it and the rest are adapted by hand: %s\n", pk.Dev, strings.Join(rest, ", "))
			return nil
		}
		if code != 0 {
			return fmt.Errorf("replay %s: git merge-tree exit %d: %s", pk.Dev, code, strings.TrimSpace(stderr))
		}
		tree := strings.SplitN(out, "\n", 2)[0]
		if prev, err = writer.line("commit-tree", tree, "-p", prev, "-m", "replay "+pk.Dev); err != nil {
			return err
		}
	}
	replayed, err := st.g.tree(prev)
	if err != nil {
		return err
	}
	rTree, err := st.g.tree(p.r)
	if err != nil {
		return err
	}
	names, err := st.g.out("diff", "--no-renames", "--name-only", replayed, rTree)
	if err != nil {
		return err
	}
	if strings.TrimSpace(names) == "" {
		fmt.Fprintf(sum, "- The picks replay to the candidate's tree exactly.\n")
		return nil
	}
	diff, err := st.g.out("diff", "--no-renames", replayed, rTree)
	if err != nil {
		return err
	}
	fmt.Fprintf(sum, "- The candidate differs from the replayed picks (adapted) in: %s\n\n```diff\n%s```\n",
		strings.Join(strings.Fields(names), ", "), diff)
	return nil
}

func tagNames(tags []releaseTag) []string {
	var out []string
	for _, t := range tags {
		out = append(out, t.Name())
	}
	return out
}

func versionList(vs []dist.Version) string {
	var out []string
	for _, v := range vs {
		out = append(out, v.String())
	}
	return strings.Join(out, ", ")
}

// cmdReleaseCheck is `proofrun release-check`, release.yml's validate.
func cmdReleaseCheck(args []string) int {
	fs := flag.NewFlagSet("release-check", flag.ContinueOnError)
	var o releaseCheckOptions
	fs.StringVar(&o.Kind, "kind", "", "candidate or tag (required)")
	fs.StringVar(&o.RefName, "ref-name", "", "GITHUB_REF_NAME: validate/release/vX.Y.Z or vX.Y.Z (required)")
	fs.StringVar(&o.SHA, "sha", "", "github.sha, the commit the run proves")
	fs.StringVar(&o.Version, "version", "", "the version input; may be empty on a tag run")
	fs.StringVar(&o.Abandon, "abandon", "", "tags to abandon, comma-separated (a candidate run only)")
	fs.StringVar(&o.AcceptLost, "accept-lost", "", "paths the develop-first check may lose, comma-separated")
	releasesFile := fs.String("releases", "", "the GitHub releases list, as `gh api --paginate repos/{o}/{r}/releases` writes it (required)")
	fs.StringVar(&o.AppLogin, "app-login", "", "the release App's bot login (required)")
	fs.StringVar(&o.Repo, "repo", ".", "a fetch-depth 0 checkout with origin/develop, origin/main and every tag")
	output := fs.String("output", "", "write the outputs here, in GITHUB_OUTPUT's form (appended)")
	summary := fs.String("summary", "", "append the approval summary here, markdown")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || (o.Kind != "candidate" && o.Kind != "tag") || o.RefName == "" || *releasesFile == "" || o.AppLogin == "" {
		fmt.Fprintln(os.Stderr, "release-check: -kind candidate|tag, -ref-name, -releases and -app-login are required")
		return 2
	}
	if o.Kind == "candidate" && o.SHA == "" {
		fmt.Fprintln(os.Stderr, "release-check: a candidate run needs -sha")
		return 2
	}
	rels, err := readReleases(*releasesFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "release-check: %v\n", err)
		return 1
	}
	o.Releases = rels
	out, sum, err := releaseCheck(o)
	if *summary != "" && sum != "" {
		if werr := appendFile(*summary, sum); werr != nil {
			fmt.Fprintf(os.Stderr, "release-check: %v\n", werr)
			return 1
		}
	}
	if err != nil {
		var r *refusal
		if errors.As(err, &r) {
			fmt.Fprintf(os.Stderr, "release-check: refused: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "release-check: %v\n", err)
		}
		return 1
	}
	if *output != "" {
		if err := appendFile(*output, out.githubOutput()); err != nil {
			fmt.Fprintf(os.Stderr, "release-check: %v\n", err)
			return 1
		}
	} else {
		fmt.Print(out.githubOutput())
	}
	return 0
}

// readReleases reads the GitHub releases list. `gh api --paginate` writes
// one JSON array per page, so every array in the file is read.
func readReleases(path string) ([]ghRelease, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the releases: %w", err)
	}
	rels, err := parseReleases(data)
	if err != nil {
		return nil, fmt.Errorf("%s is not the releases list (JSON arrays of releases): %w", path, err)
	}
	return rels, nil
}

// parseReleases reads one or more JSON arrays of releases, one per page. No
// array at all, a value that is not an array, and anything after the last
// array are errors, never an empty list.
func parseReleases(data []byte) ([]ghRelease, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	rels := []ghRelease{}
	pages := 0
	for {
		v, err := dec.ReadValue()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if v.Kind() != '[' {
			return nil, fmt.Errorf("page %d is a JSON %s, not an array", pages+1, v.Kind())
		}
		var page []ghRelease
		if err := json.Unmarshal(v, &page); err != nil {
			return nil, fmt.Errorf("page %d: %w", pages+1, err)
		}
		rels = append(rels, page...)
		pages++
	}
	if pages == 0 {
		return nil, errors.New("no JSON array")
	}
	return rels, nil
}

// appendFile appends text to path.
func appendFile(path, text string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(text); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
