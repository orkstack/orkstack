package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
)

// releaseCandidateOptions is one `proofrun release-candidate` run.
type releaseCandidateOptions struct {
	Repo       string
	Env        []string
	Version    string
	From       string // a develop commit, or the base tag of a picked release
	Picks      string // develop commits, space-separated, in order
	Abandon    string
	AcceptLost string
	Continue   bool
	Releases   []ghRelease // nil: not known
	AppLogin   string
}

// releaseCandidate builds a candidate locally, detached, and runs checks 2
// to 5 and 8 on it through release-check's own functions. It pushes
// nothing: it returns the approval summary, which says what to push.
//
// A release from develop is the commit FROM itself. A picked release
// checks FROM out (its series' newest tag), then cherry-picks each pick
// and rebuilds its message with bundle-message. A pick that conflicts stops
// for the person to resolve; the same command with -continue resumes.
func releaseCandidate(o releaseCandidateOptions) (string, error) {
	g := releaseGit{dir: o.Repo, env: o.Env}
	if err := g.requireGit(2, 40, "release-candidate (git merge-tree --merge-base)"); err != nil {
		return "", err
	}
	v, err := dist.ParseVersion(o.Version)
	if err != nil {
		return "", refuse("%v", err)
	}
	abandon, err := parseAbandon(o.Abandon)
	if err != nil {
		return "", refuse("%v", err)
	}
	if ok, err := g.yes("rev-parse", "--verify", "--quiet", "refs/tags/"+v.String()); err != nil {
		return "", err
	} else if ok {
		return "", refuse("tag %s already exists: a candidate is for a version not yet tagged", v)
	}
	st, err := loadReleaseState(g, o.Releases)
	if err != nil {
		return "", err
	}
	st.appLogin = o.AppLogin
	picks := strings.Fields(o.Picks)
	if o.Continue && len(picks) == 0 {
		return "", refuse("-continue resumes a picked candidate, and no picks are named: a release from develop is built again without -continue")
	}
	for i, pick := range picks {
		full, found, err := g.lookupCommit(pick)
		if err != nil {
			return "", err
		}
		if !found {
			return "", refuse("the pick %q is not a commit of the repository", pick)
		}
		picks[i] = full
	}
	picking, err := g.yes("rev-parse", "--verify", "--quiet", "CHERRY_PICK_HEAD")
	if err != nil {
		return "", err
	}
	if !o.Continue {
		if picking {
			return "", refuse("a cherry-pick is in progress: resolve it and run release-candidate again with -continue, or abort it with `git cherry-pick --abort`")
		}
		if dirty, err := g.out("status", "--porcelain", "--untracked-files=no"); err != nil {
			return "", err
		} else if strings.TrimSpace(dirty) != "" {
			return "", refuse("the worktree has uncommitted changes; a candidate is built on a clean checkout")
		}
	}

	if len(picks) == 0 {
		r, found, err := g.lookupCommit(o.From)
		if err != nil {
			return "", err
		}
		if !found {
			return "", refuse("FROM %q is not a commit of the repository", o.From)
		}
		if ok, err := st.onDevelopFirstParent(r); err != nil {
			return "", err
		} else if !ok {
			return "", refuse("FROM %s is not on origin/develop's first-parent history: a release from develop is a develop commit, and a picked release names its base tag as FROM and its PICKS", o.From)
		}
		if _, err := g.out("checkout", "-q", "--detach", r); err != nil {
			return "", err
		}
	} else {
		base, ok := st.baseOf(v)
		if !ok {
			return "", refuse("no tag of the series %s is below %s to pick onto", v.Series(), v)
		}
		if o.From != base.Name() {
			return "", refuse("FROM %s is not the series' newest tag %s: a picked release is cut from its series' newest tag (an abandoned one included, named in ABANDON)", o.From, base.Name())
		}
		// Refused before anything is picked; check 2 holds the built
		// candidate to the same rules.
		if next := (dist.Version{Major: base.Version.Major, Minor: base.Version.Minor, Patch: base.Version.Patch + 1}); next != v {
			return "", refuse("a picked release is its base plus one: its base %s plus one is %s, not %s", base.Name(), next, v)
		}
		if compareVersions(base.Version, firstModelRelease) < 0 {
			return "", refuse("the base %s predates the release model (its first release is %s): the series is not supported", base.Name(), firstModelRelease)
		}
		if err := applyPicks(g, base, picks, o.Continue, picking); err != nil {
			return "", err
		}
	}

	r, err := g.commit("HEAD")
	if err != nil {
		return "", err
	}
	// What was built is what HEAD is, on a clean worktree: the summary
	// offers exactly this commit for pushing.
	if len(picks) == 0 {
		want, err := g.commit(o.From)
		if err != nil {
			return "", err
		}
		if r != want {
			return "", refuse("HEAD is %s, not the develop commit %s the candidate is", r, o.From)
		}
	}
	if dirty, err := g.out("status", "--porcelain", "--untracked-files=no"); err != nil {
		return "", err
	} else if strings.TrimSpace(dirty) != "" {
		return "", refuse("the worktree has uncommitted changes after the candidate %s was built; nothing is offered for pushing", r)
	}
	hi, _ := st.highest(v)
	p := &releasePlan{version: v, r: r, abandon: abandon, acceptLost: parseCSV(o.AcceptLost), highest: hi}
	var sum strings.Builder
	fmt.Fprintf(&sum, "## Release candidate: %s\n\n- Commit: `%s` (checked out, detached)\n", v, r)
	if !st.known() {
		fmt.Fprintf(&sum, "- The GitHub releases were not read (-releases): every tag counts as unpublished, so none is stranded, and every tag's section is held to develop's.\n")
	}
	if err := st.runChecks(p, &sum); err != nil {
		return sum.String(), err
	}
	fmt.Fprintf(&sum, "\nNothing was pushed. To prove it: `git push origin %s:refs/heads/%s%s`, then dispatch nightly.yml and release.yml on that branch.\n", r, candidatePrefix, v)
	return sum.String(), nil
}

// applyPicks checks the base out and cherry-picks each pick onto it, each
// message rebuilt by bundle-message. With resume, it first concludes a
// cherry-pick the person resolved, then applies the picks HEAD does not
// carry yet.
func applyPicks(g releaseGit, base releaseTag, picks []string, resume, picking bool) error {
	if !resume {
		if _, err := g.out("checkout", "-q", "--detach", base.Commit); err != nil {
			return err
		}
	} else if picking {
		pick, err := g.commit("CHERRY_PICK_HEAD")
		if err != nil {
			return err
		}
		editor := releaseGit{dir: g.dir, env: append(slices.Clone(envOrProcess(g.env)), "GIT_EDITOR=true")}
		if _, code, stderr, err := editor.run("", "cherry-pick", "--continue"); err != nil {
			return err
		} else if code != 0 {
			return refuse("git cherry-pick --continue failed (%s): resolve every conflict and `git add` it first", strings.TrimSpace(stderr))
		}
		if err := retrailer(g, pick); err != nil {
			return err
		}
	}
	if ok, err := g.isAncestor(base.Commit, "HEAD"); err != nil {
		return err
	} else if !ok {
		return refuse("HEAD is not on top of the base %s; start again without -continue", base.Name())
	}
	done, err := g.out("rev-list", "--reverse", "HEAD", "^"+base.Commit)
	if err != nil {
		return err
	}
	applied := strings.Fields(done)
	if len(applied) > len(picks) {
		return refuse("HEAD carries %d commits on %s, more than the %d picks; start again without -continue", len(applied), base.Name(), len(picks))
	}
	for i, c := range applied {
		msg, err := g.out("log", "-1", "--format=%B", c)
		if err != nil {
			return err
		}
		dev, err := pickTrailer(g.env, msg)
		if err != nil && !errors.Is(err, errNoPickTrailer) {
			return err
		}
		if err != nil || dev != picks[i] {
			return refuse("commit %s on %s is not the pick of %s; start again without -continue", c, base.Name(), picks[i])
		}
	}
	for _, pick := range picks[len(applied):] {
		_, code, stderr, err := g.run("", "cherry-pick", pick)
		if err != nil {
			return err
		}
		if code != 0 {
			ok, err := g.yes("rev-parse", "--verify", "--quiet", "CHERRY_PICK_HEAD")
			if err != nil {
				return fmt.Errorf("git cherry-pick %s: exit %d (%s), and whether it stopped on a conflict cannot be read: %w", pick, code, strings.TrimSpace(stderr), err)
			}
			if ok {
				return refuse("the pick of %s stops on a conflict: resolve it, `git add` the files, then run release-candidate again with the same flags and -continue (CONTINUE=1); never `git cherry-pick --continue` by hand, which leaves the pick without its trailer", pick)
			}
			return fmt.Errorf("git cherry-pick %s: exit %d: %s", pick, code, strings.TrimSpace(stderr))
		}
		if err := retrailer(g, pick); err != nil {
			return err
		}
	}
	return nil
}

// retrailer rewrites HEAD's message, the pick of dev, through bundle-message.
func retrailer(g releaseGit, dev string) error {
	msg, err := g.out("log", "-1", "--format=%B", "HEAD")
	if err != nil {
		return err
	}
	text, err := bundleMessage(g.env, dev, msg)
	if err != nil {
		return refuse("the pick of %s: %v", dev, err)
	}
	_, err = g.outIn(text, "commit", "-q", "--amend", "--cleanup=verbatim", "-F", "-")
	return err
}

// envOrProcess is env, or the process environment when env is nil.
func envOrProcess(env []string) []string {
	if env == nil {
		return os.Environ()
	}
	return env
}

// cmdReleaseCandidate is `proofrun release-candidate` (make release-candidate).
func cmdReleaseCandidate(args []string) int {
	fs := flag.NewFlagSet("release-candidate", flag.ContinueOnError)
	var o releaseCandidateOptions
	fs.StringVar(&o.Version, "version", "", "the release, vX.Y.Z (required)")
	fs.StringVar(&o.From, "from", "", "a develop commit, or the series' newest tag for a picked release (required)")
	fs.StringVar(&o.Picks, "picks", "", "develop commits to pick, space-separated, in order")
	fs.StringVar(&o.Abandon, "abandon", "", "tags to abandon, comma-separated")
	fs.StringVar(&o.AcceptLost, "accept-lost", "", "paths the develop-first check may lose, comma-separated")
	fs.BoolVar(&o.Continue, "continue", false, "resume after resolving a conflicting pick")
	fs.StringVar(&o.Repo, "repo", ".", "the repository, with origin/develop, origin/main and every tag fetched")
	releasesFile := fs.String("releases", "", "optional: the GitHub releases list, as release-check reads it; without it every tag counts as unpublished")
	fs.StringVar(&o.AppLogin, "app-login", "", "optional, with -releases: the release App's bot login")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || o.Version == "" || o.From == "" {
		fmt.Fprintln(os.Stderr, "release-candidate: -version and -from are required, and nothing else")
		return 2
	}
	if *releasesFile != "" {
		rels, err := readReleases(*releasesFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "release-candidate: %v\n", err)
			return 1
		}
		o.Releases = rels
	}
	sum, err := releaseCandidate(o)
	fmt.Print(sum)
	if err != nil {
		var r *refusal
		if errors.As(err, &r) {
			fmt.Fprintf(os.Stderr, "release-candidate: refused: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "release-candidate: %v\n", err)
		}
		return 1
	}
	return 0
}
