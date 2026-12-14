package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
)

// baseRefReleasePrefix is the name of a release candidate branch before its
// version: validate/release/vX.Y.Z (design 10.1).
const baseRefReleasePrefix = "validate/release/"

// baseRefInput is what proof.yml's base step knows of the run it proves:
// GITHUB_REF_NAME and GITHUB_REF_TYPE, GITHUB_BASE_REF for a pull request,
// merge_group.base_ref for a merge group, and the commit.
type baseRefInput struct {
	RefName, RefType       string
	PRBase, MergeGroupBase string
	Commit                 string
	// Repo is a checkout with origin/develop and the tags, read only for a
	// release ref.
	Repo string
}

// errLandsOnDevelop is the refusal of a pull request or merge group into
// anything but develop: no change lands anywhere else.
var errLandsOnDevelop = errors.New("a pull request lands on " + integrationBranch)

// cmdBaseRef is `proofrun base-ref`: the one mapping from a ref to the base
// its proof diffs against (design 10.9), printed as one line.
func cmdBaseRef(args []string) int {
	return runBaseRef(args, os.Stdout, os.Stderr)
}

func runBaseRef(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("base-ref", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var in baseRefInput
	fs.StringVar(&in.RefName, "ref-name", "", "the ref the run is of (GITHUB_REF_NAME)")
	fs.StringVar(&in.RefType, "ref-type", "", "branch or tag (GITHUB_REF_TYPE)")
	fs.StringVar(&in.PRBase, "pr-base", "", "a pull request's target branch (GITHUB_BASE_REF)")
	fs.StringVar(&in.MergeGroupBase, "merge-group-base", "", "a merge group's target (merge_group.base_ref)")
	fs.StringVar(&in.Commit, "commit", "", "the commit the run proves")
	fs.StringVar(&in.Repo, "repo", ".", "a checkout with origin/develop and the tags")
	usage := "usage: proofrun base-ref -ref-name NAME -ref-type branch|tag [-pr-base REF] [-merge-group-base REF] -commit SHA [-repo DIR]"
	if err := fs.Parse(args); err != nil {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	var bad []string
	if fs.NArg() > 0 {
		bad = append(bad, "unexpected arguments: "+strings.Join(fs.Args(), " "))
	}
	if in.RefName == "" {
		bad = append(bad, "-ref-name is required")
	}
	if in.RefType != "branch" && in.RefType != "tag" {
		bad = append(bad, fmt.Sprintf("-ref-type must be branch or tag, not %q", in.RefType))
	}
	if in.Commit == "" {
		bad = append(bad, "-commit is required")
	}
	if len(bad) > 0 {
		for _, b := range bad {
			fmt.Fprintln(stderr, "proofrun base-ref:", b)
		}
		fmt.Fprintln(stderr, usage)
		return 2
	}
	base, err := baseRefFor(in)
	if err != nil {
		fmt.Fprintln(stderr, "proofrun base-ref:", err)
		return 1
	}
	fmt.Fprintln(stdout, base)
	return 0
}

// baseRefFor is design 10.9's table. A pull request or merge group lands on
// develop or is refused. Otherwise develop is the base of every ref but a
// release: a candidate branch validate/release/vX.Y.Z or a tag vX.Y.Z, whose
// base is develop when the commit is on origin/develop's first-parent line (a
// release from develop), and otherwise the newest tag of its series below its
// version (a picked release, which is built on that tag).
func baseRefFor(in baseRefInput) (string, error) {
	if in.PRBase != "" || in.MergeGroupBase != "" {
		for _, target := range []string{in.PRBase, strings.TrimPrefix(in.MergeGroupBase, "refs/heads/")} {
			if target != "" && target != integrationBranch {
				return "", fmt.Errorf("%w, and this one targets %q", errLandsOnDevelop, target)
			}
		}
		return integrationBranch, nil
	}
	v, release, err := baseRefRelease(in.RefName, in.RefType)
	if err != nil {
		return "", err
	}
	if !release {
		return integrationBranch, nil
	}
	g := releaseGit{dir: in.Repo}
	commit, err := g.line("rev-parse", "--verify", "--quiet", "--end-of-options", in.Commit+"^{commit}")
	if err != nil || commit == "" {
		return "", fmt.Errorf("%q is not a commit of %s", in.Commit, in.Repo)
	}
	line, err := g.out("rev-list", "--first-parent", "refs/remotes/origin/"+integrationBranch, "--")
	if err != nil {
		return "", fmt.Errorf("origin/%s's history cannot be read, so %s cannot be placed on it (fetch it with depth 0): %v", integrationBranch, v, err)
	}
	for _, c := range strings.Fields(line) {
		if c == commit {
			return integrationBranch, nil
		}
	}
	base, err := baseRefTag(g, v)
	if err != nil {
		return "", err
	}
	// The tag is named in full: a ref git resolves first (refs/<name>)
	// never stands in for it.
	built, err := g.isAncestor("refs/tags/"+base.Name(), commit)
	if err != nil {
		return "", err
	}
	if !built {
		return "", fmt.Errorf("%s (%s) is not on origin/%s's first-parent line, so it is a picked release, and it is not built on %s, the newest tag of its series below it", v, short(commit), integrationBranch, base.Name())
	}
	return base.Name(), nil
}

// baseRefRelease says whether a ref names a release, and which. A branch is a
// release only as validate/release/vX.Y.Z, and a branch under that prefix
// that names no version is refused rather than proven as develop's; a tag is
// a release only as vX.Y.Z, and any other tag is based on develop.
func baseRefRelease(refName, refType string) (dist.Version, bool, error) {
	switch refType {
	case "branch":
		rest, ok := strings.CutPrefix(refName, baseRefReleasePrefix)
		if !ok {
			return dist.Version{}, false, nil
		}
		v, err := dist.ParseVersion(rest)
		if err != nil {
			return dist.Version{}, false, fmt.Errorf("candidate branch %q is not %svX.Y.Z: %v", refName, baseRefReleasePrefix, err)
		}
		return v, true, nil
	case "tag":
		v, err := dist.ParseVersion(refName)
		if err != nil {
			return dist.Version{}, false, nil
		}
		return v, true, nil
	}
	return dist.Version{}, false, nil
}

// baseRefTag is a picked release's base: the newest tag of v's series below
// v, compared as versions, never as strings. It is seriesBase's answer, the
// one release-check and release-candidate pick onto (releaseState.baseOf), so
// the two cannot drift.
func baseRefTag(g releaseGit, v dist.Version) (releaseTag, error) {
	tags, err := g.listReleaseTags()
	if err != nil {
		return releaseTag{}, err
	}
	base, ok := seriesBase(tags, v)
	if !ok {
		return releaseTag{}, fmt.Errorf("%s is not on origin/%s's first-parent line, so it is a picked release, and there is no tag of the v%s series below %s to be its base", v, integrationBranch, v.Series(), v)
	}
	return base, nil
}
