package main

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
)

// The release model (docs/PROOFS.md, "Make a release"): develop is the
// integration line, main holds released code, a release is an annotated tag
// vX.Y.Z, and a candidate is the branch validate/release/vX.Y.Z.
const (
	candidatePrefix = "validate/release/"
	originDevelop   = "refs/remotes/origin/develop"
	originMain      = "refs/remotes/origin/main"
	pickTrailerKey  = "Cherry-picked-from"
)

// firstModelRelease is the first release made under the release model: a
// picked release's base must be at least it, because an older tag's own
// release.yml does not hold the model (a backport onto it is refused).
var firstModelRelease = dist.Version{Major: 0, Minor: 4, Patch: 1}

// releaseVersionFromRef reads the version a release run's ref names: a
// candidate branch validate/release/vX.Y.Z, or a tag vX.Y.Z as
// GITHUB_REF_NAME spells it.
func releaseVersionFromRef(kind, ref string) (dist.Version, error) {
	switch kind {
	case "candidate":
		rest, ok := strings.CutPrefix(ref, candidatePrefix)
		v, err := dist.ParseVersion(rest)
		if !ok || err != nil {
			return dist.Version{}, fmt.Errorf("%q is not a candidate branch %svX.Y.Z", ref, candidatePrefix)
		}
		return v, nil
	case "tag":
		v, err := dist.ParseVersion(ref)
		if err != nil {
			return dist.Version{}, fmt.Errorf("%q is not a release tag vX.Y.Z", ref)
		}
		return v, nil
	}
	return dist.Version{}, fmt.Errorf("kind %q is neither candidate nor tag", kind)
}

// compareVersions orders two versions.
func compareVersions(a, b dist.Version) int {
	return cmp.Or(cmp.Compare(a.Major, b.Major), cmp.Compare(a.Minor, b.Minor), cmp.Compare(a.Patch, b.Patch))
}

// sameSeries reports whether a and b share MAJOR.MINOR.
func sameSeries(a, b dist.Version) bool {
	return a.Major == b.Major && a.Minor == b.Minor
}

// lowerSeries reports whether a's series is below b's.
func lowerSeries(a, b dist.Version) bool {
	return a.Major < b.Major || (a.Major == b.Major && a.Minor < b.Minor)
}

// parseCSV splits a comma-separated input into its trimmed, non-empty,
// distinct items, sorted.
func parseCSV(s string) []string {
	var out []string
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" && !slices.Contains(out, item) {
			out = append(out, item)
		}
	}
	slices.Sort(out)
	return out
}

// parseAbandon reads the abandon input: tags, each a version, normalised to
// one sorted list.
func parseAbandon(s string) ([]string, error) {
	items := parseCSV(s)
	versions := make([]dist.Version, 0, len(items))
	for _, item := range items {
		v, err := dist.ParseVersion(item)
		if err != nil {
			return nil, fmt.Errorf("abandon names %q, which is not a release tag vX.Y.Z", item)
		}
		versions = append(versions, v)
	}
	slices.SortFunc(versions, compareVersions)
	out := make([]string, len(versions))
	for i, v := range versions {
		out[i] = v.String()
	}
	return out, nil
}

// releaseTag is one v* tag of the repository.
type releaseTag struct {
	Version   dist.Version
	Commit    string // what the tag peels to
	Annotated bool
}

// Name is the tag's name, vX.Y.Z.
func (t releaseTag) Name() string { return t.Version.String() }

// listReleaseTags reads every tag that is a version, ascending. A tag that
// is not vMAJOR.MINOR.PATCH is no release and is left out; one that is and
// names no commit is an error.
func (g releaseGit) listReleaseTags() ([]releaseTag, error) {
	out, err := g.out("for-each-ref",
		"--format=%(refname:strip=2) %(objecttype) %(objectname) %(*objecttype) %(*objectname)", "refs/tags/v*")
	if err != nil {
		return nil, err
	}
	var tags []releaseTag
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		v, err := dist.ParseVersion(f[0])
		if err != nil {
			continue
		}
		tag := releaseTag{Version: v, Commit: f[2], Annotated: f[1] == "tag"}
		switch {
		case tag.Annotated && len(f) == 5 && f[3] == "commit":
			tag.Commit = f[4]
		case tag.Annotated || f[1] != "commit":
			// A tag of a tag, a tree or a blob: peel it all the way. One
			// that names no commit is an error, never left out: a release
			// check that counted the tags without it could decide wrongly.
			if tag.Commit, err = g.commit("refs/tags/" + f[0]); err != nil {
				return nil, fmt.Errorf("tag %s names no commit, and a v* tag names a release commit: %w", f[0], err)
			}
		}
		tags = append(tags, tag)
	}
	slices.SortFunc(tags, func(a, b releaseTag) int { return compareVersions(a.Version, b.Version) })
	return tags, nil
}
