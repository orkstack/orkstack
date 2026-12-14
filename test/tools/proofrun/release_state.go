package main

import (
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
)

// ghAsset is one asset of a GitHub release.
type ghAsset struct {
	Name string `json:"name"`
}

// ghRelease is one GitHub release, as `GET /repos/{o}/{r}/releases` lists it.
type ghRelease struct {
	TagName string `json:"tag_name"`
	Draft   bool   `json:"draft"`
	Author  struct {
		Login string `json:"login"`
	} `json:"author"`
	Assets []ghAsset `json:"assets"`
}

// expectedAssets is what a published release carries: the checksums file and
// every archive (internal/dist).
func expectedAssets() []string {
	names := []string{dist.SumsFile}
	for _, target := range dist.Targets() {
		names = append(names, target.Asset())
	}
	return names
}

// releaseState is what the release commands read once from a repository and
// the GitHub releases: the v* tags, main's release and which tags are
// published.
type releaseState struct {
	g        releaseGit
	tags     []releaseTag // ascending
	releases []ghRelease  // nil: not known (release-candidate without -releases)
	appLogin string
	main     *releaseTag // main's release: the highest tag origin/main reaches; nil for none
}

// loadReleaseState reads the tags and main's release. rels nil means the
// releases are not known.
func loadReleaseState(g releaseGit, rels []ghRelease) (*releaseState, error) {
	tags, err := g.listReleaseTags()
	if err != nil {
		return nil, err
	}
	st := &releaseState{g: g, tags: tags, releases: rels}
	for i := len(tags) - 1; i >= 0; i-- {
		ok, err := g.isAncestor(tags[i].Commit, originMain)
		if err != nil {
			return nil, fmt.Errorf("does origin/main reach %s: %w", tags[i].Name(), err)
		}
		if ok {
			st.main = &tags[i]
			break
		}
	}
	return st, nil
}

// known reports whether the GitHub releases were read.
func (st *releaseState) known() bool { return st.releases != nil }

// tag returns the tag of version v.
func (st *releaseState) tag(v dist.Version) (releaseTag, bool) {
	for _, t := range st.tags {
		if t.Version == v {
			return t, true
		}
	}
	return releaseTag{}, false
}

// published reports whether tag has a published GitHub release: not a
// draft, made by the release App, carrying every expected asset. A release
// anyone else made does not count.
func (st *releaseState) published(tag string) bool {
	for _, rel := range st.releases {
		if rel.TagName != tag || rel.Draft || st.appLogin == "" || rel.Author.Login != st.appLogin {
			continue
		}
		have := map[string]bool{}
		for _, a := range rel.Assets {
			have[a.Name] = true
		}
		all := true
		for _, name := range expectedAssets() {
			all = all && have[name]
		}
		if all {
			return true
		}
	}
	return false
}

// publishedForSections is published, or, when the releases are not known,
// true: a local candidate then holds every tag's section to develop's.
func (st *releaseState) publishedForSections(tag string) bool {
	return !st.known() || st.published(tag)
}

// mainReaches reports whether origin/main reaches commit.
func (st *releaseState) mainReaches(commit string) (bool, error) {
	return st.g.isAncestor(commit, originMain)
}

// others is every tag but version's own: a tag run ignores its own tag for
// "highest" and its base.
func (st *releaseState) others(v dist.Version) []releaseTag {
	return slices.DeleteFunc(slices.Clone(st.tags), func(t releaseTag) bool { return t.Version == v })
}

// highest reports whether v is above every tag but its own, abandoned
// ones included, and names the highest tag when it is not.
func (st *releaseState) highest(v dist.Version) (bool, string) {
	others := st.others(v)
	if len(others) == 0 {
		return true, ""
	}
	top := others[len(others)-1]
	return compareVersions(v, top.Version) > 0, top.Name()
}

// baseOf is the newest tag of v's series below v: a picked release's base.
func (st *releaseState) baseOf(v dist.Version) (releaseTag, bool) {
	return seriesBase(st.tags, v)
}

// seriesBase is the newest of tags (ascending) in v's series below v: a
// picked release's base, for the release commands and proofrun base-ref alike.
func seriesBase(tags []releaseTag, v dist.Version) (releaseTag, bool) {
	for i := len(tags) - 1; i >= 0; i-- {
		t := tags[i]
		if sameSeries(t.Version, v) && compareVersions(t.Version, v) < 0 {
			return t, true
		}
	}
	return releaseTag{}, false
}

// stranded is every tag above main's release, abandoned ones and version's
// own excepted, that is published while origin/main does not reach it.
func (st *releaseState) stranded(v dist.Version, abandon []string) ([]releaseTag, error) {
	var out []releaseTag
	for _, t := range st.others(v) {
		if slices.Contains(abandon, t.Name()) || (st.main != nil && compareVersions(t.Version, st.main.Version) <= 0) {
			continue
		}
		if !st.published(t.Name()) {
			continue
		}
		reached, err := st.mainReaches(t.Commit)
		if err != nil {
			return nil, err
		}
		if !reached {
			out = append(out, t)
		}
	}
	return out, nil
}

// onDevelopFirstParent reports whether commit is on origin/develop's
// first-parent history: a release from develop.
func (st *releaseState) onDevelopFirstParent(commit string) (bool, error) {
	out, err := st.g.out("rev-list", "--first-parent", originDevelop)
	if err != nil {
		return false, err
	}
	for _, c := range strings.Fields(out) {
		if c == commit {
			return true, nil
		}
	}
	return false, nil
}

// identityEnv is env with a fixed identity for the commits release-check
// writes and throws away (the replay's), so it needs no git identity.
func identityEnv(env []string) []string {
	if env == nil {
		env = os.Environ()
	}
	return append(slices.Clone(env), "GIT_AUTHOR_NAME=proofrun", "GIT_AUTHOR_EMAIL=proofrun@invalid",
		"GIT_COMMITTER_NAME=proofrun", "GIT_COMMITTER_EMAIL=proofrun@invalid")
}
