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

// release-main moves main to a highest release after it publishes: by a
// non-forced fast-forward when main is an ancestor of the release, otherwise
// by a merge commit whose tree is exactly the release's, also pushed as a
// fast-forward. It moves main only forward in version, so a backport, or a
// release another has overtaken, moves nothing.
//
// It works in a fresh bare repository with a named promisor remote: the
// fetch takes commits and trees only (--filter=blob:none), and every read
// and the push run with GIT_NO_LAZY_FETCH=1, so nothing it does fetches a
// blob or depends on one. It takes no token: the workflow gives git its
// credential (an http.extraheader), as for any fetch.

// releaseMainOptions is one release-main run.
type releaseMainOptions struct {
	Tag      string
	Remote   string
	Releases []ghRelease
	AppLogin string
	Workdir  string   // "" is a temporary directory, removed after
	Env      []string // nil is the process environment
}

// releaseMain moves main for tag and returns its line, "moved: <how> (<why>)".
func releaseMain(o releaseMainOptions) (string, error) {
	v, err := dist.ParseVersion(o.Tag)
	if err != nil {
		return "", refuse("-tag: %v", err)
	}
	if err := checkRemote(o.Remote); err != nil {
		return "", err
	}
	work := o.Workdir
	if work == "" {
		if work, err = os.MkdirTemp("", "release-main-"); err != nil {
			return "", err
		}
		defer os.RemoveAll(work)
	} else {
		if entries, err := os.ReadDir(work); err == nil && len(entries) > 0 {
			return "", refuse("-workdir %s is not empty; release-main works in a fresh repository", work)
		}
		if err := os.MkdirAll(work, 0o755); err != nil {
			return "", err
		}
	}
	env := append(slices.Clone(envOrProcess(o.Env)), "GIT_NO_LAZY_FETCH=1")
	g := releaseGit{dir: work, env: env}
	if err := g.requireGit(2, 44, "release-main (GIT_NO_LAZY_FETCH)"); err != nil {
		return "", err
	}
	for _, args := range [][]string{
		{"init", "-q", "--bare"},
		{"remote", "add", "origin", o.Remote},
		{"config", "remote.origin.promisor", "true"},
		{"config", "remote.origin.partialclonefilter", "blob:none"},
		{"fetch", "-q", "--no-tags", "--filter=blob:none", "origin",
			"+refs/heads/main:" + originMain, "+refs/heads/develop:" + originDevelop, "+refs/tags/v*:refs/tags/v*"},
	} {
		if _, err := g.out(args...); err != nil {
			return "", err
		}
	}
	tagRef := "refs/tags/" + v.String()
	if ok, err := g.yes("rev-parse", "--verify", "--quiet", tagRef); err != nil {
		return "", err
	} else if !ok {
		return "", refuse("%s is not a tag on the remote", v)
	}
	if kind, err := g.line("cat-file", "-t", tagRef); err != nil {
		return "", fmt.Errorf("read the kind of %s: %w", tagRef, err)
	} else if kind != "tag" {
		return "", refuse("%s is not an annotated tag on the remote", v)
	}
	r, err := g.commit(tagRef)
	if err != nil {
		return "", err
	}
	st, err := loadReleaseState(g, o.Releases)
	if err != nil {
		return "", err
	}
	st.appLogin = o.AppLogin
	if !st.published(v.String()) {
		return "", refuse("%s has no published release (not a draft, made by %s, with every asset): release-main moves main only to a published release", v, o.AppLogin)
	}

	main, err := g.commit(originMain)
	if err != nil {
		return "", err
	}
	if _, err := g.out("cat-file", "-e", main); err != nil {
		return "", err
	}
	raw, err := g.out("cat-file", "-p", main)
	if err != nil {
		return "", err
	}
	var tree string
	var parents []string
	for _, line := range strings.Split(raw, "\n") {
		if line == "" {
			break
		}
		if t, ok := strings.CutPrefix(line, "tree "); ok {
			tree = t
		} else if p, ok := strings.CutPrefix(line, "parent "); ok {
			parents = append(parents, p)
		}
	}
	rTree, err := g.tree(r)
	if err != nil {
		return "", err
	}
	switch {
	case main == r:
		return fmt.Sprintf("moved: none (main is already %s)", v), nil
	case len(parents) == 2 && parents[1] == r && tree == rTree:
		return fmt.Sprintf("moved: none (main is already the merge of %s)", v), nil
	}
	for _, t := range st.tags {
		if compareVersions(t.Version, v) <= 0 {
			continue
		}
		reached, err := st.mainReaches(t.Commit)
		if err != nil {
			return "", err
		}
		switch {
		case reached:
			return fmt.Sprintf("moved: none (%s is not above %s, which main reaches: main moves only forward in version)", v, t.Name()), nil
		case st.published(t.Name()):
			return fmt.Sprintf("moved: none (%s is not above the published %s: main moves only forward in version)", v, t.Name()), nil
		default:
			// A tag above it, published or not, makes it no highest
			// release: a backport never moves main.
			return fmt.Sprintf("moved: none (%s is not the highest tag, %s is above it: only the highest release moves main, and a backport never does)", v, t.Name()), nil
		}
	}
	if in, err := g.isAncestor(r, main); err != nil {
		return "", err
	} else if in {
		return fmt.Sprintf("moved: none (main already contains %s)", v), nil
	}

	how := "fast-forward"
	target := r
	ff, err := g.isAncestor(main, r)
	if err != nil {
		return "", err
	}
	if !ff {
		how = "merge"
		ident, err := taggerIdentity(g, tagRef, env)
		if err != nil {
			return "", err
		}
		writer := releaseGit{dir: work, env: append(env, ident...)}
		if target, err = writer.line("commit-tree", rTree, "-p", main, "-p", r, "-m", "chore(release): "+v.String()); err != nil {
			return "", err
		}
	}
	if _, err := g.out("push", "-q", "origin", target+":refs/heads/main"); err != nil {
		return "", fmt.Errorf("push main: %w", err)
	}
	if ff {
		return fmt.Sprintf("moved: fast-forward (main %s to %s, %s)", short(main), short(r), v), nil
	}
	return fmt.Sprintf("moved: %s (main %s to %s, a merge with %s whose tree is %s's)", how, short(main), short(target), short(r), v), nil
}

// taggerIdentity names the merge commit's author and committer: the tag's
// tagger (github-actions[bot], the identity release.yml's tag step tags
// with), unless the environment already names both. One named alone is
// replaced too, and a tag whose tagger cannot be read is an error, so neither
// is ever left to git's guess.
func taggerIdentity(g releaseGit, tagRef string, env []string) ([]string, error) {
	author, committer := false, false
	for _, kv := range env {
		author = author || strings.HasPrefix(kv, "GIT_AUTHOR_NAME=")
		committer = committer || strings.HasPrefix(kv, "GIT_COMMITTER_NAME=")
	}
	if author && committer {
		return nil, nil
	}
	out, err := g.out("for-each-ref", "--format=%(taggername)%00%(taggeremail:trim)", tagRef)
	if err != nil {
		return nil, fmt.Errorf("read the tagger of %s: %w", tagRef, err)
	}
	name, email, ok := strings.Cut(strings.TrimSpace(out), "\x00")
	if !ok || name == "" {
		return nil, fmt.Errorf("%s names no tagger, so the merge has no identity to be written with", tagRef)
	}
	return []string{"GIT_AUTHOR_NAME=" + name, "GIT_AUTHOR_EMAIL=" + email, "GIT_COMMITTER_NAME=" + name, "GIT_COMMITTER_EMAIL=" + email}, nil
}

// checkRemote refuses a -remote git would read as an option.
func checkRemote(remote string) error {
	if remote == "" || strings.HasPrefix(remote, "-") {
		return refuse("-remote %q is not a repository URL", remote)
	}
	return nil
}

// cmdReleaseMain is `proofrun release-main`, release.yml's release-main job.
func cmdReleaseMain(args []string) int {
	fs := flag.NewFlagSet("release-main", flag.ContinueOnError)
	var o releaseMainOptions
	fs.StringVar(&o.Tag, "tag", "", "the release, vX.Y.Z (required)")
	fs.StringVar(&o.Remote, "remote", "", "the repository's URL (required); git's own credential config authenticates")
	releasesFile := fs.String("releases", "", "the GitHub releases list, read after publish (required)")
	fs.StringVar(&o.AppLogin, "app-login", "", "the release App's bot login (required)")
	fs.StringVar(&o.Workdir, "workdir", "", "an empty directory to work in (default: a temporary one)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || o.Tag == "" || o.Remote == "" || *releasesFile == "" || o.AppLogin == "" {
		fmt.Fprintln(os.Stderr, "release-main: -tag, -remote, -releases and -app-login are required, and nothing else")
		return 2
	}
	if _, err := dist.ParseVersion(o.Tag); err != nil {
		fmt.Fprintf(os.Stderr, "release-main: -tag: %v\n", err)
		return 2
	}
	if err := checkRemote(o.Remote); err != nil {
		fmt.Fprintf(os.Stderr, "release-main: %v\n", err)
		return 2
	}
	rels, err := readReleases(*releasesFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "release-main: %v\n", err)
		return 1
	}
	o.Releases = rels
	line, err := releaseMain(o)
	if err != nil {
		var r *refusal
		if errors.As(err, &r) {
			fmt.Fprintf(os.Stderr, "release-main: refused: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "release-main: %v\n", err)
		}
		return 1
	}
	fmt.Println(line)
	return 0
}
