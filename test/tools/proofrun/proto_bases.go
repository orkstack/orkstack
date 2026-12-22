package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strings"

	"github.com/orkstack/orkstack/internal/dist"
	"github.com/orkstack/orkstack/internal/stablejson"
)

// protoBase is one release tag in the proto base set: its tag and the commit
// its annotated tag peels to.
type protoBase struct {
	Tag    string `json:"tag"`
	Commit string `json:"commit"`
}

// protoBasesFile is the file `proofrun proto-bases -o` writes and
// `proofrun proto-check -bases` reads.
type protoBasesFile struct {
	At    string      `json:"at"`
	Bases []protoBase `json:"bases"`
}

// canonicalRemoteURLs is the exact allowlist of origin URLs (design
// PROTO-BREAKING point 4). A URL is canonical only if it is one of these,
// with or without ".git".
var canonicalRemoteURLs = []string{
	"https://github.com/orkstack/orkstack",
	"git@github.com:orkstack/orkstack",
	"ssh://git@github.com/orkstack/orkstack",
}

func isCanonicalRemoteURL(u string) bool {
	u = strings.TrimSpace(u)
	for _, base := range canonicalRemoteURLs {
		if u == base || u == base+".git" {
			return true
		}
	}
	return false
}

type gitErr struct {
	msg  string
	code int // exit status the command returns
}

func (e *gitErr) Error() string { return e.msg }

func gitFail(code int, format string, args ...any) *gitErr {
	return &gitErr{code: code, msg: fmt.Sprintf(format, args...)}
}

// localGit runs a local git command (no network) and returns stdout, exit
// code and stderr. err is non-nil only when git could not be started.
func localGit(dir string, args ...string) (stdout string, code int, stderr string, err error) {
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	var out, errb bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errb
	runErr := cmd.Run()
	code = 0
	if runErr != nil {
		var exit *exec.ExitError
		if errors.As(runErr, &exit) {
			code = exit.ExitCode()
		} else {
			return "", -1, errb.String(), runErr
		}
	}
	return out.String(), code, errb.String(), nil
}

func repoScriptPath(name string) string {
	rel := filepath.Join("scripts", name)
	tryUp := func(start string) (string, bool) {
		if start == "" {
			return "", false
		}
		d := start
		for {
			p := filepath.Join(d, rel)
			if _, err := os.Stat(p); err == nil {
				return p, true
			}
			parent := filepath.Dir(d)
			if parent == d {
				return "", false
			}
			d = parent
		}
	}
	if wd, err := os.Getwd(); err == nil {
		if p, ok := tryUp(wd); ok {
			return p
		}
	}
	if exe, err := os.Executable(); err == nil {
		if p, ok := tryUp(filepath.Dir(exe)); ok {
			return p
		}
	}
	if _, file, _, ok := runtime.Caller(0); ok {
		if p, ok := tryUp(filepath.Dir(file)); ok {
			return p
		}
	}
	return rel
}

// chooseCanonicalRemote selects the one canonical remote: origin when it is
// canonical, otherwise the one other canonical remote. A selected remote must
// have exactly one fetch URL. missing is true when no remote is canonical.
func chooseCanonicalRemote(dir string) (remote string, missing bool, err error) {
	out, code, stderr, runErr := localGit(dir, "remote")
	if runErr != nil {
		return "", false, gitFail(1, "git remote: %v", runErr)
	}
	if code != 0 {
		return "", false, gitFail(1, "git remote: exit %d: %s", code, strings.TrimSpace(stderr))
	}
	var names []string
	for _, l := range strings.Split(out, "\n") {
		if t := strings.TrimSpace(l); t != "" {
			names = append(names, t)
		}
	}
	sort.Strings(names)
	type cand struct {
		name string
		urls []string
	}
	var cands []cand
	originPresent := slices.Contains(names, "origin")
	for _, name := range names {
		uout, ucode, ustderr, uerr := localGit(dir, "remote", "get-url", "--all", name)
		if uerr != nil {
			return "", false, gitFail(1, "git remote get-url --all %s: %v", name, uerr)
		}
		if ucode != 0 {
			return "", false, gitFail(1, "git remote get-url --all %s: exit %d: %s", name, ucode, strings.TrimSpace(ustderr))
		}
		var urls []string
		for _, l := range strings.Split(uout, "\n") {
			if t := strings.TrimSpace(l); t != "" {
				urls = append(urls, t)
			}
		}
		canonical := len(urls) == 1 && isCanonicalRemoteURL(urls[0])
		if len(urls) != 1 {
			// A remote holding a canonical URL beside another is refused:
			// which URL would be fetched is ambiguous.
			for _, u := range urls {
				if isCanonicalRemoteURL(u) {
					return "", false, gitFail(1, "proto-bases: remote %s has %d URLs: a canonical remote must have exactly one (git remote get-url --all %s)", name, len(urls), name)
				}
			}
		}
		if canonical {
			cands = append(cands, cand{name: name, urls: urls})
		}
	}
	for _, c := range cands {
		if c.name == "origin" {
			return "origin", false, nil
		}
	}
	if len(cands) == 1 {
		return cands[0].name, false, nil
	}
	if len(cands) > 1 {
		ns := make([]string, len(cands))
		for i, c := range cands {
			ns[i] = c.name
		}
		if !originPresent {
			return "", false, gitFail(1, "proto-bases: more than one canonical remote and no origin: %s; make origin https://github.com/orkstack/orkstack.git", strings.Join(ns, ", "))
		}
		return "", false, gitFail(1, "proto-bases: more than one canonical remote: %s", strings.Join(ns, ", "))
	}
	return "", true, nil
}

// remoteReleaseTag is one release tag as origin reports it: the tag and the
// commit its peeled `^{}` line names.
type remoteReleaseTag struct {
	Tag    string
	Commit string
	Ver    dist.Version
}

var releaseTagNameRE = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
var hexIDRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

// parseLsRemoteTags parses `git ls-remote --tags` output. Release tags are
// vMAJOR.MINOR.PATCH; non-release names are ignored. A kept tag must have
// both its tag line and its peeled `^{}` line, each with a 40-hex id. The
// result is sorted by version and does not depend on input line order. A
// duplicate name with differing ids is refused.
func parseLsRemoteTags(data []byte) ([]remoteReleaseTag, error) {
	type entry struct {
		tagLine, peeledLine string
		hasTag, hasPeeled   bool
	}
	entries := map[string]*entry{}
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSuffix(raw, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.SplitN(line, "\t", 2)
		if len(fields) != 2 {
			// A malformed non-release line is harmless; a malformed release
			// line is refused below if we can see one. Ignore lines that are
			// not refs/tags/v...
			continue
		}
		id, ref := fields[0], fields[1]
		name, ok := strings.CutPrefix(ref, "refs/tags/")
		if !ok || !strings.HasPrefix(name, "v") {
			continue
		}
		peeled := false
		if strings.HasSuffix(name, "^{}") {
			peeled = true
			name = strings.TrimSuffix(name, "^{}")
		}
		if !releaseTagNameRE.MatchString(name) {
			continue
		}
		e := entries[name]
		if e == nil {
			e = &entry{}
			entries[name] = e
		}
		if peeled {
			if e.hasPeeled && e.peeledLine != id {
				return nil, fmt.Errorf("tag %s has two peeled ids: %s and %s", name, e.peeledLine, id)
			}
			e.peeledLine, e.hasPeeled = id, true
		} else {
			if e.hasTag && e.tagLine != id {
				return nil, fmt.Errorf("tag %s has two ids: %s and %s", name, e.tagLine, id)
			}
			e.tagLine, e.hasTag = id, true
		}
	}
	var out []remoteReleaseTag
	for name, e := range entries {
		if !e.hasPeeled {
			return nil, fmt.Errorf("release tag %s has no peeled ^{} line: release tags are annotated", name)
		}
		if !e.hasTag {
			return nil, fmt.Errorf("release tag %s has a peeled line but no tag line", name)
		}
		if !hexIDRE.MatchString(e.tagLine) {
			return nil, fmt.Errorf("release tag %s's tag id %q is not a 40-hex id", name, e.tagLine)
		}
		if !hexIDRE.MatchString(e.peeledLine) {
			return nil, fmt.Errorf("release tag %s's peeled id %q is not a 40-hex id", name, e.peeledLine)
		}
		v, err := dist.ParseVersion(name)
		if err != nil {
			return nil, fmt.Errorf("release tag %s: %w", name, err)
		}
		out = append(out, remoteReleaseTag{Tag: name, Commit: e.peeledLine, Ver: v})
	}
	slices.SortFunc(out, func(a, b remoteReleaseTag) int { return compareVersions(a.Ver, b.Ver) })
	return out, nil
}

// listRemoteReleaseTags runs ls-remote on url and parses its tags.
func listRemoteReleaseTags(ctx context.Context, dir, remoteOrURL string, env []string) ([]remoteReleaseTag, netGitResult, error) {
	res := runNetGit(ctx, dir, env, "ls-remote", "--tags", remoteOrURL)
	if res.outcome == netGitOK {
		tags, err := parseLsRemoteTags([]byte(res.stdout))
		return tags, res, err
	}
	if res.outcome == netGitRefused {
		return nil, res, res.err
	}
	return nil, res, nil
}

// classifyLsRemoteFailure maps a failed ls-remote to the design's exit status
// and message. Refusals and unclassified failures exit 1; transport phrases
// and timeout/interrupt exit 77 (a missing prerequisite in proto-bases).
func classifyLsRemoteFailure(res netGitResult, transportPath string) int {
	switch res.outcome {
	case netGitTimedOut:
		fmt.Println("proto-bases: origin did not answer within 120 s")
		return 77
	case netGitInterrupted:
		fmt.Println("proto-bases: interrupted")
		return 77
	}
	if res.outcome == netGitRefused {
		fmt.Fprintln(os.Stderr, "proto-bases:", res.err)
		return 2
	}
	text := res.stderr
	if text == "" && res.err != nil {
		text = res.err.Error()
	}
	m := transportUnclassified
	if got, err := matchTransportErrorFile(text, transportPath); err == nil {
		m = got
	}
	if m == transportRefused {
		fmt.Fprintf(os.Stderr, "proto-bases: origin's tags could not be read: %q\n", firstNonEmptyLine(text))
		return 1
	}
	if m == transportOffline {
		fmt.Println("proto-bases: origin's tags could not be read: the remote did not answer (missing prerequisite)")
		return 77
	}
	fmt.Fprintf(os.Stderr, "proto-bases: origin's tags could not be read: %q\n", firstNonEmptyLine(text))
	return 1
}

func localCommitPresent(dir, commit string) (bool, error) {
	_, code, stderr, err := localGit(dir, "cat-file", "-e", commit+"^{commit}")
	if err != nil {
		return false, err
	}
	switch code {
	case 0:
		return true, nil
	case 1, 128:
		return false, nil
	default:
		return false, fmt.Errorf("git cat-file -e %s: exit %d: %s", commit, code, strings.TrimSpace(stderr))
	}
}

// isAncestry is three-valued: true/false, or an error when the read failed.
func isAncestry(dir, ancestor, descendant string) (bool, error) {
	_, code, stderr, err := localGit(dir, "merge-base", "--is-ancestor", ancestor, descendant)
	if err != nil {
		return false, err
	}
	switch code {
	case 0:
		return true, nil
	case 1:
		return false, nil
	default:
		return false, fmt.Errorf("git merge-base --is-ancestor %s %s: exit %d: %s", short(ancestor), short(descendant), code, strings.TrimSpace(stderr))
	}
}

// computeProtoBases computes the base set for at from origin's release tags.
func computeProtoBases(dir, at string, tags []remoteReleaseTag) (protoBasesFile, string, error) {
	if len(tags) == 0 {
		return protoBasesFile{}, "", gitFail(1, "proto-bases: origin has no release tag")
	}
	anc := make(map[string]bool, len(tags))
	for _, t := range tags {
		ok, err := isAncestry(dir, t.Commit, at)
		if err != nil {
			return protoBasesFile{}, "", gitFail(1, "proto-bases: ancestry of %s in %s: %v", t.Tag, short(at), err)
		}
		anc[t.Tag] = ok
	}
	var b *remoteReleaseTag
	for i := range tags {
		t := &tags[i]
		if !anc[t.Tag] || t.Commit == at {
			continue
		}
		if b == nil || compareVersions(t.Ver, b.Ver) > 0 {
			b = t
		}
	}
	if b == nil {
		return protoBasesFile{}, "", gitFail(1, "proto-bases: no release tag is in %s's history", short(at))
	}
	// Newer releases not in at (the output warns a local pass is not decisive).
	var newer []string
	for _, t := range tags {
		if compareVersions(t.Ver, b.Ver) > 0 && !anc[t.Tag] {
			newer = append(newer, t.Tag)
		}
	}
	chosen := map[string]protoBase{b.Tag: {Tag: b.Tag, Commit: b.Commit}}
	// For each series not newer than B, the highest release tag of that
	// series whose peeled commit is not an ancestor of at.
	type series struct{ major, minor int }
	bySeries := map[series][]remoteReleaseTag{}
	for _, t := range tags {
		s := series{t.Ver.Major, t.Ver.Minor}
		bySeries[s] = append(bySeries[s], t)
	}
	for s, ts := range bySeries {
		if s.major > b.Ver.Major || (s.major == b.Ver.Major && s.minor > b.Ver.Minor) {
			continue
		}
		slices.SortFunc(ts, func(x, y remoteReleaseTag) int { return compareVersions(x.Ver, y.Ver) })
		for i := len(ts) - 1; i >= 0; i-- {
			t := ts[i]
			if anc[t.Tag] || t.Commit == at {
				continue
			}
			chosen[t.Tag] = protoBase{Tag: t.Tag, Commit: t.Commit}
			break
		}
	}
	bases := make([]protoBase, 0, len(chosen))
	for _, pb := range chosen {
		bases = append(bases, pb)
	}
	slices.SortFunc(bases, func(x, y protoBase) int {
		xv, _ := dist.ParseVersion(x.Tag)
		yv, _ := dist.ParseVersion(y.Tag)
		return compareVersions(xv, yv)
	})
	line := fmt.Sprintf("base %s; newer releases not in %s: %s", b.Tag, at, strings.Join(newer, ", "))
	return protoBasesFile{At: at, Bases: bases}, line, nil
}

// canonicalProtoBasesJSON returns the canonical bytes whose sha256 ties a
// proof's checked set to the recorded one.
func canonicalProtoBasesJSON(f protoBasesFile) ([]byte, error) {
	if f.Bases == nil {
		f.Bases = []protoBase{}
	}
	return stablejson.Marshal(f)
}

// readProtoBasesFile reads and validates a bases file. An empty, unreadable
// or malformed file is an error.
func readProtoBasesFile(path string) (protoBasesFile, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return protoBasesFile{}, err
	}
	var f protoBasesFile
	if err := json.Unmarshal(b, &f); err != nil {
		return protoBasesFile{}, fmt.Errorf("%s: %w", path, err)
	}
	if strings.TrimSpace(f.At) == "" {
		return protoBasesFile{}, fmt.Errorf("%s: \"at\" is empty", path)
	}
	if len(f.Bases) == 0 {
		return protoBasesFile{}, fmt.Errorf("%s: the base set is empty", path)
	}
	seen := map[string]bool{}
	for i, pb := range f.Bases {
		if !releaseTagNameRE.MatchString(pb.Tag) {
			return protoBasesFile{}, fmt.Errorf("%s: base %d: tag %q is not vMAJOR.MINOR.PATCH", path, i+1, pb.Tag)
		}
		if !hexIDRE.MatchString(pb.Commit) {
			return protoBasesFile{}, fmt.Errorf("%s: base %d (%s): commit %q is not a 40-hex id", path, i+1, pb.Tag, pb.Commit)
		}
		if seen[pb.Tag] {
			return protoBasesFile{}, fmt.Errorf("%s: base %s is listed twice", path, pb.Tag)
		}
		seen[pb.Tag] = true
	}
	return f, nil
}

// checkLocalTagCommits requires every kept tag's commit to be local (77, with
// the fetch remedy) and a local tag that exists to peel to origin's commit
// (a moved tag: 1).
func checkLocalTagCommits(dir, remote string, tags []remoteReleaseTag) error {
	for _, t := range tags {
		present, err := localCommitPresent(dir, t.Commit)
		if err != nil {
			return gitFail(1, "proto-bases: tag %s: %v", t.Tag, err)
		}
		if !present {
			return gitFail(77, "proto-bases: tag %s's commit %s is not local: run git fetch %s --tags", t.Tag, short(t.Commit), remote)
		}
		localOut, code, _, err := localGit(dir, "rev-parse", "--verify", "--quiet", "refs/tags/"+t.Tag+"^{commit}")
		if err != nil {
			return gitFail(1, "proto-bases: local tag %s: %v", t.Tag, err)
		}
		if code == 0 {
			local := strings.TrimSpace(localOut)
			if local != "" && local != t.Commit {
				return gitFail(1, "proto-bases: local tag %s peels to %s, origin's to %s: a release tag was moved", t.Tag, local, t.Commit)
			}
		} else if code != 1 {
			return gitFail(1, "proto-bases: cannot read local tag %s (exit %d)", t.Tag, code)
		}
	}
	return nil
}

func cmdProtoBases(args []string) int {
	fs := flag.NewFlagSet("proto-bases", flag.ContinueOnError)
	at := fs.String("at", "", "the commit the base set is computed for")
	out := fs.String("o", "", "write the base set JSON to this file")
	tagsFile := fs.String("tags", "", "a pre-fetched `git ls-remote --tags` listing to read instead of contacting the remote")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || *at == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "proofrun proto-bases -at <commit> -o <file> [-tags <file>]")
		return 2
	}
	ctx, stop := contextWithInterrupt()
	defer stop()
	return runProtoBasesWithInput(ctx, *at, *out, *tagsFile)
}

func runProtoBases(ctx context.Context, at, out string) int {
	return runProtoBasesWithInput(ctx, at, out, "")
}

func readPrefetchedTags(path string) ([]remoteReleaseTag, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	for i, raw := range strings.Split(string(b), "\n") {
		line := strings.TrimSuffix(raw, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.SplitN(line, "\t", 2)
		if len(fields) != 2 || !hexIDRE.MatchString(fields[0]) || !strings.HasPrefix(fields[1], "refs/tags/") {
			return nil, fmt.Errorf("line %d is not a well-formed ls-remote tag record", i+1)
		}
	}
	tags, err := parseLsRemoteTags(b)
	if err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, fmt.Errorf("the supplied tag listing holds no release tag")
	}
	return tags, nil
}

func runProtoBasesWithInput(ctx context.Context, at, out, tagsFile string) int {
	atOut, code, _, err := localGit("", "rev-parse", "--verify", "--quiet", at+"^{commit}")
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-bases: git rev-parse %s: %v\n", at, err)
		return 1
	}
	if code != 0 {
		fmt.Fprintf(os.Stderr, "proto-bases: -at %q names no commit\n", at)
		return 2
	}
	atCommit := strings.TrimSpace(atOut)
	shallow, code, stderr, err := localGit("", "rev-parse", "--is-shallow-repository")
	if err != nil || code != 0 {
		fmt.Fprintf(os.Stderr, "proto-bases: cannot tell whether this is a shallow clone: %v %s\n", err, strings.TrimSpace(stderr))
		return 1
	}
	if strings.TrimSpace(shallow) == "true" {
		fmt.Fprintln(os.Stderr, "proto-bases: this is a shallow clone: ancestry cannot be read; fetch the full history")
		return 1
	}
	var (
		remote string
		tags   []remoteReleaseTag
	)
	if tagsFile != "" {
		// The tags were derived from the checkout's locally fetched tags
		// without a token or network access. No remote is contacted; the same
		// parser and rules as ls-remote validate the supplied listing.
		remote = "origin"
		got, err := readPrefetchedTags(tagsFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "proto-bases: -tags %s: %v\n", tagsFile, err)
			return 1
		}
		tags = got
	} else {
		var missing bool
		remote, missing, err = chooseCanonicalRemote("")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			var ge *gitErr
			if errors.As(err, &ge) {
				return ge.code
			}
			return 1
		}
		if missing {
			fmt.Fprintln(os.Stderr, "proto-bases: no remote is a canonical orkstack remote (origin or another); add origin https://github.com/orkstack/orkstack.git")
			return 77
		}
		var res netGitResult
		var parseErr error
		tags, res, parseErr = listRemoteReleaseTags(ctx, "", remote, nil)
		if res.outcome != netGitOK {
			return classifyLsRemoteFailure(res, repoScriptPath("transport-errors.txt"))
		}
		if parseErr != nil {
			fmt.Fprintf(os.Stderr, "proto-bases: origin's tags could not be read: %v\n", parseErr)
			return 1
		}
	}
	// Every kept tag's commit must be local, and a local tag must peel to
	// origin's commit (a moved tag tripwire).
	if err := checkLocalTagCommits("", remote, tags); err != nil {
		fmt.Fprintln(os.Stderr, err)
		var ge *gitErr
		if errors.As(err, &ge) {
			return ge.code
		}
		return 1
	}
	f, line, err := computeProtoBases("", atCommit, tags)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		var ge *gitErr
		if errors.As(err, &ge) {
			return ge.code
		}
		return 1
	}
	b, err := json.Marshal(f, stablejson.Options)
	if err != nil {
		fmt.Fprintf(os.Stderr, "proto-bases: marshal: %v\n", err)
		return 1
	}
	if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "proto-bases: write %s: %v\n", out, err)
		return 1
	}
	fmt.Println(line)
	return 0
}
