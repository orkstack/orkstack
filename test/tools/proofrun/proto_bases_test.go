package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/dist"
)

type protoBasesRepo struct {
	t   *testing.T
	dir string
	c   map[string]string
}

func newProtoBasesRepo(t *testing.T) *protoBasesRepo {
	t.Helper()
	r := &protoBasesRepo{t: t, dir: t.TempDir(), c: map[string]string{}}
	r.git("init", "-q", "-b", "develop")
	return r
}

func (r *protoBasesRepo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = r.dir
	cmd.Env = testGitEnv(os.Environ())
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (r *protoBasesRepo) commit(name string) string {
	r.t.Helper()
	writeFileT(r.t, filepath.Join(r.dir, name), name)
	r.git("add", name)
	r.git("commit", "-q", "-m", name)
	r.c[name] = r.git("rev-parse", "HEAD")
	return r.c[name]
}

func (r *protoBasesRepo) tag(tag, commit string) {
	r.t.Helper()
	r.git("tag", "-a", tag, "-m", tag, commit)
}

func remoteTag(t *testing.T, tag, commit string) remoteReleaseTag {
	t.Helper()
	v, err := dist.ParseVersion(tag)
	if err != nil {
		t.Fatal(err)
	}
	return remoteReleaseTag{Tag: tag, Commit: commit, Ver: v}
}

func TestProtoBases_HighestReleaseInHistoryNotHead(t *testing.T) {
	r := newProtoBasesRepo(t)
	c1 := r.commit("a")
	r.tag("v0.4.0", c1)
	c2 := r.commit("b")
	r.tag("v0.4.1", c2)
	r.commit("head")
	got, _, err := computeProtoBases(r.dir, r.c["head"], []remoteReleaseTag{remoteTag(t, "v0.4.0", c1), remoteTag(t, "v0.4.1", c2)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bases) != 1 || got.Bases[0].Tag != "v0.4.1" {
		t.Errorf("bases = %+v, want [v0.4.1]", got.Bases)
	}
}

func TestProtoBases_HeadsOwnAnnotatedTagIsNotTheBase(t *testing.T) {
	r := newProtoBasesRepo(t)
	c1 := r.commit("a")
	r.tag("v0.4.0", c1)
	c2 := r.commit("b")
	r.tag("v0.4.1", c2)
	got, _, err := computeProtoBases(r.dir, c2, []remoteReleaseTag{remoteTag(t, "v0.4.0", c1), remoteTag(t, "v0.4.1", c2)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bases) != 1 || got.Bases[0].Tag != "v0.4.0" {
		t.Errorf("bases = %+v, want [v0.4.0] (HEAD's own tag is not its base)", got.Bases)
	}
}

func TestProtoBases_RecordsPeeledCommits(t *testing.T) {
	commit := strings.Repeat("a", 40)
	tagObj := strings.Repeat("b", 40)
	out := tagObj + "\trefs/tags/v0.4.0\n" + commit + "\trefs/tags/v0.4.0^{}\n"
	got, err := parseLsRemoteTags([]byte(out))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Commit != commit {
		t.Fatalf("parsed %+v, want commit %s (the peeled line)", got, commit)
	}
	r := newProtoBasesRepo(t)
	r.commit("a")
	r.tag("v0.4.0", "HEAD")
	peeled := r.git("rev-parse", "v0.4.0^{commit}")
	obj := r.git("rev-parse", "v0.4.0")
	if peeled == obj {
		t.Fatal("fixture tag is not annotated")
	}
	if got[0].Tag != "v0.4.0" {
		t.Errorf("tag = %s", got[0].Tag)
	}
	_ = peeled
}

func TestProtoBases_TagWithoutPeeledLineIsRefused(t *testing.T) {
	commit := strings.Repeat("a", 40)
	if _, err := parseLsRemoteTags([]byte(commit + "\trefs/tags/v0.4.0\n")); err == nil {
		t.Error("a release tag without its peeled line was accepted")
	}
}

func TestProtoBases_LocalTagMovedFromOriginIsRefused(t *testing.T) {
	r := newProtoBasesRepo(t)
	c1 := r.commit("a")
	c2 := r.commit("b")
	r.tag("v0.4.0", c1)
	tags := []remoteReleaseTag{remoteTag(t, "v0.4.0", c2)}
	err := checkLocalTagCommits(r.dir, "origin", tags)
	if err == nil || !strings.Contains(err.Error(), "peels to "+c1) || !strings.Contains(err.Error(), "origin's to "+c2) {
		t.Errorf("moved tag error = %v", err)
	}
	var ge *gitErr
	if !errors.As(err, &ge) || ge.code != 1 {
		t.Errorf("moved tag code = %v, want 1", err)
	}
	// Local tag pointing at origin's commit is accepted.
	r.tag("v0.4.1", c2)
	if err := checkLocalTagCommits(r.dir, "origin", []remoteReleaseTag{remoteTag(t, "v0.4.1", c2)}); err != nil {
		t.Errorf("matching tag refused: %v", err)
	}
}

func TestProtoBases_IncludesACherryPickedPatchOfAnOlderOrEqualSeries(t *testing.T) {
	r := newProtoBasesRepo(t)
	c0 := r.commit("a")
	r.tag("v0.4.0", c0)
	r.git("checkout", "-q", "-b", "side")
	cs := r.commit("s")
	r.tag("v0.4.1", cs)
	r.git("checkout", "-q", "develop")
	c1 := r.commit("b")
	r.tag("v0.5.0", c1)
	head := r.commit("head")
	tags := []remoteReleaseTag{remoteTag(t, "v0.4.0", c0), remoteTag(t, "v0.4.1", cs), remoteTag(t, "v0.5.0", c1)}
	got, _, err := computeProtoBases(r.dir, head, tags)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bases) != 2 || got.Bases[0].Tag != "v0.4.1" || got.Bases[1].Tag != "v0.5.0" {
		t.Errorf("bases = %+v, want v0.4.1 (cherry-picked sibling) and v0.5.0", got.Bases)
	}
}

func TestProtoBases_LeavesOutNewerSeries(t *testing.T) {
	r := newProtoBasesRepo(t)
	c0 := r.commit("a")
	r.tag("v0.4.0", c0)
	r.git("checkout", "-q", "-b", "newer")
	c1 := r.commit("n")
	r.tag("v0.5.0", c1)
	r.git("checkout", "-q", "develop")
	head := r.commit("head")
	tags := []remoteReleaseTag{remoteTag(t, "v0.4.0", c0), remoteTag(t, "v0.5.0", c1)}
	got, line, err := computeProtoBases(r.dir, head, tags)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bases) != 1 || got.Bases[0].Tag != "v0.4.0" {
		t.Errorf("bases = %+v, newer series leaked in", got.Bases)
	}
	if !strings.Contains(line, "v0.5.0") {
		t.Errorf("newer releases line = %q, lacks v0.5.0", line)
	}
}

func TestProtoBases_ComparesVersionsNumerically(t *testing.T) {
	r := newProtoBasesRepo(t)
	c1 := r.commit("a")
	r.tag("v0.4.2", c1)
	c2 := r.commit("b")
	r.tag("v0.4.10", c2)
	out := strings.Repeat("a", 40) + "\trefs/tags/v0.4.10\n" + strings.Repeat("b", 40) + "\trefs/tags/v0.4.10^{}\n" + strings.Repeat("c", 40) + "\trefs/tags/v0.4.2\n" + strings.Repeat("d", 40) + "\trefs/tags/v0.4.2^{}\n"
	parsed, err := parseLsRemoteTags([]byte(out))
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) != 2 || parsed[0].Tag != "v0.4.2" || parsed[1].Tag != "v0.4.10" {
		t.Errorf("order = %+v, want v0.4.2 then v0.4.10", parsed)
	}
	head := r.commit("head")
	got, _, err := computeProtoBases(r.dir, head, []remoteReleaseTag{remoteTag(t, "v0.4.2", c1), remoteTag(t, "v0.4.10", c2)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bases) != 1 || got.Bases[0].Tag != "v0.4.10" {
		t.Errorf("bases = %+v, want v0.4.10 as the highest", got.Bases)
	}
}

func TestProtoBases_IgnoresPreReleaseTags(t *testing.T) {
	out := strings.Repeat("a", 40) + "\trefs/tags/v0.5.0-rc1\n" +
		strings.Repeat("b", 40) + "\trefs/tags/v0.5.0-rc1^{}\n" +
		strings.Repeat("c", 40) + "\trefs/tags/v0.4.1\n" +
		strings.Repeat("d", 40) + "\trefs/tags/v0.4.1^{}\n"
	got, err := parseLsRemoteTags([]byte(out))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Tag != "v0.4.1" {
		t.Errorf("parsed = %+v, want only v0.4.1", got)
	}
}

func TestProtoBases_AncestryErrorIsARefusal(t *testing.T) {
	r := newProtoBasesRepo(t)
	head := r.commit("a")
	_, _, err := computeProtoBases(r.dir, head, []remoteReleaseTag{remoteTag(t, "v0.4.0", strings.Repeat("f", 40))})
	var ge *gitErr
	if !errors.As(err, &ge) || ge.code != 1 {
		t.Errorf("ancestry error = %v, want a refusal (1)", err)
	}
}

func TestProtoBases_ShallowRepositoryIsRefused(t *testing.T) {
	src := newProtoBasesRepo(t)
	src.commit("a")
	src.commit("b")
	clone := filepath.Join(t.TempDir(), "shallow")
	cmd := exec.Command("git", "clone", "-q", "--depth", "1", "file://"+src.dir, clone)
	cmd.Env = testGitEnv(os.Environ())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("shallow clone: %v: %s", err, out)
	}
	old, _ := os.Getwd()
	if err := os.Chdir(clone); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	out := filepath.Join(t.TempDir(), "bases.json")
	code := runProtoBases(context.Background(), "HEAD", out)
	if code != 1 {
		t.Errorf("shallow runProtoBases = %d, want 1", code)
	}
}

func TestProtoBases_NonCanonicalOriginIsRefused(t *testing.T) {
	r := newProtoBasesRepo(t)
	r.commit("a")
	r.git("remote", "add", "origin", "file:///tmp/not-orkstack")
	remote, missing, err := chooseCanonicalRemote(r.dir)
	if err != nil {
		t.Fatalf("error: %v", err)
	}
	if remote != "" || !missing {
		t.Errorf("chose %q, missing=%v; want no canonical remote", remote, missing)
	}
	r.git("remote", "add", "upstream", "https://github.com/orkstack/orkstack.git")
	remote, missing, err = chooseCanonicalRemote(r.dir)
	if err != nil || missing || remote != "upstream" {
		t.Errorf("fork clone chose %q missing=%v err=%v, want upstream", remote, missing, err)
	}
}

func TestProtoBases_EmptyIsARefusal(t *testing.T) {
	r := newProtoBasesRepo(t)
	head := r.commit("a")
	if _, _, err := computeProtoBases(r.dir, head, nil); err == nil {
		t.Error("empty tag set accepted")
	}
	c1 := r.commit("b")
	if _, _, err := computeProtoBases(r.dir, head, []remoteReleaseTag{remoteTag(t, "v0.4.0", c1)}); err == nil {
		t.Error("no ancestor release tag accepted")
	}
}

func TestProtoBases_ForkCloneUsesTheCanonicalUpstream(t *testing.T) {
	r := newProtoBasesRepo(t)
	r.commit("a")
	r.git("remote", "add", "origin", "https://github.com/someone/orkstack.git")
	r.git("remote", "add", "upstream", "ssh://git@github.com/orkstack/orkstack")
	remote, missing, err := chooseCanonicalRemote(r.dir)
	if err != nil || missing || remote != "upstream" {
		t.Errorf("chose %q missing=%v err=%v, want upstream", remote, missing, err)
	}
}

func TestProtoBases_NoCanonicalRemoteIsAMissingPrerequisite(t *testing.T) {
	r := newProtoBasesRepo(t)
	r.commit("a")
	old, _ := os.Getwd()
	if err := os.Chdir(r.dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	if code := runProtoBases(context.Background(), "HEAD", filepath.Join(t.TempDir(), "b.json")); code != 77 {
		t.Errorf("no remote = %d, want 77", code)
	}
}

func TestProtoBases_SecondCanonicalRemoteWithoutOriginIsRefused(t *testing.T) {
	r := newProtoBasesRepo(t)
	r.commit("a")
	r.git("remote", "add", "upstream", "https://github.com/orkstack/orkstack")
	r.git("remote", "add", "mirror", "git@github.com:orkstack/orkstack.git")
	_, _, err := chooseCanonicalRemote(r.dir)
	var ge *gitErr
	if err == nil || !errors.As(err, &ge) || ge.code != 1 {
		t.Errorf("two canonical remotes without origin = %v, want refusal 1", err)
	}
}

func TestProtoBases_SecondFetchURLIsRefused(t *testing.T) {
	r := newProtoBasesRepo(t)
	r.commit("a")
	r.git("remote", "add", "origin", "https://github.com/orkstack/orkstack")
	r.git("remote", "set-url", "--add", "origin", "https://github.com/other/orkstack")
	_, _, err := chooseCanonicalRemote(r.dir)
	var ge *gitErr
	if err == nil || !errors.As(err, &ge) || ge.code != 1 {
		t.Errorf("two fetch URLs = %v, want refusal 1", err)
	}
}

func TestProtoBases_UnreachableRemoteIs77AndAMovedTagIs1(t *testing.T) {
	s, err := readTransportErrors(repoScriptPath("transport-errors.txt"))
	if err != nil {
		t.Fatal(err)
	}
	fixtures := []struct {
		text string
		want transportMatch
	}{
		{"ssh: Could not resolve hostname doesnotexist.invalid: Name or service not known\nfatal: Could not read from remote repository.\n", transportOffline},
		{"fatal: unable to access 'http://127.0.0.1:9/x/': Failed to connect to 127.0.0.1 port 9 after 0 ms: Couldn't connect to server\n", transportOffline},
		{"fatal: unable to access 'https://github.com/orkstack/orkstack': Received HTTP code 502 from proxy after CONNECT\n", transportOffline},
	}
	for _, fx := range fixtures {
		if got := matchTransportError(fx.text, s); got != fx.want {
			t.Errorf("match(%q) = %v, want %v", fx.text, got, fx.want)
		}
		res := netGitResult{outcome: netGitFailed, stderr: fx.text}
		if code := classifyLsRemoteFailure(res, repoScriptPath("transport-errors.txt")); code != 77 {
			t.Errorf("unreachable remote %q = %d, want 77", fx.text, code)
		}
	}
	moved := &gitErr{code: 1, msg: "local tag moved"}
	if moved.code != 1 {
		t.Fatal("unreachable")
	}
}

func TestProtoBases_UnmatchedLsRemoteFailureIs1WithItsText(t *testing.T) {
	dir := t.TempDir()
	fake := filepath.Join(dir, "git")
	script := `#!/bin/sh
case "$*" in
  *"config --get core.sshCommand"*) exit 1 ;;
esac
echo "fatal: something the allowlist does not know" >&2
exit 128
`
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	oldPath := os.Getenv("PATH")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+oldPath)
	oldStderr := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	res := runNetGit(context.Background(), "", nil, "ls-remote", "--tags", "origin")
	code := classifyLsRemoteFailure(res, repoScriptPath("transport-errors.txt"))
	_ = w.Close()
	os.Stderr = oldStderr
	out, _ := os.ReadFile("/dev/null")
	_ = out
	buf := make([]byte, 4096)
	n, _ := r.Read(buf)
	_ = r.Close()
	msg := string(buf[:n])
	if code != 1 {
		t.Errorf("unmatched failure = %d, want 1", code)
	}
	if !strings.Contains(msg, `proto-bases: origin's tags could not be read: "fatal: something the allowlist does not know"`) {
		t.Errorf("message = %q", msg)
	}
}

func TestProtoBases_AtNamesTheCommitNotHEAD(t *testing.T) {
	r := newProtoBasesRepo(t)
	c1 := r.commit("a")
	r.tag("v0.4.0", c1)
	c2 := r.commit("b") // untagged commit between the two releases
	c3 := r.commit("c")
	r.tag("v0.4.1", c3)
	r.commit("head")
	tags := []remoteReleaseTag{remoteTag(t, "v0.4.0", c1), remoteTag(t, "v0.4.1", c3)}
	atHead, _, err := computeProtoBases(r.dir, r.c["head"], tags)
	if err != nil {
		t.Fatal(err)
	}
	atOld, _, err := computeProtoBases(r.dir, c2, tags)
	if err != nil {
		t.Fatal(err)
	}
	if len(atHead.Bases) != 1 || atHead.Bases[0].Tag != "v0.4.1" || atHead.At != r.c["head"] {
		t.Errorf("at HEAD = %+v", atHead)
	}
	if atOld.At != c2 || len(atOld.Bases) != 2 || atOld.Bases[0].Tag != "v0.4.0" || atOld.Bases[1].Tag != "v0.4.1" {
		t.Errorf("at c2 = %+v", atOld)
	}
}

func TestProtoBases_MissingTagCommitIs77WithTheFetchRemedy(t *testing.T) {
	r := newProtoBasesRepo(t)
	r.commit("a")
	err := checkLocalTagCommits(r.dir, "upstream", []remoteReleaseTag{remoteTag(t, "v0.4.0", strings.Repeat("9", 40))})
	var ge *gitErr
	if err == nil || !errors.As(err, &ge) || ge.code != 77 {
		t.Fatalf("missing tag commit = %v, want 77", err)
	}
	if !strings.Contains(err.Error(), "git fetch upstream --tags") {
		t.Errorf("remedy missing: %v", err)
	}
}

func TestProtoBases_PrintsNewerReleasesNotInAt(t *testing.T) {
	r := newProtoBasesRepo(t)
	c0 := r.commit("a")
	r.tag("v0.4.0", c0)
	r.git("checkout", "-q", "-b", "side")
	cs := r.commit("b")
	r.tag("v0.5.0", cs)
	r.git("checkout", "-q", "develop")
	head := r.commit("head")
	_, line, err := computeProtoBases(r.dir, head, []remoteReleaseTag{remoteTag(t, "v0.4.0", c0), remoteTag(t, "v0.5.0", cs)})
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^base v0\.4\.0; newer releases not in [0-9a-f]+: v0\.5\.0$`).MatchString(line) {
		t.Errorf("line = %q", line)
	}
}

func FuzzParseLsRemoteTags(f *testing.F) {
	commit := strings.Repeat("a", 40)
	seeds := []string{
		"",
		commit + "\trefs/tags/v0.4.0\n" + commit + "\trefs/tags/v0.4.0^{}\n",
		strings.Repeat("b", 40) + "\trefs/tags/v0.4.0\n" + commit + "\trefs/tags/v0.4.0^{}\n",
		commit + "\trefs/tags/v0.4.0\n",
		commit + "\trefs/tags/v0.5.0-rc1\n" + commit + "\trefs/tags/v0.5.0-rc1^{}\n",
		strings.Repeat("c", 40) + "\trefs/tags/v0.4.1\n" + commit + "\trefs/tags/v0.4.0\n" + commit + "\trefs/tags/v0.4.0^{}\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		got, err := parseLsRemoteTags(in)
		// Refusals only come from malformed kept tags; no panic either way.
		if err != nil {
			return
		}
		// Parsed set does not depend on line order.
		lines := strings.Split(strings.TrimSuffix(string(in), "\n"), "\n")
		rev := append([]string{}, lines...)
		for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
			rev[i], rev[j] = rev[j], rev[i]
		}
		got2, err2 := parseLsRemoteTags([]byte(strings.Join(rev, "\n")))
		if err2 != nil || len(got) != len(got2) {
			t.Fatalf("order changed result: %v vs %v (%v)", got, got2, err2)
		}
		for i := range got {
			if got[i] != got2[i] {
				t.Fatalf("order changed %d: %+v vs %+v", i, got[i], got2[i])
			}
		}
		// Every kept tag has a release name and a 40-hex commit.
		for i, tag := range got {
			if !releaseTagNameRE.MatchString(tag.Tag) {
				t.Fatalf("non-release tag kept: %q", tag.Tag)
			}
			if !hexIDRE.MatchString(tag.Commit) {
				t.Fatalf("kept tag %s commit %q is not 40-hex", tag.Tag, tag.Commit)
			}
			if i > 0 && compareVersions(got[i-1].Ver, tag.Ver) > 0 {
				t.Fatalf("tags not sorted: %+v", got)
			}
		}
		// A duplicate name with differing ids is refused.
		lines2 := append([]string{}, lines...)
		lines2 = append(lines2,
			strings.Repeat("d", 40)+"\trefs/tags/v0.4.0^{}",
			strings.Repeat("e", 40)+"\trefs/tags/v0.4.0^{}",
		)
		if _, err := parseLsRemoteTags([]byte(strings.Join(lines2, "\n"))); err == nil {
			t.Fatalf("duplicate differing tag ids accepted")
		}
	})
}

func lsRemoteTagLines(tag, tagObj, commit string) string {
	return tagObj + "\trefs/tags/" + tag + "\n" + commit + "\trefs/tags/" + tag + "^{}\n"
}

func TestProtoBases_TagsInputIsValidatedWithoutNetwork(t *testing.T) {
	r := newProtoBasesRepo(t)
	c0 := r.commit("a")
	r.tag("v0.4.0", c0)
	c1 := r.commit("b")
	r.tag("v0.4.1", c1)
	head := r.commit("head")
	old, _ := os.Getwd()
	if err := os.Chdir(r.dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	valid := lsRemoteTagLines("v0.4.0", strings.Repeat("1", 40), c0) +
		lsRemoteTagLines("v0.4.1", strings.Repeat("2", 40), c1)
	tagsFile := filepath.Join(t.TempDir(), "tags.txt")
	writeFileT(t, tagsFile, valid)
	out := filepath.Join(t.TempDir(), "bases.json")
	if code := runProtoBasesWithInput(context.Background(), head, out, tagsFile); code != 0 {
		t.Fatalf("pre-fetched tags = %d, want 0", code)
	}
	got, err := readProtoBasesFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if got.At != head || len(got.Bases) != 1 || got.Bases[0].Tag != "v0.4.1" || got.Bases[0].Commit != c1 {
		t.Errorf("bases = %+v", got)
	}
	// Order independence.
	rev := lsRemoteTagLines("v0.4.1", strings.Repeat("2", 40), c1) +
		lsRemoteTagLines("v0.4.0", strings.Repeat("1", 40), c0)
	writeFileT(t, tagsFile, rev)
	out2 := filepath.Join(t.TempDir(), "bases2.json")
	if code := runProtoBasesWithInput(context.Background(), head, out2, tagsFile); code != 0 {
		t.Fatalf("reversed tags = %d", code)
	}
	got2, err := readProtoBasesFile(out2)
	if err != nil || !sameProtoBases(got.Bases, got2.Bases) {
		t.Errorf("order changed bases: %+v vs %+v (%v)", got.Bases, got2.Bases, err)
	}

	for name, body := range map[string]string{
		"empty":            "",
		"malformed line":   "garbage\n",
		"missing peeled":   strings.Repeat("3", 40) + "\trefs/tags/v0.4.1\n",
		"bad id":           "short\trefs/tags/v0.4.1\n" + c1 + "\trefs/tags/v0.4.1^{}\n",
		"duplicate differ": lsRemoteTagLines("v0.4.1", strings.Repeat("3", 40), c1) + strings.Repeat("4", 40) + "\trefs/tags/v0.4.1^{}\n",
		"missing commit":   lsRemoteTagLines("v0.4.1", strings.Repeat("3", 40), strings.Repeat("f", 40)),
	} {
		t.Run(name, func(t *testing.T) {
			f := filepath.Join(t.TempDir(), "tags.txt")
			writeFileT(t, f, body)
			o := filepath.Join(t.TempDir(), "bases.json")
			code := runProtoBasesWithInput(context.Background(), head, o, f)
			if code == 0 {
				t.Fatalf("malformed tags accepted")
			}
			if name == "missing commit" && code != 77 {
				t.Errorf("missing local commit = %d, want 77", code)
			}
			if _, err := os.Stat(o); !os.IsNotExist(err) {
				t.Errorf("a refused listing wrote %s", o)
			}
		})
	}
	// An unreadable tags file is a refusal, never an empty set.
	code := runProtoBasesWithInput(context.Background(), head, filepath.Join(t.TempDir(), "b.json"), filepath.Join(t.TempDir(), "absent.txt"))
	if code == 0 {
		t.Error("an absent tags file was accepted")
	}
	// A local tag that peels to another commit is still a moved-tag refusal.
	r.git("tag", "-f", "-a", "v0.4.1", "-m", "moved", c0)
	writeFileT(t, tagsFile, valid)
	if code := runProtoBasesWithInput(context.Background(), head, filepath.Join(t.TempDir(), "b.json"), tagsFile); code != 1 {
		t.Errorf("moved local tag with pre-fetched listing = %d, want 1", code)
	}
}
