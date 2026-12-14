package main

import (
	"bytes"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

// releaseGit runs git for the release commands in one repository. Every
// release command reads the repository through it, so a test can point it at
// a repository of its own, with an isolated environment.
type releaseGit struct {
	dir string   // the repository; "" is the working directory
	env []string // nil is the process environment
}

// run runs git with stdin and returns its stdout and exit code. err is
// non-nil only when git could not be run or was killed, never for an exit
// code: callers that read an exit code (merge-tree, is-ancestor) decide.
func (g releaseGit) run(stdin string, args ...string) (stdout string, code int, stderr string, err error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = g.dir
	cmd.Env = g.env
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var out, errb bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errb
	runErr := cmd.Run()
	var exit *exec.ExitError
	if errors.As(runErr, &exit) && exit.ExitCode() >= 0 {
		return out.String(), exit.ExitCode(), errb.String(), nil
	}
	if runErr != nil {
		return "", -1, errb.String(), fmt.Errorf("git %s: %w", strings.Join(args, " "), runErr)
	}
	return out.String(), 0, errb.String(), nil
}

// out runs git and returns its stdout, refusing any exit code but 0.
func (g releaseGit) out(args ...string) (string, error) {
	return g.outIn("", args...)
}

// outIn is out with stdin.
func (g releaseGit) outIn(stdin string, args ...string) (string, error) {
	out, code, stderr, err := g.run(stdin, args...)
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("git %s: exit %d: %s", strings.Join(args, " "), code, strings.TrimSpace(stderr))
	}
	return out, nil
}

// line is out, trimmed to its one line.
func (g releaseGit) line(args ...string) (string, error) {
	out, err := g.out(args...)
	return strings.TrimSpace(out), err
}

// yes runs a git that answers by its exit code: 0 true, 1 false, anything
// else an error (merge-base --is-ancestor, cat-file -e).
func (g releaseGit) yes(args ...string) (bool, error) {
	_, code, stderr, err := g.run("", args...)
	switch {
	case err != nil:
		return false, err
	case code == 0:
		return true, nil
	case code == 1:
		return false, nil
	}
	return false, fmt.Errorf("git %s: exit %d: %s", strings.Join(args, " "), code, strings.TrimSpace(stderr))
}

// isAncestor reports whether a is an ancestor of b, or b itself.
func (g releaseGit) isAncestor(a, b string) (bool, error) {
	return g.yes("merge-base", "--is-ancestor", a, b)
}

// commit resolves rev to a whole commit id.
func (g releaseGit) commit(rev string) (string, error) {
	return g.line("rev-parse", "--verify", "--quiet", "--end-of-options", rev+"^{commit}")
}

// lookupCommit resolves rev to a whole commit id; found is false when the
// repository has no such commit (rev-parse --verify exits 1), and any other
// failure is an error, never "no such commit".
func (g releaseGit) lookupCommit(rev string) (commit string, found bool, err error) {
	out, code, stderr, err := g.run("", "rev-parse", "--verify", "--quiet", "--end-of-options", rev+"^{commit}")
	switch {
	case err != nil:
		return "", false, err
	case code == 1:
		return "", false, nil
	case code != 0:
		return "", false, fmt.Errorf("git rev-parse %s: exit %d: %s", rev, code, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(out), true, nil
}

// tree resolves rev to its tree id.
func (g releaseGit) tree(rev string) (string, error) {
	return g.line("rev-parse", "--verify", "--quiet", "--end-of-options", rev+"^{tree}")
}

// requireGit refuses a git older than major.minor, naming what needs it.
func (g releaseGit) requireGit(major, minor int, why string) error {
	out, err := g.out("version")
	if err != nil {
		return err
	}
	ok, err := gitVersionAtLeast(out, major, minor)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%s needs git %d.%d or later; this is %s", why, major, minor, strings.TrimSpace(out))
	}
	return nil
}

var gitVersionPattern = regexp.MustCompile(`^git version (\d+)\.(\d+)`)

// gitVersionAtLeast reads `git version`'s output and reports whether it is at
// least major.minor.
func gitVersionAtLeast(out string, major, minor int) (bool, error) {
	m := gitVersionPattern.FindStringSubmatch(strings.TrimSpace(out))
	if m == nil {
		return false, fmt.Errorf("cannot read a version in %q", strings.TrimSpace(out))
	}
	gotMajor, err1 := strconv.Atoi(m[1])
	gotMinor, err2 := strconv.Atoi(m[2])
	if err1 != nil || err2 != nil {
		return false, fmt.Errorf("cannot read a version in %q", strings.TrimSpace(out))
	}
	return gotMajor > major || (gotMajor == major && gotMinor >= minor), nil
}
