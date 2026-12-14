package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// The Cherry-picked-from trailer of a picked release's commits is written
// and read by git's own trailer code, `git interpret-trailers`, so the
// writer (bundle-message) and both readers (release-candidate and
// release-check) agree with git on what a trailer is: only the last
// paragraph's, keys compared case-insensitively.
//
// trailerConfig makes that code read every message alike, whatever the
// caller's configuration: no line is a comment (a line that opens with "#"
// is text, as `git commit -F` keeps it), the separator is ":", and "---" is
// text (--no-divider), so a proof quote never ends the message early.
var trailerConfig = []string{"-c", "core.commentChar=\x01", "-c", "trailer.separators=:"}

// interpretTrailers runs `git interpret-trailers` with args on msg, in an
// empty temporary directory and with no repository, global or system
// configuration, so no trailer.* setting (a trailer command, ifexists, where)
// of the repository or the caller applies.
func interpretTrailers(env []string, msg string, args ...string) (string, error) {
	return runTrailers(env, msg, args...)
}

// runTrailers runs interpret-trailers; a test replaces it to make git fail,
// a fault a real git cannot be made to produce on demand.
var runTrailers = execTrailers

func execTrailers(env []string, msg string, args ...string) (string, error) {
	dir, err := os.MkdirTemp("", "trailers-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	var clean []string
	for _, kv := range envOrProcess(env) {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "GIT_CONFIG") || name == "GIT_DIR" || name == "GIT_WORK_TREE" ||
			name == "GIT_COMMON_DIR" || name == "GIT_CEILING_DIRECTORIES" || name == "GIT_DISCOVERY_ACROSS_FILESYSTEM" {
			continue
		}
		clean = append(clean, kv)
	}
	clean = append(clean, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CEILING_DIRECTORIES="+filepath.Dir(dir))
	full := append(append(slices.Clone(trailerConfig), "interpret-trailers"), args...)
	return releaseGit{dir: dir, env: clean}.outIn(msg, full...)
}

var (
	wholeCommit    = regexp.MustCompile(`^[0-9a-f]{40}$`)
	cherryPickXRow = regexp.MustCompile(`(?m)^\(cherry picked from commit [0-9a-fA-F]+\)\s*$`)
)

// trailerValues returns the values of every key line of `git
// interpret-trailers --parse` output, the key compared case-insensitively.
func trailerValues(parsed, key string) []string {
	var values []string
	for _, line := range strings.Split(parsed, "\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(k), key) {
			values = append(values, strings.TrimSpace(v))
		}
	}
	return values
}

// errNoPickTrailer is pickTrailer's answer for a message that names no pick:
// no trailer in its last paragraph, more than one, or one that is not a
// whole commit id. Any other error is a failure to read the message.
var errNoPickTrailer = errors.New("no pick trailer")

// pickTrailer returns the develop commit a pick's message names in its one
// Cherry-picked-from trailer, refusing a message with none (a trailer above
// the last paragraph is none), with more than one, or naming anything but a
// whole commit id.
func pickTrailer(env []string, msg string) (string, error) {
	parsed, err := interpretTrailers(env, msg, "--parse", "--no-divider")
	if err != nil {
		return "", fmt.Errorf("read the trailers: %w", err)
	}
	values := trailerValues(parsed, pickTrailerKey)
	switch {
	case len(values) == 0:
		return "", fmt.Errorf("%w: no %s trailer in its last paragraph", errNoPickTrailer, pickTrailerKey)
	case len(values) > 1:
		return "", fmt.Errorf("%w: %d %s trailers; a pick names one develop commit", errNoPickTrailer, len(values), pickTrailerKey)
	case !wholeCommit.MatchString(values[0]):
		return "", fmt.Errorf("%w: %s: %q is not a whole commit id (40 lowercase hex)", errNoPickTrailer, pickTrailerKey, values[0])
	}
	return values[0], nil
}

// bundleMessage returns msg with the trailer "Cherry-picked-from: <pick>"
// last in its last paragraph, after any other trailer, and the rest of the
// message (subject, body, a proof quote) unchanged. It refuses a message
// `git cherry-pick -x` wrote, whose line is not a trailer, and one that
// already names another pick.
func bundleMessage(env []string, pick, msg string) (string, error) {
	if !wholeCommit.MatchString(pick) {
		return "", fmt.Errorf("-pick %q is not a whole commit id (40 lowercase hex)", pick)
	}
	if strings.TrimSpace(msg) == "" {
		return "", errors.New("the message is empty")
	}
	if row := cherryPickXRow.FindString(msg); row != "" {
		return "", fmt.Errorf("the message carries %q, which `git cherry-pick -x` writes; pick without -x, and the trailer is %s", strings.TrimSpace(row), pickTrailerKey)
	}
	parsed, err := interpretTrailers(env, msg, "--parse", "--no-divider")
	if err != nil {
		return "", fmt.Errorf("read the trailers: %w", err)
	}
	for _, v := range trailerValues(parsed, pickTrailerKey) {
		if v != pick {
			return "", fmt.Errorf("the message already names the pick %s; one commit carries one pick", v)
		}
	}
	out, err := interpretTrailers(env, msg, "--no-divider",
		"--where", "end", "--if-exists", "addIfDifferent", "--trailer", pickTrailerKey+": "+pick)
	if err != nil {
		return "", fmt.Errorf("write the trailer: %w", err)
	}
	if got, err := pickTrailer(env, out); err != nil || got != pick {
		return "", fmt.Errorf("the message written does not read back as the pick %s: %v", pick, err)
	}
	return out, nil
}

// cmdBundleMessage is `proofrun bundle-message`: write a pick's commit
// message, with its Cherry-picked-from trailer, to -out.
func cmdBundleMessage(args []string) int {
	fs := flag.NewFlagSet("bundle-message", flag.ContinueOnError)
	pick := fs.String("pick", "", "the develop commit the pick takes, as a whole commit id (required)")
	in := fs.String("message-file", "", "the commit message to rebuild (required)")
	out := fs.String("out", "", "where to write the message (required)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	switch {
	case *pick == "" || *in == "" || *out == "" || fs.NArg() != 0:
		fmt.Fprintln(os.Stderr, "bundle-message: -pick, -message-file and -out are required, and nothing else")
		return 2
	case !wholeCommit.MatchString(*pick):
		fmt.Fprintf(os.Stderr, "bundle-message: -pick %q is not a whole commit id (40 lowercase hex)\n", *pick)
		return 2
	}
	msg, err := os.ReadFile(*in)
	if err != nil {
		fmt.Fprintf(os.Stderr, "bundle-message: %v\n", err)
		return 1
	}
	text, err := bundleMessage(nil, *pick, string(msg))
	if err != nil {
		fmt.Fprintf(os.Stderr, "bundle-message: refused: %v\n", err)
		return 1
	}
	if err := os.WriteFile(*out, []byte(text), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "bundle-message: %v\n", err)
		return 1
	}
	return 0
}
