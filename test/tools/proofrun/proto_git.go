package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// contextWithInterrupt ends a network git command at once on SIGINT/SIGTERM,
// as proofrun's own runs already do.
func contextWithInterrupt() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// Network git safety (design PROTO-BREAKING point 4): every network git
// command proofrun runs has a deadline, a WaitDelay, no terminal prompt, a
// BatchMode ssh command unless the caller configured one (which must itself
// say BatchMode=yes), low-speed limits, and ends when the process is
// interrupted. No process group is created: a terminal's Ctrl-C reaches git
// and its helpers directly.

var (
	netGitDeadline  = 120 * time.Second
	netGitWaitDelay = 5 * time.Second
)

// defaultSSHCommand keeps an ssh helper from waiting for a passphrase or a
// dead peer.
const defaultSSHCommand = "ssh -o BatchMode=yes -o ConnectTimeout=30 -o ServerAliveInterval=15 -o ServerAliveCountMax=4"

// errSSHCommandWithoutBatchMode is a refusal before any command runs: an
// ssh prompt would otherwise be reported as an offline network.
type errSSHCommandWithoutBatchMode struct{ setting string }

func (e errSSHCommandWithoutBatchMode) Error() string {
	return e.setting + " is set without BatchMode=yes, so an ssh passphrase prompt could run: add -o BatchMode=yes or unset it"
}

type netGitOutcome int

const (
	netGitOK netGitOutcome = iota
	netGitFailed
	netGitTimedOut
	netGitInterrupted
	netGitRefused
)

type netGitResult struct {
	stdout  string
	stderr  string
	outcome netGitOutcome
	err     error
}

// runNetGit runs one network git command with the safety above. A refusal
// (a custom ssh command without BatchMode=yes) is returned before git runs.
func runNetGit(ctx context.Context, dir string, extraEnv []string, args ...string) netGitResult {
	baseEnv := extraEnv
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	envMap := envMap(baseEnv)
	sshSetting := ""
	sshCmd := envMap["GIT_SSH_COMMAND"]
	if sshCmd != "" {
		sshSetting = "GIT_SSH_COMMAND"
	} else {
		// core.sshCommand is repository or global config. Read it three-valued:
		// git config --get exits 1 when it is unset.
		cfgCmd := exec.Command("git", "-C", dirOrDot(dir), "config", "--get", "core.sshCommand")
		var out, errb bytes.Buffer
		cfgCmd.Stdout = &out
		cfgCmd.Stderr = &errb
		err := cfgCmd.Run()
		if err == nil {
			sshCmd = strings.TrimSpace(out.String())
			sshSetting = "core.sshCommand"
		} else {
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 {
				return netGitResult{outcome: netGitFailed, err: fmt.Errorf("git config --get core.sshCommand: %v: %s", err, strings.TrimSpace(errb.String()))}
			}
		}
	}
	if sshCmd != "" && !strings.Contains(sshCmd, "BatchMode=yes") {
		return netGitResult{outcome: netGitRefused, err: errSSHCommandWithoutBatchMode{setting: sshSetting}}
	}
	if sshCmd == "" {
		envMap["GIT_SSH_COMMAND"] = defaultSSHCommand
	}
	envMap["GIT_TERMINAL_PROMPT"] = "0"
	env := make([]string, 0, len(envMap))
	for k, v := range envMap {
		env = append(env, k+"="+v)
	}

	runCtx, cancel := context.WithTimeout(ctx, netGitDeadline)
	defer cancel()
	full := append([]string{"-c", "http.lowSpeedLimit=1000", "-c", "http.lowSpeedTime=60"}, args...)
	cmd := exec.CommandContext(runCtx, "git", full...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = env
	cmd.WaitDelay = netGitWaitDelay
	var out, errb bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errb
	err := cmd.Run()
	res := netGitResult{stdout: out.String(), stderr: errb.String()}
	if err == nil {
		res.outcome = netGitOK
		return res
	}
	if errors.Is(err, exec.ErrWaitDelay) && cmd.ProcessState != nil && cmd.ProcessState.Success() {
		// git exited 0 and a helper only held the pipe (an ssh ControlPersist
		// master does this): success.
		res.outcome = netGitOK
		return res
	}
	switch {
	case ctx.Err() != nil:
		res.outcome = netGitInterrupted
		res.err = ctx.Err()
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		res.outcome = netGitTimedOut
		res.err = runCtx.Err()
	default:
		res.outcome = netGitFailed
		res.err = err
	}
	return res
}

func dirOrDot(dir string) string {
	if dir == "" {
		return "."
	}
	return dir
}

func envMap(env []string) map[string]string {
	m := make(map[string]string, len(env))
	for _, e := range env {
		if k, v, ok := strings.Cut(e, "="); ok {
			m[k] = v
		}
	}
	return m
}

// firstNonEmptyLine is git's first stderr line, trimmed.
func firstNonEmptyLine(s string) string {
	for _, line := range strings.Split(s, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			return t
		}
	}
	return ""
}
