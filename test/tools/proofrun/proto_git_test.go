package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func installFakeGit(t *testing.T, script string) (logPath, envPath string) {
	t.Helper()
	dir := t.TempDir()
	logPath = filepath.Join(dir, "args.log")
	envPath = filepath.Join(dir, "env.log")
	full := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"" + logPath + "\"\nenv | sort > \"" + envPath + "\"\n" + script
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(full), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return logPath, envPath
}

func TestProofrunGit_NeverPromptsAndHasADeadline(t *testing.T) {
	logPath, envPath := installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) exit 1 ;;
esac
printf 'ok\n'
exit 0
`)
	res := runNetGit(context.Background(), "", nil, "ls-remote", "--tags", "origin")
	if res.outcome != netGitOK {
		t.Fatalf("runNetGit = %v, %v", res.outcome, res.err)
	}
	env, _ := os.ReadFile(envPath)
	if !strings.Contains(string(env), "GIT_TERMINAL_PROMPT=0") {
		t.Errorf("GIT_TERMINAL_PROMPT=0 is not set:\n%s", env)
	}
	if !strings.Contains(string(env), "BatchMode=yes") {
		t.Errorf("default GIT_SSH_COMMAND lacks BatchMode=yes:\n%s", env)
	}
	args, _ := os.ReadFile(logPath)
	if !strings.Contains(string(args), "http.lowSpeedLimit=1000") || !strings.Contains(string(args), "http.lowSpeedTime=60") {
		t.Errorf("low-speed limits not passed: %s", args)
	}
	// A deadline kills the git process and ends the command.
	installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) exit 1 ;;
esac
sleep 5
exit 0
`)
	oldDeadline, oldWait := netGitDeadline, netGitWaitDelay
	netGitDeadline, netGitWaitDelay = 100*time.Millisecond, 100*time.Millisecond
	defer func() { netGitDeadline, netGitWaitDelay = oldDeadline, oldWait }()
	start := time.Now()
	res = runNetGit(context.Background(), "", nil, "ls-remote", "--tags", "origin")
	if res.outcome != netGitTimedOut {
		t.Errorf("deadline outcome = %v, want timeout", res.outcome)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("deadline took %s", time.Since(start))
	}
	// A credential prompt is refused at once as a refusal, never as offline.
	installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) exit 1 ;;
esac
echo "fatal: could not read Username for 'https://github.com': terminal prompts disabled" >&2
exit 128
`)
	res = runNetGit(context.Background(), "", nil, "ls-remote", "--tags", "origin")
	if res.outcome != netGitFailed {
		t.Fatalf("prompt failure outcome = %v", res.outcome)
	}
	if code := classifyLsRemoteFailure(res, repoScriptPath("transport-errors.txt")); code != 1 {
		t.Errorf("credential prompt exit = %d, want 1 (refusal)", code)
	}
}

func TestProofrunGit_SuccessWithAHeldPipeIsSuccess(t *testing.T) {
	installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) exit 1 ;;
esac
(sleep 0.5) &
exit 0
`)
	oldWait := netGitWaitDelay
	netGitWaitDelay = 50 * time.Millisecond
	defer func() { netGitWaitDelay = oldWait }()
	res := runNetGit(context.Background(), "", nil, "ls-remote", "--tags", "origin")
	if res.outcome != netGitOK {
		t.Errorf("held pipe with exit 0 = %v (%v), want success", res.outcome, res.err)
	}
}

func TestProofrunGit_CustomSSHCommandWithoutBatchModeIsRefused(t *testing.T) {
	installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) exit 1 ;;
esac
exit 0
`)
	res := runNetGit(context.Background(), "", []string{"PATH=" + os.Getenv("PATH"), "GIT_SSH_COMMAND=ssh -o StrictHostKeyChecking=no"}, "ls-remote", "--tags", "origin")
	if res.outcome != netGitRefused {
		t.Fatalf("outcome = %v, err = %v; want refused", res.outcome, res.err)
	}
	var bad errSSHCommandWithoutBatchMode
	if !asSSHErr(res.err, &bad) || bad.setting != "GIT_SSH_COMMAND" {
		t.Errorf("error = %v, want GIT_SSH_COMMAND refusal", res.err)
	}
	installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) echo "ssh -o StrictHostKeyChecking=no"; exit 0 ;;
esac
exit 0
`)
	res = runNetGit(context.Background(), "", nil, "ls-remote", "--tags", "origin")
	if res.outcome != netGitRefused || !asSSHErr(res.err, &bad) || bad.setting != "core.sshCommand" {
		t.Errorf("core.sshCommand outcome = %v err = %v", res.outcome, res.err)
	}
}

func asSSHErr(err error, target *errSSHCommandWithoutBatchMode) bool {
	if e, ok := err.(errSSHCommandWithoutBatchMode); ok {
		*target = e
		return true
	}
	return false
}

func TestProofrunGit_InterruptEndsTheCommand(t *testing.T) {
	installFakeGit(t, `case "$*" in
*"config --get core.sshCommand"*) exit 1 ;;
esac
exec sleep 5
`)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	res := runNetGit(ctx, "", nil, "ls-remote", "--tags", "origin")
	if res.outcome != netGitInterrupted {
		t.Errorf("interrupt outcome = %v, want interrupted", res.outcome)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("interrupt took %s", time.Since(start))
	}
}
