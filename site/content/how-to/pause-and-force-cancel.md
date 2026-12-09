# Pause a run, or force-cancel it

Pause a run when you need it to stop starting work for a while, without losing it. Cancel a run when it should end. Use a force cancel only when an ordinary cancel does not end the run.

## Pause a run

```bash
orkctl run pause ork-7f3k2abcde --reason "waiting for the vendor" --timeout 24h --wait
```

A paused run starts nothing new. Work already running finishes, and its child runs are paused too. Its timeouts and an approval's deadline keep running, so a pause does not extend them.

- A pause lasts at most `--timeout`. If nobody unpauses the run by then, it fails `RUN_PAUSE_TIMEOUT`, unless it was already failing. A pause cannot be extended. Unpause, then pause again.
- `--dry-run` checks the request and prints its warnings, without sending it.
- `--wait` returns when the run applies the request. Its exit codes say whether the run applied it, refused it or ended first.

Unpause the run to let it carry on:

```bash
orkctl run unpause ork-7f3k2abcde --wait
```

A run paused by its parent cannot be unpaused alone. Unpause the parent.

## Force-cancel a run

Try an ordinary cancel first. It asks the run to stop, and the run runs its failure handlers:

```bash
orkctl run cancel ork-7f3k2abcde --reason "stuck on a dead vendor API"
```

If the run does not end, force it. A force cancel ends the run once it has made no progress for `--grace`. Nothing of the run runs afterwards: no failure handler and no output. The run ends `CANCELED` with `RUN_FORCE_CANCELED`.

```bash
orkctl run cancel ork-7f3k2abcde --force --grace 10m --reason "stuck on a dead vendor API" --wait
```

- `--force` needs `--reason`.
- `--grace` must be at least the least this run needs, and at most the deployment's ceiling. A value outside that range is refused, with a reason that names the limit. Without `--grace`, the least allowed is used.
- `--cascade` also force-cancels every open child run.
- `--request-id` names the request, so repeating the command is the same request.

A force cancel's record names who asked, and the run keeps it.

## See also

- [CLI.md, "orkctl run pause"](https://github.com/orkstack/orkstack/blob/main/docs/CLI.md#orkctl-run-pause): every flag and exit code
- [CLI.md, "orkctl run unpause"](https://github.com/orkstack/orkstack/blob/main/docs/CLI.md#orkctl-run-unpause): unpausing and its exit codes
- [CLI.md, "orkctl run cancel"](https://github.com/orkstack/orkstack/blob/main/docs/CLI.md#orkctl-run-cancel): cancel, force cancel and the cascade
- [REASONS.md, "Force cancel"](https://github.com/orkstack/orkstack/blob/main/docs/REASONS.md#force-cancel): every reason a force cancel is refused
- [RUNBOOKS.md, "OrkStackRunPauseTimedOut"](https://github.com/orkstack/orkstack/blob/main/docs/RUNBOOKS.md#orkstackrunpausetimedout): what to do when a pause runs out
- [Cancel many runs at once](/docs/run/cancel-many-runs/): cancelling a filtered set of runs
- [Resume a failed run](/docs/run/resume-a-run/): the other way back from a stopped run
