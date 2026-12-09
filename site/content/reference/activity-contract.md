# Activity contract

What a container receives, what it must write, and what its exit status means. An image that follows this contract runs as an activity. It needs no OrkStack SDK and no custom worker.

## Example

An excerpt from the shell example, [`examples/custom-image-shell/entrypoint.sh`](https://github.com/orkstack/orkstack/blob/main/examples/custom-image-shell/entrypoint.sh). It sets the paths the contract defines:

```sh
set -u
umask 022

IMAGE=custom-image-shell
WORKSPACE=/orkstack
TASK=$WORKSPACE/input/task.json
CONFIG=$WORKSPACE/input/config.json
VALUES=$WORKSPACE/output/values.json
ARTIFACTS=$WORKSPACE/output/artifacts
MAX_NAME_BYTES=128
```

The whole image is a POSIX shell script that uses `jq`. It has no SDK.

## Files the container sees

The working directory is `/orkstack`, and the container reads every input file.

| Path | Access | Contents |
|---|---|---|
| `/orkstack/input/task.json` | read-only | The activity context: the task, the run, its run context, and the idempotency key. |
| `/orkstack/input/config.json` | read-only | The task's rendered `with:` block. `{}` when it sets none. |
| `/orkstack/input/run.json` | read-only | The run's input. |
| `/orkstack/input/upstream/<task>/values.json` | read-only | An upstream task's `values.json`. A fan-out has one directory per item, numbered from `00000`. |
| `/orkstack/input/artifacts/<task>/<name>` | read-only | An upstream task's artifact. |
| `/orkstack/input/secrets/<name>` | read-only | A secret, as its exact bytes. |
| `/orkstack/identity/<name>/token` | read-only | A task identity token, for a task that declares one. |
| `/orkstack/credentials/<name>/` | read-only | The files of a credential, for a task that declares one. The Orker keeps them fresh. |
| `/orkstack/output/values.json` | read-write | The result. Required, and one JSON object, in a regular file. |
| `/orkstack/output/artifacts/<name>` | read-write | One file per output artifact. Regular files only, directly in the directory. |
| `/orkstack/tmp` | read-write | Scratch space. |
| `/orkstack/shared` | read-write | Only for a task of a pin. Every task of the pin sees it. |

The Orker reads the output only from inside `/orkstack/output` and follows no link: a `values.json`, an `artifacts` directory or an artifact that is a symlink fails the task, even when it points inside.

`/tmp` inside the container is a separate tmpfs, 64 MiB by default, mounted `noexec`. The rest of the root file system, `/run` and `/var/tmp` included, is read-only, and an Orker refuses to start on a runtime that leaves any of it writable.

## Idempotency key

`task.json` has an idempotency key of the form `{namespace}/{runId}/{taskId}`. It stays the same across the retries of one activity, and a fan-out item adds its index. Pass it to any external system that must deduplicate.

`task.json` also says what the task may know about its run. `run.context` is `available`, `cached` or `unavailable`, and when it is `available`, `run` gives the run's origin, its start times and deadline, and its parent and root runs, and `task` gives when the task was scheduled. Check `run.context` first. A cached task gets `cached` and none of those keys, so a reused result never depends on them. `task.ownAttempt` and `task.maxAttempts` count the task's own attempts, and the last one is `ownAttempt == maxAttempts`.

## Exit status and result

| What the container does | What happens |
|---|---|
| Exits `0`, and `values.json` is one JSON object | The task succeeds, and its outputs are committed. |
| Exits `0`, with no `values.json` | The task fails with `VALUES_MISSING`. It is not retried. |
| Exits `0`, with `values.json` that is not an object, writes a key twice, is a link, or is over 256 KiB | The task fails with `VALUES_MALFORMED` or `VALUES_TOO_LARGE`. It is not retried. |
| Exits with any non-zero status | The task fails with `CONTAINER_EXIT_NONZERO`. It is retried under the task's `retry:`. |
| Runs past `timeout_seconds` | The task fails with `CONTAINER_TIMEOUT`. It is not retried. |
| Is stopped by its daemon shutting down, or through the runtime by someone else, whatever it exits with | The task fails with `CONTAINER_STOPPED_BY_RUNTIME`, and nothing it wrote is committed. When its Docker daemon shut down, or its Orker was stopping, it runs again without spending an attempt; otherwise it is retried under the task's `retry:`. |

There is no table of special exit codes: every non-zero status fails the attempt the same way, and the task's `retry:` decides whether it runs again.

## Failure categories

| Category | Retried by default | Example reason |
|---|---|---|
| `ActivityFailed` | Per the task's `retry:` | `CONTAINER_EXIT_NONZERO` |
| `InfrastructureError` | Per the task's `retry:`, except host misconfigurations | `IMAGE_PULL_FAILED` |
| `ContractViolation` | Never | `VALUES_MISSING` |
| `TimedOut` | Never, by default | `CONTAINER_TIMEOUT` |
| `Cancelled` | Never automatically | `TASK_CANCELED` |

An interruption is not a category. An Orker that hands an attempt back, or is lost, makes the attempt an interruption. The task runs again without spending one of its own attempts, within the run's `engine.interruptions.*` budgets. `retry.max_interruptions: 0` opts a task out. The [DSL reference's Interruptions section](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#interruptions) gives the budgets.

## Output streams

stdout and stderr are captured separately, byte for byte. Plain text works, with no logging library. Each stream is kept for the attempt, up to 16 MiB. Read it with `orkctl run logs`, or follow it live with `-f`.

## Cancellation

When a run cancels a task, the container receives `SIGTERM`. After the grace period, it receives `SIGKILL`. The grace period is `cancellation_grace_period_seconds`, 30 seconds by default. Handle `SIGTERM` to clean up. No other cancellation interface exists.

## Environment

The container gets the image's own environment, with the task's `env:` on top. OrkStack adds no `ORK_*` variable and no credential.

## Security

Each container has a read-only root filesystem, no Linux capabilities, `no-new-privileges`, the default seccomp profile, a process limit, and CPU and memory limits that are never unlimited. It never receives the Docker socket, a host path other than its own workspace, host namespaces, or privileged mode. It receives no Temporal, object-storage or OrkStack credential unless you pass one as a workload secret.

## See also

- [OCI_ACTIVITY_CONTRACT.md, “3. The `/orkstack` workspace”](https://github.com/orkstack/orkstack/blob/main/docs/OCI_ACTIVITY_CONTRACT.md#3-the-orkstack-workspace): the layout, and the rules for each file
- [OCI_ACTIVITY_CONTRACT.md, “8. Failure categories and error handling”](https://github.com/orkstack/orkstack/blob/main/docs/OCI_ACTIVITY_CONTRACT.md#8-failure-categories-and-error-handling): every reason code
- [OCI_ACTIVITY_CONTRACT.md, “9. Security”](https://github.com/orkstack/orkstack/blob/main/docs/OCI_ACTIVITY_CONTRACT.md#9-security): what each container is denied
- [ACTIVITY_IMAGES.md](https://github.com/orkstack/orkstack/blob/main/docs/ACTIVITY_IMAGES.md): the first-party images, and writing your own
- Next: [Build an activity image](/docs/activities/build-an-image/), [Limits](/docs/reference/limits/)
