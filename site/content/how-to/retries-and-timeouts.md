# Retry a task and set its timeouts

Give a task more than one attempt with `retry:`. Set how long each attempt may run with `timeout_seconds:`.

## Example

In [`examples/poll-until-ready.ork.yaml`](https://github.com/orkstack/orkstack/blob/main/examples/poll-until-ready.ork.yaml), `wait-ready` checks a status endpoint on each attempt. It exits non-zero until the endpoint answers 2xx:

```yaml
  - id: wait-ready
    uses: shell
    timeout_seconds: 30
    retry:
      maximum_attempts: 20
      initial_interval_seconds: 5
      backoff_coefficient: 1.5
      maximum_interval_seconds: 60
    with:
      op: exec
      command:
        - sh
        - -c
        - 'wget -q -T 20 -O /dev/null "$1"'
        - wait-ready
        - '{{ .inputs.status_url }}'
```

Run it. By default the status endpoint is a public test service that answers 503 or 200 at random, so about half of all runs show failed attempts in `run attempts` before the one that succeeded, and the others succeed at once:

```bash
orkctl orkflow create examples/poll-until-ready.ork.yaml
orkctl run submit poll-until-ready -w
orkctl run attempts <run-id>
```

Each attempt may run for 30 seconds. The task makes up to 20 attempts. The wait before the first retry is 5 seconds. Each wait is 1.5 times the one before, and it is capped at 60 seconds. No container runs between attempts.

## Set the retry policy

Leave `retry:` out, and the task makes one attempt.

| Key | Default | Meaning |
|---|---|---|
| `maximum_attempts` | `1` | Attempts in all, the first one included. `0` and `1` mean one attempt. |
| `initial_interval_seconds` | `1` | The wait before the first retry, in seconds. Not negative. |
| `backoff_coefficient` | `2.0` | Each wait is this many times the one before. A finite number, at least 1. |
| `maximum_interval_seconds` | `60` | The longest wait. Not negative. Set, it may not be shorter than `initial_interval_seconds`; left unset, it is never shorter. |

Each attempt gets a fresh workspace. The idempotency key stays the same across attempts, so an outside system can match the retries to one activity.

## Set the timeouts

| Key | Default | Meaning |
|---|---|---|
| `timeout_seconds` | `300` | How long one attempt's container may run. |
| `cancellation_grace_period_seconds` | `30` | The time between SIGTERM and SIGKILL when the task is cancelled. |

A cancelled container gets SIGTERM first. It has the grace period to clean up. Then it gets SIGKILL.

## Bound the whole run

A top-level `timeout:` bounds the whole run, from when it starts:

```yaml
apiVersion: orkstack/v1
kind: Orkflow
name: nightly-etl
timeout: 6h
tasks:
  - id: extract
    uses: ghcr.io/acme/extract:2
```

At the deadline the run fails `RUN_TIMED_OUT`. Tasks still running are stopped and fail `TASK_STOPPED_BY_RUN_TIMEOUT`, and tasks that had not started are cancelled. Failure handlers still run for the deployment's grace, ten minutes by default.

## Which failures retry

| Failure | Retried under `retry:` |
|---|---|
| `ActivityFailed`: the container exited non-zero | yes |
| `InfrastructureError`: storage, the registry or the runtime failed, or an Orker stopped answering | yes, except for a host misconfiguration, which fails at once |
| `TimedOut`: the container ran past `timeout_seconds` | no |
| `ContractViolation`: the image or the definition broke the contract | no |
| `Cancelled`: the task was cancelled | no |

A container that runs past its timeout fails once. It would run past the timeout again on the next attempt.

## Interruptions

A task whose Orker hands it back, or is lost, runs again without spending one of its own attempts. So does a task that never started on a stopping Orker. Each kind has a budget set in `engine.interruptions.*`, and the run's budgets apply to every task. Once a budget is spent, the next interruption spends an own attempt like any other failure. The [DSL reference, "Interruptions"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#interruptions) has the budgets and their defaults.

To opt a task out, set `max_interruptions: 0` in its `retry:`. Each interruption then spends an own attempt.

```yaml
retry:
  maximum_attempts: 3
  max_interruptions: 0
```

## Durable results

The Orker writes a task's result to storage before it reports success. If that result is already stored, the next attempt uses it. The container does not run again.

<!-- site-diagram: durable-commit -->

Activities run at least once. A retry can repeat an effect outside OrkStack, such as a payment or an email. Make those calls safe to repeat. Key them on the idempotency key.

## When a retry is not enough

When the last attempt fails, the task fails with its error, and the run fails with it. Read every attempt with `orkctl run attempts <run-id>`.

A failing run still runs its failure handlers. See [Handle a failed run](/docs/build/handle-failure/).

## See also

- [OCI Activity Contract, §8, failure categories](https://github.com/orkstack/orkstack/blob/main/docs/OCI_ACTIVITY_CONTRACT.md#8-failure-categories-and-error-handling): every reason code and whether it retries
- [OCI Activity Contract, §5, durable commit](https://github.com/orkstack/orkstack/blob/main/docs/OCI_ACTIVITY_CONTRACT.md#5-durable-commit-protocol): the commit order and the retry that adopts it
- [DSL reference, “Tasks”](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#tasks): the task keys and their defaults
- [DSL reference, “Run timeout”](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#run-timeout-timeout): the run's own time limit
- [Durability](/docs/concepts/durability/): why a result is stored before it is reported
