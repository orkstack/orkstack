<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/logo/mark-colour-dark.svg">
  <img alt="The OrkStack mark: a copper S-shaped path crossing a ring from one edge to the other" src="https://orkstack.io/logo/mark-colour-light.svg" width="104" height="104">
</picture>
</p>

<h1 align="center">OrkStack</h1>

<p align="center">
  <strong>Durable workflows without workflow code.</strong>
</p>

<p align="center">
  Write an <em>Orkflow</em> in YAML, and every step runs as an ordinary
  OCI container on Temporal, with no SDK in your&nbsp;images.
</p>

<p align="center">
  <a href="https://github.com/orkstack/orkstack/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/orkstack/orkstack?label=release&color=1B4058"></a>
  <a href="https://github.com/orkstack/orkstack/actions/workflows/ci.yml?query=branch%3Adevelop"><img alt="CI on develop" src="https://img.shields.io/github/actions/workflow/status/orkstack/orkstack/ci.yml?branch=develop&label=ci"></a>
  <a href="./LICENSE"><img alt="MIT license" src="https://img.shields.io/github/license/orkstack/orkstack?color=1B4058"></a>
</p>

<p align="center">
  <a href="https://orkstack.io/"><strong>Documentation</strong></a>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;<a href="./docs/GETTING_STARTED.md">Getting started</a>&emsp;
  <a href="./examples/README.md">Examples</a>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;<a href="./CHANGELOG.md">Changelog</a>
</p>

## What it is

OrkStack runs multi-step work durably: a deploy that waits for an approval,
a batch that fans out over a thousand files, a nightly job that has to
finish even when the machine running it goes away. You describe the steps in
a YAML document, an *Orkflow*, and each step is an ordinary container image
that reads files, writes files and exits. There is no workflow code to write,
no SDK to link into your images, and no worker service to run for them.

Underneath, OrkStack is a thin contract between three boring parts:

| Part | Owns |
|---|---|
| **Temporal** | execution: scheduling, retries, timers, signals, durable state |
| **Object storage** (S3-compatible) | data: artifacts, logs, immutable records |
| **OCI containers** | computation: any image, run by a disposable worker (an *Orker*) |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture-dark.svg">
  <img alt="The architecture: an Orkflow is created through orkctl, the UI or the API to the ork engine, which starts each run on Temporal; Temporal dispatches tasks to Orkers, which run each task's OCI image and write artifacts and records to object storage." src="docs/images/architecture-light.svg">
</picture>

The `orkctl` CLI, the browser UI and any program of yours speak the same
Connect API, and `ork` serves the UI itself, on the same port.
[ARCHITECTURE.md](./ARCHITECTURE.md) shows how a run flows through the pieces.

## Quickstart

You need Docker, with Compose v2, and git. The compose file at the root of the
repository builds the whole stack from your clone and starts it; the first
build takes a few minutes.

```bash
git clone -b main https://github.com/orkstack/orkstack.git && cd orkstack
docker compose up --build -d --wait
alias orkctl='docker compose run --rm --no-deps orkctl'
orkctl orkflow create examples/each_fan_out.ork.yaml
orkctl run submit each_fan_out -w
```

Then open the UI at http://localhost:8080 and sign in as `dev@example.test`,
password `password`; `orkctl` presents the admin token the stack printed
(`docker compose logs identity`). Grafana, at http://localhost:3000, shows
OrkStack's dashboards, logs and traces: the stack starts the observability
kit and exports to it, a task's stdout and stderr included, masked only as far
as [masking reaches](./docs/SECURITY_MODEL.md). Grafana's anonymous viewer
reads every namespace's task output, outside OrkStack's access control, and
Loki keeps it until its volume is removed. Set
`ORK_ORKER_TASK_LOG_EXPORT: "false"` on the `orker` service in `compose.yaml`
to turn that off. Finished runs are kept a day, then retired.
[Getting started](./docs/GETTING_STARTED.md) walks through each step, and how
to update and stop the stack.

The same Orkflow created, planned, run and read on the local stack:

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/readme/cli-quickstart-dark.gif">
  <img alt="A terminal recording: orkctl creates the each_fan_out Orkflow, plans it, submits it and watches it to SUCCEEDED, then prints the merge task's log." src="https://orkstack.io/media/readme/cli-quickstart-light.gif" width="880">
</picture>
</p>

## See it run

The UI draws each run as its graph and follows it live: every task's
attempts, timing, logs, values and artifacts, and a fan-out's items one by
one. Here the example is created from the UI, planned and submitted, followed
to the end, and its merged artifact opened:

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/readme/ui-demo-dark.webp">
  <img alt="The OrkStack UI: the each_fan_out Orkflow is created from the Create Orkflow page, its run is planned and submitted, the run page follows it live until it succeeds, and the merge task's merged.txt artifact is shown with its provenance." src="https://orkstack.io/media/readme/ui-demo-light.webp" width="880">
</picture>
</p>

The [landing page](https://orkstack.io/#reel-title) has
recordings of a task waiting for capacity, an Orkflow going from YAML to a run,
and finding why a run failed. The [docs](https://orkstack.io/docs/)
show more: a fan-out, an awaited task, a failure handler, `orkctl activity test`,
and schedules and triggers.

## Core concepts

### An Orkflow is a DAG of tasks

[`examples/each_fan_out.ork.yaml`](./examples/each_fan_out.ork.yaml): compute
a list in one task, convert each element as its own durable item, then merge
the results.

```yaml
apiVersion: orkstack/v1
kind: Orkflow
name: each_fan_out
version: "0.3.0"
description: "List parts in a json task, convert each part as its own item, merge them."

tasks:
  - id: list
    uses: json
    network: none
    with:
      op: query
      null_input: true
      vars:
        parts:
          - name: a
          - name: b
          - name: c
          - name: d
      filter: '$vars.parts'

  - id: convert
    uses: shell
    needs:
      - list
    each:
      over: '{{ .tasks.list.output.result }}'
      as: part
      max_items: 50
      max_parallel: 2
    retry:
      maximum_attempts: 2
    with:
      op: script
      interpreter: sh
      script: |
        set -eu
        # `sh` quotes the item's value for the shell (AGENTS.md §6).
        printf '%s\n' {{ sh .each.part.name }} > /orkstack/output/artifacts/part.txt
        echo converted {{ sh .each.part.name }} "({{ .each.index }} of {{ .each.count }})"

  - id: merge
    uses: shell
    needs:
      - convert
    with:
      op: script
      interpreter: sh
      script: |
        set -eu
        cat /orkstack/input/artifacts/convert/*/part.txt | tee /orkstack/output/artifacts/merged.txt
```

Tasks form a graph whose only edges are `needs:`; a task without them starts
at once, in parallel with the others. `each:` fans `convert` out into one item
per element of `list`'s result, at most two at a time, each with its own
attempts and logs; `merge` starts once every item has ended and reads the
files they wrote:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/each-fan-out-run-dark.svg">
  <img alt="The each_fan_out run as a graph: list computes four parts, convert runs one item per part, two at a time, and merge reads every item's part.txt." src="docs/images/each-fan-out-run-light.svg">
</picture>

Creating an Orkflow stores an immutable version with every image resolved to
a digest, and a run finishes on the version it started with. The
[DSL reference](./docs/DSL.md) covers every key.

### A task is an image that reads and writes files

The activity contract is the filesystem: a task's inputs arrive under
`/orkstack/input`, its results go under `/orkstack/output`, its logs are its
stdout and stderr, and its exit code says whether it succeeded. A shell script
in an Alpine image qualifies. A task's output files go to object storage and
arrive as files in the tasks that need them, never through the engine
([OCI activity contract](./docs/OCI_ACTIVITY_CONTRACT.md),
[building an activity image](./docs/ACTIVITY_IMAGES.md)).

### Orkers run the tasks

An Orker is a disposable worker that pulls each task's image and runs it.
Orkers form pools: a task's `pool:` chooses which Orkers may run it, and
`pin:` keeps a group of tasks on one Orker sharing `/orkstack/shared`
([pins](./docs/DSL.md#pins)). If an Orker goes away, an unpinned task is
retried on another; a pinned one fails, explicitly, with `PIN_HOST_LOST`.

### A result is committed before it counts

A task runs at least once: if the Orker running it goes away, the task is
retried. Its result is committed to object storage before success is
reported, so a retry that finds the commit returns it instead of running the
container again. Side effects outside OrkStack can repeat; every task gets a
stable idempotency key for the systems that need one.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/durable-commit-dark.svg">
  <img alt="The commit order: validate values.json, hash the artifacts, upload the artifacts and values.json, write commit.json, and only then report success to Temporal; a retry after a lost Orker finds commit.json and does not run the container again." src="docs/images/durable-commit-light.svg">
</picture>

Retries, timeouts, timers, approvals and cancellation are Temporal's. A run is
never lost with an OrkStack process: it carries on, or fails with a reason
that says why. OrkStack adds no second state machine and no database of its
own.

## What you get

- **Authoring:** [fan-out](./docs/DSL.md#fan-out-each),
  [approvals and external waits](./docs/DSL.md#awaited-tasks),
  [caching](./docs/DSL.md#caching-cache),
  [failure handlers](./docs/DSL.md#joins-and-failure-handlers-join),
  [composition](./docs/DSL.md#composition-uses-orkflow), pools and
  [pins](./docs/DSL.md#pins), and a YAML editor that checks as you type.
- **Starting runs:** `orkctl run submit` and `run plan`,
  [schedules](./docs/ORKFLOW_SCHEDULES.md) with backfill, HTTP
  [triggers](./docs/ORKFLOW_TRIGGERS.md), and [webhooks](./docs/WEBHOOKS.md)
  that call your systems when a run, or one of its tasks, changes state.
- **Testing:** `orkctl activity test` checks an image against the contract,
  and `orkctl task run` runs one task on your machine
  ([activity images](./docs/ACTIVITY_IMAGES.md)).
- **Operating:** namespaces with admission and budgets, image policy, release
  rollout, [automation documents](./docs/AUTOMATION.md) and OpenTelemetry
  ([DEPLOY.md](./docs/DEPLOY.md)).
- **Access:** sign-in and roles on every request ([Authentication](./docs/AUTHENTICATION.md),
  [Access](./docs/ACCESS.md)), and short-lived [task identity](./docs/TASK_IDENTITY.md)
  tokens for an attempt that declares them.
- **Connecting:** [event sources](./docs/EVENT_SOURCES.md) that start a run per
  message from a broker, and [providers](./docs/PROVIDERS.md) that give an
  attempt its credentials and secrets.
- **Inspecting:** live attempts, timing, run-to-run diffs,
  [stats](./docs/STATS.md) and [evidence bundles](./docs/RUN_EVIDENCE.md) you
  can verify offline.

## What it does not do

- It never claims exactly-once execution: tasks run at least once, with a
  stable idempotency key for systems that need one.
- It has no SDK, no worker service to write, and no callback protocol: the
  filesystem is the activity API.
- It is not a visual designer, a scripting language or a connector catalogue.
- It does not run loops or `continue_on_error`: the graph stays a DAG, and
  repetition is a fan-out, a retry policy, a schedule or a task's own image.

[LIMITATIONS.md](./docs/LIMITATIONS.md) lists every hard limit and deliberate
omission, with its setting and its reason.

## Docs

The documentation is published at
**[orkstack.io](https://orkstack.io/)**: short,
task-first pages that cite the documents below, which stay the full
reference.

- **Start:** [Getting started](./docs/GETTING_STARTED.md) ·
  [Examples](./examples/README.md) · [Architecture](./ARCHITECTURE.md)
- **Authoring:** [Orkflow DSL](./docs/DSL.md) ·
  [Patterns](./docs/ORKFLOW_PATTERNS.md) · [JSON and enums](./docs/JSON.md) ·
  [Schemas](./docs/schemas/)
- **Activities:** [OCI activity contract](./docs/OCI_ACTIVITY_CONTRACT.md) ·
  [Activity images](./docs/ACTIVITY_IMAGES.md) ·
  [Orker Service Contract](./docs/ORKER_SERVICE_CONTRACT.md) ·
  [Event source images](./docs/EVENT_SOURCE_IMAGES.md) ·
  [Provider images](./docs/PROVIDER_CONTRACT.md)
- **Starting runs:** [Triggers](./docs/ORKFLOW_TRIGGERS.md) ·
  [Schedules](./docs/ORKFLOW_SCHEDULES.md) ·
  [Automation documents](./docs/AUTOMATION.md) · [Webhooks](./docs/WEBHOOKS.md) ·
  [Event sources](./docs/EVENT_SOURCES.md)
- **Operating:** [Deployment](./docs/DEPLOY.md) ·
  [Production checklist](./docs/PRODUCTION_CHECKLIST.md) ·
  [Security model](./docs/SECURITY_MODEL.md) ·
  [Payload encryption](./docs/PAYLOAD_ENCRYPTION.md) ·
  [Authentication](./docs/AUTHENTICATION.md) · [Access](./docs/ACCESS.md) ·
  [Task identity](./docs/TASK_IDENTITY.md) ·
  [Providers](./docs/PROVIDERS.md) ·
  [Upgrading](./docs/UPGRADING.md) · [Limitations](./docs/LIMITATIONS.md) ·
  [Troubleshooting](./docs/TROUBLESHOOTING.md) ·
  [Runbooks, backup and Temporal outages](./docs/RUNBOOKS.md) ·
  [Storage](./docs/STORAGE.md) · [Stats](./docs/STATS.md) ·
  [Run evidence](./docs/RUN_EVIDENCE.md) · [Resuming a run](./docs/RESUME.md) ·
  [UI and CLI parity](./docs/UI_CLI_PARITY.md) ·
  [Observability](./deploy/observability/README.md)
- **Reference:** [orkctl](./docs/CLI.md) · [API](./docs/API.md) ·
  [Error reasons](./docs/REASONS.md) · [Changelog](./CHANGELOG.md)
- **Contributing:** [Contributing](./CONTRIBUTING.md) ·
  [Engineering contract](./AGENTS.md) · [Proofs and CI](./docs/PROOFS.md) ·
  [CI workflows](./docs/CI.md) · [How OrkStack is proven](./docs/PROVEN.md) ·
  [Replay fixtures](./internal/engine/testdata/history/README.md)

## Contributing

Developing OrkStack needs Go and Bun as well as Docker; [CONTRIBUTING.md](./CONTRIBUTING.md)
lists the prerequisites and the local development stack, and
[AGENTS.md](./AGENTS.md) is the engineering contract. Every change ships with
behavior tests, and lands only after a full proof of the merged tree passes:
CI's sharded `proof` check, or `make proof` locally. No proof, no done.

## License

MIT — see [LICENSE](./LICENSE).
