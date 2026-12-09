# Examples

## What these are

Every Orkflow here runs as it stands: create it, submit it with no inputs, and it
reaches the result its comment header states. There is no input to find out, no
secret to supply and no service to stand up. The table's *Needs* column lists
what each one does need. Three ask one thing more: `order-saga`, `approval-gate`
and `hand-off-artifacts` compose a block you store first, and `checksum-block`,
a block that takes a file, runs only through `hand-off-artifacts`. The one Orkflow that runs images you build is a
recipe beside their build, [`custom-image/custom-image.ork.yaml`](custom-image/custom-image.ork.yaml),
and not one of these.

Each is a runnable reference document: the test suite compiles each one, runs
every `orkctl run plan -f` line in its comment header as a CI check, and runs
each end to end against a real engine, Orker, Temporal and object store.
[`docs/ORKFLOW_PATTERNS.md`](../docs/ORKFLOW_PATTERNS.md) is the guide they
illustrate; each example names the sections it shows in a `# Pattern:` line
of its comment header, and the comment header lists everything the example
needs before it runs. Every example begins with its comment header, then the
document header `apiVersion: orkstack/v1` and `kind: Orkflow`.

Every example pins its `version:`, and a store refuses different bytes under
a version it already holds ([`docs/DSL.md`](../docs/DSL.md), "The document
header"). On 2026-10-27 every example's YAML was rewritten in block style,
one `- item` or `key: value` per line, and no definition changed: each
compiles to the digest it had. A store that created an example before then
refuses the new file under the same version, so create it in a fresh store
or under another version. An example changed since then has a new version, and
is created beside the one a store already holds.

### Every key has an example

A change that adds or alters a feature adds an example here, or adjusts one,
in the same change. `TestExamples_UseEveryDSLKey` holds every key an Orkflow
may write to an example that writes it. A key no example on the local stack
can write (another namespace's `shared_with:`, a provider's `credentials:`,
`identities:`, a GPU's `devices:` and `resources.gpu`) is named in the test
with the reference doc whose YAML recipe writes it, and the test reads that
recipe to check.

## Running them

Start a stack first, from the repository's root: the quickstart,
`docker compose up --build -d --wait` with `orkctl` from its image
([Getting started](../docs/GETTING_STARTED.md)), or `make up`
([CONTRIBUTING.md](../CONTRIBUTING.md), "The local development stack"), whose
engine authenticates: present its development token first,
`export ORK_TOKEN_FILE=.data/identity/admin.token`. Then:

```sh
orkctl orkflow create examples/decide-and-route.ork.yaml  # store one example
orkctl run plan decide-and-route -o decide='{"result":{"route":"canary","notify":true}}'
orkctl run submit decide-and-route -w       # run it: it needs no inputs
```

- `orkctl run plan <name> …` plans a stored Orkflow; the plan lines in a
  comment header use `-f examples/<file>` and plan the file without storing it.
- `orkctl task run -f examples/<file> -t <id> …` tries one task
  locally, without a run.
- The UI's Create Orkflow page lists the same files as cards; a card's text is the
  example's `description:`.

Task containers reach the internet, not this stack, so an example that talks to
a service talks to a public one. The HTTP examples default to `httpbin.org`, a
public test service, and the git examples to `github.com/octocat/Hello-World`, a
small public repository. Each is an input, so `--input` points it at your own. An
answer of any status is data, so an outage of `httpbin.org` is not a platform
failure: `order-saga` takes its failure path and compensates, and `poll-until-ready`
keeps polling until its retries run out.

## The table

| Example | Shows | Activities | Needs |
|---|---|---|---|
| [approval-gate](approval-gate.ork.yaml) | an approval only when a change is risky; apply, decline, or report a rejection | `json`, `shell`, an awaited task, `notify-block` | `notify-block` created first; internet access to `httpbin.org` |
| [bake-then-verify](bake-then-verify.ork.yaml) | a change, a five-second bake that runs no container, then a check; the run succeeds once the check passes | `shell`, a sleeping task | nothing |
| [checksum-block](checksum-block.ork.yaml) | a block that receives a file as an artifact input and returns a report on it as an artifact output | `shell` | run through `hand-off-artifacts` |
| [concurrency-limit](concurrency-limit.ork.yaml) | one deploy per environment at a time: a second run for the same environment waits in line; a task limited across every run | `shell` | nothing |
| [config-from-git](config-from-git.ork.yaml) | resolve a branch to a commit, render one config per service, cached while the commit holds | `git`, `file`, `shell`, `json`, `template` | internet access to `github.com` |
| [decide-and-route](decide-and-route.ork.yaml) | decide in a json task, branch three ways, re-join | `json`, `shell` | nothing |
| [encrypted-run](encrypted-run.ork.yaml) | a run whose input, values and events the cluster holds only encrypted, in a namespace that selects a payload key, at Moto's KMS: the local stack's Vault speaks plain http, which a payload key provider is refused; the run ends `SUCCEEDED`, and `run get` shows its key state `ADMITS` | `shell` | `make up` with `IDENTITY=1` (the default) or the quickstart, and the `encrypted` namespace |
| [each-fan-out](each-fan-out.ork.yaml) | a fan-out over a list a json task computes | `json`, `shell` | nothing |
| [each-lines](each-lines.ork.yaml) | a fan-out over the lines of an artifact, one item per line and one per batch of three; the run ends `SUCCEEDED` | `shell` | nothing |
| [hand-off-artifacts](hand-off-artifacts.ork.yaml) | a file handed to a composed Orkflow by reference, and the file it returns read like any artifact | `shell`, `checksum-block` | `checksum-block` created first |
| [http-post](http-post.ork.yaml) | a POST whose JSON body is a YAML mapping, and a condition on its status | `http`, `file`, `shell` | internet access to `httpbin.org` |
| [inputs-and-escaping](inputs-and-escaping.ork.yaml) | typed inputs; argv, positional arguments, `sh` and jq `vars` against a hostile default | `shell`, `json`, `file` | nothing |
| [notify-block](notify-block.ork.yaml) | a reusable block: one JSON notification, its status as the declared output | `json`, `http` | internet access to `httpbin.org` |
| [order-saga](order-saga.ork.yaml) | a saga over an HTTP API: compensate, report either way | `json`, `http`, `notify-block` | `notify-block` created first; internet access to `httpbin.org` |
| [orders-identity](orders-identity.ork.yaml) | one run per created order, started by [an event source whose instance holds an identity](orders-identity.source.yaml) | `shell`, an event source, task identity | nothing |
| [orders-nats](orders-nats.ork.yaml) | one run per created order on the local stack's NATS stream, started by [its event source](orders-nats.source.yaml) | `shell`, an event source | nothing |
| [orders-sqs](orders-sqs.ork.yaml) | one run per created order sent to the local stack's SQS (Moto), started by [its event source](orders-sqs.source.yaml) | `json`, an event source | nothing |
| [pinned-checkout](pinned-checkout.ork.yaml) | a git checkout into a pin, validated and packaged in place | `git`, `shell`, `json`, `file` | internet access to `github.com` |
| [poll-until-ready](poll-until-ready.ork.yaml) | polling through a retry policy, with no loop | `shell`, `http`, `json` | internet access to `httpbin.org` |
| [resume-after-failure](resume-after-failure.ork.yaml) | a run that fails on purpose, then `orkctl run resume`: the failed task and what follows run again, the rest is kept | `shell` | nothing |
| [run-context](run-context.ork.yaml) | read what started the run and which attempt this is; a fallback on the last attempt; a task only a schedule runs | `shell` | nothing |
| [run-retention](run-retention.ork.yaml) | a run kept for its namespace's run retention, then retired: its log and records removed, its record kept | `shell` | nothing |
| [run-timeout](run-timeout.ork.yaml) | the whole run bounded to two minutes; a failure handler that tidies up however the work ended | `shell` | nothing |
| [secret-on-memory](secret-on-memory.ork.yaml) | a secret the Orker writes to a file on memory, its value masked in the log | `shell` | the local stack's `EXAMPLE_SECRET` |
| [automation/examples.ork.yaml](automation/examples.ork.yaml) | the namespace's settings, a schedule, a trigger and a webhook, declared | an automation document | the recipe below |
| [automation/encrypted.ork.yaml](automation/encrypted.ork.yaml) | a namespace whose runs are encrypted: it selects the local stack's payload key | an automation document | `make up` with `IDENTITY=1` (the default) |
| [custom-image/](custom-image/) | an activity image in Go, `FROM scratch`, and the recipe that runs it with its shell twin | the recipe, your own images, `json`, `file` | Docker, to build it; the recipe below |
| [custom-image-shell/](custom-image-shell/) | the same activity in POSIX shell | — | Docker, to build it |
| [attested-orker/](attested-orker/) | an Orker SPIRE attests, and the attestation ladder from observe to enforce and back | — | `make up`, which runs SPIRE; the recipe in its README |

## Composing examples

`order-saga` and `approval-gate` compose `notify-block`, and `hand-off-artifacts`
composes `checksum-block`, so each asks one thing of you: store the block first,
in the same namespace, in a command of its own. `checksum-block` takes a file,
which no submit can hand it, so it runs only through `hand-off-artifacts`.

```sh
orkctl orkflow create examples/notify-block.ork.yaml
orkctl orkflow create examples/order-saga.ork.yaml
```

```sh
orkctl orkflow create examples/notify-block.ork.yaml
orkctl orkflow create examples/approval-gate.ork.yaml
```

```sh
orkctl orkflow create examples/checksum-block.ork.yaml
orkctl orkflow create examples/hand-off-artifacts.ork.yaml
```

Create the block in its own command. Creating several Orkflows at once
(`orkctl orkflow create examples/*.ork.yaml`) validates every one before writing
any, against the Orkflows already stored — so a block in the same command does
not count, a composing example is refused, and nothing is written.

Their default paths succeed with nobody there. To see the others:

```sh
# The shipping service refuses: the shipment fails, and the reservation and the payment are undone.
orkctl run submit order-saga -i shipping_api=https://httpbin.org/absent -w
# A risky change: the run waits for an approval. Resolve it with the run id this prints.
orkctl run submit approval-gate --input-json '{"changes":[{"service":"payments","setting":"limit","value":"10"}]}'
orkctl run resolve <run> -t approval --values '{"approved":true,"approver":"dana"}'
```

## The automation document

[`examples/automation/examples.ork.yaml`](automation/examples.ork.yaml)
declares a description for the `default` namespace, a schedule that runs
`poll-until-ready` once a day, and a trigger for `approval-gate`. A schedule or
trigger must name an Orkflow version that is already created, and
`approval-gate` composes `notify-block`, so:

```sh
orkctl orkflow create examples/notify-block.ork.yaml
orkctl orkflow create examples/poll-until-ready.ork.yaml examples/approval-gate.ork.yaml
orkctl automation apply examples/automation/examples.ork.yaml --dry-run
orkctl automation apply examples/automation/examples.ork.yaml
orkctl automation apply examples/automation/examples.ork.yaml --check     # exits 0: nothing drifted
orkctl schedule fire poll-exports                              # one fire now
orkctl schedule delete poll-exports                            # when you are done with it
```

The trigger's token is printed once, with a runnable `curl`, and never stored
in the document.

## The custom images

A recipe, not an example of the gallery:
[`custom-image/custom-image.ork.yaml`](custom-image/custom-image.ork.yaml) runs two
images of your own, in Go and in POSIX shell, as durable activities, so it asks
these steps of you. Nothing publishes the images, so build, push and pin them
first. The registry is the quickstart's own, at `127.0.0.1:5002`; `make up`'s is at
`localhost:5001`. `orkctl activity build` runs Docker, which the quickstart's
`orkctl` image does not have, so use an `orkctl` on your own machine.

```sh
orkctl activity build examples/custom-image --tag 127.0.0.1:5002/orkstack-examples/custom-image:dev
orkctl activity build examples/custom-image-shell --tag 127.0.0.1:5002/orkstack-examples/custom-image-shell:dev
```

Each prints its pinned `…@sha256:…` reference. Paste each one over its tag in the
recipe, then:

```sh
orkctl orkflow create examples/custom-image/custom-image.ork.yaml
orkctl run submit custom-image -w
```

Each image's README ([Go](custom-image/README.md),
[shell](custom-image-shell/README.md)) states its configuration, output and
interface.
