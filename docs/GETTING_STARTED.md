# Getting started

This page takes a machine with Docker to a finished run: the whole stack built
from a clone of this repository, and one Orkflow created, planned, run and
inspected from the CLI and the UI. Docker and git are the only prerequisites.
Everything here is a local setup; [DEPLOY.md](./DEPLOY.md) is the reference
for a real deployment, and [CONTRIBUTING.md](../CONTRIBUTING.md) runs
OrkStack's processes on the host for working on them.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/readme/ui-demo-dark.webp">
  <img alt="The OrkStack UI: the each_fan_out Orkflow is created from the Create Orkflow page, its run is planned and submitted, the run page follows it live until it succeeds, and the merge task's merged.txt artifact is opened with its provenance." src="https://orkstack.io/media/readme/ui-demo-light.webp" width="880">
</picture>
</p>

## What you need

- **Docker** with Compose v2. The stack builds and runs in containers, and so
  does every task.
- **git**, to clone the repository.

Nothing else: no toolchain and no database of its own. OrkStack runs on a
Temporal cluster and S3-compatible object storage, and the quickstart starts
one of each.

## 1. Clone the repository

```bash
git clone -b main https://github.com/orkstack/orkstack.git
cd orkstack
```

Run every command below from this directory. `main` holds the newest
release; the code not yet released is on `develop`. To try an older release,
clone its tag instead (`git clone --branch vX.Y.Z
https://github.com/orkstack/orkstack.git`).

## 2. Start OrkStack

```bash
docker compose up --build -d --wait
```

[`compose.yaml`](../compose.yaml), at the root of the clone, builds the engine
(with the UI built into it), the Orker, `orkctl` and the six first-party
activity images from the clone, then starts Temporal, SeaweedFS as the
S3-compatible object store, an image registry for the activities, Dex as the
identity provider people sign in at, NATS with JetStream, Moto (SQS and KMS)
and a Vault development server, which the examples' event sources and secrets
use, the engine, which serves the UI, one Orker, and the observability kit
`make up-observability` runs: an OpenTelemetry Collector that the engine and
the Orker push their logs, metrics and traces to, Loki, Tempo, Prometheus,
and Grafana with OrkStack's dashboards
([deploy/observability/README.md](../deploy/observability/README.md)). A
one-shot `seed` step gives NATS, Moto and Vault what the examples read
([examples/README.md](../examples/README.md)), and the engine and the Orker
declare Moto and Vault as the providers `aws` and `vault`
([PROVIDERS.md](PROVIDERS.md)), which the examples in the namespace
`providers` read their secrets and credentials from. A one-shot `identity` step makes the keys the stack authenticates with
and signs the admin's and the Orker's tokens, a one-shot `orker-store-key` step
gives the Orker its own object-store key, scoped to what an Orker writes, and a one-shot `release` step
makes this build the current release, which takes new runs. It returns once
each one passes its health check. The first build downloads the toolchains' images and the dependencies
and takes a few minutes; later builds reuse Docker's build cache. Everything
listens on this machine's loopback only:

| What | Where |
|---|---|
| UI and engine API | http://localhost:8080 |
| Temporal UI | http://localhost:8233 |
| Dex, where you sign in | https://127.0.0.1:5556/dex |
| Grafana: OrkStack's dashboards, logs and traces | http://localhost:3000 |

The Orker runs on this machine's network, process and cgroup namespaces, as
an Orker installed on the host would: it hosts the examples' event sources,
which a containerized Orker cannot (DEPLOY.md, "Source hosts"), and measures
what each task's container used. It reaches the
engine, Temporal (7233) and the object store (8333) where they are published
on loopback, and its admin listener takes 127.0.0.1:9465. The containers it
starts get none of them. On Docker Desktop for macOS the host's network
is Docker's Linux VM, not the Mac: the Orker shares the VM's, where the
stack's ports are published too. Docker Desktop runs such a container only
with host networking turned on (Settings, Resources, Network).

If a port is taken, set `ORKSTACK_API_PORT` (which moves the UI with the API),
`ORKSTACK_TEMPORAL_UI_PORT`, `ORKSTACK_REGISTRY_PORT` (the registry, 5002),
`ORKSTACK_DEX_PORT` (Dex, 5556), `ORKSTACK_GRAFANA_PORT` (3000),
`ORKSTACK_OTLP_PORT` (the Collector, 4318), `ORKSTACK_SUBNET` (the stack's network), `ORKSTACK_TEMPORAL_PORT`, `ORKSTACK_S3_PORT`
or `ORKSTACK_ORKER_ADMIN_PORT` in a `.env` file beside `compose.yaml`. `docker compose ps` shows what is
running, and `docker compose logs -f ork orker` follows the engine's and the
Orker's logs.

The stack also runs NATS (4222, `ORKSTACK_NATS_PORT`) and an SQS endpoint,
Moto (4566, `ORKSTACK_MOTO_PORT`), for the event-source examples
([EVENT_SOURCES.md](EVENT_SOURCES.md)). A source's container reads them as
`host.docker.internal`. Docker Desktop needs nothing more. On Linux, publish
them on the Docker bridge's address and give that address the name, once:

```bash
echo 'ORK_DEV_BRIDGE_ADDR=172.17.0.1' >> .env
echo '172.17.0.1 host.docker.internal' | sudo tee -a /etc/hosts
```

Without that, an event source of the examples cannot reach its broker, and
reads `UNREACHABLE`.

The engine and the Orker reach the providers on loopback: Moto at
127.0.0.1:4567 (`ORKSTACK_MOTO_LOOPBACK_PORT`) and Vault, which serves TLS
under a CA the stack makes, at https://127.0.0.1:8200 (`ORKSTACK_VAULT_PORT`).

The stack runs what a deployment would and OrkStack's defaults leave off:

- Finished runs are kept a day, then retired: their logs, attempt records
  and commits are removed, the run's record stays, and the artifact GC
  deletes the files no kept run holds. Cleanup passes run every minute,
  where a deployment's default is an hour, so a namespace that keeps its
  runs for less sees them retired within minutes
  ([examples/run_retention.ork.yaml](../examples/run_retention.ork.yaml);
  [DEPLOY.md](./DEPLOY.md), "Run retention"). `make up` does the same.
- Webhooks may be delivered to the stack's own network, `172.29.71.0/24`
  (`ORKSTACK_SUBNET` moves it), and to no other private address. A
  `webhook-receiver` there prints what it is sent: the example automation
  document's webhook posts to it (`docker compose logs webhook-receiver`;
  [WEBHOOKS.md](./WEBHOOKS.md)).
- The engine and the Orker push their logs, metrics and traces to the
  observability kit's Collector, which Grafana shows. Everything a task
  prints reaches Loki too, secret masking aside, where Grafana's anonymous
  viewer reads every namespace's task output and Loki keeps it until its volume
  is removed; turn that off with
  `ORK_ORKER_TASK_LOG_EXPORT: "false"` on the `orker` service in
  `compose.yaml`, or per namespace with
  `orkctl namespace update <name> --task-logs disabled`.
- Payload encryption is on, with two development keys: one in Moto's KMS
  and one in Vault's Transit engine. Only the namespaces that
  [examples/automation/encrypted.ork.yaml](../examples/automation/encrypted.ork.yaml)
  and [examples/automation/encrypted_vault.ork.yaml](../examples/automation/encrypted_vault.ork.yaml)
  select use them; every other run is stored in plain form
  ([PAYLOAD_ENCRYPTION.md](./PAYLOAD_ENCRYPTION.md)).
- The Orker hosts event sources although the stack's cluster asks its clients
  for no credential, and a development host's firewall lets a service's
  container reach other containers. `ORK_ORKER_SERVICES_ALLOW_OPEN_CLUSTER`
  and `ORK_ORKER_SERVICES_ALLOW_CONTAINER_REACH` are `true` in the compose
  file, and each boot logs them ([DEPLOY.md](./DEPLOY.md), "Source hosts").
  A deployment never sets them.

### On a cloud VM

A cloud VM's instance-metadata endpoint answers its containers, and an Orker
hosts no event source where a service's container could reach one
([DEPLOY.md](DEPLOY.md), "Source hosts"): the examples' sources stay
`STARTING` (`SOURCE_HOST_UNAVAILABLE`), and the Orker's log says
`its reach probe is not clean`. Block the addresses the probe asks for
containers, once, before the stack starts. This filters only what containers
send, not the VM's own traffic, and lasts until the firewall is reloaded:

```bash
for address in 169.254.169.254 169.254.170.2 169.254.170.23; do
  sudo iptables -I DOCKER-USER -d "$address" -j REJECT
done
sudo iptables -I DOCKER-USER -d 168.63.129.16 -p tcp -m multiport --dports 80,32526 -j REJECT --reject-with tcp-reset
```

The last rule names ports because `168.63.129.16` is also an Azure VM's DNS
resolver: blocking all of it leaves containers unable to resolve a name.

The Orker runs each task as a container on this machine's Docker, through the
Docker socket the compose file mounts into it. Whoever controls that socket
controls the machine, so read [SECURITY_MODEL.md](./SECURITY_MODEL.md) before
running this anywhere but your own machine.

Listening on loopback keeps other machines out, and the engine also asks
every request who it is from (`auth.mode: enforce`,
[AUTHENTICATION.md](./AUTHENTICATION.md)): `orkctl` presents the admin
token, the Orker its own, and the UI signs you in at Dex. A web page you
open cannot reach the API either, by DNS rebinding through a name of its own: the engine answers
only `localhost`, an address and a few local names, and refuses any other
`Host` ([DEPLOY.md](./DEPLOY.md), "The web UI"). Stop the stack with
`docker compose down` when you are done with it. The object store's keys in the compose file
(`orkstack` / `orkstack-secret`) are placeholders, and only this machine
can reach the store.

## 3. Get orkctl

Run it from the image the stack built, with nothing to install:

```bash
alias orkctl='docker compose run --rm --no-deps orkctl'
```

The alias works from the clone's directory, and the container sees that
directory read-only, which is enough for `orkctl orkflow create examples/…`.
It presents the admin token the `identity` step signed, so it needs no sign-in.
`docker compose logs identity` prints that token; an `orkctl` of your own
uses it once you save it to a file and set `ORK_TOKEN_FILE` to that file's
path. Each `docker compose up` signs a new one, valid for 30 days. A build
from source calls itself `dev` (`orkctl version`). To install the binary itself, build it
with Go (`make build` writes `bin/orkctl`, [CONTRIBUTING.md](../CONTRIBUTING.md))
or take it from a release's archives ([UPGRADING.md](./UPGRADING.md), "Release
artifacts").

## 4. Create an Orkflow

An Orkflow is a YAML document. [`examples/each_fan_out.ork.yaml`](../examples/each_fan_out.ork.yaml)
computes a list in one task, converts each element as its own durable item,
and merges the results:

```bash
orkctl orkflow create examples/each_fan_out.ork.yaml
```

Creating an Orkflow compiles the document, checks it (names, the dependency graph, every
task's configuration), resolves each image to a digest, and stores an
immutable version. Nothing runs yet.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/ui-orkflow-dark-2x.webp">
  <img alt="The each_fan_out Orkflow’s page in the OrkStack UI after it is created: its graph of list, convert and merge, its stored version, and its three tasks with their image digests." src="https://orkstack.io/media/ui-orkflow-light-2x.webp" width="880">
</picture>
</p>

## 5. Plan it, then run it

```bash
orkctl run plan each_fan_out
orkctl run submit each_fan_out -w
```

It needs no inputs, and [`examples/README.md`](../examples/README.md) lists what
each of the other examples does need. `run plan` says which tasks would run and in what
order, and starts nothing.
`run submit --watch` starts a run and follows its events until it ends. Each
task is an ordinary container: it reads its inputs under `/orkstack/input`,
writes its results under `/orkstack/output`, and exits.

Open the run in the UI to watch the same run as a graph of its tasks. The
first visit sends you to Dex: your browser warns that Dex's certificate is
self-signed, since the `identity` step made it for this machine, so accept
it, then sign in as `dev@example.test` with the password `password`. That
user is an admin of the stack.

The quickstart runs task identities ([TASK_IDENTITY.md](./TASK_IDENTITY.md)): its
Orker reaches the object store with a key of its own, which the `orker-store-key`
step grants only what an Orker writes on the stack's bucket
([DEPLOY.md](./DEPLOY.md), "An Orker's own storage credential"), so the engine
admits a run whose task asks for an identity. The engine keeps the store's
admin key. `make up` ([CONTRIBUTING.md](../CONTRIBUTING.md)) does the same.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/ui-run-live-dark-2x.webp">
  <img alt="A run of each_fan_out in the OrkStack UI while it runs: the graph with list done, convert running and merge pending, and the Tasks card with a row for each task and a grid of convert’s items." src="https://orkstack.io/media/ui-run-live-light-2x.webp" width="840">
</picture>
</p>

The fan-out task runs one item per element of the list, two at a time
(`max_parallel: 2`), each with its own attempts and logs:

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/ui-fanout-dark-2x.webp">
  <img alt="The convert task’s fan-out in the Tasks card: a grid of four items, convert[2] selected, and its log below." src="https://orkstack.io/media/ui-fanout-light-2x.webp" width="830">
</picture>
</p>

## 6. Inspect what it did

```bash
orkctl run logs <run-id> -t merge
orkctl run artifacts <run-id>
```

`run logs` prints a task's stdout and stderr, and `run artifacts` lists the
files the run's tasks wrote, which live in object storage rather than in the
engine. The run page shows the same: a task's attempts, timing and logs, and
under Inspect its values and artifacts.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://orkstack.io/media/ui-run-finished-dark-2x.webp">
  <img alt="The merge task of a finished each_fan_out run selected on the run page: under its row in the Tasks card, its attempts, Orker, pool, what it reserved, its timing, its phases and its log." src="https://orkstack.io/media/ui-run-finished-light-2x.webp" width="880">
</picture>
</p>

## 7. Update, stop, or start over

```bash
git pull && docker compose up --build -d --wait   # update to the newest code
docker compose down                               # stop; the object store keeps its data
docker compose down -v                            # stop and delete the stored data too
```

`--build` rebuilds whatever the pull changed and reuses the rest. The
quickstart's Temporal keeps its history in memory, so a stopped stack forgets
its runs' histories; the Orkflows and the artifacts are in the object store,
which `down` keeps unless you add `-v`.

## Where next

- [Examples](../examples/README.md) — every example Orkflow and what it
  needs to run.
- [Examples, "Walkthroughs"](../examples/README.md#walkthroughs) — runs, namespaces
  and Orkers operated on this stack, step by step.
- [PROVIDERS.md](./PROVIDERS.md) — secrets and credentials from Vault and
  AWS; the examples in the namespace `providers` read them from this stack's
  Vault and Moto.
- [DSL.md](./DSL.md) — every key of an Orkflow.
- [ORKFLOW_PATTERNS.md](./ORKFLOW_PATTERNS.md) — the rules the examples
  follow, and why.
- [OCI_ACTIVITY_CONTRACT.md](./OCI_ACTIVITY_CONTRACT.md) — what a container
  must do to be an activity, for writing your own image.
- [CONTRIBUTING.md](../CONTRIBUTING.md) — work on OrkStack itself, with its
  processes on the host.
