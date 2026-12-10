# Event sources

An **event source** binds one Orkflow to one **source image**: an OCI image
that reads a broker (NATS, SQS, anything its author supports), so that each
message it receives starts one run of the Orkflow. It is the fourth way runs
start, beside a submit, a [schedule](ORKFLOW_SCHEDULES.md) and a
[trigger](ORKFLOW_TRIGGERS.md).

A source runs as **instances** on [source hosts](DEPLOY.md#source-hosts):
Orkers of its pool that host services. Each instance is one container of the
source image, which hands each message to its Orker; the engine judges it and
starts its run. A source names its image by registry reference; OrkStack
ships two, [`source-nats`](../images/source-nats/README.md) (NATS JetStream)
and [`source-sqs`](../images/source-sqs/README.md) (Amazon SQS)
([EVENT_SOURCE_IMAGES.md](EVENT_SOURCE_IMAGES.md#the-first-party-source-images)).

## Before you start

Event sources are on by default, and nothing runs until a source is
created, so an upgraded deployment changes no behaviour. An engine boots
whatever it lacks of the three things below; until all three hold, its
sources cannot run, and `orkctl event-source list` and the Admin page's
Event sources say why, naming the first one missing (its reason, and in
`-j` output `unavailable_reason` and `unavailable_message`):

1. `event_sources.enabled` left on, as it is by default
   ([DEPLOY.md](DEPLOY.md), §1). Set to `false`, every write but a delete is
   refused `EVENT_SOURCES_DISABLED` and a source reads `DISABLED`.
2. The deployment runs as a release: `ORK_BUILD_ID` set on `ork` and
   `orker`, and the release promoted (`orkctl release promote`). Without
   it every write, a delete too, is refused
   `EVENT_SOURCES_REQUIRE_VERSIONING`.
3. Callers are authenticated (`auth.mode: enforce`,
   [AUTHENTICATION.md](AUTHENTICATION.md)). Otherwise every request of the
   event-source API, reads included, is refused
   `EVENT_SOURCES_REQUIRE_AUTHENTICATION`. An operator whose gateway is the
   authentication may set `event_sources.allow_asserted: true`, which lets
   sources be written, read and evaluated by whoever the gateway lets
   through, is logged as a warning at every boot, and never lets an
   instance run.

An engine whose identity settings leave an instance's token too little
room for `event_sources.readmit` (the readmit plus 93 s above two thirds of
`identity.token.min_ttl`) still boots and logs that at error level; its
list says `EVENT_SOURCES_IDENTITY_UNAVAILABLE`. That concerns only a source
that declares its own identities, credentials or grant secrets: its save, and
the restart of one saved before, are refused with that reason, an instance
of one admitted before is minted no token (`IDENTITY_ENGINE_REFUSED`), and
every other source runs.

`make up` and the quickstart meet all three, run their Orker as a source host
and push the first-party source images (`uses: nats`, `uses: sqs`) to their
registry, with a NATS server and an SQS endpoint (Moto) seeded beside them.
A source's container reads those brokers as `host.docker.internal`, which
plain Docker Engine on Linux resolves only after a one-time host step
([GETTING_STARTED.md](GETTING_STARTED.md); CONTRIBUTING.md, "Linux hosts").

## Examples

Each runs on the local stack as its header says:

- [orders-nats](../examples/orders-nats.ork.yaml): one run per created order
  on the stack's NATS JetStream stream `ORDERS`, started by
  [its event source](../examples/orders-nats.source.yaml).
- [orders-sqs](../examples/orders-sqs.ork.yaml): one run per created order
  on the stack's Moto SQS queue `orders`, started by
  [its event source](../examples/orders-sqs.source.yaml).
- [orders-identity](../examples/orders-identity.ork.yaml): the same, from
  [a source whose instance holds an identity](../examples/orders-identity.source.yaml),
  its token listed by `orkctl event-source tokens`.

## The object

A source lives in one namespace, under a name fixed at creation, and binds
an Orkflow of that namespace, also fixed at creation. Its keys are the
`event_sources` entry's ([AUTOMATION.md](AUTOMATION.md#event_sources),
which lists each with what its absence means):

```yaml
apiVersion: orkstack/v1
kind: Automation
namespace: payments
event_sources:
  order-created:
    orkflow: handle-order
    version: "1.4.0"
    uses: ghcr.io/acme/source-orders:2
    with:
      stream: ORDERS
    instances: 2
    format: json
    match:
      - attribute: Ce-Type
        equals: com.acme.order.created
      - pointer: /detail/status
        in:
          - PAID
          - SHIPPED
    input:
      mode: live
    map:
      order_id:
        pointer: /detail/order_id
      region:
        attribute: Ce-Region
```

A source has an id, `evs-` and 16 hexadecimal digits. A source created
again under a name gets a new one.

Each field is one of two kinds. A change to a **service** field (`uses`,
`with`, `env`, `secrets`, `resources`, `pool`, `concurrency`, `delivery`)
raises the source's service revision: it changes what the source's
containers are. A change to a **judging** field (`version`, `format`,
`max_bytes`, `match`, `input`, `map`, `artifacts`, `rate`,
`reject_breaker`) raises its judging revision: it changes only how a message
is judged. `description` and `instances` raise neither. The one exception is
a source that declares its own identities, credentials or grant secrets: a
change to what it submits (`version`, `input`, `map`, `artifacts`) by
someone other than the writer its save was admitted under also raises its
service revision ([Who bound a source](#who-bound-a-source)).

### The image

`uses:` names the source image by registry reference. It is resolved to a
digest when the source is written, stored as written, and resolved again
only when its text changes: a tag that moves in its registry changes
nothing. The image is held to the deployment's and the namespace's image
policy ([DEPLOY.md](DEPLOY.md#image-supply-chain-policy)).

A source image carries the labels of the
[Orker Service Contract](ORKER_SERVICE_CONTRACT.md), and runs as an arbitrary
non-root uid ([EVENT_SOURCE_IMAGES.md](EVENT_SOURCE_IMAGES.md) says how to
build and test one):
`org.orkstack.service.contract` (the contract versions it implements, `1`),
`org.orkstack.service.profile` (`event-source/1`), and optionally
`org.orkstack.service.interface`, its declared interface, packed from an
authored `kind: ServiceInterface` document. An image without the first two,
or of versions this release does not host, is refused
`EVENT_SOURCE_IMAGE_UNSUPPORTED`. Where the image declares an interface,
`with:` is checked against it: a required key missing, an undeclared key or
a value of another type is refused `EVENT_SOURCE_CONFIG_INVALID`, naming the
key. The source's `delivery:` must be the image's class
(`EVENT_SOURCE_DELIVERY_MISMATCH`), and its `concurrency` at most the
image's maximum. `orkctl event-source images REFERENCE` shows what an image
declares.

Three names stand for the first-party source images, and every other
`uses:` is a registry reference:

| `uses:` | Resolves to |
|---|---|
| `nats`, `nats-jetstream` | `ghcr.io/orkstack/source-nats:0.4` ([its README](../images/source-nats/README.md)) |
| `sqs` | `ghcr.io/orkstack/source-sqs:0.4` ([its README](../images/source-sqs/README.md)) |

A name is resolved to a digest when the source is saved, as a registry
reference is, and the source keeps both: an update that leaves `uses:` as it
was keeps the digest. `ORK_SOURCE_CATALOG` (`sources:`, [DEPLOY.md](DEPLOY.md)
§1) points a name at another registry, such as a mirror; it adds no name.
`orkctl event-source images` with no reference lists what each name
declares.

### Secrets and resources

`secrets:` are declared as a task's (`name`, `source`), held to the
namespace's `allowed_secrets`. A source may also declare its own
`identities:`, `credentials:` and secrets through a grant, written and
checked exactly as a task's ([DSL.md](DSL.md), rules 59, 62, 63 and 65):
its instances hold them, not its Orkflow's tasks. Each save that declares
any is admitted then and there against the namespace's identity policy,
its grants and the saver's `eventsource.write`, or refused with nothing
changed ([TASK_IDENTITY.md](TASK_IDENTITY.md#an-event-sources-instance)).
`env:` is configuration, never a secret.

`resources.memory` must cover a message in hand on every lane:
`2 × concurrency × max_bytes + 32 MiB`. Less is refused, with the arithmetic.
A source that leaves `resources.cpu` or `resources.memory` unset runs its
instances with the pool's most for it, `orker.event_sources.max_request.cpu`
or `.memory` ([DEPLOY.md](DEPLOY.md) §1), the same on every source host of
the pool.
Where that most does not cover its lanes, the Orker refuses the instance
`RESOURCES_UNSATISFIABLE`, naming the arithmetic and the setting, and the
source is paused: name a `memory` that covers them, or lower `concurrency`
or `max_bytes`.

In a namespace that selects a payload key, each run a message starts is
sealed like any other run of that namespace
([PAYLOAD_ENCRYPTION.md](PAYLOAD_ENCRYPTION.md#when-a-run-is-accepted)).

## Mapping

Three keys fill the Orkflow's declared inputs, and nothing else of a message
enters a run's input:

| Key | Fills | From |
|---|---|---|
| `input:` | value inputs, with constants | a YAML mapping, converted by the strict mapping ([JSON.md](JSON.md)) |
| `map:` | value inputs, from the message | one selector per input: `pointer:` (an RFC 6901 JSON Pointer into the body, `format: json` only), `attribute:` (a header or attribute, its first value), or `field:` (`subject`, `id`, `published_at`, `group`, facts the broker supplies) |
| `artifacts:` | artifact inputs | `body` or `metadata`, each a file the run reads as `_inputs/<name>`; the run, run again, receives the same files |

A name appears under one key only; a `map:` or `input:` name is a value
input, an `artifacts:` name an artifact input; every artifact input is
bound; `attribute:` and `field:` fill only `type: string` inputs; a constant
has its input's declared type; and every required input without a default
is covered. A source that breaks one of these is refused
`EVENT_SOURCE_MAPPING_INVALID`, naming the field. For each message, a
selector that selects nothing or `null` leaves out an input that has a
default or is not required and otherwise rejects the message
(`MESSAGE_FIELD_MISSING`); a value of another JSON type rejects it, and so does a number a run's input
would change, one a double does not hold exactly, such as an integer past
2^53: send it as a string (`MESSAGE_FIELD_TYPE`).

A source cannot bind an Orkflow with an await whose callback nobody would
receive: `EVENT_SOURCE_ORKFLOW_UNSUPPORTED`. One whose tasks, or those of an
Orkflow it composes, hold an identity, a credential or a secret through a
grant needs a consent when it is saved, and a run a message starts holds
them only while the source's binder may still submit the Orkflow
([TASK_IDENTITY.md](./TASK_IDENTITY.md#consent)).

## Filtering

`match:` is a list of tests, all of which must hold. Each has one selector
(`attribute:`, `pointer:` or `field: subject`) and one test: `equals:` a
scalar, `in:` a list of scalars, or `exists: true|false`. There are no
patterns, ranges, negation or OR.

A value equals a literal when it is the same JSON type and, for a string,
the same code points after JSON's escapes are undone (no normalization, no
case folding); for a number, the same mathematical value, compared as exact
decimals and never through a float, so `1`, `1.0` and `1e0` are equal and
`"1"` never equals `1`. A body that is not strict JSON, on a `format: json`
source, is a rejection (`MESSAGE_NOT_JSON`), never a test that failed.

## Bounds

A document is at most 64 KiB: 16 tests, 32 values in an `in:`, 256 bytes a
literal, 64 `map:` entries, 32 KiB of `with:`, 8 secrets, and constants
within `event_sources.max_input_bytes`. A message's body is at most the
source's `max_bytes` (at most `event_sources.max_message_bytes`), its
attributes 64 KiB in all, its identity 256 bytes with no control character,
and a body read as JSON nests at most 64 levels. Over a bound a message is
rejected, never truncated.

Quotas are checked when a source is written (`EVENT_SOURCE_LIMIT`, with the
arithmetic): `event_sources.max_sources` per deployment,
`max_per_namespace` per namespace, `max_instances` a source,
`namespace_instances` the instances of a namespace's sources, and
`namespace_rate` their `rate × instances`.
The quotas are read without a lock, so writes that race on several
engines can overshoot one by the writes in flight; a lock would be the
distributed lock OrkStack does not keep (AGENTS.md §2.1).

## Evaluate a message

```bash
orkctl event-source evaluate order-created --body-file order.json \
  --attribute Ce-Type=com.acme.order.created --subject orders.eu
orkctl event-source evaluate -f candidate.yaml --body-file order.json
```

An evaluation runs a stored source, or a candidate that need not be stored,
over the message given, in the engine, with the code a source host judges
by. It says whether the message would be accepted, filtered
(`MESSAGE_NOT_MATCHED`, naming the first test that did not hold) or
rejected (a `MESSAGE_*` reason), with each test's answer and the run input
it would start. It starts nothing and writes nothing. A namespace runs at
most two evaluations at once on an engine.

## Commands

| Command | Does |
|---|---|
| `orkctl event-source create NAME --orkflow O --uses IMAGE [--with K=V] [--file F]` | create a source |
| `orkctl event-source list [--filter …]` | a namespace's sources |
| `orkctl event-source get NAME` | the source, its state, each instance and the broker's figures (below) |
| `orkctl event-source update NAME [flags \| --file F] [--rebind] [--in-place] [--no-wait]` | change it, under the version it read |
| `orkctl event-source pause NAME --reason TEXT`, `resume NAME` | pause and resume it |
| `orkctl event-source restart NAME [--refresh-image] [--in-place]` | replace its instances, one at a time |
| `orkctl event-source receipts NAME [--filter …] [--since D]` | what was decided about its messages, newest first |
| `orkctl event-source logs NAME [--instance N] [--start N] [--stderr] [-f]` | one instance's output |
| `orkctl event-source tokens NAME [--instance N] [--page-token T]` | the identity tokens its instances were issued, fifty records a page ([TASK_IDENTITY.md](TASK_IDENTITY.md#an-event-sources-instance)) |
| `orkctl event-source delete NAME [--no-wait]` | delete it, by the id read under the name, and wait until it is gone |
| `orkctl event-source evaluate` | evaluate a message (above) |
| `orkctl event-source images [REFERENCE]` | what a source image declares |

`--file` reads an event source document: it begins with
`apiVersion: orkstack/v1` and `kind: EventSource`, may name a `namespace:`
and a `name:`, and holds an `event_sources` entry's keys
([AUTOMATION.md](AUTOMATION.md)). It is read through the strict mapping:
anchors, aliases, merge keys and a plain scalar YAML readers resolve
differently are refused, and so is a document of another kind, named for
what it is. A document that names a namespace is acted in there, and `-n`
naming another is refused `EVENT_SOURCE_NAMESPACE_MISMATCH`, naming both; a
document with no namespace takes `-n`. A document that names a source must
agree with the command's `NAME`; one with no name takes it. Editors complete
it from [`eventsource.v1.json`](schemas/eventsource.v1.json).

```yaml
apiVersion: orkstack/v1
kind: EventSource
namespace: payments
name: orders
orkflow: handle-order
uses: ghcr.io/acme/source:1
with:
  stream: ORDERS
format: json
match:
  - pointer: /kind
    equals: created
```

`orkctl orkflow create` and `orkctl automation apply` refuse a
`kind: EventSource` document, in a directory too, naming the command that
reads it.

Every request is decided in the namespace the source names, at the Orkflow
it binds ([ACCESS.md](ACCESS.md)): `eventsource.read` for the reads and
for evaluating a stored source, and `orkflow.read` beside it for evaluating
a candidate, whose answer shows its Orkflow's inputs; `eventsource.write`
(with `run.submit` on the Orkflow) for create and update, and alone for
delete and for `orkctl event-source images`, which makes the engine fetch
from a registry with its own credentials, the namespace's image policy
checked first and at most 30 a minute a namespace on an engine; and
`eventsource.operate` for pause, resume (with `run.submit`) and restart;
`eventsource.logs.read` for an instance's logs.
A delete of a source this engine cannot read (`orkctl event-source delete
NAME --id ID`) is decided at its namespace. An update whose source names
another Orkflow than the stored one is refused
`EVENT_SOURCE_NAMESPACE_MISMATCH`, naming both.

A delete **marks** the source: its instances are stopped, what it kept in the
store is removed, and then its document. Until that is done the source reads
`DELETING`, is listed, keeps its name and takes no write but a delete; it
counts toward no quota of its namespace meanwhile. A delete is repeatable. Its
tombstone stays under the source's id for good, so a copy of the document that
comes back into the store (a restore, a rollback of a versioned bucket) is not
run: it reads `EVENT_SOURCE_DELETED_DOCUMENT_REAPPEARED`.

A delete names the source by its id, on every attempt. A name that now
holds another source is refused `EVENT_SOURCE_ID_MISMATCH`, naming the id it
holds, and nothing is deleted; where the id named is one that was deleted
under this name, it succeeds and touches nothing. `orkctl event-source delete` and `orkctl
automation apply` send a delete whose answer is not known again with the
same id, five attempts in all, and report a delete answered `NOT_FOUND`, or
never answered, as not finished, never as gone. A namespace that holds a
source cannot be deleted.

### In the UI

**Operate → Event sources** (`/admin/event-sources`) lists a namespace's
sources with the same filters as `orkctl event-source list`. A source's page
shows its state (a paused source with its code, reason and who paused it), a
revision that failed or waits, a hand-over in progress, and the broker's
figures as the image reports them (`not reported` where it reports none); its
instances, each with its Orker and a live log pane (stdout and stderr, kept to
the last 2,000 lines); and its receipts, newest first, filterable and paged,
each with its outcome, the run it started and the marks a reader derives
(`superseded`, `run retired`). **Pause**, **Resume**, **Restart** and
**Delete** are offered only to a caller the permissions above allow, each
with the `orkctl` command it is. A run an event source started names the
source and the message's identity on its page, as text.

**Admin → Releases** shows, for each release, how many sources' workflows it
holds and how many instances its Orkers host, and lists every source not on
the current release, with why, beside each pool's room for instances.

## How its instances are kept

A source's instances are kept by the cluster, one long-running activity each,
on [source hosts](DEPLOY.md#source-hosts) of the source's pool. Nothing else
starts, places or counts them, and nothing is stopped because its document
could not be read or is not there.

- **A write is applied where the source runs.** Every write tells what runs
  at once, or starts it where nothing does; where it cannot be told the write
  is done all the same and says so, and an engine's next pass
  (`event_sources.reconcile`) tells it.
- **A change to what a container is** (`uses`, `with`, `env`, a secret,
  `resources`, `pool`, `concurrency`, `delivery`) replaces the instances one
  at a time, each beside the one it replaces, and stops the old one only when
  the new one is ready. Where the pool has no room for one more it waits. A
  revision that was tried and did not work leaves the last one that did
  running, and is not tried again by itself. A change to how messages are
  judged (`match`, `map`, `max_bytes`, …) restarts nothing.
- **A source on a pool where no source host can take it** is accepted,
  never refused for it: its instances wait, with no container, and the source
  reads `STARTING` with `SOURCE_HOST_UNAVAILABLE` (no Orker of the pool is a
  source host, or none is fit to be one) or `SOURCE_HOST_FULL` (the pool's
  source hosts have no room). The wait is not a failure and pauses nothing:
  an instance starts as soon as a source host takes it. A source host that
  has just started takes none until its first reach probe has answered
  clean, so an instance created then waits too, and starts once, with no
  `SERVICE_HOST_UNFIT` behind it. `orkctl orker get` says why an Orker of the
  pool is not fit to host.
- **A failing instance** is started again after 1 s, then 2 s, up to
  `event_sources.restart_max_interval`, for as long as it takes. A reason
  that trying again cannot change pauses the source
  (`EVENT_SOURCE_INSTANCE_FAILED`), and nothing is started for it meanwhile.
- **An instance is replaced** at `event_sources.instance_max_age`, beside
  itself. On a pool with no room it works on, and is stopped at four times
  that age.
- **A promotion and a rollback restart each source's instances once**, as the
  release they go to has room ([DEPLOY.md](DEPLOY.md#event-sources-across-releases)).

The numbers a source's instances are kept by are fixed when it first starts;
a release or a setting that changes one moves only sources that start after
it.

## Its state, receipts and logs

`orkctl event-source get` derives a source's state on read, never from
anything stored: what its document says, then what runs it says. Each
instance shows its Orker, how often it was started, its last failure and when
it starts again; nothing an instance says of itself is shown until the engine
has its own record that it confirmed. The broker's figures (pending,
unacknowledged, redelivered, dead letters) are the image's own, shown with
the time it reported them, and "not reported" where it did not say. The
revision running, one that could not be applied and why, and one that waits
for room or for its new instance to start again are each a line. A source on
a release the deployment no longer routes to says what its hand-over waits
for (`EVENT_SOURCE_HANDOVER_PENDING`). The reasons are in
[REASONS.md](REASONS.md#event-sources).

`orkctl event-source receipts` lists the **receipts**: one record for each
message delivery, of what was decided about it, newest first. An accepted
message names its run; a rejected, dropped or dead-lettered one names its
reason and cause. A dead letter is expected, and is marked superseded when
the same message was accepted later. A message's identity is the
publisher's text and is never shown as a link. Receipts are filtered by
outcome, message and time from their keys alone, so a filtered listing reads
only what it shows.

`orkctl event-source logs` prints one instance's stdout or stderr, of its
latest start unless `--start` names another, with the Orker's own lines; `-f`
follows it until the instance starts again. Each instance's log is a rolling
window ([DEPLOY.md](DEPLOY.md), `orker.event_sources.log_bytes_per_hour`):
where it dropped lines the output says how many bytes.

`create` and `update` wait, up to 90 seconds unless `--no-wait`, for the
revision they wrote, and say what happened. The wait is a convenience: a
revision that does not work replaces nothing whether anybody waits or not.

## What a source host measures

Source hosts export what their instances do: messages by outcome, how long
each took to settle and how old it was, the waits and probes, leases lost, the
errors by kind, lanes that are wedged, how long since the engine last
confirmed an instance, what the broker says is waiting, and how each attempt
ended. The names, labels and what to aggregate them with are in
[DEPLOY.md](DEPLOY.md#event-source-metrics). They are off with the rest of
telemetry unless the Orker exports metrics.

## What to watch

An engine's own event-source metrics answer whether the sources are consuming,
without reading a source one by one. Read them where the engine exports them,
or on its admin listener, where Prometheus names them by the usual derivation
(`ork.event_source.state` is `ork_event_source_state`, a counter adds `_total`
and a unit `s` adds `_seconds`):

```bash
curl -s http://<ORK_ADMIN_ADDR>/metrics | grep event_source
```

| Look at | Healthy | Worth a look |
|---|---|---|
| `ork.event_source.state` | 1 at `active` for each source that consumes | 1 at `paused`, `invalid` or `unreachable`; `orkctl event-source get` says why |
| `ork.deployment.event_source.instances` against `ork.deployment.event_source.instances_wanted` | `running` equals the instances wanted | fewer running than wanted, or instances that stay `pending` or `retrying` |
| `ork.deployment.event_source.source_hosts` | at least one host with `ork.orker.fit` `true` on each pool that hosts sources | none fit: no instance can start there |
| `ork.deployment.event_source.sources_unapplied` | 0 | a source whose instances are not what its document asks, by why |
| `ork.event_source.reconcile.age` | at most about one reconcile interval | growing past a few intervals: this replica's passes are not completing |
| `ork.event_source.reconcile.actions` | on a quiet deployment, only `described` rises | anything else rising without a change you made |
| `ork.event_source.pauses` | flat | a rise: OrkStack paused a source itself, by code |
| `ork.deployment.event_source.door.requests` | `offer` and `start` answered `proceed` and `accepted` while messages arrive | refusals, by disposition |
| `ork.event_source.revoke_ignored` | 0 | a rise: a mint answered a revoke for a save the source no longer runs |
| `ork.deployment.event_source.revoke_pending`, `ork.deployment.event_source.unknown_end_reasons`, `ork.deployment.event_source.sources_history_high` | 0 | any source counted |

Every label, the source hosts' own metrics (messages by outcome, how long
they took to settle, what the broker says is waiting) and how to aggregate
them across replicas are in [DEPLOY.md](DEPLOY.md#event-source-metrics).

## Restarting, and changing in place

`orkctl event-source restart` replaces a source's instances without changing
the source, one at a time and each beside the one it replaces: for a rotated
secret, or with `--refresh-image` to resolve a registry reference in `uses:`
to its digest again (a tag that moves changes nothing by itself). It is also
the one command for a source whose instances were lost: like every write it
starts what runs a source where nothing does.

On a pool with no room for one more instance a change or a restart waits for
room. `--in-place` stops each instance before its replacement starts instead;
it says first what it will stop, what that means for the source's delivery
class (an at-most-once source loses what is published meanwhile), and that
the slot it frees is not reserved, and asks. It is refused
`EVENT_SOURCE_IN_PLACE_REFUSED`, naming them, while another source's instance
waits for a host on that pool.

## Who bound a source

Creating a source makes its writer its **binder**, and so does an update
that changes what it submits (`version`, `input`, `map`, `artifacts`) or
says `--rebind`. A change of `uses:`, `with:` or a secret changes neither the
binder nor the consent, and a resume does neither. `--rebind` keeps the
consent, and `--consent=DIGEST` records one without changing the binder
([TASK_IDENTITY.md](./TASK_IDENTITY.md#consent)). A resume lifts a pause on trial
and judges no consent: a source paused because its consent is stale
(`EVENT_SOURCE_REFUSED`, with `IDENTITY_STARTER_NOT_CONSENTED` as its
`refusal_code`) starts its instances again, and its next message pauses it
again the same way, rejecting no message, until `orkctl event-source update
NAME --consent=DIGEST` records a consent to what the Orkflow asks for now. A source's binder, and
whether it was verified or asserted, are shown by `orkctl event-source get`.
For a source that declares its own identities, credentials or grant
secrets, a save that binds someone other than the writer its save was
admitted under admits it again under their name, and its instances are
replaced one at a time ([TASK_IDENTITY.md](./TASK_IDENTITY.md#an-event-sources-instance)).
