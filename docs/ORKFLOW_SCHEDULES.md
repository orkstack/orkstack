# Orkflow schedules

A **schedule** is an object bound to exactly one Orkflow — a namespace, an
Orkflow name, an optional version pin, an input — that starts a run of that
Orkflow whenever a Temporal Schedule fires. It is the third run starter beside
`orkctl run submit` and a trigger ([ORKFLOW_TRIGGERS.md](ORKFLOW_TRIGGERS.md)),
and it starts runs the way both of them do: through the ordinary submit
preparation. `AGENTS.md` §2.1 names the mechanism — *"Cron scheduling must
use Temporal Schedules"* — and this document is how OrkStack uses it.

A schedule is an object of its own, not a key of the Orkflow: see
[What an Orkflow does not declare](DSL.md#what-an-orkflow-does-not-declare).

```text
Temporal Schedule  ──fires──>  ScheduleFireWorkflow (engine, ork-tasks)
                                   │  local activity PrepareScheduledRun
                                   │  = the ordinary submit preparation,
                                   │    with origin {SCHEDULE, sch-…}
                                   └──child──> RunWorkflow
                                               (an ordinary run, ParentClosePolicy ABANDON)
```

## Vocabulary

- **Schedule** — the user-facing object: a name (a snake_case name, unique within its
  namespace), a namespace, an Orkflow, an optional version pin, an input, a
  description and a schedule spec.
- **Schedule spec** — *when*: cron expressions and/or an interval, a time
  zone, jitter, a start and end, an overlap policy, a catch-up window and
  pause-on-failure.
- **Fire** — one occasion on which the schedule acted: on time, late within
  the catch-up window, by backfill, or by hand (`orkctl schedule fire`). The
  word *trigger* is never used for it: a trigger is the inbound HTTP starter.
- **Nominal fire time** — the instant the spec named, jitter not included,
  as opposed to when the fire happened. A backfilled fire's nominal time is in
  the past. It is the started run's `origin.reference` and
  `origin.schedule.nominal_time`. A fire listed by `orkctl schedule get` shows
  when it was due, jitter included.
- **Data interval** — `[previous fire time, this fire time)`: the interval
  that closed when the fire came due, which a task reads from `task.json`
  ("What a fire tells its run" below).
- **Overlap policy** — what happens when a fire is due while the previous run
  of the schedule is still executing: `skip`, `buffer-one`, `buffer-all`,
  `cancel-other`, `allow-all`. Each is Temporal's `ScheduleOverlapPolicy` of
  the same name, applied to the **run**.
- **Refusal** — a fire that started no run, and why: the ordinary submit
  refusal (unknown Orkflow or version, held namespace, no live Orker, …).

No user-facing surface names a Temporal Schedule id, a workflow id, a task
queue, a memo or a search attribute. [DEPLOY.md](DEPLOY.md) ("Schedules: what
the cluster shows") is the operator's view of the cluster side.

## Temporal owns every piece of schedule state

**Temporal holds the schedule.** The Temporal Schedule carries the
authored record (as its action's argument) and its identity (in its memo).
Paused state, note, next fire times, recent fires and counters are read from
the cluster on every call. There is no second copy of the cron expression, no
"last fired at" column, and nothing in object storage decides whether, when or
what a schedule fires. The one thing OrkStack keeps beside it is the record of
who bound it ("Who a schedule runs as", below), which is configuration the API
maintains and never schedule state: a `temporal schedule update` made around
the API changes what fires, and the record then names nothing the cluster
holds.

- A schedule's cluster id is derived from `(namespace, name)`, so a name is
  unique within a namespace atomically: the cluster refuses a second create.
  A schedule of another namespace is NotFound.
- A schedule's `id` (`sch-{16 hex}`) is opaque. It survives an update and
  changes on delete-then-create, so `orkctl run list -F
  origin.kind=SCHEDULE -F origin.id=<id>` names one schedule's lifetime.
- Overlap, catch-up, jitter, pause, note, backfill and manual fire are the
  cluster's own. OrkStack never computes a next fire time, never decides
  whether a fire overlaps, never buffers or retries a fire, and never retries
  a failed run.
- `terminate-other` is not offered: termination skips workflow code, so a
  terminated fire would leave its run running while the policy claimed
  otherwise. Its number, 5, is reserved in `OverlapPolicy`, and the engine
  converts through an explicit switch that can never produce it.
- An unset overlap on a spec is recorded as `skip`, the cluster's default, so
  no read returns an unspecified policy. On a fire or a backfill an unset
  overlap means **no override** — the schedule's own policy applies.
- The input is a JSON object stored as given and submitted as given at every
  fire. Nothing is templated into it: the fire time is on the run's origin.
  In a namespace that encrypts its payloads the stored input is sealed (see
  [Encrypted schedules](#encrypted-schedules)).

## Encrypted schedules

When a namespace selects a payload key, each of its schedules is saved
encrypted under a key of its own, and so is every run a fire starts. The
schedule's action, input included, is never stored in plaintext. Details
and the key commands are in [PAYLOAD_ENCRYPTION.md](PAYLOAD_ENCRYPTION.md).

- A schedule saved in plaintext blocks the selection: `SCHEDULE_NOT_ENCRYPTED`
  names up to ten of them. Delete them, select the key, and create them again.
- An update of such a schedule is refused with `SCHEDULE_NOT_ENCRYPTED` once
  its namespace selects a key.
- A save whose describe does not show the schedule encrypted fails
  `SCHEDULE_WRITE_NOT_CONFIRMED`. A schedule just created is removed.
- An engine process without payload encryption blocks the selection, and a
  submit, fire or trigger that would need it is refused
  `ENGINES_NO_PAYLOAD_ENCRYPTION`.
- `orkctl admin payload-keys rewrap-schedules` is not available yet. It is
  refused with "no schedule holds a key yet".

## Who a schedule runs as

A run nobody submitted still needs someone to answer for it. A schedule's
**binder** is the principal who last bound it: who created it, changed what it
submits (its version pin or its input), or rebound it with
`orkctl schedule update NAME --rebind`. A new description, new times, a pause,
a resume and a re-apply of the same automation document bind nobody. The
binder is recorded with how it was known: verified, under `auth.mode`
`observe` or `enforce`, or asserted by your gateway in `asserted` mode, and an
asserted binder is never recorded as a verified one. A `--rebind` of what the
schedule already submits records you only once the cluster has accepted the
save, so a refused one leaves the binder as it was; one that names nobody (no
`Ork-Principal` in `asserted` mode) is refused `failed_precondition`.
`orkctl schedule get` shows the binder (`Bound by:`, marked verified or
asserted), and `Schedule.created_by` and `Schedule.created_by_verified` carry
it: the binder recorded for what the cluster holds, never whoever reads it,
and unset when the record cannot be read or holds no entry for it.

With the binder the API records a **consent**: the digest of what the
schedule's Orkflow asks for, given to the digest you were shown (`c1:` and 64
hexadecimal digits). A create, and an update that changes what the schedule
submits, need `--consent=DIGEST` when the Orkflow asks for an identity; a
save without it is refused `IDENTITY_CONSENT_MISMATCH`, handing out the
digest. `orkctl schedule get` shows it (`Consent:`), and `Schedule.consented`,
`Schedule.asks_for` and `Schedule.consent_stale` carry it on the API.
[TASK_IDENTITY.md](./TASK_IDENTITY.md#consent) says what a digest covers.
A schedule made before this release has none: `--rebind` records one. Nothing
reads the binder or the consent to decide a fire in this release; a later
release that runs with task identity admits a fired run only while its
binder may still submit the Orkflow.

The record is one object per schedule,
`metadata/schedules/{namespace}/{schedule-id}.json`, holding each submission
the API accepted with its binder and consent, at most four. A save writes it
around the cluster's own write: it adds the save's entry first, so a store
that cannot take it refuses the save (`unavailable`) before the cluster is
asked; then it creates or updates the Temporal Schedule; then it trims the
object to the save's entry and the one equal to what the cluster now holds. A
save that loses the race to another writer five times is refused `aborted`
("this schedule is being changed by someone else"). A delete empties the
object, deletes the Temporal Schedule and then removes the object; an emptied
object left by a failure between the steps binds nothing.

## A fire is an ordinary run

Every fire runs `ScheduleFireWorkflow`, which:

1. reads the nominal fire time the cluster stamped on it;
2. runs the ordinary submit preparation as a local activity — the namespace,
   the Orkflow and the version pointer resolved **at fire time** (a pinned
   version never falls through to current), admission, the pool plan with
   liveness, the replay-pinned plan — with origin
   `{SCHEDULE, <schedule id>, <nominal time, RFC 3339 UTC>, <schedule name>, ""}`
   (a schedule fires on its own behalf, so there is no principal; who changed
   the schedule is the audit trail's record);
3. records the run id (or the refusal) in its own memo, and, in the run's
   origin, what the fire tells its run (below);
4. starts the run as its child with an ordinary `ork-…` id,
   `ParentClosePolicy ABANDON` and `WaitForCancellation`, and waits for it.

**Why the fire outlives the run it starts.** Temporal applies an overlap
policy to the schedule's action workflow. An action that merely submitted a
run and exited would make every policy `allow-all` — it would be gone before
the run's first task started. An action that *was* `RunWorkflow` would freeze
its arguments at schedule creation: no version resolved at fire time, no
admission check, no `ork-…` run id. So the fire prepares, starts the run as a
child, and lives exactly as long as it. Consequences:

- a run that fails fails its fire, which is what `pause_on_failure` reads;
- cancelling a fire (by `cancel-other`) cancels its run through the path
  `orkctl run cancel` uses, and the fire waits until the run has actually
  ended, so a buffered fire starts after it is gone;
- terminating a fire by hand leaves its run executing to completion
  (`ABANDON`): an accepted execution cannot disappear;
- `orkctl run cancel` on a scheduled run ends the run and its fire.

The fire workflow is Pinned under versioning ([DEPLOY.md](DEPLOY.md)). The
run is read, listed, archived, streamed and delivered to webhooks exactly as a
submitted run; the fire is not a run and is never listed as one.

A fire takes no idempotency claim: the cluster starts exactly one fire per
nominal time, and the preparation's result is recorded once in that fire's
history. The cluster names a fire by its nominal time truncated to the
second, and a manual fire's nominal time is the second the cluster handles it,
so two `schedule fire`s of one schedule inside the same second, while the
first one's run still executes, are one fire: the second starts no run and is
counted nowhere. Every fire submits with `allow_empty_pool = false`: a pool
with no live Orker refuses the fire loudly rather than starting a run that
never leaves `PENDING`.

## What a fire tells its run

When a fire is prepared, OrkStack asks the cluster for the schedule's
matching times (the cluster's `ListScheduleMatchingTimes`; OrkStack computes
no fire time itself) and records what it finds in the run's origin,
`origin.schedule`, where every task reads it as `run.origin.schedule` in
`task.json` ([OCI_ACTIVITY_CONTRACT.md](OCI_ACTIVITY_CONTRACT.md#32-inputtaskjson),
"§3.2"). It is decided once, pinned with the run, and the same on every retry
and attempt:

| Key | Meaning |
|---|---|
| `nominalTime`, `nominalTimeLocal` | the nominal fire time, in UTC and in the schedule's time zone (RFC 3339 with its offset) |
| `firedAt` | when the fire started: the nominal time plus its jitter and any lateness |
| `kind` | `SCHEDULED` when one of the schedule's matching times explains the fire (on time, late or by backfill), `BY_HAND` otherwise |
| `timeZone` | the spec's IANA zone; `UTC` when it names none |
| `dataInterval` | `start`, `end` (in the zone), `startUtc`, `endUtc`, `startDate`, `endDate` (local `YYYY-MM-DD`) |
| `dataIntervalAbsent` | why there is no `dataInterval`: `FIRST_FIRE_TIME`, `SEARCH_EXHAUSTED` or `JITTERED` ([REASONS.md](REASONS.md#data-interval-absences)) |

The data interval is `[previous fire time, this fire time)`: the interval
that just closed when the fire came due, so a backfill of a past night reads
that night's data, never the future. A fire by hand reads the latest interval
that has closed. In Airflow's terms, `nominalTime` is the interval's **end**
(Airflow's `logical_date` is its start); the equivalent of `ds` is
`dataInterval.startDate`.

- **A data interval needs `jitter: 0`.** The cluster lists a jittered
  schedule's times with their jitter, so no interval would have clean bounds:
  every run of a schedule with jitter gets `dataIntervalAbsent: JITTERED`. Its
  fire is still classified: `SCHEDULED` when a matching time lies within its
  jitter after the nominal time.
- **Time zones and DST** follow the spec's literal clock matching: on
  fall-back night a daily 00:00 interval in `America/New_York` is 25 hours; a
  02:30 schedule has no fire on spring-forward day, so the next interval is
  48 hours; and the day with two 01:30s fires twice, the second with a
  one-hour interval.
- **Several specs** (crons and an interval) are one union: the previous fire
  time is the previous element of it. A fire skipped by overlap, missed
  outside the catch-up window or held by a pause does not widen the next
  interval; the spec as it stood at the fire decides.
- **No previous fire time.** The first fire after `start_at` has
  `FIRST_FIRE_TIME`. A lookup finds the previous fire time up to five years
  back within a fixed number of calls; past that the run gets
  `SEARCH_EXHAUSTED`.
- **A fire by hand within a scheduled second.** A fire by hand that the
  cluster handles in the very second of a fire time (or, with jitter, within
  the jitter after one) reads `SCHEDULED`: the spec explains it.
- **The lookup fails.** A fire whose matching times cannot be read is retried
  within the preparation's budget, and then refused, saying it could not read
  the schedule's matching times; `pause_on_failure` counts it.

People read the same record. `orkctl run get` prints a `Fire:` line (on
schedule or by hand, the nominal time in the schedule's zone, and when it
fired) and a `Data interval:` line (its bounds in the zone, or why there are
none), and `--json` carries `origin.schedule` itself. The run page's header
shows **Fire** and **Data interval** facts, with the full times and the zone in
their tips. To try a task against a fire without one, run it locally with
`orkctl task run -f FILE --context RUN.json`, where `RUN.json` is what
`orkctl run get RUN -j` prints, edited or not
([OCI_ACTIVITY_CONTRACT.md](OCI_ACTIVITY_CONTRACT.md#104-running-one-task-locally), "§10.4").

## A refused fire is a record, not a gap

A fire that could not start a run fails, non-retryably, with the submit
refusal's own message, recorded as the fire's `refusal` and shown by `orkctl
schedule get` and the Schedules tab. With `pause_on_failure` the cluster then
pauses the schedule and writes why into its note. "Did last night's reconcile
run, and if not, why?" is answered by `orkctl schedule get`; the run it did
start by `orkctl run list -F origin.kind=SCHEDULE -F
origin.id=<id>`.

A recent fire reads one of: a run id, `refused` with its reason, `preparing`
(it has not prepared yet), `skipped` with its code and reason (below), or
`unavailable` (the fire retired past the cluster's execution retention, or
the cluster did not answer). It is never blank.

## A fire a concurrency limit keeps from starting

A fire whose Orkflow declares `concurrency:` ([DSL.md](DSL.md#concurrency-limits-concurrency))
may start no run, or its run may never begin, because of the limit. Such a
fire **completes**, so it never pauses the schedule, and records why as its
`skip_code` and `skip_message`, shown in the NOTE column of `orkctl schedule
get`, in `--json`, and under the fire on the Orkflow's Schedules tab, which
marks the fire *skipped*:

| `skip_code` | When |
|---|---|
| `FIRE_SKIPPED_CONCURRENCY` | `on_limit: skip`, and the key was full, at the fire's preparation or when its run asked for the slot |
| `FIRE_NOT_STARTED_CONCURRENCY` | the line was full (`CONCURRENCY_QUEUE_FULL`, `CONCURRENCY_KEYS_EXHAUSTED`), `max_running` was full of queued runs, or the run waited in line and ended before it began (`RUN_QUEUE_TIMEOUT`, `RUN_CONCURRENCY_FULL`, `RUN_CONCURRENCY_UNAVAILABLE`, `_FENCED`, `_UNSUPPORTED`) |
| `FIRE_CONCURRENCY_UNAVAILABLE` | the limit could not be checked (`CONCURRENCY_CHECK_UNAVAILABLE`), or a rollout to one release is not finished (`CONCURRENCY_UNSUPPORTED`, `cause=fleet` only): the fire asks again for `engine.concurrency.fire_unavailable_retry` (5m), then completes |

Under `on_limit: refuse` a full key refuses the fire, as any submit refusal
does, and `pause_on_failure` reads it. So does a cluster that does not index
concurrency limits (`CONCURRENCY_UNSUPPORTED`, `cause=index`), which no
retry would change. A run that started and then ended on a limit's reason
(it lost its slot after a pause) fails its fire as any failed run does. Under overlap `skip` a fire due while
the previous run still waits in line is skipped by the cluster and counted in
`fires_skipped_overlap`, as a fire due while it runs is.

## Surfaces

`ScheduleService` (`proto/orkstack/v1/schedule.proto`): `CreateSchedule`,
`ListSchedules`, `GetSchedule`, `UpdateSchedule`, `PauseSchedule`,
`ResumeSchedule`, `FireSchedule`, `BackfillSchedule`, `DeleteSchedule`.

```text
orkctl schedule create NAME --orkflow NAME [--version V]
    [--cron EXPR ...] [--interval DUR] [--timezone TZ] [--jitter DUR]
    [--start-at RFC3339] [--end-at RFC3339]
    [--overlap skip|buffer-one|buffer-all|cancel-other|allow-all]
    [--catchup-window DUR] [--pause-on-failure]
    [--input KEY=VALUE ...] [--input-json JSON] [--description TEXT] [--paused]
orkctl schedule list [-F F ...]
orkctl schedule get NAME
orkctl schedule update NAME [--version V | --follow-current] [spec flags]
    [--input KEY=VALUE ...] [--input-json JSON] [--clear-input] [--description TEXT]
orkctl schedule pause NAME [--reason TEXT]
orkctl schedule resume NAME
orkctl schedule fire NAME [--overlap POLICY]
orkctl schedule backfill NAME --start RFC3339 --end RFC3339 [--overlap POLICY]
orkctl schedule delete NAME
```

`--orkflow` names an Orkflow of the schedule's own namespace. Another
namespace's (`<namespace>/<name>`) is refused by name: a schedule never starts
another namespace's Orkflow, which runs only as a child composed through
`uses:` ([DSL.md](DSL.md#sharing-across-namespaces), "Sharing across
namespaces").

Every subcommand takes `--json`. `create` checks the namespace and the
Orkflow (and pinned version) exist before the cluster is asked; a refused
create creates nothing. `--paused` creates it paused, so `schedule get` shows
the next fire times before it ever fires. `update` replaces every mutable
field (version pin, input, description, spec); the CLI reads the schedule and
writes back only the flags given (`--cron` replaces every expression). There
is no etag — the cluster updates a schedule without a conflict token — so last
writer wins. The Orkflow a schedule starts is immutable: rebinding is delete
then create. `fire` works on a paused schedule; its run is not known when the
command returns and appears in `schedule get` once prepared. `delete` leaves
runs already started running, with their origin; a repeat delete is NotFound.

The Orkflow page's **Schedules** tab is the UI: create (with the server's
refusal verbatim), list with a state pill (`active`, `paused` with its note,
`unavailable` with its reason), next fire and last run, edit, pause (with a
reason), resume, fire now (which sends no overlap override), delete, the
recreating `schedule create` command, and each row's next ten fire times,
recent fires and counters. A row's name opens its edit, at an address of its
own (`?edit=NAME`): every mutable field as stored, and a field left alone is
sent back exactly as stored. An unavailable schedule cannot be read back, so it
has no edit, as `schedule update` refuses it. The one edit with no CLI command
is emptying the cron expressions of a schedule that has an interval:
`schedule update` has no flag for an empty list, so the dialog shows none. A run's origin `schedule` links back to the tab. **Backfill is
CLI-only**: it enqueues many fires at once and is an operator recovery tool,
an accepted parity exception ([UI_CLI_PARITY.md](UI_CLI_PARITY.md)).

Validation, each a refusal naming the field: at least one cron expression or
an interval; a cron expression of at most 200 bytes with no control character
and no `CRON_TZ=`/`TZ=` prefix (set the time zone instead); a positive
interval; a non-negative jitter; an IANA time zone (`Local`, which Go reads as
the zone of whatever machine runs it, is refused); a catch-up window of at
least 10 s; `start_at` not after `end_at`; an `end_at` in the future (a
schedule with no fire left is retired by the cluster); a declared overlap
policy; a description or pause reason of at most 256 bytes, valid UTF-8, no
control character. Cron syntax is the cluster's to judge, and its message is
returned verbatim. A backfill window is at most 366 days.

`orkctl orkflow delete` is refused while a schedule names the Orkflow; delete
the schedules first. Every schedule write is a control-plane audit record
(`schedule.create`, `.update`, `.pause`, `.resume`, `.fire`, `.backfill`,
`.delete`); a record never carries the schedule's input.

## Time zones and daylight saving

Calendar matching is literal clock time in the schedule's zone with no DST
special-casing, as Temporal documents: a 02:30 fire does not happen on the day
that has no 02:30, and happens twice on the day that has two 01:30s. An
interval is aligned to the Unix epoch: every 15m fires at :00, :15, :30 and
:45.

## Rolling back

A release without schedules has no `ScheduleFireWorkflow` registered, so a
schedule that fires on it cannot start. Pause or delete every schedule before
rolling back to such a release ([DEPLOY.md](DEPLOY.md) §3, "Releases that add
Orkflow constructs", the `schedules` row).
