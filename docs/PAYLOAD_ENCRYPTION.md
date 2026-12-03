# Payload encryption

**Not yet available.** `payload_encryption.enabled` readies the engines
([DEPLOY.md](./DEPLOY.md#1-configuration)), but no namespace can select a key
yet, so every run is still stored in the execution cluster as it was before.
This page says what it will cover once it ships, and which parts are already
in the engine and hold for every run today.

## Turning it on

- `payload_encryption.engine_key_files`: absolute paths of files of 32
  random bytes each, the engines' payload keys, the same on every engine,
  readable by their owner only (0400 or 0600): the boot refuses one that
  others may read.
  A key's id is the first 16 hex digits of its SHA-256. Every key opens
  what it wrapped; never remove a file while a run wrapped under it is
  open.
- `payload_encryption.enabled: true`. The boot refuses it without a key
  file, without `ORK_BUILD_ID` (release versioning, so an encrypted run never
  reaches a build that cannot read it), and without `auth.mode: enforce` and
  `identity.issuer` (the engine logs in to a namespace's key provider as an
  identity it issues).

A namespace selects its key in its identity policy
(`Namespace.identity.payload_encryption`: a `provider` of type `aws` or
`vault`, the `principal` the engine acts as there, and the `key`). Only a key
the deployment's `payload_encryption.allowed_keys` lists can be selected: each
entry is a provider, a principal pattern and a key pattern, separated by
spaces, with `*` as the one wildcard, which never crosses `/`. Empty allows
none. Clearing the key is always allowed. Once a key is selected, every new
run of the namespace is started encrypted ("When a run is accepted"), and a
schedule's fire of the namespace is refused until a fire can start its run
encrypted; runs already accepted keep running as they started.

An engine reaches a namespace's key as the namespace's key user: it signs
itself a ten-minute token with its issuer, subject
`ork:namespace:<ns>:payload-keys` (in SPIFFE form `…/ns/<ns>/payload-keys`),
the provider's audience and the namespace's id, and logs in with it as a
task does. Let the key's policy and the role's trust name that one subject,
exactly: a pattern such as `ork:namespace:<ns>:*` would also admit the
namespace's tasks, and `ork:namespace:*:payload-keys` every namespace's key
user. Vault's Transit binds a data key to nothing but its key: give each
namespace a Transit key and a role of its own, the role reaching only that
key. An entry of `payload_encryption.allowed_keys` that is removed refuses
new runs of a namespace that selects it at once (its key shows as refused,
`KeyNotAllowed`), though the namespace's policy keeps naming it until it is
changed.
At KMS each data key is bound to the namespace by the encryption context
`ork:namespace=<ns>`. An engine makes one data key per namespace and keeps it
for `payload_encryption.rotate_every`; it stores the wrapped form under
`metadata/identity/payload-keys/` before using it ([STORAGE.md](./STORAGE.md)).
A provider that fails is asked again no sooner than a delay that doubles from
5 s to 60 s, or 5 min after three refusals in 30 s. The namespace's
`payload_encryption` then shows whether its key admits new runs, the
provider's code, and since when.

With it on, an engine's own activity whose error carries no run's key has
that error withheld from the cluster's history: its type and reason code stay,
and its text is in the engine's log (`an activity failed; its error is
withheld from the cluster`). Read the engine's log, not the cluster's history,
for why such an activity failed. That line is written to the engine's
standard error only, in its configured format and level, and never to a
telemetry exporter. It is the error in full, which may quote an encrypted
run's data: a log shipper that reads the engine's standard error ships it
too.

With it on, the boot also quotes a lower flat-stage bound for the task ceiling
and warns above the size measured encrypted
([DEPLOY.md](./DEPLOY.md), §5 "Task ceiling and the flat-stage bound").

Payload encryption keeps a namespace's run data out of the execution
cluster: a holder of the cluster's read access, or of its database, sees
ciphertext where a run's data was. Each namespace selects a key; each run
tree gets a key of its own, derived from it and wrapped in the run's memo
under the engines' own payload key. Nothing of a run waits for a key
provider after the run is accepted.

It is not a boundary against whoever administers the deployment: the
engines' payload key is the deployment's own secret, like its signing key
and its bucket, and an engine decrypts what it reads.

### When a run is accepted

A submit, a run started again, a trigger and an event source's message all
decide a run's sealing in the same place, before anything is minted:

- Every engine process that could take the run's workflow tasks or its event
  publishes must have payload encryption on and hold an engines' key this
  engine holds. The run's key is wrapped under the first of this engine's
  keys that all of them hold. Otherwise the submit is refused
  `ENGINES_NO_PAYLOAD_ENCRYPTION`, which names no process: the engine's log
  does. An engine advertises `payload-encryption` and one
  `payload-key-<id>` per key file on the engines' presence.
- Every uncordoned Orker of every pool the run, or a run it composes, runs a
  container on must say it can run a task of an encrypted run
  (`payload_encryption_supported`): it gets the run's key from an engine.
  Otherwise the submit is refused `POOL_NO_PAYLOAD_ENCRYPTION`, naming the
  Orker and its build.
- The engine then has the namespace's data key, which is where the provider
  is asked. A provider that cannot be asked refuses the submit
  `PAYLOAD_KEY_UNAVAILABLE` (`unavailable`); one that says no refuses it
  `PAYLOAD_KEY_REFUSED`.
- The run is started with its four start arguments sealed for its own id,
  its memo carrying its key wrapped, and, where the cluster indexes it,
  `OrkflowPayloadEngineKey` naming the engines' key. A sealed run is never
  started in plaintext: a schedule's fire of an encrypting namespace is
  refused until a fire can hand its run's start on sealed.

A stored data key is opened only as its namespace's own: the record must
name the namespace's current id and the provider, principal and key it
selects now, and that key must still be allowed.

## How an Orker gets a run's key

An Orker asks the engine for the key of a run whose task it holds
(`AttemptService.GetPayloadKey`, with the namespace and the run's id). The
engine answers only:

1. in `auth.mode: enforce`, to a credential that names one Orker;
2. while the cluster shows that Orker holding a started attempt of the open
   run, otherwise `ATTEMPT_NOT_HELD`;
3. for a run whose memo carries a key the engine can open and whose own
   start is sealed for it, otherwise `PAYLOAD_KEY_NOT_ADMITTED`;
4. for a run whose start names an admission on record and is the run that
   admission was written for, otherwise `PAYLOAD_KEY_NOT_ADMITTED`; a
   missing start record is never written from a request for a key;
5. to a caller with `payload.key.use` at the pool the admission gives the
   task it holds, never at the channel the attempt is seen on, otherwise a
   permission denial.

A fact that could not be read is `PAYLOAD_KEY_UNAVAILABLE`: ask again. No
key provider is asked. A permission denial at step 5 writes one
`payload.key.refused` audit record, under the run's namespace; a refusal
before the caller's permission is known tells it the reason only and is
logged, as the mint's are. Every request spends from the caller's own
bounds, granted or refused. The key appears in no log, audit record or
error. An Orker asks again inside two minutes only while the answer may
change (the engine could not answer, `ATTEMPT_NOT_HELD`,
`PAYLOAD_KEY_UNAVAILABLE`); every other refusal fails the attempt
`PAYLOAD_KEY_NOT_ADMITTED` at once, not retried. The answer says how long the Orker may keep the key after its last
attempt in the run's tree ends (an hour).

## What is encrypted, and what stays plaintext

| In the cluster | For a run of a namespace that encrypts |
|---|---|
| the run's start (definition, input, plan), activity inputs and results, local-activity results, a child run's start and result, the carry from one history to the next, signals (an approval's values, a reason), heartbeat details | encrypted |
| a failure's message, stack trace, causes and details | encrypted |
| a failure's type, whether it may be retried, and its reason code | plaintext: the cluster matches retry policies against them |
| memos and search attributes: names, ids, versions, states, times | plaintext: every list and count is answered from them |
| a concurrency limit's rendered key, its template and its gate's id | plaintext: do not render a secret or personal data into a key |
| run, workflow, activity and timer ids, pool names | plaintext |
| sizes, counts and times | visible |

Encryption adds at most 512 bytes to one payload. Every size bound
(the 256 KiB payload bound, the 128 KiB chunk bound, the 4096-byte inline
`values.json`) is measured before encryption.

**What leaves OrkStack stays plaintext.** A webhook delivery of an
encrypted run holds the run, with its input, its output and its origin, in
plaintext, signed with the webhook's secret: a namespace that encrypts its
runs and subscribes a webhook sends those runs' data to the receiver by its
own choice. Object storage is not covered either: artifacts, logs,
snapshots and the run archive are stored as they always were.

A secret in `values.json` still fails the attempt
(`VALUES_CONTAIN_SECRET`): encryption covers the cluster, and that value
would still be in the bucket and in every API read.

## Reading an encrypted run

The API, the UI and `orkctl` read an encrypted run through an engine, which
opens it under the run's own key and answers under the caller's
permissions: nothing in a client changes. A payload sealed for another run,
copied into this run's history, is never opened through it.

A run whose start is not sealed for its own id (one put into the cluster by
something other than OrkStack) ends at once, `RUN_START_UNREADABLE`, and
nothing of it is read ([REASONS.md](./REASONS.md)).

## The archive of a run that does not open

A finished run is always archived, never left for the cluster to delete
because something of it does not open. This holds for every run today
([STORAGE.md](./STORAGE.md), the archive's gap lines):

| The archive sweep meets | It writes |
|---|---|
| events that do not open under the run's key | the archive now: every event that opened, its newest record from the bucket, and one gap line for the events that did not, reason `PAYLOAD_UNREADABLE` |
| a run whose key no engine holds | nothing yet, since another engine may hold the key: the run is counted at risk with this cause, and the sweep logs it. At the run's final pass, two cleanup intervals before the cluster deletes it, it writes the archive from what is plaintext (who the run is, from its memo; its newest record, from the bucket) with one gap line, reason `PAYLOAD_KEY_UNAVAILABLE` |
| a run whose start does not open (`RUN_START_UNREADABLE`) | the archive now, from what is plaintext: its one event and its record, or, for a run that carried on into a new history, its newest record and one gap line, reason `RUN_START_UNREADABLE` |

An evidence bundle of such a run names each gap, as for any gap
([RUN_EVIDENCE.md](./RUN_EVIDENCE.md)).

## What is still to come

Before payload encryption is ready to turn on: a schedule's fire that
starts its run encrypted; signals sealed by the API; whether a live run's key
can be had, shown on the run; the cluster codec endpoint; the namespace page's key panel; a webhook subscription's
acknowledgement that it receives encrypted runs' data in plaintext; and the
task ceiling measured with encryption on, which a deployment that encrypts
runs above the reduced-ceiling size will be told it runs unmeasured until.
