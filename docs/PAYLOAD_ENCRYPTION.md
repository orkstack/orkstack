# Payload encryption

Payload encryption is enabled by default
([DEPLOY.md](./DEPLOY.md#1-configuration)) and encrypts nothing on its own:
a run is encrypted only in a namespace that selects a key the deployment
allows. Until everything it rests on is configured, the engine boots as one
with encryption turned off and says why: in its boot log, in `orkctl admin
info` and on the Admin page. So an upgrade changes no deployment. "What is
still to come" lists what it does not cover yet.

## Turning it on

- `payload_encryption.engine_key_files`: absolute paths of files of 32
  random bytes each, the engines' payload keys, the same on every engine,
  readable by their owner only (0400 or 0600): the boot refuses one that
  others may read.
  A key's id is the first 16 hex digits of its SHA-256. Every key opens
  what it wrapped; never remove a file while a run wrapped under it is
  open.
- `payload_encryption.enabled`, `true` by default; `false` turns it off.
  It is in force only with a key file, `ORK_BUILD_ID` (release versioning, so
  an encrypted run never reaches a build that cannot read it), and
  `auth.mode: enforce` and `identity.issuer` (the engine logs in to a
  namespace's key provider as an identity it issues). Without one of them the
  engine boots, starts no run encrypted and lets no namespace select a key
  (a run of a namespace that selects one is refused `PAYLOAD_ENCRYPTION_OFF`,
  never started in plaintext), and reports encryption unavailable, naming the
  setting that is missing. It still holds the key files it was given, so a
  run already encrypted stays readable. With all of them and no
  `payload_encryption.allowed_keys`, it says no namespace may select a key.
  The report, in the boot log's warning, `orkctl admin info` and the Admin
  page, begins with a reason a script can match:
  `PAYLOAD_ENCRYPTION_DISABLED`, `PAYLOAD_ENCRYPTION_NO_ENGINE_KEY`,
  `PAYLOAD_ENCRYPTION_NO_BUILD_ID`, `PAYLOAD_ENCRYPTION_AUTH_NOT_ENFORCED`,
  `PAYLOAD_ENCRYPTION_NO_ISSUER` or `PAYLOAD_ENCRYPTION_NO_KEY_ALLOWED`
  ([REASONS.md](./REASONS.md#payload-encryption-unavailable)).

The local stack (`make up`) and the quickstart (`compose.yaml`) turn it on,
and allow two development keys: one in Moto's KMS, as the provider `aws`
(Moto checks no role, so it shows the mechanism and protects nothing), and
the key `transit/orkstack-dev` in the development Vault's Transit engine, as
the provider `vault`.
[examples/encrypted_run.ork.yaml](../examples/encrypted_run.ork.yaml)
runs an encrypted run there, in the namespace
[examples/automation/encrypted.ork.yaml](../examples/automation/encrypted.ork.yaml)
declares with the KMS key, or in the one
[examples/automation/encrypted_vault.ork.yaml](../examples/automation/encrypted_vault.ork.yaml)
declares with the Transit key.

A namespace selects its key in its identity policy
(`Namespace.identity.payload_encryption`: a `provider` of type `aws` or
`vault`, the `principal` the engine acts as there, and the `key`). Only a key
the deployment's `payload_encryption.allowed_keys` lists can be selected: each
entry is a provider, a principal pattern and a key pattern, separated by
spaces, with `*` as the one wildcard, which never crosses `/`. Empty allows
none. Clearing the key is always allowed. Once a key is selected, every new
run of the namespace is started encrypted ("When a run is accepted"), a
schedule's fire included; runs already accepted keep running as they started.
A schedule
created in such a namespace is saved encrypted under a key of its own, made
from the namespace's data key for the schedule's id, so its stored input is
never in plaintext; an update keeps it so, and a save whose describe after it
does not show the schedule encrypted fails `SCHEDULE_WRITE_NOT_CONFIRMED` (a
create's schedule is then removed). An update of a schedule saved in
plaintext is refused once its namespace selects a key, and a create that
raced the key's selection is removed and refused, both
`SCHEDULE_NOT_ENCRYPTED`; one whose namespace's key could not be read to
check it is removed too, and the create is refused as unavailable. A
namespace that holds schedules saved in plaintext cannot select a key
(`SCHEDULE_NOT_ENCRYPTED`): the refusal names them (up to ten), and they are
deleted first. Nor can it select one while an engine process that could take
its runs cannot read encrypted payloads, or shares no engines' key with the
others (`ENGINES_NO_PAYLOAD_ENCRYPTION`): every run it started would be
refused. After an upgrade, select a key once the release before has finished
its runs.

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
provider's code, and since when. The namespace's page shows the same in its
**Payload key** panel, with the current data key and its age and the webhook
subscriptions sent none of its runs ([WEBHOOKS.md](./WEBHOOKS.md)); an admin
selects or clears the key there, in an update that changes nothing else of
the namespace, and the panel shows a refusal in the server's words.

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
  started in plaintext: a schedule's fire is prepared by an engine, which
  seals the run's start and hands it on; the fire starts the run with it as
  it is and never holds the run's key, and a start it cannot use is its own
  refusal. The fire's memo then holds fixed words, never the run's limit key
  or failure.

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
| who asked for a cancel (its principal, and whether it was verified) | plaintext: the cluster records a cancel's reason as text |
| run, workflow, activity and timer ids, pool names | plaintext |
| sizes, counts and times | visible |

**What the API sends a running run is encrypted too.** An approval or a
rejection, with its values and reason, and a pause or unpause request, with
its reason, are encrypted under the run's key before they reach the cluster,
as what a run sends its own child runs is. An engine that cannot have the
run's key now (it lacks the engines' key the run's memo names, or the cluster
does not answer) sends nothing and answers `UNAVAILABLE`; another engine, or
the same one later, may send it. Nothing reaches an encrypted run in
plaintext.

Encryption adds at most 512 bytes to one payload. Every size bound
(the 256 KiB payload bound, the 128 KiB chunk bound, the 4096-byte inline
`values.json`) is measured before encryption.

**Webhooks send an encrypted run only where that was accepted.** A webhook
delivery holds the run, with its input, its output and its origin, in
plaintext, so an encrypted run is delivered only to a subscription that
acknowledged that, for its URL and scope (`--acknowledge-plaintext-runs`);
every other one withheld is counted
([WEBHOOKS.md](WEBHOOKS.md), "A run whose data is encrypted"). **Object
storage is not covered:** artifacts, logs, snapshots and the run archive are
stored as they always were.

A secret in `values.json` still fails the attempt
(`VALUES_CONTAIN_SECRET`): encryption covers the cluster, and that value
would still be in the bucket and in every API read.

## Reading an encrypted run

The API, the UI and `orkctl` read an encrypted run through an engine, which
opens it under the run's own key and answers under the caller's
permissions: nothing in a client changes. A payload sealed for another run,
copied into this run's history, is never opened through it.

A force-canceled encrypted run's ending is announced as any run's is: its
`RUN_CANCELED` event reaches the stream, the archive and the webhooks. The
force cancel never holds it in plaintext: the engine encrypts the event under
the run's own key, and the engine that publishes it opens it with that key.
When the run's key cannot be opened at all (the run holds none, or what it
holds does not open), the force cancel ends with the cause
`run_key_unavailable` and announces nothing ([REASONS.md](./REASONS.md)). An
engine that lacks the engines' key the run's key is wrapped for asks again,
so an engine that has it can announce the ending; if none does within the
force cancel's attempts, it ends with `event_unpublished`.

A run whose start is not sealed for its own id (one put into the cluster by
something other than OrkStack) ends at once, `RUN_START_UNREADABLE`, and
nothing of it is read ([REASONS.md](./REASONS.md)).

A run says whether it is encrypted (`Run.payload_encrypted`) and, on
`GetRun`, whether the engine that answered can have its key
(`payload_key_state`): `ADMITS` when it opened the run, since that engine first
had the key (`payload_key_since`); `REFUSED`, with
`RUN_START_UNREADABLE`, for a run whose start does not open; and
`NOT_ANSWERING`, with `PAYLOAD_KEY_UNAVAILABLE` or
`PAYLOAD_ENGINE_KEY_MISSING`, when this engine could not have the key now.
Such a run is shown as its listing (its name, status, origin and times),
never as nothing; another replica, or a later read, may have the key.

## The archive of a run that does not open

A finished run is always archived, never left for the cluster to delete
because something of it does not open. This holds for every run today
([STORAGE.md](./STORAGE.md), the archive's gap lines):

| The archive sweep meets | It writes |
|---|---|
| events that do not open under the run's key | the archive now: every event that opened, its newest record from the bucket, and one gap line for the events that did not, reason `PAYLOAD_UNREADABLE` |
| a run whose key no engine holds | nothing yet, since another engine may hold the key: the run is counted at risk with this cause, reported on `ork.archive.sweep.key_unavailable`, and the sweep logs it. At the run's final pass, at least two cleanup intervals before the cluster deletes it, it writes the archive from what is plaintext (who the run is, from its memo; its newest record, from the bucket) with one gap line, reason `PAYLOAD_KEY_UNAVAILABLE`, and counts it as `archived_without_key`, alerting `ArchivedWithoutKey`; restoring the engines' payload key file to every engine lets runs still open be archived whole |
| a run whose start does not open (`RUN_START_UNREADABLE`) | the archive now, from what is plaintext: its one event and its record, or, for a run that carried on into a new history, its newest record and one gap line, reason `RUN_START_UNREADABLE` |

An evidence bundle of such a run names each gap, as for any gap
([RUN_EVIDENCE.md](./RUN_EVIDENCE.md)).

## Administering a namespace's payload keys

`orkctl admin payload-keys` lists, rotates and re-wraps a namespace's data
keys. Each command needs `payload.keys.manage` on the namespace
([ACCESS.md](./ACCESS.md)), and each that changes anything is in the audit
trail (`payload.key.rotate`, `payload.key.rewrap`).

```text
orkctl admin payload-keys list NAMESPACE
orkctl admin payload-keys rotate NAMESPACE
orkctl admin payload-keys rewrap NAMESPACE
orkctl admin payload-keys rewrap-schedules NAMESPACE
```

**List.** `list` shows each data key the namespace has stored: its id, when it
was made, the provider, principal and key that wrap it now, whether that is the
key the namespace selects, which engine made it and when it was last re-wrapped.
It never shows a key's bytes. Beneath it, for each key of the engines
(`payload_encryption.engine_key_files`), it counts the open runs sealed under
it, from the cluster's index. A count the cluster cannot give says why (it does
not index runs by their payload key, or it did not answer) and is never a zero.
The schedules' count reads "no schedule holds a key yet". `list` also shows when
the namespace was last rotated.

**Rotate.** `rotate` makes the namespace's next run use a new data key. It
records a time for the namespace in the bucket (`rotate-after.json`,
[STORAGE.md](./STORAGE.md)); every engine drops the data key it holds for the
namespace if it made it before that time, and the next run it admits makes and
stores a new one. The engine that took the call does so at once; the others read
the time again at most every 10 seconds, so **a rotation takes effect on every
engine within 10 seconds** (the bound is a constant, never more than 30). A
run that is already sealed keeps its key. Rotating again moves the time later,
never earlier. During a store outage an engine keeps the last time it read (and logs the
failure), so a rotation reaches it only once the store answers; with none read
yet it treats the namespace as not rotated. A time that was answered and is not
one fails closed: new runs of the namespace are refused until it is mended.
A namespace that holds 9000 stored data keys or more is not rotated until its
keys are re-wrapped and the old ones pruned: a list holds at most 10000.
Only the data key changes: the namespace's key at its provider is changed by
selecting another one in its identity policy, after which `rewrap` moves the
data keys under it.

**Rewrap.** `rewrap` wraps every stored data key of the namespace under the key
the namespace selects now, so the key it used before can leave
`payload_encryption.allowed_keys`. A data key keeps its id, so no run needs
anything: a run's key is wrapped by the data key, which does not change. To
move off a key:

1. select the new key for the namespace, with both keys allowed;
2. run `rewrap` until `remaining` is empty;
3. only then remove the old key from `payload_encryption.allowed_keys`.

**Rewrap before you remove the old key from `allowed_keys`.** A rewrap opens
each data key as the namespace's own identity at the key that wraps it, so that
key must still be allowed: a data key under a key that is no longer listed is
reported `KeyNotAllowed` and stays where it is. A data key already under the
selected key is counted as current and left alone, so a rewrap is safe to repeat.
One that cannot move is listed with a reason: `KeyNotAllowed`; the provider's own
refusal code; `UNAVAILABLE` when the provider or the store did not answer;
`CAS_CONFLICT` when another change to the record won twice; `RecordMismatch`
for a record made for another namespace of the same name; `ProviderNotDeclared`.
The others still move. An answer lists at most 1000 of the keys that remain and
counts them all (`remaining_total`); `orkctl` prints "and N more" past that. Each new wrap is opened again and compared with the
data key before it is written, and one that does not match is reported
`IncompleteAnswer` and not written. The plaintext key is held in memory only
for the wrap. A rewrap that stops partway (its target left `allowed_keys`, the
store stopped answering) says how many it moved before it stopped, and is safe
to repeat. `orkctl admin payload-keys rewrap` prints its report and then exits
non-zero while any key remains under another key, in `--json` too, so a script
does not go on to remove the old key.

**Rewrap schedules.** `rewrap-schedules` is not available yet: no schedule holds
a key until schedules are sealed, so it is refused with "no schedule holds a key
yet".

## What is still to come

Not yet covered: the re-wrap of schedules' keys
(`orkctl admin payload-keys rewrap-schedules`); the cluster codec endpoint; and the
task ceiling measured with encryption on, which a deployment that encrypts
runs above the reduced-ceiling size will be told it runs unmeasured until.
