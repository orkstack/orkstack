# OrkStack Orkflow DSL (apiVersion: orkstack/v1)

An orkflow is a YAML document compiled into the `orkstack.v1.Orkflow` proto and
stored in the `ork` engine with `orkctl orkflow create`.

## Top-level fields

Each top-level key is written out as a plain string. A merge key (`<<`), an
alias used as a key, and an anchored or tagged key are refused at validate and
create, naming the key, so every reader of the document, OrkStack's access
check among them, reads the same keys ([ACCESS.md](ACCESS.md#how-a-request-is-decided)).

| field         | required | description                                            |
|---------------|----------|--------------------------------------------------------|
| `apiVersion`  | yes      | The document format's version: exactly `orkstack/v1` (see "The document header"). |
| `kind`        | yes      | Exactly `Orkflow`; an automation document says `Automation`. |
| `namespace`   | no       | Namespace, names joined by `.` (`team_a.prod`); absent means the built-in `default`. |
| `name`        | yes      | Slug identifier, unique within its namespace.           |
| `version`     | no       | Author-pinned version; absent, the first create assigns one. |
| `description` | no       | Human description.                                     |
| `labels`      | no       | Free-form `map[string]string` for organization and filtering (see "Labels"). |
| `inputs`      | no       | Declared input parameters (see below).                 |
| `outputs`     | no       | Declared return contract: name to template (see below). |
| `pins`        | no       | Declared task pins (see below).                        |
| `shared_with` | no       | Other namespaces' Orkflows that may compose this one (see "Sharing across namespaces"). |
| `timeout`     | no       | optional: a Go duration, 10s to 8760h, bounding the whole run (see "Run timeout"). |
| `concurrency` | no       | optional: how many runs share one key's slots at once; the rest wait in line (see "Concurrency limits"). |
| `tasks`       | yes      | List of task nodes forming a DAG.                      |

`orkctl orkflow create` and `orkctl automation apply` each read a file's `kind:`
and refuse the other's kind: `Orkflow` is this document, `Automation`
an **automation document** — one file per namespace declaring its settings,
schedules, triggers and webhooks by name
([`docs/AUTOMATION.md`](AUTOMATION.md)). A file with no `kind` is refused.

### The document header

```yaml
# An Orkflow may open with comments; the header follows them.
apiVersion: orkstack/v1
kind: Orkflow
name: deploy
version: "1.4.0"
```

Every Orkflow begins with these two keys. `apiVersion` is the version of the
document format — which keys exist and what they mean — and `orkstack/v1` is
the only one; `version` is this Orkflow's own version, which its author pins or
the source derives. `kind` says what the document is: `Orkflow`,
`Automation` for an [automation document](AUTOMATION.md), or
`ActivityInterface` for an image's [activity
interface](ACTIVITY_IMAGES.md#declaring-the-interface), which is packed into
the image rather than created or applied; all use the same `apiVersion`.
`orkctl orkflow create` and `orkctl automation apply` each read `kind` to decide
what a file is, and refuse a file with none.

A document without the header is refused at validate, create and plan
(`INVALID_ARGUMENT`, on `apiVersion`), naming the two lines to add. Another
`apiVersion` is refused naming `orkstack/v1`; another `kind` is refused naming
the kinds there are, and `kind: Automation` or `kind: ActivityInterface` says
where that document goes.

Write the two lines as the document's first YAML lines. Comments may stand
above or below them; the compiler accepts the two keys anywhere at the top
level, quoted or not.

The header is part of the source. The check that decides whether a create
repeats a stored version, and whether an unpinned document already has one, covers
it, so moving or reformatting it is an edit like any other: an unpinned document
gets a new version, and a pinned one is refused as a rewrite.

### What an Orkflow does not declare

An Orkflow has no `schedule:`, `trigger:` or `webhook:` key. It says **what
runs**; its namespace says **when it starts and who hears about it** — with
`orkctl schedule`, `orkctl trigger` and `orkctl webhook`, or declaratively in
the namespace's [automation document](AUTOMATION.md). Four reasons:

- **A version is immutable; they are not.** A version is never rewritten, and
  its definition digest is what a run pins. A schedule is paused, resumed,
  fired by hand, backfilled and re-timed; a trigger is renamed and re-pinned; a
  webhook is re-pointed and re-scoped — each in place — and a schedule or a
  trigger may follow the `current` version rather than name one. Declared in
  the definition, each of those changes would be a new version, and promoting
  or rolling back a version would create or remove the schedules and triggers
  that came with it.
- **Credentials do not belong in a definition.** A trigger's token is shown
  once and stored only as a salted hash; a webhook's signing secret is shown
  once and kept only to sign deliveries; replacing either means deleting and
  re-creating the object. A definition is the opposite: immutable, and shown to
  every reader of its namespace — `orkctl orkflow get`, the diff, the version
  page, a run's evidence bundle.
- **One Orkflow, many bindings.** Several schedules may start one Orkflow with
  different inputs, several callers may each hold a trigger of their own, and a
  webhook may listen to one task, one Orkflow, a namespace or the whole
  deployment — none of it an edit to the Orkflow.
- **One file, many environments.** The same document is created in staging and
  in production, and each namespace's automation document binds it its own
  way; the file stays one file.

### Editor support

The authored documents have JSON Schemas, generated from the parsers' own key
tables (`go run ./internal/schemas/cmd/genschemas`) and checked in under
[`docs/schemas/`](schemas/):

- [`orkflow.v1.json`](schemas/orkflow.v1.json) — `kind: Orkflow`;
- [`automation.v1.json`](schemas/automation.v1.json) — `kind: Automation`;
- [`activityinterface.v1.json`](schemas/activityinterface.v1.json) —
  `kind: ActivityInterface` (`docs/ACTIVITY_IMAGES.md`, "Declaring the
  interface");
- [`eventsource.v1.json`](schemas/eventsource.v1.json) — `kind: EventSource`
  (`docs/EVENT_SOURCES.md`, the file `orkctl event-source create -f`
  reads);
- [`serviceinterface.v1.json`](schemas/serviceinterface.v1.json) —
  `kind: ServiceInterface`, a service image's interface (`service.ork.yaml`
  beside its Dockerfile), which `orkctl activity interface pack` packs into
  its `org.orkstack.service.interface` label;
- [`access.v1.json`](schemas/access.v1.json) — `kind: Access`, the
  deployment's access document (`docs/ACCESS.md`, "The access document as
  YAML");
- [`orkstack.v1.json`](schemas/orkstack.v1.json) — any of them: it selects the
  kind's schema by `apiVersion` and `kind`.

An editor with a YAML language server (VS Code's YAML extension, for one)
uses them through a modeline among the leading comments — the extension reads
every comment — with the path relative to the file in this repository:

```yaml
# yaml-language-server: $schema=../docs/schemas/orkflow.v1.json
```

or through a mapping in VS Code's `settings.json`, where the dispatcher covers
every kind behind one extension:

```json
"yaml.schemas": {"<path or URL of orkstack.v1.json>": ["*.ork.yaml", "*.ork.yml"]}
```

A first-party image's `with:` keys complete from its interface (its
`images/activity-<name>/interface.ork.yaml`, the source of its label), and
each key's hover is this reference's text. The schema checks a document's
shape — its keys, their types, the words a key takes, the required keys and
the task kinds. What it cannot express is `orkctl orkflow validate`'s: a
`needs:` cycle or an unknown task, templates that read an undeclared input or
a task outside the needs closure, the ancestry bound, the deployment's task
ceiling, an image's interface beyond the builtin catalog, the strict
YAML-to-JSON rules (an editor reads `yes` and `'yes'` as one string), pools,
secrets and image policy.

A key the compiler reads as text takes a number or a boolean too (`cpu: 2`,
`PORT: 8080`): it compiles to the text as written. The schema is deliberately
stricter in four places, each a misspelling or a defect more often than a
choice:

| Class | The schema refuses | The compiler |
|---|---|---|
| V | a `version:` that is a number or a boolean | reads its text (`version: 1.10` is `"1.10"`); write it quoted |
| N | a key written with no value (`env: ~`) | reads the key as not written |
| B | a YAML 1.1 word for a boolean key (`run_as_orker_user: yes`) | reads it as `true` |
| D | an `inputs:` declaration key it does not know | ignores the key |

Both refuse an input `type` that is not one of the words "Inputs" lists,
naming its path. Both refuse a number with a fraction for an integer key, such as
`timeout_seconds: 1.5`, naming its line.

A first-party `with:` value of an undeclared type is an error in the editor
and a warning at validate.

The UI's YAML editor — the Create Orkflow page, an Orkflow's Edit tab and
Admin → Automation — uses the same Orkflow and Automation schemas, which the
generator also writes to `ui/src/lib/schemas/` (the UI is built from `ui/`
alone; `TestSchemas_AreGenerated` refuses a stale copy and
`ui/test/yamlSchemaSource.test.ts` one that differs from `docs/schemas/`), and
whose validators `cd ui && bun run gen:validators` compiles ahead of time, so
the page runs no eval (`TestSchemas_ValidatorsAreCurrent` and
`ui/test/yamlValidators.test.ts` refuse stale ones). It
underlines a schema finding on its line as the document is typed, and asks the
engine (`ValidateOrkflow`, or a plan for an automation document) once typing
pauses, for everything the schema cannot express — the strict YAML-to-JSON
rules among them; the editor does not decide those itself. Only the engine's
answer says a document has no problems; once the engine has found none, the
schema's stricter findings above are shown as warnings. On the Create Orkflow
page and the Edit tab, a panel beside the editor shows the activity of the
task the cursor is in, read from its image's declared interface and
descriptions (`docs/ACTIVITY_IMAGES.md`, "Describing the activity"): its op,
the keys that op takes and which of them the task sets, and the values it
returns.

The docs site will serve the schemas at `/schemas/orkflow/v1.json`,
`/schemas/automation/v1.json`, `/schemas/activityinterface/v1.json`,
`/schemas/eventsource/v1.json`, `/schemas/serviceinterface/v1.json`,
`/schemas/access/v1.json` and `/schemas/orkstack/v1.json`; until it does, point at the files in a checkout.

### `namespace`

A namespace is a scope: an orkflow name is unique *within* one, so two
namespaces may each hold a `deploy` and never see each other's. The one way
across is composition of an Orkflow whose own definition shares it (see
"Sharing across namespaces"). Definitions and
runs are stored and indexed under it, and every read is scoped by it —
`orkctl orkflow list`, `orkctl orkflow get`, `orkctl run list` and run
submission all answer for one namespace and never for another's documents.

A run id is scoped the same way, and this is worth stating because an id looks
like an address that stands on its own. It does not: `orkctl run get`,
`orkctl run watch` and `orkctl run cancel` all address a run *inside* the
namespace the command acts in, and a run of another one is not found even when
its id is known. An id is not a secret — submit prints it, tickets quote it,
CI transcripts echo it — and cancel is a write, so holding one is not
authority over somebody else's tenant.

There are two ways to say which, and they must agree:

```bash
orkctl orkflow create payments.ork.yaml        # the document's own `namespace:`
orkctl orkflow create portable.ork.yaml -n payments  # a document that names none
```

A document that names `payments` is refused when the Orkflow is created with `-n staging`: one of
the two is a mistake, and guessing which would store the definition where its
author will not look for it.

The namespace a command acts in is, most specific first: `--namespace`/`-n`,
then `ORK_NAMESPACE`, then the one saved by `orkctl namespace use`, then
`default`. Namespaces themselves are managed with
`orkctl namespace create|list|get|update|delete|use`; a namespace also carries
a `default_pool` and an `allowed_pools` list, which decide and bound where its
tasks run (see `pool` below). They are set with
`orkctl namespace create|update NS --default-pool POOL --allow-pool POOL`
(`--allow-pool` repeats; none means unrestricted).

### `version`

A version is a name for one document, and it is **immutable**: creating an edited file
adds a version and never rewrites one, because a run pinned to a version reads
its definition long after it was created.

```bash
orkctl orkflow create deploy.ork.yaml     # unchanged file: no new version, nothing written
orkctl orkflow create deploy.ork.yaml     # edited file:    a new version
```

`version:` is optional. When a document pins none, its first create assigns one:
a UUIDv7 in lowercase base32, 26 characters such as
`01h455vb4pex5vsknk084sn02q`. So editing and creating produces a new version without anybody inventing a number,
and creating an unchanged file again lands on the version it already has and writes
nothing, from any replica, because the version is found by a hash of the document
and the images it resolved to. Two creates of one new file at the same moment end
on one version. A version names the document a reader opens, comments and header
included — a comment-only edit, or a moved header, is a new version, because what
is stored changed. A version an earlier release stored as a sha256 hash stays
valid: creating its file again still writes nothing, and an edit lands a new version
beside it.

Validating or planning a file stores nothing, so it reports the version the file
already has, and none when the file was never created: `orkctl orkflow validate`
prints `new version, assigned when created`, and `version` and
`definition_digest` are empty in its JSON and in `run plan --file --json`. A
container needs both, so `orkctl task run -f` of such a file runs under the
document's content hash and the digest that covers it, and stores nothing.

`docs/STORAGE.md`, "Invariants the layout carries", names the three cases where
the same content can hold two versions.

Pinning one takes that decision back: the number is yours, and creating a
**changed** document under a version that is already stored is refused
(`already_exists`), because a run pinned to it is still reading those bytes.
The fix is a new version rather than a force — bump `version:`, or drop it and
let the create assign one.

### Which version runs

Each orkflow has one movable pointer, its **current** version. A run that names
no version executes it:

```bash
orkctl orkflow versions deploy          # every version, newest first, CURRENT marked
orkctl orkflow promote deploy 1.4.0     # move the pointer
orkctl orkflow promote deploy 1.3.0     # roll back: the same command
orkctl orkflow diff deploy 1.3.0 1.4.0  # what changed between two versions
orkctl orkflow compat deploy 1.4.0      # what promoting 1.4.0 breaks (inputs: and outputs:)
orkctl orkflow callers deploy           # what starts or composes deploy, and what it pins
orkctl orkflow edit deploy              # $EDITOR round trip, created as a new version
orkctl orkflow edit deploy --version 1.3.0   # start from an older version
orkctl orkflow edit deploy --editor "code --wait"   # instead of $ORK_EDITOR, $VISUAL, $EDITOR
```

Until somebody promotes, an orkflow runs its **most recently created** version.
Promoting to a version that was never created is refused, so a pointer
never names a version that is not there.

A promotion decides what STARTS, never what is already running: a run in flight
carries its own resolved definition and finishes on the version it began with,
whichever way the pointer moves under it. `--version` on `orkctl run submit`
pins one run explicitly and ignores the pointer.

Two questions are reported separately, because they are two questions: the
**current** version is what runs, and the **newest created** version — the
head — is where the edit lineage tips. `orkctl orkflow edit` starts from the
head by default; `--version` starts from any stored version instead.

Editing an old version is not a mistake to be prevented: it is how you fork
forward from it. The result is created as a NEW version and becomes the newest
created one — a stored version is never rewritten — and the **current** pointer
does not move, so what runs is unchanged until you promote. That is the whole
of it: creating is authoring, promoting is releasing.

Whichever version you start from, the create carries the head your editor saw.
If somebody creates while your editor is open, the create is refused
(`failed_precondition`, naming the head that was fetched and the head that
replaced it) instead of landing beside a version nobody looked at, and your
edit is kept in a file the refusal names. Re-read, diff, create again.

#### Promoting compares declared interfaces

`diff` answers "what text changed"; promoting asks a narrower question first:
**what will this break?** An orkflow's *declared interface* is its `inputs:`
(with `type`, `required` and `default`) and its `outputs:` (by name) — nothing
else. Tasks, images, `with:`, pools, pins, retries, timeouts, conditions and
output *templates* are implementation: an orkflow that rewrites every task but
keeps its inputs and outputs is **compatible**.

`orkctl orkflow promote` compares the target with the version that runs now
and gives every declared input and output a finding:

| Change | Verdict |
|---|---|
| input added, required with no default | breaking |
| input added, optional (or defaulted) | compatible |
| input removed | breaking |
| input retyped, or typed where it was untyped | breaking |
| input's type dropped | compatible |
| input now required (with no default) | breaking |
| input no longer required | compatible |
| input gains a default, or its default changes | compatible |
| input loses its default (and is not now required) | breaking |
| output removed (a rename is a removal and an addition) | breaking |
| output added, or unchanged | compatible |
| neither version declares `outputs:`, or only the newer one does | unknown |

An orkflow with no `outputs:` declares no return contract — a run's output is
then the values of the tasks no other task needs, an accident of graph shape — so its output side
is **unknown**, never compatible. A version string is a name: `3.0.0` gets no
pass for being a major bump; the declarations decide.

A **breaking** promotion is refused (`failed_precondition`, naming each
breaking change) until you pass `--acknowledge-breaking`; **compatible** and
**unknown** promotions are never refused. Rolling back is the same command and
is gated alike: rolling back from a version that added an input removes it, so
an incident rollback across such a change needs the flag too. The pointer moves
only while it still names the version the comparison was made against: a
promotion that raced another one is refused rather than landed across a
comparison it never made.

**Creating is never refused** for a consumer's sake. A breaking version is
stored, with warnings at the exact fields (`inputs.region`, `outputs.url`) and
one at `version` saying what creating does; `orkctl orkflow validate` reports
the same warnings and still exits `0`. For an orkflow **nobody ever promoted**
creating *is* a release — it runs its newest created version — and the warning
says so: promote the version you want to keep running before creating.

`orkctl orkflow compat NAME [FROM] TO` prints the findings (two arguments
compare from the current version; it exits `0` whatever it finds — `--json`'s
`verdict` is what a CI job reads). `orkctl orkflow callers NAME
[--all-versions]` lists every composing orkflow version, trigger and schedule
in the namespace that references it, with the version each pins — or
`current`, for the triggers and schedules a promotion moves. A composing
orkflow always pins a version (`uses: orkflow:<name>@<version>`), so it meets a
breaking change only when its author bumps the pin, and rule 32 then refuses
that create on the exact field.

## Inputs

```yaml
inputs:
  url:
    type: string          # string | number | boolean | object | array | artifact
    default: "https://…"  # optional
    required: false       # optional, default false
```

An input of `type: artifact` is a file a composing task passes, read as
`{{ artifact "_inputs/<name>" }}`, never `.inputs.<name>` (see "Passing
artifacts to a child run"); every other input is a value.

Provided at submit time and referenced as `{{ .inputs.<name> }}`. An input is
**required** exactly when it says `required: true` and has no `default`; a
declaration with a default is never required. A composing task's `with:` check
(rule 32) and the promote gate ("Promoting compares declared interfaces") both
read it that way.

Submit fills every omitted input that has a `default` and checks its size,
nothing else: it does not refuse a missing required input or a value of
another type. The run input, the planned definition and the run's plan each
travel as one payload of the run's start, and each is bounded by the same
256 KiB as any payload (AGENTS.md §2.2). The planned definition is the stored
version with every task's pool resolved and without its YAML source: the
source is not what runs, and the stored version keeps it (`orkctl orkflow get`,
the run's evidence bundle), so the source's size never counts against a run.
An input over the bound is refused at
submit (and at a schedule's fire) as `INVALID_ARGUMENT` with
`INPUT_TOO_LARGE`; a definition or plan over it is refused as
`FAILED_PRECONDITION` naming its size. Nothing starts. The bound is on the
JSON the payload is sent as, so quotes and newlines count twice. Pass a
reference to large data — a URL or an object key — never the bytes.
A task whose template reads an input nobody supplied fails `RENDER_FAILED`
(`ContractViolation`) rather than running with an empty string.

The schema above is YAML, like the rest of this document — but the VALUES a
run is submitted with are JSON, never YAML, and stay JSON in the recorded
output too. The DSL declares shape; the submission carries data. A
`default:` — and every value under `with:` and `await.schema` — is YAML
converted to JSON by the strict mapping (`docs/JSON.md`, "Data written in an
authored document"): `yes`, `0755`, `1:30` or a date there is refused, naming
the path; quote it. See `docs/JSON.md` for why.

## Outputs

```yaml
outputs:
  digest: '{{ .tasks.sign.output.value }}'
  url: 'https://records.example/{{ .tasks.publish.output.value }}'
  channel: stable            # a value with no template action is a constant
```

`outputs:` is an Orkflow's declared **return contract**: a flat map from an
output name to a template. When a run's tasks have all finished, the engine
renders every template **once** and the rendered map **is** the run's output
(`Run.output`) — and it is exactly what an Orkflow composing this one receives
as its composed task's values (see "Composition"). Every value renders to a
string.

- A name is a template field name: `^[a-z][a-z0-9_]*$`, at most 128 bytes, so
  `.tasks.<task>.output.<name>` parses in the composing Orkflow.
- A template may read `.inputs.<declared>` and `.tasks.<id>.output…` of **any**
  task of the Orkflow — the outputs are rendered after every task is terminal,
  so no `needs:` closure applies — except a fan-out, whose items are files.
- The engine renders it, not an Orker, so the Orker's helpers (`artifact`,
  `env`, `sh`) are refused, `.tasks.<id>` may be followed only by `output`, and
  a `.tasks` index names its task with a string literal.
- A task that did not succeed contributes nothing, so a template that reads it
  fails the render. For a task that may be skipped, guard the read:
  `{{ with index .tasks "sign" }}{{ .output.value }}{{ end }}`.
- **A run whose outputs cannot be rendered fails** (`OUTPUTS_RENDER_FAILED`,
  `OUTPUTS_TOO_LARGE` over the deployment's values bound,
  `TEMPLATE_BUDGET_EXCEEDED` past the template limits, or
  `OUTPUTS_UNAVAILABLE` when an upstream value cannot be read): every task
  keeps the status it earned, and the run is `FAILED`, never `SUCCEEDED`
  without the interface it declares.
- **An artifact output** returns a file instead of a value:
  `model: {artifact: fit/model.bin}` names an artifact a task of the run
  records, or `_inputs/<name>` for one the run received. It is never
  rendered: the run's `Run.output_artifacts` lists it under the output's
  name, a reference to the same object, and an Orkflow composing this one
  receives it as its composed task's artifact (see "Passing artifacts to a
  child run"). A producer that recorded no such artifact fails the run
  `OUTPUTS_ARTIFACT_MISSING`. At most 16 outputs are artifacts (rule 57).

An Orkflow that declares no `outputs:` (absent and `{}` are one value) has no
return contract: its run's output is the inline values of the tasks no other
task needs, keyed by task id (a failure handler's `needs` do not count) — an
accident of graph shape that adding a task changes — and an
Orkflow composing it receives `{}`.

## Tasks

```yaml
tasks:
  - id: fetch             # unique within the Orkflow
    uses: http            # catalog activity name, full OCI image reference,
                          # or orkflow:<name>@<version> (see "Composition")
    needs:                # DAG edges list existing task ids; no cycles
      - prepare
    join: all_succeeded   # optional: none_failed, any_failed or all_done (see "Joins and failure handlers")
    condition: ""         # optional templated gate
    timeout_seconds: 300  # optional container wall-clock timeout; default 300
    retry:                # optional; absent means exactly one attempt
      maximum_attempts: 3
      initial_interval_seconds: 1
      backoff_coefficient: 2.0
      maximum_interval_seconds: 60
      max_interruptions: 3 # optional; 0 opts out of interruption re-runs
    pool: ""              # optional Orker pool; absent means the default pool
    pin: ""               # optional declared pin; absent means unpinned
    command:              # optional image ENTRYPOINT/CMD override; argv
      - curl
      - "--version"
    env:                  # workload environment only; no platform state
      MODE: probe
    secrets:              # resolved to read-only files, never embedded values
      - name: api-token
        source: env:API_TOKEN
        mask: true        # optional: `false` leaves the value unmasked in the task's logs
    resources:            # request; Orker policy supplies defaults and caps
      cpu: "2"
      memory: 4Gi
    network: none         # optional: `default` or `none`
    devices:              # optional device and gpu profiles the pool's Orkers define, each a name or name@contract to pin one contract (see "Device profiles")
      - sensor
    cancellation_grace_period_seconds: 30 # SIGTERM-to-SIGKILL window
    run_as_orker_user: false # opt in to overriding the image's USER
    concurrency:          # optional: how many tasks share one key's slots at once (see "Concurrency limits")
      limit: 2
    cache:                # optional: reuse an identical earlier result (see "Caching")
      enabled: true
    with:                 # image-specific config, rendered into config.json
      op: get
      url: https://example.test/health
    # each:, await:, sleep:, identities:, credentials: — see "Fan-out", "Awaited tasks", "Sleeping tasks", "Task identity" and "Credentials"
```

`needs:` is the only thing that orders tasks. Declaration order sequences
nothing: a task with no `needs` (absent or `[]`) starts when the run starts,
and every task starts as soon as all its needs have ended and its `join:`
admits it, so independent tasks run in parallel. To run B after A, list A in
B's `needs:`.

`retry:` absent (or `maximum_attempts` of 0 or 1) means one attempt — never
Temporal's unbounded default. Within `retry:`, an unset interval is 1 s, an
unset coefficient 2.0 and an unset maximum interval 60 s, or the initial
interval when that is longer (Temporal refuses a maximum below the initial).
A negative interval, a `maximum_interval_seconds` set below
`initial_interval_seconds`, and a `backoff_coefficient` below 1 or not finite,
are refused (rule 47).

The 60 s is decided when the run is submitted and kept for the whole run: a
run submitted by a release before v0.2.0 keeps the 100 s it started with.

### Interruptions

An interrupted attempt runs again without spending the task's own
attempts: one whose Orker was lost (it stopped heartbeating) or handed it
back while stopping, and one that never started. Each kind has a budget per
task (lost 3, handed back 10, never started 20, with 5 in a row for a fault
such as object storage refusing the attempt's record); past it, the next
interruption spends an own attempt like any failure, and a fault that keeps
repeating fails the task with its own reason once those are spent. A task
handed back before it started because its Orker was stopping never spends
one: past 20 it waits, doubling up to a minute, before it runs again. An
Orker whose profile has drifted refuses a task before it starts
(`PROFILE_DRIFTED`), so a drifted task spends no attempt: it runs again on
another Orker, counted as a fault.
`max_interruptions` caps the lost and handed-back budgets for the task and
never raises them: `0` opts it out, so each interruption spends an own
attempt as any failure does, and absent keeps the deployment's budgets. It
is from 0 to 100 (rule 47). A pinned task's interruption spends an own
attempt, and a task still waiting to run again when its run fails is not
run again: it fails with its interruption's reason. A re-run repeats the
task's external side effects, under the same idempotency key.

`uses:` is the only image selector. A catalog name is resolved when the Orkflow is created;
a registry tag or digest may be written directly. In every case the created
definition records an immutable digest, so a moved tag never changes a stored
version. `uses:` cannot be templated: an image chosen at run time could not be
pinned at create.

An image is also subject to the deployment's image policy (`orkctl admin
image-policy get`): `require_digest` refuses a registry reference written as a
tag (a catalog name is exempt — the catalog is the operator's own
configuration), `allowed_registries` bounds where images may come from, and a
namespace may require a cosign signature (`require_signed_by`, shown by
`orkctl namespace get`). An image outside the policy is refused at validate
and create on `tasks[i].uses`, again at submit, and by the Orker before it
pulls (`IMAGE_NOT_PERMITTED`, `IMAGE_NOT_SIGNED`, `IMAGE_SIGNATURE_INVALID`).
See `docs/DEPLOY.md`, "Image supply-chain policy".

When the resolved image declares its `with:` interface (the
`org.orkstack.activity.interface` label), validate and create check `with:`
against it (rule 14): a missing required key or an undeclared `op` is an
error, an undeclared key or a literal of the wrong type a warning, and a
templated value is never typed. An image without the label is not checked.

`command` is a top-level argv override and never a shell string. `env` contains
only variables supplied to the workload; OrkStack's required context travels
as files. Each `secrets` item names the file exposed under
`/orkstack/input/secrets` and the Orker-specific source used to resolve it.
Secret values never enter this YAML or Temporal history. A value the task
prints is masked as `***` in its logs, and a `values.json` that holds one
fails the attempt `VALUES_CONTAIN_SECRET`; `mask: false` on a secret does
neither, for a value that is configuration delivered as a secret
([OCI_ACTIVITY_CONTRACT.md](OCI_ACTIVITY_CONTRACT.md), §3.6 and §9.4). A namespace may bound
which `source:` values its tasks may name (`allowed_secrets`, shown by
`orkctl namespace get`), and a source outside that bound is refused at
validate, create and submit. The Orker that runs the task refuses at dispatch,
after the commit check and a cached task's memo step and before the image is
pulled, with `SECRET_NOT_PERMITTED`:

- a `file:` source that is not a plain absolute path — relative, with a `..`,
  `.` or empty segment, or longer than 4096 bytes — whatever its floor says;
- a source outside its own floor (`ORK_ORKER_SECRET_ALLOW`);
- one of the Orker's own sources, under any floor: its settings
  (`env:ORK_*`, `env:OTEL_*`), its process (`file:/proc`), its work root and
  its credentials, by their own names or through a link that leads to or
  through one of them ([SECURITY_MODEL.md](SECURITY_MODEL.md), "The Orker's
  own sources").

Name a source the operator set aside for tasks, such as a file under a
directory the floor lists.

`resources` uses `cpu` and `memory` request strings in the Kubernetes spelling
(`"2"`, `"500m"`; `"512Mi"`, `"4Gi"`), refused at validate and create when they do
not read as a limit (rule 6d). `gpu` is a count of units of the task's gpu
profile (rule 6d); it needs an Orker that offers a gpu profile, and submit
refuses a task whose pool does not (`PROFILE_UNAVAILABLE`). A request is reserved for the task's lifetime and
is also its limit. Orker policy may refuse a request above its cap but never
silently raises or clamps it; a submit refuses a task whose request is above
the cap of every Orker of its pool (`RESOURCES_UNSATISFIABLE`). `network` accepts
only `default` and `none`. Cancellation sends SIGTERM and waits
`cancellation_grace_period_seconds` before SIGKILL. `run_as_orker_user` is an
opt-in readability escape hatch: it overrides the image's own USER so output
files are owned by the Orker, and may therefore break images that require their
baked-in identity.

A task with no `pool:` runs on the deployment's default pool, which answers to
the name `main`. Writing `pool: main` is the same thing, always: `main` names
the default pool, not one fixed set of Orkers, so wherever an operator has
pointed the default, both spellings go there and a run reports both on the
same pool. Within a run, one pool name means one set of Orkers and one set of
Orkers has one name — so the pool a run reports a task on is a pool you can
write to reach those same Orkers. A task that names a pool with no live
Orkers is refused at submit rather than left waiting for one
(`orkctl run submit --allow-empty-pool` overrides that), and a namespace's
`allowed_pools` bounds which pools its tasks may name.

### How many tasks an Orkflow may declare

An Orkflow declares at most **4,000 tasks** by default — a deployment default an
operator may lower or raise (`engine.orkflow_max_tasks`,
`ORK_ORKFLOW_MAX_TASKS`, `docs/DEPLOY.md` §1). 4,000 is also the largest size
measured: a flat stage of long and of short tasks, a staged DAG of 250 lanes
and deep lanes of at most 380 tasks, all plain tasks with small outputs, each
completed within its measured history, snapshot, in-flight, workflow-code,
read-latency and run-page thresholds. A deployment that raises it runs
unmeasured, and the engine says so at boot. A document over the ceiling is
refused `invalid_argument` at validate, create and `orkctl run plan -f`,
anchored at the first task past it, with a message naming the count, the
limit and the setting:

```
tasks[4000]: orkflow declares 4001 tasks; this deployment allows at most 4000
(engine.orkflow_max_tasks, ORK_ORKFLOW_MAX_TASKS). Split it into Orkflows
composed with uses: orkflow:, or move a repeated task into a fan-out (each:)
```

A stored version above a ceiling that was lowered after it was created is
refused at submit, `failed_precondition`, before any run id is minted.

What counts is every entry of `tasks:`, whatever its kind — container,
awaited, composed, fan-out, failure handler — because every one is at least
one activity or child start, and its lifecycle events, in the run's history,
which the cluster bounds. A long run carries on into a fresh history at a
moment with nothing of it running (below, "When a ready task starts"), but
tasks that start together share one history, which must also keep back what
its failure path would need for every task not yet started:

- **A stage of more than X plain tasks that start together may stop
  `RUN_HISTORY_LIMIT`** in its first history, explicitly. X is 4,389 at the
  default settings and moves with the deployment's history, continuation and
  in-flight settings (`docs/DEPLOY.md` §5, "Task ceiling and the flat-stage
  bound"); the engine warns at boot when its ceiling is above X. At or below
  X such a stage cannot reach that limit before it carries on — that is
  necessary, not sufficient: awaits, pins, fan-outs, composed tasks and
  failure handlers keep more history back each, and a run can still stop,
  explicitly, on history bytes or on the size of its saved state (below).
- **With continuation off** (`engine.continuation.enabled`), a run has one
  history: the default ceiling is then at most `engine.history.max_events`
  divided by 50 (1,024 at the default limit), and a larger explicit setting is
  refused at boot.

- **A fan-out counts once**, however large its `max_items`. Its items are
  bounded on their own — the sum of `max_items` over every fan-out is at most
  `ORK_EACH_MAX_ITEMS` (see "Fan-out") — and counting them twice would refuse
  a document both bounds were written to admit.
- **A composed task counts once**, however many tasks its child declares.
  The child is a separate run with its own history, and its own definition
  met this ceiling when it was created; the whole composition tree is further
  bounded by its 256 KiB plan (rule 31).
- **A deep pipeline is bounded on its own.** A task's input carries one
  upstream reference per ancestor whose success its running implies, so a
  long default-join chain is refused at create past about 1,500 plain tasks,
  and a task more than about 300 such ancestors down may fail
  `INPUT_TOO_LARGE` when it is dispatched (rule 44). Split such a pipeline
  into composed Orkflows.
- **Awaits and composed tasks are bounded by the run's plan.** A definition
  too large for a run's start travels by reference (below), but the run's
  256 KiB plan still holds an entry for every await and a nested plan for
  every composed task: one plan holds about 2,050 awaits with a callback, or
  381 composed tasks of a one-task child. Past that a submit is refused,
  `failed_precondition`, naming the plan's size. A composed child's own
  definition is in that plan too, as resolved (about 560 bytes for a plain
  task of a first-party image), so one child of about 450 such tasks fills it:
  a larger one is refused when the Orkflow that composes it is created,
  `invalid_argument` at its `uses:`, naming each child's size.
- **Large inline outputs** count too. A run's saved state holds every task's
  inline output (up to 4 KiB of values each), and must fit
  `engine.continuation.bytes` (8 MiB by default) to carry on: at 4,000 tasks it
  fits while tasks return about 2,368 bytes of inline values or less on
  average. A run whose tasks return more stops `RUN_HISTORY_LIMIT` with the
  size of its saved state when it would carry on, explicitly.

A run that nonetheless grows near its cluster's history limit — many tasks
running at once, long retries, an await parked for weeks — is not left to
be terminated by the cluster. It stops first, `FAILED` with
`RUN_HISTORY_LIMIT` (InfrastructureError, not retryable), keeping back the
history its own failure path needs: the tasks still running are stopped and
recorded, the ones never started are `CANCELED`, and failure handlers run
(`docs/DEPLOY.md` §1, `engine.history.*`). The message says how much history
was recorded and what was still running. The one gap is history size: a
failure path that lands many large task results at once can still reach the
cluster's size limit first. The cluster then terminates the run, and the run
still reads `FAILED` with `RUN_HISTORY_LIMIT` ("the run was stopped by the
cluster at its history limit: …"), never as a cancel nobody asked for.

**How large a definition may be.** A run starts with its planned definition
as one of its start payloads, which AGENTS.md §2.2 bounds at 256 KiB; a
definition larger than that (several hundred tasks, or large `with:` values)
travels by reference instead (`engine.definition_by_reference`, on by
default, `docs/DEPLOY.md` §1), unchanged for the author: the run copies it
into its own history in bounded chunks, up to a quarter of the deployment's
`engine.continuation.bytes`, compressed (2 MiB at the default). Above that it
is refused at create, `invalid_argument` at `tasks`, and at submit,
`failed_precondition`: "… compressed, over the … a run may carry forward;
split it into composed Orkflows". A deployment that turns the setting off
refuses a definition over 256 KiB at submit, `failed_precondition`, naming its
size. The run's plan has its own 256 KiB bound,
which still limits how many awaits and composed tasks one run tree holds
(refused at submit by name).

**When a ready task starts.** A ready task normally starts at once, but two
things can make it wait, `PENDING`, exactly as it would on a saturated pool:
a run keeps at most `engine.run_max_in_flight` tasks, fan-out items, child
runs and pins in flight (500 by default), and starts more as they finish;
and a run whose history nears its hold line holds new tasks until the running
ones finish, so it can carry on into a fresh history (on by default; a
deployment may turn it off, `engine.continuation.enabled`). Neither ever stops running work, and neither changes what a
task does, which tasks run, or their order under `needs:` — only when a ready
task starts (`docs/DEPLOY.md` §5, "A run that pauses new tasks").

## Joins and failure handlers (`join:`)

A task's optional `join:` says when it may start, decided from how its
`needs:` ended. It takes exactly one of four words, on every task kind —
container, awaited and composed:

| `join:` | The task starts when its needs are all terminal and… | Otherwise it is `SKIPPED`, with |
|---|---|---|
| `all_succeeded` *(default)* | …every need `SUCCEEDED` | `upstream task "<need>" was skipped` |
| `none_failed` | …none `FAILED` or `CANCELED`, and at least one `SUCCEEDED` | `join none_failed: every need was skipped (<needs>)` |
| `any_failed` | …at least one `FAILED` (after its retries) | `join any_failed: none of its needs failed (<needs>); it runs only when one of them fails` |
| `all_done` | …whatever they did | — |

`join: all_succeeded` compiles to no join at all: the same definition and
digest as a task that writes none. A task's `condition:` still applies, after
the join test, unchanged.

The set is closed on purpose. How a need ended is a fact only the interpreter
holds, so the decision belongs to it — but as a lookup, not a language: an
expression in `join:`, or a need's status exposed to `condition:`, would be a
second language over the run's record and would change what `.tasks.<id>`
means to every existing condition (it holds only succeeded ancestors). The
words are predicates over **this task's own needs**, not hooks: a handler is
not "on run failure", and `all_done` does not mean "even when cancelled".

**Re-joining branches.** `none_failed` closes an if/else: "if A then B else C,
then D" is a task D that needs B and C and sets `join: none_failed` — one of B
and C is always skipped, and D runs after whichever ran. Skips propagate along
every `all_succeeded` edge; a `none_failed` task stops the propagation unless
every one of its needs was skipped.

```yaml
- id: decide                      # the decision is a task's value
  uses: shell
  with:
    op: eval
    command:
      - printf
      - "%s"
      - "{{ .inputs.route }}"
- id: canary
  uses: shell
  needs:
    - decide
  condition: '{{ eq .tasks.decide.output.value "canary" }}'
  with:
    op: exec
    command:
      - echo
      - "canary rollout"
- id: full
  uses: shell
  needs:
    - decide
  condition: '{{ eq .tasks.decide.output.value "full" }}'
  with:
    op: exec
    command:
      - echo
      - "full rollout"
- id: verify
  uses: shell
  needs:
    - canary
    - full
  join: none_failed               # one branch was skipped; re-join after the other
  with:
    op: exec
    command:
      - echo
      - verified
```

**Failure handlers.** A task whose join is `any_failed` or `all_done` is a
**failure handler**: the only kind of task that starts in a run that is
already failing. A handler cleans up, notifies or compensates; it never rescues
the run. It covers only the needs it lists — a `rollback` task that needs
`deploy` and has `join: any_failed` does not run when `build` fails, because
then `deploy` never ran. An `any_failed` handler on another handler is an
escalation ("page someone if the rollback failed"); an `all_done` handler on
one is a step after it, whatever it did.

**How a run ends.**

- It *succeeds* when every task is decided and none failed. An `any_failed`
  handler of needs that all succeeded is skipped; an `all_done` handler runs.
- It is *canceled* when an operator cancels it before anything failed:
  nothing new starts — not even a failure handler — and every task still
  running, handlers included, is stopped with SIGTERM. A pending handler is
  recorded `CANCELED` with `the run was canceled; a canceled run starts no
  failure handler`. Cleanup at cancellation is the container's own SIGTERM
  handling: a "cancel, then run the cleanup tasks" mode would leave nothing
  but an external terminate to stop a slow or stuck handler.
- It *fails* otherwise. Fail-fast stops every task that is not a failure
  handler — in an Orkflow that declares a handler, a never-started one is
  `CANCELED` with `the run is failing (task "<cause>" failed) and this task is
  not a failure handler` — then the failure handlers run to their own
  outcomes, and the run ends **`FAILED` with the original failure's reason**.
  A handler's success never changes that; a handler's failure is recorded on
  the handler, stops nothing else and never replaces the run's reason. A
  handler already running when the failure happened (an `all_done` handler
  admitted before it) keeps running.
  While the handlers run the run is **failing**: its status is still
  `RUNNING`, its error is already set, and its event stream carries one
  `TASK_LOG` with no task id: `run failing after task "<cause>" failed;
  waiting for its failure handlers: <handlers>`.
- An operator who cancels a failing run stops its handlers (pending ones are
  recorded `the run was canceled while its failure handlers ran`); the run
  still ends `FAILED` with the original reason. A run terminated outside
  OrkStack runs no workflow code: it reads `CANCELED`, with the failing error
  it carried kept.

**A cancelled need is not a failed one.** A task fail-fast stopped while it
ran beside the one that failed is `CANCELED`, never `FAILED` — so `any_failed`
does not fire for it, although it may have changed something outside OrkStack
before it stopped (activities are at-least-once). A task fail-fast stopped
before it started is `CANCELED` too.

**What a failure handler receives.** A handler is an ordinary task in every
other respect — its own image, `with:`, pool, secrets, commit, attempts and
logs — and, like any task, **a handler with no `retry:` has exactly one
attempt**: an Orker lost under it records it `FAILED`
(`ORKER_HEARTBEAT_TIMEOUT`). A compensation that must survive a lost Orker
declares `retry:` and is written to be safe to run twice, keyed on its stable
`idempotencyKey`. What it is handed differs in three ways, set only for a
failure handler so every other task's input is unchanged:

1. **How its needs ended, as a file.** `/orkstack/input/task.json` carries a
   `join` object: the policy and, for each need in written order, its
   `taskId`, `status` (`SUCCEEDED`, `FAILED`, `SKIPPED`, `CANCELED`) and, when
   the need recorded one, its `error` (`code` ≤ 128 bytes, `category`,
   `message` ≤ 1024 bytes, `details` ≤ 256 bytes; a cut text ends in `…`).
   `CANCELED` carries an error (`TASK_CANCELED`) when the need was stopped in
   flight, and none when it never started.
2. **The failed needs' files.** A direct need that `FAILED` after writing
   output artifacts has them staged like any upstream's, so `task.json`'s
   `inputs.artifacts` lists them with `producer` set to the need. A need that
   failed before writing a file — an image that could not be pulled, a
   container killed at its timeout — has none. **Read a failed need's files
   from `task.json`'s `inputs.artifacts`**, where a missing file is a missing
   entry; the `artifact` helper fails the render for a name that is not staged.
3. **Succeeded ancestors' values, as always.** A skipped, cancelled or failed
   ancestor contributes no values.

**An await in a handler, or before one.** In a run that holds a task identity
an await can end `RESOLUTION_RECORD_UNAVAILABLE` instead of `AWAIT_TIMED_OUT`:
nobody is known to have answered. A handler runs on both, since a `condition:`
sees only succeeded tasks; one that must tell them apart reads
`join.needs[].error.code` in its `task.json`. One read the store does not answer
can end every await whose deadline passed by then.

**The saga idiom.** A condition — on any task — still sees only succeeded
ancestors, so `{{ if index .tasks "reserve_flight" }}true{{ end }}` is the
deterministic "did that succeed?" test. Choose the form by whether the step a
compensation undoes can be running when another forward step fails:

- *Forward steps run in sequence:* when one fails, every earlier one has
  `SUCCEEDED` and every later one never started. The compensation is
  `join: any_failed` over the forward steps plus a condition that the step it
  undoes succeeded:

  ```yaml
  - id: cancel_hotel
    uses: ghcr.io/acme/booking:3
    needs:
      - reserve_hotel
      - reserve_flight
      - charge-card
    join: any_failed
    condition: '{{ if index .tasks "reserve_hotel" }}true{{ end }}'
    retry:
      maximum_attempts: 3
    with:
      op: cancel_hotel
  ```
- *Forward steps run in parallel:* fail-fast stops a step still running and
  records it `CANCELED`, so the condition above is false for it and
  `any_failed` does not fire on its account. Its compensation is `join:
  all_done` over the forward steps and decides in the container from
  `task.json`'s `join.needs[].status`: it undoes its step when that step may
  have run (`SUCCEEDED`, `FAILED`, or `CANCELED` with an `error`) **and** the
  run is failing (some need `FAILED` or `CANCELED`), and otherwise exits 0
  having done nothing — which is what it does in a run where every forward
  step succeeded, since an `all_done` handler runs there too:

  ```yaml
  - id: release-capacity
    uses: shell
    needs:
      - reserve_capacity
      - provision-dns
    join: all_done
    retry:
      maximum_attempts: 3
    with:
      op: script
      interpreter: sh
      script: |
        set -eu
        j=/orkstack/input/task.json
        failing=$(jq '[.join.needs[] | select(.status == "FAILED" or .status == "CANCELED")] | length' "$j")
        mine=$(jq -r '.join.needs[] | select(.taskId == "reserve_capacity") | if .status == "SKIPPED" or (.status == "CANCELED" and .error == null) then "no" else "yes" end' "$j")
        if [ "$failing" -gt 0 ] && [ "$mine" = yes ]; then echo "releasing capacity"; fi
  ```

In both forms the compensation's `needs:` lists every forward step whose
failure should undo its step: a handler decides only on its own needs. A third
form — for a request that may have taken effect although it failed — needs the
step it undoes and every step after it, with no condition and an idempotent
undo: see `docs/ORKFLOW_PATTERNS.md`, "Undo what was done: failure handlers and
sagas", and `examples/order_saga.ork.yaml`.

**Reading an ancestor a join can leave absent.** Without a join, every task of
a needs closure has succeeded whenever a task runs. A join breaks that, and not
only for the joined task's direct needs: an ordinary `deploy` after a
`none_failed` `verify` runs whether `canary` or `full` ran, and the one that
was skipped is absent from `.tasks`. Reading it — `.tasks.canary.output.x`,
`index .tasks "canary" "output" "x"`, or `artifact "canary/…"` — fails the
task. Guard the read: `{{ with index .tasks "canary" }}{{ .output.x }}{{ end }}`
(or `{{ if index .tasks "canary" }}…{{ end }}`; the body runs only when the
task is present, never the `else`). Creating an Orkflow warns, never refuses, about every
unguarded read of an ancestor a join can leave absent (`tasks[i].condition`,
`tasks[i].with…`). Only those two exact pipelines are recognised as a guard:
`{{ if and (index .tasks "a") … }}` still warns — a known false positive. For
a failure handler an `artifact` read always warns, guarded or not: read the
file from `task.json`'s `inputs.artifacts` instead.

**A broken condition.** In an Orkflow that declares a failure handler, a task
whose `condition:` cannot be evaluated is recorded `FAILED` with
`CONDITION_FAILED` (category `ContractViolation`) — so its own `any_failed`
handlers fire — and the run fails with the evaluation error. In every other
Orkflow the task is recorded `CANCELED`.

**Planning both paths.** `orkctl run plan --assume-failed TASK` plans the
failure path (see "Planning a run").

**Not supported:** a failure handler may not be pinned, fan out or be cached
(rule 39); no ordinary task may need an `any_failed` task (rule 40). There is
no loop, no `continue_on_error` and no Orkflow-level `on_failure:` hook: the
graph stays a DAG that `run plan` sees whole, a handler lists the needs it
handles (the DAG is the one place edges are declared), and a failure that
should not fail the run is the workload's to report as data, which a
`condition:` reads. See `examples/order_saga.ork.yaml` for failure handlers,
and `examples/http_post.ork.yaml` for a status a `condition:` reads.

## Device profiles

A **device profile** is a set of host devices an operator defines on the
Orkers of a pool (`orker.profiles`, docs/DEPLOY.md, "Running a device
Orker"): character devices of a class the Orker allows, such as a USB serial
adapter. A task holds one by name and never names a host path:

```yaml
tasks:
  - id: read_sensor
    uses: ghcr.io/acme/sensor-reader@sha256:...
    pool: lab
    devices:
      - sensor
```

- A submit asks every Orker of the pool that serves it which profiles it
  offers, and under which contracts (below). A profile one of them lacks is
  refused (`PROFILE_UNAVAILABLE`), and so is a pool that cannot serve the
  contract a task needs (`PROFILE_UNAVAILABLE` or `PROFILE_MISMATCH`, naming
  the contract and the Orker). With no Orker answering, a device profile is
  refused too: it cannot run on an Orker that does not offer it. The run pins
  the contracts and their definitions, so every attempt runs under what it
  was submitted against.
- An Orker that does not offer the profile fails the attempt
  `PROFILE_NOT_OFFERED`. One that offers it under no contract the run pinned
  (`PROFILE_CONTRACT_NOT_SERVED`), or under a pinned label it defines
  differently (`PROFILE_CHANGED`), fails it before any container: the task
  runs again, on whichever Orker of the pool takes it, without spending its
  own attempts, within the run's never-started fault budget (docs/DEPLOY.md, "Interruption
  budgets").
- An Orker that finds a profile's devices no longer matching what it checked
  at boot stops taking work (`PROFILE_DRIFTED`) until it restarts, and the
  attempt that met it runs again the same way.
  Past that budget each spends an own attempt, so give a profiled task a
  `retry:` with more than one attempt.
- `devices:` is refused on awaited, sleeping and composed tasks, which run no
  container.
- **GPU units.** A `gpu` profile is the one kind whose entries are counted:
  the task names it in `devices:` and sets `resources.gpu` to the number of
  units it needs. Each unit is exclusive to its task while the task runs, and
  an Orker takes such a task only when it can bind the whole count
  ([DEPLOY.md](./DEPLOY.md#running-a-gpu-orker), "Running a GPU Orker"). A task
  that names the profile without `resources.gpu` fails
  `GPU_COUNT_REQUIRED` on the Orker before any container, and is not
  retried.

```yaml
tasks:
  - id: train
    uses: ghcr.io/acme/train@sha256:3b7d…
    devices:
      - gpu
    resources:
      gpu: 2
```

**Contracts.** A profile can have several definitions, each a **contract**
with a label, so an operator can roll a change across a pool (docs/DEPLOY.md,
"Running a device Orker"). An image says which contract it needs in its
activity interface (docs/ACTIVITY_IMAGES.md, "Declaring the interface"):

```yaml
devices:
  sensor: "2"
```

- At create, the image's declaration is copied into the task, so the run
  pins that contract, and every Orker of the pool must own or accept it. A
  task naming a profile its image does not mention runs under a contract
  every Orker's default contract serves, by its label or its `accepts:`.
- The image needs every profile it declares: a task using it that does not
  name one in `devices:` is refused, `image <image> needs profile sensor
  (contract 2); add it to devices:`.
- An image that cannot declare, such as a third-party one, gets its contract
  from the task: write the entry `name@contract`, as in `devices:
  [sensor@2]`. An image that declares a different contract of that profile is
  refused.
- When the image's declaration cannot be read (its interface label is
  unreadable, or no image resolution is made), a task naming a profile with
  no `@contract` is refused: `the image's device contracts cannot be read
  (<why>); write the contract explicitly, as sensor@<contract>`. A task whose
  every profile has an `@contract` is created with a warning instead, since
  its pins cannot be checked against the image.
- Every platform of a multi-platform image must declare the same contracts,
  or the create is refused, for a task that names a profile (create reads at
  most 16 platforms).

## Pins

A **pin** is a named group of tasks that execute on one Orker process and share
one read-write directory, `/orkstack/shared`, for the life of the group. Where
`pool:` says *which Orkers* a task may run on, `pin:` says *which one member of
that set*, for these tasks, together.

A pin that stays open across a long await prevents a long run from carrying on
into a fresh history until it closes (`docs/DEPLOY.md` §1,
`engine.continuation.*`); a run that does much other work meanwhile may end
`RUN_HISTORY_LIMIT`.

```yaml
apiVersion: orkstack/v1
kind: Orkflow
name: build-and-test
version: "1.0.0"

pins:
  build:                       # a pin is declared once, by name
    timeout_seconds: 3600      # optional: the pin's whole lifetime

tasks:
  - id: clone
    uses: git
    pin: build                 # a task joins a pin by name, like `pool:`
    run_as_orker_user: true
    with:
      op: clone
      url: "{{ .inputs.repo }}"
      dest: /orkstack/shared/src

  - id: compile
    uses: golang
    pin: build
    needs:                     # `needs:` is unchanged and still required for order
      - clone
    run_as_orker_user: true
    command:
      - sh
      - -c
      - "cd /orkstack/shared/src && go build -o /orkstack/shared/bin/app ./..."

  - id: test
    uses: golang
    pin: build
    needs:
      - compile
    run_as_orker_user: true
    command:
      - sh
      - -c
      - "cd /orkstack/shared/src && go test ./... > /orkstack/output/artifacts/report.txt"

  - id: publish                # unpinned: runs wherever the pool sends it and
    uses: file                 # sees `test` only through its committed artifacts
    needs:
      - test
    with:
      op: checksum
      src: '{{ artifact "test/report.txt" }}'
```

`git` is the first-party `activity-git` image (`images/activity-git/README.md`,
"`dest` — a working tree for a pin"); `golang` is illustrative — a
deployment's catalog decides what such a name resolves to. For a pin written
against the first-party activity images and compiled by the test suite, see
`examples/pinned_checkout.ork.yaml`, which clones with the `git` activity into
a pin.

`pins:` is a top-level map from pin name to a (possibly empty) options object;
a pin named `build` with an empty options object is legal. `pin:` on a task is
a bare name and must name a declared pin — a name nothing declared is refused
at compile, exactly as a `needs` entry that names no task is, so a typo cannot
silently create a second, one-task group. A pin's only option is
`timeout_seconds`, the whole group's lifetime from the moment its first task is
dispatched until its last task ends; `0` or absent means derived, as the sum of
every member task's own wall-clock budget, which is the sequential worst case.
The lifetime is declared on the pin rather than on a task because it is a
property of the group, and asking which task's value wins is the shape of
question the compiler exists to refuse.

Every task of one pin must name the same pool and the same
`run_as_orker_user`. A pin cannot span two pools: it is one process out of one
pool's set. `/orkstack/shared` is `1777` with the sticky bit, like `output/`, so
two members running as different UIDs can each create files the other cannot
delete or overwrite; agreeing on `run_as_orker_user` removes the most common way
for a pin to break on its second task, and `run_as_orker_user: true` across a
pin is the recommendation.

A pin needs a host to open on, and it never moves once opened. A task pinned
into a pool whose Orkers host no pins is refused at submit, the way a pool with
no live Orkers is (`docs/DEPLOY.md` §1). If a pin's host is lost mid-run, its
unfinished tasks fail with an infrastructure error naming the pin and the run
fails: the alternative would be restarting them somewhere with an empty
`/orkstack/shared`, which is a wrong answer rather than a slow one.

**A pin imposes no ordering.** The `needs` graph is the one scheduling model,
and membership in a pin adds no edge to it: two tasks in a pin with no `needs:`
edge between them run concurrently, on the same Orker, sharing
`/orkstack/shared` concurrently — the author's own concurrency contract with
their filesystem, exactly as it would be for two processes on one machine. A
shared working directory does not serialize the tasks that use it: only
`needs:` does.

`/orkstack/shared` is an additive convenience, never a replacement for the
commit protocol. It is visible only within one pin: an unpinned downstream
task — and a task in a *different* pin — sees a pinned task's work only through
its committed `values.json` and artifacts, which is unchanged and remains the
only cross-task channel the engine knows about. A pinned task is not required
to touch `/orkstack/shared` at all. The platform does not keep the two channels
consistent with each other, so a task that wants something under
`/orkstack/shared` to outlive the pin also writes it to
`/orkstack/output/artifacts/`, where it becomes an artifact like any other. A
retried attempt gets a fresh per-attempt workspace but the **same**
`/orkstack/shared`, as the previous attempt left it, so a step that mutates
shared state should be idempotent or attempt-aware (`task.json` carries
`task.attempt` and `idempotencyKey`; `task.attempt` is Temporal's and can
repeat after an interruption of an unpinned task, never a pinned one's) — the same at-least-once caveat that
already applies to a task's external side effects, now applied to the host's
own disk. Do not copy a secret into `/orkstack/shared`: that puts it on disk
for the pin's lifetime, the same warning that applies to `output/`.

Validate and create warn (field `pins.<name>`) about a pin whose every task
leaves `run_as_orker_user` false: each member then keeps its image's own
`USER`, and rule 11 cannot compare UIDs that come from the images rather than
the document.

**Lifecycle.** A pin opens lazily, when the first of its tasks is ready and
classified to run — never at run start — so a pin whose every task is skipped
by `condition:` or an upstream skip never occupies a host. While it opens, its
ready tasks stay `PENDING`; unpinned branches of the run keep advancing. The
pin closes when every member is terminal: the engine asks the pin host to
remove the pin's directory, then frees the host's slot, and the run does not
report its own outcome until every pin it opened has closed. A run is
fail-fast, pinned or not: a member that fails fails the run, which cancels its
running siblings and marks every not-yet-started task `CANCELED`. A member's
own `retry:` retries on the same host, so a retry is not a pin failure and the
pin stays open.

**What only a pin can fail with.** Each is non-retryable, names the pin, and
fails the run:

| code | category | when |
|---|---|---|
| `PIN_UNAVAILABLE` | `InfrastructureError` | every pin host of the pool stayed full (or cordoned) for the whole pin creation timeout, **5 minutes** by default (`engine.pin_creation_timeout`, [DEPLOY.md](./DEPLOY.md) §1). Only the task whose readiness asked for the pin fails; it never reached an Orker, so its `scheduled_at` and `started_at` stay unset. |
| `PIN_HOST_LOST` | `InfrastructureError` | the run lost contact with the host: it stopped heartbeating the pin, or the cluster stopped hearing from it (noticed within the 30-second heartbeat timeout) before the pin's lifetime ran out. Every member running at that moment is `FAILED` with this code — never `CANCELED`, because the platform lost it — and members not yet started are `CANCELED`. A member that already committed stays `SUCCEEDED`. |
| `PIN_TIMEOUT` | `TimedOut` | the pin was open for at least its lifetime (`timeout_seconds`, or the derived sum). Members still running are stopped with it, as above. The lifetime is counted only while the run that owns the pin is not paused; a pin whose clock was stopped for longer than `engine.run_pause_timeout_max` allows also ends this way, at its host's limit. |

A pool with **no** pin host at all is refused at submit instead (above), so
`PIN_UNAVAILABLE` only ever means saturation. The pin creation timeout is
the deployment's setting (`engine.pin_creation_timeout`, 5 minutes by
default), not a field of the Orkflow: an author has no better information about
the number than the platform does. A run takes the value in force when it was
submitted and keeps it, because workflow code may not read process
configuration. The failure message says what ended the wait: "within" the
timeout when no pin host picked the pin up in time, or that every pin host
refused it because it is cordoned. A pool whose pin hosts are all cordoned
fails a pin after about five minutes whatever the setting says
([DEPLOY.md](./DEPLOY.md), "Removing an Orker safely: cordon and drain").
`PIN_HOST_LOST` and `PIN_TIMEOUT` reach the engine as the same event —
the pin's hold on its host ended — and are told apart by the elapsed time
against the pin's lifetime, which is deterministic on replay.
A member that fails on its own (a non-zero exit) leaves the pin open and
takes the ordinary failure path. `INVALID_PIN` is reserved for a hand-built
definition naming a pin it does not declare, which the compiler refuses.

## Awaited tasks

An **awaited task** declares `await:` instead of `uses:`. It starts no
container, holds no pool slot and reaches no Orker: when the run reaches it, the
task becomes **`AWAITING`** and the run waits — inside Temporal, with one timer
for its deadline — until something outside the run **resolves** it. A
resolution either **completes** the task, and its JSON body becomes the task's
`values.json`, or **rejects** it with a reason. Downstream tasks read a
completion exactly as they read any upstream output.

```yaml
tasks:
  - id: submit_training
    uses: ghcr.io/acme/databricks-submit:v2
  - id: training
    needs:
      - submit_training
    await:
      timeout_seconds: 21600          # required, 1 s … 30 days
      callback: true                  # optional: mint a one-time callback token at submit
      schema:                         # optional: the `inputs:` vocabulary, checked on resolve
        model_uri:
          type: string
          required: true
        auc:
          type: number
  - id: evaluate
    needs:
      - training
    uses: ghcr.io/acme/evaluate:v5
    with:
      model: "{{ .tasks.training.output.model_uri }}"
```

`await:` takes three keys:

- `timeout_seconds` — **required**, from 1 second to 30 days. The deadline
  counts from the moment the task starts awaiting. A task nobody resolves by
  then fails `AWAIT_TIMED_OUT` (category `TimedOut`) and the run fails with it.
  The cap is 30 days because an awaiting run is a live execution pinned to the
  release that started it (`docs/DEPLOY.md` §2): its deadline is also the
  longest it can keep that release's workers required. A longer business
  process is two runs.
- `callback` — optional. When `true`, submitting the run mints a one-time
  bearer token for this await so a caller outside the deployment's API can
  resolve it over plain HTTP (below).
- `schema` — optional: what a completion must carry, in the `inputs:`
  vocabulary — a map from key to an object whose only keys are `type` and
  `required`, `type` one of `string`, `number`, `boolean`, `object`, `array`.
  It declares **no `default`**: a completion's `values.json` is stored as the
  caller's exact bytes, and a default would make the stored object differ from
  what was sent. Keys the schema does not declare are accepted.

An awaited task takes only `id`, `needs`, `condition`, `join` and `await`; every key
that shapes a container (`uses`, `with`, `command`, `env`, `secrets`, `identities`, `credentials`,
`resources`, `network`, `devices`, `pool`, `pin`, `retry`, `timeout_seconds`,
`cancellation_grace_period_seconds`, `run_as_orker_user`, and also `each` and
`cache`) is refused by name. While a task awaits, its run is `RUNNING`;
`AWAITING` is a task status only. An `artifact "<task>/<name>"` helper may not
name an await — it produces no
artifacts — and `{{ .tasks.<await>.output.<field> }}` is how its values are
read. A `condition:` on an await is evaluated before it opens, and an upstream
skip propagates through it like any task. There are no retries: a rejection
fails the task with `AWAIT_REJECTED` (category `ActivityFailed`) and the run
fails fast, as for any task failure — after its failure handlers (see "Joins
and failure handlers"), which an await may itself be (`join: any_failed`:
"approve the rollback?"). A business "no" that should branch is a
*completion* with a value (`{"approved": false}`) read by a downstream
`condition:`.

**Resolving.** There are two doors, sharing every check after
authentication. Both store a completion's values before they deliver the
resolution, answer an identical repeat of the resolution that already won as
success without sending anything again, and store and send nothing when they
refuse. A resolution is accepted only while the task is `AWAITING`: one sent
while it is still `PENDING` is refused, and the caller retries once it is
awaiting.

- `orkctl run resolve <run> -t <await> [--values JSON | --values-file
  PATH | --reject --reason TEXT]`, the run page's Resolve and Reject actions,
  or any Connect client calling `RunService.ResolveAwait`. It is scoped to a
  namespace exactly as `orkctl run cancel` is, and works for every await,
  `callback: true` or not.
- `POST /v1/runs/{run_id}/awaits/{task_id}` with
  `Authorization: Bearer <callback token>` and the values as the body (an
  empty body means `{}`), or `POST …/{task_id}/reject` with
  `{"reason": "…"}`. It works only for an await that declares
  `callback: true`, with that await's own token, and answers `202` once the
  resolution is recorded in the run's history. The token is the capability:
  it resolves exactly the await it was minted for, in the run's own
  namespace, and nothing else, and it grants no read. The body is read as
  JSON whatever `Content-Type` it declares, as on the trigger route
  ([ORKFLOW_TRIGGERS.md](ORKFLOW_TRIGGERS.md), "Invoking a trigger"). A `5xx`
  answer says to send the resolution again (the same one twice is one) and
  never its cause; the reason code that begins `message` ([REASONS.md](./REASONS.md)) says which kind of fault it is, and the cause is in the engine's log.

A completion's values are bounded by the deployment's values limit and stored
as an immutable object; they reach a downstream container only as its
upstream `values.json`. Neither door queues, retries or rate-limits: one
request is one delivery, and what to expose, to whom and how fast is the
operator's gateway. In `asserted` mode a resolution records the
`Ork-Principal` the gateway asserted (`resolved_by`), as asserted, not
authenticated — `ResolveAwait` has `CancelRun`'s trust model; with
authentication on it records the verified caller, and the callback door
records none ([AUTHENTICATION.md](AUTHENTICATION.md)).

**Who receives a callback token.** The token is disclosed once, to whoever
submitted the run — `orkctl run submit`/`run again` print it, the UI's submit
dialog shows it before it continues to the run, and a trigger's `201` carries
it — and only a salted digest of it, in the run's own start record, is kept.
A **scheduled** run's tokens are disclosed to nobody; resolve its awaits with
`orkctl run resolve`. A container never receives a callback token: getting one
there would mean storing the plaintext or sharing a key with every Orker. Do
not set `callback: true` on an approval whose approver must differ from
whoever submits the run: the submitter receives the token.

See `examples/approval_gate.ork.yaml`.

## Sleeping tasks

A **sleeping task** declares `sleep:` instead of `uses:`. It starts no
container, holds no pool slot and reaches no Orker: when the run reaches it,
the task becomes **`SLEEPING`** and the run waits — inside Temporal, on one
timer — for a fixed time, and then the task **succeeds**. Nothing outside the
run ends a sleep early: there is no resolve, no callback and no signal, and an
operator's cancel ends it `CANCELED` with its run.

```yaml
tasks:
  - id: deploy_canary
    uses: ghcr.io/acme/deploy:v3
  - id: soak
    needs:
      - deploy_canary
    sleep:
      seconds: 900                    # required, 1 s … 30 days
  - id: promote
    needs:
      - soak
    uses: ghcr.io/acme/deploy:v3
```

`sleep:` takes one key:

- `seconds` — **required**, from 1 second to 30 days. The sleep counts from
  the moment the task starts sleeping, and the task wakes at that instant plus
  `seconds` on the run's own clock: a run that carries on in a new history
  keeps the original wake-up time. The cap is 30 days for the reason
  `await.timeout_seconds` has one: a sleeping run is a live execution pinned
  to the release that started it (`docs/DEPLOY.md` §2). A longer wait is two
  runs, or a schedule.

A sleeping task takes only `id`, `needs`, `condition`, `join` and `sleep`.
`uses` and `await` are refused as another kind of task (rule 6), and every key
that shapes a container (`with`, `command`, `env`, `secrets`, `identities`, `credentials`, `resources`,
`network`, `devices`, `pool`, `pin`, `retry`, `timeout_seconds`,
`cancellation_grace_period_seconds`, `run_as_orker_user`, and also `each` and
`cache`) is refused by name (rule 49). While a task sleeps, its run is
`RUNNING`; `SLEEPING` is a task status only. Its `TASK_SLEEPING` event names
the wake-up time, which the run's snapshot also carries
(`TaskRun.sleep.wake_at`), and `TASK_SUCCEEDED` follows when it wakes.

A sleeping task produces **no values and no artifacts**: nothing is written to
object storage for it, and a downstream container is handed nothing from it.
A template, an `outputs:` entry or an `each.over` that reads one
(`.tasks.<sleep>…`, `artifact "<sleep>/…"`) is refused at validate (rule 51):
a task that runs after a sleep names it in `needs:` and reads nothing from it.
A `condition:` on a sleep is evaluated before it starts, and an upstream skip
propagates through it like any task.

A sleep starts nothing, so it is never counted against the run's in-flight
cap, and a run holding new dispatch still starts one. It may be a failure
handler (`join: all_done`: "wait a minute, then clean up"); in a failing run
it sleeps out its time as any handler runs to its own outcome, unless an
operator cancels the run. A sleep is not a way to poll: a task that waits for
something outside the run is an await, resolved when the thing happens, or a
container with its own retry policy.

See `examples/bake_then_verify.ork.yaml`.

## Fan-out (`each:`)

A **fan-out** is one task that runs once per element of an array: one
durable **item** per element, each its own activity with its own commit,
attempts, retries, timeout, logs and artifacts. It is one node of the DAG —
its dependents wait for every item — and the run's history carries one entry
per item, so the number of items is bounded by the author, up front.

```yaml
tasks:
  - id: list
    uses: ghcr.io/acme/list-parts:v1      # writes {"parts": [...]} to values.json
  - id: convert
    uses: ghcr.io/acme/convert:v3
    needs:
      - list
    each:
      over: '{{ .tasks.list.output.parts }}'   # required: one reference to an array
      as: part                                 # optional, default "item"
      max_items: 500                           # required: the most items this task may expand
      max_parallel: 8                          # optional: at most 8 items at a time
    with:
      src: "{{ .each.part.uri }}"
      label: "part {{ .each.index }} of {{ .each.count }}"
  - id: merge
    uses: ghcr.io/acme/merge:v1
    needs:                 # stages every item of convert as files
      - convert
```

`each:` takes four keys, and three more for a fan-out over an artifact's
lines (below):

- `over` — **required** unless `over_artifact` is set: exactly one template action naming an array, in one
  of four shapes and nothing else:

  | Shape | Reads |
  | --- | --- |
  | `{{ .inputs.NAME }}` | a declared input of `type: array` |
  | `{{ .inputs.NAME.KEY… }}` | an array under keys of a declared `type: object` input |
  | `{{ .tasks.ID.output.KEY… }}` | an array in an upstream task's `values.json` |
  | `{{ index .inputs "NAME" "KEY" … }}` / `{{ index .tasks "ID" "output" "KEY" … }}` | either, for an id or key a Go template field cannot spell |

  Every name is snake_case, so `.tasks.ID` and `.inputs.NAME` read without
  `index` for every valid name: `{{ .tasks.list_parts.output.parts }}`. The
  `index` form stays for an id or key a Go template field cannot spell (a
  value that is not a name): that is `text/template`'s rule. Text around the
  action, a pipeline, a function other than `index`, a variable and a
  non-literal `index` argument are refused. A `.tasks` source must be in the task's `needs:` closure.

  The array is **counted once**, when the run reaches the task, and the count
  is recorded in the run's history: a retry, a replay or a later reader never
  re-counts it. An **input** array travels inside every item's activity input
  (the run input is part of it), so it counts against every item's input
  bound below; a large array belongs in an upstream task's `values.json`,
  where it costs each item one reference.
- `as` — the name an item is bound to under `.each`: `^[a-z][a-z0-9_]*$`,
  at most 64 bytes, never `index` or `count`. Absent means `item`.
- `max_items` — **required**, from 1 to 10,000. More elements than this
  fail the task `EACH_TOO_MANY_ITEMS` before any item runs. The sum of
  `max_items` over every fan-out of one Orkflow is at most the deployment's
  `engine.each_max_items` (`ORK_EACH_MAX_ITEMS`, `docs/DEPLOY.md` §1): 1,000
  by default, which a deployment lowers, or raises up to the built-in 10,000
  with continuation on. A run's items are not bounded by one history: a run
  carries on into a fresh history transparently (`engine.continuation.*`).
  The bound is still declared up front and enforced before anything runs,
  and it sets the per-item bounds below.
- `max_parallel` — at most this many items run at once; absent or `0` means
  no bound of the task's own (the pool's Orkers are the bound).
- `on_item_failure` — `fail_fast` (the default) stops the fan-out at its
  first item that fails for good; `continue` runs every other item and then
  fails it. See "When an item fails" below.
- `max_failed_items` — with `on_item_failure: continue` only, 1 to
  `max_items` − 1: the fan-out fails fast once more than this many items have
  failed.

**Inside an item.** A fan-out's `with:` may read `.each.<as>` (the element,
and keys under it), `.each.index` (0-based) and `.each.count`; the element is
also in `task.json` as `each.item`, with its exact JSON text, beside
`each.index`, `each.count` and `each.as` (`docs/OCI_ACTIVITY_CONTRACT.md`
§3.2). Every item has its own `idempotencyKey`,
`{namespace}/{run}/{task}/{index}`, unchanged across that item's retries.
`.each` is legal nowhere else: not in `condition:` (evaluated once, before the
items exist) and not in a task without `each:`.

**Downstream, items are files.** A task that names a fan-out in its **own**
`needs:` finds every item's values at
`/orkstack/input/upstream/<task>/<item>/values.json` and its artifacts at
`/orkstack/input/artifacts/<task>/<item>/<name>`, `<item>` zero-padded to five
digits so a sorted listing is item order; `task.json`'s
`inputs.eachUpstream` says how many there are, including zero. A transitive
dependent gets nothing staged — name the fan-out in `needs:` to read it. No
template may read a fan-out (`.tasks.<fan-out>` or `artifact "<fan-out>/…"`):
N items have no single value to substitute.

**Per-item bounds.** With `S` the Orkflow's declared total (the sum of its
`max_items`), every item is held to bounds derived from `S` alone, so they are
known at create and identical on replay:

| Bound | Value | At S = 1000 | At S ≤ 64 | More than 1,024 items (floor applies) |
| --- | --- | --- | --- | --- |
| activity input (`with:`, run input, upstream refs) | `min(values_max_bytes, max(16 MiB / S, 16 KiB))` | 16 KiB | 256 KiB | 16 KiB |
| output artifacts per item | `min(artifact_max_count, 16384 / S)` | 16 | 256 | `16384 / S`: 1 at 10,000 |

The 16 KiB floor is pinned by a run that carries on into fresh histories
(the default); a deployment with continuation off cannot declare more than
1,000 items, where the floor never binds. The artifact bound keeps a run's
fan-outs to 16,384 workload artifacts in total, however many items they
declare.

Creating an Orkflow refuses a fan-out whose own `with:`, `env`, `secrets` and resources
already exceed the input bound; the run input and upstream references are
checked per item when the run reaches it (`INPUT_TOO_LARGE`, naming the item).

**Failure is fail-fast by default** (`on_item_failure: fail_fast`). The first
item that fails — after its own retries —
fails the task with that item's error, prefixed `item 97 of 120 failed:`, and
the run with it; items in flight are cancelled, and items never dispatched
end `CANCELED` without running. An item retries alone: its siblings' commits
stand. The run fails after its failure handlers; an `any_failed` handler of the
fan-out is handed the node's error (`item 97 of 120 failed: …`) and no item
files. A `none_failed` fan-out whose `each.over` task did not succeed fails
`EACH_OVER_MISSING`: such a fan-out reads its array from an input or from a
task that always runs.

#### When an item fails: `on_item_failure: continue`

```yaml
each:
  over: "{{ .inputs.files }}"
  max_items: 500
  on_item_failure: continue
  max_failed_items: 20   # optional: fail fast once more than 20 have failed
```

With `on_item_failure: continue`, an item that fails for good — after its
own retries — stops nothing: every other item still runs, and the node stays
`RUNNING` until the last one ends, so the run's other tasks keep starting.
Once every item has ended, a fan-out with a failed item fails with the
lowest-index failed item's code, category and retry state, its message
`3 of 500 items failed; item 7: …`, and the run fails with it exactly as for
any failed task: its failure handlers run, and it ends `FAILED` with that
reason.

`max_failed_items: N` (1 … `max_items` − 1, only with `continue`) bounds the
failures: at the failure after the N-th, the fan-out fails fast as
`fail_fast` does — items in flight are cancelled, items never dispatched end
`CANCELED` — with the lowest-index failed item's reason and the message
`more than max_failed_items 20: 21 of 500 items failed; item 7: …`. An item
cancelled by the run's own cancel, or by the bound, is not counted.

A failure handler that names a `continue` fan-out in its own `needs:` gets
the succeeded items' files, staged at their own indices
(`input/upstream/<task>/<00000>/`), and `inputs.eachUpstream[].failed`, the
ascending indices of every item that did not succeed — failed, cancelled or
never dispatched — which have no directory. A dependent that is not a
failure handler is skipped, as for any failed task; a `fail_fast` fan-out's
handler still gets no item files and no `failed`. The default compiles to
the definition a fan-out without the key has: `on_item_failure: fail_fast`
and no `on_item_failure` have one digest.

A fan-out's own row fails, before any item runs, with one of:
`EACH_OVER_MISSING` (the array's source is absent), `EACH_OVER_NOT_ARRAY` (it
is not a JSON array, or the committed `values.json` is not JSON) and
`EACH_TOO_MANY_ITEMS` (more elements than `max_items`) — all
`ContractViolation`, never retried — or `EACH_EXPANSION_FAILED`
(`InfrastructureError`: the committed array could not be read, was larger
than the values bound, or did not match its recorded digest). `INVALID_EACH`
is reserved for a hand-built definition the compiler would have refused.

**Not supported:** a fan-out may not be pinned (`pin:`) — N concurrent items
writing one `/orkstack/shared` multiplies the hazard of "A pin imposes no
ordering" — may not fan out over another fan-out or name one in `needs:` (no
nesting, no matrix: a second dimension is a task that writes the flattened
array), and an awaited or composed task may not declare `each:`. There is no
per-item condition: `condition:` gates the whole node once, and an array that
must be filtered is filtered by the task that writes it.

`orkctl run get` shows a fan-out as one row with a progress count;
`--expand <task>` lists its items, and `run logs`, `run artifacts`,
`run artifact download`, `run artifact provenance`, `run attempts`,
`run timing`, `run inspect`, `run evidence export` and `task run` take
`--item N`. The run page draws
one card with a cell per item. See `examples/each_fan_out.ork.yaml`.

### Fan-out over an artifact's lines (`over_artifact:`)

A fan-out may instead run one item per line of a file an upstream task
wrote, however large: the lines never pass through the run's history or a
`values.json`.

```yaml
tasks:
  - id: list
    uses: shell
    with:
      op: exec
      command:
        - sh
        - -c
        - "find /data -name '*.csv' | jq -R -c '{path: .}' > /orkstack/output/artifacts/files.jsonl"
  - id: convert
    uses: ghcr.io/acme/convert:v3
    needs:
      - list
    each:
      over_artifact: list/files.jsonl
      format: jsonl
      as: file
      max_items: 5000
      max_parallel: 64
    with:
      src: "{{ .each.file.path }}"
```

- `over_artifact` — `<task>/<name>`, an artifact a task in this fan-out's own `needs:` records, or `_inputs/<name>`, an artifact input of this Orkflow. Exactly one of `over` and `over_artifact`.
- `format` — required with `over_artifact`: `jsonl` (each line one JSON value) or `lines` (each line a string).
- `batch` — optional: one item per batch of this many consecutive non-empty lines, 1 to 10,000; absent or `1` is one line per item.

The producer may not be a fan-out, an awaited or a sleeping task. A composed
task is one: its artifacts are those its child returns (`outputs:`), and one
the child does not return is refused when the Orkflow is created. An artifact
input (`_inputs/<name>`, see "Passing artifacts to a child run") is declared by
this Orkflow and needs no task, so such a fan-out may start with the run; a run
that did not receive it starts no task (`CHILD_INPUT_ARTIFACT_MISSING`). No
template of the fan-out may read the source (`artifact "list/files.jsonl"`): it
is never staged, and each item receives only its own line or batch. In both
cases the run has claimed the object before its lines are read, so it outlives
the run that produced it for as long as this run needs it.

**Lines.** A line ends at an LF; one CR right before it (or at the end of the
file) is removed, and a last line without an LF counts. Empty lines are
skipped and counted toward nothing; in `jsonl` a line of only whitespace is
refused, in `lines` it is a line. A byte-order mark at the very start is
skipped. Every line must be UTF-8. In `jsonl` a line is any JSON value,
decoded strictly (duplicate keys refused); in `lines` it is the line's text as
a JSON string. A line is at most the run's `values_max_bytes` (256 KiB by
default). Item `i` holds the `i`-th non-empty line, in file order.

**Indexing.** Usually the Orker that runs the producing task builds the index
as it commits the artifact, from the file it has just written, and the
fan-out expands from it with no index of its own (its `TASK_SCHEDULED` says
the lines "were indexed as task … committed them"). When the producer built
none — its result was a memo hit or an adopted commit, its Orker could not
build it, or a line is invalid — the fan-out indexes the lines itself: when
the run reaches the fan-out, one Orker of its pool reads the
source once — every byte held to the producer's committed SHA-256 — checks
**every** line and writes an immutable line index beside the fan-out's commit
(`docs/STORAGE.md`, "Line indexes"); the node shows `RUNNING` and "indexing"
meanwhile. An invalid line anywhere fails the node `EACH_LINE_INVALID` before
any item starts, naming the line; more items than `max_items`
`EACH_TOO_MANY_ITEMS`; a source larger than the most a fan-out of `max_items`
items can read `EACH_SOURCE_TOO_LARGE`, without reading it (the limit counts
bytes, so long runs of empty lines count too); a source whose bytes are not
the committed ones `EACH_EXPANSION_FAILED`. An empty file is zero items. The
index holds an Orker slot while it runs, like a task (`docs/DEPLOY.md`). It
gets 5 attempts, each retried on any Orker of the pool; a store outage and an
Orker stopped or lost while it indexes each spend one, because the index is
not a task and no interruption budget covers it. Drain an Orker before
stopping it while lines are being indexed (`orkctl orker drain`).

**Inside an item.** `.each.<as>`, `.each.index` and `.each.count` are as for
an array; `task.json`'s `each.item` is the line's value and `each.lines` says
where it came from (`docs/OCI_ACTIVITY_CONTRACT.md` §3.2).

**Batches.** With `batch: K` (K ≥ 2) an item is K consecutive non-empty lines
— item `i` holds lines `i·K … (i+1)·K − 1`, the last item fewer — and
`max_items` counts items, so a fan-out reaches up to `max_items × K` lines. A
batched item has no single value: `as:` is refused, `with:` may read only
`.each.index` and `.each.count`, and the item reads its lines from the
read-only file `/orkstack/input/each/lines.jsonl` (`format: jsonl`) or
`/orkstack/input/each/lines.txt` (`format: lines`): each line as the source
holds it, without its CR, one LF after each, empty lines left out. A batch
whose lines span more than 64 MiB fails `EACH_BATCH_TOO_LARGE`; lower `batch`.

**Memo.** A cached lines fan-out's item key holds its line's value (or its
batch's file), the format, the batch, the item's index and the count — not the
source's digest — so an item whose line and position are unchanged hits.
`task.json`'s `each.lines` (`line`, `first`, `sizeBytes`, the source digest)
then describes the run that computed the result: caching a lines fan-out
asserts the result does not depend on them. See `examples/each_lines.ork.yaml`.

## Composition (`uses: orkflow:`)

A task may name another Orkflow instead of an image. Such a **composed task**
starts a **child run** of that Orkflow — its own run id, history, logs,
commits, events and archive record, linked to its parent by its origin
(`parent-run <parent id>`, the composed task and both Orkflows) — and waits for it. It reaches no Orker.

```yaml
tasks:
  - id: build
    uses: ghcr.io/acme/build:4
  - id: release
    uses: orkflow:deploy-block@2.1.0      # version REQUIRED, never floating
    needs:
      - build
    with:                                  # the child run's input
      image: '{{ .tasks.build.output.image_digest }}'
  - id: announce
    uses: shell
    needs:
      - release
    with:                                  # the child's outputs, read as values
      op: exec
      command:
        - echo
        - "shipped {{ .tasks.release.output.digest }}"
```

- **One pinned version.** `orkflow:<name>@<version>` — the version is
  required (`orkflow:<name>` alone is refused, naming the versions that exist);
  it is resolved at create **in this Orkflow's own namespace**, and its
  definition digest is stamped into this Orkflow's definition, so this
  version pins the child's exact bytes and, through them, every descendant's.
  A version pointer never moves a running parent; `uses:` cannot be a
  template — a child is never chosen by input.
  `orkflow:<namespace>/<name>@<version>` composes another namespace's
  Orkflow, and only one whose `shared_with:` admits this Orkflow (see
  "Sharing across namespaces"). The pinned digest is what keeps one team's
  create from breaking another team's run: a new version of a shared Orkflow
  changes nothing for a parent that pinned an older one.
- **What it may carry:** `id`, `needs`, `condition`, `join`, `uses`, `with`
  and `artifacts` (see "Passing artifacts to a child run").
  `command`, `env`, `secrets`, `identities`, `credentials`, `resources`, `network`, `devices`, `pool`, `pin`,
  `retry`, `timeout_seconds`, `cancellation_grace_period_seconds`,
  `run_as_orker_user`, `each`, `await` and `cache` are refused by name: the
  child's own tasks declare where and how they run (and may be cached). There
  is no retry or timeout of the child as a whole: a run id is single-use, so a
  retried child would need a new identity, and a timeout would stop the child
  without running its workflow code.
- **`with:` is the child's input**, rendered by the **engine**: values, and
  strings from templates. It reads `.inputs.<declared>` and its `needs:`
  closure like any `with:`, but the Orker's helpers (`artifact`, `env`, `sh`)
  are refused — `with:` carries values, never files; a file reaches the
  child through `artifacts:`. Creating the Orkflow checks it against the
  child's declared `inputs:`: a required input missing is an error, an
  undeclared key or a literal of the wrong type a warning.
- **The task's values are the child's declared outputs** (`outputs:`), every
  value a string, stored as this task's `values.json` — so a downstream
  container reads them exactly as it reads any upstream's, at
  `/orkstack/input/upstream/<id>/values.json`. A child that declares none
  gives `{}`. Creating the Orkflow refuses a read of an output the child does not declare.
- **Failure and cancellation.** A failed child fails the composed task with
  `CHILD_RUN_FAILED` and the child's own failure category, naming the child
  run; a child cancelled on its own cancels the parent; a cancelled parent
  cancels its running children and waits for them to end; a parent
  terminated from outside asks its children to cancel, so no child is left
  running. A composed task is never retried: its child's tasks carry their
  own retries and timeouts. A failed child fires the parent's `any_failed`
  handlers after the child's own handlers ran, and the parent fails after
  them; a composed failure handler starts its child in a failing parent
  (compensation as a reusable Orkflow). The composed task's other codes:
  `CHILD_INPUT_RENDER_FAILED` and `CHILD_INPUT_TOO_LARGE` (`ContractViolation`:
  the child's input could not be rendered, or exceeds the values bound), and
  `TEMPLATE_BUDGET_EXCEEDED` when its templates pass the template limits;
  `CHILD_INPUT_UNAVAILABLE` (an upstream value could not be read),
  `CHILD_START_FAILED`, `CHILD_RUN_TERMINATED` and `CHILD_VALUES_UNSTORED`
  (all `InfrastructureError`); and `CHILD_RUN_CANCELED` (`Cancelled`, status
  `CANCELED`). `INVALID_COMPOSITION` is reserved for a hand-built definition
  the compiler would have refused.
- **Bounds.** Composition is acyclic and at most `ORK_COMPOSE_MAX_DEPTH`
  levels deep (default and ceiling 4; a run is level 0). The whole tree is
  planned at the parent's submit — its pools, secret policy, image policy and
  fan-out cap — and a submission the deployment can no longer plan (a child
  deleted, a cap lowered, a pool forbidden) is refused before anything starts.
  Deleting an Orkflow is never refused for its callers' sake: a parent whose
  child is gone is refused at its next submit, naming the child, and
  `orkctl orkflow callers` is the read that answers "who uses this". Every
  definition of the tree travels in the run's plan, which is bounded by
  256 KiB. Admission (`hold`, `max_running`) and budgets are decided once, at
  the parent's submit: a child is never refused by them, because refusing it
  would fail a run already accepted. Children do count toward `max_running`,
  and their attempts are usage of the namespace.
- A child's callback awaits get tokens that are disclosed to no one: resolve
  them with `orkctl run resolve <child-run> -t <task>` or on the child
  run's page.

`orkctl run get <run> --tree` prints every child run under its parent, and
`orkctl run list -F origin.kind=PARENT_RUN -F origin.id=<run>`
lists one parent's children; a
child is read, watched and cancelled on its own id. `orkctl run logs` points a
composed task at its child's logs, and `orkctl task run` refuses one by name.
See `examples/notify_block.ork.yaml` and `examples/approval_gate.ork.yaml`.

### Passing artifacts to a child run

A child Orkflow declares a file it needs as an input of `type: artifact`,
and a task of the child reads it as `{{ artifact "_inputs/<name>" }}`:

```yaml
name: train
version: 1.0.0
inputs:
  dataset:
    type: artifact
    required: true
tasks:
  - id: fit
    uses: ghcr.io/acme/fit@sha256:…
    with:
      data: '{{ artifact "_inputs/dataset" }}'
```

A composed task binds each artifact input of its child with `artifacts:`,
the input's name to `<task>/<name>`, an artifact a task of this run records:

```yaml
tasks:
  - id: build
    uses: ghcr.io/acme/build-dataset@sha256:…
  - id: train
    uses: orkflow:train@1.0.0
    needs:
      - build
    artifacts:
      dataset: build/dataset.tar.gz
```

- **A reference, never a copy.** When it starts the child, the engine finds
  the artifact in the producer's recorded result, checks the object is still
  in object storage, and passes the child a reference to it: the same object,
  URI and SHA-256. The child's `Run.input_artifacts` lists what it received.
- **Only the tasks that name it get it.** A task of the child receives
  `_inputs/<name>` only when its `with:` names it literally; the Orker stages
  it at `/orkstack/input/artifacts/_inputs/<name>`, and it is listed in that
  task's `task.json`. A task that names no `_inputs` receives none, and a
  container that reads the path without naming it finds nothing. Which tasks
  receive which inputs is decided when the Orkflow is created, so an Orkflow
  with artifact inputs writes every `artifact` argument as a literal.
- **Forwarding.** A composed task of the child may bind `_inputs/<name>` to
  its own child's input; the engine passes the same reference on, and nothing
  is staged for it.
- **What a binding may name:** a task in the composed task's `needs:` closure
  that records artifacts — not an awaited, sleeping or fan-out task — or
  `_inputs/<name>` for an artifact input of this Orkflow. It is a literal,
  never a template. Rules 55 and 56 list the rest.
- **When it is missing.** A binding whose producer recorded no artifact of
  that name, or whose object has left object storage, fails the composed task
  `CHILD_INPUT_ARTIFACT_MISSING` (`ContractViolation`) and starts no child; an
  object store that cannot be read fails it `CHILD_INPUT_UNAVAILABLE`
  (`InfrastructureError`).
- **Getting artifacts back.** A child returns files through artifact outputs
  (see "Outputs"). The composed task records each as its own artifact under
  the output's name, a reference to the child's object, never a copy, so a
  downstream task of the parent reads it as `{{ artifact "<task>/<output>" }}`
  and finds it at `/orkstack/input/artifacts/<task>/<output>`, like any
  upstream's. The parent claims the objects first; a claim that cannot be
  written fails the composed task `CHILD_OUTPUTS_UNCLAIMED`
  (`InfrastructureError`), and the child is not run again.
- **No client passes them.** A run of an Orkflow with an artifact input is
  started by a composed task, or by an event source whose `artifacts:` binds
  its message's parts ([EVENT_SOURCES.md](./EVENT_SOURCES.md)). Such a run
  that is run again receives the same artifacts, by reference, or is refused
  `INPUT_ARTIFACT_UNAVAILABLE` where one is gone. A submit, a
  schedule or a trigger is refused with `ARTIFACT_INPUT_UNSUPPORTED`, and so
  is creating or updating a schedule or a trigger to start one, and making
  such a version current while a schedule or a trigger follows current.

### Sharing across namespaces

An Orkflow is closed to every other namespace unless its own definition says
otherwise. `shared_with:` lists who in other namespaces may compose this
version, and composition is the only way across: a submit, a schedule and a
trigger run only their own namespace's Orkflows.

```yaml
apiVersion: orkstack/v1
kind: Orkflow
namespace: platform
name: deploy
version: 1.2.3
shared_with:
  - namespace: "*"            # every Orkflow of that namespace, or `"*"` for every namespace
  - namespace: payments
  - orkflow: search/release   # one Orkflow of another namespace, written `<namespace>/<name>`
tasks:
  - id: ship
    uses: ghcr.io/acme/deploy@sha256:...
```

```yaml
apiVersion: orkstack/v1
kind: Orkflow
namespace: search
name: release
tasks:
  - id: deploy
    uses: orkflow:platform/deploy@1.2.3
```

- **Three levels.** `namespace: "*"` admits every Orkflow of every namespace;
  `namespace: <ns>` every Orkflow of that namespace; `orkflow: <ns>/<name>`
  that one Orkflow, in any of its versions, and nothing else of its
  namespace. Each entry has exactly one key, and a call within one namespace
  never needs one.
- **Part of the version.** `shared_with:` is in the definition digest, so a
  version is shared exactly as it was created, and a new version is how its
  owner changes who may call it. A parent pins the version it composes, so
  its own create and every one of its submits read that version's list. A
  namespace is named, not bound: a namespace deleted and created again under
  the same name is admitted as before.
- **Who the caller is.** The caller is the Orkflow that writes the `uses:`,
  at every depth. A child that composes further is checked against each of
  its own children's lists, and an unqualified `uses:` inside a shared
  Orkflow resolves in that Orkflow's own namespace, where it needs no entry.
- **Where it is checked.** At validate and create, with the composing file in
  hand (`tasks[i].uses`, `ORKFLOW_NOT_SHARED`), and again at every submit
  that plans the child, before a run id is minted (`ORKFLOW_NOT_SHARED`).
  The decision — which entry admitted the call — is pinned in the child's
  plan.
- **Whose rules a child follows.** A child run of a shared Orkflow runs in
  the parent's namespace, and under that namespace's pools, secret policy,
  image policy, retention, telemetry and fairness, exactly as its own
  Orkflows do. It is listed, counted and archived there; `orkctl run get` and
  the run page say which namespace the Orkflow is from. Because a shared
  Orkflow was written for another namespace's secrets, a namespace whose
  `allowed_secrets` is empty (unrestricted) refuses one that names any
  secret (`FOREIGN_SECRETS_UNBOUNDED`): list the sources it may read first.
  Its cached tasks never share a memo with the owner's own runs, nor with
  an Orkflow of the same name in the parent's namespace.
- **Who uses it.** `orkctl orkflow callers` reads one namespace, so it lists
  no caller of another namespace; there is no index to read across them.
  Deleting a shared Orkflow is never refused for a caller's sake: a parent
  that composed it is refused at its next submit, naming the child and its
  namespace. Its runs are another matter: `orkctl orkflow delete` reads every
  namespace a stored version was shared with (every namespace for
  `namespace: "*"`) and is refused while a child run of it there is active or
  finished within the last 24 hours, as it is for the owner's own runs, naming
  each namespace and its count.
- **How its runs are counted.** A child run of a shared Orkflow is counted in
  the namespace it ran in, and stats, failure fingerprints, the flake index,
  usage and cache usage group it by owner and name (`platform/deploy`), apart
  from that namespace's own Orkflow of the same name ([STATS.md](STATS.md)).
  A run list's `orkflow_name` filter selects the namespace's own Orkflow.
- **Running it again.** A child run of a shared Orkflow is run again through
  its root run: running the child itself again is refused
  (`SHARED_ORKFLOW_NOT_ROOT`), because nothing starts another namespace's
  Orkflow as a root run.

In `asserted` mode, the default, `shared_with:` is a guardrail between
cooperating teams, not access control: it is checked against what the
composing definition says it is, and a principal is asserted, never verified
([SECURITY_MODEL.md](SECURITY_MODEL.md)). With `auth.mode: enforce`, who may
create the composing Orkflow is the access document's decision
([ACCESS.md](ACCESS.md)).

## Caching (`cache:`)

A task may declare `cache:` to reuse the result of an identical earlier run:

```yaml
  - id: featurize
    uses: ghcr.io/acme/featurize:3.1
    needs:
      - fetch_data
    cache:
      enabled: true          # required: the opt-in, and the author's assertion of purity
      ttl_seconds: 86400     # optional: 0/absent = the deployment's cap (ORK_CACHE_MAX_TTL)
      scope: orkflow         # optional: orkflow (default) | namespace
```

**Marking a task cached asserts that it is a pure function of what it is
given; OrkStack cannot verify that, and a task with external side effects must
not be cached — a hit skips them.** Caching makes execution rarer, never
exactly-once.

When an attempt of a cached task starts, the Orker — after the commit check
and the image policy, and after staging the upstream `values.json` files the
render needs, but before any artifact download, secret, image pull or
container — computes a **memo key**: the SHA-256 of exactly what the task is
and is given. It looks for a **memo** under that key: a small pointer to a
`commit.json` another run already durably wrote.

- **Hit.** The memo is readable, unexpired, and points at a commit that still
  exists with the recorded digest, whose value and artifact objects still
  exist and fit this run's limits. The Orker writes **this run's own**
  `commit.json`, whose value and artifact *references* are the source's
  content-addressed objects, and reports success. No image is pulled, no
  secret is read, no container runs. `orkctl run get` labels the task
  `SUCCEEDED (cached)` and names the run that produced the result.
- **Anything else is a miss, never a failure** — the task runs, and the reason
  is recorded on the attempt (table below). After a fresh commit the Orker
  writes (best-effort) the memo for the next run.

### What the key covers

| Component | Value |
|---|---|
| `image` | the pinned index digest |
| `command` | SHA-256 of the command (`[]` when empty) |
| `env` | SHA-256 of the environment (`{}` when empty) |
| `secrets` | SHA-256 of every secret's name and source and, for a secret from a provider, its `grant` and `ciphertext` — **never a value** |
| `network` | `default` or `none` |
| `run_as_orker_user` | `true` or `false` |
| `config` | SHA-256 of the exact `config.json` bytes (every rendered `with:` value) |
| `run_input` | SHA-256 of the exact `run.json` bytes |
| `inputs` | SHA-256 of every staged input file's container path, name and content digest, and every fan-out upstream's item count |
| `item`, `item_as`, `item_index`, `item_count` | for one item of a fan-out: its value, the name it is bound to, its position and the array's length |
| `profiles` | for a task naming `devices:`: SHA-256 of each profile's name, the identity its run pinned and the Orker's `revision` of it; absent for every other task, whose key is unchanged |
| `identity` | for a task that holds an identity, a credential or a secret through a grant: SHA-256 of its identities, credentials and the grants they use as its run was admitted with them, so a result made as one principal is never another's, nor a task's that holds none; absent for every other task, whose key is unchanged |

The key document also names the namespace, the scope, the task id and — under
`orkflow` scope — the Orkflow's name. A task of a shared Orkflow composed from
another namespace adds the namespace that owns it (`orkflow_namespace`), so it
never shares a memo with the owner's own runs or with an Orkflow of the same
name in the running namespace; for every other task the document is unchanged.

| Not in the key | Why |
|---|---|
| run id, idempotency key, attempt, pool, trace | coordinates of *this* execution |
| `task.json`'s run context (`run.createdAt`, `run.origin`, `task.ownAttempt`, …) | a cached task's `task.json` leaves the run's values out; one templated into `with:` is in `config` |
| `orkflow_version`, definition digest | they cover every task: editing another task must not invalidate this one's memo |
| the Orkflow name, under `namespace` scope | that is what namespace scope means |
| `timeout_seconds`, `cancellation_grace_period_seconds`, `retry`, `needs`, `condition`, `pool`, `cache:` itself | they decide whether, where, how long and how often a task runs, not what it computes |
| `limits` | deployment configuration; a source that no longer fits is refused at hit time (`SOURCE_OVER_LIMITS`) |
| resources, platform, delivery | facts about the host that ran it |
| secret **values** | a value never enters a key; rotating a secret does not invalidate a memo (creating the Orkflow warns, and says how to purge) |
| upstream artifact **URIs** | a URI names the producing run; the digest is what the workload reads |

Three consequences, stated rather than discovered:

- **Editing another task does not touch this task's key** — the key is built
  from the task's own definition and inputs, never the whole Orkflow's digest.
- **The run input is in the key.** `run.json` is a file the workload may read,
  so a run whose input changes misses every cached task, even one whose
  `with:` ignores that input. `orkctl run again` keeps the input and hits.
- **A fan-out item's position is in the key.** Items of an unchanged array
  hit; an array that grows by one element misses every item.

Render an upstream artifact with `artifact "<task>/<name>"` (a path), never
its `uri`: a URI names the producing run, so a `with:` that renders it misses
whenever that run changes.

### Miss reasons

| Token | Meaning |
|---|---|
| `MEMO_ABSENT` | no memo for this key |
| `MEMO_UNREADABLE` | the memo could not be read (store error, corrupt, unknown schema, or the 30 s lookup bound passed) |
| `MEMO_MISMATCH` | the memo stored at this key describes another key, namespace, scope, task or Orkflow, or the Orker's namespace guard (`ORK_ORKER_NAMESPACES`) refused to read it |
| `MEMO_EXPIRED` | the memoized result is older than the task's effective TTL |
| `SOURCE_COMMIT_GONE` | the run that produced the result was retired; its commit is gone |
| `SOURCE_COMMIT_CHANGED` | the commit's stored bytes no longer hash to the digest the memo recorded |
| `SOURCE_COMMIT_UNREADABLE` | the commit could not be read or decoded |
| `SOURCE_COMMIT_MISMATCH` | the commit is not this task's result (namespace, task, run, time, image digest, a non-zero exit, Orkflow), or the Orker's namespace guard (`ORK_ORKER_NAMESPACES`) refused it as another namespace's |
| `SOURCE_OVER_LIMITS` | the result does not fit this run's limits (values, artifact count or size, commit size) |
| `SOURCE_OBJECT_UNAVAILABLE` | the committed `values.json` is gone or corrupt, or an artifact object is gone |
| `INPUT_UNHASHED` | an input reference carries no digest, so no key could be computed (no memo is written) |
| `MEMO_STORE_ABSENT` | the Orker has no memo store |

### TTL, scope and bypass

- **TTL.** A memo is reused only while its result is younger than the task's
  `ttl_seconds`, measured from when the result was committed, and never older
  than the deployment's `ORK_CACHE_MAX_TTL` (default 168h): `0` or absent means
  the cap. Changing a TTL invalidates nothing.
- **Scope.** `orkflow` (the default) — reused by runs of the same Orkflow;
  `namespace` — reused by any Orkflow of the namespace whose task of the same
  id computes the same key. A memo never crosses namespaces.
- **`--no-cache`.** `orkctl run submit --no-cache` (and `run again`, and the
  submit panel's *Ignore cached results*) runs every cached task's container
  and refreshes its memo. It applies to the whole tree, child runs included.
- **A resume.** A cached task or item that succeeded before and that a resume
  runs again reads no memo, which would hand back the result it runs again to
  replace; its new result refreshes the memo.
- **A memo is a pointer, deletable at any time.** `orkctl cache purge` — or
  deleting the whole `metadata/memo/` prefix — changes no result, only whether
  the next run's containers run. `orkctl cache stats` reports the hit rate and
  the memos stored; both are derived on read.
- **Where it does not apply.** A pinned task, an awaited task and a composed
  task cannot be cached (rules 36, 15, 27); a child Orkflow's own tasks may be.
  `orkctl task run` and `orkctl activity test` never read or write a memo.
  Nothing a container sees changes.
- **No selective keys.** A task cannot exclude a run input, an item's position
  or a variable from its key: each such knob would let a wrong result be
  served silently.
- **No automatic reclamation.** Nothing deletes memos but `orkctl cache purge`
  and a bucket lifecycle rule on `metadata/memo/` (`docs/STORAGE.md`); a memo
  whose source run was retired simply misses.
- **No per-trigger or per-schedule bypass.** An Orkflow whose runs must never
  reuse a result declares no `cache:`.

See `examples/config_from_git.ork.yaml`.

## Templating

A task's `with:` values and `condition:` are Go `text/template` templates, as
are `outputs:` values and `each.over` (one reference, see "Fan-out"). Every
other key — `command`, `env`, `uses` included — is literal. A literal `{{` in
`with:` is written `{{ "{{" }}`. A value that begins with `{{` is quoted
(`'{{ .inputs.x }}'`): unquoted, a scalar starting with `{` is a YAML flow
mapping, not a template — the quotes are YAML's, not JSON. The context:

- `.inputs.<name>` — the submitted input, after defaults.
- `.tasks.<id>.output.<field>` — a succeeded ancestor's `values.json`.
- `.tasks.<id>.artifacts` — (`with:` only) the ancestor's artifact references;
  prefer the `artifact` helper.
- `.each.<as>`, `.each.index`, `.each.count` — one fan-out item (see
  "Fan-out").
- `.run.…` and `.task.…` — the run's origin, times and composed lineage, and
  the task's own attempts (see "The run and the task").
- Helper `artifact "<taskId>/<artifactName>"` — resolves to a **local path** the
  Orker has materialized before the task runs.
- Helper `env "<NAME>"` — reads an environment variable of the **Orker**, only
  when it is listed in `orker.env_allowlist` (`ORK_ORKER_ENV_ALLOWLIST`).
- Helper `sh <value>` — quotes a rendered value for an explicitly requested
  shell boundary.

There are exactly these three helpers, plus Go's built-in functions (`eq`,
`ne`, `lt`, `and`, `or`, `not`, `index`, `len`, `printf`, …), except in a
`condition:` (below). A template may
read only the task's `needs:` closure (`outputs:` excepted); referencing any
other task is a compile-time error. Past a join, an ancestor may be absent
(see "Joins and failure handlers"). A template that reads a key nobody
supplied fails the task `RENDER_FAILED`; every rendered value is a string.

A `condition:` is evaluated by the **engine**, once, before the task starts:
it sees `.inputs`, `.tasks.<id>.output` and four parts of `.run` (see "The
run and the task"). A condition is a boolean expression, so it may call only
`eq`, `ne`, `lt`, `le`, `gt`, `ge`, `and`, `or`, `not`, `index`, `len` and
`slice`, with `if`, `else`, `with` and variables around them. It may not use
`range`, `define`, `template`, `block`, a helper, or any other function
(`printf`, `print`, `js`, `html`, `urlquery`, `call`), and no call may take more
than 64 operands, a piped value included: create and validate
refuse it, and when an Orkflow stored before this rule meets one the run
fails, naming it (the task is `CONDITION_FAILED` where a failure handler is
declared). A condition may print at most 64 KiB, and does a bounded amount
of work: at most 16,384 steps, sixteen for each operand of a comparison or
`index`, and 4 MiB of text read by them (a map or list that is printed, or
that `eq` or `ne` cannot compare, counts as its printed size plus 12 bytes for each list element and 100 for each map entry), or it fails
with `template exceeded its work budget`. The conditions of one Orkflow may hold at
most 256 KiB of text in all, each task that declares one counting its own copy
(a YAML alias too): create and validate refuse more, and a stored Orkflow over it
is not refused again but meets the next limit. The conditions of one run also
share a pool, at one time (the ones a single wake-up of the run evaluates, so whether a run meets the limit can depend on when its tasks finish; a plan applies each condition's own limits only): 1,048,576
steps and 32 MiB of text work, which parsing draws on at 32 bytes for each byte of a
condition's text, three times over the first time the run sees that text (a condition with no `{{` costs nothing). A condition
that meets the pool dry fails as above, saying that the conditions evaluated together
have used the work they share. A task that the run's in-flight cap, or a run
that is carrying on, holds back is not asked its condition until it is about to
start; its join policy is, at once. (A document of 4,000 tasks may therefore
carry no more than about 64 bytes of condition on each.)
The limits have no version gate: a run that began before them meets them on its
next condition.

**Limits on every template.** A template, in any field, may be at most 64 KiB
(65,536 bytes); a longer one is refused before it is parsed
(`template too long`). The templates of one `with:`, `outputs:` or key may print at most 8 MiB in all when they render. All the templates of one `with:`, `outputs:` or key share one work budget: at most 1,048,576 steps (each block that runs costs one, and each action, `if`, `with`, `range` and `template` that is evaluated costs one for each command, argument and field in it; a comparison or `index` costs two for each operand; each `template` or `block` call costs 64 more, and 16 more for each `if`, `with` or `range` it sits inside) and 32 MiB of text work, an upper bound of what `print`, `printf`, `println`, `html`, `js`, `urlquery` and `sh` would build, plus the length of each string a comparison reads (twice for `le` and `gt`) or `index` looks up in a map, and what a value that is not a string prints as, with a floor for each element, and sixteen bytes for each element a `range` ranges over, with the keys of a map weighed by their length. No string a template builds with those functions may be longer than 1 MiB. A template that loops without printing, such as `{{range 9223372036854775807}}{{end}}`, or builds a huge string, such as one doubled in a loop, is refused with `template exceeded its work budget`, the reason `TEMPLATE_BUDGET_EXCEEDED` (in a `with:`, a composed child's input, `outputs:` and a concurrency key). The budget counts work, not time, so a template fails the same way on every host.

**Condition truthiness.** A `condition:` is false exactly when its rendered
text, trimmed and lower-cased, is one of eleven spellings: the empty string,
`false`, `0`, `no`, `off`, `null`, `<no value>`, `[]`, `map[]`, `<nil>`,
`unspecified`. Anything else is true. So a decide task emits an **enum string
compared with `eq`** — `{{ eq .tasks.decide.output.route "canary" }}` — or a
JSON boolean rendered bare; never a free-form string rendered bare, which is
true for `"No thanks"` and false for `"no"`.

Two more kinds of template are rendered by the **engine** rather than an
Orker: a composed task's `with:` and an Orkflow's `outputs:`. They get **no
helpers** (`artifact`, `env` and `sh` are Orker-side), read
`.tasks.<id>.output` only, name every task they read literally (rule 28), and
read `.run` but never `.task`.

### The run and the task

A template reads its run as `.run` and, in a `with:` an Orker renders, its
own attempt as `.task`. The keys are exactly those `task.json` writes under
`run` and `task` ([OCI_ACTIVITY_CONTRACT.md](OCI_ACTIVITY_CONTRACT.md) §3.2),
a closed set: a key outside it is refused when the Orkflow is created
(rule 67).

| Key | Value |
|---|---|
| `.run.id`, `.run.namespace` | the run's id and namespace |
| `.run.orkflow.name`, `.version`, `.definitionDigest` | the Orkflow the run runs |
| `.run.createdAt`, `.run.startedAt` | when the run was accepted and started (RFC 3339, UTC) |
| `.run.deadline` | the run's deadline, for an Orkflow that declares `timeout:` |
| `.run.origin.kind`, `.id`, `.reference`, `.description`, `.principal`, `.principalVerified` | what started the run; a child run's is `PARENT_RUN` and the parent run's id |
| `.run.origin.schedule.…` | a schedule's fire: `nominalTime`, `nominalTimeLocal`, `firedAt`, `kind`, `timeZone`, `dataIntervalAbsent` and `dataInterval.{start, end, startUtc, endUtc, startDate, endDate}` ([ORKFLOW_SCHEDULES.md](ORKFLOW_SCHEDULES.md)) |
| `.run.parent.runId`, `.taskId`, `.orkflow.…` | a child run's parent and the composed task that started it |
| `.run.root.runId`, `.orkflow.…`, `.origin.…` | the run at the top of the composed chain, itself for a top-level run |
| `.task.id`, `.task.pool`, `.task.attempt` | the task, its pool and the attempt's ordinal |
| `.task.ownAttempt`, `.task.maxAttempts` | the task's own attempt, interruptions excluded, and the attempts its `retry:` declares; the last attempt is `{{ eq .task.ownAttempt .task.maxAttempts }}` |
| `.task.scheduledAt`, `.task.attemptStartedAt` | when the task became ready and when this attempt started |

A key that does not apply to the run — `.run.parent` of a top-level run,
`.run.origin.schedule` of a run no schedule started, `.run.deadline` without
`timeout:` — is present and empty, so guard it:
`{{ with .run.origin.schedule.dataInterval }}{{ .startDate }}{{ end }}`.
Printing an empty key fails the render (`RENDER_FAILED` in a `with:`); in a
`condition:` it reads as false, which is also how `orkctl run plan`, which
has no run, evaluates a condition on `.run`. Inside an Orkflow
another namespace shared, `.run.root.origin` holds no `principal`,
`principalVerified` or `reference`.

Where each part is read:

| Template | Reads |
|---|---|
| a task's `with:` (the Orker) | all of `.run` and `.task` |
| `condition:` (the engine) | only `.run.origin.kind`, `.run.origin.schedule.…`, `.run.createdAt` and `.run.startedAt` |
| a composed task's `with:`, `outputs:` (the engine) | `.run`, never `.task` |

A condition never reads what a caller chose, the run's ids or its lineage, so
whoever starts a run — a trigger's caller included — cannot steer which of its
tasks run. A composed task's `with:` may still pass such text to its child as
an input, which the child's conditions read as any input: that is the
author's choice, as passing on any input is. A run that reads `.run` in a
template the engine renders is
refused at submit while an engine process of an older release could decide it
(`run-template-roots`, [DEPLOY.md](DEPLOY.md) §5).

Creating the Orkflow warns, and never refuses, when:

- a cached task's `with:` reads a value of one run or one attempt
  (`.run.id`, `.run.createdAt`, `.run.startedAt`, `.run.deadline`,
  `.run.origin.id` or `.reference`, `firedAt`, `nominalTime`, a parent's or
  root's run id, `.task.attempt`, `.ownAttempt`, `.scheduledAt`,
  `.attemptStartedAt`, or a whole map holding one): its key differs on
  every run and it never hits;
- in an Orkflow that reads its schedule fire anywhere, a cached task's
  `with:` does not template `.run.origin.schedule.dataInterval`: a scheduled
  run's hit would reuse another interval's result;
- a task's `with:` prints a `reference`, `description` or `principal` without
  `sh`: it is text whoever started the run chose (`{{ .run.origin.reference |
  sh }}`).

`task.json` carries the same values. A cached task's `task.json` leaves the
run's values out, so a hit can never hand it another run's; a value it needs
is templated into its `with:`, which puts it in the key. A cached task whose
`with:` reads `.run` or `.task` reads the run's context before its memo
lookup, so a context that cannot be read refuses it even where the memo
would hit.

Computing — formatting, arithmetic, a decision — is a task's job, never a
template's: see `docs/ORKFLOW_PATTERNS.md`, "The rule: the platform moves data,
tasks compute".

## Run timeout (`timeout:`)

`timeout:` is a top-level key that bounds a whole run's time:

```yaml
apiVersion: orkstack/v1
kind: Orkflow
name: nightly_etl
timeout: 6h
tasks:
  - id: extract
    uses: ghcr.io/acme/extract:2
```

- The value is a Go duration written as a string: `90s`, `45m`, `6h`,
  `1h30m`, `720h`. There is no `d` unit.
- It is whole seconds, from `10s` to `8760h` (365 days).
- An integer is refused (`timeout: 3600`): the run's timeout is a duration such
  as `3600s` or `1h`, where a task's `timeout_seconds:` is an integer of
  seconds. `null`, `""`, `0s` and a negative value are refused too; a run with
  no time limit omits the key.
- It is part of the definition digest, written in its short form, so `6h` and
  `360m` are one definition; an Orkflow that omits it keeps its digest. It is
  not part of the declared interface (`inputs:` and `outputs:`), so changing it
  is never a breaking promotion.

What the run does with it:

- **The clock** starts when the run starts. Its deadline is the start plus
  the timeout, shown on the run (`Run.timeout.deadline`) from its
  `RUN_STARTED` event on, and kept when a long run carries on, so a run never
  gets more time by carrying on. A child run of a composed task has only its
  own Orkflow's `timeout:`, never its parent's.
- **A resume** starts the clock again, in full, once the results it keeps are
  in and the run goes on: `timeout:` bounds the run each time it goes on, so a
  run resumed several times can take that many timeouts in all.
- **At the deadline** a run that is not already failing fails
  `RUN_TIMED_OUT` (category `TimedOut`), with a terminal event and an
  archive like any other failure: every task still running, waiting or
  sleeping is stopped and recorded `FAILED` `TASK_STOPPED_BY_RUN_TIMEOUT`,
  and every task that had not started is `CANCELED`. A result committed
  before the deadline is kept.
- **Failure handlers** (`join: any_failed` or `all_done`) still run after
  the deadline, until the run's hard end: the deadline plus the deployment's
  handler grace (`engine.run_timeout_handler_grace`, ten minutes by default,
  `docs/DEPLOY.md` §1). At the hard end a handler still running is stopped
  `CANCELED` and one not yet started never starts. A run that was already
  failing when the deadline passed keeps its own cause, and its handlers
  stop at the same hard end.
- **An operator's cancel** wins: a run cancelled as its deadline falls due
  ends `CANCELED`.
- **Nothing is retried** for it: a run that timed out, and a task it
  stopped, are `TimedOut` and never retried automatically. Run it again
  with `orkctl run again`.
- **Where it shows**: `orkctl orkflow get` prints `Timeout: 6h`, `orkctl
  run plan` prints `timeout     6h` under its input, and
  `orkctl run get` prints the run's `Timeout:` line: `6h (starts when the
  run starts)` while it waits to start, `6h (deadline …, 1h12m left)`
  while it runs, `6h (timed out at …)` once it timed out, and `; failure
  handlers stop at …` (or `stopped at …`) while its hard end applies. The
  run page shows the same words in its header, and a row the timeout
  stopped reads `TASK_STOPPED_BY_RUN_TIMEOUT`.
- A run timeout needs every engine process of the deployment to run a
  release that enforces one: a submit is refused `FAILED_PRECONDITION` while
  one does not (`docs/DEPLOY.md` §5, "Engine capabilities and the fleet
  check").

## Concurrency limits (`concurrency:`)

`concurrency:` is a top-level key that limits how many of the Orkflow's runs
hold one key at once. A run past the limit waits in line, in order of
arrival, and starts when a run holding the key ends:

```yaml
apiVersion: orkstack/v1
kind: Orkflow
name: db_migrate
inputs:
  env:
    type: string
concurrency:
  key: "db_migrate:{{ .inputs.env }}"
  limit: 1
  queue_timeout: 2h
  max_queued: 50
tasks:
  - id: apply
    uses: ghcr.io/acme/migrate:1
```

| key | required | meaning |
|---|---|---|
| `limit` | yes | how many runs may hold the key at once, from 1 |
| `key` | no | the key's template; absent is the Orkflow's own key, shared by all its versions in the namespace that runs it |
| `on_limit` | no | what a run does when every slot is held: `queue` (the default) waits in line; `refuse` is refused at submit; `skip` is refused at submit too, and a schedule's fire skips instead; `cancel_oldest` waits in line and cancels the oldest running run that also declared `cancel_oldest`; `replace` takes the place of every run of the key still waiting in line that also declared `replace`, and waits or starts |
| `queue_timeout` | no | how long a run waits in line, a Go duration of whole seconds (`30m`, `2h`); absent is the deployment's default (`engine.concurrency.default_queue_timeout`, 2h) |
| `max_queued` | no | how many runs may wait in line for the key, checked when a run is submitted, best-effort; absent sets no bound of its own |

- **The key** is rendered once, when the run is submitted. Its template reads
  only fields, `{{ .inputs.<name> }}`, `{{ .run.orkflow }}`,
  `{{ .run.version }}`, `{{ .run.origin.kind }}` and `{{ .run.origin.id }}`,
  with no function, pipeline, condition or loop, and is at most 512 bytes. The
  run id, timestamps and the origin's reference and principal are refused.
- **A rendered key** is 1 to 128 bytes of letters, digits and `. _ : / @ + = -`,
  starting with a letter or a digit and not with `ork:`. A key that is not is
  refused `CONCURRENCY_KEY_INVALID`, naming its first bad byte: at validate
  when the key is literal, and at submit when it is rendered.
- **A key is readable.** Never render a secret or personal data into one. The
  rendered key, the template as written, and an id made by hashing the key
  with its namespace are stored unencrypted in Temporal while the limit is in
  use, and in its record of finished executions until that expires. The id is
  an unsalted hash, so a key with few possible values can be guessed from it.
  Anyone who may read the namespace's runs reads the key too (`orkctl
  concurrency list`, a queued run's events, a refusal's message), and
  encrypting payloads will not hide any of it
  ([SECURITY_MODEL.md](SECURITY_MODEL.md#a-concurrency-key-is-readable)).
- **Every declaration in a namespace** that renders the same key shares its
  slots and its line, across Orkflows and versions. Keys are never shared
  across namespaces.
- **At submit** the key is rendered from the run's inputs, defaults applied,
  and refused `CONCURRENCY_KEY_INVALID` when it does not render or breaks
  the rule. Validate and create store an Orkflow whose limit the deployment
  cannot hold now, and warn with the reason a submit would give. A
  `queue_timeout` outside the deployment's bounds
  (`engine.concurrency.min_queue_timeout`, 10s, and `max_queue_timeout`,
  7d) is refused at validate and create, and at submit for a version created
  before the bounds tightened. A deployment that cannot hold a limit refuses
  the run `CONCURRENCY_UNSUPPORTED`, naming why (`cause=index`,
  `cause=fleet`). A retry under an idempotency key its first
  submit bound returns that run without these checks.
- **A composed Orkflow keeps its own limit.** A child run asks for its slot as
  it starts, and waits in line inside its parent's composed task, which stays
  `RUNNING`. The parent's run says where the child stands (`orkctl run get`),
  to a caller who may read the child, for the first
  `engine.concurrency.api_holders_shown` running children that have a limit.
  Its key is rendered from the child's own inputs when the parent
  starts it, so a key that does not render then, a namespace with no key left,
  or a limit that cannot be checked fails the composed task
  (`TASK_CONCURRENCY_KEY_INVALID`, `_KEYS_EXHAUSTED`, `_CHECK_UNAVAILABLE`)
  after the tasks before it have run. A child may not hold a key its parent, or
  any run above it, declares: it would wait for a slot its own parent keeps. A
  key with no template is refused for that at submit
  (`CONCURRENCY_KEY_CONFLICT`), and one that renders to it fails the composed
  task (`TASK_CONCURRENCY_KEY_CONFLICT`). Two runs that each hold the key the
  other's child asks for are not refused: each waits until its `queue_timeout`.
  A composed task has no timeout, so a queued child's wait is bounded by its
  `queue_timeout`, and by the `timeout:` of a run above it, which stops it. Its
  own `timeout:` starts once it has its slot.
- **A task's own limit.** A task that runs a container may declare
  `concurrency:` too, with the same `key`, `limit` and `queue_timeout`, and
  `on_limit: queue` only. Absent, its key is its own,
  `ork:task:<namespace>/<orkflow>:<task>`, shared by that task in every run and
  version. It holds one slot while it runs, its retries and the times it is run
  again included, and gives it back when it ends; only while it waits does its
  run show it `PENDING` with its place (`orkctl run get`, `TASK_QUEUED` once). A
  run keeps one of its tasks in a key's line at a time: its others on that key
  wait their turn, in the order they are declared, and its other tasks run
  meanwhile. A run whose task waits does not carry on into a later history. A
  pause, a failure or a cancel gives back each place in line and each slot not
  yet used; running tasks keep theirs until they end. A resumed run gives up
  every slot its earlier attempt held, and each task it runs again asks anew. A
  wait that ends without a
  slot fails the task, and its run: `TASK_QUEUE_TIMEOUT`, or
  `TASK_CONCURRENCY_FULL`, `_UNAVAILABLE`, `_FENCED`, `_UNSUPPORTED`; a limit
  that does not answer keeps the task waiting, until its `queue_timeout`. A
  task's key that renders to its run's own is refused at submit,
  `CONCURRENCY_KEY_CONFLICT`. An awaited, sleeping or composed task, a
  fan-out, a pin's member and a failure handler declare none (rule 66). A
  composed child's tasks keep their limits: their keys are rendered from the
  child's inputs when its parent starts it, with its own, and one that is its
  own run's or a run above it's fails the composed task
  (`TASK_CONCURRENCY_KEY_CONFLICT`). Two runs that
  each hold a key the other's task waits for wait until a `queue_timeout`: take
  shared keys in one order.
- **A full line is refused at submit**, `CONCURRENCY_QUEUE_FULL`: a run that
  would wait, when its line already holds `max_queued` waiting runs, or its
  key the most one key holds (`engine.concurrency.max_entries`), or its
  namespace as many queued runs as it may
  (`engine.concurrency.max_queued_runs_per_namespace`, 1000). A new key is
  refused `CONCURRENCY_KEYS_EXHAUSTED` when the namespace already has
  `engine.concurrency.max_active_keys_per_namespace` (1000) keys in use. These
  counts are read without a lock, so a burst of submits can overshoot them a
  little; the limit itself is never exceeded. A run holding a slot that has
  ended counts as holding until the limit's own check frees it, so a full
  line can refuse a run a little early. These checks may refuse early; they
  never let a run past a bound.
- **`refuse` and `skip`** never wait. A run whose key is at its limit is
  refused at submit `CONCURRENCY_LIMIT_REACHED` (`FAILED_PRECONDITION`, a
  trigger's 412), before a run id exists, naming the runs that hold the key
  and any that are not making progress. A holding run that has ended counts
  as free, and the limit is asked to check its holders. A run accepted in the
  moment before another takes the last slot ends `FAILED`
  `RUN_CONCURRENCY_LIMIT` without starting a task. While the limit is
  rebuilding its record of running runs it cannot say the key is full, so
  the submit is refused `CONCURRENCY_CHECK_UNAVAILABLE` (`scope=key`) and can
  be sent again. Under `skip`, a schedule's fire that meets a full key starts
  no run and completes `FIRE_SKIPPED_CONCURRENCY`, so the schedule never
  pauses for it ([ORKFLOW_SCHEDULES.md](./ORKFLOW_SCHEDULES.md)); a submit
  or trigger is refused exactly as under `refuse`. `queue_timeout` and
  `max_queued` apply only to `queue`.
- **A run that ends while it waits**, or that its limit refuses, starts no
  task, failure handlers included: it never held the key, so it ends `FAILED`
  or `CANCELED` with its own reason and nothing runs.
- **A waiting run** is `PENDING`, and emits `RUN_QUEUED` once, when it joins
  the line. `orkctl run get` and the run page's Queued card say where it
  stands, behind whom and when it times out (its place is read from the limit
  at the moment it is asked); `orkctl run list -F queued=true`,
  `queued_on=KEY` and `holding=KEY`, and the Runs page's Queued tile, list the
  runs waiting for or holding a key, and only a run still going matches them.
  `orkctl orkflow get` and the Orkflow page name the limit, and `orkctl stats`
  and the dashboard count the queued runs among the running. `orkctl
  concurrency list` and `get`, and Operate → Concurrency, show every key in
  use: who holds it and who waits, in order. A run waiting for its slot cannot
  be paused.
- **The first run at a key** (or one after the limit's record of the key was
  lost) waits while the limit reads which runs hold the key: it says so, its
  place unknown. That usually takes seconds; past
  `engine.concurrency.rebuild_timeout` (10m) the limit reports the read
  failing and keeps trying, and the run's `queue_timeout` bounds its wait. A
  key whose last run ended cleanly grants at once.
- **A paused run gives its slot back** once nothing of it runs (an open
  `await:` or `sleep:` does not count), so the next run in line can start; a
  run unpaused before then keeps it. On unpause it asks again and joins the
  back of the line, whatever its `on_limit`: it stays `RUNNING`, starts nothing new until it holds the
  slot again, and fails `RUN_QUEUE_TIMEOUT` if its `queue_timeout`, counted
  from the unpause, passes first. A run that is failing when it is paused
  keeps its slot.
- **A run that fails with its slot given back** (an await that expires while
  it is paused) asks for the slot again once unpaused, then runs its failure
  handlers inside the limit and ends `FAILED` with its own error. If it does
  not get the slot back before its `queue_timeout`, the handlers do not run,
  and its error and each handler say so: "failure handlers did not run: the
  concurrency slot on key … was not regained within …".
- **`cancel_oldest` and `replace` supersede runs of their own strategy
  only.** A `cancel_oldest` run that finds the key full waits in line, ahead
  of runs that supersede nothing, and the oldest running run that also
  declared `cancel_oldest` is canceled for it: running tasks are stopped, no
  failure handler starts, and it ends `CANCELED` `RUN_SUPERSEDED`, "superseded
  by run … under key …". The new run starts once that run has ended. A
  `replace` run that finds the key full removes every run that also declared
  `replace` and still waits in line; each ends `CANCELED` `RUN_SUPERSEDED`,
  "replaced in the queue for key … by run …", and the new run waits at the
  back of the line or starts. A running run is never replaced. `run get`
  shows who superseded a run (`Superseded by`), and the audit trail records
  each supersede (`concurrency.supersede`). A run that superseded another and
  then leaves the line itself (canceled, timed out) leaves the run it
  superseded superseded. A run already failing when it is superseded keeps
  its own ending: it runs its failure handlers and ends `FAILED`, and the
  new run starts once it has. Both are a run's: a task's limit always waits
  in line.
- The block is part of the definition digest, its timeout in its short form
  (`2h` and `120m` are one definition), and an Orkflow that omits it keeps
  its digest. It is not part of the declared interface.

## Planning a run (`orkctl run plan`)

`orkctl run plan NAME` (or `--file DOC` for an unapplied document), and the
submit dialog's **Plan**, answer for one input which tasks would run, which
would be skipped and exactly why, and in which dispatch wave each would start.
The engine decides every condition and join with the interpreter's own
evaluator, predicate and skip sentences, and starts, stores and records
nothing. A plan proves wiring, never behaviour, and is not an admission check:
pools, holds and limits are asked at submit. This is possible only because a
condition computes nothing.

A document over 256 KiB cannot be planned from a file (`--file`): create the
Orkflow and plan it by name.

- A condition that reads an upstream output sees `{}` unless the output is
  supplied with `--output TASK=JSON` or `--outputs-file PATH`; the plan names
  every condition that read an unsupplied output.
- `--assume-failed TASK` (repeatable) plans the run as if TASK, when it would
  run, failed after its retries: its failure handlers are planned, every task
  that depends on it and is not a failure handler is `unreached`, and
  independent work is planned as if nothing had failed.
- `--assert-runs TASK` and `--assert-skipped TASK`, one task per flag, make
  a plan a CI check: exit `4` when the plan contradicts one, `1` when no plan
  could be computed. `orkctl run plan deploy --assume-failed deploy
  --assert-runs rollback` checks that a handler is wired.

How each node reads:

| Node | Outcome | Detail |
|---|---|---|
| a task that runs or is skipped | `runs`, `skipped` | the skip sentence a run would record; `pin <name>` for a pinned task |
| a task with a `join:` | as above | prefixed `join <word>` |
| awaited | `awaits`: takes a wave, counted apart from `runs` | `await ≤ <deadline>`, plus `callback`; an `--output` for it is its resolution |
| sleeping | `sleeps`: takes a wave, counted apart from `runs` | `sleep <duration>`; it has no output, so an `--output` for it is unused |
| fan-out | one row, `runs` | `each over <ref>: N items (≤ max_items, P at a time)` when the array is countable — an input, or a stubbed source — otherwise `counted when the run reaches it`; a fan-out whose source does not run, or whose array is too long, `fails` with its `EACH_*` code |
| composed | one row, `runs` | `orkflow <name>@<version> as a child run`: the plan never recurses — plan the child with `orkctl run plan <name> --version <version>` |
| cached | `runs` | the TTL and scope; a plan never predicts a hit, which the Orker decides |
| a condition that cannot be evaluated | `fails` | the run's own error; every task decided after it is `unreached` |
| `--assume-failed` | `assumed_failed` | its non-handler dependents are `unreached` |

## Task identity (`identities:`)

`identities:` is optional: the tokens the task holds, one for each audience (see "Task identity").
Each is a token for one audience, minted for each attempt of the task and
refreshed while it runs, so no long-lived credential needs storing for it
(docs/TASK_IDENTITY.md). It needs a deployment that runs an identity issuer
(`identity.issuer`) and authenticates its callers (`auth.mode: enforce`); a run
of it is refused at submit elsewhere, `IDENTITY_OFF` or
`IDENTITY_AUTH_NOT_ENFORCED`, and an attempt of one still open when the mode
is lowered is refused its tokens, `IDENTITY_ENGINE_REFUSED`.

```yaml
tasks:
  - id: upload
    uses: ghcr.io/acme/uploader@sha256:5f2a…
    identities:
      - name: gcp
        audience: //iam.googleapis.com/projects/123456/locations/global/workloadIdentityPools/ork/providers/ork
        ttl_seconds: 1800
        refresh: best_effort
```

| Key | Rule |
|---|---|
| `name` | `^[a-z][a-z0-9_]{0,62}$`, unique in the task |
| `audience` | 1 to 255 bytes, with no whitespace or control character |
| `ttl_seconds` | optional; at least 600, held between the deployment's `identity.token.min_ttl` and `max_ttl`; absent is `identity.token.ttl` |
| `refresh` | optional: `required` (the default) or `best_effort` |

At most 8 identities a task. OrkStack sets no environment variable for
them; a task's own `env:` may point an SDK at the file.

## Credentials (`credentials:`)

`credentials:` is optional: the bundles of files the task holds, issued by the namespace's grants (see "Credentials").
A provider issues each for each attempt, as the grant's principal,
logging in with the attempt's identity token, and the Orker keeps it fresh
while the container runs ([PROVIDERS.md](./PROVIDERS.md)). It lands in
`/orkstack/credentials/<name>/`.

A value read once when the attempt starts is a secret; anything with an
expiry OrkStack keeps fresh (an STS session, a Vault login or lease) is a
credential. The value's lifetime decides which block an entry goes in, never
its provider's type. An `aws:` secret source (Parameter Store, Secrets
Manager, KMS) is a one-time read, even for a secret Secrets Manager rotates.

```yaml
tasks:
  - id: migrate
    uses: ghcr.io/acme/migrate@sha256:9c1e…
    credentials:
      - name: aws
        grant: deployer
      - name: db
        grant: vault_app
        path: database/creds/payments-rw
        refresh: best_effort
```

| Key | Rule |
|---|---|
| `name` | `^[a-z][a-z0-9_]{0,62}$`, unique in the task: the credential's directory |
| `grant` | required: a grant of the namespace's identity policy that admits this Orkflow, `^[a-z][a-z0-9_]{0,62}$` |
| `path` | optional: where the provider issues from, for a provider that issues from a path; a locator, validated and never normalized ([PROVIDERS.md](./PROVIDERS.md#references)), with no `#` field |
| `params` | optional, with a `path` only: literal strings, never templated; at most 16 keys of `^[a-z][a-z0-9_]{0,62}$`, each value at most 1024 bytes, 4 KiB in all |
| `refresh` | optional: `required` (the default) or `best_effort` |

At most 8 credentials a task. Whether the grant exists, admits this Orkflow
and names a declared provider, and whether that provider takes the path and
its params, is checked with the namespace and the deployment in hand.
`orkctl task run` refuses a task that declares a credential, naming each:
a local run holds no identity to obtain one with. A secret from a provider
is supplied to a local run with `--secret`, from a local source.

## Secrets from a provider

A secret's `source` may name a provider of the deployment
([PROVIDERS.md](./PROVIDERS.md)), `<provider>:<locator>`, read once before
the container starts as one of the namespace's grants.

```yaml
secrets:
  - name: db-url
    source: vault:secret/data/payments/db#url
    grant: vault_app
  - name: signing-key
    source: aws:kms:alias/payments-secrets
    grant: reader
    ciphertext: AQICAHhZ…
```

| Key | Rule |
|---|---|
| `grant` | optional: the grant a provider's source is read as (see "Secrets from a provider"); required with a provider's source and refused with `env:` or `file:` |
| `ciphertext` | optional: base64 a provider that decrypts is given, never a value; standard base64, padded and on one line, of at most 8192 characters, with a `grant`; at most 16 KiB a task once decoded |

The source after the provider's name is a locator, validated and never
normalized ([PROVIDERS.md](./PROVIDERS.md#references)). Whether the provider is
declared and decrypts, and whether the grant admits this Orkflow, is checked
with the deployment and the namespace in hand.

## Validation rules (enforced by `internal/dsl`)

1. `namespace`, when present, is one or more names joined by `.`
   (`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`, as `team_a.prod`); absent
   means `default`. A dot only names: `team_a.prod` inherits nothing from
   `team_a`. The engine additionally refuses a namespace nothing
   registered, naming the ones that exist — the compiler has no registry to
   consult.
2. `name` present and name-formatted (`^[a-z][a-z0-9_]*$`) within its namespace.
3. Task ids unique and name-formatted.
4. Every `needs` entry references an existing task id.
5. The `needs` graph is acyclic (DAG).
6. A task has exactly one of `uses:`, `await:` and `sleep:`. `uses` is a
   non-empty catalog activity name or OCI registry reference; an awaited or
   sleeping task runs no image. A `uses:` beginning with `orkflow:` is a composed task (rule 26) and
   skips the catalog check — it would otherwise be taken for a registry
   reference because it contains `:` and `@`. `network:`, when present, is
   `default` or `none` (6b). `devices:`, when present, names 1 to 8 profiles,
   each a device profile's name, optionally `@` a contract label (`^[A-Za-z0-9_.:+-]{1,64}$`),
   and none twice (6e). Every secret has a `name` matching
   `^[A-Za-z0-9._-]{1,128}$` — validated, never sanitized, so it cannot
   escape the secrets directory — and a non-empty `source:` (6c).
   `resources.cpu` and `resources.memory`, when present, are quantities in
   the Kubernetes spelling that are a limit: a positive number of cpus
   (`"2"`, `"0.5"`, `"500m"`), and at least one byte of memory (`"512Mi"`,
   `"4Gi"`, `"1000000"`; `Gi`, not `GB`), refused with the path otherwise
   (6d). `resources.gpu`, when present, is units of the task's gpu profile, 1 to 64:
   the task must name that profile in `devices:`, and a pinned task holds
   none (6d). Submit admits such a task when every Orker of its pool offers
   the profile (`PROFILE_UNAVAILABLE` otherwise) and the pool's largest GPU
   cap holds the count (`RESOURCES_UNSATISFIABLE` otherwise). Whether a request
   fits one Orker is Orker policy, checked at dispatch against that Orker's
   `orker.resources.max_gpu` (`RESOURCE_REQUEST_REFUSED`).
7. A task `pool`, when present, is name-formatted.
8. Templates parse and only reference declared inputs and upstream tasks,
   `.each` under rule 25, and `.run` and `.task` under rule 67.
9. Every `pin:` names a key of `pins:`; each pin name is name-formatted.
10. Every task of one pin names the same pool, treating an absent pool and
    `main` as equal.
11. Every task of one pin has the same `run_as_orker_user`.
12. Every declared pin is used by at least one task. A declaration nothing
    references is a typo.
13. `pins.<name>.timeout_seconds` is not negative. `0` and absent are one
    value — both mean derived — because the compiled field cannot tell them
    apart, and every rule must also hold for a hand-built request that never
    met this YAML.
14. When a task's resolved image declares an interface, `with:` supplies
    every key the image requires and names an op it declares (or the image
    declares a default op); an undeclared key or a literal whose type
    disagrees is reported as a warning, never refused, and a templated value
    is never typed.
    Enforced by `internal/api` at validate and create, after resolution — the
    compiler has no registry to ask (`docs/ACTIVITY_IMAGES.md`, "Declaring the
    interface"). An image without the label is not checked.
15. An awaited task carries nothing but `id`, `needs`, `condition`, `join`
    and `await`: every field that shapes a container — and `each` and `cache` —
    is refused by name, on the compiled message as well as in YAML, so a
    hand-built request meets the same rule.
16. `await.timeout_seconds` is present and between 1 and 2592000 (30 days).
17. Every `await.schema` entry is a mapping of only `type` (required; one of
    `string`, `number`, `boolean`, `object`, `array`) and `required`
    (optional, boolean). `default` is refused: an await's values are stored
    as the caller's exact bytes.
18. An `artifact "<task>/<name>"` helper may not name an awaited task, which
    produces no artifacts; read its values with `.tasks.<id>.output`.
19. `each.over` is one reference to an array, in one of the four shapes of
    "Fan-out". A `.tasks` source names a task in the fan-out's `needs:`
    closure; an `.inputs` source names a declared input of `type: array`
    (or `type: object` when keys follow it). A compiled `each.source` must
    equal what `over` parses to.
20. `each.as`, when present, matches `^[a-z][a-z0-9_]*$`, is at most 64
    bytes, and is neither `index` nor `count`.
21. `each.max_items` is present and between 1 and 10000, the built-in
    maximum, and the sum of `max_items` over every fan-out of the Orkflow is
    at most 10000; the error names every contributor. The deployment's
    setting, `engine.each_max_items` (`ORK_EACH_MAX_ITEMS`, 1000 by
    default; a deployment lowers it, or raises it up to 10000 with
    continuation on), bounds the sum, enforced at validate, create and submit
    by `internal/api`.
22. `each.max_parallel` is not negative and not above `max_items`; `0` and
    absent are one value (no bound of the task's own).
23. A fan-out is not pinned.
24. A fan-out's items are files, never template values: no `with:` or
    `condition:` references `.tasks.<fan-out>` or `artifact "<fan-out>/…"`,
    an `each.over` may not name a fan-out, and a fan-out may not name another
    fan-out in `needs:`.
25. `.each` (`.each.<as>…`, `.each.index`, `.each.count`, field or `index`
    form) is legal only in the `with:` of a task that declares `each:`;
    never in a `condition:`, and no other key of `.each` exists.
26. A `uses:` beginning with `orkflow:` is a composed task: it parses as
    `orkflow:<name>@<version>` or `orkflow:<namespace>/<name>@<version>`
    (namespace and name names, version `^[A-Za-z0-9][A-Za-z0-9._-]*$` of at
    most 200 bytes, no template), and the compiled `Task.orkflow` agrees with
    it; such a task carries no image. It skips rule 6's catalog check. A
    namespace that is the composing Orkflow's own is refused at create: write
    the unqualified form.
27. A composed task carries nothing but `id`, `needs`, `condition`, `join`,
    `uses`, `with` (and its compiled `orkflow`): every execution field — `command`,
    `env`, `secrets`, `resources`, `network`, `devices`, `pool`, `pin`, `retry`,
    `timeout_seconds`, `cancellation_grace_period_seconds`,
    `run_as_orker_user`, `each`, `await`, `cache` — is refused by name.
28. Engine-rendered templates — a composed task's `with:` and every
    `outputs:` value — stay values: the `artifact`, `env` and `sh` helpers
    are refused, `.tasks.<id>` is followed only by `output`, `.each` and
    `.task` are refused, and a `.tasks` index names its task with a string
    literal.
29. `outputs:` is a flat map: each name matches `^[a-z][a-z0-9_]*$` and is at
    most 128 bytes; each value is a template under rule 28 that may read
    declared inputs and the output of any task but a fan-out.
30. A fan-out's `each.over` may not name a composed task: its values are the
    child's declared outputs, which are strings and never an array.
31. A composed task's child resolves in this namespace — it exists, its
    pinned digest still holds, its tree is acyclic and at most
    `ORK_COMPOSE_MAX_DEPTH` levels deep, the namespace's pool and secret
    policy allow every descendant, and every definition of the tree fits a
    run's 256 KiB plan. Enforced by `internal/api` at validate and create, and
    again at submit; a descendant that declares callback awaits is a warning.
32. A composed task honours its child's interface: every input the child
    requires (with no default) is supplied, and every
    `.tasks.<composed>.output.<key>` read anywhere in the document names an
    output the child declares (errors); an undeclared `with:` key or a
    literal of the wrong type is a warning. Enforced by `internal/api`.
33. `cache:` states `enabled`. `enabled: false` is legal and compiles to no
    cache at all — the same definition and digest as a task with no `cache:`.
    Rules 34 and 35 are checked whatever `enabled` says.
34. `cache.ttl_seconds` is not negative. `0` and absent are one value: no
    bound of the task's own; the deployment's `ORK_CACHE_MAX_TTL` bounds
    every memo either way.
35. `cache.scope` is `orkflow` or `namespace`; the compiler writes `orkflow`
    when it is absent, so a stored definition never carries an unspecified
    scope.
36. A cached task is not pinned: its pin's `/orkstack/shared` is an input no
    memo key can cover. An awaited task (rule 15) and a composed task (rule
    27) may not carry `cache:` either.
37. `join:`, when present, is one of `all_succeeded`, `none_failed`,
    `any_failed`, `all_done` (field `tasks[i].join`). `all_succeeded` is the
    default and compiles to no join at all. A compiled `Task.join` is one of
    the defined values.
38. A task whose `join:` is not `all_succeeded` names at least one need: a
    join decides on its needs' outcomes.
39. A failure handler (`any_failed`, `all_done`) is not pinned
    (`tasks[i].pin`), is not a fan-out (`tasks[i].each`) and is not cached
    (`tasks[i].cache`): fail-fast ends every pin with the run's work, a
    fan-out's contract is that its first failed item fails it and stops its
    siblings, and a handler's input includes how its needs ended, which no
    memo key covers.
40. A task whose `join:` is `all_succeeded` or `none_failed` may not name, in
    `needs:`, a task whose `join:` is `any_failed` (`tasks[i].needs[j]`): it
    could never run. Use `join: all_done` (run after it, whatever it did) or
    `join: any_failed` (run if it fails).
41. `outputs:` may not read a task whose `join:` is `any_failed`
    (`outputs.<name>`): outputs are rendered only when a run succeeds, and
    then such a task is always skipped.
42. A failure handler that runs a container names at most 32 needs
    (`tasks[i].needs`): its input records how every need ended, and that
    record is bounded. An awaited or composed failure handler is not limited.
43. An Orkflow declares at most `ORK_ORKFLOW_MAX_TASKS` tasks (default
    4,000, the largest size measured; field `tasks[<limit>]`, the first task
    past it). A fan-out and a composed task each count once. A stage of more
    than X plain tasks that start together (4,389 at the default settings)
    may stop `RUN_HISTORY_LIMIT`; staying within X is necessary, not
    sufficient. With continuation off the default is at most
    `history.max_events / 50`. The plan bounds awaits and composed tasks,
    large inline outputs bound the saved state, and rule 44 bounds a deep
    pipeline ("How many tasks an Orkflow may declare"). Enforced by
    `internal/api` at validate, create and plan, and again at submit — the
    compiler has no deployment configuration to read.
44. A task's required ancestors — its needs through default joins, a
    fan-out only as a direct need, none behind a join policy or a failure
    handler — must fit their smallest possible upstream references in one
    activity input (`tasks[i].needs`). A plain ancestor's smallest reference
    is about 170 B (its task id, a commit reference and a values digest), so
    a default-join chain of plain tasks is refused past about 1,500 tasks; an
    awaited or composed ancestor's reference has no commit, and such a chain
    is refused past about 2,370. The refusal names the task and its count:
    "Split the pipeline into composed Orkflows". Only a task that could
    never be dispatched is refused: whenever it runs, every required
    ancestor succeeded. Between about 300 and 1,500 required plain ancestors
    the definition is accepted, but a task whose real upstream references
    (about 800 B each, with a deployment's store and one artifact) exceed the
    bound fails `INPUT_TOO_LARGE` when it is dispatched. Checked wherever a
    document is compiled — validate, create and `orkctl run plan -f` — and
    never at submit: a version stored before this rule keeps starting.
45. The document begins with the header `apiVersion: orkstack/v1` and
    `kind: Orkflow` (see "The document header"), checked first, before any
    other rule: a document with neither is refused on `apiVersion`, naming
    the two lines; a missing one is refused naming the line to add; another
    `apiVersion` names `orkstack/v1` (field `apiVersion`); another `kind`
    names the kinds there are, and `kind: Automation` or
    `kind: ActivityInterface` says where that document goes (field `kind`). A
    file holds one YAML document: a second, even one that is empty or does not
    parse, is refused before this, naming its line, and `orkctl` names the file
    too. No read path compiles a stored source, so the rule applies when a
    document is created, never again.
46. `inputs`, every `tasks[i].with` and every `tasks[i].await.schema` are
    authored data, converted to JSON by the strict mapping (`docs/JSON.md`,
    "Data written in an authored document"): each is a mapping (or absent, or
    a bare null, which is absent); a plain value the YAML readers resolve
    differently (`yes`, `on`, `0755`, `1:30`, `1e3`, a date), a number JSON
    cannot hold exactly, a null or ambiguous key, a key written twice, and
    any tag, anchor, alias or merge key are refused, at the field path of the
    value (`tasks[1].with.flags.verbose`) and its line.
47. Within a task's `retry:`, `initial_interval_seconds` and
    `maximum_interval_seconds` are never negative (fields
    `tasks[i].retry.initial_interval_seconds` and
    `tasks[i].retry.maximum_interval_seconds`), a `maximum_interval_seconds`
    that is set is at least `initial_interval_seconds`, and a
    `backoff_coefficient` that is set is a finite number of at least 1 (field
    `tasks[i].retry.backoff_coefficient`); `0` and absent are one value, the
    default. `max_interruptions`, when written, is from 0 to 100 (field
    `tasks[i].retry.max_interruptions`); unlike the others, `0` and absent
    differ: `0` opts the task out of interruption re-runs. An interval is an integer field, so a non-finite one does not
    decode at all. The refusal names the field and its value. It
    holds whatever `maximum_attempts` says, so raising the attempts later can
    never surface a latent error. The cluster refuses a maximum below the
    initial interval, and a coefficient between 0 and 1, each time the task is
    scheduled, so a run that retried the task would be stuck; a negative
    interval and a coefficient that is negative or not finite have no meaning
    as a wait. Checked wherever a document is compiled — validate reports it
    as an error at the field, create and `orkctl run plan -f` refuse it as
    an invalid argument — and on a hand-built request. A version created
    before this rule keeps starting: its task is scheduled with the nearest
    policy the cluster accepts, the maximum raised to the initial interval and
    a coefficient between 0 and 1 raised to 1, and, in a run submitted from
    v0.2.0 on, a coefficient that is not a number read as the default 2.0 (a
    negative coefficient reads as the default too, a negative initial interval as 1 s and a negative maximum as
    unset, as they always have).
48. Each `shared_with` entry has exactly one key: `namespace`, which is `"*"`
    or a namespace, or `orkflow`, written `<namespace>/<name>` with a namespace
    and a name (field `shared_with[i].namespace` or `shared_with[i].orkflow`). An
    entry appears once, a list holds at most 256 entries, and an entry naming
    the Orkflow's own namespace is refused, because a call within one
    namespace needs none (checked by the compiler when the document names its
    namespace, and at create against the namespace it is created into).
49. A sleeping task carries nothing but `id`, `needs`, `condition`, `join`
    and `sleep`: `uses` and `await` are refused as another kind of task (rule
    6), and every field that shapes a container — and `each` and `cache` — by
    name, on the compiled message as well as in YAML, so a hand-built request
    meets the same rule.
50. `sleep.seconds` is present and between 1 and 2592000 (30 days).
51. No template — a `with:`, a `condition:`, an `outputs:` entry — and no
    `each.over` reads a sleeping task, which produces no values and no
    artifacts: `.tasks.<sleep>…`, `index .tasks "<sleep>"` and
    `artifact "<sleep>/…"` are refused.
52. `timeout`, when present, is a string Go duration of whole seconds between
    `10s` and `8760h` (field `timeout`): `timeout: "<value>" is not a duration
    such as 30m or 6h`, `timeout: <value> must be a whole number of seconds`
    and `timeout: <value> is outside 10s … 8760h; omit timeout: for a run with
    no time limit`. An integer, `null`, an empty string, a tag or an anchor is
    refused.
53. A fan-out over an artifact's lines sets `each.over_artifact` and not
    `each.over`; `over_artifact` is `<task>/<name>`, split on the first `/`,
    with a task id and a file name (no `/`, no NUL, not `.` or `..`), and the
    task is in the fan-out's own `needs:` and is not a fan-out, an awaited or
    a sleeping task, and a composed one's child returns that artifact; or it
    is `_inputs/<name>` and the name is an artifact input of this Orkflow;
    `each.format` is `jsonl` or `lines`; and
    `each.batch` is 1 to 10,000. With `batch` of 2 or more, `each.as` is
    refused and `.each` reads only `.each.index` and `.each.count`. `format`
    and `batch` are refused with `over`. No template of the fan-out reads its
    source artifact.
54. At create and validate, a task names in `devices:` every profile its
    image's interface declares, a `name@contract` entry agrees with the
    image's declaration, every platform of the image declares the same
    contract of each profile the task names, and a task naming a profile with
    no `@contract` has an image whose declaration can be read (see "Device
    profiles", Contracts).
55. An input of `type: artifact` says `required: true` and has no
    `default`; its name is `^[a-z][a-z0-9_]*$`, at most 64 bytes; an Orkflow
    declares at most 16. A template reads one only as
    `artifact "_inputs/<name>"` with a literal argument, never as
    `.inputs.<name>`; `_inputs/<name>` names a declared artifact input; and
    an Orkflow that declares one writes every `artifact` argument as a
    literal. A task's `input_artifacts` is exactly the set its `with:` names.
56. `artifacts:` is written only on a composed task. Each entry binds an
    input name (the rule 55 name) to a literal `<task>/<name>`, split on the
    first `/`: the task is in the composed task's `needs:` closure and is not
    an awaited, sleeping or fan-out task, or it is `_inputs` and the name is
    an artifact input of this Orkflow. Compiled, the bindings are sorted by
    input, each input once.
57. An `outputs:` entry is a template string or exactly
    `{artifact: <task>/<name>}`, a literal split on the first `/`; at most 16
    are artifacts. The task records artifacts (not an awaited, sleeping or
    fan-out task, and not one whose `join:` is `any_failed`, which rule 41
    says is always skipped when the run succeeds), or it is `_inputs` and the
    name is an artifact input of this Orkflow. A composed producer's child
    returns that artifact (checked by `internal/api`).
58. `each.on_item_failure` is `fail_fast` (the default, compiled as unset) or
    `continue`; `each.max_failed_items` is 1 to `max_items` − 1 and is
    refused without `on_item_failure: continue` (see "When an item fails").
59. An identity's `name` matches `^[a-z][a-z0-9_]{0,62}$` and is unique in
    its task; its `audience` is 1 to 255 bytes with no whitespace or control
    character; its `ttl_seconds`, when set, is at least 600; its `refresh` is
    `required` or `best_effort`; a task declares at most 8.
60. An awaited, sleeping or composed task declares no `identities` and no
    `credentials` (with rules 15, 27 and 49).
61. A fan-out's identities are the same for every item: their `name` and
    `audience` are not templates.
62. A credential's `name` matches `^[a-z][a-z0-9_]{0,62}$` and is unique in
    its task; its `grant` is set and has the same shape; its `path`, when
    set, is a locator with no `#` field; its `params` come with a `path`,
    hold at most 16 keys of `^[a-z][a-z0-9_]{0,62}$` and values of at most
    1024 bytes of UTF-8 with no control character, 4 KiB in all; its
    `refresh` is `required` or `best_effort`; a task declares at most 8.
63. A credential's `params` are literal strings: none is a template.
64. A fan-out's credentials are the same for every item: their `name`,
    `grant` and `path` are not templates.
65. A secret whose `source` has a scheme other than `env:` or `file:` reads
    a provider and sets `grant`; a secret's `grant`, when set, matches
    `^[a-z][a-z0-9_]{0,62}$`, and its `source` is a provider's name and a
    locator, never `env:` or `file:`;
    its `ciphertext` comes with a `grant` and is standard base64, padded and
    on one line, of at most 8192 characters; a task's ciphertexts are at most 16 KiB once decoded.
66. A task's `concurrency:` is written only on a task that runs one container
    of its own: never an awaited, sleeping or composed task (with rules 15, 49
    and 27), a fan-out, a pin's member or a failure handler. Its `on_limit` is
    `queue`, it takes no `max_queued`, and its key as written is not the run's
    own.
67. A template reads `.run` and `.task` only through their keys ("The run and
    the task"), each named in the field spelling or as a string literal of an
    `index`: a key outside the set, or a key below a value, is refused. A
    `condition:` reads only `.run.origin.kind`, `.run.origin.schedule.…`,
    `.run.createdAt` and `.run.startedAt`, and never `.task`.

Decoding is strict: a key the schema above does not define is refused, never
ignored, so a misspelled or unsupported key cannot surface later as a run that
behaves differently from its document. The refusal names the key, where it
stands and the keys that position takes, at the key's field path
(`tasks[1].need`) and its line: `line 10: unknown key "need" in tasks[1] of
the Orkflow; allowed: await, cache, …`. The other unknown keys in the
document are counted after the first, and the first ten of them named with
their lines (`(and 1 more unknown key: "sorce" at line 14)`); a key a merge
(`<<:`) delivered, which no path of the document holds, is named by its line
alone (`line 7: unknown key "bogus" in the Orkflow`).

A merge stands only as a `<<:` key. An explicit `!!merge` tag, on a key or a
value, and `<<` written as a value that is not text (`timeout_seconds: <<`)
are refused at the field path and line, where the YAML reader would otherwise
drop the value: `line 7: tasks[0].timeout_seconds: the tag !!merge is not
allowed; write the key or value without it, and a merge as <<: *anchor`. `<<`
for a text key is the text `<<`. A value tagged with the non-specific `!`
(`apiVersion: ! orkstack/v1`) is a string, as YAML reads it.

A name, and a namespace, is at most **200 bytes**, in every position above. The bound is half the
rule and not a detail of it: a namespace, an orkflow name and a version are
path components of a stored object key, a pool becomes an execution channel,
and a pin name becomes a directory component on the Orker, so a longer name is
one the compiler could accept and nothing could store. The orkflow store and
the namespace registry (`pkg/artifacts`) enforce the same 200; they share no
constant, and a test in `pkg/artifacts` fails on any disagreement.

## Labels

`labels:` is free-form: no key shape, entry count, or value size is enforced,
because a label is the tenant's own document and an ordinary key like `Team`
or `app.kubernetes.io/name` should not be refused for not looking like an
attribute. (A namespace's operator-set telemetry attributes, by contrast, are
bounded and shaped at write — `ValidateAttributeMap`: at most 16 entries, each
key `^[a-z][a-z0-9_.-]{0,63}$`, each value at most 256 bytes with no control
characters — because they are rendered verbatim in terminals and the UI.)

When telemetry is on, labels are made safe where they are exported, not
refused as a document: at most 32, in sorted-key order, become
`ork.label.<key>` attributes beside the namespace's `ork.ns.<key>`
(`docs/DEPLOY.md`, "Per-namespace policy"). Each key is lowercased, every byte
outside `[a-z0-9_.-]` replaced with `_`, a non-letter first character
prefixed `l_`, and capped at 64 bytes (`dsl.SanitizeAttributeKey`); each value
is truncated to 256 bytes with control characters stripped
(`dsl.SanitizeAttributeValue`). Two keys that fold to the same attribute keep
only the one that sorts first.

## Example

See `examples/http_post.ork.yaml` for a post → archive → summarize pipeline that
uses the first-party `http`, `file`, and `shell` OCI activity images with
artifact hand-off. Every shipped example carries the document header after its
comment header. Every shipped example is compiled by
`TestCompile_AcceptsEveryShippedExample`. `examples/README.md` lists every
shipped example and what it needs to run, and `docs/ORKFLOW_PATTERNS.md` is the
best-practice guide they illustrate.
