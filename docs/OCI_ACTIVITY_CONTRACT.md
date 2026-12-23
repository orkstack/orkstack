# OCI Activity Contract

This document is the contract under which every OrkStack task executes. It
is normative: where it says MUST, an implementation that does otherwise is
wrong. Where it says SHOULD, a deviation needs a recorded reason.

Scope: the engine↔Orker wire, the container-facing filesystem ABI, the durable
commit protocol, image resolution, delivery and policy, Orker dispatch,
failure categories, the security profile, and the first-party activity images.
It does not design a plugin marketplace, a general policy engine, or a second
runtime. A long-lived container an Orker keeps running, such as an event
source's, is a service, not a task: its contract is the
[Orker Service Contract](ORKER_SERVICE_CONTRACT.md).

An image author needs §0, §3, §8.2 and §10. Everything else is how the
platform keeps the promises §3 makes. The rationale behind the rules that look
arbitrary — and were each found by a failing probe — is collected in §14;
the tests named throughout hold the tree to them. Grounding: `AGENTS.md`
§§1–15.

---

## 0. The one-paragraph version

An Orkflow task names an **activity** (`uses:`). When a version is created, the engine
resolves that name through an **activity catalog** to a registry reference and
then to an immutable **index digest**, and stores both inside the immutable
Orkflow version. At run time the engine schedules one Temporal activity,
`ExecuteTask`, whose input is a proto message carrying coordinates, the pinned
image, the raw `with:` block, and **references** to upstream results — never
their bytes. An Orker receives it, checks object storage for a durable
`commit.json` under a deterministic key, and if one exists returns it without
running anything. Otherwise it checks the image against the run's image
policy, builds a `/orkstack` workspace on local disk, bind-mounts it into a
locked-down container, streams stdout and stderr, heartbeats for the whole
run, and on exit `0` validates `/orkstack/output/values.json`, uploads
artifacts, writes `commit.json` with a create-if-absent conditional write, and
only then reports success to Temporal. Any non-zero exit fails the activity
with a category that decides whether Temporal retries.

---

## 1. Ownership: who knows what

This table is the contract's spine. Every later section is consistent with it.

| Fact | Engine (`cmd/ork`, `internal/engine`, `internal/api`) | Orker (`cmd/orker`, `internal/orker`) | Container | Object store |
|---|---|---|---|---|
| Orkflow YAML, compiled IR, definition digest | **owns** — compiles, resolves images, stamps digest | never sees YAML | never | holds the immutable version document |
| Activity name → image reference | **owns** — the activity catalog is engine config | never resolves a name | never | — |
| Image reference → index digest | **owns** — resolved once, at create | verifies the pin on pull | never | — |
| Image policy | **owns** — composes the policy in force at submit, checks it at validate, create and submit | re-checks it at dispatch and verifies signatures itself | never | holds the deployment floor |
| Which version a run uses | **owns** — `@current.json` at submit; the run pins it | receives the pin as a coordinate | never | holds the pointers |
| Pool → Temporal task queue | **owns** (`internal/task/pool.go`) | binds exactly one queue at boot | never | — |
| Template rendering | **never** — determinism | **owns** — renders `with:` after staging artifacts | sees only the rendered result | — |
| Registry credentials | resolve-only (manifest, config-blob and signature GETs), read-only, no push, no execution | pull and signature-read credentials | **never** | — |
| Temporal credentials | yes | yes | **never** | — |
| Object-store credentials | yes | yes | **never** | — |
| Upstream artifact bytes | **never** — references only | materializes them into the workspace | reads the files it was given | holds them |
| Container runtime | never | **owns** — the only Docker/OCI caller in the repo | is the workload | — |
| Exit code | receives it in the result | captures it | produces it | recorded in `commit.json` |
| `values.json` | receives it inline only when ≤ 4 KiB, for display | validates, uploads | writes it | holds the authoritative copy |
| Live logs | reads chunks | writes chunks | writes stdout/stderr | holds the chunks |
| Durable commit record | reads it for archive | writes it, exactly once | never sees it | **holds it — it is the record** |
| Per-attempt record (phases, outcome) | reads it | writes it, best-effort | never sees it | holds it |
| Failure category | projects it into `Error.category` | assigns it | expresses only an exit code | recorded on failure paths |
| Secrets | resolves references to a source | materializes files, deletes them after | reads files it was told about | never (secret bytes never stored) |

Three rules follow and are enforced everywhere below:

1. **The container never holds a platform credential.** The Orker is the
   security boundary (AGENTS.md §2.3).
2. **Bytes never travel through Temporal.** The engine's inputs and the Orker's
   results carry references. The only exception is a `values.json` of at most
   4 KiB, copied inline purely so the engine's read model can display it.
3. **The engine never touches a filesystem or a registry inside workflow code.**
   Image resolution happens at *create*, and the policy and every
   configuration-derived value at *submit*, in `internal/api` — never in
   `internal/engine`'s deterministic workflow.

---

## 2. Proto contract

### 2.1 Compatibility rule

> **Field numbers are never reused or renumbered.** A removed field is
> `reserved`. Go APIs, the DSL surface, and the `internal/task` structs may be
> replaced outright.

`orkflow.proto` carries `reserved 8; reserved "queue";` and
`reserved 2; reserved "plugin";` on `Task` (and `run.proto` the same `2` on
`TaskRun`), and `namespace.proto` reserves `Pool.plugins` the same way, so a
stale stored document can never be re-read as a pool selection or an image.
The DSL compiler decodes strictly: a document carrying any key the schema does
not define is refused. `make proto` runs `buf lint` and `buf generate`;
`make proto-breaking` runs `buf breaking` against origin's release tags in the
tree's history (the newest release tag the tree descends from, B, and for each
series not newer than B the newest patch whose commit is not in its history),
under `buf.yaml`'s `WIRE_JSON` rules. It is a gate of the full proof and of
`make merge-check`. A renumbered or retyped field fails, and so does a removed
element that `scripts/proto-removals.txt` does not list with its BREAKING
entry and its reason. A removed field reserves its number, its name and its
JSON name, and the API refuses a request that still sends it.

**Additive contexts are set only when used.** Every optional context added to
`ExecuteTaskInput` after field 22 — `telemetry = 23`, `pin = 24`,
`image_policy = 25`, `each = 26`, `cache = 27`, `join = 28` — is set ONLY for
a task that uses the feature, so every other payload stays byte-identical and
old histories replay unchanged. Submit asks the task's pool what it can run
(`DescribeOrker`, §6.5) and refuses a pinned task on a pool whose Orker hosts
no pins (`max_concurrent_pins` 0), and a fan-out, a cached task or a container
failure handler on a pool whose Orker predates the feature (`each_supported`,
`cache_supported`, `join_supported` false) and could not decode its context.
The probe asks every uncordoned Orker of the pool, counting one only waiting
out a store outage, and one that lacks the
feature refuses the pool, so every Orker of a pool must run a release that
supports what the pool is sent (`docs/DEPLOY.md`, §1).

### 2.2 `proto/orkstack/v1/activity.proto`

The file is authoritative; its field comments carry the per-field detail.
What each message is for, and the rules that are easy to break:

| Message | Role |
|---|---|
| `ImageRef` | an image resolved to an immutable reference (§4) |
| `ResourceRequest`, `NetworkMode`, `SecretRef` | what a task asks the Orker for (§9) |
| `WorkspaceLimits` | the deployment-wide contract limits, below |
| `UpstreamRef` | one completed ancestor's contribution: `commit_uri`, the `values` ref, artifact refs — references only, so fan-in is O(ancestors) small records |
| `PinContext`, `ReleasePinInput` | a pinned task's pin name, the `instance_id` of this opening, and its lifetime (§3.1, §6.4) |
| `EachContext`, `EachUpstream`, `EachSource` | one item of a fan-out, and a fan-out upstream's item count (§3.1, §3.2) |
| `JoinPolicy`, `NeedOutcome`, `JoinContext` | a failure handler's policy and how each of its needs ended (§3.2) |
| `CacheScope`, `CacheContext`, `CacheResult`, `CacheSource`, `CacheMemo`, `CacheOutcome` | memoized completion (§5.4.1); none of it reaches a container |
| `ExecuteTaskInput` | the argument of `ExecuteTask` — the seam |
| `ExecuteTaskResult` | what an Orker returns for a SUCCEEDED activity |
| `ActivityCommit`, `CommitRef` | the immutable completion manifest and a pointer to its stored bytes (§5) |
| `ActivityFailureDetail` | what a FAILED activity carries as its `ApplicationError` details |
| `DescribeOrkerResult`, `OpenPin` | the pool-liveness probe's payload and the Orker's capabilities (§6.5) |

`WorkspaceLimits` are engine configuration, uniform across a deployment —
which is what lets them travel on the run plan and lets the engine run its own
`INPUT_TOO_LARGE` check. They also appear verbatim in `task.json` so a workload
can respect them instead of discovering them by failing. Orker-local
*resource* policy (cpu, memory, pids) is deliberately not here: it varies per
pool, and reaches the workload as effective values in `task.json` instead
(§9.3).

| Limit | Default | Setting |
|---|---|---|
| `values_max_bytes` | 262144 (256 KiB) | `ORK_VALUES_MAX_BYTES` |
| `artifact_max_count` | 256 | `ORK_ARTIFACT_MAX_COUNT` |
| `artifact_max_bytes` (per artifact) | 5368709120 (5 GiB) | `ORK_ARTIFACT_MAX_BYTES` |
| `log_max_bytes` (durable log, per stream per attempt) | 16777216 (16 MiB) | `ORK_LOG_MAX_BYTES` |
| `commit_max_bytes` (serialized `ActivityCommit`) | 4194304 (4 MiB, §5.3) | `ORK_COMMIT_MAX_BYTES` |

Rules the field comments state and every change must keep:

- **`ImageRef.pinned` is the only string that may be pulled or run**:
  `{registry}/{repository}@{index_digest}`. `reference` is what the author
  wrote and is never pulled. `platforms` is in the index's own order.
  `platform_digest`, `platform` and `delivery` (`"registry"` or `"embedded"`)
  are per-execution facts only an Orker fills, and only into results, commits
  and attempt records. Field 8 (`resolved_at`) is **removed**, not merely
  excluded from the digest: `ImageRef` lives inside the immutable version
  document, and a per-creation timestamp there would turn every repeated creation of an
  unchanged document into a version conflict (§4.4).
- **`ExecuteTaskInput` MUST NOT exceed 262144 serialized bytes** (AGENTS.md
  §2.2). The engine checks this deterministically before scheduling and fails
  the task `ContractViolation/INPUT_TOO_LARGE`.
- **`idempotency_key` is exactly `"{namespace-or-default}/{run_id}/{task_id}"`**
  (an item of a fan-out appends `/{index}`), unchanged across every retry. Its
  JSON name equals the `task.json` key on purpose.
- **`commit_uri` is composed by the engine** from the commit-store root the
  run plan carries plus the run and task coordinates (§5.2). The Orker uses the
  value it was sent and never re-derives one.
- **`with` is the RAW, un-rendered block.** Rendering stays in the Orker,
  because `artifact "<task>/<name>"` resolves to a path only the Orker knows
  after staging, and the workflow must stay deterministic.
- **`env` is the task's own `env:`. The platform puts nothing there**:
  required platform state travels as files (§3.7).
- **`ExecuteTaskResult.values_json` is `bytes`, not a `Payload`.** It is the
  workload's exact `values.json` bytes, present only when the file is at most
  4096 bytes, for the read model only; nothing downstream renders from it. A
  `google.protobuf.Struct` round trip reorders keys, normalizes numbers,
  decodes escapes and silently corrupts integers beyond float64's exact range
  (§14.9), so a field that promises byte identity cannot be one.
- **`CommitRef.sha256` is the sha256 of the exact bytes written to, or read
  from, the store.** It MUST NEVER be recomputed by re-marshalling a decoded
  `ActivityCommit`: `protojson` deliberately varies its output across builds
  (§14.10).
- **`ExecuteTaskResult.attempt`** is the ordinal of the attempt that produced
  the result (`docs/STORAGE.md`, "Attempt ordinals") — the attempt's own claim
  on a fresh run, `commit.attempt` on an adopted one — because workflow code
  cannot read the Orker's claim and an adopted result carries a reference, not
  the commit body. It is the number the attempt's record, log and container
  label carry, and it may differ from Temporal's own attempt count: an attempt
  stopped before its claim takes no ordinal.
- **A failure produces no `ExecuteTaskResult`.** It is an `ApplicationError`
  whose single details argument is an `ActivityFailureDetail` (reason code,
  category, exit code, the artifacts and logs the failure path uploaded, scan
  notes, image, attempt, Orker, start time). The engine populates the failed
  `TaskRun` from it exactly as it does from a result, so a failed attempt is
  as inspectable as a successful one.
- **`ActivityCommit.schema_version` is 1.** A reader that does not know the
  value refuses the commit (`COMMIT_SCHEMA_UNSUPPORTED`) rather than guessing.

### 2.3 Other proto files

- `common.proto`: `FailureCategory` (§8.1) — its value names are also the
  exact Temporal `ApplicationError` type strings — and `Error{code, message,
  details, retryable, category}`.
- `orkflow.proto`: `Task.uses` is the only image-selecting field in the DSL;
  `Task.image` is the engine's create-time resolution of it, stamped into the
  version document; `Task.run_as_orker_user` is the §3.1 escape hatch, part of
  the canonical form.
- `run.proto`: `TaskRun` says what the commit protocol produced (`values_ref`,
  `commit`, `exit_code`, `system_artifacts`, `retry_state`) and is the read
  model, never the authority. `TaskAttempt` is the per-attempt record of
  §7.1 step 16; `PhaseSpan` is one phase of it; `ReservedResources` is what
  the Orker reserved for the attempt.
- `image_policy.proto`: `ImagePolicy` (the stored deployment floor) and
  `ImagePolicySelection` (the policy in force for one run, carried on
  `ExecuteTaskInput.image_policy`, §4.7).
- `activity_service.proto`: `ActivityService.ListActivities` (the catalog,
  resolved, ordered by name, with each image's declared interface) and
  `DescribeOrker` (the pool-liveness probe, §6.5). `run_service.proto`:
  `RunService.InspectRun` and its `LiveAttempt` (§6.6). Each service has its
  own file, so a client loads only the schemas of the service it calls.

---

## 3. The `/orkstack` workspace

The filesystem is the activity API. A workload needs `cat`, a JSON reader, and
a redirect. If it needs anything else, this section is wrong.

### 3.1 Layout

```
/orkstack/
├── input/                          read-only bind, mode 0555
│   ├── task.json                   0444  the activity context (§3.2)
│   ├── config.json                 0444  the rendered `with:` block (§3.3)
│   ├── run.json                    0444  the run input payload
│   ├── secrets/                    0555  separate read-only bind
│   │   └── <secret-name>           0444  exact secret bytes, no trailing newline added
│   ├── artifacts/                  0555
│   │   └── <producer-task>/
│   │       ├── <safe-name>         0444  one regular file per input artifact
│   │       └── <item>/             0555  FAN-OUT PRODUCER ONLY: one per item, 00000…
│   │           └── <safe-name>     0444  that item's artifact
│   ├── each/                       0555  BATCHED LINES FAN-OUT ITEM ONLY
│   │   └── lines.jsonl | lines.txt 0444  that batch's lines (§3.2)
│   └── upstream/                   0555
│       └── <task-id>/
│           ├── values.json         0444  that ancestor's committed values.json
│           └── <item>/             0555  FAN-OUT PRODUCER ONLY: one per item, 00000…
│               └── values.json     0444  that item's committed values.json
├── output/                         read-write bind, mode 1777
│   ├── values.json                 written by the workload — REQUIRED
│   └── artifacts/                  1777  one regular file per output artifact
├── shared/                         read-write bind, mode 1777 — PINNED TASKS ONLY
└── tmp/                            read-write bind, mode 1777
```

The container's working directory is `/orkstack`. The root filesystem is
read-only (§9.2), so `/orkstack/tmp` is the workload's scratch space; `/tmp`
inside the container is a separate small tmpfs (`ORK_ORKER_TMPFS_BYTES`,
default 64 MiB).

**Upstreams.** A task is staged the committed `values.json` and artifacts of
every succeeded ancestor in its `needs` closure, each re-verified against its
recorded sha256 (`INPUT_ARTIFACT_CORRUPT` otherwise). A **fan-out producer's
items** are staged one directory per item, `<item>` the 0-based index
zero-padded to five digits so a sorted listing is item order. A fan-out has no
single `values.json`, so the item directories are all there is under
`upstream/<task>/`; both directories exist even for zero items. They are staged
only for a **direct** dependent — a task that names the fan-out in its own
`needs:` — and each item's commit is identity-checked and digest-verified
exactly as an adopted commit is (§5.4).

**`/orkstack/shared` exists only for a pinned task**, and it is the one mount
whose lifetime is not the attempt's: every task of one pin, and every attempt
of each, sees the same directory for the life of the pin (`docs/DSL.md`,
"Pins"). It is bound from the pin host's
`ork-pin-<run>-<pin>-<instance>/shared/` under `ORK_ORKER_WORKDIR`, whose
parent is `0700` and Orker-owned, exactly as a per-attempt directory is. Every
path component is Orker-constructed and validated, so no definition can name a
host path (§9.1). It is neither an input tree (never sealed) nor an output tree
(nothing in it is scanned, hashed, uploaded or committed), and no secret is
written under it; a file that must outlive the pin is copied to
`output/artifacts/`. For an unpinned task the mount and `paths.shared` are
absent.

**`/orkstack/identity` exists only for a task that declares an identity**
(`docs/TASK_IDENTITY.md`, "On the Orker"). It is bound read-only, a mount of
its own beside the sealed input tree, because a token changes while the
container runs: each identity is a directory `<name>/` whose `token` (the
compact JWT, no trailing newline) and `expiration` (an RFC 3339 instant) are
links through `current`, which a refresh moves to a whole new set with one
`rename(2)`. A reader that needs both files reads them through one opening
of `current`. Nothing signals the workload: it reads the file again when it
needs a token. The directory is made under `orker.identity.dir`, on
memory-backed storage where the Orker has any, and is removed with the
attempt. For a task with no identity the mount, `paths.identity` and
`identities` are absent.

**`/orkstack/credentials` exists only for a task that declares a credential**
(`docs/PROVIDERS.md`). It is bound read-only beside `/orkstack/identity`, for
the same reason and from the same storage: each credential is a directory
`<name>/` whose files, and `expiration` where the credential expires, are
links through `current`, which a refresh moves to a whole new set with one
`rename(2)`. It is removed with the attempt. A secret read through a grant is
a file under `/orkstack/input/secrets/` like any other, and is not refreshed.
For a task with no credential the mount, `paths.credentials` and
`credentials` are absent.

**Permissions.** The host per-attempt directory is `0700`, owned by the
Orker's user, so no other host user can traverse into a `1777` child. Inside,
the workload runs as whatever UID its image chooses, so every directory it
must write is world-writable with the sticky bit and every file it must read
is `0444` (§14.3).

**Readability is not guaranteed by the mount.** `1777` guarantees the workload
can *create* a file, not the mode it lands with: under `umask 077` a workload
writes a `0600` `values.json` that a differently-UID'd Orker cannot read on a
native filesystem, while a VM-shared bind mount remaps ownership and reads
fine (§14.8). No mount configuration fixes this, so three measures apply:

1. **Detect and fail terminally.** After the container exits the Orker opens
   every file it must read. One it cannot open is
   `ContractViolation/OUTPUT_NOT_READABLE`, naming the file, its mode, its
   owner and the fix (`umask 022`). It is non-retryable because the image will
   do the same thing on every attempt; classifying it as a retryable upload
   failure would loop forever against deterministic behaviour.
2. **An explicit escape hatch.** A task may set `runAsOrkerUser: true`, or an
   Orker `ORK_ORKER_FORCE_USER=1`, which runs the container as the Orker's own
   user so the Orker owns every written file whatever the umask; `task.json`
   then reports `task.runAsOrkerUser: true`. The dispatcher asks for the
   intent (`ContainerSpec.RunAsOrker`) and the runtime renders it: the docker
   CLI as `--user <orker-uid>:<orker-gid>`, and the podman CLI on a rootless
   engine as `--userns=keep-id --user <orker-uid>:<orker-gid>`, measured to
   land as the Orker. Under a user namespace the CLI cannot keep (a rootless
   Docker daemon, `userns-remap`, the docker CLI against a rootless Podman
   socket) that uid is another user on the host, so the boot probe checks the
   rendering: its container writes a `0600` file as the
   Orker's user, and when the Orker cannot read it back, a task that asks for
   the hatch fails `InfrastructureError/RUN_AS_ORKER_UNAVAILABLE`, which is not
   retried, and an Orker with `ORK_ORKER_FORCE_USER` refuses to start with
   that reason. It is opt-in because it overrides the image's own `USER` and
   breaks images that need their baked-in identity.
3. **First-party images set `umask 022`** before writing anything (§10.1).

Rejected alternatives: `--group-add` plus a setgid directory propagates group
*ownership*, not group *permission*; an Orker-run `chmod -R` relabel container
needs UID 0 and `CAP_FOWNER`, which §9.1 forbids. The Orker MUST NOT assume it
owns files the workload wrote, only that it can open them — and it verifies
even that.

**Removal is not guaranteed by the mount either.** The Orker removes the
attempt's directory when the attempt ends, and a pin's when the pin ends, and
first makes every directory in the tree that it owns writable. It cannot do
that to a directory a workload created as another UID: unlinking an entry
needs write on its *directory*, and chmod needs ownership. So a directory the
workload made `0755` under `tmp/`, `output/` or `shared/` stays on the host
with everything in it, and so does the directory above it. The attempt's
outcome is unchanged. The Orker logs `attempt cleanup: a directory could not
be removed and is left on disk`, with the directory that refused the removal,
its mode and owner (`refused_by`), and counts the attempt
(`ork.orker.workspace_cleanup_failures`); a pin's release reports the same
in its error. First-party images leave no such directory (§10.1 rule 11), and
`runAsOrkerUser` is the escape hatch for any other image.

**Host placement.** The workspace root is a per-attempt directory under
`ORK_ORKER_WORKDIR`, which MUST be a path the container daemon can bind-mount
(on macOS with a VM-hosted daemon `$HOME` is shared and `/var/folders` is not,
which is why `make up` uses `.data/work`) and whose path holds no comma or
control character, which a container mount cannot carry. The Orker probes this
at boot and refuses to start with `InfrastructureError/WORKDIR_NOT_BINDABLE`
rather than failing every task later.

The boot probe runs a container built exactly as a task's is: the same spec
builder and the same §9.2 argument vector, a task's four mounts from a probe
directory under the work root, the policy's default resources, network `none`,
the escape hatch's user, and the image
`docker.io/library/alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf`
(`orker.BindProbeImage`, qualified and pinned, so no short-name search list or
moved tag decides what runs). It judges what the daemon gave that container,
from the host and from inside it (`internal/orker/boot_probe.go`):

- **The bind is the Orker's directory.** The container reads back a nonce the
  Orker wrote into `input/`, and the Orker reads back one the container wrote
  into `output/`. A daemon that satisfies a bind with a directory of its own,
  as Podman's Docker-compatible socket does with a missing source, fails it,
  as `WORKDIR_NOT_BINDABLE`.
- **The posture is a task's.** `NoNewPrivs` is 1; `Seccomp` is 2; `CapEff`,
  `CapPrm` and `CapBnd` are zero; `/`, `/run`, `/var/tmp`, `/orkstack/input`
  and its secrets are read-only; `/tmp` is `nosuid,nodev,noexec`; no
  `*_proxy` variable is in the environment (printed by name only, never by
  value); and on cgroup v2 `memory.max`, `pids.max` and `cpu.max` are what the
  container asked for. Anything weaker refuses boot as
  `InfrastructureError/RUNTIME_POSTURE_REFUSED`, naming each fact, and so
  does a refusal of the container that is neither a bind nor a deadline, and
  a non-zero exit (the probe's script always exits 0). Two limits: `Seccomp:
  2` shows that a filter is active, not that it is the default profile, which
  the spelling `seccomp=builtin` decides; and on a host whose cgroup is not v2
  alone the limits are not read, and the Orker logs that it did not read them.
- **A cancelled workload hears SIGTERM.** A second container, built the same
  way and started once the first has passed, traps SIGTERM, says it is ready, and is
  cancelled exactly as a task is (§6.3: SIGTERM through the runtime, the
  default 30-second grace, then SIGKILL). The file its trap writes into
  `output/` decides. A workload that never heard SIGTERM refuses boot as
  `InfrastructureError/RUNTIME_POSTURE_REFUSED`, quoting the security label
  and the signal masks it ran with: rootful Podman under AppArmor 5 runs the
  workload under a stacked label its profile does not let the container's
  init signal ([DEPLOY.md](DEPLOY.md), "Rootful Podman under AppArmor").
- **The escape hatch lands as the Orker** (measure 2 above).

The probe runs containers, so each step of it that waits on the daemon
(identifying the engine, asking whether the probe's image is local, each of
two attempts to run each of its two containers, and the second one's ready
file) has a budget of its own
(`ORK_DOCKER_BIND_PROBE_TIMEOUT`, 2 minutes). An attempt that overruns it, or that the daemon ends with a deadline
error of its own, is tried once more. A daemon that is still too slow refuses
boot as `BIND_PROBE_TIMED_OUT`, which says the daemon is slow and nothing about
the work root. `WORKDIR_NOT_BINDABLE` is kept for a work root whose path holds
a comma or control character, a bind the daemon refused within its budget in
its own words, a bind that is not the Orker's directory, and a probe directory
that cannot be made; none of those is tried again.

The probe's two containers are labelled `ork.task` (`bindprobe`,
`sigprobe`) and `ork.orker`, the Orker's identity, as a task's are (§5), and
neither is left to the daemon's `--rm`, which fires only when a container
exits and never for one created and not started. The Orker removes each
itself before the probe returns, however it ends: passed, refused, timed out,
or stopped while a container's `run` was still in flight (one cut off between
the daemon's create and its start is left created and never started). A
removal that fails is named in the refusal or logged, and tried again every
30 s while the Orker runs. One the Orker could not remove, because it was
killed first or the daemon finished a create the CLI had given up on, is reaped
by that label at the next boot under the same
`ORK_ORKER_ID` (or the same work root, for the default identity); until then
`ps --all --filter label=ork.orker=<id>` lists it, and a test's is listed by
`proofrun clean` by the work root its mounts lie in.

**Secrets.** `/orkstack/input/secrets` is a separate bind of a per-attempt
directory the Orker creates, populates, mounts read-only, and removes on every
exit path of a live process (§9.4). It lies on a memory-backed filesystem of
its own, never on disk, apart from identity files and outside the work root
(`orker.secrets.dir`, [DEPLOY.md](./DEPLOY.md)); an Orker with none fails a
task that names a secret `SECRETS_STORAGE_UNAVAILABLE`. Secret bytes never enter a proto message, Temporal history, the
archive, a log chunk or `task.json` (§9.4).

### 3.2 `input/task.json`

The complete activity context, as one JSON object. Every field a workload
could otherwise want from an environment variable lives here, because
environment variables are not part of the ABI (§3.7). Key casing is
lowerCamelCase, matching every other JSON surface OrkStack emits
(`docs/JSON.md`).

```jsonc
{
  "schemaVersion": 1,
  "idempotencyKey": "default/ork-01m6qt8vete0691h2jn074a2yk/migrate",

  "run": {
    "id": "ork-01m6qt8vete0691h2jn074a2yk",
    "namespace": "default",
    "orkflow": {
      "name": "deploy",
      "version": "1.4.0",
      "definitionDigest": "sha256:6f1c…"
    }
  },

  "task": {
    "id": "migrate",
    "attempt": 2,
    "pool": "main"
  },

  "image": {
    "reference": "ghcr.io/acme/migrate:v3",
    "pinned": "ghcr.io/acme/migrate@sha256:9ab2…",
    "indexDigest": "sha256:9ab2…",
    "platformDigest": "sha256:41de…",
    "platform": "linux/arm64",
    "delivery": "registry"
  },

  "limits": {
    "timeoutSeconds": 300,
    "cancellationGracePeriodSeconds": 30,
    "valuesMaxBytes": 262144,
    "artifactMaxCount": 256,
    "artifactMaxBytes": 5368709120,
    "logMaxBytes": 16777216,
    "commitMaxBytes": 4194304
  },

  "resources": { "cpu": "2", "memory": "4Gi" },
  "network": "none",

  "paths": {
    "input": "/orkstack/input",
    "config": "/orkstack/input/config.json",
    "runInput": "/orkstack/input/run.json",
    "secrets": "/orkstack/input/secrets",
    "output": "/orkstack/output",
    "values": "/orkstack/output/values.json",
    "artifacts": "/orkstack/output/artifacts",
    "tmp": "/orkstack/tmp"
  },

  "inputs": {
    "artifacts": [
      {
        "producer": "build",
        "name": "dist.tar.gz",
        "nameB64": "ZGlzdC50YXIuZ3o",
        "path": "/orkstack/input/artifacts/build/dist.tar.gz",
        "sizeBytes": 10485760,
        "sha256": "3b1f…",
        "contentType": "application/gzip"
      }
    ],
    "upstream": [
      { "taskId": "build", "valuesPath": "/orkstack/input/upstream/build/values.json" }
    ]
  },

  "secrets": [
    { "name": "db_password", "path": "/orkstack/input/secrets/db_password" }
  ]
}
```

`paths` is redundant with the fixed layout on purpose: a workload that reads it
never hardcodes a path, and a future layout change stays a data change.

**Feature keys appear only for the task that uses the feature** — absent as
keys, never written empty — so each addition is additive under the version
rule below and an image that has never heard of the feature loses nothing:

- **A pinned task** carries `task.pin` (`name`, the pin as its author named
  it; `instanceId`, one opening of it within the run, which keys the shared
  directory and is informational to the workload) and `paths.shared`.
- **An item of a fan-out** carries `each` (`index`, `count`, `as`, and `item`,
  the element itself as exact JSON). `task.id` stays the fan-out's.
- **An item of a fan-out over an artifact's lines** (`each.over_artifact`)
  carries `each.lines` (§3.2 table): where its line or batch came from. A
  batched item has no `each.item` and no `each.as`; it reads its lines from the
  read-only file `/orkstack/input/each/lines.jsonl` (`format: jsonl`) or
  `/orkstack/input/each/lines.txt` (`format: lines`), each line as the source
  holds it without its CR, one LF after each, empty lines left out, at most
  64 MiB.
- **A task with a fan-out among its direct upstreams** carries
  `inputs.eachUpstream`, so it can tell "zero items" from "no such upstream".
  A failure handler of an `on_item_failure: continue` fan-out that failed
  (`docs/DSL.md`, "When an item fails") also reads
  `inputs.eachUpstream[].failed`: the items that did not succeed, which are
  not staged.
- **A failure handler** (`join:` `any_failed` or `all_done`, `docs/DSL.md`,
  "Joins and failure handlers") carries `join`: the policy and how each need
  ended, in `needs:` order:

  ```jsonc
  "join": {
    "policy": "any_failed",
    "needs": [
      { "taskId": "deploy", "status": "FAILED",
        "error": { "code": "TASK_FAILED", "category": "ActivityFailed",
                   "message": "container exited with status 1", "details": "task \"deploy\"" } },
      { "taskId": "smoke", "status": "CANCELED",
        "error": { "code": "TASK_CANCELED", "category": "Cancelled", "message": "canceled" } }
    ]
  }
  ```

  Submit refuses a container failure handler on a pool whose Orker cannot
  write `join` (§2.1), so a handler can rely on the key. A need fail-fast
  stopped while it ran is `CANCELED` with an `error`, never `FAILED`; a need
  that never started is `CANCELED` or `SKIPPED` with no `error`. A direct need
  that `FAILED` after writing output artifacts has them staged exactly like a
  succeeded upstream's — under `input/artifacts/<need>/`, listed in
  `inputs.artifacts` — with no `inputs.upstream` entry, because a failed need
  has no values.
- **A task of a child run that names an artifact input**
  (`{{ artifact "_inputs/<name>" }}`, docs/DSL.md "Passing artifacts to a
  child run") has it staged under the reserved producer `_inputs`: at
  `input/artifacts/_inputs/<name>`, listed in `inputs.artifacts` with
  `producer` `_inputs`, and with no `inputs.upstream` entry, since nothing
  produced values for it. Only the inputs the task names are staged. No task
  id can be `_inputs`.
- **A deployment that exports traces** adds `trace` (`traceparent`, and
  `tracestate` when there is one, at most 512 bytes, W3C header form): the
  context of the attempt's own span. A workload that wants to join the trace
  propagates the two strings verbatim to whatever it calls next. It carries no
  baggage, and no environment variable carries it.

**Artifact names are UTF-8; paths are derived and lossy.** `path` is produced
by the Orker's `safeComponent` rule, which rewrites separators, dot segments
and long names, so it cannot carry the logical name. `name` is the exact
logical name and `nameB64` (RawURL base64 of its bytes) is **always**
present, so a workload never has to reverse `safeComponent`. Names are valid
UTF-8 by construction, because the wire cannot carry anything else (§3.5).

#### The schema, field by field

Required means always present; a workload may rely on it. Optional means
present only under the stated condition; a workload MUST tolerate its absence.

| Path | JSON type | Req. | Empty form | Meaning |
|---|---|---|---|---|
| `schemaVersion` | integer | required | — | Major version of this file. `1` today. |
| `idempotencyKey` | string | required | — | `"{namespace}/{runId}/{taskId}"`, stable across retries; for an item of a fan-out `"{namespace}/{runId}/{taskId}/{index}"`, stable across that item's retries. A task a resume runs again is a new logical activity with a key of its own, `"{namespace}/{runId}/{taskId}@r{scope}"` (an item's `"…@r{scope}/{index}"`), stable across that rerun's retries (`docs/STORAGE.md`) |
| `run.id` | string | required | — | Opaque run id. Never parsed by anything. |
| `run.namespace` | string | required | `"default"` | Resolved, never empty |
| `run.orkflow.name` | string | required | — | name |
| `run.orkflow.version` | string | required | — | pinned version string; for a document never created, run locally by `orkctl task run -f`, its content hash (§4.4) |
| `run.orkflow.definitionDigest` | string | required | — | `sha256:<64 hex>` (§4.4) |
| `run.context` | string | required | — | the run context's marker: `available` (every run-context key below that applies is present), `cached` (a cached task: the run-describing keys are left out, below), or `unavailable` (the input carries no run context: a local run of no recorded run (§10.4), `orkctl activity test`). Check it before trusting the absence of any run-context key |
| `run.createdAt`, `run.startedAt` | string | optional | absent | RFC 3339 UTC: when the run was created and when it started executing; present when `run.context` is `available` |
| `run.deadline` | string | optional | absent | RFC 3339 UTC: the run's deadline, for a run whose definition declares `timeout:` (a child's is its own `timeout:`'s); `available` only |
| `run.origin` | object | optional | absent | what started the run; `available` only. `kind` (`SUBMIT`, `TRIGGER`, `SCHEDULE`, `RUN_AGAIN`, `PARENT_RUN`, `EVENT_SOURCE`), `id` (the trigger, schedule, event source or source run; for `PARENT_RUN` the parent run), `reference` and `description` (caller-supplied, at most 256 B; an `EVENT_SOURCE`'s `reference` is text whoever published the message chose), `principal` (who asked: asserted by a gateway unless `principalVerified` is true); `schedule` for `SCHEDULE`: what the fire told the run, `nominalTime`, `nominalTimeLocal`, `firedAt`, `kind` (`SCHEDULED` or `BY_HAND`), `timeZone`, and `dataInterval` (`start`, `end`, `startUtc`, `endUtc`, `startDate`, `endDate`) or `dataIntervalAbsent` (`FIRST_FIRE_TIME`, `SEARCH_EXHAUSTED`, `JITTERED`); a data interval needs the schedule's `jitter: 0` ([ORKFLOW_SCHEDULES.md](./ORKFLOW_SCHEDULES.md#what-a-fire-tells-its-run), "What a fire tells its run") |
| `run.parent` | object | optional | absent | for a child run only: the parent's `runId`, the composed `taskId` that started this run, and its `orkflow` (name, version, definitionDigest) |
| `run.root` | object | optional | absent | the run at the top of the composed chain, the run itself for a top-level run: `runId`, `orkflow` and `origin`; inside an Orkflow another namespace shared, at any depth, the root's `origin` has no `principal`, `principalVerified` or `reference` |
| `task.id` | string | required | — | name |
| `task.attempt` | integer | required | — | 1-based Temporal attempt; it may differ from the ordinal the attempt's record and log carry (`docs/STORAGE.md`, "Attempt ordinals"), and it can repeat: a task run again after an interruption (AGENTS.md §4) starts again at 1. It identifies no attempt; key work that must not repeat on `idempotencyKey` |
| `task.ownAttempt` | integer | optional | absent | 1-based count of this task's own attempts, interruptions (AGENTS.md §4) excluded; present when `run.context` is `available` or `cached` |
| `task.maxAttempts` | integer | optional | absent | the attempts the task's `retry:` declares (`maximum_attempts`; 1 without `retry:` or with 0 or 1). The last attempt is `task.ownAttempt == task.maxAttempts`; present as `task.ownAttempt` is |
| `task.scheduledAt` | string | optional | absent | RFC 3339 UTC: when the task, or this item, became ready and was dispatched; `available` only |
| `task.attemptStartedAt` | string | optional | absent | RFC 3339 UTC: when this attempt started; `available` only |
| `task.pool` | string | required | `"main"` | resolved pool name |
| `task.runAsOrkerUser` | boolean | optional | absent = false | present and true when the Orker overrode the image's `USER` (§3.1) |
| `task.pin` | object | optional | absent | present only for a pinned task |
| `task.pin.name` | string | required in `task.pin` | — | name |
| `task.pin.instanceId` | string | required in `task.pin` | — | one opening of that pin within one run |
| `each` | object | optional | absent | present only for an item of a fan-out task |
| `each.index` | integer | required in `each` | — | 0-based position of this item |
| `each.count` | integer | required in `each` | — | the number of items, counted once by the engine |
| `each.as` | string | required in `each` | — | the name the item is bound to under `.each` in `with:` (default `"item"`) |
| `each.item` | any JSON | required in `each` | — | the element: its exact JSON text for an upstream-task source (key order and number spelling preserved), the protojson rendering of the value for a run-input source |
| `each.lines` | object | optional | absent | present only for an item of a fan-out over an artifact's lines |
| `each.lines.producer` | string | required in `each.lines` | — | the task that wrote the source artifact |
| `each.lines.name` | string | required in `each.lines` | — | the artifact's name |
| `each.lines.nameB64` | string | required in `each.lines` | — | the name as the unpadded base64url of the name, as `nameB64` is elsewhere in this file |
| `each.lines.sha256` | string | required in `each.lines` | — | the source's SHA-256 (lowercase hex) |
| `each.lines.sizeBytes` | integer | required in `each.lines` | — | the source's size |
| `each.lines.format` | string | required in `each.lines` | — | `jsonl` or `lines` |
| `each.lines.line` | integer | required in `each.lines` | — | the 1-based file line, empty ones counted, the item's first line is on |
| `each.lines.batch` | integer | optional | absent | `K`, for a batched item only |
| `each.lines.first` | integer | optional | absent | a batch's first non-empty line's 0-based position among the non-empty lines |
| `each.lines.count` | integer | optional | absent | the number of lines in this batch |
| `each.lines.path` | string | optional | absent | a batch's slice file, `/orkstack/input/each/lines.jsonl` or `lines.txt` |
| `image.reference` | string | required | — | as authored |
| `image.pinned` | string | required | — | `{registry}/{repo}@sha256:…` — what ran |
| `image.indexDigest` | string | required | — | `sha256:<64 hex>` |
| `image.platformDigest` | string | optional | absent | present once the Orker resolved the platform manifest |
| `image.platform` | string | optional | absent | `os/arch[/variant]` |
| `image.delivery` | string | optional | absent | `"registry"` or `"embedded"` (§4.6) |
| `limits.timeoutSeconds` | integer | required | — | container wall clock |
| `limits.cancellationGracePeriodSeconds` | integer | required | — | SIGTERM→SIGKILL window |
| `limits.valuesMaxBytes` | integer | required | — | §3.4 |
| `limits.artifactMaxCount` | integer | required | — | §3.5 |
| `limits.artifactMaxBytes` | integer | required | — | per artifact |
| `limits.logMaxBytes` | integer | required | — | per stream per attempt |
| `limits.commitMaxBytes` | integer | required | — | §5.3 |
| `resources.cpu` | string | optional | absent | the effective value after this Orker's defaults and caps |
| `resources.memory` | string | optional | absent | the effective value after this Orker's defaults and caps |
| `network` | string | required | `"default"` | `"default"` or `"none"` only |
| `paths.*` | string | required | — | all eight fixed keys always present (§3.1) |
| `paths.shared` | string | optional | absent | `/orkstack/shared`, present only for a pinned task |
| `paths.identity` | string | optional | absent | `/orkstack/identity`, present only for a task that declares an identity |
| `identities` | array | optional | absent | present only for a task that declares an identity: each one's `name`, `audience` and `path` (`/orkstack/identity/<name>/token`), never a token |
| `paths.credentials` | string | optional | absent | `/orkstack/credentials`, present only for a task that declares a credential |
| `credentials` | array | optional | absent | present only for a task that declares a credential: each one's `name`, `provider`, `path` (`/orkstack/credentials/<name>`) and `files` (their names), never a value |
| `inputs.artifacts` | array | required | `[]` | never null |
| `inputs.artifacts[].producer` | string | required | — | upstream task id |
| `inputs.artifacts[].name` | string | optional | absent | the exact logical name |
| `inputs.artifacts[].nameB64` | string | required | — | RawURL base64 of the exact name bytes; authoritative |
| `inputs.artifacts[].path` | string | required | — | absolute container path |
| `inputs.artifacts[].sizeBytes` | integer | required | `0` | |
| `inputs.artifacts[].sha256` | string | required | — | hex |
| `inputs.artifacts[].contentType` | string | optional | absent | |
| `inputs.artifacts[].item` | integer | optional | absent | present only for an artifact of a fan-out producer's item |
| `inputs.upstream` | array | required | `[]` | never null |
| `inputs.upstream[].taskId` | string | required | — | |
| `inputs.upstream[].valuesPath` | string | required | — | absolute container path |
| `inputs.upstream[].item` | integer | optional | absent | present only for one item of a fan-out producer |
| `inputs.eachUpstream` | array | optional | absent | present only when a direct upstream is a fan-out |
| `inputs.eachUpstream[].taskId` | string | required | — | the fan-out's task id |
| `inputs.eachUpstream[].count` | integer | required | `0` | how many items the fan-out has; all are staged but those `failed` names |
| `inputs.eachUpstream[].failed` | array | optional | absent | present only for a failure handler of a failed `on_item_failure: continue` fan-out: the ascending indices of its items that did not succeed (failed, cancelled or never dispatched), none of which is staged |
| `join` | object | optional | absent | present only for a failure handler — and always present for one |
| `join.policy` | string | required in `join` | — | `"any_failed"` or `"all_done"` |
| `join.needs` | array | required in `join` | — | one entry per need, in `needs:` order; at most 32 |
| `join.needs[].taskId` | string | required | — | the need's task id |
| `join.needs[].status` | string | required | — | `"SUCCEEDED"`, `"FAILED"`, `"SKIPPED"` or `"CANCELED"` |
| `join.needs[].error` | object | optional | absent | present only when the need recorded an error |
| `join.needs[].error.code` | string | required in `error` | — | machine-readable reason, at most 128 bytes |
| `join.needs[].error.category` | string | optional | absent | one of the five categories (§8.1) |
| `join.needs[].error.message` | string | required in `error` | — | human-readable explanation, at most 1024 bytes |
| `join.needs[].error.details` | string | optional | absent | at most 256 bytes |
| `secrets` | array | required | `[]` | never null; names and paths only, never values |
| `secrets[].name` | string | required | — | `^[A-Za-z0-9._-]{1,128}$` |
| `secrets[].path` | string | required | — | absolute container path |
| `trace.traceparent` | string | optional | absent | present only when this deployment exports traces: the attempt's span |
| `trace.tracestate` | string | optional | absent | present only alongside `traceparent`, and only when there is one; at most 512 bytes |

Each bound on a `join.needs[].error` text is measured on its JSON-escaped
encoding; a cut text ends at a UTF-8 boundary with `…`. The need's full error
stays on its own row of the run.

An absent array is never written as `null`; the Orker emits `[]`. An absent
optional scalar is omitted, never written as `""`.

#### Two policies the file itself cannot state

**Unknown fields.** A workload MUST ignore keys it does not recognize. The
Orker MUST NOT emit a key that is not in the table above for the declared
`schemaVersion`, so an unknown key always means the workload is older than the
platform, never that the platform invented something.

**Version handling.** Within one major `schemaVersion` the platform MUST NOT
remove a field, retype a field, or change a field's meaning; it may only add
optional fields. A workload that reads a `schemaVersion` it does not know MUST
fail loudly rather than proceed on guessed semantics — a wrong result
committed durably is worse than a clean failure.

### 3.3 `input/config.json` and `input/run.json`

`config.json` is the `with:` block after the Orker renders it: a JSON object,
templates resolved, `artifact "<task>/<name>"` already rewritten to the
container path under `/orkstack/input/artifacts/`. `run.json` is the run's
input payload — the same data templates see as `.inputs`. The template context
is `docs/DSL.md`, "Templating".

Rendering is recursive over nested maps and lists, with `missingkey=error`, and
a nil value that a template prints, which Go would print as `<no value>`, is
rejected. Data or text that merely spells those characters (an input of `see
<no value> here`), however they come together, renders as itself: the Orker
notes a nil value where the template prints it, so what is printed is never
guessed from the text. A render failure is
`ContractViolation/RENDER_FAILED`, or `TEMPLATE_BUDGET_EXCEEDED` when the
template went past its limits, and is never retried. A templated value
renders to a **string**: a number arrives in Go's spelling (`1000000` as
`1e+06`), so numbers and structures a workload computes with travel as files,
not through `with:`.

The template helpers are exactly three:

- `artifact "<task>/<name>"` — the staged path of an upstream artifact;
- `env "<NAME>"` — a variable of the **Orker's** environment, readable only
  when the Orker lists it in `ORK_ORKER_ENV_ALLOWLIST` (an unlisted name is a
  render failure). It is not the task's `env:`;
- `sh` — wraps a value in POSIX single quotes, escaping an embedded `'` as
  `'\''`. AGENTS.md §6 requires that shell commands not interpolate untrusted
  input without the templating layer's escaping, and `sh` is that escaping. It
  is the *secondary* mitigation: the primary one is that a first-party
  `command` is an argv array (§10.2), so nothing rendered becomes code.

### 3.4 `output/values.json`

- **REQUIRED.** Exit `0` with no `values.json` is
  `ContractViolation/VALUES_MISSING`. A workload with no result writes `{}`.
- MUST be a **regular file** directly in `output/`. A symlink, whatever and
  wherever its target, a directory, a device, a socket or a FIFO is
  `ContractViolation/VALUES_MALFORMED`, naming `/orkstack/output/values.json`
  and what it is. The Orker follows no link the workload wrote (§9.5).
- MUST be a JSON **object** at the top level. An array, a scalar, or `null` is
  `ContractViolation/VALUES_MALFORMED`.
- MUST NOT write a key twice in one object, at any depth. The bytes are kept
  as written, and two readers could keep different values for the key, so it
  is `ContractViolation/VALUES_MALFORMED`, naming the key and the object that
  holds it (`the key "id" appears twice in the object at /rows/0`;
  [JSON.md](./JSON.md), "Text the codec will not change").
- MUST be valid UTF-8 and MUST NOT exceed `limits.valuesMaxBytes` (256 KiB
  default) → `ContractViolation/VALUES_TOO_LARGE`. A larger result is an
  artifact.
- MUST be readable by the Orker after the container exits
  (`OUTPUT_NOT_READABLE`, §3.1).
- The bytes are uploaded verbatim. The Orker parses to validate and never
  re-serializes: key order, spacing and number formatting are preserved, and
  the committed `sha256` is the sha256 of exactly what the workload wrote.

The bound is 256 KiB rather than a few KiB because `values.json` is an
object-store artifact, not a Temporal payload. The Temporal budget is enforced
separately: only a `values.json` of ≤ 4 KiB is copied inline into the result.

### 3.5 `output/artifacts/`

- Each **regular file directly inside** the directory is one output artifact,
  named exactly as the file.
- The scan is **not recursive**. A directory, symlink, device, socket or FIFO
  is `ContractViolation/ARTIFACT_NOT_A_FILE`. A hierarchy is archived by the
  workload, e.g. as `workspace.tar.gz` (AGENTS.md §3.1).
- `output/artifacts` itself MUST stay the directory the Orker created. A
  workload that replaces it with a symlink, a regular file or anything else
  fails `ContractViolation/ARTIFACT_NOT_A_FILE`, naming
  `/orkstack/output/artifacts`, before any entry is listed (§9.5). Removing it
  is not a violation: a workload with no artifacts need not keep it.
- More than `limits.artifactMaxCount` files, or any file larger than
  `limits.artifactMaxBytes`, is `ContractViolation/ARTIFACT_LIMIT_EXCEEDED`.
- Every file MUST be readable by the Orker (`OUTPUT_NOT_READABLE`, §3.1).
- Every file name MUST be **valid UTF-8**, else
  `ContractViolation/ARTIFACT_NAME_NOT_UTF8`, naming the entry's bytes in hex.
  `ArtifactRef.name` is a proto `string` and every protobuf encoding refuses
  invalid UTF-8 (§14.16), so such a name would be staged, hashed and uploaded
  and then fail at the commit; rejecting it at the scan makes it fast,
  terminal and actionable.
- Ordering is by name bytes ascending, so two attempts of the same computation
  produce the same commit ordering.

### 3.6 Streams

stdout and stderr are captured **independently**, byte-exact, and never merged
on disk. Plain text works with no logging SDK; structured JSON is not part of
the ABI. The one exception to byte-exact is masking, below. Three things
happen to them:

1. **Live**, they go to the log sink with its framing (`[stderr] ` prefix,
   `[stdout] ` escape), written as numbered chunks under
   `metadata/logs/{run}/{task}/{attempt}/` (the attempt's ordinal) throughout the run and served by
   `(run, task, attempt)` to the CLI and UI. The live cap is
   `ORK_ORKER_LOG_MAX_BYTES` per attempt (`docs/DEPLOY.md`, "Live task logs").
2. **Durably**, on the success and failure paths each stream is uploaded as its
   own object named `stdout.log` / `stderr.log` (bounded by
   `limits.logMaxBytes`) and recorded in `system_artifacts` — a field separate
   from `artifacts`, so a workload artifact named `stdout.log` cannot collide
   with the platform's.
3. **Optionally exported**, one OpenTelemetry log record per line carrying the
   run, task, attempt, namespace and Orkflow coordinates
   (`ORK_ORKER_TASK_LOG_EXPORT`, `docs/DEPLOY.md`, "Telemetry"). The image
   needs no agent, SDK, variable or file for it; the Orker does it from
   outside.

**A cancelled attempt has no `stdout.log`/`stderr.log` object**: it produces
neither a result nor a commit, and Temporal permits only `CanceledError`
details on that path. Its output is still retained and readable through the
live chunks of item 1, which depend on no result.

**Masking.** Where the Orker resolved a secret for the attempt, each
occurrence of its value in either stream is replaced by `***` before anything
is streamed, retained or exported: in the live chunks, `stdout.log` and
`stderr.log`, the exported records, and the in-process observer of
`orkctl task run` and `orkctl activity test`. The masker also knows the
value's standard and URL-safe base64, its hex in both cases, its
percent-encoding, its JSON-string escaping, each line of a multi-line value
and a PEM body joined into one line. Each stream keeps its own match state,
so nothing is held across a line end, and a stream that ends in the middle of
a value ends in `***`. A value shorter than 8 bytes is not masked, and the
task's log says so: `[ork] secret "pin" is shorter than 8 bytes and is not
masked in logs`. The Orker's own `[ork]` lines and every failure message are
masked too. A secret with `mask: false` (`SecretRef.unmasked`), and an Orker
with `orker.log.mask_secrets: false`, leave the streams byte-exact; so does a
task with no secret. An attempt whose secrets have more forms than one masker
holds (1024 forms, 512 KiB) fails `MASK_CAPACITY_EXCEEDED` before its
container starts. The attempt's record counts the runs it replaced
(`TaskAttempt.masked_occurrences`), never which secret. Masking guards against
accidents and is not a boundary: `docs/SECURITY_MODEL.md`, "Masking and its
limits", lists what it cannot catch.

### 3.7 Environment

The container's environment is the image's own `ENV`, overridden by the
task's `env:` (`ExecuteTaskInput.env`), plus what the container runtime adds
(under Docker, `HOSTNAME` — each container's own id). The platform adds
nothing: no `ORK_*` variable, no credential, no coordinate. Required platform
state travels as files (§3.2), because a variable is invisible to review,
leaks into every child process, and cannot carry structure — AGENTS.md §3
makes environment variables no part of the ABI.

A task's `env:` is a legitimate interface — `HTTPS_PROXY`, `TZ`, `LANG`,
`GIT_TRACE` — and an image SHOULD honour it like any Unix tool rather than
clearing or overriding it. The security boundary is the Orker versus the
workload (credentials, privileges, host access), not an author versus their
own task. Every first-party image honours `env:` this way and documents its
defaults (`docs/ACTIVITY_IMAGES.md`). `env:` is part of a cached task's memo
key; `HOSTNAME` is not (`docs/DSL.md`, "Caching").

---

## 4. Image resolution, delivery and policy

### 4.1 The two halves

```
APPLY TIME (engine, internal/api, once per version)
  uses: "shell"                      catalog lookup
     └─> ghcr.io/orkstack/activity-shell:0.4   registry GET /v2/<repo>/manifests/<tag>
          └─> sha256:9ab2…            sha256 of the response body
               └─> ImageRef{pinned: "ghcr.io/orkstack/activity-shell@sha256:9ab2…"}
                    └─> stamped into the immutable Orkflow version document

RUN TIME (Orker, every attempt)
  ImageRef.pinned
     └─> image policy check (§4.7), when the run carries one
     └─> docker pull ghcr.io/orkstack/activity-shell@sha256:9ab2…   (content-verified)
          └─> record platform_digest, platform and delivery
```

A tag is never pulled. A tag is never run. The only string that reaches the
runtime is `ImageRef.pinned`, so a running execution can never switch images
because a tag moved (AGENTS.md §5).

### 4.2 The activity catalog (engine config)

The catalog maps a short activity name to a registry reference. It is engine
configuration (`ORK_ACTIVITY_CATALOG`, a YAML `activities:` map), not an Orker
probe and not a marketplace. The built-in table:

```yaml
activities:
  shell:    ghcr.io/orkstack/activity-shell:0.4
  http:     ghcr.io/orkstack/activity-http:0.4
  file:     ghcr.io/orkstack/activity-file:0.4
  json:     ghcr.io/orkstack/activity-json:0.4
  git:      ghcr.io/orkstack/activity-git:0.4
  template: ghcr.io/orkstack/activity-template:0.4
```

`uses:` resolution order, applied in `internal/dsl` validation and then in
`internal/api` before the version is stored:

1. `uses` containing a Go template action (`{{`) is a compile error,
   `IMAGE_NOT_PINNED`: an image chosen at run time cannot be pinned at create.
2. Else, `uses` matching `^[a-z][a-z0-9_]*$` that is a catalog key → the
   catalog reference.
3. Else, `uses` that parses as an OCI reference (contains `/`, `:` or `@`) →
   itself. A reference is held to the distribution grammar and refused by name
   outside it, never repaired: a registry that is a host name (or a bracketed IP
   address) with an optional port from 1 to 65535, repository path components
   of lower-case letters and digits joined by single `.`, `_`, `__` or dash
   separators, a tag of at most 128 word characters, dots and dashes that does
   not start with a dot or a dash, and a `sha256:` digest. The reference becomes
   a registry URL at create and a runtime argument at dispatch, so nothing it
   accepts can begin like a runtime option, hold a space or a control character,
   or change a URL's path, query or fragment.
4. Else → compile error `UNKNOWN_ACTIVITY`, listing the catalog keys.

Rule 2 before rule 3 means `shell` can never accidentally mean Docker Hub's
`library/shell`. (`uses: orkflow:<name>` names a child Orkflow, not an image —
`docs/DSL.md`, "Composition".)

### 4.3 Where resolution runs

`dsl.Compile` stays pure — no network, no clock — so every hermetic compiler
test holds. Resolution runs in `internal/api` (create and validate), between
compile and store. For each distinct `uses` the resolver:

1. Issues **`GET /v2/<repository>/manifests/<tag-or-digest>`** with the exact
   `Accept` set the Orker uses at pull time (`dsl.ManifestAccept`), because
   OCI content negotiation can select a different object for a different
   `Accept` set. It MUST be a GET, not a HEAD: `platforms` comes from the
   index body, which a HEAD response cannot carry, and a HEAD-based resolver
   would mint a different definition digest for the same index.
2. Computes `sha256` over the **exact response bytes** and requires equality
   with `Docker-Content-Digest` when present (`IMAGE_DIGEST_MISMATCH`).
3. For an index (`application/vnd.oci.image.index.v1+json` or a Docker
   manifest list) records each `manifests[].platform` as `os/arch[/variant]`,
   in the **index's own order** (the digest hashes it, so order is contract);
   for a single manifest `platforms` stays empty.
4. For an already-pinned `repo@sha256:…` still issues the GET and requires a
   `200` whose body digest equals the pin. Creating the Orkflow MUST NOT succeed with an
   unpullable pin.
5. Stamps `Task.image`.
6. Reads the image's interface label (`docs/ACTIVITY_IMAGES.md`, "Declaring
   the interface"; the label is the contract, whatever wrote it): for an index, the **first runnable entry in index order**,
   fetched and digest-checked; then its config blob, bounded at
   4 MiB and digest-checked.
   An entry is runnable when its `platform.os` is a name other than `unknown`
   (buildx attestation manifests carry `unknown` and are skipped), and its
   architecture and variant, where given, are names: a letter or digit, then
   letters, digits, `.`, `_` and `-`. An entry whose platform holds any other
   character, or that gives a variant without an architecture, is skipped.
   A registry that serves a manifest but not its
   config cannot serve a pull either, so a failure here fails the creation with
   the codes below. A malformed **label** never does: the image is still
   pinned and runnable, and the reason is reported as an interface warning.
   The same config's icon and docs labels (`org.orkstack.activity.icon`,
   `org.orkstack.activity.docs`) are read beside it, each on its own; one that
   cannot be read is reported on the catalog and inspect reads and never
   warns. None of the three is an `ImageRef` field or reaches the digest;
   each is recomputed from the digest-addressed image on every read, except
   that an `InspectActivity` asking with `allow_cached` about a pinned digest
   may be answered from an earlier read of it. The
   container ABI does not change: the container never reads a label.
7. Checks the image against the image policy in force (§4.7).

Failures are create-time errors, never silent and never a fallback to a tag:
`IMAGE_NOT_FOUND` (404), `IMAGE_RESOLVE_UNAUTHORIZED` (401/403),
`IMAGE_RESOLVE_UNAVAILABLE` (5xx, timeout, DNS), `IMAGE_RESOLVE_UNSUPPORTED`
(an unreadable manifest or config), `IMAGE_DIGEST_MISMATCH`.

**There is exactly one resolver** (`internal/dsl/registry_resolver.go`), and it
goes to the registry over the distribution API. The daemon is not a resolver
(`docker image inspect` reports whatever it negotiated for the platform it
pulled, §14.4), and neither is `docker buildx imagetools inspect`: a second
resolver can disagree about `platforms` and therefore about the definition
digest. The signature verifier (§4.7) is built on the same resolver.

### 4.4 Where the digest lives, and what it does to versioning

`Task.image` is inside the immutable version document, so **the version
document is the pin** — what AGENTS.md §7.2 requires of a run.

**The canonical form is OrkStack's own, not `Deterministic: true`.**
`proto.MarshalOptions.Deterministic` is documented upstream as "not
guaranteed to remain stable over time", and tells users who need canonical
serialization for fingerprinting to define their own. A digest stamped into
an immutable document and compared across releases is that use. So
(`internal/dsl/canonical.go`):

> **`canonicalOrkflow(wf)`** — JSON, UTF-8, no insignificant whitespace,
> object keys sorted by their UTF-8 byte sequence, integers rendered without
> exponent or fraction, and **only** the fields the serializer enumerates. A
> field it does not name is not serialized, so adding a proto field cannot
> silently change an existing digest.
>
> `orkflow_definition_digest = "sha256:" + hex(sha256(canonicalOrkflow(wf)))`

The base fields — on `Orkflow` the namespace, name, version, description,
labels, inputs and tasks; on `Task` everything that decides what runs (`uses`,
`image`, `with`, `needs`, `condition`, timeouts, `retry`, `pool`, `command`,
`env`, `secrets`, `resources`, `network`, `run_as_orker_user`); on `ImageRef`
the seven resolved fields — are emitted whether or not they are zero. Never
`source_yaml`, never `created_at`, never the per-execution `ImageRef` fields.

**Every field added after the base fields is emitted only when set**:
`pins` and `outputs` on the Orkflow; `pin`, `join` (when not the default),
`await`, `orkflow`, `each` and `cache` on a task. Each changes what runs, so
each is in the digest — but emitting an empty one unconditionally would move
the digest of every existing definition the next time it is created, and the store
decides "unchanged document" by comparing after clearing only `created_at`,
so an unchanged document stamped with a moved digest would be refused with
`ALREADY_EXISTS`. Golden vectors beside the serializer
prove no unpinned digest moves; a digest change is a test failure, never a
silent incompatibility.

**The assigned version covers the resolution.** A document that pins no
`version:` is given one after resolution, a UUIDv7 in lowercase base32, and the
document's content decides whether it already has one:

> `contentHash = hex(sha256(sourceYAML ‖ 0x1F ‖ canonicalImages(wf)))`,
> `canonicalImages` the canonical JSON of `[{taskId, image}]` in declaration
> order.

A version an earlier release assigned is that hash itself. The source bytes are
hashed in full, so a comment-only edit still mints a new version. Do not hash normalized YAML instead: a comment-only edit would then
compile to the stored version with different source and could not be created
at all (`internal/dsl/hash.go`). The resolution is a second *input to what
runs*, not a second notion of the document. Consequences:

| Change | Result |
|---|---|
| Same YAML, moved tag, no explicit `version:` | a **new** version, because a different thing now runs |
| Same YAML, moved tag, explicit `version:` | **`ALREADY_EXISTS`**: an immutable version cannot mean two definitions |
| Same YAML, same digest | byte-identical definition; creating it again is a no-op |
| Comment-only edit, no explicit `version:` | a new version |

### 4.5 Registry credentials

`ork` has one narrowly scoped credential surface: `ORK_REGISTRY_AUTH_FILE`, a
Docker `config.json`, used **only** for manifest, config-blob and signature
**GET**s at validate, create and submit, always with a pull scope. The Orker's
`ORK_ORKER_REGISTRY_AUTH_FILE` is used only for the signature GETs of §4.7;
pulls use the container runtime's own credentials. None of them grants push or
execution, and none ever reaches a container.

### 4.6 Delivery model

| Source | How the image arrives | Digest |
|---|---|---|
| **Builtin** (`shell`, `http`, `file`, `json`, `git`, `template`) | Pulled from the catalog reference like any other image. Each release publishes them to `ghcr.io/orkstack/activity-<name>` for linux/amd64 and linux/arm64, tagged `X.Y.Z` and `X.Y`, the tag the built-in catalog names (§4.2; [UPGRADING.md](./UPGRADING.md), "Release artifacts"); a checkout builds and pushes them to its local registry with `make -C images push`. | Real registry index digest |
| **Custom / community** | Pulled from the registry named in `uses:`. The default; needs no configuration. | Real registry index digest |
| **User-provided source** | `orkctl activity build <path\|git-url> --tag <ref>` builds and pushes, printing the pinned reference to paste into `uses:`. | Real registry index digest |
| **Embedded fallback** (builtins only) | An **OCI image layout** shipped with the Orker at `ORK_ORKER_IMAGE_LAYOUT` (default `/var/lib/orkstack/images`), used only when a pull of an already-pinned digest fails. | Real registry index digest, carried inside the layout |

`orkctl activity build` pushes by default (`--push`); `--push=false` builds
only, an image you can smoke-test but cannot pin. `--platform
linux/amd64,linux/arm64` builds for each platform named, and `--file` names a
Dockerfile other than the context's own.

There is no *unpushed* local image: a never-pushed build has a local config ID,
not a registry manifest digest, and it does not transfer to a second Orker.
Making every build path push keeps AGENTS.md §5's immutable reference
literally true everywhere, including `make up`, which runs a local registry
(`localhost:5001`) and points `ORK_ACTIVITY_CATALOG` at it.

**The embedded fallback verifies the root itself.** `docker load` verifies
nothing about the root object of a layout — a blob whose filename claims one
digest and whose bytes hash to another loads and runs (§14.15). A filename is
a claim, not a digest. So:

```
Runtime.Pull(pinned) fails (network, registry down, rate limit)
  → read <layout>/index.json, find the descriptor whose digest == image.index_digest
       absent  → InfrastructureError/IMAGE_PULL_FAILED   (retryable)
  → read blobs/sha256/<hex>, compute sha256 over those exact bytes
       unequal → ContractViolation/IMAGE_DIGEST_MISMATCH (never imported)
  → only then Runtime.LoadLayout(layout, image.index_digest)
  → run, and record ImageRef.delivery = "embedded"
```

OrkStack verifies the root index blob, the one link that ties the layout to
what create pinned; the runtime verifies the child manifest and layers it
reaches by digest from there, as it does for a registry pull. The layout is a
cache with a proof, not a second source of truth: it serves only a digest
already resolved from a registry at create. `make -C images layout` populates
it.

Operational notes: Docker Hub limits anonymous pulls (100 per 6 h per IPv4 or
IPv6 `/64`), so a busy pool SHOULD sit behind a pull-through mirror; and a
content digest proves *content* identity, not *publisher* identity — that is
what §4.7's signature requirement is for.

### 4.7 Image policy at the Orker

A deployment may bound which images run (`require_digest`,
`allowed_registries`) and a namespace may require a cosign signature
(`require_signed_by`). The operator surface — setting the floor, keys,
rotation, and the validate/create/submit gates — is `docs/DEPLOY.md`, "Image
supply-chain policy". This is the Orker's half.

- **The policy travels on the input.** The engine composes the policy in
  force once, at submit, into an `ImagePolicySelection` — including the
  signing key's PEM — and carries it on the run plan and every
  `ExecuteTaskInput.image_policy`, exactly as `WorkspaceLimits` are. So every
  attempt of one task is judged by one rule, the Orker makes no control-plane
  read at dispatch, and an accepted run is never re-judged by a policy that
  changed after it was accepted. Unset (no floor and no signer) means no check
  and a byte-identical payload.
- **Where it runs:** after the retry-start commit check and before the
  workspace, the pin directory, staged secrets and the pull (phase
  `image-policy`, §7.1). A refused image leaves nothing on disk and is never
  fetched. An attempt whose `commit.json` exists is adopted and never judged
  again: a signature removed after the commit must not turn a durably
  committed result back into work (AGENTS.md §15).
- **What it checks:** the pure rule (`internal/task/image_policy.go`, the one
  place it is stated) against `ImageRef`, then — when a signer is named — the
  signature, verified by the Orker itself with its own registry client and the
  key the selection carries. The verifier accepts either of cosign's
  key-based layouts when at least one signature in them verifies over this
  exact index digest with that key: the legacy one (an OCI manifest at tag
  `sha256-<hex>.sig` in the same repository, one simple-signing layer per
  signature), and cosign 3's bundle (an OCI referrer of the image, found
  through the referrers API or the `sha256-<hex>` referrers tag, whose DSSE
  envelope signs an in-toto statement naming the digest). It checks the
  digest claim, not the payload's docker-reference or the referrer's
  subject, as cosign's own key-based verify does.
- **Outcomes:** `IMAGE_NOT_PERMITTED` (a tag under `require_digest`, a
  registry outside the list), `IMAGE_NOT_SIGNED` (no signature object),
  `IMAGE_SIGNATURE_INVALID` (signatures exist, none verifies) — all
  `ContractViolation`, never retried; `IMAGE_SIGNATURE_UNAVAILABLE` (the
  registry could not be asked, or this Orker has no registry client) —
  `InfrastructureError`, retried. An unreachable registry, or any answer that
  is not a verdict, is never a pass and never "unsigned".
- **Rolling upgrade:** a run submitted through an engine replica of a release
  without the policy carries no selection, and its tasks are not checked by
  the Orker. The window is the rollout. An Orker of v0.1.0 reads only the
  legacy layout: a run whose selection requires a signer, submitted through
  a later engine, has each bundle-signed image refused by such an Orker
  still polling, `IMAGE_NOT_SIGNED`, a `ContractViolation` that is never
  retried ([UPGRADING.md](./UPGRADING.md), "Release artifacts").

---

## 5. Durable commit protocol

### 5.1 What a commit means and does not mean

A commit means: **this activity's outputs are durably stored, and the container
must not run again for this logical activity.** It does not mean the
container's external side effects happened exactly once. Activities are
at-least-once (AGENTS.md §4); the commit only removes duplicate *container
execution after OrkStack has durably committed a result*.

Only success commits. A non-zero exit, a contract violation, a timeout, and a
cancellation all write **no** commit, because they must be free to retry.

### 5.2 The key

```
metadata/commits/{namespace}/{run-id}/{task-id}/commit.json
metadata/commits/{namespace}/{run-id}/{task-id}/{item:05}/commit.json   (an item of a fan-out)
```

- Under `metadata/`, beside the other control records (`docs/STORAGE.md`).
  Workload artifacts live under `orkflows/` (S3) or `objects/` (local), so a
  workload cannot collide with a commit key by naming an artifact
  `commit.json`.
- Deterministic and attempt-independent: namespace, run and task do not change
  across retries, a run pins exactly one definition, and an item's index is
  its position in an array the engine counted once and recorded. Adoption
  (§5.4) therefore applies per task and per item with no logic of the Orker's
  own. An item's commit carries the item's own `idempotency_key`.
- Namespace and task id are **validated, never sanitized** names, so neither
  can escape the prefix. **The run id is encoded, never parsed** (AGENTS.md §7):
  it becomes one key segment through the archive's reversible segment encoder
  — a clean component verbatim, anything else base64url-escaped with a marker.
- The Orkflow name is deliberately absent: a run id is already unique.

**Where the URI comes from.** A URI needs the artifact backend and endpoint,
which is process configuration workflow code may not read (AGENTS.md §2.1).
So the commit-store root is decided **at submit**, in `internal/api`, and
travels on the run plan (a replay-pinned workflow argument) beside the
contract limits (`WorkspaceLimits`), the transfer budget (§6.3), and the image
policy (§4.7). The workflow composes
`commit_uri = plan.CommitRoot + "/" + CommitKey(namespace, run, task)`, a pure
function of its arguments. `artifacts.CommitKey` / `ItemCommitKey` are the
single renderers. A task a resume runs again commits under the resume's scope
(`ScopedCommitKey` / `ScopedItemCommitKey`, `docs/STORAGE.md`), and the engine
sends that URI; an Orker never derives one, except an item of a fan-out
upstream it stages, whose scope its `EachUpstream.epochs` names (an item no
range covers is at scope 0).

**Resource policy stays where it is enforced.** The engine owns contract
limits; the Orker owns resource policy (`ORK_ORKER_MAX_CPU`,
`ORK_ORKER_MAX_MEMORY`, `ORK_ORKER_PIDS_LIMIT`, §9.3) and writes the
*effective* values into `task.json`. One run spans pools whose Orkers hold
different caps, so no submit-time value could represent them.

### 5.3 The store

The commit record does **not** go through `artifacts.Store`: that interface has
no conditional write, so a commit through it would be silently overwritable,
and the local backend is content-addressed, so a retry that does not yet know
the content cannot address the object by name (§14.2). `CommitStore`
(`pkg/artifacts/commit_store.go`) is its own store with two operations:
`Create` writes the commit **if and only if** no object exists at the URI
(an existing object returns `ErrPreconditionFailed`), and `Get` reads it,
returning the exact stored bytes' sha256 and etag.

- **S3:** a single `PutObject` with `If-None-Match: *`, mapping `412` to
  `ErrPreconditionFailed` and retrying `409 ConditionalRequestConflict` a
  bounded number of times — the mechanism immutable Orkflow versions and
  namespaces already use. It MUST NOT engage multipart upload, where
  conditional completion is not portable.
- **Local:** write `<dir>/.tmp/commit-<random>`, `fsync`, close, then
  **`link(2)`** it to the canonical path and unlink the temp. `link(2)` is the
  one primitive that is both atomic and create-if-absent (POSIX: it fails
  `EEXIST`, and on failure creates no link) — Git's loose-object publication.
  `O_CREAT|O_EXCL` at the canonical path is wrong (a crash mid-write leaves a
  torn commit that is then permanently unreplaceable), and `rename(2)` is
  wrong (it atomically *replaces*) (§14.7). Because `link(2)`'s return code
  can be wrong on NFS, an `EEXIST` is confirmed by reading the object, which
  the adoption path does anyway.

**The size cap is 4 MiB.** Every S3 write is a single `PutObject`, which
accepts up to 5 GiB, so nothing forces a small cap — and a 64 KiB cap is
unreachable for a legal workload: 256 `ArtifactRef`s with 8-character names
already serialize to ~67 KB (§14.7). A limit a conforming workload cannot
respect is a bug in the limit. 4 MiB leaves ~60× headroom over the worst
legal case.

**Conditional `PutObject` is a deployment requirement, not a property of
"S3-compatible".** AWS S3, SeaweedFS (documented as atomic cluster-wide),
Cloudflare R2, LocalStack and Ceph RGW (unversioned simple PUT) support
`If-None-Match: *`; Google Cloud Storage's XML API, Backblaze B2's S3 endpoint
and Garage do not (vendor documentation; SeaweedFS is exercised by the test
suite). A production deployment requires a store that implements it, returning
412 on conflict, on non-multipart writes.

The Orker verifies this at boot with **concurrent** writers — a sequential
`HEAD`-then-`PUT` proves ordering, not atomicity — against one fixed key per
commit schema version under `metadata/probes/commit-store/schema-v<N>/`. On
the first boot for a schema version two goroutines race to create the absent
key; exactly one must win and the other must see `ErrPreconditionFailed`. The
winner stays as a bounded capability record; later boots race the same two
writes, require both to be refused, and read back the exact candidate.
Versioning the key means a newer build never strands every Orker on an older
schema's winner. On an S3 store the Orker then asks the two other conditional
answers the Orkflow store relies on (docs/STORAGE.md, "What the store must
honour"): a `PutObject` with `If-Match` on a key that does not exist must be
refused (404 or 412), and a `DeleteObject` with `If-Match` naming another etag
must be refused (412) with the object kept, under two objects of its own named
for that boot and removed before it goes on. Any other outcome refuses to start with
`InfrastructureError/COMMIT_STORE_NOT_CONDITIONAL`, naming the endpoint — the
alternative is a deployment that silently loses immutability. The exception is
a probe that gets no answer about conditional writes because the store could
not be used at all: no response, a 401 or 403, a 404 for the bucket, or a server
error other than 501. That proves nothing about conditional writes, so the Orker
refuses to start with `InfrastructureError/COMMIT_STORE_UNAVAILABLE`, carrying
the store's own answer. Either way it exits without waiting or retrying: whatever
starts it decides when the store is ready, so a stack's health check on its store
must pass only once its bucket answers (`compose.yaml`).

### 5.4 The sequence

**Retry-start check** (phase `commit-check`, before anything expensive and
before any container starts):

```
0. GET commit_uri
   ├─ found, decodes, schema_version == 1, identity matches
   │        → adopt: return the committed result, commit_adopted=true,
   │          DO NOT run the container
   ├─ found, decodes, schema_version != 1     → ContractViolation/COMMIT_SCHEMA_UNSUPPORTED
   │        (an Orker that cannot read a commit must neither overwrite it nor re-run past it)
   ├─ found, decodes, identity differs        → ContractViolation/COMMIT_IDENTITY_MISMATCH
   ├─ found, DOES NOT DECODE                  → reread once within this attempt; still
   │        undecodable → ContractViolation/COMMIT_UNDECODABLE (naming URI and size)
   ├─ not found                               → proceed
   └─ store unavailable                       → InfrastructureError/COMMIT_READ_FAILED
            (retryable — never proceed to execution blind)
```

**Identity is exactly these seven fields**, compared for byte equality:
`schema_version == 1`, `namespace`, `run_id`, `task_id`,
`orkflow_definition_digest`, `idempotency_key`, `image.index_digest`.
`image.platform_digest` and `image.platform` are audit data recorded by the
winning attempt and are never compared: the input's are always empty, and on a
mixed-architecture pool two well-formed attempts legitimately differ. The index
digest is what was pinned and does not vary by host.

**The undecodable commit** is reread once, after a short backoff, inside the
same attempt. Treating it as "no commit" would let a second container run after
a possibly durable commit; treating it as a mismatch would wedge a run on a
transient read. One reread separates a truncated read from corruption without
any cross-attempt state (the Orker is stateless, and a retry may land on
another host). Under `link(2)` publication a torn commit cannot be created, so
this branch fires only for real corruption.

**Adoption reconstructs the full result, including the inline copy**, so that
`commit_adopted` changes nothing an API consumer can observe except the flag:

```
commit.values.size_bytes <= 4096
  → GET commit.values.uri, verify sha256 == commit.values.sha256
       mismatch     → ContractViolation/VALUES_CORRUPT          (the store lied; terminal)
       fetch failed → InfrastructureError/VALUES_REFETCH_FAILED (retryable)
  → set values_json, values_inlined = true
commit.values.size_bytes > 4096
  → values_json stays empty, exactly as on a fresh run
```

Adoption does **not** re-verify artifact bytes: they may have been expired by a
lifecycle rule, and a commit is a record of what happened, not a live
guarantee that every byte still exists.

**Success path**, in this exact order (AGENTS.md §4.1):

```
1. validate values.json                (exists, regular, readable, object, UTF-8, no key twice, ≤ limit)
2. scan + validate output/artifacts/   (a directory of regular files, UTF-8 names, readable, count/size)
3. hash every artifact and values.json (sha256, streaming)
4. bound the commit                    (project ActivityCommit via RefFor, assert ≤ commit_max_bytes)
5. upload artifacts                    (content-addressed keys)
6. upload values.json                  (bytes verbatim)
7. upload stdout.log, stderr.log       (system artifacts)
8. CommitStore.Create(commit_uri)      (conditional, create-if-absent)
9. return ExecuteTaskResult to Temporal
```

Steps 1–4 happen before any upload, so a contract violation costs no bandwidth
and produces no orphans. Step 4 exists because the commit is the one thing a
conforming workload can overflow without breaking a workload-facing limit; it
fails `ContractViolation/COMMIT_TOO_LARGE` before a byte is uploaded rather
than at step 8, where the only available code would be retryable and would
loop. It measures a projection whose refs are byte-identical to the ones step 8
commits: `artifacts.RefPredictor.RefFor` returns exactly the `ArtifactRef` a
`Put` would, with no I/O. Step 8 is the completion boundary; nothing after it
can change the outcome.

**Output objects are immutable before step 8.** The S3 artifact key carries the
content digest as its last segment,
`orkflows/{orkflow}/{run}/{task}/{name}/{sha256}`, and the local backend is
content-addressed. A key names bytes, not a slot, so a re-upload of identical
content is idempotent, a losing attempt can never overwrite bytes a winning
commit hashed, and step 5 is safely repeatable across retries. The companion
manifest restores the exact logical name.

**Concurrent committer at step 8.** A `412` means another Orker committed the
same logical activity while this one worked — possible whenever Temporal
delivers a retry to a second worker before the first finished. The Orker reads
the existing commit, applies step 0's identity checks, and returns **that**
commit's result. The loser's uploads are inert: with content-addressed keys
they are byte-identical to the winner's or referenced by no commit.

### 5.4.1 Memoized completion (`cache:`)

A task that declares `cache:` (`docs/DSL.md`, "Caching" — the key, the scopes
and the TTLs are specified there) carries a `CacheContext`, and its attempt
takes one more step between staging and the image — the **memo step**. It is
Orker-side behaviour and changes nothing a container sees: no file,
`task.json` key, environment variable or exit code.

1. **Deferred staging** (phase `stage-inputs`). The upstream `values.json`
   objects are fetched and digest-verified (the render reads them) and a
   fan-in's item commits are read, but every artifact download, and the
   secrets, are recorded instead of performed.
2. **The key** (phase `memo`). `config.json` is rendered in memory with the
   same renderer, `run.json` encoded, and the memo key computed. An input
   reference with no digest cannot be keyed: a MISS `INPUT_UNHASHED`, and no
   memo is written.
3. **The lookup** (skipped, and recorded `BYPASSED`, when the run was
   submitted with `no_cache`, or a resume runs the task again for another
   result), bounded as a whole by 30 s. The first failing
   check is the recorded miss reason, and **every** failing check means *run
   the task*, never a failure:

   | # | Check | Otherwise |
   |---|---|---|
   | 1 | the Orker has a memo store, a commit store and a commit URI | `MEMO_STORE_ABSENT` |
   | 2 | the memo reads | absent → `MEMO_ABSENT`; corrupt, store error or timeout → `MEMO_UNREADABLE`; refused by the namespace guard → `MEMO_MISMATCH` |
   | 3 | schema 1; key, namespace, scope, task (and Orkflow under orkflow scope) are ours; under `ORK_ORKER_NAMESPACES`, the source's key is a commit of our namespace | `MEMO_UNREADABLE` / `MEMO_MISMATCH` / `SOURCE_COMMIT_MISMATCH` |
   | 4 | the source finished less than the effective TTL ago | `MEMO_EXPIRED` |
   | 5 | the source commit reads, schema 1 | `SOURCE_COMMIT_GONE` / `SOURCE_COMMIT_UNREADABLE`; refused by the namespace guard → `SOURCE_COMMIT_MISMATCH` |
   | 6 | its stored bytes hash to the memo's `commit_sha256` | `SOURCE_COMMIT_CHANGED` |
   | 7 | its namespace, task, run, `finished_at`, index digest and Orkflow are the memo's and ours; exit 0 | `SOURCE_COMMIT_MISMATCH` |
   | 8 | it fits this run's value, artifact-count and artifact-size limits | `SOURCE_OVER_LIMITS` |
   | 9 | its `values.json` refetches and hashes to the recorded digest; every artifact object exists | `SOURCE_OBJECT_UNAVAILABLE` |
   | 10 | the hit's own commit fits `commit_max_bytes` | `SOURCE_OVER_LIMITS` |

4. **A hit writes this run's own commit** — §5.4's sequence with the upload
   replaced by a check: identity fields this activity's; `values`,
   `artifacts`, `system_artifacts` and `image` the source's references;
   `cache` naming the source — through the same create-if-absent, before
   success is reported. No image is pulled, no secret resolved, no container
   created. A conflict adopts the winner, as step 8 does; any other write
   error is `COMMIT_WRITE_FAILED`, the only way the memo step can fail an
   attempt. A memo that points at a HIT commit is followed once, so
   `cache.source` always names the run whose container produced the bytes.
5. **A miss or a bypass** is first held to this Orker's own policy (§7.1,
   step 5b′), which refuses it, before any secret or artifact is fetched,
   where this Orker would not run it. Otherwise it completes staging (phase
   `stage-artifacts`), runs the container as always, and records the decision
   on the commit it writes.
   After that commit is **created** — never after a conflict's adoption — it
   writes the memo, a plain put that replaces whatever was at the key,
   best-effort on a detached 10 s context: a failure is logged and reported
   (`memo_write_error`), never an attempt failure.
6. **Adoption on retry** (step 0) returns the adopted commit's `cache`, so a
   retry after a hit's commit returns the same hit with `commit_adopted`.

A memo is a pointer, never state: deleting any memo, or the whole
`metadata/memo/` prefix, changes no result — only whether the next run's
containers run.

### 5.5 Crash coverage (AGENTS.md §11)

| Crash point | What survives | What happens next | Terminal state |
|---|---|---|---|
| Orker dies mid-container | **the container keeps running** (§14.17) | Heartbeat timeout (30 s) → the engine re-runs the task as an interruption under the `lost` budget, without spending an own attempt ([DSL.md, Interruptions](DSL.md#interruptions)). The new Orker finds no commit and re-runs. The abandoned container is reaped as below. | correct, container ran twice (at-least-once) |
| Orker dies after exit, before upload | nothing | Same as above. | correct, container ran twice |
| Orker dies mid artifact upload | some artifacts, no commit | Retry re-uploads. Orphans from the dead attempt are unreferenced. | correct |
| Orker dies after `commit.json`, before Temporal completion | the commit | Retry's step 0 **adopts** it: no second container run. | correct, container ran once |
| Orker dies after a cache hit's `commit.json`, before completion | this run's hit commit | Retry's step 0 adopts it: `cache` HIT with the same source, `commit_adopted`. | correct, container ran zero times |
| Orker dies after a fresh commit, before its memo write | the commit, no memo | The task completes on retry by adoption; the next run misses (`MEMO_ABSENT`) and writes the memo. | correct, one extra container run later |
| Orker restarts | image cache only (§6.4) | Temporal reschedules on any Orker in the pool (a pinned task fails `PIN_HOST_LOST` instead, `docs/DSL.md`, "Pins"). | correct |
| Object storage unavailable during upload | nothing committed | `InfrastructureError` → retried per policy. Storage failure can never look like success. | correct |
| Object storage unavailable at step 0 | — | `COMMIT_READ_FAILED`, retried. Execution never proceeds on an unknown commit state. | correct |
| Temporal temporarily unavailable | the commit, if written | Worker retries the completion; on adoption the result is returned again. | correct |
| Temporal unavailable or slow, with a container running, for less than the heartbeat timeout | logs (`a heartbeat did not reach the cluster`) | nothing: the container runs on and the attempt reports as usual once Temporal answers (§6.3). A pin's session has a shorter bound, 24 s | correct, no retry |
| Temporal unanswered for the heartbeat timeout, with a container running | logs, the attempt record (`ORKER_HEARTBEAT_LOST`), no commit | SIGTERM → grace → SIGKILL (§6.3), though nobody cancelled the task; the task reports `ORKER_HEARTBEAT_TIMEOUT` (or `ORKER_HEARTBEAT_LOST`, if Temporal answers before it gave the attempt up). An interruption: re-run under the `lost` budget ([DSL.md, Interruptions](DSL.md#interruptions)), so a task with no `retry:` runs again. It fails once the budget is spent, or at once with `retry.max_interruptions: 0`. | explicit failure, or correct after a re-run (container ran twice) |
| The same, after `commit.json` | the commit | The attempt reports its committed result. | correct, container ran once |
| Container exits 1 | logs + declared artifacts, no commit | `ActivityFailed` → retried per policy. | explicit failure |
| Exit 0, no / malformed / oversize `values.json` | logs, no commit | `VALUES_MISSING` / `VALUES_MALFORMED` / `VALUES_TOO_LARGE` → never retried. | explicit failure |
| A link in the output: `values.json`, `output/artifacts` or an artifact | logs, no commit | `VALUES_MALFORMED` / `ARTIFACT_NOT_A_FILE`, naming the path → never retried. Nothing outside the output directory is read (§9.5). | explicit failure |
| Output limits exceeded | logs, no commit | `ARTIFACT_LIMIT_EXCEEDED`, or `COMMIT_TOO_LARGE` measured before any upload. | explicit failure |
| Outputs the Orker cannot read (`umask 077`) | logs, no commit | `OUTPUT_NOT_READABLE`, naming file, mode and owner. | explicit failure |
| Torn `commit.json` | the torn object | `link(2)` publication cannot produce one; an existing one is reread once, then `COMMIT_UNDECODABLE`. | explicit failure |
| Two attempts upload different bytes under one name | both objects | Different bytes are a different key, so the committed `sha256` still resolves. | correct |
| Object store without conditional PUT | — | Boot-time two-writer race fails → Orker refuses to start (`COMMIT_STORE_NOT_CONDITIONAL`). | refuses to run, never runs unsafely |
| Object store unusable at boot: unreachable, credential refused, no such bucket | — | The boot probe gets no answer → Orker refuses to start (`COMMIT_STORE_UNAVAILABLE`). | refuses to run, never runs unsafely |
| Container exceeds its own timeout | logs, no commit | SIGTERM → grace → SIGKILL, `TimedOut/CONTAINER_TIMEOUT`, terminal by default (§8.1). | explicit failure |
| Cancellation, or SIGTERM ignored | logs, no commit | SIGTERM → grace → SIGKILL (§14.5); the Orker returns `ctx.Err()`. | canceled, never auto-retried |
| Orker stopped (`SIGTERM`, `SIGINT`) mid-container | logs to the last line, the attempt record (`ORKER_STOPPED`), no commit | SIGTERM → grace → SIGKILL, heartbeated throughout, then the Orker reports the attempt `ORKER_STOPPED` and retries it per the task's policy (§6.3) | correct, container ran twice (at-least-once) |
| Input artifact unavailable / image pull fails | nothing | `INPUT_ARTIFACT_UNAVAILABLE` / `IMAGE_PULL_FAILED` → retried. | explicit failure |
| Tag moved between two executions | — | Impossible: the run pins a digest at create (§4). | correct |

There is no stuck, half-completed, unknown, or database-surgery state. Every
row ends in a correct durable state or an explicit, categorized, actionable
failure.

**An Orker crash does not stop its container** (§14.17): `--rm` fires on
container *exit*, and there is no daemon-side "kill when the client
disconnects". So every container is labelled `ork.run`, `ork.task`,
`ork.attempt` and `ork.orker` (plus `ork.pin` / `ork.item` when they apply;
the boot probe's own carry `ork.task` and `ork.orker`, §3.1),
and every Orker at boot claims its stable `ORK_ORKER_ID` and force-removes
every container labelled with it — its own previous life's. Two live Orkers
must never share an id, or they would reap each other's work; the Orker holds
a process-lifetime lock on its identity before reaping. Duplicate *execution*
is inside the at-least-once contract; duplicate *resource consumption* until
the reap is a real operational cost, stated rather than hidden. A boot reaps
only its own identity, so a host whose Orker never returns, or returns under
another identity, keeps the container until an operator removes it
(`docs/DEPLOY.md`, "What removes a task's container").

---

## 6. Orker dispatch: the `OCIDispatcher`

### 6.1 Shape

One implementation runs every activity: `internal/orker.OCIDispatcher`, over a
`ContainerRuntime` (`Pull`, `LoadLayout`, `Create`, `Start`, `Signal`, `Wait`,
`Remove`, `Reap`, `Describe`), the artifact, commit, log, attempt and memo
stores, the security policy, and the work root. `orkctl activity test` and
`orkctl task run` drive the same dispatcher, built by the same constructor.

One runtime ships: `DockerRuntime`, shelling out to a Docker-compatible CLI —
the docker CLI, against Docker or against Podman's Docker-compatible socket,
or the podman CLI. What differs between them is a dialect, a value of
spellings on two axes: the CLI's flag grammar, which is configured
(`orker.docker.cli`, `ORK_DOCKER_CLI`: `docker` or `podman`), and the engine
behind it, which is asked (`version`; Podman's socket reports a `Podman
Engine` component), logged at boot and verified by the boot probe (§3.1).
DescribeOrker reports the engine, not the CLI. The interface exists so
containerd, Kubernetes Jobs, ECS or Nomad remain *possible*, not because any
is planned. **No Docker- or Podman-specific detail may appear outside the
runtime files, `internal/orker/runtime_docker.go` and `runtime_dialect.go`.**

**The interface split is also the failure classification.** `Create` and
`Start` return `error`; `Wait` returns `(ExitStatus, error)`. A container that
never started never reaches `Wait`. So "the runtime refused" and "the workload
failed" are distinguished by *which call failed*, never by inspecting a number
— exit codes 125, 126 and 127 carry no runtime guarantee (§14.13). A container
that ran and was stopped from outside is told apart by what `Wait` observed
beside the number (§8.2).

### 6.3 Heartbeats and cancellation

Temporal delivers cancellation to an activity **only through a heartbeat
response**, so an Orker that stopped heartbeating during the container run
could never cancel it. Required, all four together:

1. **Engine** sets `HeartbeatTimeout: 30s` and `WaitForCancellation: true`.
   Without the timeout a dead worker is noticed only at `StartToCloseTimeout`;
   without `WaitForCancellation` the workflow may mark the task terminal
   before the Orker finishes killing and cleaning up.
2. **Orker** runs one heartbeat loop for the **entire** attempt, ticking every
   `ORK_ORKER_HEARTBEAT_INTERVAL` (default 5 s, bounded to 1 s–10 s: above a
   third of the heartbeat timeout two missed ticks would declare live activities
   dead). The detail is `task.HeartbeatProgress` — the phase, the container id,
   bytes logged, the Orker's own `ORK_ORKER_ID`, once the attempt has
   claimed it, its ordinal, and, once its container is observed started,
   `started` and `usage`, the container's latest CPU and memory as its cgroup
   reported them (or why there is none; at most 200 bytes, decoded apart from
   the rest so an unreadable usage never hides the beat) — and the engine
   reads it back for live introspection (§6.6). An engine older than `usage`
   ignores the key.
   The container sees none of it. The beat that first says `started` goes at
   once, outside the loop's throttle, so the cluster knows the attempt did
   work even if the Orker dies the next instant. Before an attempt's failure
   is reported the loop is stopped, and one last beat, phase `reported`, goes
   at once; no beat of the loop lands after it. The first answer is
   awaited: an attempt with no commit to adopt and no memo hit claims its
   ordinal, joins a pin, fetches an input or pulls an image only once the
   cluster has acknowledged one of its heartbeats (§7.1). A server decision
   there (a terminated run's `NotFound`, a cancel) ends the attempt with
   nothing made, and no answer for the heartbeat timeout fails it
   `ORKER_HEARTBEAT_LOST`, also with nothing made. Adoption never waits on the
   cluster.
3. **Orker** sends those heartbeats itself, through the client
   `activity.GetClient` returns, each RPC on a deadline of a third of the
   heartbeat timeout or what is left of it. The SDK's `activity.RecordHeartbeat` is unusable for them:
   it batches heartbeats into windows of
   `min(0.8 × HeartbeatTimeout, MaxHeartbeatThrottleInterval)`, so a cancel waits
   for the window, and it cancels the activity's context when one RPC outlasts its
   window, though the server has decided nothing. It returns no error, and a later
   real cancel can no longer be told from that one. What comes back from the
   Orker's own RPC is one of three things:
   - an answer, which restarts the heartbeat timeout;
   - a decision of the server's (a cancel, a pause, a reset, an activity or
     namespace it no longer knows), which goes on to one `activity.RecordHeartbeat`,
     so that the SDK ends the attempt with that cause and a cancel stays a cancel
     on the wire;
   - anything else, which says only that this heartbeat was not answered. The
     attempt and its container are left alone.
4. **Orker** reacts to `ctx.Done()` with the AGENTS.md §3.3 sequence:

```
cancellation observed                     (phase "cancel")
  → Runtime.Signal(SIGTERM)
  → wait cancellation_grace_period_seconds (default 30)
  → Runtime.Signal(SIGKILL) if still running
  → Runtime.Remove on a DETACHED context (cleanup must survive cancellation)
  → close the log sink
  → return ctx.Err()
```

The Orker MUST return `ctx.Err()` only *after* the server delivered
cancellation; returning `nil` after cancellation would report success and MUST
NOT happen. Containers are also created with `--stop-timeout` equal to the
grace period, so a daemon-side stop honours the same window.

**An attempt nothing has acknowledged for the heartbeat timeout** is stopped the
same way. By then the server has timed it out, or will the moment it can, and a
retry may start elsewhere, so this is what bounds how long the two run side by
side: at most a tick and the task's grace. Nobody cancelled the task,
so the Orker tells this apart by the context's cause and does not return
`ctx.Err()`: the attempt fails `ORKER_HEARTBEAT_LOST`, a retryable
`InfrastructureError`, and any failure collected during the teardown gives way to
it. An attempt whose commit is already written reports its result instead, and
one whose container had already ended by itself reports how it ended
(`CONTAINER_EXIT_NONZERO`, `CONTAINER_OOM_KILLED`, `CONTAINER_STOPPED_BY_RUNTIME`), since the loss
stopped nothing of it. The
server's timer starts before the Orker's, from the last heartbeat it recorded, so
a task usually ends `ORKER_HEARTBEAT_TIMEOUT`, with the attempt's record naming
`ORKER_HEARTBEAT_LOST`. Both are re-run as interruptions under the `lost` budget
([DSL.md, Interruptions](DSL.md#interruptions)), without spending an own attempt.

A shorter silence costs nothing, whatever the tick: the container runs on, a cancel
the server recorded meanwhile reaches it with the first heartbeat answered after,
and a commit written meanwhile is reported then.

**A pin's session** heartbeats through the SDK's own route, in code the Orker does
not hold (§6.4). Its RPC's deadline is that window, which the Orker leaves at the
SDK's 0.8 × 30 s, so a pin rides out 24 s of silence from the frontend. Past that
the SDK ends the session for good, and the pin and its run fail `PIN_HOST_LOST`
though the host may be well: the run is told only that the session ended, and
cannot tell a dead host from a silent frontend. The pin is never re-opened
elsewhere.

**An Orker that is itself stopped** (`SIGTERM`, `SIGINT`) accepts no new work
and lets what runs finish first (`docs/DEPLOY.md`, "Removing an Orker safely").
Its first signal sets a cordon whose cause is stopping, so it asks for no new
task and opens no new pin. A task an open poll still delivers runs in flight,
as for any cordon, so a stop never spends a task's attempt on what it was
handed in its first minute; every pin creation that
reaches it is refused retryably, 5 s apart, until five minutes after the
creation was scheduled, the grace's end (at least 15 s after the signal) or 45
refusals, whichever is first, and then finally; a member of a pin it opened
before the signal runs. Every running unpinned attempt sends one heartbeat at
once carrying `stopping_since`, the instant of the signal, which its later
heartbeats carry too. Running tasks and open pins carry on, heartbeating as
before, for its stop grace (`orker.stop.grace`, 24 h by default); an Orker with
nothing running and no open pin ends the grace at once, and a second signal
ends it early. Only then does it stop what remains. Every attempt it admitted moves through stages by compare-and-swap
(`internal/orker/stop.go`): admitted, then revocable once its container
started, or committing once it has a result of its own — a commit it adopted,
a memo hit it is writing, or a container that ended by itself. The signal's
sweep hands back every attempt that is admitted, and every revocable one that
is not a pinned member; an attempt's own move fails once it is handed back,
and the sweep's fails once the attempt is committing, so exactly one side
decides. An unpinned attempt whose container has not ended by itself gets the
cancellation sequence, heartbeated throughout, and the Orker reports it
`ORKER_STOPPED` itself (`CompleteActivity`, retried from 1 s to 10 s apart for
up to 10 minutes; an answer that the attempt already ended counts as taken),
then writes its attempt record and closes its log sink. Nothing such an
attempt left is committed, even an exit 0 from a workload that traps
`SIGTERM`. An attempt whose container ended by itself, or that is adopting or
writing a commit, completes and reports first, and so does one the worker's
own stop cancels after its commit is written. An attempt that reaches the
Orker after the sweep starts nothing and leaves nothing, no record and no
log, and is reported `ORKER_STOPPED` too. A pinned member still running fails
its pin `PIN_HOST_LOST` when the Orker then stops its workers, as does one not
yet started, which is refused. Right after the sweep the Orker stops its task
worker, so no poll still open delivers a task to it — a poll left open would
hand it the retry of a task it just handed back, only to be handed back again
before it starts; every unpinned attempt,
and a pinned member that is committing, outlives that stop and reports
itself, whatever its outcome, heartbeating until the report lands. A cancel
the server sends meanwhile still ends the attempt as cancelled. The process exits
only once every attempt has returned: the `SIGKILL` at the end of a grace is sent by the Orker, so an
Orker that exited first would leave a container that ignores `SIGTERM`
running. A report the cluster never takes is recorded `REPORT_UNDELIVERED`,
and the cluster then sees what it sees of an Orker that died: a heartbeat
timeout, and a re-run as an interruption under the `lost` budget
(`ORKER_HEARTBEAT_TIMEOUT`, §8.1).

Every runtime CLI the Orker starts leads a process group of its own, so a
signal sent to the Orker's process group (a terminal's Ctrl-C, a process
manager that signals the whole group) never reaches a task's container. A
second stop signal ends the grace (signals within a second of each other are
one); a third exits at once, killing every
runtime CLI the Orker started, and leaves what a crash leaves: the attempts
`UNREPORTED`, and their containers until the next boot's reap.

Timeouts, which must not be confused:

| Timeout | Owner | Value | Effect |
|---|---|---|---|
| `timeout_seconds` | Orker | task's `timeout:` | Armed when the container starts, after staging and the pull. Kills the container (SIGTERM→grace→SIGKILL), returns `TimedOut/CONTAINER_TIMEOUT`. Fires first. |
| `HeartbeatTimeout` | Temporal | 30 s | Detects a dead Orker (`TIMEOUT_TYPE_HEARTBEAT`). |
| `StartToCloseTimeout` | Temporal | `timeout_seconds + grace + transfer_budget` | Backstop for an Orker wedged outside the container run (`TIMEOUT_TYPE_START_TO_CLOSE`). |

**`transfer_budget` is derived, not a constant.** Inside Start-to-Close sit
input staging, the image pull, hashing and uploading up to
`artifact_max_count × artifact_max_bytes`, and a task with no `retry:` has one
attempt — so an undersized constant would make a legal large upload terminal
on its first timeout. Heartbeats do not reset Start-to-Close and already
detect a dead worker, so Start-to-Close only has to be large enough not to
kill honest work:

```
transfer_budget_seconds =
    ORK_TRANSFER_BUDGET_SECONDS                                   if set
    else max(300, artifact_max_count × artifact_max_bytes
                  ÷ ORK_FLOOR_THROUGHPUT_BYTES_PER_SEC)            default 10 MiB/s
```

Both settings are engine-scoped: `internal/api` resolves the integer at submit
and carries it on the run plan, because `ActivityOptions` is set in workflow
code, which may not read process configuration. At the defaults this is about
36 hours — deliberately generous; an operator who knows their storage sets the
seconds directly.

### 6.4 Orker state

The Orker stays stateless and disposable. Its only persistent local state is
the OCI image cache, per-attempt execution directories (removed on every exit
path of a live process; a killed Orker's stay until the next boot under its
identity, `docs/DEPLOY.md`, "What removes a task's container"), and an optional
transient download cache. If an Orker disappears,
Temporal retries elsewhere and the commit protocol decides whether the
container runs again.

A pin's shared directory (§3.1) is the one longer-lived kind of ephemeral
execution directory: its lifetime is the pin's, so it survives between tasks
and between attempts. It is still local, disposable and reconstructible by
re-running, and the pinned task is the one place "Temporal retries elsewhere"
does not apply: the pin and its run fail `PIN_HOST_LOST` instead (AGENTS.md
§5).

`ork-pin-<run>-<pin>-<instance>/` is created under the work root by the first
member attempt that arrives (the Orker has no hook at session creation) and
re-asserted to `0700`/`1777` by every later one, so a workload that chmod'ed
its view of `shared/` cannot lock the next member out. The instance id must
match `^[0-9a-f-]{36}$` before it becomes a path segment — refused, never
rewritten, because a rewritten id would name a different pin's directory.
Removal walks the tree chmod-first (a workload may have left `0500`
directories). It ends by whichever of three paths comes first:

1. **`ReleasePin`** — the normal path. Once every member is terminal the
   engine schedules this activity *on the pin's own session*, so it can only
   run on the host that owns the directory. It is idempotent and best effort:
   a failure is logged and never fails the run, because cleanup is not
   orchestration.
2. **Boot reap** — at every Orker start, unconditionally (also when
   `ORK_ORKER_MAX_PINS` is `0`), every `ork-pin-*` whose lease names this
   Orker's identity is removed. A pin can never outlive the process that opened
   its session — a fresh session resource id is minted per worker start — so such
   a directory is dead by construction, not by heuristic, once the boot holds the
   identity's lock. Nothing else is touched: another identity's pin may be live on
   a shared work root, and a directory whose lease names nobody (missing, torn, or
   written by a release before 0.3.0) may be anyone's. The lease sweep collects
   those.
3. **Lease sweep** — `lease.json`, `0600`, sits *beside* `shared/`, never
   inside it, so nothing a workload can reach can forge or extend it. It is
   written once, on first arrival, as first arrival + the pin's lifetime +
   6 minutes of slack, and never re-armed, with the identity that opened the pin.
   The lifetime it is given (`PinContext.timeout_seconds`) is the pin's host
   limit: for a run that can be paused, the pin's own lifetime plus
   `engine.run_pause_timeout_max` plus 10 minutes, because the pin's clock stops
   while its run is paused and the session lives that long at most. So the
   directory of a pin whose run was terminated from outside stays until that
   limit passes.
   A sweep every minute removes any pin directory whose lease expired, whoever
   opened it — or, with the lease missing or
   undecodable, whose directory is older than the slack. It is the only
   collector when the run is terminated from outside the workflow while the
   Orker stays up (no workflow code runs, so no `ReleasePin`). It can never
   remove a live pin's directory: the session's lifetime is measured from
   session creation, which precedes first arrival.

A pin directory has no per-pin size quota; it is bounded by the lease and the
host's disk, and `ORK_ORKER_TMPFS_BYTES` does not apply (it is a bind mount).

### 6.5 Pool liveness

`DescribeOrker` is the pool-liveness probe. The engine dispatches it as a
Temporal activity on one Orker's own control channel (5 s timeout,
`MaximumAttempts: 2`), once for each Orker the presence channel lists, so an
Orker proves it is alive only when it answers. The control channel has its
own worker and slots, so an Orker whose every task slot is taken answers like
an idle one. A pool whose every Orker is busy therefore still reads as live at
submit, though its own channel shows no poller (`docs/DEPLOY.md`, "Running M
Orker pools"). Its result also carries the Orker's pool, runtime, security
profile, concurrency, pin capacity, cordon state, and the capability flags
submit reads (§2.1). One caller still asks a pool's own channel:
`ActivityService.DescribeOrker`, the Admin **Activities** page's Orker panel,
dispatches it on the default pool's channel, so on a pool whose every task
slot is taken it waits for a free one and can time out. The Admin **Activities** page and `orkctl activity list`
render the engine's catalog, because that is engine configuration, not
something to ask an Orker.

### 6.6 Live introspection and timing

Neither changes anything a container sees.

- **Live.** `RunService.InspectRun` (`orkctl run inspect`, the run page's live
  line) reports each pending attempt's state from Temporal and the heartbeat
  detail of §6.3: phase, container id, bytes logged (stdout and stderr,
  counted before any retention cap) and Orker id. A detail carried over from a
  previous attempt is refused, never shown as the current one; a heartbeat
  older than two ceiling ticks (`task.HeartbeatStaleAfter`, 20 s) is
  **stale**, reported with the instant Temporal will time the attempt out.
  Absent evidence is reported as unavailable with its reason, never as zero.
- **After the fact.** Every attempt record (§7.1 step 16) carries the phases
  the attempt passed through, contiguous, each on the Orker's clock, the last
  ending at the attempt's finish. `orkctl run timing` splits each task into
  wait (scheduled → the producing attempt's start) and run, and lists every
  attempt's phases; a value that cannot be known prints `unavailable`, never
  `0s`.

---

## 7. Activity lifecycle

### 7.1 The sequence

The **phase** column is the name the Orker reports in its heartbeat and
records on the attempt (`TaskAttempt.phase`/`phases`). Phase names are
strings, not an enum, so a reader of an older build can read one it has never
heard of.

| # | Phase | Step |
|---|---|---|
| 0 | — | **Namespace**: with `ORK_ORKER_NAMESPACES` set, a task of a namespace it does not name, or whose input names a commit of another namespace, fails `NAMESPACE_NOT_SERVED` here, before the log, a heartbeat, a claim or any read; nothing of the attempt is written, an existing commit is not read (`docs/DEPLOY.md`, "Trust zones: a deployment per zone") |
| 1 | — | **Open the log**, first, always; its lines wait for the attempt's ordinal (step 4c or 5b″, or a best-effort claim at step 16) and are dropped for an attempt stopped before its claim; closed before return |
| 2 | `start` | **Heartbeat loop start**, until step 15; the input checks that are the same on every Orker: a pinned image, a network mode that exists, a well-formed resource request, well-formed secret names |
| 3 | `commit-check` | **Commit check**: GET `commit_uri` → adopt and jump to 15, or proceed (§5.4). For a run whose results the engine records (its input carries `identity`), the GET is of the key's engine record under `metadata/attested/`, and nothing under `metadata/commits/` is read ([TASK_IDENTITY.md](./TASK_IDENTITY.md#results-the-engine-records)) |
| 3′ | — | **First heartbeat awaited**, a task with no memo step: wait for the cluster to acknowledge one heartbeat (§6.3); a server decision or the heartbeat timeout ends the attempt here with nothing made |
| 3a | — | **This Orker's policy**, a task with no memo step (uncached or pinned): the request against this Orker's caps, its secret schemes and `ORK_ORKER_SECRET_ALLOW` floor, and whether a task that runs as the Orker's user can (§3.1); a refusal ends the attempt here, recorded in phase `commit-check` |
| 3b | `image-policy` | **Image policy**, only when the input carries one (§4.7) |
| 3c | `profiles` | **Profiles**, a task naming `devices:` only: each profile this Orker offers, its devices as the Orker audited them, and the contract it runs the task under. A profile it does not offer, or holds unavailable, is `PROFILE_NOT_OFFERED`, an `InfrastructureError` retried under the task's policy. A task naming this Orker's `gpu` profile with no `resources.gpu` is `GPU_COUNT_REQUIRED`, a `ContractViolation` never retried, checked before the drift check, whatever the profile's state on this Orker. A device of any of the profile's contracts changed since the audit is `PROFILE_DRIFTED`, checked first. Then the contract: for a contract the task's image declared, the one owning that label with a definition the run pinned, else one whose `accepts:` names it (the default first); for an image that declares none, the default contract alone, if its label is pinned with its definition or its `accepts:` names a pinned label. A pinned label owned with another definition is `PROFILE_CHANGED`, none served `PROFILE_CONTRACT_NOT_SERVED`. `PROFILE_DRIFTED` and both contract faults never started: the task runs again, on whichever Orker of the pool takes it, within the run's never-started fault budget, with nothing made. The selected contract's devices are passed, and recorded on the attempt ([DEPLOY.md](./DEPLOY.md#changing-a-profile), "Changing a profile") |
| 3d | `commit-preflight` | **Preflight**, a task of a run whose results the engine records that holds no identity: the Orker asks the engine whether this attempt may commit (`CommitResult` with `preflight`), inside `orker.identity.setup_budget`; a refusal ends the attempt with nothing made (`COMMIT_ENGINE_REFUSED`, `TASK_NOT_AS_ADMITTED`, …), an engine that cannot be asked `COMMIT_ENGINE_UNAVAILABLE`. A task that holds an identity is asked the same at its mint, and here as well when it stages an artifact its run received. The answer names every such artifact, as the records of the tasks that produced them do; a task that follows one with no record is refused `REQUIRED_RESULT_NOT_RECORDED` |
| 4 | `workspace` | **Workspace**: per-attempt dir `0700`; `input/` `0555`, `output/` `1777`, `tmp/` `1777`; a pinned task's shared directory |
| 4c | — | **Claim**, a task with no memo step: the attempt's ordinal, `{n}.claim` create-if-absent (`docs/STORAGE.md`, "Attempt ordinals"), four tries over about 10 s, else `ATTEMPT_STORE_UNAVAILABLE` with nothing made; the log opens under the ordinal |
| 5 | `stage-inputs` | **Input stage**: upstream artifacts → `input/artifacts/`, upstream `values.json` → `input/upstream/`, secrets → `input/secrets/` (a cached task: `values.json` only). For a run whose results the engine records, each upstream's references, a container's, an awaited task's or a composed task's, must be exactly those its engine record names, what the run received (`_inputs`) exactly what the preflight answered, and a fan-out's items are read from their records, else `UPSTREAM_RESULT_NOT_RECORDED` |
| 5b | `memo` | **Memo**, a cached task only: render, key, lookup (§5.4.1); a HIT writes this run's commit and jumps to 15. For a run whose results the engine records, a hit is taken only from an engine record of the task's pool under its memo key, and the hit's commit is the engine's |
| 5b′ | — | **This Orker's policy**, a cached task after the memo step, unless it hit: step 3a's checks; a refusal ends the attempt here, recorded in phase `memo`, its workspace removed |
| 5b″ | — | **First heartbeat awaited, then the claim**, a cached task that did not hit: steps 3′ and 4c |
| 5c | `stage-artifacts` | **Deferred staging**, a cached task only: the recorded downloads, then secrets |
| 5d | — | **Run context**, a task that is not cached and whose input carries one: the run tree's run-context object, read and verified against its SHA-256 and kept for the process's life (`RUN_CONTEXT_MISSING`, `RUN_CONTEXT_UNAVAILABLE`, `RUN_CONTEXT_INVALID`). After the commit check and the memo, so neither is ever refused for it, and before the image, so a read that fails pulls nothing; a context that does not account for the run whole is `RUN_CONTEXT_INVALID`, never a guessed key |
| 6 | `image` | **Image**: `Runtime.Pull(image.pinned)`, or the verified embedded layout (§4.6); record platform digest and delivery. Then, for a task naming a profile, the pulled image's interface label: where it declares a contract of such a profile, it must be the one the run pinned as the image's need, else `PROFILE_DECLARATION_MISMATCH`, a `ContractViolation` with no container made; a label the runtime cannot read never started (`RUNTIME_STATE_UNKNOWN`) |
| 6a | `identity` | **Identity**, a task that holds one: its tokens are asked of the engine, inside `orker.identity.setup_budget`, masked and written ([TASK_IDENTITY.md](./TASK_IDENTITY.md#on-the-orker), "On the Orker"); a refusal ends the attempt with no container created |
| 6a′ | `credentials` | **Credentials**, a task that logs in through a grant: in the same budget, each login, the values of its secrets read through one and the files of its credentials ([PROVIDERS.md](./PROVIDERS.md)); a failure ends the attempt with no container created |
| 7 | `render` | **Render**: resources and network resolved against policy; `with:` → `config.json`; `run.json`; `task.json`, its run-context keys from the run tree's run-context object (read before step 6, below); input tree sealed |
| 8 | `create` | **Create** from the security profile (§9.2), only if the attempt is still live: a run terminated or cancelled during the pull creates nothing |
| 9–10 | `run` | **Run and wait**: stream stdout/stderr to the sink and to disk; wait for exit, cancellation (`cancel`) or the task timeout (`timeout`) |
| 11 | `exit` | **Exit capture**; non-zero → classify and go to 14 |
| 12 | `validate` | **Validate** `values.json` and `output/artifacts/`, including readability, check `values.json` for the task's secrets (§9.4), then bound the projected commit (§5.4 steps 1–4) |
| 13 | `commit` | **Upload and commit**: artifacts → `values.json` → streams → `commit.json` (§5.4). For a run whose results the engine records, the Orker hands the manifest to the engine (`CommitResult`) instead of writing `commit.json`, and asks again for the run's `identity.results.commit_wait`; before it gives up it reads the record's key, and only with nothing there fails `COMMIT_ENGINE_UNAVAILABLE`. It never writes around the engine |
| 14 | — | **Failure path**: scan `output/artifacts/` under the same §3.5 and readability rules; upload streams and the artifacts that passed; attach refs and any scan note to the error; write NO commit; return the workload's error |
| 15 | — | **Cleanup**: remove the container (detached context; one that cannot be removed is tried again every 30 s while the Orker runs), remove the workdir and secrets, stop the heartbeat, close the log sink |
| 16 | — | **Attempt record**: one `TaskAttempt` under the ordinal, best-effort (below); an attempt that ended without a container claims one best-effort first, and an attempt stopped before its claim records nothing. Then `{n}.released`, best-effort, once the container is removed or none was created |

**This Orker's own policy comes after the commit check and the memo step.** Two
Orkers of one pool may hold different caps, secret schemes, floors or runtimes.
A result another Orker committed (step 3) starts no container here, so it is
handed back whatever this Orker's settings are: nothing that refuses for them
comes before step 3. A memo that hits (step 5b) is handed back whatever this
Orker's caps, secret schemes, floor or runtime; holding either to them would
turn a reusable result into a run failure. A memo hit is not spared what comes
before the lookup: a cached task's image policy (step 3b, which reads a
required signature with this Orker's registry credentials) and its render (step
5b, which holds an `env` name to this Orker's allow-list) run first, because
the key hashes the rendered `config.json`, so those refuse it here even where
the memo would hit. A task with neither a commit nor a hit is still refused at
step 3a or 5b′, with its own reason (`RESOURCE_REQUEST_REFUSED`,
`SECRET_SCHEME_FORBIDDEN`, `SECRET_NOT_PERMITTED`, `IDENTITY_NOT_CONFIGURED`,
`IDENTITY_NOT_SERVED`, `RUN_AS_ORKER_UNAVAILABLE`, `SECRETS_STORAGE_UNAVAILABLE`), before any secret is resolved, any image pulled or any `config.json` written.
The checks that read nothing of the Orker, the network mode among them, stay at
step 2. For a cached task the image policy, the workspace, the upstream values
the key needs, the render and the memo lookup come first, so a failure among
them is reported ahead of this Orker's refusal; that is the price of never
refusing a hit for this Orker's own policy. A request above this Orker's cap
reserves nothing against a declared capacity, whether it is refused, adopted or
a hit, and an attempt that starts no container frees its reservation when it
ends (docs/DEPLOY.md, "Declaring an Orker's capacity").

**IMAGE comes before RENDER, and the order is load-bearing.** `task.json`
carries `image.platformDigest`, `image.platform` and `image.delivery`, which do
not exist until the image is resolved. Rewriting `task.json` after the pull
instead would make an input file mutable during setup, and §3.1 depends on
`input/` being sealed `0555`/`0444` before the container starts. Pulling first
also fails `IMAGE_PULL_FAILED` before any staging bandwidth is spent.

**The failure path scans too**, through the same confined tree (§9.5), so the
regular-file, symlink, device, FIFO, readability, count and size rules apply on exactly the path a broken or
hostile image is most likely to take. A violation there is a **note attached
to the workload's error** (`ActivityFailureDetail.scan_notes`), never a
replacement for it: a task that exited 1 *and* wrote a symlink is reported as
exit 1 with the symlink named and not uploaded. Likewise a workload's exit 1
stays exit 1 even if the stderr upload also failed — replacing it with a
storage error would tell the author their build failed because of the bucket.
A failing task's compiler errors, test reports and core dumps are uploaded,
because they are what the failure is for.

**Step 16, the attempt record.** Temporal owns retries, so the workflow only
ever sees a task's *final* outcome; an intermediate attempt's error is
consumed by the scheduler. The Orker is the only process that observes every
attempt, so at the end of each one it writes a `TaskAttempt` to
`metadata/attempts/{run}/{task}/{attempt}.json` (an item: one segment deeper,
`docs/STORAGE.md`): outcome, error in the engine's `Error` shape, exit code,
the phase it ended in and every phase it passed through, the image as
executed, Orker, pool and build, the resources it reserved, and the cache
decision. Succeeded and adopted attempts get one too, so a timeline's last row
is never synthesized from two producers. It runs on a **detached** context —
a cancelled attempt is the one most wanted — and is **never a failure**: a
write error is logged at Warn and the attempt's own outcome is reported
unchanged. An Orker writes this record and never reads one; nothing an
attempt does depends on an earlier attempt's record. `orkctl run attempts`
lists them.

### 7.2 Data flow, end to end

```
ENGINE (deterministic workflow)
  Orkflow version doc ──> Task{uses, image(pinned), with, needs, retry, pool, …}
     │
     ├─ upstreamFor(id) → []UpstreamRef   (commit_uri, values ref, artifact refs)
     ├─ commit_uri      = plan.CommitRoot + "/" + CommitKey(ns, run, task)
     ├─ idempotency key = "{ns}/{run}/{task}"
     └─ ExecuteTaskInput  ── ≤ 256 KiB, checked ──> Temporal ──> pool queue

ORKER
  ExecuteTaskInput
     ├─ CommitStore.Get(commit_uri) ─── hit ──> ExecuteTaskResult (adopted)
     ├─ image policy (if carried)
     ├─ Store.Get(upstream artifacts)  ──> /orkstack/input/artifacts/<task>/<file>
     ├─ Store.Get(upstream values)     ──> /orkstack/input/upstream/<task>/values.json
     ├─ Runtime.Pull(pinned)
     ├─ render(with)                   ──> /orkstack/input/config.json
     ├─ compose(input)                 ──> /orkstack/input/task.json
     └─ Runtime.Create/Start(spec)

CONTAINER  (no credentials, no network unless asked, read-only rootfs)
  reads  /orkstack/input/**            writes /orkstack/output/values.json
  writes /orkstack/output/artifacts/*  writes stdout, stderr
  exits  0 = computed, non-zero = failed

ORKER (post-run)
  validate ──> hash ──> Store.Put(artifacts) ──> Store.Put(values.json)
           ──> Store.Put(stdout.log, stderr.log)
           ──> CommitStore.Create(commit_uri)  [conditional]
           ──> ExecuteTaskResult{exit_code, commit, artifacts, values_ref, …}

ENGINE
  TaskRun{status, output(inline ≤4 KiB), artifacts, error{category}}
  events ──> EventBus ──> archive + websocket
```

---

## 8. Failure categories and error handling

### 8.1 The five categories

The category names are also the exact Temporal `ApplicationError` type
strings (`internal/task/contract.go`), spelled once and shared by the engine
and the Orker.

| Category | Who produces it | Retried |
|---|---|---|
| `ActivityFailed` | Orker: the container exited non-zero for its own reasons | per the task's `retry:` |
| `InfrastructureError` | Orker: storage, registry, runtime, or workspace failed | per the task's `retry:`, except three host misconfigurations (§8.2) |
| `ContractViolation` | Orker or engine: the image or the definition broke the ABI | **never** |
| `TimedOut` | Orker (container exceeded `timeout_seconds`) **or** Temporal (`*TimeoutError`) | **never, by default** — see below |
| `Cancelled` | Temporal, delivered through a heartbeat; the Orker returns `ctx.Err()` | never automatically |

A task with no `retry:` (or `maximum_attempts` ≤ 1) has exactly one attempt
whatever the category; "retried" means "retryable when the task's policy
allows another attempt". Non-retryability is carried by the error itself: the
Orker constructs every non-retryable reason with
`temporal.NewNonRetryableApplicationError`, whose flag wins over any policy
(`RetryableReason`, `internal/orker/failure.go`).

**`TimedOut` is terminal by default.** This differs from AGENTS.md §4's
suggested default ("retry according to policy"): a workload that times out
repeatedly fails once and visibly rather than burning its retry budget on the
same wall clock. Changing it is one line in `RetryableReason`.

`Cancelled` is never an `ApplicationError`. `TimedOut` is an
`ApplicationError` **only** when the Orker killed the container itself; a
Temporal-produced timeout arrives as `*TimeoutError` and the engine maps
`TIMEOUT_TYPE_{START_TO_CLOSE,HEARTBEAT}` to `TimedOut` on the reading side. A
heartbeat timeout means the Orker died — a fact about the host, not the
workload — so it is an interruption, not an own attempt: the engine re-runs the
task on a live Orker under the `lost` budget, and the task's `retry:` applies
only once that budget is spent.

**Interruptions sit outside the five categories.** An attempt ended by an
infrastructure fact (its Orker handed it back, was lost, or never started it) runs
again without spending an own attempt, within per-kind budgets
(`engine.interruptions.*`: `lost`, `handed_back`, `never_started`,
`never_started_faults`). Once a budget is spent, the next interruption spends an
own attempt like any failure. `retry.max_interruptions: 0` opts a task out. See
[DSL.md, Interruptions](DSL.md#interruptions).

### 8.2 Reason codes

Every reason the Orker reports for a task attempt (`internal/orker/failure.go`):

| Reason code | Category | Retryable | Trigger |
|---|---|---|---|
| `CONTAINER_EXIT_NONZERO` | ActivityFailed | yes | **every** non-zero status returned by `Wait`, whatever the number, except one its runtime reports as an OOM kill (`CONTAINER_OOM_KILLED`) or stopped from outside (`CONTAINER_STOPPED_BY_RUNTIME`); when the runtime could not say whether it was killed for memory, the message says so with the runtime's words, and when the runtime denied a kill its cgroup counted, the message says how many kills the cgroup counted and the Orker logs a warning; it is never read as "not OOM-killed" |
| `CONTAINER_OOM_KILLED` | ActivityFailed | yes | `Wait` reported `OOMKilled` (from the runtime's `OOMKilled` state or its `oom` event): the runtime says the kernel killed a process in the container for exceeding its memory limit (either signal covers any process in it). The message names the exit code, the effective limit and the remedy, raising `resources.memory` |
| `CONTAINER_TIMEOUT` | TimedOut | **no** (§8.1) | Orker killed the container at `timeout_seconds` |
| `RUNTIME_REFUSED` | InfrastructureError | yes | `Create` or `Start` returned an error, so the container never ran; or `Wait` did, because the daemon went away under a running container, unless the event stream heard the runtime stop the container and then its end with a known exit code (`CONTAINER_STOPPED_BY_RUNTIME`; in practice the Docker CLI's stream) |
| `CONTAINER_STOPPED_BY_RUNTIME` | InfrastructureError | yes | the container ran, and before it ended its runtime reported it was being stopped from outside: its daemon shutting down, or someone stopping or killing it through the runtime. In practice with the Docker CLI, also when the Orker's wait could not reach the runtime and the runtime's events reported the container stopped and exited with a known code (the message then says its wait could not reach the runtime); `RuntimeWentAway` is attributed only on the Docker engine, never on Podman, whose API service going away stops no container. A kill's signal is trusted only when the container carries no `signal` label; a `stop` event still counts. Its exit code, 0 included, says nothing about the workload, and its output is not committed. Told apart from what the runtime observed, never from the number (below) |
| `WORKSPACE_NOT_BINDABLE` | InfrastructureError | **no** | the daemon cannot bind the workspace path — a host misconfiguration retrying will not fix |
| `WORKDIR_NOT_BINDABLE` | InfrastructureError | **no** | `ORK_ORKER_WORKDIR`'s path holds a comma or control character, or the daemon refused the boot probe's bind within its budget in its own words, or the probe's container and the Orker did not read back each other's nonce (the daemon bound a directory of its own), or no probe directory could be made: `ORK_ORKER_WORKDIR` is not bind-mountable; the Orker refuses to start |
| `RUNTIME_POSTURE_REFUSED` | InfrastructureError | — | the boot probe's container, built as a task's is, was refused for a reason that is neither a bind nor a deadline, exited non-zero, or saw a weaker posture than §9.2 from inside (privileges it could gain, no seccomp filter, a capability, a writable root, `/run`, `/var/tmp` or input, a `/tmp` without `noexec`, a proxy variable it was never given, cgroup v2 limits other than it asked for), or its SIGTERM container's workload, cancelled as a task is, never heard SIGTERM (§3.1); the Orker refuses to start, naming each |
| `BIND_PROBE_TIMED_OUT` | InfrastructureError | yes | the daemon was too slow for the boot probe: it did not say within `ORK_DOCKER_BIND_PROBE_TIMEOUT` whether the probe's image is local, or on each of two attempts did not start one of the probe's two containers within it, or ended it with a deadline error of its own, or the second one's workload did not say it was ready within it; the Orker refuses to start, saying the daemon was slow rather than that the work root is unbindable |
| `BIND_PROBE_IMAGE_UNAVAILABLE` | InfrastructureError | yes | the boot probe's own image (`orker.BindProbeImage`, alpine 3.24 by digest) is not local and could not be pulled within `ORK_DOCKER_PULL_TIMEOUT`; the Orker refuses to start, naming the image rather than the work root |
| `RUN_AS_ORKER_UNAVAILABLE` | InfrastructureError | **no** | the task runs as the Orker's own user (`runAsOrkerUser`, or `ORK_ORKER_FORCE_USER`), and the boot probe found that user does not land as the Orker on this host: a `0600` file its container wrote as that user is one the Orker cannot read. Refused before a container is created; under `ORK_ORKER_FORCE_USER` the Orker refuses to start instead |
| `IDENTITY_NOT_CONFIGURED` | InfrastructureError | **no** | the task holds an identity, and this Orker reaches no engine (`orker.engine` is unset), so nothing can issue its token. Refused before a container is created ([TASK_IDENTITY.md](./TASK_IDENTITY.md#which-orkers-serve-it)) |
| `SECRETS_STORAGE_UNAVAILABLE` | InfrastructureError | **no** | the task names a secret, and this Orker's boot found no memory-backed directory for secrets (`orker.secrets.dir` `memory`); a secret is never written to disk. Refused after the commit check and a cached task's memo step, before any secret is resolved ([DEPLOY.md](./DEPLOY.md)) |
| `IDENTITY_NOT_SERVED` | InfrastructureError | yes, under the task's own policy | the task holds an identity, and this Orker's self-check does not now find that it serves task identity (its engine did not answer, does not grant it the mint at its pool, its storage credential is not confirmed scoped, or the check has not answered since boot). Refused before a container is created. It is no interruption: a task without `retry:` fails |
| `WORKDIR_FAILED` | InfrastructureError | yes | the per-attempt directory, a pin's directory, or an input file could not be created, or the Orker had no file descriptor left to hold an output artifact open |
| `IMAGE_PULL_FAILED` | InfrastructureError | yes | pull failed or timed out (`ORK_DOCKER_PULL_TIMEOUT`), and no verified embedded copy exists |
| `IMAGE_DIGEST_MISMATCH` | ContractViolation | no | pulled or embedded content does not match `image.pinned` |
| `IMAGE_NOT_PINNED` | ContractViolation | no | `ImageRef.pinned` empty or not `…@sha256:…` |
| `IMAGE_NOT_PERMITTED` | ContractViolation | no | the image is outside the run's image policy (§4.7) |
| `IMAGE_NOT_SIGNED` | ContractViolation | no | the namespace requires a signature and the registry has none for this digest |
| `IMAGE_SIGNATURE_INVALID` | ContractViolation | no | signatures exist and none verifies with the named key over this digest |
| `IMAGE_SIGNATURE_UNAVAILABLE` | InfrastructureError | yes | the registry could not be asked for a signature, or this Orker has no registry client |
| `VALUES_MISSING` | ContractViolation | no | exit 0 with no `/orkstack/output/values.json` |
| `VALUES_MALFORMED` | ContractViolation | no | not valid UTF-8 JSON, or an object that writes a key twice, or not a top-level object, or not a regular file (a symlink, directory, device, socket or FIFO) |
| `VALUES_TOO_LARGE` | ContractViolation | no | over `limits.valuesMaxBytes` |
| `VALUES_CONTAIN_SECRET` | ContractViolation | no | `values.json` holds the value of one of the task's own secrets, in a spelling the masker knows, in its bytes or in a decoded string or key; the message names the secret and where by position (`$.#2[0]`), never a key's text or the value (§9.4) |
| `MASK_CAPACITY_EXCEEDED` | ContractViolation | no | the task's secrets have more masking forms than one masker holds (1024 forms, 512 KiB); the message names the largest by name and size, before the container starts (§3.6) |
| `ARTIFACT_NOT_A_FILE` | ContractViolation | no | a directory, symlink, device, socket or FIFO in `output/artifacts/`, or `output/artifacts` itself replaced by one that is not a directory |
| `ARTIFACT_LIMIT_EXCEEDED` | ContractViolation | no | too many artifacts, or one too large |
| `ARTIFACT_NAME_NOT_UTF8` | ContractViolation | no | an `output/artifacts/` file name is not valid UTF-8 (§3.5) |
| `ARTIFACT_UPLOAD_FAILED` | InfrastructureError | yes | store `Put` failed |
| `OUTPUT_NOT_READABLE` | ContractViolation | no | the Orker cannot open a file the workload wrote; names path, mode and owner; the fix is `umask 022` (§3.1) |
| `INPUT_ARTIFACT_UNAVAILABLE` | InfrastructureError | yes | an upstream artifact could not be fetched |
| `INPUT_ARTIFACT_CORRUPT` | ContractViolation | no | fetched bytes do not match the recorded sha256 |
| `INPUT_TOO_LARGE` | ContractViolation | no | `ExecuteTaskInput` would exceed 256 KiB (raised by the engine); the same code refuses a run input over 256 KiB at submit, before any run starts (`docs/DSL.md`, "Inputs") |
| `EACH_ITEM_UNAVAILABLE` | ContractViolation | no | an item's `each.over` no longer resolves to the array, of the length, the engine counted; for a lines fan-out, its line index contradicts the source, the span or the line count, the source is gone, or the index is missing on the last attempt — unreachable while the store honours its digests |
| `EACH_LINE_INVALID` | ContractViolation | no | a line of the artifact a fan-out reads is not UTF-8, is over `values_max_bytes`, or in `jsonl` is not one JSON value; named by its line, before any item starts |
| `EACH_SOURCE_TOO_LARGE` | ContractViolation | no | the artifact is larger than `max_items` items can read (never above `artifact_max_bytes`); refused without a read |
| `EACH_BATCH_TOO_LARGE` | ContractViolation | no | one batch's lines span more than 64 MiB |
| `EACH_TOO_MANY_ITEMS` | ContractViolation | no | the artifact holds more lines or batches than `max_items` |
| `EACH_EXPANSION_FAILED` | InfrastructureError | yes, for a store read or write | the line indexer could not read the source or write its index; not retried when the bytes are not the committed ones or another index is already stored |
| `RENDER_FAILED` | ContractViolation | no | template error, missing key, `<no value>`, or an `env` name not allowlisted |
| `TEMPLATE_BUDGET_EXCEEDED` | ContractViolation | no | a template did more work or printed more than its limits (`docs/DSL.md`, "Limits on every template") |
| `SECRET_UNRESOLVED` | InfrastructureError | yes | a `SecretRef.source` could not be resolved |
| `SECRET_SCHEME_FORBIDDEN` | ContractViolation | no | the Orker does not resolve that source scheme (`ORK_ORKER_SECRET_SCHEMES`), or the name is malformed |
| `NAMESPACE_NOT_SERVED` | ContractViolation | no | the task's namespace is not one this Orker serves (`ORK_ORKER_NAMESPACES`), or its input names a commit of another namespace or store, refused at step 0 before anything is read or written; or a later step's read or write of another namespace's commit or memo, refused before the store is asked (`docs/DEPLOY.md`, "Trust zones: a deployment per zone") |
| `SECRET_NOT_PERMITTED` | ContractViolation | no | the source is outside this Orker's `ORK_ORKER_SECRET_ALLOW` floor, or is one of the Orker's own sources, which no floor admits (`docs/DEPLOY.md`, "Secrets on a shared pool"; `docs/SECURITY_MODEL.md`, "The Orker's own sources") |
| `RESOURCE_REQUEST_REFUSED` | ContractViolation | no | the request exceeds the Orker's cap, or is not a positive finite quantity |
| `RESOURCE_ADMISSION_MISMATCH` | ContractViolation | no | on an Orker declaring a capacity, the resolved request is larger than the reservation it was polled under and free capacity cannot cover it; it cannot happen while every poll reserves the per-task cap |
| `GPU_UNITS_UNAVAILABLE` | InfrastructureError | yes | the gpu units a task asks for could not be bound; every polled task's units are reserved at poll, so on a healthy Orker it cannot happen and is logged as an invariant failure |
| `NETWORK_MODE_REFUSED` | ContractViolation | no | the requested mode is not `default` or `none` |
| `COMMIT_READ_FAILED` | InfrastructureError | yes | commit store unreadable at step 0 |
| `COMMIT_WRITE_FAILED` | InfrastructureError | yes | conditional PUT failed for a non-precondition reason |
| `COMMIT_SCHEMA_UNSUPPORTED` | ContractViolation | no | existing commit has an unknown `schema_version` |
| `COMMIT_IDENTITY_MISMATCH` | ContractViolation | no | existing commit differs on one of the seven identity fields (§5.4) |
| `COMMIT_UNDECODABLE` | ContractViolation | no | an object at `commit_uri` is still not valid `ActivityCommit` JSON after the in-attempt reread |
| `PAYLOAD_ENCRYPTION_NOT_CONFIGURED` | InfrastructureError | **no** | the task's run is encrypted and this Orker has no way to get its run's key; every Orker of a pool has the same settings, so another attempt would meet the same (unavailable until an engine payload key is set; [PAYLOAD_ENCRYPTION.md](PAYLOAD_ENCRYPTION.md)) |
| `PAYLOAD_KEY_UNAVAILABLE` | InfrastructureError | yes | the key of the task's encrypted run could not be had; tried again under the task's policy (unavailable until an engine payload key is set; [PAYLOAD_ENCRYPTION.md](PAYLOAD_ENCRYPTION.md)) |
| `PAYLOAD_UNREADABLE` | ContractViolation | no | the task's encrypted input does not open under its run's key, or names another run than it was sealed for (unavailable until an engine payload key is set; [PAYLOAD_ENCRYPTION.md](PAYLOAD_ENCRYPTION.md)) |
| `COMMIT_TOO_LARGE` | ContractViolation | no | the projected `ActivityCommit` exceeds `limits.commitMaxBytes`, measured before any upload |
| `COMMIT_STORE_NOT_CONDITIONAL` | InfrastructureError | **no** | the boot-time two-writer race proved the store lacks conditional create; the Orker refuses to start (§5.3) |
| `COMMIT_STORE_UNAVAILABLE` | InfrastructureError | **no** | the boot-time probe got no answer about conditional writes, because the store could not be used at all; the Orker refuses to start (§5.3) |
| `VALUES_CORRUPT` | ContractViolation | no | on adoption, the refetched `values.json` does not match `commit.values.sha256` |
| `VALUES_REFETCH_FAILED` | InfrastructureError | yes | on adoption, `commit.values.uri` could not be fetched |
| `ORKER_HEARTBEAT_LOST` | InfrastructureError | yes | nothing acknowledged the attempt's heartbeat for the heartbeat timeout, so the Orker stopped the attempt though nobody cancelled the task (§6.3) |
| `ATTEMPT_STORE_UNAVAILABLE` | InfrastructureError | yes | the attempt store refused or did not answer the attempt's claim on its ordinal for four tries over about 10 s; the attempt did nothing: no container, no record, no log (§7.1) |
| `RUN_CONTEXT_UNAVAILABLE` | InfrastructureError | yes | the store did not answer the read of the run's run-context object, or refused it (the object is missing, or this Orker's credential may not read it: a store such as AWS S3 does not say which), or this Orker has no store to read it from; no container was made (§7.1 step 5d) |
| `RUN_CONTEXT_MISSING` | InfrastructureError | yes | the store says the run's run-context object is not there; no container was made |
| `RUN_CONTEXT_INVALID` | ContractViolation | **no** | the run's run-context object is not what its SHA-256 names, does not decode, or has no entry for the run; a retry cannot change its bytes |
| `ORKER_STOPPED` | InfrastructureError | yes | the attempt's Orker was stopping and handed the attempt back: a running container got the cancellation sequence, heartbeated throughout, and the Orker reported the attempt itself; one that reached the Orker after the signal started nothing (§6.3). A pinned member it stopped is recorded so and never reported: its pin fails `PIN_HOST_LOST` |

One Orker code is recorded on an attempt and never reported:
`REPORT_UNDELIVERED` (InfrastructureError, retryable) is the record of an
attempt its stopping Orker handed back but could not report within 10 minutes
(§6.3). Temporal never heard of it, so the task's own outcome is
`ORKER_HEARTBEAT_TIMEOUT`.

Two Orker codes are not task-attempt reasons: `ORKER_CORDON_INVALID`
(ContractViolation) refuses a malformed cordon control request, and `PANIC`
is only what the Orker's attempt observer and per-reason metrics record when
an attempt unwinds by panic — Temporal's activity worker turns the panic into
its own error, never into a reported reason.

The engine's own codes, independent of any one DSL feature:

| Code | Where it lands | Meaning |
|---|---|---|
| `TASK_FAILED` | task `Error.code` | the default when a failure carries no Orker reason code; the message holds the cause |
| `TASK_CANCELED` | task, Cancelled | the task was canceled (status `CANCELED`) |
| `TASK_OUTPUT_INVALID` | task, ContractViolation | a committed or await-delivered `values.json` could not be converted to the task's output payload |
| `ACTIVITY_TIMEOUT` | task, TimedOut, not retryable | Temporal's start-to-close timeout ended the activity (§8.1) |
| `ORKER_HEARTBEAT_TIMEOUT` | task, InfrastructureError, interruption (`lost` budget) | the Orker stopped heartbeating — it died (§8.1) |
| `INVALID_POOL`, `RESERVED_QUEUE` | non-retryable refusal to dispatch; a fan-out node's own code | the task's pool has no route in the run's plan, or resolves to a channel the engine reserves for itself |
| `INVALID_COMMIT_KEY` | non-retryable refusal to dispatch | the namespace, run ID and task ID cannot compose a commit key (§5.2) |
| `INVALID_RUN`, `INVALID_ORKFLOW` | the run's workflow failure | input guards: no run ID, or an Orkflow with no tasks |
| `RUN_FAILED`, `RUN_CANCELED`, `RUN_TERMINATED`, `RUN_TIMED_OUT` | run `Error.code`, read from the history event that closed the execution | failed; canceled; terminated from outside the workflow (status `CANCELED`, message is the termination reason); exceeded a run timeout |
| `RUN_START_FAILED` | run `Error.code` | the run's start failed after its ID was minted (`docs/STATS.md`) |
| `RUN_HISTORY_LIMIT` | run `Error.code`, InfrastructureError, not retryable | the run would have exceeded the cluster's per-execution history limit; it stopped explicitly instead of being terminated. The message names how much history was recorded and kept back; `details` names what was still running, the pins open and the awaits open. Failure handlers still run, within the history kept back for them; a handler there was no room to start is `CANCELED`. A composed task whose child ends this way fails `CHILD_RUN_FAILED`, InfrastructureError (`docs/DEPLOY.md` §1 `engine.history.*`). A run the cluster itself terminated at its history limit (the one gap: a failure path landing many large results at once) is reported with this code too, never as `RUN_TERMINATED` |
| `RUN_STATE_UNSUPPORTED` | run `Error.code`, ContractViolation, not retryable | the run carried on into a fresh history under a newer release, and this release cannot carry on its saved state (its format is newer, or an older release picked it up and refused it before any side effect). The run stops explicitly and still publishes its terminal event: tasks that finished keep their outcome, the rest are `CANCELED`. Roll the engines forward (`docs/DEPLOY.md` §4). A composed task whose child ends this way fails `CHILD_RUN_FAILED`, ContractViolation |
| `RUN_STATE_CORRUPT` | run `Error.code`, ContractViolation, not retryable | the run's saved state failed verification (a hash, size, location, structure or row check) and was not used; the run has stopped, with its terminal event. A composed task whose child ends this way fails `CHILD_RUN_FAILED`, ContractViolation |
| `RUN_STATE_UNAVAILABLE` | run `Error.code`, InfrastructureError, not retryable | the run's saved state could not be read from object storage within its restore timeout; the run has stopped, with its terminal event. A composed task whose child ends this way fails `CHILD_RUN_FAILED`, InfrastructureError |
| `RUN_STATE_TOO_LARGE` | run `Error.code`, ContractViolation, not retryable | the run's own state, written at an event, is larger than the store can read back (512 MiB); the run has stopped. Its last snapshot is as large, so it may have no terminal event: the ending reaches webhooks through the archive sweep. A composed task whose child ends this way fails `CHILD_RUN_FAILED`, ContractViolation |
| `RUN_DEFINITION_UNAVAILABLE` | run `Error.code`, InfrastructureError, not retryable | the run's definition, too large to travel with its start and passed by reference (`docs/DEPLOY.md` §1, `engine.definition_by_reference`), could not be read from object storage before the restore timeout; the run has stopped (what it publishes: below the table) |
| `RUN_DEFINITION_CORRUPT` | run `Error.code`, ContractViolation, not retryable | the run's definition passed by reference failed verification (a hash, size or structure check, or it is not the definition the run started with) and was not used; the run has stopped (what it publishes: below the table) |

A run whose definition passed by reference cannot be used — it ends
`RUN_DEFINITION_UNAVAILABLE` or `RUN_DEFINITION_CORRUPT`, or `RUN_CANCELED`
when an operator cancels it while the definition is still being read — stops
with its terminal event. In a later part of a long run, that event follows the
run's own. When it stops before its first task, it publishes `RUN_CREATED` at
1 and the terminal event at 2. What object storage refuses changes that:

- `RUN_CREATED` refused (twice; once, for a run an earlier release recorded):
  the terminal event is published alone, at 2. A live read of the run's stream
  from its start serves a `STREAM_GAP` event naming 1 as never published, then
  the terminal event; a read of its archive from its start fails `DataLoss`
  naming the same number; a read from 1 serves the terminal event.
- The terminal event refused: the stream holds `RUN_CREATED`, and the run's
  close is read as its terminal event, at 2, with its code.
- Both refused: the run publishes nothing, and its close is read as its one
  event, at 1, with its code.

A run that publishes no terminal event, as in the last two, is archived from
its history by the archive sweep (`docs/DEPLOY.md` §1, "The archive sweep"), so
it can still be read once it is retired.

Every read of such a run, live, archived or in an evidence bundle, builds its
ending the same way: the run as it last recorded it, ended with its close's
status at the close's instant. Its error is the one it had already recorded
when it was failing, else its close's; for a run whose results the engine
records, a plain failure at a task reads as the run would have written it
itself (`RUN_FAILED`, the task, and the task's own code in `task_code`). It
keeps the close's own reason, naming no task, when its history announces no
task failed, when the task was pinned or canceled, while the run was reading
back a resumed run's results, and when its plan can never be read, its
history gone from the cluster included: the run's error then says the plan
was lost, in the archive body and in any evidence bundle exported from it. A
read of the plan that may heal fails the read, and nothing is archived from
it, until the archive sweep's last chance before the cluster deletes the run,
which archives it saying the plan could not be read. Beside
it, `Error.cause` is what the close itself said, where that differs, and
`Run.last_failure` the last failure the run recorded. Each row that had not
ended, fan-out items included, keeps its status and says, in `pending_reason`,
that it stopped when the run ended, as of an earlier event. An error's cause is one level deep: a
cause read from storage with a cause of its own is read without it.

Codes that belong to one construct — pins (`PIN_HOST_LOST`,
`PIN_UNAVAILABLE`, `PIN_TIMEOUT`, …), joins (`CONDITION_FAILED`), awaits,
fan-out and composition — are documented with that construct in
`docs/DSL.md`.

**There is no exit-code table, deliberately.** A workload choosing `exit 126`
produces a status byte-identical to the CLI's own diagnostic for a missing
entrypoint (§14.13), and POSIX makes 127 the shell's ordinary "command not
found" — so a "not executable"/"not found" row would permanently refuse to
retry a routine `activity-shell` failure. AGENTS.md §3.2: any non-zero exit
means the activity failed, and retry behaviour belongs to policy, not magic
exit codes. The signal that genuinely distinguishes "the runtime refused" from
"the workload failed" lives at the interface boundary (§6.1).

**A container stopped from outside is not the workload's failure, and the number
cannot say so.** A daemon that shuts down stops its containers, so the workload
exits 143, or 137 past the grace, or whatever its handler chooses; a workload
that runs `exit 143`, or signals itself, reports the same. So the Orker follows
each container's event stream while it waits: the engine's `stop`, or a `kill`
with SIGTERM or SIGKILL, before the container's end is `CONTAINER_STOPPED_BY_RUNTIME`,
whatever the code, and an end with neither stays the workload's. A kill's signal
is trusted only when the container carries no `signal` label, which Docker copies
over the event's attribute; a `stop` event and Podman's signal-less kill still
count. Docker's event fields are encoded so a label cannot add a line or field,
and an engine's own `oom` event counts before or shortly after `die` as an OOM
kill without pushing the task past its timeout; a stop heard before the end
still wins. A daemon that is
gone before it can say so fails `Wait` itself (`RUNTIME_REFUSED`); when the
`docker wait` CLI fails but the event stream heard the runtime stop the
container and then its `die` with a known exit code, the status is
`CONTAINER_STOPPED_BY_RUNTIME` with that code (in practice the Docker CLI's
stream, since Podman's rarely says `stop`). `RuntimeWentAway` is attributed only
on the Docker engine, when the stream also showed it going away; Podman's API
service going away stops no container. A stop without its end, a missing or
unreadable code, or a container whose labels carry `exitCode` or `signal` stays
`RUNTIME_REFUSED`. The stream looks
back to the instant the engine says it created the container, read with one
`inspect` per attempt, so a stream that connects late still hears what was said and
a difference between the Orker's clock and a remote engine's changes nothing. Where
the stream could not be opened or ended without saying how the container ended, the
status stands as the workload's, rather than guessing, and the
`CONTAINER_EXIT_NONZERO` message says that its events ended before they said how
the container ended, so whether the workload exited on its own or the runtime
stopped it is unknown; so a container stopped then whose handler exits 0 is judged by what it left, like any clean exit: a valid result commits as a success. Podman's API service
stops no container when it stops, and `Wait` fails instead. The stream says what
the engine was asked, not what the workload did with it: a SIGTERM through the
engine that a workload handles and carries on from still counts as a stop when it
later ends, and since Podman's events name no signal, there any `kill` through
the engine counts. The cost of that is one retried attempt.

Podman's stream rarely says `stop`: libpod writes it only if the container is
still stopping once its process is gone, and by then conmon has almost always
reaped it, so a stop says what a container that exits by itself says. Its
`kill` comes before the end and is heard. So behind the podman CLI, once the
container has ended without a stop heard, the Orker asks the engine's own
record of a stop or kill asked of it (`inspect`'s `State.StoppedByUser`), one
`inspect` more per attempt; an engine that will not answer gives no record,
and the message says so (below). The docker CLI against Podman's
Docker-compatible socket reads Docker's state, which has no such record. There
a `kill` through the engine is heard, and a `stop` may or may not be: Podman
5.8.9 was measured to say it through its socket nearly every time, and an
earlier Podman may not. A stop that is heard is `CONTAINER_STOPPED_BY_RUNTIME`.
Every end with nothing heard, a workload's own exit included, stands as the
workload's, and a stopped container whose handler exits 0 is then judged by
what it left, like any clean exit: a valid result commits as a success, and
none fails `VALUES_MISSING`. The same holds behind the docker CLI when the engine cannot be
identified. There the `CONTAINER_EXIT_NONZERO` message says that this
container runtime does not record whether it stopped a container, so whether the
workload exited on its own or the runtime stopped it is unknown. Behind the
podman CLI, or the docker CLI against Docker, nothing changes.

### 8.3 Engine side

The engine reads the `ApplicationError` type and details and populates
`Error{code: <reason>, message, details, retryable, category}`. The event type
stays `TASK_FAILED`; the category is data on the error, so the UI can say
"contract violation — this image did not write values.json" instead of a Go
error string. Cancellation keeps its special case (`STATUS_CANCELED`,
projected on a disconnected context).

It also records **why retrying stopped**: Temporal's `RetryState` is mapped
onto `TaskRun.retry_state` (`MAXIMUM_ATTEMPTS_REACHED`,
`NON_RETRYABLE_FAILURE`, `TIMEOUT`, `CANCEL_REQUESTED`, …), because three
attempts and a terminal failure otherwise look identical on the snapshot to
one non-retryable attempt. It is derived and data-only: it issues no command
and changes no decision. Each individual attempt's reason — including the
ones Temporal discarded — is in that attempt's record (§7.1 step 16), in the
same `Error` shape.

**Typed interruptions.** An engine may list, in an attempt's retry policy,
error types the Orker then emits for an interruption instead of the category:
`OrkInterruption:<REASON>` for `ORKER_STOPPED`, for `ATTEMPT_STORE_UNAVAILABLE`
when the attempt started no container, and for `CONTAINER_STOPPED_BY_RUNTIME`
while the Orker is stopping, or when the Orker observed its runtime go away as
it stopped the container: the container's event stream, open when the stop was
heard, ended by itself within 5 seconds, as a Docker daemon that shuts down
ends it. An operator's stop through a daemon that stays up leaves the stream
open, so it is not one, and that attempt reports 5 seconds later. Podman keeps
no daemon whose going away stops a container, so there `RuntimeWentAway` is never
attributed and it never applies. Such an error is non-retryable, so it ends the
execution and the engine decides whether to run the task again; its detail
still carries the reason. A listed type the Orker may not emit is declined:
logged, and the failure stays category-typed. With `TemporalTimeout:Heartbeat`
listed, an attempt that lost its heartbeat (`ORKER_HEARTBEAT_LOST`) reports
nothing and the engine reads the loss from the cluster's heartbeat timeout.
With nothing listed, which is what this engine does today, every failure is
category-typed as above.

---

## 9. Security

### 9.1 Forbidden, without exception

An Orkflow cannot express any of these, and the Orker refuses to construct
them. No configuration key exists for any of them, which is a stronger
guarantee than validation.

```
--privileged
--pid=host          (any host namespace: pid, ipc, uts, net)
--network=host      (and any mode other than default | none)
--userns=host
--cap-add           (of any capability)
--device            (any device a device profile does not pass)
--security-opt seccomp=unconfined
--security-opt apparmor=unconfined
--security-opt label=disable
--ipc=host
arbitrary host bind mounts       (mount sources are Orker-created paths only)
/var/run/docker.sock             (as a source OR as a target)
any mount of the Orker's own config, credentials, or workspace root
--volumes-from
--cgroup-parent, --cgroupns=host
--sysctl
--restart
--uts=host
```

The Docker-socket prohibition is a **target** rule as well as a source rule:
nothing may mount anything at a container path that would shadow a runtime
socket.

### 9.2 Enforced on every container

```
--read-only                                   root filesystem
--cap-drop=ALL
--security-opt no-new-privileges
--security-opt seccomp=builtin                default profile, named explicitly; omitted on the Podman engine, which has no name for its default and reads builtin as a file
--http-proxy=false                            podman CLI only: it forwards its own process's proxy variables otherwise
--pids-limit <policy>                         default 512
--memory <request or policy default>          always set; never unlimited
--cpus <request or policy default>            always set; never unlimited
--network none|default                        always explicit, never implicit
--init                                        PID 1 reaps zombies, forwards signals
--workdir /orkstack
--stop-timeout <grace>
--label ork.run=… --label ork.task=… --label ork.attempt=… --label ork.orker=…
--label ork.pin=<instance> / ork.item=<index>   when they apply
--mount type=bind,source=<attempt>/input,destination=/orkstack/input,readonly
--mount type=bind,source=<attempt>/secrets,destination=/orkstack/input/secrets,readonly
--mount type=bind,source=<attempt>/output,destination=/orkstack/output
--mount type=bind,source=<attempt>/tmp,destination=/orkstack/tmp
--mount type=bind,source=<pin>/shared,destination=/orkstack/shared   pinned tasks only
--mount type=bind,source=<identity dir>/identity,destination=/orkstack/identity,readonly   tasks that declare an identity only
--mount type=bind,source=<identity dir>/credentials,destination=/orkstack/credentials,readonly   tasks that declare a credential only
--tmpfs /tmp:rw,nosuid,nodev,noexec,size=<policy>   default 64 MiB; noexec spelled, not left to the runtime
--tmpfs /run:ro,size=1m --tmpfs /var/tmp:ro,size=1m   Podman engine only, below
--user <orker-uid>:<orker-gid>                only with runAsOrkerUser / ORK_ORKER_FORCE_USER, as the runtime renders "as the Orker"
--userns=keep-id                              with that --user, on a rootless podman CLI only
--env <task env:>                             the task's own, nothing else
```

`--read-only` makes the whole root read-only, `/run` and `/var/tmp` included,
on Docker. The Podman engine's leaves those two writable tmpfs, behind its CLI
and its socket alike, and its `containers.conf` setting for it had no effect,
so on that engine alone each gets an empty read-only tmpfs. Docker does not:
a mount target follows the image's own symlinks, so on an image whose
`/var/tmp` links to `/tmp` the tmpfs turns `/tmp` read-only, which on Podman
is the price of a read-only `/run` and `/var/tmp`. The boot probe runs this
argument vector and checks from inside its container that the engine applied
it, `/run` and `/var/tmp` by name, so a runtime that leaves either writable is
refused at boot (§3.1).

Rootless execution is used when the runtime supports it. Per-container user
namespace remapping is not implementable on the docker CLI (`--userns=host` is
the only valid `docker run` value and it *reduces* isolation); deployments
wanting it configure the daemon. The podman CLI's `--userns=keep-id` is used
for the escape hatch alone (§3.1).

### 9.3 Resource policy

A task may request `resources:` with `cpu: "2"` and `memory: 4Gi` (Kubernetes
spelling). Orker policy supplies defaults and caps:
`ORK_ORKER_DEFAULT_CPU` (`1`), `ORK_ORKER_DEFAULT_MEMORY` (`1Gi`),
`ORK_ORKER_MAX_CPU` (`8`), `ORK_ORKER_MAX_MEMORY` (`16Gi`),
`ORK_ORKER_PIDS_LIMIT` (`512`). A request above the cap is **refused**
(`RESOURCE_REQUEST_REFUSED`), not silently clamped: a workload that asked for
64 GiB and got 4 GiB fails confusingly later. A zero, negative or non-finite
request is refused too (for memory, one under a single byte, which renders as
zero), because the runtime reads a zero limit as unlimited. An unreadable cap
refuses rather than running uncapped, and a cap or default that is not a
positive, finite quantity stops the Orker at boot. **No workload ever
receives unlimited resources**, including one that requested nothing. The
effective values reach the workload in `task.json` and the attempt record.
The grammar is one package (`internal/quantity`) that the DSL also reads a
request with at validate and create (`docs/DSL.md` rule 6d), so a spelling
creating an Orkflow accepts is never one the Orker cannot read.

An Orker may also declare a **capacity** (`ORK_ORKER_CAPACITY_CPU`,
`ORK_ORKER_CAPACITY_MEMORY`) and then admits no task beyond it: each poll
reserves the per-task cap, the reservation is trimmed to the task's effective
request once the task is in hand, and it is freed when the container is
removed. The container sees none of this; its limits are its effective
request, as without a capacity (`docs/DEPLOY.md`, "Declaring an Orker's
capacity"). A submit refuses a task whose request is above every answering
Orker's cap of its pool (`RESOURCES_UNSATISFIABLE`).

### 9.4 Secrets

Secrets reach a container only as files under `/orkstack/input/secrets/`,
resolved from a `SecretRef.source` the Orker understands (`env:NAME` from the
Orker's environment, `file:/path` from its filesystem;
`ORK_ORKER_SECRET_SCHEMES`). An unknown scheme is refused rather than ignored,
and a source outside the Orker's `ORK_ORKER_SECRET_ALLOW` floor or the
namespace's allowed list is refused (`docs/DEPLOY.md`, "Secrets on a shared
pool"), as is one of the Orker's own sources — its settings, its process
files, its configuration and credential files — whatever the floor says
(`docs/SECURITY_MODEL.md`, "The Orker's own sources"). Secret bytes never appear in a proto message, Temporal history, the
run archive, a log chunk, or `task.json` — which carries names and paths only.
What the platform writes is held to that; what a task prints is masked in its
logs (§3.6). A task's `values.json` that holds one of its own secrets fails
the attempt `VALUES_CONTAIN_SECRET` at step 12, before anything is uploaded,
and is not retried: a result is copied into Temporal history and the store,
where whoever reads the run reads it, and its bytes are hashed, so it is
refused rather than masked. The check looks for every secret of 8 bytes or more that does not say
`mask: false` (a shorter one is not looked for, and the task's log says so),
in the masker's spellings, in the file's bytes and in every
decoded string and object key. It runs whether or not logs are masked, is
turned off by `orker.values.refuse_secrets: false`, and fails closed: a check
that cannot be built fails the attempt. It catches an accident, not a task
that splits or transforms a value; a task that must hand a secret on puts it
in an artifact, which is never scanned. A memo hit checks nothing, so a cached
task that declares a secret carries one more memo-key component
(`secret_check`): its first run after the upgrade misses. An adopted commit
(§5.4) checks nothing either: a durably committed result is never made
pending again, so a commit written before the upgrade, by a release without
the check, is adopted as it is. Nor does a memo hit look again: a result
cached before its secret was rotated is served as it was stored.
The per-attempt secrets directory is removed on every exit path, including
panic and cancellation. A process that is killed takes no exit path: its
attempt's directory stays on the host, secrets included, until the next boot
under its identity removes it, and until an operator does when no such boot comes
(`docs/DEPLOY.md`, "What removes a task's container"). A cached task resolves no secret on a hit, which is why
a task that mounts a secret should not be cached (`docs/ACTIVITY_IMAGES.md`).

### 9.5 Reading the output

Everything under `/orkstack/output` is the workload's, and the workload may
be hostile. The Orker reads it back on the host, where a symlink resolves in
the **Orker's** mount namespace, not the container's: a `values.json` linked
to a file the container never saw, such as a registry login or another
attempt's `task.json` in the Orker's work root, would otherwise be read and
committed as the task's result, and an `output/artifacts` linked to a host
directory would upload what is in it. So the Orker never reads below the
output directory by host path:

- It opens the attempt's output directory once, as a confined root
  (`os.Root`). The directory is the bind-mount point, which the container can
  neither rename nor remove, inside a `0700` attempt directory no container
  mounts. Every later read resolves through that root, and a resolution that
  would leave it fails.
- It `lstat`s `values.json`, `artifacts` and each entry of `artifacts` inside
  the root before opening it, and refuses a symlink, even one whose target is
  inside the tree, and any other entry that is not where §3.4 and §3.5 put a
  regular file or the artifacts directory (`VALUES_MALFORMED`,
  `ARTIFACT_NOT_A_FILE`, naming the container path and the entry's kind and
  never a host path).
- Every open goes through the root, without blocking on a FIFO, and is proved
  by a second `lstat` taken while the descriptor is held: the descriptor must
  be a regular file, the name itself (not a link) must name it, and an
  artifact must still have the size the scan measured, or it is refused. The
  proof does not compare the first `lstat` with the descriptor, because a
  filesystem may give a freed inode number to the next file at once (ext4
  does), so a replacement can carry the identity the first `lstat` saw; a
  held descriptor pins its inode, so no other file can match it.
- The scan opens each artifact once and keeps that descriptor until the
  commit. Validation, hashing, content-type sniffing, upload and the failure
  path's upload all read through it, so a name replaced after the scan is
  never resolved again. An artifact the Orker cannot open fails alone: the
  success path names it, and the failure path still uploads the others.
  Holding one descriptor per artifact bounds the descriptors an attempt takes
  by `artifact_max_count`; an Orker with none left fails `WORKDIR_FAILED`,
  retried.

The kernel's `fs.protected_symlinks` refuses to follow some of these links
when the workload's uid is not the Orker's. The Orker does not rely on it: a
same-uid workload (`runAsOrkerUser`, or root in a root Orker's container)
passes it, and not every host sets it. Hard links are not a way out either: a
container cannot link a file across its bind mounts (`EXDEV`). The removal of
an attempt's or a pin's tree walks and unseals through a confined root too
(`internal/orker/workspace.go`, `OutputTree`, `removeSealedTree`).

---

## 10. First-party activities

First-party activities use **exactly** the public OCI contract. There is no
privileged internal plugin path, no shared Go SDK, and nothing an external
image cannot do. They are reference implementations; their per-image
contracts are `docs/ACTIVITY_IMAGES.md` and each `images/activity-*/README.md`.

### 10.1 The Dockerfile and entry-script rules

Mandatory for first-party images and recommended for everyone. "No SDK" means
no library that knows about OrkStack; an image installs whatever tools its
work needs (`curl`, `git`, `gomplate`) and needs only a JSON reader to speak
the ABI.

```dockerfile
# first-party images pin their own bases
FROM alpine:3.24@sha256:…
RUN apk add --no-cache jq
COPY entry.sh /usr/local/bin/entry.sh
RUN chmod 0555 /usr/local/bin/entry.sh
# never root
USER 65532:65532
# exec form, mandatory
ENTRYPOINT ["/usr/local/bin/entry.sh"]
```

**Comments go on their own lines.** A Dockerfile has no inline comments: `#`
starts a comment only as a line's first non-whitespace character.
`USER 65532:65532   # never root` makes the group `65532   # never root`, and
every container is refused before it starts.

1. **`ENTRYPOINT` in exec form.** Shell form runs the process as a child of a
   shell that does not forward signals, so SIGTERM never arrives.
2. **`exec` only when the script produces nothing itself.** A thin wrapper
   ends in `exec "$@"`. **A script that must write `values.json` after the
   workload exits MUST NOT `exec`** — nothing after `exec` runs, so every
   success would end `VALUES_MISSING` — and MUST use rule 2a instead.
   - **2a. Background, trap, `wait`.** Run the workload in the background,
     install a TERM trap that forwards to the child, and `wait`. `--init`
     forwards SIGTERM to its *direct child only*, so a trapless entry script
     dies on the default disposition and takes the workload with it — exit
     143, no `values.json` (§14.14). The shape is `run_supervised` in §10.2.
   - **2b. Never call the supervisor inside `$( )` or on either side of a
     pipeline.** Both create a subshell, which resets traps to the default
     action (POSIX §2.13), so cancellation is lost; a substitution also
     swallows the workload's stdout, emptying the durable `stdout.log`
     (§14.18). Plain invocation and redirection are the only safe forms.
3. **`USER` is not root.**
4. **No `VOLUME`** — it would shadow the workspace mounts.
5. **The base image is digest-pinned**, and so is every downloaded tool
   (activity-template verifies gomplate's release binary against a pinned
   SHA-256 at build time).
6. **No writes outside `/orkstack/output`, `/orkstack/tmp`, `/tmp`** — the
   root filesystem is read-only. Images whose tools want a home set
   `HOME=/orkstack/tmp`.
7. **`umask 022` before writing anything**, so the Orker can read every output
   whatever umask the runtime supplies (§3.1).
8. **`with.command` is a JSON array, executed as argv** — never a shell string
   passed to `sh -c` — so a rendered value cannot become code whatever it
   contains (§14.18). An image that genuinely needs a shell takes the
   argv `sh`, `-c`, `"…"`, which puts the boundary in the document.
9. **Honour the task's `env:`** (§3.7): never clear, filter or re-exec the
   environment. Defaults go in the Dockerfile as `ENV`, overridable by `env:`,
   and are documented in the image's README.
10. **Validate `with:` before any side effect** and reject an unknown `op`
    (exit `2`), and declare the interface label, written as an
    `interface.ork.yaml` and packed by `orkctl activity interface pack`
    (`docs/ACTIVITY_IMAGES.md`).
11. **Leave nothing the Orker cannot remove** (§3.1). The image runs as its
    own `USER` and the Orker as its host user, which under a rootful runtime
    are two users. So the entry script empties `/orkstack/tmp` on every exit
    it takes (an `EXIT` trap), and every directory it creates under
    `/orkstack/tmp` or `/orkstack/shared` is created writable by others
    (`umask 000` around the command that makes it). The trap covers success,
    failure and a SIGTERM during supervised work, which ends in `fail`; the
    mode covers an exit that runs no trap, which is a signal between commands
    or the grace period's SIGKILL. A file needs neither, because removing a
    file needs write on its directory, not on the file. Outputs keep rule 7's
    `umask 022`. A directory whose mode is part of an artifact, such as the
    `./` of the tarball activity-file's `tar` stages, keeps its mode and relies
    on the trap alone.

### 10.2 The entry-script pattern

`images/activity-shell/entry.sh` is the reference; every first-party
`entry.sh` uses its supervisor:

```sh
set -u           # not -e: the workload's non-zero status must not abort before values.json
umask 022        # rule 7

# `command` is a JSON array: jq's @sh quotes each element, so no value can escape.
eval "set -- $(jq -r '(.command // []) | @sh' /orkstack/input/config.json)"

# run_supervised runs its ARGUMENTS as the workload, in the background, with a
# TERM trap that forwards to the child, and returns the child's real status.
# MUST NOT be called inside $( ) or on either side of a pipeline (rule 2b).
run_supervised() {
    "$@" &
    child=$!
    trap 'kill -TERM "$child" 2>/dev/null' TERM INT
    wait "$child"
    rc=$?
    # POSIX: a trapped signal makes `wait` return >128 IMMEDIATELY, before the
    # child has finished. Wait again on that path only — an unconditional
    # second wait would discard the status when no signal arrived.
    if [ "$rc" -gt 128 ]; then
        wait "$child"
        rc=$?
    fi
    trap - TERM INT
    return "$rc"
}

run_supervised "$@"
rc=$?
printf '{"exit_code":%d}\n' "$rc" > /orkstack/output/values.json
exit "$rc"
```

To capture a workload's stdout as data, redirect — `run_supervised "$@" >
"$TMP/stdout"`, then `cat` it back to the log stream — never substitute.

The first-party images:

| Image | `op` values | `values.json` | Artifacts |
|---|---|---|---|
| `activity-shell` | `exec` (default), `eval`, `script` | `exit_code`; `eval` adds `value`; `script` adds `script_path` | files the workload writes to `output/artifacts/` |
| `activity-http` | `get` (default), `post`, `put`, `patch`, `delete`, `head` | `status`, `headers`, `duration_ms`, `size_bytes`, and `json` when the body is one JSON value of at most 1 MiB; with `capture_body_as`, only `status`, `duration_ms` and `size_bytes` | the response body as `capture_body_as` and its final header block as `<name>.headers` |
| `activity-file` | `copy`, `checksum`, `gzip`, `gunzip`, `tar`, `untar`, `concat` | `path`, `size_bytes`, `sha256` | exactly one per op, none for `checksum` |
| `activity-json` | `query`, `merge` | `result`; with `as`, `path`, `size_bytes`, `sha256` | the result, only when `as` is set |
| `activity-git` | `clone`, `resolve` | `commit`, `ref`; `clone` adds `path`, and for a tarball `size_bytes`, `sha256` | `clone` with `as`: one source tarball; with `dest`, none — a working tree in the pin's `/orkstack/shared` |
| `activity-template` | `render` | `path`, `size_bytes`, `sha256` | exactly one: the rendered file |

The work of `json`, `git` and `template` is jq, git and gomplate respectively,
behind the same `entry.sh` ABI: no OrkStack library on either side of the
line. `activity-http` prints only a request URL's origin (`scheme://host:port/…`)
in its logs and failure lines, never its path, query, fragment or userinfo; an
unparseable URL prints `<unparseable url>`. Its response body spool is capped
during transfer at `task.json`'s `limits.artifactMaxBytes` (chunked responses
included): one byte over fails exit 1 with no values or artifacts, stopping the
transfer before more than the cap is stored. A spool open, read, write or
marker failure also fails exit 1 with no values or artifacts, naming the failed
spool step in a redacted line. Image-level semantics —
`activity-http` exits 0 for any response it receives unless `fail_on_error` or
`expect_status` rejects its final status (an HTTP status is data; a failure is
failing to perform the request, and those two keys make a rejected status an
`ActivityFailed`), and `activity-shell`'s `eval` treats a non-zero child exit
as data — are each image's documented contract, not platform rules.

**There is no `activity-container` image, and there cannot be one.** §9.1
forbids every mechanism by which a container could reach a Docker daemon, and
a privileged exception for one first-party image is exactly what AGENTS.md §9
forbids. None is needed: **every task already is a container** — name the
image in `uses:` and give it a `command`:

```yaml
- id: migrate
  uses: ghcr.io/acme/migrate:v3
  command:
    - "/bin/migrate"
```

**A templated image is deliberately unsupported.** `uses: "{{ .inputs.image }}"`
cannot be resolved at create, because a run input does not exist until submit,
and AGENTS.md §5 forbids running an unresolved reference: it is a compile
error (`IMAGE_NOT_PINNED`, §4.2).

### 10.3 The contract test suite

```bash
orkctl activity test <image> [--timeout 2m] [--grace-period 10s] [--keep] [--with-identity]
```

runs an image through the **same `OCIDispatcher` an Orker uses** — workspace
construction, output scan, readability check and commit protocol — against
local artifact and commit stores, with no Orkflow and no Temporal. The image
reference is used verbatim (not through the catalog), because the point is to
test an image you just built. Its probes are passed as activity-shell's
`with:` (`op: exec` / `eval`, `command` an argv array run through `sh` and
`jq` inside the image), so it applies as-is to images that follow that
configuration; any other image is exercised by the fixtures below. Six
assertions, each because a real defect would have passed without it:

1. **The container starts, writes `values.json`, and its stdout reaches the
   durable `stdout.log`** — a values-only check missed the `eval`
   substitution defect, which emptied `stdout.log` (§14.18).
2. **`/orkstack/input` is read-only**, asserted from inside the container.
3. **`task.json` is present and complete against the §3.2 table**, read by
   the workload with `jq`, and `image.pinned` matches the dispatched digest.
4. **Artifact names round-trip, and a directory in `output/artifacts/` is
   refused at the scan**, before any upload.
5. **Exit codes are not interpreted**: 1, 42, 125, 126 and 127 all fail, none
   specially, and 0 succeeds (§14.13).
6. **SIGTERM reaches the workload within the grace period, and the workload
   observes it** — both halves, because they fail independently (§14.14).

With `--with-identity` it also checks the image's handling of a task identity
(§3): it is given an identity's files under `/orkstack/identity/<name>/`,
signed by a key of the test's own, must read them through `current`, and must
see a refresh swap them while it runs.

The report also shows the `with:` interface the image declares in its
`org.orkstack.activity.interface` label, read by the resolver that creating an Orkflow uses
(declared, none or malformed; `docs/ACTIVITY_IMAGES.md`, "Declaring the
interface"). It is reported, never asserted: the label is optional, and a label
creating an Orkflow cannot read is a warning there, not a contract violation.

Fixtures in Bash, Go and Python under `test/fixtures/` run any image against
the ABI with only docker, `cat`, `jq` and a redirect;
`test/fixtures/first_party_contract.sh` covers `json`, `git` and `template`,
and `file`'s scratch; its `git` and `file` cases check rule 11 by removing
what the image left as the user running the fixture.
**The Bash fixture is mandatory and is the design's own falsification test**:
it runs the SIGTERM assertion on **every op** the image declares, because an
entry script can pass on `exec` and fail on `eval` (§14.18). If it
ever needs anything beyond `cat`, `jq` and a redirect, this design is wrong
(AGENTS.md §10).

Properties that need a broken workload or a broken host — a `umask 077`
output failing `OUTPUT_NOT_READABLE`, a maximal legal commit fitting
`commitMaxBytes` with the step-4 projection byte-identical to the stored
manifest, an `0xff` artifact name failing at the scan, a tampered embedded
layout failing `IMAGE_DIGEST_MISMATCH` before the runtime sees it, and no
labelled container surviving an Orker SIGKILL once its replacement boots — are
held by the Orker's unit and integration suites.

### 10.4 Running one task locally

```bash
orkctl task run --from-run RUN -t TASK [-f FILE.ork.yaml] [-i k=v]…
orkctl task run -f FILE.ork.yaml -t TASK [-o TASK=JSON]… [--artifact TASK/NAME=PATH]… [--context RUN.json]
```

answers the question §10.3 does not: *why did this task, in this document,
with those inputs, fail?* It runs **one** task of an Orkflow on the caller's
machine and prints the rendered `config.json` before the container starts
(`--render-only` stops there).

**The run context.** With `--from-run`, `task.json` carries the recorded run's
(§3.2), read off its record and not from its run-context object, which only an
Orker's credential reaches. Three members are always the local run's own:
`run.id`, the `idempotencyKey` made of it, and `task.attemptStartedAt`. So are
`task.attempt` and `task.ownAttempt`, which are 1 where the recorded attempt's
may be more; `task.maxAttempts` is the document's; and `task.scheduledAt` is
now for a task the run never scheduled. Otherwise every run-context key is the
recorded run's, so `run.root.runId` names that run. A record names the owner of
its own Orkflow, its parent's and its root's and no other, so for a run whose
parent is not the root the root's `origin` has no `principal`,
`principalVerified` or `reference`, as inside a shared Orkflow. `run.context` is
`cached` for a cached task; and `unavailable`, with none of the keys, without
`--from-run`, for a run whose tasks were given no context or that never
started, and where the record does not say the whole lineage, or when the task
or item that ran was scheduled.

`--context FILE`, with `--file` and no `--from-run`, gives the task the run
context of the run `FILE` holds: the JSON `orkctl run get RUN -j` prints, a
`GetRunResponse`, read exactly as `--from-run` reads the run it fetches. It is
how a task is tried against a run it never belonged to, or against one edited
by hand (a scheduled run's fire, a child's lineage), with no deployment
involved. An unknown key in it is refused, never ignored, and so is a run that
would give the task no context, rather than running the task `unavailable`.

**What it shares with an Orker.** The dispatcher is the Orker's, built by the
Orker's constructor, on this machine's runtime; the renderer is the Orker's,
so a `with:` that fails here fails `RENDER_FAILED` exactly as on an Orker; the
workspace, modes and §9.2 constants are the Orker's, with resources capped by
this machine's `ORK_ORKER_*` policy; and the `ExecuteTaskInput` is composed by
`engine.LocalTaskInput`, which a parity test holds equal to what `RunWorkflow`
schedules.

**Inputs.** With `--from-run`, every upstream value and artifact is the run's
committed bytes, read through the engine's namespace-checked,
integrity-verified artifact reads and re-verified when staged; a FAILED,
SKIPPED or never-run ancestor contributes nothing, as in a run. With `--file`,
the edited document is validated by the engine (compiled against the
deployment's catalog, images resolved to digests) and an ERROR refuses.
`--output`/`--outputs-file` and `--artifact` supply an upstream task from local
files. `--item N` runs one item of a fan-out. For a failure handler, `--need
TASK=succeeded|failed|skipped|canceled` sets how a direct need ended (without
`--from-run`, every direct need must be named), and the handler's `join` key is
written from it.

**What differs, deliberately.** The local input carries no `commit_uri` (a
local run has no durable result), no `pin` (a fresh one is minted for a pinned
task, whose `/orkstack/shared` starts empty unless `--shared DIR` seeds it),
no `telemetry`, no `image_policy` (a `--file` document already met the policy
at validation, and a run's own definition at submit), no `cache` (a cached
task always runs its container), no `index_lines` (a line index built at commit
serves the run's own fan-out, and a local run has none), and the contract-default limits rather than
the deployment's, which no client can read. `condition:` is not evaluated
(`orkctl run plan` answers that) and `retry:` is not applied: a local run is
one attempt. An awaited or composed task starts no container and is refused by
name, pointing at `orkctl run resolve` or at running the child run's task.

**Identity.** A local run is a **new logical activity**: run id `local-` and
16 hex digits, idempotency key `{namespace}/local-…/{task}`, fresh per
invocation. The source run's id and key never reach anything the workload can
read — reusing the production key would let an external system return the
production call's cached result, or record the local side effect under it. Any
external side effect the task performs is real, and the transcript says so
before the container starts.

**Secrets.** None is resolved implicitly. Every declared secret must be
supplied (`--secret NAME=file:PATH` or `NAME=env:VAR`) or explicitly skipped
(`--omit-secret NAME`); an unaccounted one refuses before any byte is fetched.
A supplied source is held to the Orker's secret floor, as on an Orker: one of
this machine's own sources is refused at the flag (`docs/SECURITY_MODEL.md`,
"The Orker's own sources"). No value is printed, reported, or kept with
`--keep`.

**Identities and credentials.** A local run is no attempt an engine knows, so
no engine issues it a token and no provider a credential. Each one its task
declares is supplied or left out by name, as a secret is: `--identity
NAME=file:PATH` gives a token, whose file is read again at each refresh, and
`--omit-identity NAME` runs without it; `--credential NAME=dir:PATH` gives a
credential's files, and `--omit-credential NAME` runs without them. One left
unaccounted refuses before any byte is fetched.

**What it never does.** It calls only the engine's read and validate RPCs and
never dials Temporal or object storage. Its dispatcher has no commit, attempt,
log or memo store, so the deployment gains no run, commit, attempt record,
log chunk, event, audit record or metric — the transcript's last line says
so.

Exit status: `0` succeeded (or `--render-only` rendered), `2` the task failed
(`ActivityFailed`, `ContractViolation`, `TimedOut`), `3` interrupted, `1` the
command could not run the task — including an `InfrastructureError`, which is
this machine's problem rather than the task's verdict.

---

## 14. Findings behind the rules

Each rule below was forced by an observed failure, not a preference. They are
kept so nobody "simplifies" one back; the tests named in the sections above
hold the tree to them.

- **14.1 Conditional create works on the pinned dev store**, but a sequential
  probe proves only the `412` mapping, not atomicity — hence §5.3's concurrent
  two-writer boot probe, and an object-store image pinned by digest in
  `deploy/docker-compose.yml` so the conditional-write boundary cannot move
  underneath it. The dev store is SeaweedFS, which documents the conditional
  create as atomic cluster-wide; an update is a PR that runs the proof.
- **14.2 The artifact store cannot hold a commit record.** A by-name `Stat` on
  the local backend fails (`malformed physical object key`) and a second `Put`
  of the same name with different bytes creates a second object instead of
  being refused — hence a separate, name-addressed `CommitStore` (§5.3).
- **14.3 The workspace and the §9.2 flag set compose.** A container running as
  an unknown UID read the read-only input, wrote `values.json` into a `1777`
  output, was refused a write to input, and showed `NoNewPrivs: 1`. A tmpfs at
  `/orkstack` failed instead (root-owned), which is why bind sources carry
  explicit modes.
- **14.4 Daemon introspection is not resolution.** `docker image inspect
  .RepoDigests` reports what the daemon negotiated for the platform it pulled
  — hence one registry-API resolver (§4.3).
- **14.5 The grace period is a real mechanism.** A container that traps
  SIGTERM exits at once with its handler run; one that ignores it is killed at
  the boundary with exit 137.
- **14.7 The publication primitive and the commit size.** `link(2)` to an
  existing path fails `EEXIST` and leaves it unchanged; `rename(2)` replaces
  it; `O_EXCL` at the final path after a torn write leaves the torn file
  permanently. A maximal legal commit (256 refs, 8-character names) is
  67,699 bytes — over a 64 KiB cap at 248 refs — hence 4 MiB and the pre-upload
  bound (§5.3, §5.4).
- **14.8 Output readability is host-dependent.** The same image, umask
  (`077`) and mode failed `Permission denied` on a native filesystem and read
  fine through a VM-shared bind mount that remapped ownership. `lstat` succeeds
  where `open` fails, so `OUTPUT_NOT_READABLE` can always name mode and owner;
  `--user` of the Orker's own UID reads its own `0600` file (§3.1).
- **14.9 A `Struct` cannot carry byte-identical JSON.** A `Struct`/`protojson`
  round trip reorders keys, rewrites `1.00` as `1`, decodes `é`, and turns
  `12345678901234567890` into `12345678901234567000` — hence
  `values_json` is `bytes` (§2.2).
- **14.10 `protojson` output is deliberately unstable across builds** (it
  inserts random whitespace "to deter users from doing byte for byte
  comparison") — hence `CommitRef.sha256` is taken from stored bytes, never
  from re-marshalling (§2.2).
- **14.12 `docker load` accepts an OCI image layout**, and a layout's
  `index.json` names the index digest, so the embedded fallback needs no
  exotic tooling and its lookup is a direct key read (§4.6).
- **14.13 Exit codes 125/126/127 carry no runtime guarantee.** A started
  container's status passes through verbatim, including the numbers the CLI
  uses for its own diagnostics — hence no exit-code table and the
  `Create`/`Start`-versus-`Wait` split (§6.1, §8.2).
- **14.14 The naive entry script loses SIGTERM.** `sh -c "$cmd"; rc=$?; …`
  exits 143 with the workload's handler never run and no `values.json`;
  `exec sh -c` delivers the signal but writes no `values.json`; only
  background + trap + `wait` (with the second `wait` on the >128 path) does
  both (§10.1 rule 2a).
- **14.15 `docker load` verifies nothing about the root object.** A root index
  blob whose filename claimed one digest and whose bytes hashed to another
  loaded and ran — hence OrkStack hashes the root itself before import (§4.6).
- **14.16 Invalid UTF-8 in `ArtifactRef.name` is refused by every protobuf
  encoding**, binary included, inside `ArtifactRef`, `TaskRun` and
  `ActivityCommit` — hence the scan-time `ARTIFACT_NAME_NOT_UTF8` (§3.5).
- **14.17 An Orker crash leaves its container running.** After SIGKILL of the
  managing process the labelled container — and a `--rm` control — were still
  running; hence labels and the boot reaper (§5.5).
- **14.18 Command substitution loses cancellation and stdout.**
  `value=$(run_supervised …)` put the trap in a subshell (exit 143, no
  `values.json`, empty logs on cancel) and captured the workload's stdout away
  from `stdout.log`; redirection fixes both. The same harness showed a
  `command` of `echo` and `hello; touch /orkstack/output/artifacts/PWNED`
  printed as data with no file created — the argv form is a real mitigation
  (§10.1 rules 2b and 8).

---

## 15. Non-goals

This contract does not add, and must not grow: a visual designer, a plugin
marketplace, an expression language, an embedded scripting runtime, a custom
scheduler or event bus or state machine, an OrkStack-owned execution database,
a Kubernetes operator, a general policy engine (the image policy is three
fixed rules, §4.7), named network profiles, a second container runtime
implementation, or a required workload SDK in any language. The activity ABI
is a directory of files and an exit code, and it stays that way.
