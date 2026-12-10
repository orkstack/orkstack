# Upgrades

Upgrade by starting the new release beside the old one, sending it new runs, and stopping the old one once it drains. Read the changelog first, and roll back if a step fails.

## Read the changelog

Read every changelog section between your version and the one you install. Entries marked **BREAKING** say what you must do before or during the upgrade. The [changelog](/docs/reference/changelog/) lists them by version.

## Check before you start

```bash
ork --config /etc/orkstack/orkstack.yaml --check   # validates the file, starts nothing
orkctl admin info                                  # the build and versioning state of the replica that answers
orkctl release status                              # current, ramping and candidate releases, and what blocks each
```

`--check` exits `0` or `1`, and names the first error. `admin info` describes the replica that answers, so check each one.

## Set the release identity

Set `ORK_DEPLOYMENT_NAME` and `ORK_BUILD_ID` on every `ork` and every `orker`. The two binaries of one release share them, and the pinning guarantee depends on that. Each binary prints the version it resolved at boot, and the two lines must match.

Versioning is off while `ORK_BUILD_ID` is unset. Set the same build id on every process to turn it on, as [Turn versioning on](#turn-versioning-on) describes.

Use the `orkctl` of the release you operate. An older `orkctl` that writes a held namespace drops the hold.

## Roll forward

1. Start every `ork` replica of the new build, and an `orker` in every pool it serves. Keep the old processes running.
2. Check the new release with `orkctl release status`. It reads `ready` when nothing blocks it.
3. Optionally send a share of new runs to it: `orkctl release ramp "$NEW" --percent 10`.
4. Make it current: `orkctl release promote "$NEW"`.
5. Wait for the old release to drain: `orkctl release wait "$OLD" --timeout 2h`. It exits `0` once no run of the old release is executing, and no Orker of it holds an open pin.
6. Stop the old processes only after `release wait` exits `0`. Drain any Orker that hosts a pin first. Until then, keep one old Orker taking work in every pool: if `release status` warns that a pool has no Orker taking work, the old release's tasks there wait until one does.

The full procedure, with its output, is in [Roll out a release](/docs/operate/roll-out-a-release/).

## Do not use new constructs too early

A release that predates a construct cannot run it correctly. Create an Orkflow that uses a new construct, such as `await:`, `sleep:`, `each:`, `join:`, `cache:` or a composed task, only after the release that added it is current. Schedules must be paused or deleted before a rollback past the release that introduced them.

## Roll back

```bash
orkctl release rollback "$OLD" --yes
orkctl release wait "$NEW" --timeout 2h
```

New runs go back to the old release at once. Runs already on the new release finish there, so keep its processes running until `release wait` exits `0`.

Some rollbacks need preparation first. Each one below names what to change, then a wait for the runs that use it to finish:

- join policies: hold each namespace whose versions declare a failure handler, then roll back;
- a fan-out maximum above 1,000 items: lower `engine.each_max_items` to 1,000;
- definitions passed by reference: set `engine.definition_by_reference` to `false` on every replica, then wait for the runs started that way to finish;
- snapshot overlays: set `engine.snapshot_overlays` to `false` on every replica, then wait for the runs started while it was on to finish;
- the Temporal Go SDK 1.50, which is release 0.2.0, with versioning off: hold each namespace that takes runs, wait until `orkctl run list -n NS -F 'status=PENDING,RUNNING'` lists no run, roll back, then release each hold with `orkctl namespace update NS --release-hold`. Count every open run, however old. Resolve or cancel an awaited task rather than wait for its deadline. With versioning on, this case needs nothing more: a run that 0.2.0 started finishes on 0.2.0.
- start events published without a wait for each, which is release 0.3.0, with versioning off: the same hold, wait and release as for 0.2.0. With versioning on, a run that 0.3.0 started finishes on 0.3.0.

Do not roll back below the release that introduced reading runs carried into a fresh history. Every release from 0.1.0 contains it.

## Turn versioning on

Versioning is off while `ORK_BUILD_ID` is unset. A run that started before versioning has nothing pinning it. When the first versioned release becomes current, such a run moves onto that release at its next task, so a partly finished run can meet a different build. To avoid that, drain first:

1. Hold each namespace that takes runs: `orkctl namespace update NS --hold "versioning rollout"`.
2. Let the running runs finish. `orkctl run list -n NS -F 'status=PENDING,RUNNING'` lists the ones still open.
3. Start the first versioned release. Restart every `ork` and every `orker` with `ORK_DEPLOYMENT_NAME` and `ORK_BUILD_ID` set, as [Set the release identity](#set-the-release-identity) says. The new release must be running before the next step: `orkctl release status` lists it as a candidate.
4. Make the first versioned release current: `orkctl release promote "$FIRST"`. It refuses while the release cannot take runs, and while a run that started before versioning is still executing.
5. Release each hold: `orkctl namespace update NS --release-hold`.

## Check the defaults

Some defaults changed in later releases. For example, `orker.max_concurrent` is `16`, and it used to be the Temporal SDK's own `1000`. The generated defaults file shows each default on the release you run:

```bash
ork --defaults
```

Set any key yourself if you need an older value.

## Upgrading to 0.4.0

Upgrade every engine before any Orker, and every Orker of a pool together. Raise each Orker's stop timeout to `orker.stop.grace` before you stop it. [UPGRADING.md, "Upgrading from 0.3.0 to 0.4.0"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#upgrading-from-030-to-040) has every breaking change and its step. The ones most likely to need a change:

- **Secrets.** Task secrets are kept on memory-backed storage (`orker.secrets.dir`, `memory` by default). An Orker with no such storage fails a task that names a secret with `SECRETS_STORAGE_UNAVAILABLE`.
- **Webhooks.** A webhook with no event filter also receives `RUN_RESUMED`. A webhook scoped to an Orkflow hears only its own namespace's Orkflow of that name.
- **Orkflow inputs.** An input whose `type:` is `integer` is refused. Write `number`.
- **Evidence.** Bundles are `schema_version` 3. `orkctl run evidence verify` reads only that version. Verify an older bundle with the `orkctl` that exported it.
- **Metrics.** `ork.archive.cleanup.runs` is gone. Read `ork.cleanup.runs` instead.
- **Runs.** A run can have the status `PAUSED`. A client must treat it as still running.
- **Tracing.** An API request's `traceparent` starts a link, not a parent. Set `telemetry.trust_inbound_trace` to keep joining the caller's trace.
- **Catalog names.** The built-in catalog of 0.4.0 names the first-party images by their `0.4` tag, when an Orkflow is created. A version already created keeps the image it pinned. A host that mirrors the images needs the `0.4` ones first.

## Upgrading from 0.2.0

These are the changes most likely to stop a deployment that runs 0.2.0. Check each one before you upgrade it. [UPGRADING.md, "Upgrading from 0.2.0 to 0.3.0"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#upgrading-from-020-to-030) has every breaking change and its step, including the stricter YAML and JSON reading and the smaller in-flight cap.

- **Commands.** orkctl's `apply` is gone. Create Orkflows with `orkctl orkflow create`, then apply automation documents with `orkctl automation apply`, as two steps. `export` and `webhook register` are now `automation export` and `webhook create`.
- **Object store keys.** The keys no longer default to the development store's key. Set `ORK_S3_ACCESS_KEY` and `ORK_S3_SECRET_KEY` on every `ork` and `orker`, or leave both unset to sign with an instance or pod role.
- **Object store answers.** The store must refuse an `If-Match` write to a missing key and honour `If-Match` on a delete. An Orker refuses to start with `COMMIT_STORE_NOT_CONDITIONAL` on a store that does not, and so does an engine. SeaweedFS does both.
- **`orkctl`.** Upgrade it with the engines: planning a file no longer reports a version for a document that pins none.
- **Catalog names.** The built-in catalog of 0.3.0 names the first-party images by their `0.3` tag, when an Orkflow is created. A version already created keeps the image it pinned. 0.3.0 leaves the `0.2` tag on the v0.2.0 images.

## Upgrading from 0.1.0

These are the changes most likely to stop a deployment that runs 0.1.0. Check each one before you upgrade it. [UPGRADING.md, "Upgrading from 0.1.0 to 0.2.0"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#upgrading-from-010-to-020) has every breaking change and its step, including the `file:` source format, jq 1.8, gomplate 5 and the `retry:` policies now refused.

- **Signatures.** The images of v0.1.0 are signed in cosign's legacy `.sig` layout. 0.2.0 and later sign in cosign 3's bundle layout. An engine or Orker of v0.1.0 cannot read the bundle layout, so it refuses such an image with `IMAGE_NOT_SIGNED`.
- **Catalog names.** The built-in catalog of 0.2.0 names the first-party images by their `0.2` tag, when an Orkflow is created. A version already created keeps the image it pinned. 0.2.0 leaves the `0.1` tag on the v0.1.0 images, so a deployment that stays on v0.1.0 is unaffected by it.
- **Orkers.** Upgrade the Orkers together with the engines. Once an engine is upgraded, it accepts a bundle-signed image at create and at submit. A v0.1.0 Orker that still polls refuses that run's task with `IMAGE_NOT_SIGNED` when the run's namespace requires a signer. That refusal is a contract violation, which is never retried, so the run fails. A namespace that requires no signer is not affected.
- **Boot probe.** v0.1.0 runs its boot probe on Alpine 3.20. 0.2.0 moves it to Alpine 3.24. An Orker that cannot pull `docker.io/library/alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf` refuses to start with `BIND_PROBE_IMAGE_UNAVAILABLE`. On an air-gapped or rate-limited host, mirror or load that image before the Orkers start.
- **Secrets.** No secret floor admits an Orker's own sources, an empty one included: a task that names `env:ORK_*`, `env:AWS_*`, `file:/run/secrets/...` or a file under its work root fails with `SECRET_NOT_PERMITTED`. Give each such task a source of its own, name those sources in `ORK_ORKER_SECRET_ALLOW`, and drop any floor entry that can match only the Orker's own sources, which stops the Orker at boot.
- **Names.** Both listeners answer `403` to a `Host` they do not admit. Set `ORK_ALLOWED_HOSTS` to each name with a dot the engine is reached by, and `ORK_ADMIN_ALLOWED_HOSTS` to each one a scraper dials.

## See also

- [DEPLOY.md, "2. One deployment spans both binaries"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#2-one-deployment-spans-both-binaries): the shared deployment and build identity
- [DEPLOY.md, "3. Rolling a release forward"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#3-rolling-a-release-forward): each step, in full
- [DEPLOY.md, "4. Rolling back"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#4-rolling-back): rollback and the runs that stay on the newer release
- [UPGRADING.md, "Upgrading the deployment"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#upgrading-the-deployment): the upgrade rules
- [UPGRADING.md, "Breaking changes"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#breaking-changes): the changes that need action
- [UPGRADING.md, "Defaults that moved"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#defaults-that-moved): settings whose defaults changed
- [UPGRADING.md, "Rolling back"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#rolling-back): the floors and the preparation for each
- [CHANGELOG.md](https://github.com/orkstack/orkstack/blob/main/CHANGELOG.md): every release's changes
- [Roll out a release](/docs/operate/roll-out-a-release/): the rollout steps, with example output
