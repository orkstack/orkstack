# Retention

Set how long a finished run stays readable, then turn on the cleanup that removes its stored data. Retention counts from when a run finished, not when it was submitted.

## Example

```bash
orkctl admin retention set 72h                              # the most any namespace may keep a run
orkctl namespace update payments --run-retention 24h        # payments keeps its runs for less
```

Cleanup does not run until you turn it on. Set it in the engine's configuration:

```yaml
engine:
  cleanup:
    enabled: true
```

The same setting is `ORK_CLEANUP_ENABLED=true` in the environment.

## Two values

- **The deployment maximum** is set with `orkctl admin retention set`. No namespace may exceed it, and a namespace that sets nothing inherits it. A new deployment starts at the cluster's current retention, 72 hours on a fresh cluster.
- **A namespace's run retention** is set with `--run-retention`. It must not be above the maximum.

Lowering the maximum below a namespace's own value is refused, and the error names that namespace. Lower the namespace first.

## What cleanup does

With cleanup on, each pass retires finished runs that are older than their namespace's retention, or the maximum where none is set. Cleanup removes:

- the run's logs;
- its attempt records and snapshots, and what its tasks read about it;
- its completion commits.

A retired run's storage is reclaimed at the end of the pass if the cluster has finished deleting the execution, otherwise on a later pass.

The archived run record stays, so a retired run is still listed and readable. A pass that cannot read the retention settings deletes nothing.

A run whose execution has gone missing from the cluster before its retention passed is kept, not retired, and counted on `ork.cleanup.runs`. Turn cleanup off before restoring the cluster.

Without cleanup, every run is kept for the deployment maximum plus a margin (24 hours by default). `orkctl admin retention get` says `not enforced` in that case.

## Runs that did not archive themselves

A run normally archives itself as it ends. A run terminated from outside cannot, and neither can one whose ending object storage refused. The engine archives those from their history about an hour after they close, with cleanup on or off.

That needs object storage. A run is kept for the deployment maximum plus the margin, 96 hours after it closed by default. If object storage stays down for all of that time, the run is lost, and nothing can postpone that. Alert on `ork.archive.sweep.unconfirmed` above zero, and raise the margin if you must survive a longer outage. A larger margin helps only runs that close after you raise it.

## Lower the maximum safely

`orkctl admin retention set` states what the next cleanup pass will remove, and asks first. Read it before you confirm. A script passes `--yes`:

```bash
orkctl admin retention set 24h --yes
```

## Bucket lifecycle rules

Cleanup does not touch every prefix. Use bucket lifecycle rules for these, and only for the prefixes listed below:

| Prefix | What a rule shortens |
|---|---|
| `metadata/logs/` | Task output of finished runs |
| `metadata/attempts/` | Per-attempt records |
| `orkflows/` (on S3) or `objects/` (on the local backend) | Artifact bytes, when the artifact GC is off or cannot reclaim them. References stay, and `bytes_present` turns false. The Orkflow definitions under `metadata/orkflows/` are a different prefix, and must never expire. |
| `metadata/audit/` | The audit trail. No OrkStack setting shortens it. |
| `metadata/deliveries/` | Webhook delivery records |
| `metadata/memo/` | Cached-task memos. Keep the rule at least as long as `ORK_CACHE_MAX_TTL`. |

Never expire the definition, registry, settings, trigger or webhook prefixes, or the snapshot, run-context, commit, attested and run archive prefixes. Live reads depend on them.

A rule expires by age, whatever a run's retention says. Keep every expiry longer than the longest run, or a running run's inputs can disappear.

Add one bucket-wide rule to abort incomplete multipart uploads. A killed Orker leaves its parts in the bucket, and they stay billed. SeaweedFS removes them itself. On AWS S3, add this rule in the same document as any expiry rule, because the call replaces the whole rule set:

```json
{"Rules":[{"ID":"ork-abort-incomplete-multipart","Status":"Enabled",
  "Filter":{"Prefix":""},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]}
```

## Limits

- Cleanup deletes durable data. It is off by default for that reason.
- Artifact bytes are reclaimed by the artifact GC only with cleanup on and `engine.cleanup.artifact_gc` set to `delete`. It starts in `dry_run`, which deletes nothing. Otherwise a bucket lifecycle rule is the answer. The GC reclaims a retired run's bytes once the run has been retired for longer than `engine.cleanup.artifact_gc_grace` (1 hour by default) and no live or unarchived run still references them. On the local backend it reclaims nothing.
- Retention is enforced only with cleanup on. Enabling it later moves each run's retirement to the moment it crosses its own retention, which can be sooner.

## See also

- [DEPLOY.md, "Run retention: a deployment maximum, a value per namespace"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#run-retention-a-deployment-maximum-a-value-per-namespace): the two values, and the first boot
- [DEPLOY.md, "Retention cleanup and bucket lifecycle rules"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#retention-cleanup-and-bucket-lifecycle-rules): the cleanup worker, its fail-closed rules and the lifecycle recipes
- [STORAGE.md, "Reclaiming space"](https://github.com/orkstack/orkstack/blob/main/docs/STORAGE.md#reclaiming-space): what cleanup deletes, and what it keeps
- [LIMITATIONS.md, "Engine, cluster and gateway"](https://github.com/orkstack/orkstack/blob/main/docs/LIMITATIONS.md#engine-cluster-and-gateway): the retention limits
- [CLI.md, "orkctl admin retention set"](https://github.com/orkstack/orkstack/blob/main/docs/CLI.md#orkctl-admin-retention-set): flags and confirmation
- Settings: [Engine settings](/docs/configuration/engine/)
