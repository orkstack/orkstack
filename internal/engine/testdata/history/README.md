# Recorded run histories

Each `*.json` here is a real Temporal history of `RunWorkflow`, recorded once
against a real cluster by a **versioned** worker (every workflow task carries
`VERSIONING_BEHAVIOR_PINNED`) and then left to AGE: every later commit is
measured against a build older than itself. They are the repository's
old-history-meets-new-code guard (AGENTS.md §7.2), and `make test` holds the
tree to them in two halves per fixture:

- the **command half** — the SDK's `WorkflowReplayer` replays the history and
  rejects a reordered, added or deleted command;
- the **payload half** — the replayer never looks inside a payload, so a
  second test re-executes `RunWorkflow` from the fixture's own input, feeds
  back the recorded results, and compares what today's code puts into every
  activity call (and, where listed, every event and the finished run) with
  what the recorded build put there.
  The finished run is compared as current code returns it: a top-level run
  returns only its coordinates, status and timestamps (`compactRunResult`),
  so the recorded result — every task row included, from the builds that
  returned the whole run — is projected onto that shape first
  (`CompactRunResultForTest`). The projection is a strict subset of what was
  recorded, so no fixture is re-recorded for it.

`RunWorkflow` takes a fifth argument, the carry a run's earlier generation
hands the next when it continues as new. Every fixture's start, and every
child start it recorded, passes four, so the fifth decodes as nil and no
fixture enters the carried path; `TestCommittedFixtures_StartWithFourArgumentsAndNoCarry`
makes that a checked premise, and the command halves replay every fixture
against the five-parameter function.

Each fixture also has a **negative test**: a deliberately altered body or
stream that the guard must catch, so the fixture is known to see the kind of
change it exists for.

## Rules

- **Never hand-edit a fixture.** A fixture edited to agree with the code
  proves only that the code agrees with itself.
- Re-record a fixture only when what the engine commands or sends on that
  path genuinely changed — never to turn a red test green. The commit that
  re-records it says why.
- A new interpreter path is entered only by a definition that declares the
  feature, so the older fixtures keep replaying unchanged
  (`TestCommittedFixtures_DeclareNoJoin` checks this for `join:`). A new
  command path gets its own fixture, recorder, and command, payload and
  negative tests on this model.
- A missing fixture makes its tests skip, naming the command that records
  it; set the fixture's `ORK_REQUIRE_*` variable to make absence a failure.
- A fixture names no host. A real history stamps the recording machine into
  every SDK `identity` (`<pid>@<host>@`) and into the sticky task queue's name
  (`<host>:<uuid>`); neither is an input to either half of the guard, so a
  committed fixture carries them as `0@fixture@` and `fixture:<uuid>`, and
  nothing else about it changes. `TestFixtures_CarryNoHostIdentity` fails on
  a fixture that still names its host — a freshly recorded one — and
  `ORK_SCRUB_FIXTURES=1 go test ./internal/engine/ -run TestFixtures_CarryNoHostIdentity`
  scrubs it. This is the one mechanical rewrite a fixture may receive; it is
  not the hand-editing the first rule forbids, because it changes nothing the
  fixture says about the engine.

Recording, against `make infra-up` and only when asked:

```bash
ORK_RECORD_GOLDEN_HISTORY=1 ORK_REQUIRE_INFRA=1 \
  ORK_TEMPORAL_NAMESPACE=ork-<your-agent> \
  go test -tags=integration -p 1 -count=1 ./internal/engine/ \
  -run <recorder>
```

## Fixtures

### `run-succeeded-v1.json` — the base path

A successful six-task run. It also pins the `ExecuteTaskInput` wire
encoding: the activity argument is a top-level proto message, so Temporal's
converter records it as protojson (lowerCamel keys). This fixture is never
re-recorded; a change that would need it is a change to the activity
contract (`docs/OCI_ACTIVITY_CONTRACT.md` §2.1), not a refactor.

- command: `TestRunWorkflow_ReplaysCommittedV1History`
- payload: `TestGoldenHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
- negative: `TestCommittedHistory_CatchesAnEmitInsertedIntoTheStream`
- lean-path gate: `TestCommittedHistory_LeanEventPathWithoutItsGateIsCaught`
  replays it against the lean event path with its version check removed and
  must fail: this history predates `lean-event-path`, so it replays only
  because the gate sends it down the old path
- recorder: none any more. `TestIntegration_RecordGoldenRunHistory` now
  records `run-succeeded-v2.json`, because today's code records the
  `lean-event-path` marker

### `run-awaited-resolved-v1.json`, `run-awaited-timeout-v1.json` — awaits

The run `a → await b → c`, the first resolved through a Signal
(`TemporalStarter.SignalAwait`), the second left to time out. Pins the
deadline Timer, which starts before the `TASK_AWAITING` emit.

- command: `TestRunWorkflow_ReplaysCommittedAwaitedHistories`
- payload: `TestAwaitedHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
  (with the recorded resolution fed back)
- negative: `TestAwaitedHistory_CatchesAMovedTimer`
- recorder: `TestIntegration_RecordAwaitedRunHistories`
  (`await_integration_test.go`); `ORK_REQUIRE_AWAITED_FIXTURES`

### `run-sleeping-v1.json` — sleeps

The run `a → sleep b (2 s) → c`, left to wake. Pins the sleep's one Timer,
which starts before the `TASK_SLEEPING` emit, and its firing as the task's
success: no Signal, no activity, and no reference to `b` in `c`'s input.

- command: `TestRunWorkflow_ReplaysCommittedSleepingHistory`
- payload: `TestSleepingHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
- negative: `TestSleepingHistory_CatchesAMovedTimer`
- recorder: `TestIntegration_RecordSleepingRunHistory`
  (`sleep_integration_test.go`); `ORK_REQUIRE_SLEEPING_FIXTURES`

### `run-each-v1.json` — fan-out

`list → convert (each: over six parts, max_parallel: 2, item 3 retried once)
→ merge`. Pins the `CountEachItems` marker, item dispatch order, item events
without their own snapshot, and the `EachUpstream` reference.

- command: `TestRunWorkflow_ReplaysCommittedEachHistory`, which also checks
  the `ExecuteTask` schedule (task and item, in order) through an
  interceptor, because the replayer matches an activity by type and id, never
  by input
- payload: `TestEachHistory_ActivityPayloadsMatchWhatCurrentCodeSends`;
  `TestEachHistory_ReplayNeverRecountsTheArray` (the count comes from the
  marker, whatever a store would now answer)
- negative: `TestEachHistory_CatchesAReorderedDispatch`
- lean-path gate: `TestCommittedHistory_LeanEventPathWithoutItsGateIsCaught`,
  as for `run-succeeded-v1.json`
- recorder: none any more (`TestIntegration_RecordEachRunHistory` now records
  `run-each-v2.json`); `ORK_REQUIRE_EACH_FIXTURE`

### `run-composed-parent-v1.json`, `run-composed-child-v1.json` — composition

The `composed-release` fixture (`internal/dsl/testdata/orkflows/`) composing `release-block@0.1.0`,
recorded together. Pins `ExecuteChildWorkflow`, the `RenderComposedValues`
and `StoreComposedValues` markers, and the declared-outputs render.

- command: `TestRunWorkflow_ReplaysCommittedComposedHistories`
- payload: `TestComposedHistory_PayloadsMatchWhatCurrentCodeSends` — every
  `ExecuteTask` input and the child start (id, task queue, parent-close
  policy, memo, search attributes, input payloads)
- negative: `TestComposedHistory_CatchesAChildStartWithoutItsRender`
- recorder: `TestIntegration_RecordComposedRunHistory`
  (`compose_integration_test.go`); `ORK_REQUIRE_COMPOSED_FIXTURES`

Recording a chain's root run took no gate and no fixture of its own: it moves no
command, only what a child start carries (its plan, memo and search attribute),
and only for a plan that asks (`RunPlan.RecordRootRun`, `RootRunIndexed`), which
no recorded plan does.
`TestRootRun_ChangesNoCommand` replays the parent fixture with the ask turned on,
in memory, and the payload half above holds a recorded parent to the bytes it
sent.

### `run-cached-v1.json` — caching

The second run of `internal/dsl/testdata/orkflows/cached_pipeline.ork.yaml`: `featurize` a hit on
the first run's memo, `stamp` uncached, `train` a miss. Pins
`ExecuteTaskInput.cache`, `ExecuteTaskResult.cache` and the
`task succeeded (cached from run …)` event. A run with no cached task sends no
cache context, so `run-succeeded-v1.json` is unaffected.

- command: `TestRunWorkflow_ReplaysCommittedCachedHistory`
- payload: `TestCachedHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
  (every input, event and the finished run)
- negative: `TestCachedHistory_PayloadCheckCatchesADroppedCacheContext`
- recorder: `TestIntegration_RecordCachedRunHistory`
  (`cache_integration_test.go`); `ORK_REQUIRE_CACHED_FIXTURE`

### `run-cross-namespace-v1.json` — a shared child's owner

One run of `internal/dsl/testdata/orkflows/cached_pipeline.ork.yaml` whose
planned definition another namespace shared: it runs in `search` and names
`platform` in `definition_namespace`, as submit plans a child composed with
`uses: orkflow:platform/…` (docs/DSL.md "Sharing across namespaces"). Pins the
`cross-namespace` version marker, asked before the first snapshot; the
snapshot's `orkflow_namespace`; and `CacheContext.orkflow_namespace`, which
the Orker puts in the memo key. Only a planned definition that names an owner
asks the gate, so every other fixture replays without meeting it.

- command: `TestRunWorkflow_ReplaysCommittedCrossNamespaceHistory`
- payload: `TestCrossNamespaceHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
  (every input, event and the finished run)
- negative: `TestCrossNamespaceHistory_PayloadCheckCatchesAMissingOwner`
- recorder: `TestIntegration_RecordCrossNamespaceRunHistory`
  (`shared_integration_test.go`); `ORK_REQUIRE_CROSS_NAMESPACE_FIXTURE`

### `run-join-v1.json` — joins and failure handlers

`internal/dsl/testdata/orkflows/branch_and_recover.ork.yaml` with `route=full`, `fail_deploy=true`,
`smoke_seconds=120`: `full` and `verify` run, `canary` skipped, `deploy` fails
after two attempts, `smoke` stopped, `announce` never started, `rollback` and
`notify` run, `escalate` skipped. Pins a `none_failed` decision, a failure
handler dispatched after fail-fast with `ExecuteTaskInput.join` and a failed
need's artifact reference, the failing note (a `TASK_LOG` with no task id),
and `RUN_FAILED` after the handlers end.

- command: `TestRunWorkflow_ReplaysCommittedJoinHistory`, with the
  `ExecuteTask` schedule checked as for fan-out
- payload: `TestJoinHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
  (every input, event message and the finished run)
- negative: `TestJoinHistory_CatchesAHandlerOnTheRunContext` — handlers
  dispatched on the run context fail-fast cancels
- recorder: `TestIntegration_RecordJoinRunHistory`
  (`join_integration_test.go`); `ORK_REQUIRE_JOIN_FIXTURE`

### `run-succeeded-v2.json`, `run-each-v2.json` — the lean event path

The same two runs as `run-succeeded-v1.json` and `run-each-v1.json`, recorded
by a build that records the `lean-event-path` version marker
(`internal/engine/lean_events.go`). Each task's `TASK_STARTED` publishes with
the snapshot URI its `TASK_SCHEDULED` wrote, with no snapshot write of its own,
and the fan-out's item events without a snapshot are published without the
run waiting for each. This is a new command path, so it gets its own fixtures
rather than a re-recording of the v1 ones, which stay on `DefaultVersion`.

- command: `TestRunWorkflow_ReplaysCommittedLeanHistories`
- payload: `TestLeanHistory_TaskStartedCarriesItsScheduledURI` (the recorded
  marker, and every `TASK_STARTED` carrying its `TASK_SCHEDULED`'s URI); the
  v1 payload tests already re-execute both inputs on the lean path
- negative: `TestLeanHistory_CatchesASnapshotWrittenForTaskStarted`, a body
  that records the marker but writes `TASK_STARTED` its own snapshot again
- recorders: `TestIntegration_RecordGoldenRunHistory`
  (`golden_history_integration_test.go`) and
  `TestIntegration_RecordEachRunHistory` (`each_integration_test.go`);
  `ORK_REQUIRE_LEAN_FIXTURES`. Recorded once, against a real cluster, by the
  build that introduced `lean-event-path`; like the v1 fixtures they are meant
  to age, not to be refreshed.

### `run-history-limit-v1.json` — the history guard

A 30-item fan-out followed by a 40-task chain, under a plan whose history
limit is 600 events (`RunPlan.History`, the default reserve). The reserve the
pending chain keeps back brings the line forward, so the guard crosses inside
the fan-out's second dispatch batch, after a yield: the per-command count of a
workflow task decides the exact item. Pins the lazy `run-history-guard`
version marker at the crossing, the cancellation of the items in flight,
every never-started task `CANCELED`, and `RUN_FAILED` owned by no task, with
the workflow failure typed `RUN_HISTORY_LIMIT`. Every earlier fixture's plan
has no `history`, so none of them enters the guard
(`TestCommittedFixtures_DeclareNoNewPlanFields`).

- command: `TestRunWorkflow_ReplaysCommittedHistoryLimitHistory`. The replayer
  sets the history length and size from every recorded `WorkflowTaskStarted`,
  as live execution does, so this is the exact check of the crossing point
- payload: `TestHistoryLimitHistory_PayloadsMatchWhatCurrentCodeSends`. A test
  environment holds one static history length, so it checks the prefix
  (re-executed with the guard off, every input and event before the marker)
  and the terminal sentence's counts, not the crossing
- negatives: `TestHistoryLimitHistory_CatchesAGuardRemoved` (a body without the
  guard); `TestCommittedHistory_HistoryGuardWithoutItsGateIsCaught`
  (`run-succeeded-v2.json` handed a tiny limit replays clean behind the gate,
  and must fail with the version taken without asking)
- recorder: `TestIntegration_RecordHistoryLimitRunHistory`
  (`history_guard_integration_test.go`); `ORK_REQUIRE_HISTORY_LIMIT_FIXTURE`.
  Unlike the other recorders it never skips: without
  `ORK_RECORD_GOLDEN_HISTORY` it records the same run into the proof
  directory (`history-limit/recorded-history.json`) and replays that fresh
  history against current code, leaving this fixture untouched; with it, it
  also rewrites this file

### `run-history-guard-lookahead-v1.json` — the guard's lookahead at a dispatch

A 30-task chain, every dispatch carrying a 4 KiB input, under a plan whose
history limit is 480 KiB (no continuation, no cap — the history-limit
fixture's shape). A few tasks in, the run's history plus what its failure path
keeps back still fits, but would not once the next dispatch's command —
counted at the plan's 256 KiB values bound — is recorded: it pins the lazy
`run-history-guard-lookahead` marker (`history_guard_lookahead.go`), asked
only where the lookahead decides otherwise than the check without it, the
guard's own marker, and the terminal `RUN_FAILED` owned by the run, typed
`RUN_HISTORY_LIMIT`. A build before the lookahead dispatched the task and
checked only after, which could leave the failure path less room than it
keeps back; the cluster then terminated the run (continuation chaos C24).

- command: `TestRunWorkflow_ReplaysCommittedHistoryGuardLookaheadHistory`
- payload: `TestHistoryGuardLookaheadHistory_PayloadsMatchWhatCurrentCodeSends`
  (the prefix before the marker re-executed with the guard off: every input
  and event; and the recorded terminal event)
- negative: `TestHistoryGuardLookaheadHistory_CatchesTheLookaheadRemoved`
- recorder: `TestIntegration_RecordHistoryGuardLookaheadHistory`
  (`history_guard_lookahead_integration_test.go`);
  `ORK_REQUIRE_LOOKAHEAD_FIXTURE`. It never skips.

### `run-continued-g0-v1.json`, `run-continued-g1-v1.json` and `run-continued-g0-v1.objects/` — continuing as new

One run recorded across a switch (`internal/engine/continuation.go`), under a
plan whose continuation budget is 70 events against a 480-event history
limit, read back in 64-byte chunks. Its definition is `approve` (an await
with no needs, open from the start), `a → b`, `list → convert` (a fan-out
over six parts, `max_parallel: 2`) and `merge` (needs `convert` and
`approve`). Generation 0 crosses its budget after `list` has finished, while
the fan-out refills — so no idle point precedes the crossing — holds new
items at its hold line, waits for the two running ones, and switches with
`approve` still open; the resolution is sent after the switch, and
generation 1 never reaches its own budget.

- `run-continued-g0-v1.json` ends with `CONTINUED_AS_NEW`. It pins the lazy
  `continue-as-new` marker, the held refill, the `WriteEventSegment`,
  `WriteSwitchSnapshot` and `WriteCheckpoint` markers, the `UpsertMemo` after
  them, and the switch itself, its run-id argument empty.
- `run-continued-g1-v1.json` starts with the carry (the fifth argument). It
  pins the `ReadContinuationChunk` markers in their batches of
  `chunks_per_task`, with the yield timers between them, the await's deadline
  timer recreated with its remaining duration, the fan-out resumed at its
  next index, and the resolution and completion.
- `run-continued-g0-v1.objects/` holds the three objects generation 0 wrote —
  `segment.pb.gz`, `switch-snapshot.pb.gz`, `checkpoint.pb.gz` — read back
  from MinIO byte for byte by the recording, so the payload half checks the
  carry against the bytes it names.

- command: `TestRunWorkflow_ReplaysCommittedContinuedHistories`, replaying
  each generation as the execution of the run's own workflow id (a carried
  generation reads its run id from there)
- payload: `TestContinuedHistory_PayloadsMatchWhatCurrentCodeSends` —
  generation 0's prefix re-executed with the history length held at 0 (every
  input and event before the marker); generation 0's carry against the
  recorded history and the three objects; generation 1 fully re-executed from
  its recorded arguments with its recorded chunks fed back (every input and
  every event, and no continuation path taken)
- negatives: `TestContinuedHistory_CatchesASwitchWithoutItsGate` (every
  earlier fixture, against a body that switches at every idle point with the
  version check removed); `TestContinuedHistory_CatchesATamperedCheckpoint`
  (one altered chunk is never adopted: `RUN_STATE_CORRUPT`);
  `TestContinuedHistory_CatchesAnOffByOneSequence`;
  `TestContinuedHistory_CatchesAChangedPinnedBatchSize` (generation 1's plan
  rewritten with `chunks_per_task: 4` fails to replay: the pinned value, not a
  code constant, decides the batches)
- recorder: `TestIntegration_RecordContinuedRunHistories`
  (`continuation_integration_test.go`); `ORK_REQUIRE_CONTINUED_FIXTURES`.
  Like the history-limit recorder it never skips: without
  `ORK_RECORD_GOLDEN_HISTORY` it records into the proof directory and replays
  what it recorded, leaving these fixtures untouched. It tries a short list
  of (history limit, budget) pairs and keeps the first whose run lands the
  shape above; the values committed are the ones that landed.

### `run-in-flight-cap-v1.json` — the in-flight cap

A 24-item fan-out without `max_parallel`, under a plan whose in-flight cap is
16 (`RunPlan.InFlight`). Pins the lazy `run-in-flight-cap` marker, asked the
first time the cap holds, and every refill the cap held back. Recorded by
`TestIntegration_RecordContinuedRunHistories` beside the continued run.

- command: `TestRunWorkflow_ReplaysCommittedInFlightCapHistory`
- payload: `TestContinuedHistory_PayloadsMatchWhatCurrentCodeSends`
  ("in-flight cap": fully re-executed; the cap reads no history length)

### `run-task-publish-window-v1.json` and `run-task-publish-window-legacy-v1.json` — plain tasks' publishes detached

Forty plain tasks that start together and a task that needs them all, under a
plan whose in-flight limit pins the publish window (32) and a 16 KiB byte
budget, small enough that it, not the window, ends most workflow tasks. The
gated fixture is recorded by today's code: it carries the lazy
`task-publish-window` marker once (`task_publish.go`, asked at the first plain
task, before its `TASK_SCHEDULED`), and its workflow tasks schedule several
tasks' `TASK_SCHEDULED` and `TASK_STARTED` publishes without waiting for them,
never more than the window and never more task input than the budget. The
`legacy` fixture is recorded from the same plan with the gate switched off
(`DisableTaskPublishGateForTest`), which is the command sequence of every
build before the gate, a build that ignores the window: no marker, and every
publish awaited, one per workflow task. It must keep replaying through the
`DefaultVersion` branch.

- command: `TestRunWorkflow_ReplaysCommittedTaskPublishHistories` (both; it
  checks each fixture's shape, publishes and task bytes per workflow task)
- negative: `TestTaskPublishHistory_CatchesTheGateRemoved` (the gated
  fixture replayed with the gate skipped awaits each publish and fails)
- behaviour: `TestDispatchRamp_AWideStageReachesItsCapInAFewRoundTrips`,
  `TestDispatchRamp_APlanWithoutTheWindowAwaitsEveryPublish`,
  `TestDispatchRamp_ABudgetBelowOneTaskEndsAWorkflowTaskPerTask`,
  `TestTaskPublish_TheGateIsAskedOnceBeforeTheFirstTaskEvent`,
  `TestTaskPublish_ACarriedGenerationKeepsTheDecision`
- recorder: `TestIntegration_RecordTaskPublishWindowHistories`
  (`task_publish_integration_test.go`), with `recordE1Pair`; only
  `ORK_RECORD_GOLDEN_HISTORY=1` writes the fixtures.

### `run-emit-past-cancel-v1.json` and `run-emit-past-cancel-legacy-v1.json` — an outcome written past the cancel

A task and one that needs it (`cancelBesideDocument`), recorded on a real
cluster with the task's completion and the operator's cancel delivered to one
workflow task: the recorder holds the task at its gate, stops the run's
worker, releases the task, waits for its completion to reach history,
requests the cancel and starts a second worker — continuation chaos C4's
race, made deterministic. The gated fixture carries the lazy
`emit-past-cancel` marker (`emit_past_cancel.go`, asked at the run's first
event); the task's `TASK_SUCCEEDED` is written on a context the cancel does
not reach and published, and the run ends `RUN_CANCELED` with its stream
contiguous. The `legacy` fixture is the same race with the gate switched off
(`DisableEmitPastCancelGateForTest`), the command sequence of every build
before it: the success's snapshot write is canceled with the run, its number
is never published and the stream has a hole. It must keep replaying through
the `DefaultVersion` branch.

- command: `TestRunWorkflow_ReplaysCommittedEmitPastCancelHistories` (both; it
  checks that each recorded the race and the shape its path leaves)
- negative: `TestEmitPastCancelHistory_CatchesTheGateRemoved` (the gated
  fixture replayed with the gate skipped writes the success on the canceled
  context, loses it, and fails)
- behaviour: `TestEmitPastCancel_ACompletionBesideTheCancelIsPublished`,
  `TestEmitPastCancel_BeforeTheChangeTheCompletionIsLost`,
  `TestEmitPastCancel_ACanceledDispatchIsNeverAnnounced`
- recorder: `TestIntegration_RecordEmitPastCancelHistories`
  (`emit_past_cancel_integration_test.go`); only
  `ORK_RECORD_GOLDEN_HISTORY=1` writes the fixtures.

The run ends at its first idle point, where the task's completion and the
cancel arrive together, so nothing in it can switch: the two switch tests pass
both by (`isCanceledAtItsFirstIdlePointHistory`), as they do the refused-route
histories, and the plan-without-budget test still covers them.

### `run-cancel-before-dispatch-v1.json` — a cancel seen at a dispatch

A twelve-task chain under the plan of the continuation chaos suite's C4
(a 120-event budget against a 1,000-event limit). Its first switch's
checkpoint write was held while the operator's cancel was recorded, so the
server refused the continue-as-new (`UNHANDLED_COMMAND`); the retried
workflow task saw the cancel where the run would have dispatched its next
task. It pins the lazy `cancel-before-dispatch` marker (`cancel.go`), asked
only when the run's context is already canceled at a dispatch point, and the
canceled ending that follows it: no task dispatched, every remaining task
`CANCELED` before it started, and the run's own `RUN_CANCELED`, the stream
contiguous. A build before the check dispatched the task instead, its emit on
the canceled context burned a sequence number, and the run ended owned by the
task.

- command: `TestRunWorkflow_ReplaysCommittedCancelBeforeDispatchHistory`
- payload: `TestCancelBeforeDispatchHistory_PayloadsMatchWhatCurrentCodeSends`
  — re-executed from its own arguments with its recorded results, switching
  where the recorded run did and canceled during that switch's checkpoint
  write: every input and every event equals the recorded one
- negative: `TestCancelBeforeDispatchHistory_CatchesTheCheckRemoved` (replayed
  with the check skipped, the dispatch it never made fails the replay)
- recorder: `TestIntegration_RecordCancelBeforeDispatchHistory`
  (`cancel_before_dispatch_integration_test.go`); `ORK_REQUIRE_CANCEL_FIXTURE`.
  It never skips: without `ORK_RECORD_GOLDEN_HISTORY` it records into the
  proof directory and replays what it recorded.

Like the continued-run fixtures it was recorded with the writer's plan fields, so the
premise and negative tests about the histories that predate the writer pass
it by (`recordedWithTheWriter`).

Every fixture recorded before the history guard carries no `history`,
`continuation` or `in_flight` in its plan, so none of them enters the writer,
a hold or the cap (`TestCommittedFixtures_DeclareNoNewPlanFields`).

### `run-definition-ref-v1.json` and `run-definition-ref-v1.objects/` — a definition passed by reference

Generation 0 of a five-task fan-in whose definition travels by reference
(`docs/DEPLOY.md` §1, `engine.definition_by_reference`): the start carries the
stub — name, version, namespace and digest, no tasks — and the plan names the
definition object (`RunPlan.Definition`, no URI). Its plan pins 1 KiB chunks,
two per workflow task, so the history holds the lazy
`definition-by-reference` marker as its first command, then the definition's
six `ReadContinuationChunk` markers in three batches with a 1 ms yield timer
between them (`definition_ref.go`, `loadDefinition`), and only then
`RUN_CREATED` and the run's own tasks. A build before the gate ignores the
plan field, finds a stub with no tasks and ends the run `INVALID_ORKFLOW`; a
history it recorded carries no marker and replays that branch.

`run-definition-ref-v1.objects/definition.pb.gz` is the definition object
the recording wrote and read back from MinIO, byte for byte: gzip members of
`Orkflow`, part 0 the definition with its tasks cleared, then task-only
parts. Its bytes are exactly the recorded chunks, concatenated.

- command: `TestRunWorkflow_ReplaysCommittedDefinitionRefHistory`
- payload: `TestDefinitionRefHistory_PayloadsMatchWhatCurrentCodeSends` — the
  object checked against the recorded chunks, the plan's reference and the
  stub, then the run re-executed from its own arguments with the recorded
  chunks and results fed back: every input and every event equals the
  recorded one
- negative: `TestDefinitionRefHistory_CatchesAChangedPinnedChunkSize` (the
  plan's `chunk_bytes` doubled, the reads it issues no longer match)
- recorder: `TestIntegration_RecordDefinitionRefHistory`
  (`definition_ref_integration_test.go`). It never skips: without
  `ORK_RECORD_GOLDEN_HISTORY` it records into the proof directory and replays
  what it recorded.

It was recorded with the writer's plan fields, so the premise and negative
tests about the histories that predate the writer pass it by
(`recordedWithTheWriter`).

### `run-snapshot-overlay-v1.json` and `run-snapshot-overlay-v1.objects/` — snapshot overlays

One run of a chain of plain tasks around a fan-out of 24 items, one at a
time (`prep` → `convert` → `a` → `merge`, 44 declared rows), whose plan
carries a snapshot-overlay policy (`docs/DEPLOY.md` §1,
`engine.snapshot_overlays`) with a floor of 16 rows, a chain of at most 6
overlays and at most 256 changed rows. The history holds the lazy
`snapshot-overlay` marker at the run's first snapshot, then a
`WriteSnapshotOrOverlay` marker for every non-terminal snapshot from both
write sites — an event's own (`emitWithSnapshot`) and the fan-out's fresh item
snapshots (`emitItem`) — each recording what it wrote (`SnapshotWritten`):
full `{seq}.pb` snapshots and, between them, overlays, ten for item-fresh
events and twelve for emits. The terminal `RUN_SUCCEEDED` snapshot is a
`WriteSnapshot` marker; with it the run wrote five full snapshots. A build before the gate writes every snapshot
through `WriteSnapshot`; a history it recorded carries no marker and replays
that branch. The run is sequential so that every event lands at the same
sequence when the payload half re-executes it.

`run-snapshot-overlay-v1.objects/` holds every full snapshot and overlay the
recording wrote, read back from MinIO byte for byte, each named by its key's
leaf (`{seq}.pb`, `{seq}.ovl`).

- command: `TestRunWorkflow_ReplaysCommittedSnapshotOverlayHistory`; and
  `TestSnapshotOverlay_DiffRunsInTheLocalActivityOnly` and
  `TestSnapshotOverlay_ItemFreshEmitReplays` — the replay runs no diff, and
  the base the workflow follows is exactly what the recorded results make
  it, item-fresh writes included
- payload: `TestSnapshotOverlayHistory_PayloadsMatchWhatCurrentCodeSends` —
  the run re-executed from its own arguments with its recorded results and
  snapshot writes fed back: every input and every event equals the recorded
  one, every overlay write is handed the recorded base and the plan's policy,
  and every companion object, read as a reader reads it (an overlay through
  its recorded base), is the run current code hands that write, times aside
- negative: `TestSnapshotOverlayHistory_CatchesAChangedPinnedMinRows` (the
  plan's `min_rows` raised over the run's rows: the snapshot activity no
  longer matches, `TMPRL1100`)
- recorder: `TestIntegration_RecordSnapshotOverlayHistory`
  (`snapshot_overlay_integration_test.go`). It never skips: without
  `ORK_RECORD_GOLDEN_HISTORY` it records into the proof directory, checks
  every overlay reads back, and replays what it recorded.

It was recorded with the writer's plan fields, so the premise and negative
tests about the histories that predate the writer pass it by
(`recordedWithTheWriter`).

### `run-refused-route-{plain,pinned,handler}-v1.json` and `run-refused-route-legacy-*-v1.json` — a task whose pool the plan cannot route

A hand-wired plan with no route for a task's pool (`INVALID_POOL`), reached
three ways: a plain dispatch, a pin's opening, and a definition with an
`any_failed` handler. The gated fixtures are recorded by today's code: they
carry the lazy `refused-route-task-failed` marker (`refuseRoute`,
`workflow.go`) and the `TASK_FAILED` event the refused task now emits. The
`legacy` fixtures are recorded with the gate switched off
(`DisableRefusedRouteGateForTest`), which is the command sequence of every
build before it, and must keep replaying through the `DefaultVersion` branch.

- command: `TestRunWorkflow_ReplaysCommittedRefusedRouteHistories`
- negative: `TestRefusedRouteHistories_CatchTheGateRemoved` (plain and pinned;
  with a handler the old path already emitted the same commands, only the
  marker differs)
- behaviour: `TestRunWorkflow_ARefusedRouteIsRecordedOnceInTheRowAndTheStream`
- recorder: `TestIntegration_RecordRefusedRouteHistories`
  (`refused_route_integration_test.go`). It never skips. The fixtures are
  committed, so the replay tests above fail, never skip, when one is missing;
  only this recorder is opt-in (`ORK_RECORD_GOLDEN_HISTORY=1` writes them).

### `run-created-first-v1.json`, `run-created-first-gap-v1.json` and `run-created-first-legacy-v1.json` — an ending before start whose `RUN_CREATED` write failed

Generation 0 of a three-task chain whose definition travels by reference and
whose stub names another version than the object: the load ends
`RUN_DEFINITION_CORRUPT` through `endBeforeStart` (`definition_ref.go`), and
the replica's store refuses `RUN_CREATED`'s write, every attempt of its local
activity. The gated fixture is recorded by today's code with the first write
refused: it carries the lazy `run-created-first` marker (`emitRunCreatedFirst`,
asked where the write first fails), `RUN_CREATED` written again under sequence
1, and then `RUN_FAILED` at 2. The `gap` fixture is recorded by today's code
with both writes refused: the marker, two failed writes, then `RUN_FAILED` at
2, so the reader names 1 as never published, and archives the run with it as a
gap (`noteSkipped`).
The `legacy` fixture is recorded with the gate switched off
(`DisableRunCreatedFirstGateForTest`), which is the command sequence of every
build before it: no marker, and `RUN_FAILED` written at 2 right after the
failed write. It must keep replaying through the `DefaultVersion` branch.
Beside each, its `.objects/` directory holds that run's definition object
(`definition.pb.gz`, byte for byte as stored), the definition its stub names.

- command: `TestRunWorkflow_ReplaysCommittedRunCreatedFirstHistories`
- negative: `TestRunCreatedFirstHistories_CatchTheGateRemoved` (each gated
  fixture replayed with the gate skipped fails as nondeterministic)
- reader: `TestTemporalRunReader_AnEndingBeforeStartIsServedAndArchivedWithItsGap`
  (what each history serves to a live read from 0 and from 1 and to the
  archive — the gap and legacy histories fail a read from 0 naming 1 as never
  published — and the same with the terminal publish, or every publish,
  removed)
- behaviour: `TestRunWorkflow_AnEndingBeforeStartWritesRunCreatedAgainBeforeItsEnd`,
  `TestRunWorkflow_TheRunCreatedFirstGateIsAskedOnlyWhereItsWriteFails`,
  `TestRunWorkflow_AGateOffEndingBeforeStartKeepsTheLegacyWrites`, and on the
  cluster `TestIntegration_DefinitionChaosC36_StoreStillCutAtTheEnding` and
  `TestIntegration_ARefusedRunCreatedReadsBackTheDefinitionCode`
- recorder: `TestIntegration_RecordRunCreatedFirstHistories`
  (`run_created_first_integration_test.go`). It never skips. The fixtures are
  committed, so the replay tests above fail, never skip, when one is missing;
  only this recorder is opt-in (`ORK_RECORD_GOLDEN_HISTORY=1` writes them).

### `run-fairness-keys-v1.json` and `run-fairness-keys-legacy-v1.json` — task activities scheduled with the plan's fairness key

`linearDocument` run to completion under a plan that carries a fairness
selection (`fairness: {key: fixture, weight: 2}`). The gated fixture is
recorded by today's code: it carries the lazy `fairness-keys` marker once
(`priorityFor`, `fairness.go`, asked where the first task activity is
scheduled), and every ExecuteTask was scheduled with fairness key `fixture`
and weight 2. The `legacy` fixture is recorded from the same plan with the
gate switched off (`DisableFairnessKeysGateForTest`), which is the command
sequence of every build before the gate: no marker, and no priority on any
task, whatever the plan says. It must keep replaying through the
`DefaultVersion` branch.

Temporal's replayer compares no priority, so the replay tests replay with an
interceptor and compare the priority current code sends on replay with the
one the history recorded, and the version it is answered with the recorded
marker.

- command: `TestRunWorkflow_ReplaysCommittedFairnessKeysHistories`
- negative: `TestFairnessKeysHistories_CatchTheGateRemoved` (the gated
  fixture replayed with the gate skipped sends no priority where it recorded
  one)
- behaviour: `TestRunWorkflow_SchedulesEveryTaskWithThePlansFairness`,
  `TestRunWorkflow_APlanWithoutFairnessAsksNothingAndSetsNoPriority`,
  `TestRunWorkflow_AGateOffRunSetsNoPriority`
- recorder: `TestIntegration_RecordFairnessKeysHistories`
  (`fairness_keys_integration_test.go`). It never skips. The fixtures are
  committed, so the replay tests above fail, never skip, when one is missing;
  only this recorder is opt-in (`ORK_RECORD_GOLDEN_HISTORY=1` writes them).

### `run-pin-creation-timeout-v1.json` and `run-pin-creation-timeout-legacy-v1.json` — a pin opened under a plan's creation timeout

An Orkflow that opens two pins, one after the other with an unpinned task
between them (`twoPinsDocument`), run to completion under a plan that carries
`pin_creation_timeout_seconds: 30`. The gated fixture is recorded by today's
code: it carries the lazy `pin-creation-timeout` marker once
(`pinCreationTimeoutFor`, `workflow.go`, asked where the first pin opens), and
both pins' session creation activities were scheduled with a 30 second
`ScheduleToStartTimeout`, the plan's number. The `legacy` fixture is recorded
from the same plan with the gate switched off
(`DisablePinCreationTimeoutGateForTest`), which is the command sequence of
every build before the gate: no marker, and both creation activities scheduled
with the five minutes those builds hardcoded, whatever the plan says. It must
keep replaying through the `DefaultVersion` branch. The unpinned task between
the pins gives the run a moment with nothing in flight, so the continuation
tests that switch every fixture at each idle point carry its decision across
a generation.

Temporal's replayer compares no timeout, so the replay tests replay with an
interceptor and compare the `ScheduleToStartTimeout` current code sends on
replay with the one the history recorded, and the version it is answered with
the recorded marker.

- command: `TestRunWorkflow_ReplaysCommittedPinCreationTimeoutHistories`
- negative: `TestPinCreationTimeoutHistories_CatchTheGateRemoved` (the gated
  fixture replayed with the gate skipped is sent five minutes where it
  recorded thirty seconds)
- behaviour: `TestRunWorkflow_APinWaitsForThePlansCreationTimeout`,
  `TestRunWorkflow_AGateOffPinKeepsTheLegacyFiveMinutes`,
  `TestRunWorkflow_TheCreationTimeoutGateIsAskedOnlyWhereAPinOpens`
- recorder: `TestIntegration_RecordPinCreationTimeoutHistories`
  (`pin_creation_timeout_integration_test.go`). It never skips. The fixtures
  are committed, so the replay tests above fail, never skip, when one is
  missing; only this recorder is opt-in (`ORK_RECORD_GOLDEN_HISTORY=1` writes
  them).

### `run-fairness-pin-creation-v1.json` and `run-fairness-pin-creation-legacy-v1.json` — a pin's creation request scheduled with the plan's fairness key

`twoPinsDocument` run to completion under a plan that carries a fairness
selection with its pin requests marked
(`fairness: {key: fixture, weight: 2, pin_requests: true}`). The gated fixture is
recorded by today's code: it carries the lazy `fairness-pin-creation` marker
once (`pinCreationPriorityFor`, `fairness.go`, asked where the first pin
opens), and both pins' creation requests were scheduled with fairness key
`fixture` and weight 2. The SDK builds that request's options itself, so the
priority reaches it through the run worker's interceptor
(`RunWorkerInterceptors`), which the recording's run worker has as `cmd/ork`'s
does. The `legacy` fixture is recorded from the same plan with the gate
switched off (`DisableFairnessPinCreationGateForTest`), which is the command
sequence of every build before the gate: no marker, and no priority on either
creation request, whatever the plan says. It must keep replaying through the
`DefaultVersion` branch. In both, every task carries the plan's key, which
`fairness-keys` decides; its marker is in both.

- command: `TestRunWorkflow_ReplaysCommittedFairnessPinCreationHistories`
  (the replayer compares no priority, so the test compares the recorded
  creation priority with what current code sends on replay, through the run
  worker's interceptor)
- negatives: `TestFairnessPinCreationHistories_CatchTheGateRemoved` (the gated
  fixture replayed with the gate skipped sends no priority where it recorded
  one); `TestFairnessPinCreationHistories_CatchTheInterceptorMissing` (replayed
  by a worker without the run worker's interceptor, the request is sent
  unkeyed, which the comparison refuses)
- behaviour: `TestRunWorkflow_APinsCreationRequestCarriesThePlansFairness`,
  `TestRunWorkflow_AGateOffPinCreationCarriesNoFairness`,
  `TestRunWorkflow_APlanWithoutFairnessKeysNoPinCreation`,
  `TestRunWorkflow_ACarriedGenerationKeepsThePlansFairness`
- recorder: `TestIntegration_RecordFairnessPinCreationHistories`
  (`e1_gates_integration_test.go`). It never skips. The fixtures are
  committed, so the replay tests above fail, never skip, when one is missing;
  only this recorder is opt-in (`ORK_RECORD_GOLDEN_HISTORY=1` writes them).

### `run-retry-max-interval-v1.json` and `run-retry-max-interval-legacy-v1.json` — a retry spaced by the plan's maximum interval

`prepare → fetch → report`, where `fetch` retries (`retry: {maximum_attempts:
3}`) with no maximum interval of its own, run to completion under a plan that
carries `retry_max_interval_seconds: 60`. The gated fixture is recorded by
today's code: it carries the lazy `retry-max-interval` marker once
(`retryPolicyFor`, `retry_spacing.go`, asked where the first task whose
`retry:` sets no maximum, or whose coefficient is a NaN, is scheduled), and `fetch` was scheduled with a
60 second maximum interval, the plan's number. The `legacy` fixture is
recorded from the same plan with the gate switched off
(`DisableRetryMaxIntervalGateForTest`), which is the command sequence of every
build before the gate: no marker, and the 100 seconds those builds hardcoded,
whatever the plan says. It must keep replaying through the `DefaultVersion`
branch.

- command: `TestRunWorkflow_ReplaysCommittedRetryMaxIntervalHistories` (the
  replayer compares no retry policy, so the test compares the recorded maximum
  interval with what current code sends on replay)
- negative: `TestRetryMaxIntervalHistories_CatchTheGateRemoved` (the gated
  fixture replayed with the gate skipped is sent 100 seconds where it recorded
  60)
- behaviour: `TestRunWorkflow_AnUnsetMaximumIntervalWaitsThePlansNumber`,
  `TestRunWorkflow_ALegacyRunKeepsTheLegacyMaximumInterval` (a gate off and
  a plan without the retry number both keep 100 seconds),
  `TestRunWorkflow_ACarriedGenerationKeepsTheRetryDecision`
- recorder: `TestIntegration_RecordRetryMaxIntervalHistories`
  (`e1_gates_integration_test.go`), as above.

### `run-retry-long-initial-v1.json` and `run-retry-long-initial-legacy-v1.json` — a retry whose first wait is above the maximum it would get

The same chain, where `fetch` retries (`retry: {maximum_attempts: 3,
initial_interval_seconds: 120}`) with no maximum interval of its own, run to
completion under a plan that carries `retry_max_interval_seconds: 60`. The
cluster refuses a maximum below the initial interval by failing the workflow
task over and over, so `retryPolicyFor` raises an unset maximum to the initial
interval on both branches (`unsetRetryMaxInterval`). The gated fixture is
recorded by today's code: the `retry-max-interval` marker once, and `fetch`
scheduled with a 120 second maximum, not the plan's 60. The `legacy` fixture
is recorded from the same plan with the gate off: no marker, and 120 seconds,
not the legacy 100. No build before the raise recorded such a run: it sent the
refused policy and never got past `prepare`.

- command: `TestRunWorkflow_ReplaysCommittedRetryLongInitialHistories` (it
  compares the recorded maximum interval with what current code sends on
  replay, so a change that dropped the raise sends 60 or 100 seconds and
  fails it)
- behaviour: `TestRunWorkflow_ALegacyRunKeepsTheLegacyMaximumInterval` (its
  120-second initial interval row),
  `TestIntegration_ARetryWithALongInitialIntervalIsScheduled`
- recorder: `TestIntegration_RecordRetryLongInitialHistories`
  (`e1_gates_integration_test.go`), as above.

`TestSDKPremise_TheReplayerComparesNoPriorityAndNoRetryPolicy` is the premise of
both pairs: `run-pin-creation-timeout-legacy-v1.json`, recorded with no
priority on any activity, replays clean against code that sends every task and
creation request with a fairness key and another retry policy, and a renamed
activity type does not. The SDK matches a scheduled activity by id and type
only, so a value such as a priority or a retry policy is kept on a recorded
run by its version gate, never by the replayer.

### `run-ordered-cancel-v1.json` — one cancel reaching two open awaits

`prepare`, then two awaits that need it (`approve`, `sign-off`), then
`release`, which needs both (`orderedCancelDocument`). The operator cancels
the run once `prepare` has succeeded and both awaits are open, with nothing
else in flight. The one cancel reaches `runCtx`, whose children are the two
awaits' deadline contexts (`openAwait`, `await.go`), so the Temporal Go SDK
1.50 records its flag 9 (`SDKFlagOrderedChildCancel`) in that workflow task's
completion and cancels the two timers in the order they were created. It pins
the flag, the two `TimerCanceled` events in the order their timers started,
and the canceled ending: `release` never started and `RUN_CANCELED`. An
engine on an SDK that does not know the flag fails every workflow task of
such a history (`unknown SDK flag: 9`; `docs/DEPLOY.md` §4, "Rolling back"),
and one that cancels a context's children in another order fails its replay.

- command: `TestRunWorkflow_ReplaysCommittedOrderedCancelHistory`, which first
  checks that the history records the flag at the cancel, and that the
  cancel's commands end both timers in the order they started
- negative: `TestOrderedCancelHistory_CatchesTheCancelsReordered` (a copy with
  the two timer cancels swapped is refused by the replayer, `TMPRL1100`)
- recorder: `TestIntegration_RecordOrderedCancelHistory`
  (`ordered_cancel_integration_test.go`). It never skips. The fixture is
  committed, so the replay tests above fail, never skip, when it is missing;
  only this recorder is opt-in (`ORK_RECORD_GOLDEN_HISTORY=1` writes it).

### `run-keyed-v1.json` — a run started under an idempotency key

A two-task run whose plan carries `IdempotencyFingerprint`, the field a retry
under the key reads from the run's first start to tell the key's own run from
a workflow something else started under its id. Workflow code never reads
it, so it enters no command path and needs no gate; this fixture holds that.

- command: `TestRunWorkflow_ReplaysCommittedKeyedHistory`
- payload: `TestKeyedHistory_ActivityPayloadsMatchWhatCurrentCodeSends`
- shape: `TestKeyedHistory_StartCarriesTheFingerprint`, and
  `TestFirstStart_ReadsTheKeyedFixture` reads its fingerprint the way a
  retry does
- recorder: `TestIntegration_RecordKeyedRunHistory`

### `run-timeout-*-v1.json` — the run timeout

Six runs of definitions declaring a run timeout (`timeout_seconds`, E107), one
command path each, recorded together from `runTimeoutFixtures`
(`replay_run_timeout_test.go`): `fires-mid-task` (the deadline stops a
running task and its dependent never starts), `hard-end` (a failure handler
outlives the grace and is stopped at the hard end), `already-failing` (a run
failing before the deadline keeps its cause; its handler stops at the hard
end), `finished-before-deadline` (the deadline's timer is abandoned),
`operator-cancel` (the cancel settles the timer and wins), and
`definition-unsupported` (a plan without `RunTimeout` ends the run
`RUN_DEFINITION_UNSUPPORTED` before any timer). The path is definition-gated:
no older fixture declares `timeout_seconds`, so none enters it.

- command: `TestRunWorkflow_ReplaysCommittedRunTimeoutHistories`, which also
  checks each start's timeout and plan and how each execution closed
- negative: `TestRunTimeoutHistories_CatchAMovedTimer` (a copy with the
  deadline timer's id rewritten is refused by the replayer)
- payload: none. The timed-out runs end on the cluster's clock and on
  cancellations a re-execution cannot feed back; the command half and the
  workflow tests in `runtimeout_internal_test.go` hold their rows
- recorder: `TestIntegration_RecordRunTimeoutHistories`
  (`run_timeout_integration_test.go`). It never skips: without
  `ORK_RECORD_GOLDEN_HISTORY` it records into the proof directory and
  requires each recording to replay, leaving the fixtures untouched. The
  fixtures are committed, so the replay tests fail, never skip, when one is
  missing

### `run-timeout-continued-*-v1.json` — the run timeout across a carry and a hold

Three runs of definitions declaring a run timeout, recorded under the
continuation stack's plan (a budget, a history limit, the in-flight limit),
each from a real run by `TestIntegration_RecordRunTimeoutContinuedHistories`
(`run_timeout_continued_integration_test.go`):

- `carried-g0`, `carried-g1`: a chain that crosses its 100-event budget and
  switches between two tasks. Generation 0 arms the deadline's timer;
  generation 1 adopts the deadline from its saved state, arms a timer for
  what remains of it, and times out in `slow`.
- `past-deadline-g0`, `past-deadline-g1`: the same chain, with every chunk
  read of generation 1's saved state slowed to 4 s, one chunk per workflow
  task, so the deadline passes during the restore. Generation 1's arm site
  issues no timer and its first pass takes the timeout: no task is dispatched.
- `hold`: `slow` beside a 20-task chain under a 700-event history limit. The
  run crosses its budget with `slow` running, so it never reaches an idle
  point, holds new dispatch at its hold line, and times out while held.

- command: `TestRunWorkflow_ReplaysCommittedContinuedRunTimeoutHistories`,
  each generation replayed as its run's own workflow id
- negative: `TestContinuedRunTimeoutHistories_CatchTheTimeoutRemoved` (each
  generation, its start's definition rewritten to declare no run timeout, is
  refused by the replayer)
- payload: none, as for the six fixtures above
- recorder: `TestIntegration_RecordRunTimeoutContinuedHistories`. Like the
  one above it never skips, records into the proof directory by default, and
  fails unless every shape lands and replays; the fixtures are committed, so
  the replay tests fail, never skip, when one is missing

### `pause-continued-carried-*-v1.json`, `-v2.json` — a pause across a carry

One run paused while it carries on, recorded under the continuation stack's
plan with a pause plan, by `TestIntegration_RecordPauseContinuedHistories`
(`pause_continued_integration_test.go`):

- `g0`: thirty quick tasks beside `slow` (six seconds) cross the 60-event
  budget while `slow` runs; the run is paused before `slow` ends, so the
  switch, held for it, asks the `pause-carry` gate and carries the pause
  (`RunContinuation` 12–15) with its one-hour timer started.
- `g1`: the next generation restores the pause, PAUSED, and arms its timer
  for what remains of it; it starts nothing until the unpause, then runs
  `final` and succeeds.

- command: `TestRunWorkflow_ReplaysCommittedPauseCarryHistories`, each
  generation replayed as its run's own workflow id
- negative: `TestPauseCarryHistories_CatchThePauseRemoved` (generation 0's
  pause plan, and generation 1's carried pause, removed: each is refused) and
  `TestPauseCarryHistories_CatchAMovedTimer` (the pause's timer renamed in
  each generation: refused)
- payload: none
- recorder: `TestIntegration_RecordPauseContinuedHistories`. It never skips,
  records into the proof directory by default, and fails unless the switch
  carries the pause and generation 1 dispatches `final` only after its
  unpause

`v1` was recorded unpaced, with the pause sent after a fixed sleep, so a new
recording's shape varied with the host. The recorder now runs on the paced
stack, its pause sent by `q30` before it completes and its unpause once the
restored generation is idle, and writes `pause-continued-carried-*-v2.json`
(`g0` 850 events, `g1` 52; three repeats and the recording identical). `v1`
stays and still replays; the command and negative tests run over both.

### `pause-indexed-continued-*-v1.json` — the paused index across a carry

The pause carry's run with an Indexed pause plan, recorded paced by
`TestIntegration_RecordPauseIndexedHistories`
(`pause_continued_integration_test.go`), after the proof cluster registered
`OrkflowRunPaused` (`task.EnsureRunPausedSearchAttribute`):

- `g0`: the pause writes the paused attribute and the pause memo once.
- `g1`: the generation, restored paused, writes them again at its first pass,
  then removes them at the unpause (two attribute writes).

- command and negative: `TestRunWorkflow_ReplaysCommittedPauseIndexedHistories`
  (each generation replays; with `Indexed` removed from its plan, each is
  refused)
- payload: none
- recorder: `TestIntegration_RecordPauseIndexedHistories` (`g0` 852 events,
  `g1` 56; three repeats and the recording identical). It never skips, and
  fails unless the switch carries the pause and the attribute writes are one
  in `g0` and two in `g1`

### `pause-deferred-g{0,1}-v1.json` — a pause request carried into the next history

The pause carry's run under a plan whose history limit is 2,000 events and
whose apply reserve is 1,700, recorded paced by
`TestIntegration_RecordPauseDeferredHistories`
(`pause_pr2_integration_test.go`), with `MaxDeferredRequests` pinned:

- `g0`: q30 asks for the pause past the reserve; the run records no
  `RUN_PAUSED`, starts nothing more, and carries the request in its switch
  (`deferred_pause_requests`, behind the `pause-deferred` marker).
- `g1`: the generation applies the carried request before anything else,
  starts nothing until the unpause, then runs final alone.

- command and negative: `TestRunWorkflow_ReplaysCommittedPausePR2Histories`
  (each generation replays; with `MaxDeferredRequests` cleared from its plan,
  each is refused)
- payload: none
- recorder: `TestIntegration_RecordPauseDeferredHistories` (`g0` 844 events,
  `g1` 61; three repeats and the recording identical). It never skips, and
  fails unless the carry holds the request and `g1` dispatches final alone

### `pause-cascade-{parent,child}-v1.json` — a pause passed to a child run

A parent whose composed task's child asks for the parent's pause, recorded by
`TestIntegration_RecordPauseCascadeHistories`
(`pause_pr2_integration_test.go`), with `Cascades` pinned:

- `parent`: the pause, behind the `pause-cascade` marker, is sent on to the
  running child, and the unpause after it (two signals to the child).
- `child`: the child, paused by its parent, starts nothing until its parent's
  unpause reaches it; both succeed.

- command and negative: `TestRunWorkflow_ReplaysCommittedPausePR2Histories`
  (the parent replays, and is refused with `Cascades` cleared; the child
  replays as recorded, its commands PR1's inherited pause)
- payload: none
- recorder: `TestIntegration_RecordPauseCascadeHistories` (`parent` 147
  events, `child` 106; three repeats and the recording identical). It never
  skips, and fails unless the parent records the marker and two signals

### `pause-pin-clock-v1.json` — a pin's working timeout stopped by a pause

A pinned run of two members, recorded on the chaos stack by
`TestIntegration_RecordPausePinHistory` (`pause_pr2_integration_test.go`),
with `PinTimeoutPausable` pinned: a's run asks for the pause, the pin's
clock stops (its timer canceled, behind the `pausable-pin-timeout` marker)
and b is held; the unpause runs the clock again and b runs on the same pin.
The session carries the pin's outer bound.

- command and negative: `TestRunWorkflow_ReplaysCommittedPausePR2Histories`
  (replays; with `PinTimeoutPausable` cleared, refused)
- payload: none
- recorder: `TestIntegration_RecordPausePinHistory` (137 events; three
  repeats and the recording identical). It never skips, and fails unless the
  history holds the marker and a canceled timer

### `run-each-lines-*-v1.json`, `run-each-mixed-v1.json` — a fan-out over an artifact's lines

Each recorded paced by `TestIntegration_RecordEachLinesHistories`
(`each_lines_fixtures_integration_test.go`), with the line policy pinned
(`EachLines`) and the real Orker's line indexer over the real object store;
`list` uploads `rows.jsonl` as a container's output would be. The path is
entered only by a definition declaring `over_artifact`, so it has no version
marker.

- `run-each-lines-v1.json`: three lines, one `IndexEachLines`, then one item
  per line, and `merge`.
- `run-each-lines-batch-v1.json`: seven lines in batches of three: one index,
  three items, the last of one line.
- `run-each-mixed-v1.json`: an array fan-out and a lines fan-out of the same
  producer side by side.
- `run-each-lines-carry-{g0,g1}-v1.json`: a lines fan-out whose item 0 is
  handed back twice as a store fault (`ATTEMPT_STORE_UNAVAILABLE`); the
  second's 20 s back-off is the run's one idle moment past its 80-event
  budget, so it carries on there. `g1` restores the expanded fan-out and its
  lines, waits what remains and dispatches item 0, with no second index.

- command: `TestRunWorkflow_ReplaysCommittedEachLinesHistories` (each
  replays, with one index in the first history and none in `g1`, and the
  item count its batch gives); `g1` replays as `g0`'s run
- payload: the same test: every `convert` item's input carries `each.lines`
  (the source's name and digest, the index, the format, the batch), and none
  stages the source as an upstream artifact
- negative: `TestEachLinesHistories_CatchAChangedBatch` (the recorded
  definition's batch changed, 1 to 2 and 3 to 1: refused)
- recorder: `TestIntegration_RecordEachLinesHistories` (152, 152 and 159
  events; `g0` 117, `g1` 38; three repeats and the recording identical). It
  never skips, records into the proof directory by default, and fails unless
  every shape succeeds, dispatches its items and, for the carry, has two
  generations and item 0 three runs

### `concurrency-gate-*-v1.json` — the concurrency gate

Nineteen real executions of `ConcurrencyGateWorkflow` (E88 P2), each driven
through the wire a run uses (the `acquire` Update and the release signals) by
`TestIntegration_RecordConcurrencyGateHistories`
(`concurrency_record_integration_test.go`). The runs are stand-ins: executions
of `RunWorkflow` on a task queue nothing polls, carrying the memo entries and
index attributes a run records, so a check pass describes them and a rebuild
lists them as it does a run. One fixture per path: a clean start's grant,
queue and grant by signal (`basic`), a clean start's refuse (`cold-clean`), a
rebuild without settling (`cold-absent`), a check pass a `verify` asks for, the
holder sweep's own pass (`sweep`), a task entry marked and then released
(`task-confirm`), a released slot fenced (`slot-tombstones`), `release_all`
(`release-below`), a run on a newer incarnation (`stale-incarnation`), a
re-assert keeping its place (`reassert-place`), an unclean start's rebuild and
settle (`rebuild`), a rebuild failing past `rebuild_timeout` and then restoring
(`rebuild-failing`), the execution that continues as new (`continue`), the one
a continue-as-new starts with a holder and a line (`continue-under-load`), a
grant that cannot be delivered carried pending across a drain
(`drain-pending-grant`: the stand-in is filled to the cluster's per-execution
signal limit, a fault no cluster produces on demand), an empty gate's close
(`close-completes-empty`), an acquire accepted in the workflow task its
linger's timer fire started (`close-race`), stale and degraded-fence grants
(`fenced`), and a gate started by an acquire's Update-with-Start beside a
holder its rebuild restores, which queues that acquire because it is
rebuilding from its first instant (`rebuild-first`, behind the
`concurrency-gate-rebuild-first` version: a gate that set the state only once
its rebuild began granted such an acquire past the holder).

Five more are an operator's reset (E88 P5, behind the `concurrency-gate-reset`
version): a frozen gate the reset's start ends (`freeze-replaced`), a freeze
nothing follows ending by itself (`freeze-expired`), the gate a reset starts
for a key with none, recording it applied and completed (`reset-records`), one
that takes over a holder and a line and adds nothing twice (`rebuild-seeded`),
and one started after its freeze had ended, which writes into its memo that it
takes no other reset (`reset-lapsed`).

- command: `TestConcurrencyWorkflows_ReplayCommittedHistories`; every
  committed `concurrency-*` file must be one it reads
  (`TestConcurrencyFixtures_EveryOneIsReplayed`)
- payload: none
- negative: `TestGateRebuildFirstHistory_CatchesALateRebuildState` replays
  `rebuild-first` against a gate that sets its rebuilding state late; the
  replay must fail with a determinism violation
- recorder: three paced repeats of each scenario, on fresh gates, must take
  the same path event for event before the last is recorded; each history
  schedules no activity task and replays clean. It never skips. With
  `ORK_RECORD_GOLDEN_HISTORY=1` it writes only a fixture that is not yet
  committed: a committed one is kept, and the log says so. To re-record one
  whose commands genuinely changed, remove it first and say why in the commit

### `concurrency-resume-commands-before-acquire-v1.json` — a resumed run retaking its slot

The reset run of a resume of a run held to a limit (E85 §5.3 step 4), from
`TestIntegration_ConcurrencyResumedRunAcquiresAfterResultsKept`: it releases
its earlier incarnations, records its own, and asks for its slot in a later
workflow task.

- command and negative: `TestRunWorkflow_ReplaysTheCommittedConcurrencyResume`,
  which also holds the recorded order and refuses a moved release
- payload: none
- recorder: with `ORK_RECORD_GOLDEN_HISTORY=1`, only while it is not committed

### `concurrency-child-*-v1.json` — a composed child's own limit

Parents whose composed child declares a concurrency limit, from
`TestIntegration_ConcurrencyChildKeepsItsOwnLimit`: `keyed` (its key rendered
from its inputs), `unkeyed` and `shared-default-key` (two parents whose
children share their Orkflow's default key), and `key-conflict` (a key its
parent holds, so it never starts).

- command and negative:
  `TestRunWorkflow_ReplaysCommittedConcurrencyChildHistories`, which also
  holds the order (the key rendered, then the child started) and refuses a
  moved start
- payload: none
- recorder: with `ORK_RECORD_GOLDEN_HISTORY=1`

### `concurrency-census-pass-v1.json`, `concurrency-census-activity-failure-v1.json` — the concurrency census

Real executions of `ConcurrencyCensusWorkflow` over one gate holding a run
and queuing another, recorded by
`TestIntegration_RecordConcurrencyCensusHistories`: a pass that reports one
row for the gate's namespace, limit label and level, and a pass whose local
activity has a millisecond to run and fails its execution.

- command: `TestConcurrencyWorkflows_ReplayCommittedHistories`
- payload: none
- recorder: three repeats of each, same path; it never skips

### `claim-head-*-v1.json` — the claim workflow's new protocol paths

Five real executions of `ClaimHeadWorkflow` (AutoUpgrade, registered with
`claim-head-*` `workflow.GetVersion` markers) recorded by
`TestIntegration_RecordClaimHeadHistories` through the claim/bind, attach and
admit-start Updates the API sends:

- `release`: claim binding, `attach`, TTL timer, `claim-head-deadline`, then
  TTL sealing and the `claim-head-release` marker with the `ClaimHeadRelease`
  local activity; `COMPLETED`.
- `deadline`: the same handshake plus an unresolved `admit_start`; TTL
  passes, the internal deadline (`attachedAt + TTL + ClaimGrace`, with
  `ClaimGrace` pinned in the start input) fails the workflow without
  releasing the slot; `FAILED`.
- `unattached`: started with no `attach`; the 30s attachment deadline fails
  it without release; `FAILED`.
- `lease-only`: `LeaseOnly` mode sleeps its own TTL from workflow start,
  records only the attach marker, and returns `COMPLETED` with no release.
- `legacy`: an old input shape (no protocol fields) takes the legacy
  `IdempotencyClaimWorkflow` body unchanged: TTL Sleep and `COMPLETED`, with
  no version marker.

`TestClaimHeadWorkflow_ReplaysCommittedHistories` replays each history
against current code and checks its version markers, local activity marker,
start input (pinned `TTL`/`ClaimGrace` and `HeadRelease`), timers, accepted
updates and close outcome; `TestClaimHeadFixtures_EveryOneIsReplayed` holds
the committed set to that test's list. The negative tests are
`TestClaimHeadHistory_CatchesAMovedTimer` (renames the release fixture's
timer id; the replayer must refuse it) and
`TestClaimHeadHistory_PinsTheGraceInTheStartInput` (changes the deadline
fixture's `ClaimGrace` to five minutes; the replayer must refuse the extra
timer).

- command: `TestClaimHeadWorkflow_ReplaysCommittedHistories`
- payload: none; the local activity marker and start input are checked
- recorder: `TestIntegration_RecordClaimHeadHistories`. It never skips;
  writes the proof copy under `ORK_PROOF_DIR` and, only with
  `ORK_RECORD_GOLDEN_HISTORY=1`, records fixtures not yet committed (an
  existing fixture is kept). Run the recorder with
  `ORK_TEMPORAL_NAMESPACE=ork-<name>`, then scrub host identities with
  `ORK_SCRUB_FIXTURES=1 go test ./internal/engine -run TestFixtures_CarryNoHostIdentity`
