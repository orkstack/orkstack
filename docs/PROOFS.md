# Proofs and CI

`AGENTS.md` §11 states the rules: no proof, no done, and what a proof must
establish. This file is the reference for how the machinery works: the tiers,
the plan and its shards, the CI job graph, the artifacts, the procedures and
the known gaps. It is not a second statement of the rules — when the two
disagree, `AGENTS.md` wins.

## 1. What a proof is

A proof is observed evidence, never a reading of the code. A suite lists what
it will run from the compiled binary's own listing, runs it, and records one
outcome per listed test with the job that ran it. A skip is never a pass. The
ledgers are checked against those listings, so a test that quietly disappeared
fails the proof. A proof is of a **tree**: the hash of the working tree,
staged and untracked files included, must be the same when it starts and when
it ends, and a merge lands exactly the tree the gate tested.

Every proof names its tier in its directory name, the first line of its
README, its result line and `proof.json`. Evidence is never committed:
`proof/` is gitignored, and the commit or pull request quotes the proof
directory, the tree and the gates that ran. Read `proof.json`, never the
README, for a verdict.

Exit status: `0` pass, `1` a gate failed, `2` an invalid invocation, `77` a
missing prerequisite.

## 2. The tiers

| Tier | Command | Merge evidence | Runs |
|---|---|---|---|
| **full** | `make proof` | yes, on a local host; in CI, the `proof` job | every gate, every test and every spec, except the nightly lists' entries the base also carries |
| **nightly** | `make proof-nightly` | no | only the tests `scripts/proof-nightly-tests.txt` names and the spec files `scripts/proof-nightly-specs.txt` names, and two lanes of its own: the race repeat and the fuzz lane (§2.3) |
| **release** | `make proof-release` | no; it is a tag precondition | every gate, the nightly tests and specs included, observability always; not the nightly lanes |
| **GPU-host** | `make proof-gpu`, or any tier with `ORK_PROOF_GPU_HOST=1` | no on its own; `make merge-check GPU=` and `make release-tag GPU=` require it (§2.4) | the tests `scripts/proof-gpu-tests.txt` lists, on the GPU host, one at a time |

A full proof records each nightly-listed test as `deferred`, never as passed,
and only when its base's list also carries it; an entry the change adds runs.
The spec list works the same way for Playwright: a row names a spec file under
`ui/e2e/`, the merge-gate spec files that cover it at a smaller size, the
approval and the reason. The full tier's UI plan leaves out of its files and
shards each spec file both the tree's list and the base's carry, keeps its
tests planned, and the Playwright ledger records each as `deferred` with the
row; a test of such a file that ran, a deferred entry for a file the plan
runs, and a deferral the two lists do not both carry each fail the proof. The
nightly tier's plan holds the listed spec files alone; its merge reads the
tree's list itself (`proofrun merge -nightly-specs`), and while the list has
a row the nightly proof needs a UI plan read from that very list, planning
exactly its rows, and its `ui-e2e` gate — in CI one `ui-e2e` part per listed
spec file, up to the requested UI shards. Today the list holds
`run-page-ceiling.spec.ts`, the run page at the 4,000-task default ceiling;
the merge gate runs `run-page-reduced-ceiling.spec.ts`, the same measurement
with `engine.orkflow_max_tasks` lowered to 1,000.
The pre-release gate is the full tier with nothing deferred except the
entries it records `host-deferred` (§2.4), the race gate included. A tag
requires a passing release proof of the exact commit: `make release-tag` and
the workflow both refuse without one, and the workflow also refuses a commit
whose nightly did not pass (§5). A release also requires a passing GPU-host
proof of the exact commit: `make release-tag GPU=` checks it, and
`release.yml` cannot, so its `verify` job's summary says `GPU-host proof not
checked` (§2.4).

A local full, release or nightly proof runs its gates on one host and writes one part, `local`, then merges it
with `proofrun merge`. The CI `proof` job runs the same merger over many
parts. There is one verdict implementation.

Every local proof of any tier, and every `scripts/integration.sh` run, first
removes what proofs and test processes that are gone left on the host — their
buckets, Orker work roots and containers — with `proofrun clean -remove`, once
its prerequisites are checked and before its own directory exists; its
`setup.log` opens with the count (§10). It never touches what a live process
owns or a running proof recorded, and the dev stack stays up. A by-hand
`go test -tags=integration` does not clean: run `make proof-clean REMOVE=1`
before it (AGENTS.md §11.1). A CI part runs on a fresh runner and does not.

A proof gives every Orker it starts no stop grace (`ORK_ORKER_STOP_GRACE=0s`),
so stopping a busy one never waits out the default day. A Go test that starts
`./cmd/orker` passes its environment through `testbin.OrkerEnv`, which does
the same unless the test names a grace, and a Playwright spec uses `orkerEnv`
(`TestDocs_OrkerSpawnsSetAStopGrace` holds both); start an Orker any other
way with `ORK_ORKER_STOP_GRACE=0s` exported.

### 2.1 The gates

A local proof runs its gates in this order: the **fast gates**, alone and one
after another — lint (`make lint`: `go vet`, gofmt, and staticcheck as built
and with `-tags=integration`; the vulnerability scan is not part of it, §5),
then the proto gate, build, unit, `go vet -tags=integration`, then the UI
type-check and unit suites (after one `svelte-kit sync`, which both read; the
type-check, `ui-check`, is `bun run check`: svelte-check over `ui/src` and
`ui/test`, then `tsc` over the Playwright specs and their helpers under
`ui/e2e` against Node's types, `ui/e2e/tsconfig.json`), then
the alerts gate, then the race gate (§2.3); then the **setup**, as one
concurrent group — the proof's own Temporal, the activity images, the binaries
and the integration test binaries (`proofrun compile`), each its own row of
`gates.tsv` (`temporal`, `images`, `binaries`, `integration-compile`) and the
group's wall a `setup` row; nothing in it is load-sensitive, no test runs until
it has ended, and a failure of any member stops the others. Within it, `make -C
images push` builds and pushes the six images `IMAGE_JOBS` (default 6) at a
time (`make -C images oci`, a CI build part's, does the same), and one `go
build -o bin/` links the nine stack binaries; then the integration suite with the activity contract
fixture beside it — the only two gates that overlap, and the fixture starts
only once the integration runner has finished its heavy jobs
(`integration-heavy-done`), so a heavy test's quiet host never carries the
fixture's containers; then Playwright, spec files `PROOF_UI_WORKERS` at a
time; then the observability gate. A full proof runs: lint; the proto gate; build; unit; `go vet -tags=integration`; the activity
images, built once from this tree; every integration test whose package's
integration build differs from its unit build, against real Temporal and the
S3-compatible store; the activity contract fixture; the UI type-check, unit
and every Playwright spec; the alerts gate; the
race gate; and the observability gate. A release proof runs the same gates.

The proof's own Temporal is the `temporal` service of
`deploy/docker-compose.yml`: its image and its command, read by `proofrun
temporal-args` and started on a port of its own, never a second copy of them
in a script. The command carries three `--dynamic-config-value` settings. Two
make a worker-deployment version report `Drained` in seconds rather than in
the cluster's default minutes, so the integration tests that wait for a
release to drain (`orkctl release wait`, the continuation chain's rollout) wait
seconds. The third saves the transfer queue's state every 5 seconds, so tests
that wait for a delete beside one another's deletes wait seconds rather than
minutes (docs/DEPLOY.md §4, "Underneath"). They are development and proof
settings, not a deployment's. The container runs with `--rm`, so stopping it
would remove its log: before the stop, `proofrun temporal-log -container NAME
-out FILE` keeps the server's log, both of its streams, gzip-compressed as
`temporal-server.log.gz` in the proof's directory (a local proof, unless
`PROOF_TEMPORAL=shared`) or the part's (each CI part that starts one:
`integration`, `ui-e2e`, `observability`). A log longer than 16 MiB keeps its
last 16 MiB (`-max-bytes`), after a line saying how much of its start was left
out; at the `warn` level the compose file sets, a part's log is far below
that. A history-read error a test saw (a stream ended on "branch tokens don't
match", say) is traced there. Keeping it is best effort: a log docker cannot
give within 20 s (`-timeout`) is reported and fails nothing, and the stop
follows, so a cancel waits on it at most about 22 s (the timeout, and 2 s for
a child of docker that still holds its pipes).

The **alerts gate** runs `scripts/check-alerts.sh`, logged to `alerts.log`:
promtool, from the Prometheus image `deploy/docker-compose.yml` pins and with
no network, checks the observability kit's rule files and its
`deploy/observability/prometheus.yml` with them mounted, and runs every rule's promtool cases
(docs/RUNBOOKS.md, "Using the rules"). It needs Docker and the image. The full
and release tiers always run it and `proofrun merge` requires it; the nightly
tier does not. In CI it runs in the `fast` job, after the UI gates.

Integration tests run as separate processes, `PROOF_JOBS` at a time (default
6; the ordinary jobs keep every slot busy, so the phase's wall is their total
work divided by the slots). Six was first measured with one engine boot in
277 jobs stalled 50 s on its fresh bucket's first read while SeaweedFS grew
and removed per-bucket volumes, and a merge gate is never rerun, so the
default stayed 4 until that stall was tolerated (below) and passing jobs'
buckets were removed while the phase runs. At 6 the proof host, a 2019
MacBook Pro, then ran two full proofs clean: train-a-full in 79.0 min
(integration 2805 s) and train-b2-full in 71.2 min (integration 2760 s).

That stall class is tolerated, and still recorded. Every wait for a process a
test started (`internal/testsupport/bootwait`) allows the boot 180 s, ends at
once when the process has exited instead of polling it, and logs how long the
boot took, with a `WARN` line past 20 s. A test binary's bucket create (`s3bucket.Main`) is allowed 120 s
and warns the same way, and the engine's two boot reads log `list_took`, so a
slow boot says which read stalled.

A test process's bucket is removed by the runner, off the process's slot,
because removing a bucket is the store's heaviest per-bucket operation and its
churn was the stall. `proofrun integration` (a local proof, and each CI shard)
gives every test process a file to name its bucket in
(`ORK_TEST_BUCKET_LEFT_FILE`, `integration/<job>.bucket`). A process whose
tests passed writes its bucket's name there and exits (`s3bucket.Finish`); one
with a failure keeps its bucket and writes nothing, as before. The runner's two
sweepers remove those buckets while the phase runs, two minutes each at most,
asking the store to delete the bucket whole and emptying it object by object
only when the store refuses a non-empty one. They do not wait for the phase to
end, because a bucket holds at least one of the store's volumes until it is
removed and a store has a bounded number of them: a SeaweedFS mini server
sizes it from its free disk (290 on the 2019 MacBook Pro host), so a phase that
kept its 343 passing buckets to its end ran out, and every write failed with
`No writable volumes`. A slot hands its process's bucket over before it starts
the next process and waits while four already wait, so the buckets alive at
once never exceed the slots, that backlog and the two removals in flight. When
the phase's last process has ended, still inside the gate's wall, the runner
removes what the sweepers had not reached. It removes only a name of the shape
`s3bucket.Name` makes, never the development bucket. The `bucket sweep:` lines
of `integration.log` say what it kept, what it left (`left s3://… : <error>`),
how many went while the phase ran, and end with
`removed N of M passing job buckets`; a removal that fails costs disk and never
the verdict, and a run a signal stopped removes no more and leaves the rest
named in its hand-off files (§10).

Playwright spec files run on
`PROOF_UI_WORKERS` workers (default 2 — measured clean on a 16-core host,
while at 3 one load-sensitive spec failed in each of three runs): the browser
runs in a network
namespace of its own (`ui/e2e/browser-server.ts`, from the image
`ui/e2e/browser-image.txt` pins; a proof pulls it when the host lacks it), and
every spec file owns its bucket. The spec files that assert a render budget
(`each-fan-out-ceiling.spec.ts`, `run-page-reduced-ceiling.spec.ts` and, where
it is not deferred, `run-page-ceiling.spec.ts`) hold nothing but their budget
test and run alone after the others, as `--project` runs on one worker; the
fan-out's functional tests are `each-fan-out.spec.ts`, which runs with the
others. The run page at the task ceiling runs on the host's Chromium
(`ui/playwright.config.ts`); its two spec files share their steps in
`ui/e2e/runPageCeiling.ts`. `network-change.spec.ts` launches a host-namespace
Chromium of its own as its positive control, so it runs alone too, in the same
solo pass (`--project chromium-solo-network-change`): beside it, another
spec's activity containers add and remove veths on the host, which that
control sees as network changes of its own (proof 44677556224). Every other
spec drives the container. A CI `ui-e2e` part installs the host's Chromium only when its
shard holds one of those three files, decided from the UI plan by the same
rule `scripts/proof-part.sh` applies as a prerequisite of the part:
`playwright install chromium`, the browser from Playwright's own store and
nothing from an apt mirror, because the runner image already carries its
system libraries and `--with-deps`'s apt install from that mirror stalled
the shard past its limit three times (runs 40346476240, 40411125174 and
nightly 40413305751). A launch probe then decides: only a Chromium that
does not launch falls back to `--with-deps`, each install in the two
bounded attempts `proof-fetch` makes (180 s, then 360 s) under a 10-minute
step, and a browser that still does not launch fails the step before the
part.
The UI the specs drive is the static build in `ui/build`, served by each
spec's own engine from `ORK_UI_DIR` on the engine's API port, so a spec runs
no UI server of its own and its page is on the engine's origin. The gate
starts one browser server for both invocations, through a `bun
e2e/browser-server.ts start` that exits once the server listens, so the
container is labelled with the proof's own shell as its owner
(`ORK_PROOF_OWNER`, the owner its Temporal carries), never the starter, which
a sweep would read as gone; the command refuses to start one without it.
The second invocation reuses the
first's UI build when the hash of the build's inputs
(`ui/e2e/build-hash.ts`, written beside `ui/build`) is unchanged. A proof that
runs both integration and Playwright makes that build earlier, while its
ordinary integration jobs run: once `integration-heavy-done` exists (the
fixture's policy, so never beside a heavy test), or once the integration gate
has passed without one, it runs `bun e2e/build-ui.ts` — the same
`ensureUIBuild` the global setup calls — and `playwright test --list` into
`ui-e2e-list.json`, logging both to `ui-prebuild.log`. The Playwright gate
waits for it to end, then uses that listing and finds the build's hash
matching (its log reads `e2e: ui/build is this tree's own (inputs …): not
rebuilt`). It is a head start, never a gate: a failed or interrupted build
leaves no matching hash and a failed listing leaves no file, so the gate
builds and lists for itself as before. A **heavy** test — one whose assertions are
bounds — runs alone, in its own CI shard or first on a local host. A test is
heavy by what it asserts, not by how long it takes: the reduced-ceiling copies
of a moved soak run the same E4/E7 thresholds and are heavy, while a test that
merely waits on a deadline for progress is not. A new test that asserts such a
bound is added to `heavyTests` in `test/tools/proofrun/plan.go`.

The proto gate (`proofrun proto-check -bases <file>`, written `proto-check`
here; the base set is computed by `proofrun proto-bases -at <commit> -o <file>`,
the `proto-bases` command, whose `-at` and `-o` flags name the commit and the
output file and whose `-tags <file>` input reads a pre-fetched local tag listing
in `git ls-remote --tags` format without making a network call, and is read by
`proto-check` through its own `-bases` flag) reads
origin's release tags in the tree's history (B, the newest release tag the tree
descends from, and for each series not newer than B the newest patch whose
commit is not in its history), with `buf breaking` at the buf `tools/buf` pins
under `buf.yaml`'s `WIRE_JSON` rules, and every element absent from a base
listed in `scripts/proto-removals.txt`, with its BREAKING `CHANGELOG.md` entry
naming the element's full proto name in backticks and its reserved name and
number. A base that does not extract or build, an unreadable list or CHANGELOG
exits 3; a finding exits 1. In CI the base job's checkout fetches the whole
history and every tag (`fetch-depth: 0`, `fetch-tags: true`), and its workflow
shell derives the tag listing from those local tags with `git show-ref --tags
-d`, sanitizing it into the `git ls-remote --tags` format, then hands it to
`proto-bases` with `-tags`. Neither proto step carries a GitHub token, and the
candidate-built `proofrun` they run makes no network call. The workflow file itself is
trusted and maintainer-reviewed: a pull request that changes `.github/workflows/`
is outside this boundary, as the repository's workflow-file trust rules require.
The integration plan records the set as `proto_bases` (the integration
plan is given it with `-proto-bases`); the gate records the sha256 of the
canonical bytes it checked, and verify requires it to equal the recorded set.
`scripts/proto-removals.txt` and the proto gate's coordinated files
(`scripts/orker-rpcs.txt`, `scripts/engine-served-rpcs.txt`,
`scripts/transport-errors.txt`, `scripts/tools-buf.sh`, `buf.yaml`,
`buf.gen.yaml` and `tools/`) are named in `.github/CODEOWNERS`: a pull request
touching one asks for a code-owner review, and the `gate-files-owner-review`
ruleset (`scripts/github/ruleset-owners.json`) requires that approval on
`develop` once a maintainer applies it with `make github-merge-gate APPLY=1`.
The apply has not been run in this tree (see §12); until it is, CODEOWNERS
records the review requirement but does not by itself block a merge.
The Orker-called procedures (`scripts/orker-rpcs.txt`) and the engine's
served procedures (`scripts/engine-served-rpcs.txt`) are checked against every
base: the tree's Orkers may call only procedures a base serves, and a procedure
a base's Orkers call is not removed or unserved in the tree; a field or enum
value removed from a message reachable from a base's Orkers was deprecated in
that base. Every v0.4.x base predates both lists, so for them the gate states
the bootstrap gap and checks no removal or deprecation; the protection starts
with bases from v0.5.0 on. A proof's prerequisites include origin's release
tags and the `tools/buf` tool module, fetched before any gate by the tiers that
run the proto gate (full and release; not nightly or GPU-host). `verify`
binds the recorded `proto_bases.at` to the proved commit, resolves every
recorded release tag locally to its recorded peeled commit, recomputes the
required base set from local release tags and ancestry for the proved commit,
and refuses a mismatch, a missing or moved local tag, a wrong `at`, or a stale
or changed set; it sees no release tag that has not been fetched locally.
`proof.yml`'s `proof` job checks out the whole history and every tag, computes
the required base set for the proved commit from those local tags before
merging, and passes it to `proofrun merge` as `-proto-bases <file>`; the merger
compares the proof's recorded set with it and fails a stale proof, and a CI
full or release merge with no fresh set or an unreadable one fails closed. Its
final verdict accepts only a passing result. The merger's merge-time comparison
is the same current-tag comparison `make merge-check PROOF=` makes against
origin (it also passes its recomputed set to `verify` as `-proto-bases <file>`):
a same-series release tag published while a proof ran refuses it, and the proof
is made again. A nightly proof records no `proto_bases` and verifies normally.

### 2.2 Fail fast

A proof is never rerun, so a local proof that has failed a gate can never
become eligible, and everything after that failure only costs time. By default
(`PROOF_FAIL_FAST=1`) `scripts/proof.sh` therefore stops at the first failing
gate, in every tier it runs on one host (full, nightly and release):

- a failure in a fast gate starts no other gate, and nothing long has begun;
- a failure of a setup member (Temporal, images, binaries, the integration
  test binaries) stops the members still running, as integration and the
  fixture stop each other below, and starts no other gate. A member that is
  a shell function ends at once on `SIGTERM`, so the script also signals the
  processes it found under that member's pid before stopping it;
- while the integration suite and the activity fixture run, a failure of
  either stops the other: the script sends `SIGTERM` to the command pid it
  recorded for that gate (never a name or a pattern), waits up to a minute, and
  only then kills what is left of that pid's process tree;
- `proofrun integration -fail-fast` (passed by the script) stops at the first
  failed test no quarantine entry excuses: it ends the running test processes,
  starts no more, and still writes the whole ledger. A test it ended is
  recorded `none` with "not finished", a test it never started with "not
  run", each naming the failure; neither is a pass, and the ledger fails the
  proof. `proofrun integration` ends the same way on `SIGTERM` or `SIGINT`,
  which is how the script stops it;
- Playwright and the observability gate start only while nothing has failed.

The verdict is still written, and it is a failure: `proof.json` has `result:
fail` and `merge_eligible: false`, the README names the failed gate and has a
"Stopped early" section, and the script exits `1`. A gate that was running
when the proof stopped is recorded `stopped` (`stopped: <gate> failed`); a gate
that never began is recorded `not-started` (`not started: <gate> failed`).
Neither is a pass, and `proofrun merge` lists each in `ineligible_reasons`.
When the proof stopped before `proofrun integration` wrote its plan, there is
no plan to merge against: the script runs `proofrun merge -stopped`, which
writes the failing `proof.json` and README from the `local` part alone.

`PROOF_FAIL_FAST=0` runs every gate to its end, in the same order. It changes
no eligibility rule: a proof whose gates all pass is identical either way.
Unit tests are not part of this: the unit suite runs to its end whatever fails
in it. A CI part (`scripts/proof-part.sh`) is one job and runs its gates to
their end; between parts, a failing gate of the `fast` part cancels the run
(§5).

### 2.3 The race gate and the nightly lanes

**The race gate** (`race`) is the unit suites run under the race detector:
`proofrun unit -race -short`, over every package the unit gate lists, once,
into `race-tests.json`. The full and release tiers run it, in CI as the
`race` part on a runner of its own beside `fast` (§5). It is the unit
gate's ledger, a listed test without an outcome failing it, with these
differences:

- **A data race fails it, whatever the tests reported.** The ledger counts
  every `WARNING: DATA RACE` the detector printed — inside a test, or outside
  every test, where a goroutine that outlived them printed it — and records a
  problem naming the test or package for each. The detector also marks the
  running test failed, but a gate that read only test outcomes would pass the
  second kind.
- **`-short` is on.** The scale tests the unit gate runs without it (the
  history-guard, ten-thousand-item and closure-cost tests) are single-thread
  CPU work whose assertion is their own cost, and the detector multiplies that
  several times over. The ledger records that its run had `-short`
  (`"short": true`), and only then is a skip no allowed-skip entry names
  recorded, with the reason "skipped in a run with `-short`", rather than
  refused: the ledger does not know why a test skipped (the test's own reason
  is in the gate's log), and a run without `-short` follows the unit gate's
  rule, a skip being a problem. A recorded skip is not a problem of the race
  ledger and never a pass, and `proofrun merge` holds each one to the unit
  ledger: it accepts the skip only from a ledger that says its run had
  `-short`, and the unit gate, which runs the test without `-short`, must have
  passed it. A test the unit ledger lists and the race ledger does not, a
  skipped test the unit ledger did not pass, and a skipped test it does not
  list each fail the proof, so no test is run by neither lane. A skip an
  allowed-skip entry names (an `any` entry, or a `unit` entry, which covers
  the race suites too) stands on that entry, as in the unit gate. A subtest
  skipped under `-short` is counted and not refused. A test the detector cannot carry stays in both ledgers: it
  skips itself under the detector, or scales its bound by a stated factor (the
  engine's `raceBuild` and `raceSlowdown`), never drops it; a build tag that
  removes it from the race build is refused, because the ledger then lacks it.
- **No quarantine excuses it.** The race ledger is built with none, and the
  merger refuses a `quarantined-fail` entry in it.
- **`-timeout` is 30 minutes for each run of a package's tests**, where
  `go test` gives ten minutes in all. `internal/engine` under the detector
  can exceed ten minutes on a smaller runner, and the timeout covers a test
  binary from its start to its end across every `-count` repeat, so the
  race repeat's three runs get 90 minutes (`raceTimeoutFor` in `run.go`).
  It is a hang guard and not a budget. `make test-race` gives `go test` the
  same figure for its `RACE_COUNT` (`RACE_MINUTES_PER_RUN`, which a test holds
  equal to the gate's). The plain unit gate gives each package's binary 15
  minutes (`unitTimeout`) for the same reason: `internal/engine`'s unit suite
  took 460 s on a 4-vCPU runner and passed ten minutes on a slower one (CI run
  40749987883). Fifteen stays well under the `fast` step's 30 (raised from 20
  on 2026-10-28: that run's unit gate alone took 689 s), so a hang ends in
  `go test`'s own trace naming the test.
- **It sets no `ORK_PROOF_DIR`.** The measurement files the unit gate's tests
  write there are the unit gate's evidence; a measurement taken under the
  detector is evidence of nothing, and must not overwrite them.
- **It needs cgo.** The detector links C code, so the gate refuses to start
  (exit `77`, before anything is written) without `CGO_ENABLED=1` and a C
  compiler on `PATH` (`go env CC`). The unit gate needs them too, in a local
  proof of any tier that runs it and in the CI `fast` part, because
  `proofrun`'s own tests run `go test -race`. The
  `ubuntu-24.04` runners and a developer host have one.

*Where it runs.* A local proof runs it last of the fast gates, alone: after the
alerts gate and before the setup, never beside another gate. The detector
multiplies every test's time, so beside the integration phase it would put
about 1,700 CPU-seconds on top of six load-sensitive integration jobs, and a
race found there would end the proof only after the long gates had run; alone
and early it costs wall time and ends a racing proof in the first minutes
(§2.2). The cost is the longest package, `internal/engine`, plus the build, and
the only measurements are two runs on a loaded 16-core host, 573 s and 632 s
of wall (§11.5): plan about ten minutes on a local proof of 70–80, that is
about one eighth of it. A CI proof pays nothing on its critical path, the
`race` part running beside `fast`. Nobody has measured it on a quiet host; the
first is the `race` row of a full proof's `gates.tsv`, and a placement beside
the integration phase is worth another look only if that row is far above ten
minutes.

**The nightly lanes** belong to the nightly tier alone; the pre-release gate
runs the race gate and not these. Each runs alone, before the integration
phase, and is one CI part (§5):

- **`race-repeat`** is the same run over the concurrency-heavy packages with
  `-count 3`: `./internal/engine/...`, `./internal/orker/...`,
  `./internal/api/...` and `./pkg/...` (`RACE_REPEAT_PACKAGES` in
  `scripts/proof.sh`), into `race-repeat-tests.json`. A race that one run in
  several exposes is what it looks for. One test name reports once per
  repetition, so the ledger keeps the worst outcome of a test's repetitions
  (fail, then skip, then pass) and adds up its seconds: a failure in any
  repetition stands, and a repetition that started and never reported (the
  binary ended, hung or timed out inside it) leaves its test with no outcome,
  whatever an earlier repetition reported. The run is `-short`, as the gate
  is, and records its `-short` skips the same way. The nightly proof has no
  unit ledger, so nothing holds those skips to a pass: a full proof of the
  same tree holds the same skips to its unit gate, and here they only narrow
  what the lane hunts, are counted in its ledger summary, and are refused
  from a ledger that does not say its run had `-short`.
- **`fuzz`** runs `proofrun fuzz -budget $FUZZ_BUDGET` (default `130m`; a
  whole number of `s`, `m` or `h`; the `nightly.yml` dispatch has a
  `fuzz_budget` input): every `Fuzz*` target `go test -list '^Fuzz' ./...`
  finds, one after another, and the lane's whole wall-clock time is the
  budget, shared between them, so the lane ends inside its CI step however
  many targets the module has. Before each target the lane takes an equal part
  of the budget that remains, less the overhead of starting a target (the
  build and link of its instrumented test binary, which `go test -fuzztime`
  does not count), in whole seconds and never under the 15-second minimum.
  The overhead is assumed to be 45 seconds until three targets have been
  measured, and is then the median of what the targets measured (elapsed less
  fuzz time), so one cold build does not starve the rest; what an early
  estimate over- or under-spent is shared out among the targets after it,
  which is why the first targets get the shortest turns. The clock starts when
  the lane does, so finding the targets counts against the budget. A target
  starts only if the budget left covers the minimum and the overhead; a lane
  that spends its budget with targets unstarted fails, naming each one as "not
  fuzzed", and never skips a target quietly. A target that has started may
  run ten minutes past its fuzz time (its build, and the minimization of a
  crasher) before the lane stops it, so the lane ends at most that long past
  its budget; the fuzz step's limit is the budget plus that and five minutes
  for the part's own work and the ledger write. No test holds the budget, the
  step's `timeout-minutes` in `proof.yml`, the places that set a budget
  (`proof.yml`, `nightly.yml`, `scripts/proof.sh`) and the module's `Fuzz`
  target count to one another: a target the budget cannot reach is recorded
  "not fuzzed" and fails the nightly's fuzz lane, and the answer is a larger
  budget with a longer step and job limit, or fewer targets. A dispatched
  `fuzz_budget` above 130 minutes ends in the step's timeout, with no ledger.
  The CI budget is 130 minutes, room for 130 targets at the minimum and the
  assumed overhead: the 127 targets (`go test -list '^Fuzz' ./...`) of this
  tree, with room for three more. For
  127 targets that is a turn of about 61 seconds, of which the first targets
  fuzz 16 beside the assumed 45 seconds of overhead, and later ones more,
  since a measured overhead is usually well under the assumed one. The fuzz
  step is limited to 145 minutes and its job to 165. Its ledger,
  `fuzz-tests.json`, has one entry per target with the `seconds` it took and
  the `fuzz_seconds` it was given, and each target keeps its log under
  `fuzz/`; the lane's own log line for a target says the fuzz time it was
  given, how long it took, and what is left of the budget. A target the engine
  breaks fails the lane, whatever its share. The engine writes the failing
  input into the package's `testdata/fuzz/<Target>/`, a file that would turn
  the proof's tree into another; the lane moves it to
  `crashers/<package>/<Target>/` in the part's directory, which the part's
  artifact carries (§7), and leaves the tree as it found it. To reproduce,
  copy the file back into the package's `testdata/fuzz/<Target>/` and run
  `go test -run '^<Target>$' <package>`. A lane that finds no `Fuzz` target
  fails: fuzzing nothing proves nothing. `proofrun fuzz -fuzztime DURATION`
  (or `Nx` iterations) instead gives every target that time and no budget,
  for a local run or a smoke; the proofs never use it.

`make test-race` runs the race gate's `go test` without its ledger
(`RACE_COUNT` and `RACE_PACKAGES` give it the repeat's shape), and `make fuzz`
runs the lane with `FUZZ_BUDGET` (default `45m`; `FUZZTIME=30s` gives every
target that time instead), keeping its logs and crashers under `FUZZ_OUT`.

### 2.4 The GPU-host tier

The tests `scripts/proof-gpu-tests.txt` lists need a real GPU host: this
project's proof host, with an AMD and an Intel GPU, set up as below. They are
files `internal/orker/*_gpuhost_test.go` and `cmd/orkctl/*_gpuhost_test.go` built with
`-tags=integration,gpuhost`, so no other binary lists them, and they never
`t.Skip`. The list has the nightly list's format (package, test, covering
merge-gate tests, approved, reason), changes only with the user's approval,
and its `# paths:` header names the files a change must prove on the GPU
host.

- **Without `ORK_PROOF_GPU_HOST=1`** (every CI proof, and a local proof on any
  other host) no `gpu` gate runs. The merger writes the `gpu` ledger itself:
  each entry of the tree's list is recorded `host-deferred`, never as passed,
  and one the base's copy (`gpu-base.txt`, beside the plan) does not carry says
  the change adds it. The list is a covered path (Merging, below), so a change
  that adds an entry merges with two proofs of its tree: a full proof, which CI
  can run, and a GPU-host-tier proof, which `make proof-gpu` gives and which
  ran every entry. It needs no full proof on the GPU host. GitHub's own merge
  cannot check the second, so the proof of a pull request or a merge group that
  adds an entry, or a spec to the twin below, fails and names it: prove a pushed
  `validate/full/<name>` branch and merge it through `make merge-check`.
- **With `ORK_PROOF_GPU_HOST=1`** a missing GPU device, CDI spec, lock
  directory or lock group exits 77 before anything is written, never
  `host-deferred`. The `gpu` gate runs after the integration phase:
  `proofrun gpu -host` compiles the listed packages with
  `-tags=integration,gpuhost`, checks every entry is a listed test of its
  package and every cover a listed test not itself on the list, and runs them
  one process at a time. One proof's GPU gate runs on a host at a time: a
  second waits for `/tmp/orkstack-proof-gpu.lock` at most 45 minutes, naming
  the holder, then fails. The lock is a fixed path in `/tmp`, which assumes a
  single-user proof host: on a host other users share, any of them could hold
  or remove it. In this tier `host-deferred` fails the gate.
- **`make proof-gpu`** (`ORK_PROOF_GPU_HOST=1 scripts/proof.sh --tier gpu`) runs
  the `gpu` gate alone, with the setup its stack tests need (its own Temporal,
  this tree's binaries and its first-party images pushed under the proof's
  tag, so the dev object store and registry of `make infra-up` must be up), in
  30 to 45 minutes, in its own proof directory; its verdict is
  `proofrun merge -gpu-tier`'s, from its local part. It is never merge
  evidence on its own.

`proof.json` records `gpu_host` (the flag was set), `gpu_gate_ran` and
`gpu_specs_gate_ran`. A
GPU-host-tier proof is a passing full or release proof with all three, or a
passing gpu-tier proof, of a clean tree. The plan records the SHA-256 of the
tree's list and of `gpu-base.txt`, and the merger judges the `gpu` ledger only
on those bytes, with `gpu-base.txt` byte for byte the list at the plan's base
commit, so a swapped base copy cannot hide that the change adds an entry.

**The spec twin.** `scripts/proof-gpu-specs.txt` lists Playwright spec files
that need the GPU host, in the nightly spec list's format (spec, covering
merge-gate specs, approved, reason) and parsed as strictly: a spec is a file
under `ui/e2e/`, a stale row fails the gate, every covering spec is a listed
spec file on neither this list nor the nightly spec list, and a spec on both
lists is refused. A list with no row is valid, and the list has no `paths:`
header: its rows are the covered paths. It follows the test list's rules:

- **The Playwright phase never holds a listed spec**, in any tier
  (`proofrun ui-plan -gpu-specs FILE -gpu-specs-base FILE`, `-gpu-host` on the
  GPU host). Without `ORK_PROOF_GPU_HOST=1` each test of a listed spec, one
  the change adds included, is recorded `host-deferred` in the Playwright
  ledger, with the row. The nightly tier lists the nightly specs alone, so it
  records none. The merger re-derives the deferral from the hashed list, with
  the base's copy (`gpu-specs-base.txt`, beside the UI plan) byte for byte the
  list at the plan's base commit.
- **On the GPU host** the `gpu` gate runs the listed specs after the gpuhost Go
  tests, still under the GPU lock and under the host-wide Playwright lock, one
  file at a time on one worker, and `proofrun gpu-specs` judges the reports
  into `gpu-specs-tests.json`: every listed test passed, and nothing
  `host-deferred` (it fails there, as in the test list). With no row the ledger
  is empty. `proofrun record` carries the ledger into the part, and the merger
  checks it against the tree's list and records `gpu_specs_gate_ran`.
  `proofrun gpu-specs -log FILE -config FILE` holds the runs to the
  network-change guard's ceiling, as the Playwright gate is. The shell never
  filters the list silently: an absent file or a row without four tab-separated
  columns stops the gate, and a spec that leaves no report is named and has no
  outcome. A `--tier gpu` proof whose list has rows probes and starts what the
  Playwright gate needs (its own Temporal, the store and registry, this tree's
  images, bun and the UI's dependencies) and exits 77 without it.
- **Merging.** The covered paths of the rule below also include the spec list,
  `test/tools/proofrun/gpu*.go` (so `gpuspecs.go`) and every spec the tree's or
  `develop`'s spec list names; a deleted spec list is refused. A spec's helpers
  are not covered.

**Merging.** A change whose diff against `develop` (`git diff --no-renames`, so a
file moved away counts) touches a covered path merges only with a passing
GPU-host-tier proof of its tree. The covered paths are those the `paths:`
header names in `develop`'s list or in the tree's — a pattern ending in `/`
covers a directory — and always the list itself, `test/tools/proofrun/gpu*.go`,
`scripts/proof.sh`, `scripts/proof-part.sh` and `scripts/gpu-host-setup.sh`,
so a change cannot drop its own obligation by editing the header or deleting
the list (a deleted list is refused). When `develop`'s tip, its list or the diff
cannot be read, `GPU=` is required: `make merge-check PROOF=proof/<full> GPU=proof/<gpu>` (`proofrun verify
-gpu`). `GPU=` may name the same directory as `PROOF=` when that full proof
ran with the flag; one that is named is checked whatever the change touches.
Rule for path (a): the GitHub merge path (AGENTS.md §11.3(a)) cannot check
`GPU=`, so a pull request touching a listed path is merged through
`make merge-check GPU=` locally (path (b)), or waits for the coordinator; a
green `proof` check is never enough for it, because a CI proof records every
row `host-deferred`. The check refuses only a pull request or merge group
that adds a row. The rule's own call sites — merge-check's GPU check, the
merger's gpu ledger and the Makefile's `GPU=` pass-through — are not in the
header; the merge gate's tests (`test/tools/proofrun/gpu_callsites_test.go`)
fail if any of them is removed. Emptying the list, rather than deleting it,
is guarded only by code-owner review and the user's approval of the list: a
GPU-host proof of an empty list runs no test. The header is narrow: it names the GPU-specific
files only. A change to a file the GPU code shares (`capacity.go`,
`oci_dispatcher.go`, `activity.go`, the runtime files) needs no GPU-host
proof to merge; the merge-gate covers each row names, and the GPU-host proof
every release requires, are what hold it.

**Releasing.** `make release-tag VERSION=vX.Y.Z PROOF=proof/<release>
GPU=proof/<gpu>` refuses without a passing GPU-host-tier proof of the commit's
tree. `release.yml` runs on hosted runners, which have no GPU: its `verify`
job writes `GPU-host proof not checked` to its summary, and the approver
approves the `release` environment only after `make release-tag GPU=` passed
for that commit.

**Setting up the GPU host.** `scripts/gpu-host-setup.sh` never runs sudo: it
prints the root steps the host still needs, one per line, and nothing once
the host is set up. `scripts/gpu-host-setup.sh --script >/tmp/gpu-setup.sh`
writes the same steps as one script: read the file, then run
`sudo sh /tmp/gpu-setup.sh`. The steps install the CDI spec into `/etc/cdi`
(its host nodes named by PCI path, its container paths fixed, so a boot that
renumbers the render nodes changes nothing), create the `orkstack-gpu` group
and add you to it, and install the tmpfiles entry that makes
`/run/orkstack/gpu-orker` (root, `orkstack-gpu`, 0750). A session that was
already running when you were added lacks the group until you log in again;
`echo 'make proof-gpu' | newgrp orkstack-gpu` runs a command with it now. The
preflight reads `id -nG`, so a proof started without the group exits 77.

## 3. Checking a change on its branch

There is no scoped proof tier: the full proof runs every test and spec, and it
is the only merge evidence. On a branch, check the change with the suites it
touches, then prove the candidate:

- `make check` (or `make lint test`) for the unit suites, with no Docker;
- `scripts/integration.sh ./internal/engine -run '^TestIntegration_X$'` for
  one integration test against `make infra-up`, after `make proof-clean
  REMOVE=1` (§10), or `make test-integration` for all of them;
- `cd ui && bun run test e2e/x.spec.ts` for one Playwright spec, never while a
  proof's Playwright gate runs on the host (AGENTS.md §11.1);
- `make proof-nightly` on the branch, or `nightly.yml` dispatched on it, for a
  change that raises a default the deferred tests measured (AGENTS.md §11):
  it runs every test and spec the nightly lists name.

None of these is a proof. Their output is the contributor's, and the commit
names the tests and specs that prove the change (AGENTS.md §11.1, step 8).

## 4. The plan and the sharding

`proofrun integration -plan-only` compiles and lists the integration packages
once and writes `integration-plan.json`, format 2. A local proof compiles them
earlier, while its Temporal starts and its images push: `proofrun compile -out
DIR` compiles and lists the same package set into `DIR` and writes `compiled.json` last — the working tree
it compiled, and each package's binary, binary SHA-256 and listing SHA-256.
`proofrun integration -bin DIR` adopts those binaries only when the manifest
names this working tree, exactly the packages it plans, and binaries whose
bytes and listings still hash as recorded, and fails on any mismatch; a
directory with no manifest is compiled into as before. The plan records the
adopted binaries' SHA-256 exactly as it records its own compile's:

- `tree`, `commit`, `tier`, `proof_id`, `base_ref`, `base_commit`,
  `merge_base`, `observability_required`;
- `costs`, `nightly`, `quarantine` and `allowed_skips`, each with the file it
  read and the SHA-256 it hashed;
- `parts_expected`: the job graph a CI proof expects, one entry per part;
- `packages`: each package's import path, directory, test binary, binary
  digest and listing;
- `expected`: the tests the proof runs plus the deferred ones, each once;
- `deferred`: the nightly entries both the tree's and the base's list carry;
- `unmeasured`: tests with no costs row;
- `packages[].listing_sha256`: the hash of each package's `-test.list` output,
  which every shard's own listing must equal;
- `jobs`: one job per test, with its package, estimated seconds, timeout and
  heavy flag;
- `shards`: the jobs of each shard and its makespan;
- `problems`: anything the plan already knows is wrong.

The sets, named once: **listed** is what a package's integration binary
reports from `-test.list`; **run** is the tests in `jobs`; **deferred** is the
nightly-listed tests the base also lists; **expected** is `run ∪ deferred`;
**out of tier** is, in the nightly tier, every listed test the list does not
name.

`splitShards` sorts jobs longest first and puts each into the least-loaded
shard, a tie going to the lowest index. The floor is the longest single job;
no number of shards goes below it. The same inputs always give the same plan.
A heavy job goes into a heavy-only shard, one heavy test at a time. How many
shards are heavy is searched: every count from one up to the most that still
leaves the light jobs a shard (at most the number of heavy jobs, and `n-1`
when light jobs exist) is dealt, and the count whose slowest shard finishes
soonest wins, a tie going to the fewest heavy shards. A heavy shard's wall is
the sum of its jobs; a light shard's is the makespan of its jobs over the
slots. A heavy test keeps a job of its own however short its measurement.

`costs` reads `scripts/proof-test-costs.tsv`. An unmeasured test costs 300 s
when it is declared in an integration-tagged file and 30 s otherwise. The
costs file is regenerated from a proof's ledger; the plan reproduces from the
commit. A row is `package<TAB>test<TAB>seconds` and nothing else: exactly three
fields, a name with no control character, a finite duration between 0 and a
day, and each test once; the reader and the refresh both refuse anything else.
A failed test's duration is never taken as its cost, because it is how long it
hung.
The plan prints a note for every shard whose estimated makespan is over 70% of
its step's limit in `proof.yml` (45 minutes in a full proof, 105 in a nightly or
release proof): a note, never a failure, because an estimate is only an estimate.

`proofrun ui-plan -list FILE -shards M -out FILE` splits Playwright spec files
by their measured wall — their tests' seconds plus the gap before each test in
its own worker lane — and passes each shard a file list. Playwright's own
`--shard` is never used. `-nightly-mode` is the tier's (`defer` for the full
tier, `only` for the nightly tier, `include` otherwise), `-nightly-specs` the
tree's spec list and `-nightly-specs-base` the base's copy beside the plan,
which `defer` needs; the plan records both lists' hashes and rows and its
`deferred` files, and exits 1 on a stale row. `-run-files-out FILE` writes the
spec files a local run names on Playwright's command line: the plan's files
when it leaves a listed one out, and nothing otherwise. Each invocation's worker lanes are its own: when a
proof runs the parallel project and then the solo projects, the time between
the two invocations belongs to no file.

## 5. The CI job graph

`.github/workflows/proof.yml` is one graph behind the full, nightly and release
tiers. It triggers on `pull_request` (opened, synchronize, reopened,
ready_for_review — never `labeled`), `merge_group`, a push to
`validate/full/**`, `workflow_dispatch` and `workflow_call`. The one caller a
label starts is `proof-label.yml`, below.

```mermaid
flowchart LR
  base --> plan & build & fast & race & race_repeat["race-repeat"] & fuzz
  fast --> cancel
  plan --> integration & ui_e2e["ui-e2e"] & observability
  build --> integration & ui_e2e & activity_fixture["activity-fixture"] & observability
  base & plan & build & fast & cancel & race & race_repeat & fuzz & integration & ui_e2e & activity_fixture & observability --> proof
  nightly["nightly.yml › nightly"] -. calls .-> callee["proof.yml"]
  fulldevelop["full-develop.yml › full"] -. calls .-> callee
  gate["release.yml › gate"] -. calls .-> callee
  prove["proof-label.yml › prove"] -. calls .-> callee
  prove --> label_verdict["proof-label.yml › verdict"]
  validate["release.yml › validate"] --> gate --> verify["release.yml › verify"]
  validate --> artifacts["release.yml › artifacts"] --> verify --> publish["release.yml › publish"]
  gate & artifacts --> release_nightly["release.yml › nightly"] --> publish
  publish --> release_main["release.yml › release-main"]
```

Every job checks out `github.sha` — the merge commit on a pull request, the
group's head on a merge group, the pushed commit, or the chosen branch's tip
on a dispatch or a call — so every part tests one commit, and the merger
checks the tree anyway. Every job but `proof` carries the same guard: on a
pull request it runs only when the pull request is not a draft and, when
Dependabot opened it or while the repository is private, carries the `ci:proof`
label. Merge groups, validate pushes, dispatches and calls are not held by it.

**A failing `fast` gate cancels the run.** Every part starts as soon as what
it needs is there, so a green run waits for nothing. When one of the `fast`
part's own gates fails, `fast`'s last step says so as a job output, read from
the part's `gates.tsv` after its upload, and `proof.yml` › `cancel` cancels the
run (`gh run cancel`), as `release.yml` › `artifacts` does on a failure a rerun
would repeat: a red `fast` gate is never a passing proof, because its unit
gate exits 0 when every failure is a quarantined one and the merger fails the
proof on any other red gate of it. `cancel` is a job of its own because
`fast` runs the candidate's code, which could change what a later step of
`fast` runs (`$GITHUB_PATH`, `$GITHUB_ENV`): `cancel` checks out nothing, runs
nothing of the repository and alone holds `actions: write`; a forged output
could only cancel the run that forged it. A `fast` that failed in a setup
step, so that its part never ran, or that stopped before any gate (a
prerequisite absent), says no gate failed and cancels nothing: that one job
may run again (§7.1), and its shards keep their results. The `proof` job
still runs, on `always()`, and fails on the failing gate; each shard the
cancel stopped is a part with no result that no rule lets run again (cancelled
with no running test named in its job log, or a test running when it
stopped), never a lost runner or a setup failure, and the run concludes
`cancelled`. Both callers grant `actions: write`, because a called
workflow's job never gets more than its caller grants; the nightly tier has
no `fast`. A pull request from a fork skips `cancel`: its head repository is
not this repository and the token is read-only whatever the workflow asks, so
it could never cancel; the shards run to their end, as before. On a Dependabot
pull request in this repository the guard skips `cancel` unless the `ci:proof`
label is present; with the label the Dependabot run's token is read-only too,
so `cancel` runs and fails to cancel, and the shards run to their end. A proof a
label started runs as whoever added the label, so there it can cancel. A green
run's wall clock is unchanged; what a cancel
saves is the runner time the shards had left when `fast` ended (§11.5).

| Job | Runs | Uploads |
|---|---|---|
| `proof.yml` › `base` | decides the base: `proofrun base-ref` maps the ref to its base branch or tag (`develop` for `develop`, `validate/full/**` and any other branch; for a release candidate or tag, `develop` when its commit is on `develop`'s first-parent history, otherwise its series' base tag), and a pull request or merge group whose target is not `develop` fails, "a pull request lands on develop"; then a pull request's first parent, which must be an ancestor of its head ("update this branch") unless `MERGE_GATE_MODE` is `queue`; a merge group's base; a validate push's first parent; a dispatch's input | nothing; job outputs |
| `proof.yml` › `plan` | compiles and lists the packages; writes both plans; decides observability | the plans, the listing, the base lists |
| `proof.yml` › `build` | builds every activity image once as an OCI layout and records its digests | the layouts and `images.tsv` |
| `proof.yml` › `fast` | lint, build, unit (no `-short`), vet-integration, UI type-check and unit, the alerts gate; its last step says whether one of its gates failed (`failed_gate`) | one part |
| `proof.yml` › `cancel` | only when a `fast` gate failed: cancels the run, from a job that checks out and runs nothing of the repository and alone holds `actions: write` | nothing |
| `proof.yml` › `race` | the race gate (§2.3), on a runner of its own; the full and release tiers | one part |
| `proof.yml` › `race-repeat` | the nightly race repeat (§2.3); the nightly tier alone | one part |
| `proof.yml` › `fuzz` | the nightly fuzz lane (§2.3), `FUZZ_BUDGET` shared by its targets; the nightly tier alone | one part, with the crashers it found |
| `proof.yml` › `integration` | one matrix entry per shard: its own Temporal, store, registry and images | one part per shard |
| `proof.yml` › `ui-e2e` | one matrix entry per UI shard: its own stack and file list; the pinned browser image pulled, the host's Chromium installed only where the shard's files drive it (§2.1) | one part per shard |
| `proof.yml` › `activity-fixture` | one matrix entry per activity (`shell`, `json`, `git`, `template`, `http`): `make -C images contract` | one part per activity |
| `proof.yml` › `observability` | in every full and release proof (the plan records `observability_required`); its `observability stack` step starts the profile and waits up to 3 minutes until the Collector, Loki, Tempo and Prometheus answer ready, the readiness `proof.sh` requires | one part |
| `proof.yml` › `proof` | `if: always()`; downloads every part and GitHub's job records; runs `proofrun merge`; writes the summary | the merged `proof.json` and ledgers |

`proof` is the required check of the proof; `pr-title.yml` › `pr-title`, below,
is the one other required check. `proof`'s last step judges each tier by its
own rule: a full proof must say `result: pass` and `merge_eligible: true`; a
release proof must pass `proofrun verify -release -proof DIR` against the
commit the job checked out, the rule `release.yml` › `verify` applies; a nightly proof
must say `result: pass` and `eligible_but_for_tier: true`, a pass with every
identity rule held and its tier the only thing it is not. The last step reads
the tier from `proof.json` and dispatches on it, so the full branch alone
requires `merge_eligible`, and any other tier fails. No job or step of these
workflows sets `continue-on-error`, and every `upload-artifact` step of
`proof.yml` runs `if: always()`, so a stuck shard still leaves its part. A
skipped required job reports success, which is why
`proof` runs on `always()` and nothing else, and why on a draft, on a Dependabot
pull request without `ci:proof`, or without it while private, it fails with the
reason instead of skipping.

**A Dependabot pull request's proof waits for the `ci:proof` label.** Until
someone adds it, the guard skips every job and `proof` fails, naming the label,
so the pull request cannot merge; that red check is the waiting state. Nothing
else changes for any other pull request. Adding the label starts the proof on
the current head, and every new head of a labelled pull request is proved by
`proof.yml`, because the label is still there. A label added while the branch
lacks `develop`'s tip fails `base` with "update this branch", as any pull request
does; `@dependabot rebase` pushes a head that is then proved. `proof.yml` itself
never takes `labeled`: that event fires for any label of any pull request, would
land in its concurrency group, cancel a running proof and report the required
check again. `proof-label.yml` takes it instead:

| Job | Runs |
|---|---|
| `proof-label.yml` › `prove` | only when the label just added is `ci:proof`, Dependabot opened the pull request, a person added the label and it is not a draft: calls `proof.yml`, tier full. A call and not a dispatch, because GitHub's required-checks documentation counts a workflow job's check only from `push`, `pull_request`, `pull_request_review`, `pull_request_target`, `deployment` and `deployment_status` runs. Its concurrency group is the pull request's, so a new push supersedes it |
| `proof-label.yml` › `verdict` | on that same event, on `always()`, under the name `proof`: this is the required check, and it passes only when the called proof's `verdict` step succeeded (`proof_verdict`), not when the called job did. On any other label it is skipped under another name, so it never answers for the required check |

Adding a label takes triage access or more, so anyone who can start this can
also merely spend runner time on a real proof; a proof's result is still real
whoever asked, and merging still takes write access and any review the ruleset
requires. A bot's label starts nothing here, though `proof.yml` honours the label
on the next new head whoever added it, so `.github/dependabot.yml` must never
add it: its entries would add it to every pull request. An unlabelled pull request has one other way to a green
`proof`: a real proof of its exact head, by a push of that commit to
`validate/full/**`, which takes write access. A "Re-run" of the failed run does
not start it: a re-run keeps its event's old labels, so `proof` fails again, and
because that newer red check replaces the one before it, doing so after the
labelled proof passed can turn a green head red. Add the label again to prove it.

`pr-title.yml` is not part of the proof. Its one job is a required check, because
a pull request's title becomes the subject of the squash commit that lands it
(§6):

| Job | Runs |
|---|---|
| `pr-title.yml` › `pr-title` | `proofrun pr-title -title`, on every pull request's opening, title edit and new head; a required check attaches to a head, so no path filter narrows it. On a merge group it passes and reads nothing: the title was checked on its pull request, and the merge group still needs every required check to report. The title reaches it through `env:`, and a refusal quotes it, so it cannot begin a line of the log |

`ci.yml` holds no required check:

| Job | Runs |
|---|---|
| `ci.yml` › `check` | `make check` on every push, except to a Dependabot branch, and every pull request: no Docker, no Temporal |
| `ci.yml` › `vuln` | `make vuln` (the pinned `govulncheck`) on every push, except to a Dependabot branch, and every pull request. It reads the vulnerability database over the network, so it is a job of its own and in no proof gate: a network failure cannot fail a proof |
| `ci.yml` › `proto` | `make proto-breaking` on every push, except to a Dependabot branch, and every pull request: `buf breaking` of the proto contract against origin's release tags in the tree's history, under `buf.yaml`'s `WIRE_JSON` rules, by the buf `tools/buf` pins. It checks out every tag. The same check is the full proof's `proto` gate and part of `make merge-check` |

`podman.yml` is not part of the proof and holds no required check; it runs the
runtime-facing suites on Podman, OrkStack's second engine
([DEPLOY.md](DEPLOY.md), "Running on Podman"), on `ubuntu-26.04`, whose image
ships Podman 5:

| Job | Runs |
|---|---|
| `podman.yml` › `podman` | on a push or pull request that touches `internal/orker/`, `cmd/orker/`, `orkctl task run`, `test/fixtures/` or the workflow, at 05:41 UTC every day, and by dispatch; one job per shape: `rootless-cli` (the podman CLI as the runner's user, `ORK_DOCKER_CLI=podman`), `rootful-cli` (the podman CLI as root through `sudo`) and `rootful-socket` (the docker CLI against the rootful Podman socket, the release image's shape). Each runs `scripts/integration.sh ./internal/orker` and the Bash activity contract fixture; the CLI shapes also run `./cmd/orker` and `orkctl task run`'s tests. The socket shape runs `internal/orker`'s runtime tests only: its image-policy tests start a plain-HTTP registry on a port chosen at run time, which the docker CLI cannot tell Podman to trust. A rootless runner that cannot start a container (AppArmor's restriction on unprivileged user namespaces) fails that job and says so in its summary; a rootful job names its `sudo` in its summary, boots the real `orker` on the runner's AppArmor profile and fails unless its boot probe refuses it (a container's init cannot signal its workload there), applies the fix of DEPLOY.md "Rootful Podman under AppArmor" and fails unless the `orker` then boots, and, when it fails, prints the kernel's AppArmor denials. Docker hosts the stack the suites use; Podman is only the engine under test |

`kind-orker.yml` is not part of the proof and holds no required check; it runs
`scripts/kind-orker.sh` on `ubuntu-24.04`, which makes a throwaway kind
cluster and runs `scripts/k8s-orker-check.sh` against it: the check an
operator runs against a cluster of their own before trusting the Kubernetes
Orker bases ([DEPLOY.md](DEPLOY.md), "Orkers on Kubernetes"):

| Job | Runs |
|---|---|
| `kind-orker.yml` › `kind-orker` | on a push or pull request that touches `deploy/kubernetes/`, either script, `internal/orker/`, `cmd/orker/`, the source build (`deploy/source/`), the release `deploy/Dockerfile`, the shell or file activity, or the workflow, at 06:29 UTC every day, and by dispatch. It first lifts the runner's AppArmor restriction on unprivileged user namespaces, which the rootless engine the script measures needs, and records the kernel and that setting in its summary. The script pins every tool: kind's and kubectl's release binaries by SHA-256, the node image and crane's image by digest. The check refuses a missing prerequisite with exit 77 before it deploys anything, so on kind a refusal fails the lane like a failed check. Both shapes run artifacts, both network modes, a cancel, the Orker's declared capacity, the per-task cap (a task above it refused at submit, one at it run with it as its limit), an out-of-memory task and a pod deletion; the Orker must refuse a mismatched work root, the user-namespaced engine must refuse to start without its RuntimeClass, and Docker's rootless engine must be seen to drop a container's limits. Its summary names the check that failed and the last of the namespace's and the cluster's state then; the artifact `kind-orker-<run>-a<attempt>` holds both scripts' logs, the check's evidence and that state in full, without the throwaway cluster's kubeconfig or the registry's keys |

`nightly.yml` holds nine jobs, scheduled at 05:17 UTC on the default branch:
`nightly.yml` › `nightly` runs the nightly tier, `nightly.yml` › `vuln` runs
`make vuln`, `nightly.yml` › `vuln-js` runs `make vuln-js`,
`nightly.yml` › `vuln-images` runs `make vuln-images`,
`nightly.yml` › `release-notes` runs `make release-notes-check`,
`nightly.yml` › `cdi-hook-table` runs `go run ./internal/orker/cmd/gencdihooks -check`,
`nightly.yml` › `quickstart` runs `scripts/quickstart-smoke.sh`,
and `nightly.yml` › `examples` runs `scripts/quickstart-smoke.sh --examples`.
`vuln` is independent of the proof: it reports only the known vulnerabilities
whose vulnerable code the module can reach, and a new one fails the run, which
is a regression on `develop` like any red nightly (§6). The fix is to bump the module it names to the fixed
version (an exact one, §11.1 of `AGENTS.md`) and prove that change like any
other; `go tool govulncheck -show verbose ./...` lists the ones the code cannot
reach, which fail nothing. It scans `images/sources`, the first-party source
images' module, the same way. The one exception is `test/tools/temporal-authz`, a
test tool no release publishes and no binary links: `make vuln` scans it
report-only, printing its findings in full and failing only when the scan
cannot run, while GO-2026-6974 stays open there (every released Temporal
server needs `go.opentelemetry.io/otel/log` v0.20, which holds OpenTelemetry
at 1.46; the fix is in 1.47). It fails like the main module again once the
Temporal server moves to `otel/log` v1 (the Makefile's `vuln` says so).
`vuln-js` and `vuln-images` are the vulnerability scan's other two lanes, each
independent of the proof like `vuln`, and each reads an advisory database over
the network, so neither is in any proof. `vuln-js` runs `bun audit` over
`ui/bun.lock`, which installs nothing: it lists every
advisory and fails the run on one of high or critical severity. It audits the
development dependencies too, because Svelte and SvelteKit, which the UI lists
there, compile into the bundle `ork` serves. The fix is the version
`bun audit fix` names, in a pull request proven like any other. Where no
published version fixes an advisory (`bun audit fix --dry-run` says so), the
user may approve a waiver in `deploy/bun-audit.yaml`, the twin of
`deploy/grype.yaml`'s: one advisory, by its GHSA id, in one package named by its
exact name, the versions and directories it is found in, with a reason that
opens with a review-by date at most 30 days ahead. `make vuln-js` passes each
one to `bun audit --ignore` in the run that fails, while its listing still
shows every advisory. No test refuses a waiver of another shape or one past
its date: review does, and the waiver is removed when the fix ships.
`vuln-images` builds what a release of the commit publishes — the `ork`,
`orker` and `orkctl` images and every activity image — for linux/amd64 as
`release.yml` › `artifacts` builds them (`make dist`, `make release-images`,
on the BuildKit image `release.yml` pins), and scans each OCI layout with the
Grype image `deploy/grype-image.txt` pins by version and index digest, run
with no capability, no new privilege and a read-only root, by the policy
`deploy/grype.yaml` states. A
vulnerability with a fixed version, of high or critical severity, in an image's
OS packages or in a third-party binary it carries (the `orker` image's docker
CLI, the template activity's gomplate) fails the run; a fixed one of lower
severity is listed and fails nothing; one with no fix is not listed, since no
pull request can act on it. A database Grype could not check for an update
fails the scan too. The Go modules of OrkStack's own binaries are
`vuln`'s, which judges them by reachability, so the scan sets them aside
(that list must name the binaries `deploy/Dockerfile` copies; no test holds
it). The fix is to move the base image's
digest, the package's pin or the bundled binary's version the report names.
Where a bundled binary's latest
release still carries the vulnerability, the user may approve a waiver in
`deploy/grype.yaml`: one vulnerability, by its GHSA or CVE id, in one package
named by its exact name, version, type and location, with a reason that opens
with a review-by date at most 30 days ahead. No test refuses a waiver of
another shape or one past its date: review does, and the waiver is removed
when the fix ships. Dependabot does not read
`deploy/grype-image.txt`, so the scanner is bumped by hand. A red `vuln-js` or
`vuln-images` is a regression on `develop` like any red nightly (§6).
`release-notes` holds every published `vX.Y.Z` release to its section of the
commit's `CHANGELOG.md`: the release's body above its image footer (the `---`
rule and the Images heading) must be `dist notes -version vX.Y.Z` of that
section, line endings aside, and a release that differs fails the run, naming
the version and the first line that differs. It reads the releases with `gh`
over the network, so it is in no proof. On `develop` it checks every published
release, backports included; on any other ref (a release candidate) it checks
only the published tags that are ancestors of the commit, so a backport's tree,
which lacks the newer series' sections, passes, and `release.yml` › `validate`
checks the rest. A `gh` that fails or answers with anything but a JSON list, and
an ancestry `git` cannot answer, fail it: only an empty list passes as "no
release". A red `release-notes` is a regression
on `develop` like any red nightly: the fix is `make release-notes-publish
VERSION=vX.Y.Z` (§10, "Write the release notes"), never an edit of the release
on GitHub.
`cdi-hook-table` holds the table of NVIDIA's `nvidia-cdi-hook` builds an
Orker accepts (`internal/orker/cdi_hook_table.go`) to NVIDIA's signed package
repository: the generator verifies the repository's key by its pinned
fingerprint, the signed metadata and every package's digest, and fails when
the table differs from what that derives. It reads the repository over the
network, so it is in no proof. Its GitHub-runner time is unmeasured until its
first run.
`TestIntegration_NVIDIAEmulation` runs every build of `nvidia-cdi-hook` the table
lists for the host's arch as a CDI spec's real hook in a rootful dind, with the
audit's resolution, drift, reload and default-runtime cases. The binaries are
not committed. Every run that holds the test (a local full or pre-release proof,
the one CI part whose plan holds it, and `scripts/integration.sh`) first
runs `scripts/nvidia-emulation.sh`, once its other prerequisites are present. It
runs `scripts/nvidia-hooks-cache.sh`, which keeps them in
`~/.cache/orkstack-nvidia-hooks/<sha>` (`<sha>` is the SHA-256 of
`internal/orker/cdi_hook_table.go`, so a changed table is a new directory), and
the caller exports that directory as `ORK_TEST_NVIDIA_HOOKS`. A miss is fetched by
`scripts/nvidia-hooks-fetch.sh` through `gencdihooks -fetch` (the pinned key, the
signed metadata and the package's signed digest) into a temporary sibling and
renamed into place, so a killed fetch leaves nothing that looks present. A hit
is trusted no more than a fetch: every binary is hashed against the table's own
SHA-256 on every run. A repository that cannot be reached is a missing
prerequisite (exit 77, nothing written); a binary that is not the table's fails
the proof (exit 1). Only a connection or timeout, a 5xx or a 429 count as the
repository being unreachable; a 404 or 403 for a file its signed metadata names,
a certificate nobody trusts, a redirect to another host, or a toolkit build the
signed metadata no longer lists, fails the proof, so a
build NVIDIA delists reds every proof until the table is regenerated (the
nightly `cdi-hook-table` job flags it first). The same step pulls the three images
the test's dind needs, by their digests (`scripts/cdi-dind-images.sh --pull`), since
the test itself never pulls: a registry or engine that could not be reached is a
missing prerequisite (exit 77), and a digest that is not there or is another fails
the proof (exit 1). Under the integration gate `ORK_REQUIRE_INFRA=1` makes the
test fail, not skip, were the variable ever unset.
`quickstart` is independent of the proof too: it runs the README's Quickstart
as written on a clone of the commit, where the root `compose.yaml` builds the
stack from source, and checks that a run of `each_fan_out` succeeds and that
the engine serves the UI's build, not the placeholder, on its own port
(`make quickstart-smoke`). No proof gate runs that path, and
`release.yml` › `artifacts` runs it only before a release, so this job is what
finds a break on `develop` within a day: a directory the source Dockerfile copies
that `deploy/source/Dockerfile.dockerignore` does not admit, a Go or UI build
that fails in `deploy/source/Dockerfile`, a `compose.yaml` key the runner's
Compose refuses, or a stack that never turns healthy. It needs only what the
runner image has (Docker with Compose, git, curl and python3), and a failure
is a regression on `develop` like any red nightly (§6).
`examples` does the same, then runs every shipped example on that stack as a
reader does: applied, submitted with no inputs, ending where
`examples/README.md` says (`make examples-smoke`). The merge gate runs them
against stand-ins for those services (`TestIntegration_ExamplesRunWithNoInputs`);
this job is the one that reaches the real ones, `httpbin.org` and `github.com`, so
no proof runs it and `release.yml` does not require it. A failure here is a
regression on `develop` unless the job's log shows that one of those services
was down.
`release.yml` holds seven jobs. It publishes only when it is dispatched on a
release candidate, the branch `validate/release/vX.Y.Z` (§10, "Make a
release"), or on a release's tag `vX.Y.Z`, which is the one way to finish a
release whose run failed after tagging (§10, "Finish a failed release"); on any
other ref a dispatch is a dry run. A candidate dispatch names its `version`,
which must be the branch name's, and may name `abandon` (tags to abandon, §10,
"Abandon a tag") and `accept_lost` (paths the develop-first check accepts by
name); a tag run takes its version from the tag and refuses any `abandon`.
`validate` and `publish` refuse a second attempt of a run (`github.run_attempt`
above 1), naming the tag dispatch. The model behind the checks is
`AGENTS.md` §11.3, "Releases":
`release.yml` › `validate` runs first on every
dispatch, before anything is built, and runs `proofrun release-check`. It
refuses a version that is not `vMAJOR.MINOR.PATCH`, refuses a
version whose `X.Y` the
built-in activity catalog does not name, which CHANGELOG.md has no
`## [X.Y.Z]` section for, or whose CHANGELOG.md still holds entries under
`## [Unreleased]` (`dist check`, `dist notes`), and decides from the
repository's tags whether the release is the latest (`dist order`): a release
below a released tag of its own `X.Y` is refused, because it would move the
`X.Y` image tag back, and a backport to an older series is released but never
marked the latest. Then it checks, naming the remedy of each refusal:
(1) on a candidate run, that no tag of the version exists, and on a tag run,
that the tag is annotated and matches the ref; (2) that the candidate is a
commit on `develop`'s first-parent history at the highest version, or
cherry-picks of `develop` commits, each with its `Cherry-picked-from:`
trailer, on its series' newest tag, at that tag plus one, in a supported
series (v0.4 on); (3) for the highest release, that no other release is in
flight (a highest tag that `main` cannot reach and that has no published
GitHub release: "dispatch `release.yml` on that tag") and that merging the
candidate into `main`, and into every stranded tag, changes nothing but
`CHANGELOG.md` and the paths named in `accept_lost` (the develop-first
check); (4) that the candidate holds every `develop` commit any tag of an
older series shipped, abandoned tags excepted (the carry check); (5) that its
own CHANGELOG section, and those of the published releases it descends from,
equal `develop`'s; (6) that the latest flag is true exactly for the highest
release; (7) that no other `release.yml` run on a candidate or a `v*` tag is
in progress or waiting; and (8) for a picked release, it replays the picks
onto the base and lists in the approval summary every path where the result
differs from the candidate, with its diff. It outputs `main`'s SHA and a
digest of every `v*` tag, which the tag step compares before it pushes. On a
tag run whose GitHub release is already published, it runs only check 1, and
`release-main` alone runs after it;
`release.yml` › `gate` runs the release tier, on hosted 4-vCPU runners, whose wall-clock budgets are scaled to their CPUs (§12); `release.yml`
› `artifacts`, beside it and read-only, builds what the release publishes — `make dist` (the
archives and `SHA256SUMS`) and `make release-images` for linux/amd64 and
linux/arm64 as OCI layouts — runs `scripts/quickstart-smoke.sh --release
--layouts` on them (the root `compose.yaml` on those images, by digest; the
script resolves a relative `--layouts` to an absolute path before docker
mounts it), and
runs `scripts/quickstart-smoke.sh` (the README's Quickstart as written, on a
clone of the commit, built from source) before it uploads anything.
It restores no cache, and runs QEMU's installer and BuildKit from images
pinned by digest in `with:`, which Dependabot does not see, so those two pins
are moved by hand, with proof.yml's build job, which runs the same BuildKit. GitHub cancels no
sibling job, so `artifacts` stops the run itself, from its last step
(`gh run cancel`, the one step given its `actions:
write`), but only when one of its own build, smoke or verification steps
failed — the archives, the images, either smoke, or the checksums, notes and
image list (each named by `steps.<id>.outcome`), which a rerun on the same
commit would only repeat. A failure in its checkout, its Go, QEMU or buildx
setup, or its upload, which a lost or flaky runner explains, cancels nothing:
the gate runs on, and "Re-run failed jobs" once the run completes re-runs
`artifacts` and the jobs that need it, never the gate. The gate cancels the
run only from its own `cancel` job, on a failing `fast` gate no proof excuses
(above). A rerun-eligible part (a lost runner or a setup failure, §8,
`AGENTS.md` §11.2) is answered by re-running that part alone. "Re-run failed jobs" on a run `artifacts` cancelled re-runs
the failed job and every cancelled one, the gate included. Such a re-run can
complete the proof, but it never publishes: `publish` refuses a second attempt
of a run, so the release is dispatched again (§10, "Finish a failed release").

`release.yml` › `verify` waits for both and runs `proofrun verify -release` on
the gate's proof for the exact commit, so a proof that does not verify never
asks for the approval.
`release.yml` › `nightly`, only on a candidate or tag run (on any other ref a
dispatch is a dry run), waits for both too, so a nightly dispatched on the
candidate branch just before the release (about two hours, against the gate's
and the multi-arch build's two to three) has finished by then; it refuses a
commit whose nightly did not pass. It finds the newest `nightly.yml` run,
scheduled or dispatched, whose head is this exact commit (`gh run list
--commit`, on any branch); while
that run is still queued or in progress it polls once a minute, up to 60
times, and then refuses with a message to re-run the job once the nightly
completes. It downloads the completed run's newest unexpired
`proof-<run>-a<n>` artifact and judges it with `proofrun verify -commit SHA
-nightly DIR -nightly-jobs FILE`: the rule `make merge-check NIGHTLY=`
applies (a passing nightly proof, eligible but for its tier, clean, of this
commit's tree), plus the conclusions of the run's `vuln`, `vuln-js`,
`vuln-images`, `release-notes`, `cdi-hook-table` and `quickstart` jobs, which
the proof does not hold, so a release is refused while any published release's
notes differ from its `CHANGELOG.md` section, or while the table of NVIDIA's
CDI hook builds (`internal/orker/cdi_hook_table.go`) no longer matches NVIDIA's
signed repository. No
nightly run of the commit, or one that kept no proof, is a refusal that says
to dispatch one; re-running the job after that nightly passes finishes the
release.
`release.yml` › `publish` runs only on a candidate or tag run, after `verify` and
`nightly`, in the `release` environment, whose required reviewers approve it
once: one job, so one approval, and a dry run never asks. Before anything leaves it,
it checks that the gate's proof is a passing release proof of this commit,
that the assets are exactly what the artifact's `SHA256SUMS` sums and match
it, that the image list names each of the nine images once, that each layout's
index names that digest, and that its bytes hash to it and list linux/amd64
and linux/arm64, that the release page names each image by that digest, and
that the signing config is `deploy/cosign-signing-config.json`'s, which names
no service; it signs `SHA256SUMS` with the release key, with no network, into
cosign's bundle `SHA256SUMS.sigstore.json`, verifies that bundle with the
committed `deploy/cosign.pub`, and writes its signature alone to
`SHA256SUMS.sig`, which openssl verifies, so a missing key, a wrong password or
a key that is not that file's pair stops it before the tag or any image is
out. Its tag step then runs under the concurrency group `release-publish`,
which every release shares: it compares `main`'s SHA and the digest of the
`v*` tags with what `validate` read and refuses on any difference, reads the
repository's GitHub releases (drafts included) and refuses, on a tag run, any
release of the version and, on a candidate run, an abandoned tag that has a
release, is not above `main`'s release or is reachable from `main`. On a
candidate run it pushes the annotated tag on exactly the dispatched commit,
with git and a token of the release's GitHub App (the ref created, never moved;
a missing secret or an unusable token fails the job, with nothing out and no
fallback to the API); a tag run pushes no tag. A refusal tags nothing, and its
remedy is a new dispatch. It then pushes each layout to
`ghcr.io/orkstack/<image>` byte for byte
(`skopeo copy --all --preserve-digests`, from the image
`deploy/skopeo-image.txt` pins) under `X.Y.Z`, checks each digest after the
push, overwrites an `X.Y.Z` that a failed attempt of the version left (no
GitHub release announced it) only on a tag run, and on a candidate run takes
an image tag for absent only when the registry answers "manifest unknown" or
"name unknown" (any other failed read stops the push), signs each image
by its digest (cosign, from the image `deploy/cosign-image.txt` pins, under
that signing config and with no deprecated flag, so it writes cosign 3's
bundle, which OrkStack's verifier reads, and nothing in a public
transparency log), verifies each signature by digest with
`deploy/cosign.pub`, reads back every signature the registry holds for each
digest (`cosign download signature`) and refuses one that is not a bundle or
that records a transparency-log entry (ghcr.io can lag behind a push, so both
reads are tried up to 7 times, waiting 5, 10, 20, 40, 60 and 60 s between them,
195 s in all, and then fail with cosign's own error: a signature that never
appears is never success; `internal/dist/release_retry_test.go` proves the
bounded failure, and only a release run exercises it against ghcr.io; only
whether a signature shows yet is waited for, so the bundle check runs once on
one read), moves `X.Y` to each image only once
every one is signed and verified (so a deployment that follows `X.Y`, as the
built-in catalog does, never meets this release's images unsigned), and only
then creates the GitHub release (`gh release
create --verify-tag`, marked the latest when `validate` said so, never a draft
or a pre-release, so `releases/latest/download/` names the newest release),
with `SHA256SUMS.sig`, `SHA256SUMS.sigstore.json` and `cosign.pub` beside the
archives. `validate` refuses a dispatch whose `deploy/cosign.pub` is not
committed, and the `--release` smoke signs every image with a throwaway key by
the same image, command and signing config, reads its bundles back the same
way, and runs an Orkflow in a namespace
that requires that key. `verify`
downloads the gate's proof by the name the gate outputs, and `publish` the
build by the artifact id `artifacts`' upload step reported, never by a name;
`artifacts` keeps its upload 7 days, so the approval must come within them.
`publish` checks out nothing and runs no repository code; it holds the only
`packages: write` and the only `contents: write`, and its environment alone
holds the signing key and the tag App's private key. `verify`'s checkout keeps
no credential and fetches the whole history and every tag, so the proto binding
resolves the proof's recorded release tags locally; no step that runs repository code holds a token; in `publish`
only the steps that push images, sign them, move `X.Y` and release are given
the job's token, only the two signing steps the signing key, which cosign reads
from the environment (`env://COSIGN_PRIVATE_KEY`), never from a file, and only
the step that checks the App's secrets and the action that mints its token those
secrets (`actions/create-github-app-token`, pinned by commit). That token, for
this repository's contents alone, reaches only the tag step, which holds no job
token, drops it from its environment before git starts, and gives git a masked
header in git's environment, never in a file or on a command line; the step
right after it revokes it (`DELETE /installation/token`, authenticated as the
token itself), however the tag step ended; the release token and
`release-main`'s token are revoked the same way right after the one step each
serves, and every mint skips the action's own revoke at the job's end. Every one takes a
concurrency group named from the kind of run and the validated version, so two
dispatches of one version and kind run one after the other, and a dry run
never cancels a real run's pending job, and the tag step and `release-main` share
`release-publish`, so releases publish one at a time. A run waiting for its
approval holds that group: an approval left waiting blocks every other release
until it is cancelled, or until GitHub's 30-day timeout. A dry run builds,
smokes, proves and verifies, and publishes nothing; a run whose approval is
rejected publishes nothing either.

`release.yml` › `release-main` is the one job that moves `main`. It runs after
`publish` succeeded, or on a tag run whose release is already published, in the
`release` environment under `release-publish`, so it waits for an approval of
its own; until it is approved the new tag is stranded, and a highest
candidate dispatched meanwhile is refused by its tag step once `main` moves.
Approve it before dispatching the next highest release. It moves `main` only
forward in version: when the tag is above every tag `main` reaches and every
published tag, it fast-forwards `main` to the tag's commit when that descends
from `main`, and otherwise pushes a merge `chore(release): vX.Y.Z` whose
parents are `main` and the tag's commit and whose tree is exactly the
release's. A backport, or a release a higher one overtook, succeeds without
pushing, and so does a release below any `v*` tag, published or not: only the
highest release moves `main`. It runs `proofrun release-main` in a fresh bare repository that
fetches without blobs, with the App's token (`contents`, `workflows`), and
prints `moved: fast-forward`, `merge` or `none` with the reason. Never add
`required_linear_history` to `main`: after the first out-of-band patch, later
releases reach `main` by such a merge.


No `run:` step splices a workflow input or an event field into its shell; each
reaches the step through `env:`. Every action outside this repository, in
every workflow and composite action, is pinned by the full 40-hex commit SHA
of a release of its latest major, with that release in a comment on the same
line (`uses: actions/checkout@<sha> # v7.0.1`): a tag can be moved to other
code, and a step that runs a moved action in `release.yml` › `publish` could
read the signing key. One action is one commit and one release in every file.
No test holds these rules: review is what keeps them. Go, Bun, Node and
cosign are pinned to exact versions. Dependabot moves them, the SHA and its
comment together, one pull request and one proof at a time; its
github-actions entry reads `.github/workflows` and the composite actions
(`.github/actions/proof-host/action.yml`,
`.github/actions/proof-fetch/action.yml`,
`.github/actions/registry-mirror/action.yml`).

**Workflow files and token trust boundary.** Workflow YAML and the composite
actions under `.github/` are trusted, maintainer-reviewed code; `.github/` is
in `.github/CODEOWNERS`, and the `gate-files-owner-review` ruleset requires a
code-owner approval for a change to them on `develop` once applied (§12). A
pull request that changes `.github/workflows/` or `.github/actions/` is outside
the threat model for the tokens a run receives. The callers of `proof.yml`
pass no secrets. A pull request from a fork receives a read-only,
permission-downgraded `GITHUB_TOKEN` whatever a job asks; `proof.yml` ›
`cancel` is skipped when `github.event.pull_request.head.repo.full_name` is
not this repository (it could never cancel with a read-only token), and on a
same-repository pull request (or a trusted push, merge group, dispatch or call)
it holds only `actions: write`, checks out nothing and runs no repository
code, so a forged output could only cancel the run that forged it. A
Dependabot pull request in this repository gets a read-only token too: its
`cancel` job is skipped unless the `ci:proof` label is present, and with the
label it runs and fails to cancel. The composite `proof-fetch` action is repository code
from the checked-out tree and receives the job's `github.token` with
`actions: read` for artifact fetches (`gh run download`); image and URL
fetches pass no token. On a same-repository pull request its author already
has write access, and on a fork the token is read-only. Replacing the token
path in `proof-fetch` would mean moving artifact downloads to a pinned
external action or out of repository code, losing its bounded two-attempt
retry and setup log; the residual boundary is therefore the trusted,
reviewed workflow and local composite actions, not shell- or
candidate-code-free token handling in `proof-fetch` or `cancel`. The proto
gate's two steps in `base` and the merge-time base-set step are token-free
and run no network command.

The composite action `.github/actions/registry-mirror` makes a hosted
runner's Docker daemon pull Docker Hub images through `mirror.gcr.io`,
Google's public cache of Docker Hub, because Docker Hub limits anonymous
pulls per IP and a hosted runner's address is shared. On a miss the daemon
pulls from Docker Hub itself, and a pull by digest is verified against that
digest either way. It merges the mirror, and a DNS server where it is given
one, into `/etc/docker/daemon.json`, restarts the daemon, and fails its step
unless `docker info` lists the mirror. Every job that starts a container, a
builder or a pull runs it before anything else of Docker's
(`TestWorkflows_DockerHubPullsGoThroughTheMirror`, which also reads the
Makefile targets a step runs): right after the checkout in `proof.yml`'s
build, fast and observability parts, `ci.yml`'s proto, `nightly.yml`'s
vuln-images, quickstart and examples, `kind-orker.yml`, and `release.yml`'s
artifacts; and through `proof-host`, which runs it with its DNS before
anything of Docker's, in `proof.yml`'s integration, ui-e2e and
activity-fixture parts and in `podman.yml`. A job restarts the daemon once:
`docker.service` may start 3 times in 60 seconds, the runner's boot among
them, and a second restart that failed at once in a nightly is consistent
with that limit. The action clears that count before its restart, and a
restart that fails prints the unit's status and journal into the step's log.
`proof-host` then resolves `host.docker.internal` in a container, which shows
the DNS took effect. Two pulls of `kind-orker.yml` do not reach the runner's
daemon and so not the mirror: the rootless Docker engine's image, which the
kind node's own containerd pulls, and the alpine that engine runs. Each buildx
builder reads the mirror in its `buildkitd-config-inline`, and `podman.yml`
names it in Podman's `registries.conf`
(`TestWorkflows_TheMirrorIsKeptAndVerified`).
`release.yml`'s publish job runs only images from ghcr.io and quay.io and
does not use it. A self-hosted runner's daemon is its owner's, and the action
leaves it alone (CONTRIBUTING.md, "Linux hosts").

The composite action `.github/actions/proof-host` installs the host setup a
stack part needs: Docker images cached, the Temporal CLI, cosign, and the
Linux `host.docker.internal` name. It is proof-host setup, never Orker
behaviour. Nothing in it leaves the runner except through `proof-fetch`: the
stack images the cache did not load are pulled through it (the compose file
pins each by digest, and the stack then starts with `--pull never`, so a
missing image is an explicit failure and never a stall), cosign v2.6.5 is
downloaded through it as the release's linux/amd64 binary and kept only if it
hashes to the SHA-256 the release's `cosign_checksums.txt` lists, the cosign
image `deploy/cosign-image.txt` pins (which the bundle interop test runs with
`--pull never`) is pulled through it when the daemon lacks it, and the one
container the action runs from Docker Hub, the first-party images' alpine by
digest, is bounded with `timeout`.
Its fetches run inside the caller's `proof host` step, which has a limit of
10 minutes of its own.

The integration part also asks it for the usb-serial test device
(`usb-serial: "true"`), CONTRIBUTING.md's "The usb-serial test device" for
the runner's one boot: it loads the `usbserial` driver, checks that
`/proc/devices` lists character major 188 (`ttyUSB`), makes the node
`/dev/ttyUSB199` (188:199, no adapter behind it) and gives it to the runner's
group, mode 0660, for the device-profile integration tests to pass to a
container, and makes `/dev/ttyUSB198` (188:198) owned by the runner's user,
which the drift test alone moves to the `docker` group and back. Where the runner's kernel lacks the module, it installs
`linux-modules-extra` for that kernel from the runner's own Ubuntu archive,
each `apt-get` bounded to 5 minutes: the one fetch of the action that is not
`proof-fetch`'s, because a kernel module comes from the archive that signs the
kernel. A runner that still lists no major 188 fails the step, and so the part
is setup-failed. The user approved this step on 2026-11-16, and the drift
node with it the same day.

The composite action `.github/actions/proof-fetch` is how every part job
fetches a run's own artifacts (the plan, the build, the proof job's parts),
how a `ui-e2e` job pulls the browser image, and how the proof host pulls its
images and downloads its one file: at most two attempts, the first bounded to
3 minutes and the second to 6 (`timeout` kills a fetch that makes no
progress), under a step limit of 10, so a stalled blob store or registry
costs a retry rather than the part, and a lost runner still fails within the
step. An artifact is fetched with `gh run download` on the job's own token
(`actions: read`), because `actions/download-artifact` has no limit of its
own and nothing to retry. An image is pulled only by digest, and a file is
fetched only over https to a path and kept only if it hashes to the SHA-256
the caller pinned: other bytes are a failed attempt. Every attempt is one
line in the runner's setup log, which the part step hands to
`scripts/proof.sh --part` as `--setup-log`; the part copies it to its
`setup.log`, `proofrun record` carries its lines (`-setup-log`) into
`part.json` (`setup`), and the merger lists every fetch that needed its second
attempt in `proof.json` (`setup_retries`) and under the README's Notes. A
retry is inside one attempt of a part: it is never a rerun and costs no
eligibility. A fetch that fails both attempts fails the step, before the
part: the job is then a **setup-failed** part (§7.1), which the merger lets
run again as a new part of the same tree (§8, §10). The action re-runs no job
and nothing continues on error. The runner starts the action's script under
`bash -e`, which would end it at the first failed command, so the script turns
errexit off. No test runs it.

## 6. The merge queue, the nightly tier and the pre-release gate

The required `proof` check has two modes:

- **queue-less (the default):** `proof` runs the real proof on the pull
  request, whose branch must contain `develop`'s tip, under the strict policy.
  GitHub squash-merges it and lands exactly the tree it tested.
- **merge queue (optional, organization-owned repositories):** `proof` runs on
  the merge group, and the queue lands that tree. The repository variable
  `MERGE_GATE_MODE=queue`, which only the enablement script sets, lifts the
  pull request's containment check, because there the merge group is what
  lands. It never makes `proof` trivial.

In both modes a pull request lands on `develop`: `base` fails, "a pull request
lands on develop", for a pull request or merge group into any other branch,
so nothing reaches `main` by pull request (`AGENTS.md` §11.3, "Releases").

**The full tier on `develop`, every day.** `full-develop.yml` runs the full proof on
`develop`'s tip at 11:43 UTC (clear of the nightly, which runs from 05:17 for
about three hours), on a schedule and by dispatch, only from `develop`. It is a
workflow of its own: two calls of `proof.yml` in one caller run share a run
id, so their artifacts, their job keys in the merger and `cancel` would
collide, and a failure would cancel the nightly and the release's checks. It
calls `proof.yml` once with `tier: full` and `base: ${{ github.sha }}`, the
commit it proves (`github.sha` is fixed for the run and its re-runs; the base
job would otherwise resolve `develop`'s tip when it starts), passes no secrets
and grants only `contents: read`, `actions: write` and `checks: read`. Its
verdict is its `proof.json`, judged as any full proof's. It is evidence about
`develop` only: it proves a tree that is already `develop`'s, and `merge-check
PROOF=` needs the proof's tree to be the candidate's and develop's tip to be both
the proof's base and the candidate's parent, so no merge accepts it for any
other tree; `release.yml` looks only at `nightly.yml` runs and the release
tier, so it holds no release. A red run is a regression on `develop`, cleared by
a later passing run, never by "Re-run failed jobs" outside the lost-runner and
setup-failed exceptions. A failing `fast` gate cancels the run, so a red run
may show as cancelled or failed: judge it by its `proof.json`. GPU-host tests
stay `host-deferred`. A scheduled run's `github.sha` is `develop`'s tip when it
was triggered, and the tier runs everything whatever the diff: with the base
the commit itself the diff is empty, so a change that selected tests by diff
would have to leave this run out. Cite a run only through the API
(`--workflow full-develop.yml --branch develop`, its `head_sha` an ancestor of
`develop`; a run of its former name, the full-main workflow, on `main`, is cited the same way
against `main`) and only with a `proof-<run>-a<n>` artifact whose `proof.json`
passes (a skipped run has none), never by what the artifact says about
itself. The one thing this proof can gate is an empty commit on the proved
tree, which lands that tree and nothing else.
`make github-merge-gate` reports whether GitHub has disabled the schedule.

**The read audit.** `read-audit.yml › audit` (weekly, on `develop`, and by dispatch;
`scripts/read-audit.sh`) reports which repository files the unit lane reads. It
is a report and never a gate: it is in no proof, no `parts_expected` and no
merger, it holds no merge and no release, and nothing may skip a test on the
strength of it until a reviewed, committed file says so. It unites three
sources, because none sees everything: each package's test binary run with
`-test.testlogfile` (the record `go test` keeps to decide a cached result is
stale), `go list -test -deps -json` (the compiled and embedded files no
run-time trace shows), and the whole directories a container reads (the docker
build contexts and bind-mount sources). `proofrun read-audit` also reduces
`strace -f -e trace=%file` logs of a job's own descendants, but the workflow
does not run strace yet: strace is not installed on the runner image, and a
pinned, hash-checked build is a decision still open. The report opens by
saying what no source sees (processes the container daemon starts, files read
by processes a test starts, raw syscall and cgo reads, io_uring reads, a
browser's sandbox, and the integration lane, which is not audited yet), and by
naming every package whose test log was incomplete (a panic, a timeout), so a
path missing from it is never read as "not read". It runs each unit test
binary without `-short`, as the unit gate does; a broken module or toolchain
fails the run rather than publishing a near-empty report. It is a public
artifact: it holds repository-relative paths only, no argument or environment,
and a path shaped like a token stops it. Cite a report only through the API
(its run's workflow, branch `develop` and an ancestor `head_sha`), never by what
the artifact says about itself.

A proof binds a **tree, not a commit**. GitHub does not document which commit
a merge queue lands, and a squash commit made at merge time is not the commit a
pull request's proof tested; what both modes guarantee is that the landed
commit's tree is the tree the proof measured. `proof.json` records the tree,
and `scripts/github-merge-gate.sh --verify-landed SHA` checks the first merge
through either mode by downloading that run's `proof-<run_id>-a<n>` and
comparing its `tree` with `SHA^{tree}`. Pass the commit that landed on `develop`.
In the queue-less mode that is a squash commit GitHub made, with one parent and
no check run: the `proof` run is on the pull request's head, which the script
asks GitHub for (the pull request whose `merge_commit_sha` the landed commit
is) when the landed commit has none. The squash commit's tree equals the head's
merged tree, because the branch contains `develop`'s tip. (The proof of a pull
request still checks out GitHub's own test merge of its head into its base,
`refs/pull/<n>/merge`, whatever the method that lands it: §5's `base` reads its
two parents.)

**Every landing is one squash commit.** Both rulesets allow nothing else
(`allowed_merge_methods`, the queue's `merge_method`), so `develop`'s history is
one commit per landing, each a Conventional Commit. The repository's defaults
make the pull request's title the commit's subject
(`squash_merge_commit_title: PR_TITLE`) and its description the body
(`squash_merge_commit_message: PR_BODY`), and the required `pr-title` check
holds the title to `proofrun pr-title`'s rule, so a title that fails it cannot
land. A description names the tests and specs that prove the change, and quotes
the evidence where it is not the `proof` check's own artifact. On the local
path `make merge-check PROOF=` holds the candidate to the same rule: one commit
whose parent is `develop`'s tip, the same subject rule, the proven tree. A merge
commit of that tree is refused, and `git reset --soft develop` with one commit
folds it without touching the tree, so a proof already taken still stands.

A required check and the merge queue are GitHub settings, not repository
files. `scripts/github-merge-gate.sh` (`make github-merge-gate`) is the
one-command enablement; it refuses a private repository, and this one is
public and organization-owned. **Until the apply is run the gate is not
enforced**: no `develop-proof-gate` ruleset requires the `proof` check, so `develop`
moves only by `AGENTS.md` §11.3's local path. An organization owner is needed
only for the optional queue.

The nightly job runs the deferred tests, and the race repeat and the fuzz lane
(§2.3), on a schedule (05:17 UTC) and by dispatch. A failed scheduled run is noticed through GitHub's standard
workflow-failure notification; nothing opens an issue. The schedule runs on the
repository's default branch, `develop`. The latest completed run of
`nightly.yml` on `develop` is `develop`'s nightly. It speaks for the commit it
measured (`headSha`), which is `develop`'s tip only while nothing has landed
since, and a red one is a regression on `develop` (below). Dispatching one after a
landing that moves `develop` has its verdict sooner (§10). A release candidate's
nightly is `nightly.yml` dispatched on its `validate/release/vX.Y.Z` branch,
and it speaks for the candidate commit (§10, "Make a release").

Interim rule A is retired (2026-10-27). While the nightly workflow did not run
on GitHub it required `make proof-nightly` on `main`'s tip after every merge
that moved `main`, passing before the next merge started and before every tag,
and it made `make merge-check` refuse a merge when either of `main`'s nightly
lists was non-empty and no passing nightly proof of `main`'s tree was given
(`NIGHTLY=`). Its exit condition, three consecutive public nightlies passing,
was met: the five most recent runs of `nightly.yml` on `main` (40414822382,
40431603801, 40443319443, 40489432056 and 40555387388) all passed. Now
`make merge-check` asks for no nightly proof and reads neither of `develop`'s
lists. `NIGHTLY=proof/<name>` stays as an option: a nightly proof it is given
(a GitHub run's `proof-<run>-a<n>` artifact, or a local `make proof-nightly`,
§10) must be a passing nightly proof of the tree `develop` points at, and `verify`
refuses it as a tree mismatch once a landing has moved `develop`. A release tag has
its own gate, the pre-release proof. A merge is no longer held for a nightly
of its own, so a regression only a deferred test can see is found by the next
run, the cost `AGENTS.md` §11 accepts (2026-10-15). A red nightly is a
regression on `develop`, not a merge freeze (2026-10-28): fixing it, or reverting
the change that broke it, is the next work, and other changes keep merging
through the merge gate meanwhile; never edit a list, a threshold or a
measurement file to make it pass. A red nightly clears only when a later run,
of the fix or of a commit after it, passes. It holds the release: a tag
requires a passing pre-release proof, which runs every deferred test, and a
red release proof holds its release the same way. Nothing mechanical reads GitHub's nightly before a
merge (§12): read the latest run on `develop` first (§10).

**Calibration.** The soaks' thresholds were measured on a 16-core host, and a
public runner has 4 vCPU, so the first public nightlies were calibration runs.
A budget a 4-vCPU runner cannot meet is scaled to its CPUs (§12); a threshold
or a measured default never changes without the user's approval. Three
consecutive public nightlies have passed, which retired rule A.

**The 60-day rule.** GitHub disables a public repository's scheduled
workflows after 60 days with no repository activity. `make github-merge-gate`
reports `nightly.yml`'s state, and `gh workflow enable nightly.yml` is the
fix.

The pre-release gate is the release tier. A tag pushed by hand is outside
both paths; `make release-tag` and `release.yml` › `publish` are the only
sanctioned paths. The release rulesets (`make github-release-rulesets
APPLY=1`, files under `scripts/github/`) are: `main-history` (no deletion and
no non-fast-forward of `main`, no bypass), `main-release` (only the tag App
updates `main`), `develop-history` (no deletion and no non-fast-forward of
`develop`, no bypass), `release-candidates` (only the repository admin role
creates, updates or deletes a `validate/release/**` branch, because a run on a
candidate executes the candidate's own `release.yml`, so who pushes one is a
trust root) and `release-tags` (the hand-made `release tags` ruleset,
adopted by name and kept in a file), which covers `refs/tags/v*` with
the tag App as its only bypass. The rules that bind everyone sit in rulesets of
their own, because a bypass skips its whole ruleset. A ruleset cannot name
GitHub Actions as a bypass actor, and this organization disables deploy keys, so
`publish` pushes the tag with a GitHub App, which a ruleset can name (§10, "Set up
the release's tag App"); what the ruleset holds is read from the API (§12).

## 7. Artifacts, `proof.json` and the ledgers

Retention is chosen from `github.event.repository.private`:

| Artifact | Contents | Retention (private / public) |
|---|---|---|
| `plan-a<n>` | `integration-plan.json`, `ui-plan.json`, the Playwright listing, the base lists, `part.json`, and `bin/`: the compiled integration test binaries every shard adopts (`proofrun compile`) | 1 d / 7 d |
| `part-build-a<n>` | the OCI layouts, `images.tsv`, `part.json` | 1 d / 7 d |
| `part-fast-a<n>` | `unit-tests.json`, the gates' logs; the unit log and events only when the unit gate failed (`scripts/proof-part.sh` removes them from a part whose unit gate passed) | 1 d / 7 d |
| `part-race-a<n>` | `race-tests.json`, `part.json`; the log and events only when the race gate failed (removed from a part whose gate passed, as the fast part's are) | 1 d / 7 d |
| `part-race-repeat-a<n>` | `race-repeat-tests.json`, `part.json`; the log and events only when the lane failed | 1 d / 14 d |
| `part-fuzz-a<n>` | `fuzz-tests.json`, `part.json`, each target's log under `fuzz/`, and `crashers/`: the input of every target the lane broke | 1 d / 14 d |
| `part-integration-<k>-a<n>` | the shard's ledger, `part.json`, gates, `integration/*.log`, events, its `artifacts/`, its Temporal's `temporal-server.log.gz` (§2.1), and `tasks.tsv` and `tasks-peak.tsv` (below) | 1 d / 14 d |
| `part-ui-e2e-<k>-a<n>` | ledger, logs, its Temporal's `temporal-server.log.gz`; under `artifacts/ui/`, each spec file's own directory (its transcript, screenshots, and every engine and Orker log it started; a worker Playwright restarted after a failure appends to them, under a `==== … ====` line, so the failing window stays) and each failed test's trace, screenshot and error context: `test-results/` for the parallel pass, `test-results-solo/` for the solo projects | 1 d / 14 d |
| `part-activity-fixture-<A>-a<n>`, `part-observability-a<n>` | logs, `part.json`; the observability part's Temporal's `temporal-server.log.gz` | 1 d / 14 d |
| `proof-<run_id>-a<n>` | the merged proof (below) | 30 d / 90 d |

Every part also keeps `task-limits.tsv`: the limits that can refuse a thread
(`pthread_create failed: Resource temporarily unavailable`, EAGAIN), read
when the part starts and again when a gate failed: the user's process limit
(`ulimit -u`, which counts every thread of the runner's uid, containers'
included), `kernel.threads-max`, `kernel.pid_max`, and the `pids.max` and
`pids.current` of the part's cgroup and of every cgroup above it (a systemd
unit's `TasksMax` is its cgroup's `pids.max`). While an integration shard
runs, `proofrun task-sample` writes the host's tasks, the runner user's
threads and the cgroup's `pids.current` to `tasks.tsv` every 5 s, and each
one's peak and when it was first seen to `tasks-peak.tsv`, rewritten whenever
a peak rises, so a sampler that is killed has kept them. Neither ever fails a
gate: a value it cannot read is `unreadable` or `-1`, and what went wrong is
in `task-sample.log`.

Every other part's upload leaves its `bin/` out — the stack binaries,
proofrun and the adopted test binaries, about 500 MB a shard beside 100 KB
of records — because nothing downstream reads them: the merger compares the
digests `part.json` records, never the files.

`plan` and `build` publish their artifact names as job outputs, and every job
that downloads them reads the names from `needs.*.outputs`, so a "Re-run job"
of one shard finds what attempt 1 uploaded — while it exists. Past the
retention above, a re-run fails at its fetch step, and the remedy is a new
run.

The merged artifact `proof-<run_id>-a<n>` carries `proof.json`, the merged
`unit-tests.json`, `integration-tests.json` and `ui-e2e-tests.json`, the
`race-tests.json` of a full or release proof or the `race-repeat-tests.json`
and `fuzz-tests.json` of a nightly one, both plans, every part's records under `parts/` — its `part.json`, gates, ledgers,
setup log and gate logs — and GitHub's record of every attempt's jobs under
`jobs/` (`attempt-N.json`), with a bounded log of each job that did not
succeed. The proof job's "job records" step reads that log with
`--allow-escape-sequences` and keeps, through `proofrun job-log` (built from
the candidate's tree, so neither it nor its build is given the step's token,
which only `gh`'s reads take), every line
the merger reads anything from (a `proofrun: start` or
`proofrun: outcome` line, or a test event in JSON, §7.1) wherever it is, byte
for byte, and the log's last 200 lines, each cut at 400 bytes, terminal escapes
removed, a run of lines left out marked with how many; a line its cleanup
would turn into one the merger reads is left out too. `FuzzBoundJobLog` holds
that the merger reads the same from the bounded log as from the whole. The integration
gate prints its `proofrun: start` and `proofrun: outcome` lines to the job's log
as they happen as well as to `integration.log` (`PART_STREAM` in
`scripts/proof-part.sh`): before, the job's log held none of them, so a shard
GitHub cancelled or lost before its artifact was uploaded read as if no test
had started, however long it had run (run 40965510239's `integration (1)`,
twelve minutes into `TestIntegration_SoakTasks`). A log
GitHub answers 404 or 410 for (a lost runner keeps none) is left empty, as
before. Every other way the step cannot keep a log fails that job's record
closed, with a `read_error` naming why: a read that failed for another reason,
a log whose merger lines together, or any one line, pass 1 MiB (refused, never
cut), and a `proofrun` that did not build. A part that did not pass (a gate
recorded as anything but `pass`, or no `part.json` because its process died)
also has its events and per-job logs there (`*.events.jsonl`, `integration/`,
`unit.log`, `race.log`, `race-repeat.log`, `fuzz/`, and its own Temporal's
`temporal-server.log.gz`), the files §8 reads a failure from; a passing part's are left out, and no part's `bin/`, `layouts/` or `artifacts/` is copied: all of it
stays in the part's own artifact. A failing fuzz part's `crashers/` is none of
those: it is copied with the part's other details. `scripts/proof-collect.sh`
makes the copy, after the merger has read the parts and written `proof.json`,
so what it leaves out changes no verdict. The merged proof is self-sufficient for a costs
refresh: the merged UI ledger carries each spec file's `wall_seconds`. Its
upload is bounded to five minutes, which the records fit: copied in whole
the parts were 4.6 GB and the upload timed out after every part had passed
(run 40365261654), and with the binaries out a green run's events and logs
were still 921 MB (run 40388322907).

`proof.json` carries the fields a proof always had (`tier`, `name`, `commit`,
`branch`, `tree`, `tree_end`, `clean_start`, `clean_end`, `base_ref`,
`base_commit`, `merge_base`, `gates`, `ledgers`, `image_tag`, `image_tag_own`,
`image_digests`, `temporal`, `proof_jobs`, `proof_ui_workers`, `result`,
`merge_eligible`, `ineligible_reasons`), and adds:

- `parts`, `reruns`;
- `plan` (its SHA-256, shards, jobs, costs source, unmeasured count, nightly
  mode and hash, deferred entries) and `ui_plan`;
- `quarantine` (`checked_on`, `base_sha256`) and `quarantined` entries;
- `nightly` (hash, base commit, base hash);
- `binary_digest_notes`;
- `lists_changed`, the gate files the change edits and the rows it adds or
  removes;
- `setup_retries`, every fetch a part's runner needed a second attempt for
  (§5), the action's own lines prefixed with the part;
- `setup_failures`, every part attempt whose job failed before its proof step
  started, in any step (§7.1), with the part, the attempt, the step and the
  step's conclusion, whether or not the part ran again; a `reruns` entry has
  `reason` `lost-runner` or `setup-failed`, and its `lost_attempt` describes
  the earlier attempt whichever it was (conclusion, annotations, failed step);
- `carried_forward`, every part attempt whose job "Re-run failed jobs" did
  not run again (§7.1), with the part, the attempt and the attempt that ran
  the job (`from`);
- `pr` and `ci`.

A ledger entry has `package`, `test`, `job`, `outcome`, `seconds`, an optional
`fuzz_seconds` (the fuzz lane's: the fuzz time the target was given, §2.3), `reason`, `allowed_skip`, `quarantine`, `failures` and, for a test that
failed, `failure_output` (the last 40 lines it printed, without the testing
package's own framing, each cut at 400 bytes). The outcomes are
`pass`, `fail`, `skip`, `none`, `deferred` and `quarantined-fail`. A race
suite's ledger (§2.3) also has `short`, true when its run had `-short`. The words,
defined once: **listed** is what the binary reports; **run** is asked for;
**deferred** is a nightly-listed test the full tier did not run; **expected**
is every test with one required outcome; **out of tier** is a listed test the
tier does not expect.

A part's `part.json` holds its identity (`part`, `attempt`, `tier`, `tree`,
`tree_end`, `clean_start`, `clean_end`, `base_commit`, `image_tag`), its
gates, the plan hashes it read, its runner, its image digests, its ledger
names, and, for a CI part, its runner's setup
log (`setup`: every fetch attempt made before it). It carries no verdict.

### 7.1 What the merger re-derives

`proofrun merge` trusts nothing a shard wrote as a verdict:

- **Ledger entries.** It re-derives each entry's verdict. An entry that is not
  a pass needs a problem naming it, a quarantine it re-checked, or an allowed skip found in the allow-list whose
  hash is the plan's. A shard's own problem lines excuse nothing.
- **The plan.** It must be complete (no `-select`, `-run` or package patterns)
  and its tier and nightly mode must be the pair `full`/`defer`,
  `release`/`include` or `nightly`/`only`.
- **The parts.** The merger recomputes the expected parts and flags and
  ignores unexpected ones. It requires the UI plan when `ui-e2e` parts are
  expected. A corrupt `part.json` or unreadable events count as a result, so
  the part fails closed. Two directories for one part attempt are refused.
  Reusable-workflow `X / job` prefixes are stripped when GitHub's job names are
  matched to parts.
- **Identity.** Every image-using part (`build`, `integration`, `ui-e2e`,
  `activity-fixture`, `observability`, `local`) must record the plan hash, the
  image tag and the image digests, so each CI step that runs one passes
  `--plan`; `ui-e2e` and `local` parts also record the UI plan hash
  (`--ui-plan`). A `build` part with no digests is ineligible.
- **Base.** The plan records the base ref the proof was given (`--base-ref`,
  from `proofrun base-ref` in CI and from `scripts/proof.sh`'s `BASE`
  locally), never one derived from a commit. A full proof is merge-eligible
  only when that ref is `develop`, so a proof dispatched with `base: main` is
  not. A release proof binds to its commit, not its base: its base is
  `develop` for a release from `develop` and its series' base tag for a
  picked release, and it is never refused for its base ref.

- **Unit gate.** A quarantined-only unit exit is dropped only when the
  package's own output is a plain test failure.
- **Race and lane ledgers.** The race gate's ledger (full and release), and the
  race repeat's and the fuzz lane's (nightly), are read from the part of the
  gate's name or the local part and held to the unit ledger's rules: an entry
  that is not a pass needs a problem naming it or an allowed-skip entry in the
  plan's list, or is a skip from a ledger that says its run had `-short`;
  `quarantined-fail` is refused; a gate without its ledger fails its proof.
  The race ledger must list every test the unit ledger lists, and each test
  it skipped under `-short` must be one the unit ledger passed. The nightly
  race repeat has no unit ledger, so its `-short` skips are accepted and
  counted and held to nothing further (§2.3).
- **Lost runners.** The lost-runner match reads every check-run annotation of
  the job; GitHub's system annotations cannot be told apart by path. A failure
  seen in the attempt's events or log always wins over it. A lost runner is
  one of the two classes that let an attempt run again (§8).
- **Setup failures.** A job that failed before its proof step started (the
  jobs API records it skipped), in any step of its own (a checkout, a
  toolchain's setup, a fetch, an install), is **setup-failed**: it ran no
  test and left no result, and it may run again as a new part of the same
  tree. The plan and the build are the exception: a failure of either before
  its proof step is not rerun-eligible. Every row of the classification above
  ranks over it: a part.json, a failing test in the events or the log, a read
  error, a cancel and a lost runner are all decided before the step is looked
  at, and a job whose proof step ran is a result whatever else failed.
  `proof.json` lists the attempt in `setup_failures` and the README under
  "Setup failures"; a part whose last attempt is setup-failed has no result,
  and the proof fails naming it. A setup-failed `fast` part whose
  `buf tool module` step exited 1 is a tree fault (a broken `tools/buf` pin
  or sum), fixed in the tree and never run again as it stands; exit 77 means
  the prerequisite is absent, and the part may run again.
- **Carried-forward jobs.** "Re-run failed jobs" lists every job of the run
  again in the new attempt, each under a new id and that attempt's number,
  and a job it did not run keeps the earlier attempt's start, end,
  conclusion, runner and steps, to the second, while its artifact exists only
  as `part-<name>-a<earlier>` (run 40934338667). The proof job's job records
  keep those fields, and the merger reads such a job as the attempt that ran
  it, not as an attempt of the part (`carriedForward` in `merge.go`): only
  when its record and the one of the attempt just before it each name their
  own attempt, were read whole, have a start, an end, a conclusion and steps,
  and agree in all of them. A job that ran again started later, so it stays an
  attempt of its own, and every rule above judges it as before: a part that
  recorded a result and ran again is still ineligible. A record missing any of
  those fields (one a proof job wrote before it kept them, or one it could not
  read) is an attempt of its own too, so it fails closed. A part that left an
  artifact of an attempt its record says was carried forward is ineligible.
  `proof.json` lists every carried-forward attempt in `carried_forward`
  (`part`, `attempt`, `from`), and the README under "Carried forward".

`make merge-check PROOF=…` refuses a proof whose quarantine `checked_on` is
more than 30 days old (the merged artifact's private retention). A `NIGHTLY=` proof it is given is
judged against `develop`'s tip tree (§6), and an empty `-nightly` value or a tip
git cannot read refuses it; with none given, nothing of the nightly is read.

## 8. Reading a failed proof

1. Read `proof.json`: `result`, `merge_eligible`, `ineligible_reasons` and
   `reruns`.
2. For a missing or duplicate test, the merged integration ledger names it and
   its shard; that shard's `part.json` names its artifact.
3. For a failed test, the shard's `integration/<job>.log` and
   `integration.events.jsonl` hold the test's own output; the ledger row's
   `job` names the log. An error the test read from Temporal (a history read,
   a stream that ended) is traced in the part's `temporal-server.log.gz`
   (§2.1), in the part's own artifact and, for a part that did not pass, in
   the merged proof.
   A failed Playwright test is named in its part's `ui-e2e.log` with the paths
   of its attachments. They are in the part's own artifact under
   `artifacts/ui/test-results/` (`test-results-solo/` for the solo projects,
   which keep a directory of their own because Playwright clears an output
   directory at the start of each pass); `npx playwright show-trace
   <trace.zip>` opens the trace. The spec file's transcript and its engine and
   Orker logs are under `artifacts/ui/<spec>/`, every start it made kept: when
   Playwright restarts the worker after a failure, the new start is appended
   under a `==== … ====` line of its own, after the failing window.
4. For a part with no result, `ineligible_reasons` says whether GitHub lost the
   runner (that one job may be re-run), the job failed before its proof step
   started (`setup_failures` names the step; that one job may be re-run), or
   the attempt is not rerun-eligible (start a new run).
5. For a gate, the merged README's gate line names the part and log; download
   that part's artifact. A failed race gate names the test or package in the
   `race` ledger's problems, and the detector's report is in the failed part's
   `race.log`; a failed fuzz lane names the target, and the input that broke it
   is the file under the part's `crashers/` (§2.3).
6. A local proof that stopped early (§2.2) lists a **Stopped early** section:
   the gate that **failed** is the cause, so read its log; the gates marked
   `stopped` or `not-started` ended or never began because of it and say
   nothing about the tree. Fix the failure and run a new proof; this one can
   not become eligible. Their integration ledger rows read `not finished` or
   `not run`, never `pass`.

Only a part GitHub annotated as a **lost runner**, or whose job failed before its
proof step started (**setup-failed**, §7.1), may run again. "Re-run job" on
that one job is the way, and "Re-run failed jobs" is permitted when every
failed part is one of these two, because it then gives no part that recorded
a result a second attempt (the `proof` job runs again with them, and merges
every attempt). The jobs it does not run appear in the new attempt's record as
carried forward, and the merger takes their result from the attempt that ran
them (§7.1), so the proof is merge-eligible once the parts it ran again pass.
"Re-run all jobs" gives every part a second attempt after a result, so its
proof is ineligible. A test failure is never answered by a rerun, and a part
that runs again runs whole, as a new part of the same tree, never a failed
test in isolation. Reruns are made by hand; the merger alone decides whether
an attempt counts, and any other second attempt makes the proof ineligible.

## 9. Reproducing one CI shard locally

```bash
make infra-up
make -C images oci TAG=<plan.proof_id> OUT=/tmp/layouts
proofrun push-layout -layouts /tmp/layouts -registry localhost:5001 -tag <plan.proof_id> -out /tmp/images.tsv
proofrun integration -plan plan.json -shard K -out /tmp/shard -jobs 3 -namespace-prefix local-sK
```

It refuses a checkout whose tree hash differs from the plan's and a compiled
binary whose listing differs from the plan's. A binary digest that differs is
a note, never a failure, because separate compiles need not be identical.

By hand, `go test -tags=integration -p 1 ./internal/engine -run '^TestX$'`
works against `make infra-up`, after `make proof-clean REMOVE=1` (§10); use a
unique `ORK_TEMPORAL_NAMESPACE` whenever anything else may run.

## 10. Procedures

**Add a test and get it measured.** Land it; the next proof plans it
unmeasured (its own job, conservative cost), and its ledger row measures it.
Then refresh the costs and commit the two files.

**Refresh the costs from CI ledgers.**

```bash
gh run view <run_id> --json attempt -q .attempt
gh run download <run_id> -n proof-<run_id>-a<attempt> -D /tmp/p
make proof-costs FROM=/tmp/p RUN_ID=<run_id>
```

It rewrites `scripts/proof-test-costs.tsv` and, from the merged UI ledger's
file walls, `scripts/proof-ui-costs.tsv`. A proof made by GitHub is read only
with `RUN_ID`: GitHub confirms the run the proof names (through `gh api`, for the
attempt the proof records) before any cost is read. The proof's run must be of
`proof.yml`, `nightly.yml`, `full-develop.yml` (or its former name, the full-main workflow) or `release.yml` of this repository (a
`pull_request` run is refused, since it proves a merge commit GitHub makes), its
commit and that commit's tree must be the proof's, its `proof` job (`nightly /
proof`, `full / proof` for the callers) must have concluded success, and the
proof's own result must be pass. The proof's tree must be a tree of a
first-parent commit of the fetched `origin/develop` of a full clone, or the refresh
is refused unless `ALLOW_UNLANDED=1` says the costs come from a branch proof.
This confirms the run the directory names, not the bytes of the ledgers in it:
costs only balance shards and can never pass or fail a proof. The run id heads
both files as their source. A CI source never falls back to a Playwright report
found beside its ledger. Every proof given counts: a test's cost is the median
over the proofs that measured it, a spec file's wall comes from the newest that
measured it, and a committed spec row stays while its file exists. Both files
are rendered before either is written, and each is written through a temporary
file. Commit with the run URL as the source.

**Quarantine a test.** It needs the user's approval. Add a row to
`scripts/proof-quarantine.txt`: suite, package, test, owner, since,
review-by (at most 30 days later) and reason. At most five entries exist. An
entry names a listed test, is not also an allowed skip, and excuses nothing
until the base carries it. A quarantined test still runs; its failure is
recorded as `quarantined-fail`, never as a pass. An entry past its review date
stops excusing, and every proof warns from seven days before.

**Renew or remove a quarantine entry.** The user's approval; an expired entry
excuses nothing. Remove it when the fix lands with its evidence.

**Move a test to the nightly tier.** It needs the user's approval, a
merge-gate test that covers the same behaviour at a smaller size or by another
route, and a row in `scripts/proof-nightly-tests.txt` with
`<date> <name>` in the approved column. A stale entry, a missing covering test
or a covering test that is itself on the list fails the plan. A Playwright spec file moves the same way, through
`scripts/proof-nightly-specs.txt`, with a merge-gate spec file that covers it;
a spec file that holds only the scale case is the unit that moves.

**Recover from a lost runner.** Confirm GitHub annotated the runner lost, then
"Re-run job" on that job, on the same day, while the plan and build artifacts
exist. The merger records the rerun and the unfinished tests. Any other
missing part needs a new run of the same tree, except a setup failure, below.

**Recover from a setup failure.** A job that failed before its proof step
started, in any step other than the plan's or the build's (§7.1), ran no
test: `proof.json`'s `setup_failures` (and the step summary's "setup failure"
line) names the part, the attempt and the step, and the job's log names every
attempt of a fetch that gave up (§5). "Re-run job" on that job alone, while
the plan and build artifacts exist; the merger records the rerun with reason
`setup-failed`. A failure of the plan or the build before its proof step is
not rerun-eligible: start a new run, below.

**After a setup failure the merger cannot excuse, or a "Re-run job" past the
artifact's retention.** Start a new run of the same tree (push again, or close
and reopen the pull request). A part that did run after a retried fetch shows
it in `proof.json`'s `setup_retries`. After a test failure, never: fix it,
with evidence.

**On a private repository, start the proof** after adding the `ci:proof`
label: push again, or close and reopen.

**Start a Dependabot pull request's proof** when it is next to merge: add the
`ci:proof` label. If its branch lacks `develop`'s tip, comment `@dependabot rebase`
first, or after: a labelled pull request's new head is proved anyway. Never
"Re-run" the failed `proof` run from before the label: it fails again, and can
turn a head that has since passed red. To prove the same head again, remove and
add the label.

**Get a CI proof of a candidate before the gate is enforced.** Push it to
`validate/full/<name>` with its base as the first parent; the proof compares
by tree, never by commit.

**Merge on a CI full proof of the candidate** (`AGENTS.md` §11.3(b)), the
default merge path since 2026-10-28: the sharded run takes about a fifth of
one host's time (§11.5). The `validate/full/<name>` run's base is the
candidate's first parent, so build the candidate on `develop`'s tip, push it,
and download its passing run's artifact into `proof/` (gitignored, so the
worktree stays clean). The artifact's `proof.json` is the evidence: download
it, never retype it. Amending the squash commit so its body quotes it leaves
the tree, which the proof is bound to, unchanged.

A landing gets one CI full proof, not one per branch. Validate each branch
locally first: `make check` and `make merge-check` on it, the integration
tests and specs it touches (§3), and its reviews (`AGENTS.md` §11.1). Build
the candidate only once every branch is green, then push it when the person
asks (`AGENTS.md` §11.3). If a test or gate of that proof fails, root-cause it
(no rerun: only a lost or setup-failed part runs again, `AGENTS.md` §11.2),
validate the fix locally on its branch, build the candidate again from
`develop`'s tip with the fix in it, and push it for one new proof; a fix for the
candidate's failure never gets a proof of its own.

A candidate is one commit on `develop`'s tip, which `git merge --squash` builds
from one branch. Several branches sharing one proof land as one commit: merge
them with `--no-ff`, resolving any conflict there, then fold the merges. The
fold keeps the tree, so a proof of the merged tree stands.

```bash
git checkout -b <candidate> develop
git merge --squash <branch> && git commit      # one Conventional Commit
```

```bash
git checkout -b <candidate> develop
git merge --no-ff <branch-a> && git merge --no-ff <branch-b>
git reset --soft develop && git commit         # one Conventional Commit
```

```bash
git push origin HEAD:validate/full/<name>
gh run list --workflow proof.yml --branch validate/full/<name> -L 1   # <id>
gh run watch <id> --exit-status
gh run view <id> --json attempt -q .attempt                          # <attempt>
gh run download <id> -n proof-<id>-a<attempt> -D proof/ci-<id>
git commit --amend                    # the body quotes proof/ci-<id>/proof.json
make merge-check PROOF=proof/ci-<id>
git checkout develop && git merge --ff-only <candidate>
git push origin develop
```

`merge-check PROOF=` applies the same rules as to a local proof: tier `full`,
result `pass`, `merge_eligible`, `tree` equal to `HEAD`'s tree, `base_commit`
equal to `develop`'s tip, the candidate one commit whose parent is `develop`'s tip and
whose subject is a Conventional Commit, a clean worktree, and a quarantine check
date at most 30 days old. If `develop`
moved since the push, rebuild the candidate and push it again.

**Read the nightly after a landing.** `develop`'s nightly is `nightly.yml`'s latest
completed run on `develop` (§6), and it speaks for the commit it measured, not for
`develop`'s tip: compare its `headSha` with `develop`. Its verdict is its proof's
`proof.json`, not the run's colour.

```bash
gh run list --workflow nightly.yml --branch develop -L 3 --json databaseId,status,conclusion,event,headSha
git rev-parse origin/develop
```

- Green: nothing a deferred test sees is wrong at `headSha`. The commits after
  it are not measured yet, and a merge is not held for them (`AGENTS.md` §11
  accepts that cost).
- Red: a regression on `develop`. Fixing it, or reverting the change that broke
  it, is the next work, but other merges are not held for it (`AGENTS.md` §11,
  2026-10-28); no release is tagged until it clears. Once the fix is pushed,
  dispatch a run of it and watch it:

  ```bash
  gh workflow run nightly.yml --ref develop
  gh run list --workflow nightly.yml --branch develop -L 1 --json databaseId   # <id>
  gh run watch <id> --exit-status
  ```

- Only `nightly.yml` › `vuln` failed: a known vulnerability the module can
  reach, which is a regression on `develop` too. `go tool govulncheck ./...` names the
  module and the version that fixes it; bump the module to exactly that
  version, run `make check`, and merge that change on its own proof. A
  vulnerability the code cannot reach is not reported and fails nothing.
- Only `nightly.yml` › `vuln-js` failed: a high or critical advisory against a
  package in `ui/bun.lock`, or an audit that could not run
  (the registry unreachable), which is a regression on `develop` too. The job's
  log lists every advisory and the package path that pulls the vulnerable one
  in; `bun audit fix --dry-run` in that directory names the versions that fix
  it. Move them, run `make check`, and merge that change on its own proof.
  When it names none, only a waiver the user approves in
  `deploy/bun-audit.yaml` clears it (§5). `make vuln-js` reproduces it.
- Only `nightly.yml` › `vuln-images` failed: a fixed high or critical
  vulnerability in an image a release would publish, or a scan that could not
  run, which is a regression on `develop` too. The job's log has one Grype table
  per image; its `FIXED IN` column names the version. Move the base image's
  digest, the package's pin or the bundled binary's version in that image's
  Dockerfile, and merge that change on its own proof. `make vuln-images`
  reproduces it.
- Only `nightly.yml` › `release-notes` failed: a published release's notes
  differ from its `CHANGELOG.md` section, because the section was edited
  without a republish or the release was edited on GitHub, and no release is
  tagged until it passes. The job's log names the version and the first line
  that differs. If the section is right, run `make release-notes-publish
  VERSION=vX.Y.Z`; if the release is, edit the section to match and merge that
  change. `make release-notes-check` reproduces it.
- Only `nightly.yml` › `cdi-hook-table` failed: NVIDIA published a Container
  Toolkit release at or above the floor that `internal/orker/cdi_hook_table.go`
  lacks, or a row no longer derives (a package withdrawn, a signature that
  does not verify), and no release is tagged until it passes. The job's log
  names the file it could not verify, or says the table differs. Regenerate it
  with `go run ./internal/orker/cmd/gencdihooks`, review the new rows with
  their hook-grammar fixtures re-captured from that release (design E91
  §4.10), and merge that change on its own proof; `-check` reproduces it.
- Only `nightly.yml` › `quickstart` failed: the README's Quickstart no longer
  works on a clone of `headSha`, which is a regression on `develop` too. The
  job's log names the Quickstart command that failed, or the check, and on a
  failure ends with the last 80 lines of the stack's `activities`, `ork` and
  `orker` logs. `make quickstart-smoke` on that commit reproduces it.
- Only `nightly.yml` › `examples` failed: a shipped example no longer reaches
  its stated result on a fresh quickstart. The job's log names the example, the
  run and what ended differently. If `httpbin.org` or `github.com` was down, it is
  no regression and the next run clears it; otherwise it is one. `make
  examples-smoke` on that commit reproduces it.
After any landing that moves `develop`, once it is pushed, a dispatched run has its
verdict sooner than the schedule's.

`make merge-check` asks for no nightly proof. To have it verify one anyway,
pass `NIGHTLY=`: a GitHub run's artifact, or a local `make proof-nightly`.
It is evidence only for the tree `develop` pointed at when it started (§6).

```bash
gh run view <nid> --json attempt -q .attempt                         # <attempt>
gh run download <nid> -n proof-<nid>-a<attempt> -D proof/nightly-gh-<nid>
make merge-check PROOF=proof/ci-<id> NIGHTLY=proof/nightly-gh-<nid>
```

**Write the release notes.** A release's notes on its GitHub release page
are its CHANGELOG.md section, word for word. Each change that may affect the
people who run or use OrkStack lands with its entry under `## [Unreleased]`
(AGENTS.md §11.1, step 7; CONTRIBUTING.md, "The changelog"), and no other
change has one; the cut drops any that slipped in. Before a release is
dispatched, a change landed on `develop` like any other cuts the
version's section, so the section is on `develop` first and a picked
candidate's picks carry it (in the fix's own landing where it can be,
otherwise in one small landing). For a release from `develop` the cut is: it renames `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD`,
the version without its `v` and the day the section is cut, puts an empty
`## [Unreleased]` above it, drops any entry for a change that cannot affect
those people (a security fix to what a release publishes always can), and
edits the rest into what the release page should say: a `### Features` list
of the headline items, closed by one `**Upgrading:**` line, then Keep a
Changelog's `### Added`, `### Changed`, `### Deprecated`, `### Removed`,
`### Fixed` and `### Security`, each entry in the format AGENTS.md §11.1,
step 7, states: one line of at most 200 characters on what changed and what
to do, then an absolute link to the doc that holds the detail and, once
changes land through pull requests, a link to its pull request, with each
breaking change marked **BREAKING** and listed first.
Nothing writes the date at tag time: the tag names a commit a proof passed
on, so the heading is already in that commit. `dist notes -version vX.Y.Z
-images FILE` prints exactly what the page will show: the section without its
heading, because the release has its own title, `OrkStack vX.Y.Z`, and then a
footer that names each image by the digest the image list FILE gives
(`dist digests`), the tags and key it is published and signed with, and the
`cosign verify` and `sha256sum` commands that check each image and the
checksums. `release.yml` › `artifacts` writes that to `meta/notes.md`, and
`release.yml` › `publish` refuses a page that does not name each image it
pushes by its digest and hands it, and nothing else, to `gh release create
--notes-file`; the checksums, `SHA256SUMS.sig`, `SHA256SUMS.sigstore.json` and
`cosign.pub` are the release's assets, and [UPGRADING.md](./UPGRADING.md),
"Release artifacts", says how to verify them. `release.yml` › `validate`
refuses a version with no section or an empty one, and one whose
`## [Unreleased]` still holds entries, because they would ship in the release
without being in its notes: an entry merged after the cut moves into the
section before the dispatch. It also refuses a page over GitHub's limit for a
release body, 125,000 characters (counted as UTF-16 code units, never fewer
than code points), footer included:
`dist notes` without `-images` writes each digest as a placeholder of a
digest's length, so the page it measures is exactly as long as the page
`publish` creates, and a section too long for it fails the dispatch before
anything is built or tagged, naming the page's size, rather than at `gh
release create`, the last step, once the tag and the images are out. An
`-images` given but empty is refused, never read as placeholders: only
leaving the flag out asks for them. The first release, 0.1.0, says only
"First release.": everything built before it is that release.

A picked release's section (§10, "Make a patch or backport") is added below
`## [Unreleased]` on `develop`, holding only the entries of the changes it
picks, which move out of `## [Unreleased]` into it; that landing is one of the
release's picks. `validate` requires the candidate's own section, and the
sections of the published releases it descends from, to equal `develop`'s
(`dist section -root DIR vX.Y.Z` prints one), and for the highest release the
sections of every published release `main` reaches too. An abandoned version
keeps its section, opened by the line `Not released: abandoned, superseded by
vX.Y.Z.`, which the next release's pick and its `develop` landing add (§10,
"Abandon a tag"); the published-release checks skip such a section.

**Keep a released version's notes in sync.** A released version's
`CHANGELOG.md` section and its release notes on GitHub stay equal after the
release too. To change what a released version says, edit its section, merge
that change like any other, then run `make release-notes-publish
VERSION=vX.Y.Z` (`scripts/release-notes.sh`): it rebuilds the body from the
section (`dist notes-republish`), keeps the footer the release already has,
digests included, shows the diff, and edits the release only after a yes typed
at a terminal. It refuses a release whose body has no footer. Never edit a
release body on GitHub by hand. `nightly.yml` › `release-notes` (`make
release-notes-check`, `dist notes-check`) holds every published release to its
section and names the first line that differs (§5). On `develop` it checks
every published release, backports included; on a release candidate it checks
only the published releases the candidate descends from.

**Run the release gate.** Dispatch `release.yml` with `version` set on any
branch that is not a release candidate (`validate/release/vX.Y.Z`) for a dry
run: `validate`, `gate`, `artifacts` and `verify` run on the branch's tip, and
`publish` never asks for its approval
(`gh workflow run release.yml --ref <branch> -f version=vX.Y.Z`). Locally,
`make proof-release` on a clean tree.


`release.yml` › `gate` runs on `ubuntu-24.04` (4 vCPUs). Its wall-clock budgets
are scaled to the runner's CPUs (§12, "Wall-clock budgets on fewer CPUs"), so
a tag proved there rests only on the scaled bounds; a local `make proof-release`
on the reference host enforces the reference budgets exactly.

**Make a release.** A release is a tag that `release.yml` creates on a proven
candidate commit (`AGENTS.md` §11.3, "Releases"). This procedure releases a
commit of `develop`: a minor or major version, or a patch when `develop` itself
is releasable. Its version must be above every `v*` tag, abandoned ones
included. `develop` keeps landing throughout: the candidate is a commit, not a
freeze.

1. Land the version's CHANGELOG section on `develop` ("Write the release
   notes", above). Choose the `develop` commit to release, one that holds
   it.
2. Build and check the candidate locally. It reads `origin/*` only, needs git
   2.40 or later, runs every check of `release.yml` › `validate` that needs no
   workflow (the candidate's shape, no release in flight, the develop-first and
   carry checks, the CHANGELOG checks) and prints the approval summary. It
   pushes nothing:

   ```bash
   git fetch origin --tags
   make release-candidate VERSION=vX.Y.Z FROM=<develop sha>
   ```

   It refuses, naming the reason, a version whose tag exists, a version that
   is not the highest, a commit that is not on `develop`'s first-parent
   history, and an unsupported series (every series from v0.4 on is supported).
3. Push the candidate branch. Only the repository admin role may create,
   update or delete a `validate/release/**` branch (the `release-candidates`
   ruleset), because a run on a candidate executes the candidate's own
   `release.yml`:

   ```bash
   git push origin <develop sha>:refs/heads/validate/release/vX.Y.Z
   ```

4. Dispatch the candidate's nightly, then the release, on that branch. The
   release's `nightly` job waits for the nightly after the gate and the build,
   and up to 60 minutes more:

   ```bash
   gh workflow run nightly.yml --ref validate/release/vX.Y.Z
   gh workflow run release.yml --ref validate/release/vX.Y.Z -f version=vX.Y.Z
   gh run list --workflow release.yml --branch validate/release/vX.Y.Z -L 1 --json databaseId   # <id>
   gh run watch <id>
   ```

   A version that differs from the branch name's is refused. Name
   `-f accept_lost=<paths>` only when the develop-first check refused paths
   that are meant to be lost ("Make a patch or backport", below).
5. Run the GPU-host proof of the candidate commit (`make proof-gpu` on the GPU
   host, §2.4). `release.yml` does not check it, and its approval summary says
   `GPU-host proof not checked`; `make release-tag GPU=` checks it locally.
6. Approve `publish`. `validate` refuses a malformed version, a missing
   changelog section and every failed release check before anything else
   starts; `gate` and `artifacts` run side by side, and `artifacts` cancels the
   run when it cannot build or smoke the release (§5); `verify` runs
   `proofrun verify -release -tag vX.Y.Z -proof DIR` on the gate's proof, and
   `nightly` judges the nightly of the commit, waiting for it while it runs.
   Only then does `publish` wait for the `release` environment's approval: read
   the approval summary (the picks, the adapted paths and the reverts it lists),
   then a required reviewer approves it once, on the run's page (Review
   deployments → `release` → Approve and deploy), within the 7 days `artifacts`
   keeps its upload. Approved, it signs `SHA256SUMS`, creates the annotated tag,
   pushes and signs the images and creates the GitHub release; rejected, it
   publishes nothing.
7. Approve `release-main`, which waits for an approval of its own, then moves
   `main` to the release (§5). Approve it before dispatching the next highest
   release: until it runs, the new tag is stranded, and the next highest
   release's tag step refuses once `main` moves.
8. Delete the candidate branch:

   ```bash
   git push origin --delete validate/release/vX.Y.Z
   ```

A fix the release gate finds lands on `develop` first. A release from
`develop` takes no picks, so choose a later `develop` commit that holds the
fix, move the candidate branch to it, and dispatch the nightly and the release
again; a new run proves the commit from the start. Locally,
`make release-tag VERSION=vX.Y.Z PROOF=proof/<release>` applies the same proof
check to `HEAD`, tags it and does not push; a tag made that way publishes
nothing, because `release.yml` is the only path that publishes, and it does not
check the nightly, which `release.yml` does. What stops a person with write
access from pushing a `v*` tag by hand is the `release-tags` ruleset, not
either path (§12).

**Make a patch or backport.** A patch of the newest series, or a backport to
an older supported series, is cherry-picks of `develop` commits onto its
series' newest tag. Every fix lands on `develop` first, with its proof; the
pick is never written anywhere else.

1. Land the fix on `develop`, then land the patch's CHANGELOG section ("Write
   the release notes", above) unless the fix's own landing added it.
2. Build the candidate from the series' newest tag, picking the `develop`
   commits in order, the section's landing among them. The version must be
   that tag plus one:

   ```bash
   git fetch origin --tags
   make release-candidate VERSION=vX.Y.Z FROM=vX.Y.<Z-1> PICKS="<develop sha> <develop sha>"
   ```

   Each pick becomes one commit with one parent and a
   `Cherry-picked-from: <develop sha>` trailer in its last paragraph, which
   `proofrun bundle-message` writes; never use `git cherry-pick -x`. A pick
   that conflicts stops for you to resolve; then resume with
   `go run ./test/tools/proofrun release-candidate -continue` with the same
   flags and picks (it refuses `-continue` without picks, and a HEAD or a
   worktree that is not the candidate it built). The summary
   lists every path where replaying the picks onto the base differs from the
   candidate, with its diff, for the approval.
3. Push it, dispatch, approve and delete the branch exactly as in "Make a
   release", steps 3 to 8.

What `validate` holds a picked release to:

- **The carry check.** A release must hold every `develop` commit that any
  tag of an older series shipped, abandoned tags excepted. When it refuses, it
  lists the missing commits: add them as picks (a release from `develop`
  instead needs a later `develop` commit that holds them).
- **The develop-first check**, for the highest release: merging the candidate
  into `main`, and into every stranded tag, must change nothing but
  `CHANGELOG.md`. A fix of a fix touching the same lines is a known false
  positive: pick the follow-up. Only as a last resort name the paths in
  `ACCEPT_LOST=` and `-f accept_lost=`, and read each path's diff in the
  approval summary.
- **Which release moves what.** A patch of the newest series is the highest
  release: it is marked the latest and `release-main` moves `main` to it, by a
  merge whose tree is exactly the release's when it does not descend from
  `main`. A backport is never the latest, moves no image tag but its own
  `X.Y` and never moves `main`. A backport onto a base
  tag older than v0.4.1, the first release made this way, is refused.

Release a security fix in the newest series first, then backport it. The
carry check refuses the newer series' next release until it picks a fix an
older series shipped, so a backport released first leaves the newer series'
latest release without the fix until then. The order is not enforced.

**Set up release signing.** Once, before the first release (done on
2026-10-29: `deploy/cosign.pub` is committed, and the environment holds both
secrets and has required reviewers; it must admit exactly the branches
`validate/release/v*` and the tags `v*`, which the script below sets): a release signs
what it publishes, so `validate` refuses every dispatch until
`deploy/cosign.pub` is committed, and `publish` pushes nothing until the
`release` environment holds the private half. A repository administrator runs,
on their own machine, with `cosign` (2.6 or later), `jq` and a signed-in `gh`:

```bash
scripts/release-signing-setup.sh --dry-run    # every action, nothing run
scripts/release-signing-setup.sh              # asks for the key's password twice
```

It refuses a key directory (`--dir`, default `~/orkstack-release-key`) inside
any git work tree, an existing key file, and an environment that already holds
`COSIGN_PRIVATE_KEY` or a committed `deploy/cosign.pub` unless `--rotate`, all
before it writes anything. It then generates the pair with `cosign
generate-key-pair`, proves it by signing and verifying a file under
`release.yml`'s signing config (refusing a bundle that records a
transparency-log entry, as `release.yml` does), creates or updates the
`release` environment (deployments from branches `validate/release/v*` and
tags `v*` only, each policy compared by name and type and any other refused,
the caller a required reviewer unless `--no-reviewer`, so `publish` and
`release-main` wait for an approval; there is no self-review bar, and
administrators cannot bypass it), sets
`COSIGN_PRIVATE_KEY` (the whole `.key` file) and `COSIGN_PASSWORD`, and
copies the public key to `deploy/cosign.pub`. The password reaches cosign
through its environment and `gh` on stdin, never an argument or a file.
Commit `deploy/cosign.pub` through a pull request, and keep the `.key` file
and its password offline, apart, and never in a repository. Without the
script, the same by hand: `cosign generate-key-pair`; create the environment
`release` in the repository's settings, limited to the branch pattern
`validate/release/v*` and the tag pattern `v*` (Deployment branches and tags →
Selected branches and tags); `gh secret set
COSIGN_PRIVATE_KEY --env release < cosign.key`; `gh secret set
COSIGN_PASSWORD --env release`; and commit the `.pub` file as
`deploy/cosign.pub`. To rotate, run the script with `--rotate` and a new
`--dir`, or replace both secrets and `deploy/cosign.pub` together; a release
already published stays signed by the key its own tag carries, and each
deployment that trusts OrkStack's releases registers the new key before it
runs a release signed with it.

**Set up the release's tag App.** `publish` pushes the tag, and `release-main`
moves `main`, with a token of a GitHub App, because a ruleset can name an App as
a bypass actor and cannot name GitHub Actions. Without the App's two secrets in
the `release` environment, the job fails before anything is pushed and never
falls back to the API or the job's token. Fix it and dispatch again ("Finish a
failed release", above). In this order, as an owner of the organization and an
administrator of the repository:

1. Create the App. Open
   `https://github.com/organizations/orkstack/settings/apps/new?name=orkstack-release-tag&url=https://github.com/orkstack/orkstack&public=false&webhook_active=false&contents=write&workflows=write`
   and check the form before creating it: the webhook is not active, Contents
   and Workflows are "Read and write" and are the only permissions beyond the
   Metadata read GitHub requires, and it can be installed "Only on this
   account". An existing App that holds Contents alone needs Workflows "Read
   and write" added on its page, and the new permission accepted on its
   installation.
2. On the App's page, note the Client ID and the App ID, and generate a private
   key, which downloads a `.pem` file.
3. Install the App (Install App, then "Only select repositories") on
   `orkstack/orkstack` alone.
4. Add the Client ID and the private key to the environment. `publish` asks for
   the Client ID because `actions/create-github-app-token` deprecates its App ID
   input:

   ```bash
   gh secret set RELEASE_TAG_APP_CLIENT_ID --env release --repo orkstack/orkstack --body '<client id>'
   gh secret set RELEASE_TAG_APP_PRIVATE_KEY --env release --repo orkstack/orkstack <'<file>.pem'
   ```

5. Delete the local `.pem` file. The secret is the only copy, and it reaches only
   the secrets check and the action that mints the token, in the environment's
   approved jobs of a release candidate or tag run.
6. Apply the release rulesets (§6): check first, then apply. The apply adopts
   the hand-made `release tags` ruleset by name and names the App as the only
   bypass of `release-tags` and `main-release`:

   ```bash
   make github-release-rulesets
   make github-release-rulesets APPLY=1
   gh api repos/orkstack/orkstack/rulesets --jq '.[] | {name, id}'
   ```

So nobody but the App creates, moves or deletes a `v*` tag or updates `main`,
and neither the tag step nor `release-main` pushes with force: `main-history`,
which no one bypasses, refuses a rewrite or a deletion of `main` even from the
App. An administrator can still edit the rulesets. To rotate, generate a new
private key on the App's page, replace the secret and delete the old key there.
The App's write also reaches any branch no ruleset's `update` rule covers,
`develop` included (`develop-history` stops only rewrites and deletions), so its
private key lives only in the `release` environment, and a ruleset added for
another branch must not name this App.

The App holds the `workflows` permission because `release-main` moves `main`
over commits that change `.github/workflows/`, and because a tag on a commit
whose workflow files differ from the latest commit of every branch, as a
candidate's or a backport's can, is refused without it, "without `workflows`
permission" (<https://github.com/orgs/community/discussions/151442>,
<https://github.com/orgs/community/discussions/26164>,
<https://github.com/actions/checkout/issues/1421>). It lets the token change
workflow files on any branch no ruleset covers, which is why the key stays in
the environment and only approved jobs of a candidate or tag run hold the
token.

**Finish a failed release.** A release run is never re-run: `validate` and
`publish` refuse a second attempt of a run. Once a run has pushed its tag, the
one way to finish the release is to dispatch `release.yml` on the tag itself,
which runs the tag's own `release.yml` on the commit the tag names and never
tags:

```bash
gh workflow run release.yml --ref vX.Y.Z
gh run list --workflow release.yml --branch vX.Y.Z -L 1 --json databaseId   # <id>
gh run watch <id>
```

What it does depends on the version's GitHub release:

- **None:** it proves the commit again, then `publish` runs without the tag
  push: the build, the images (it overwrites an `X.Y.Z` image tag a failed
  attempt left, since no release announced it), the signatures, the `X.Y`
  image tags and the GitHub release, then `release-main`. A failed attempt may
  have moved `X.Y` already; it stays there until this run moves it again.
- **Published:** only `validate`'s first check and `release-main` run. This
  is how a tag whose `release-main` failed, was cancelled or was never
  approved reaches `main`.
- **A draft, or one the release App did not make:** the tag step refuses
  before any push ("Finish a half-published release", below).

A tag run refuses when a higher tag of its series exists, and takes no
`abandon`. A run that failed before its tag step, including a `nightly` job
that refused because the candidate's nightly was still running or had not
been dispatched, left no tag: dispatch the candidate again once the cause is
fixed, and the new run proves the commit from the start. A run its gate
cancelled, on a failing `fast` gate, is fixed on `develop`, and the candidate
rebuilt. A run cancelled while it waited for the `release-publish` group left
its tag, if any, to be finished the same way. A tag that cannot be finished
this way (a bug in its own `release.yml`) is abandoned ("Abandon a tag",
below). A published tag `main` never reached is stranded and does not block:
dispatching on its tag is the first remedy, and otherwise the next highest
release checks against it and moves `main` to a tree that holds it.

**Finish a half-published release.** The tag step of a tag run refuses any
GitHub release of the version that is not published: a draft, one the release
App did not make, or one without the checksums file and the archives. Delete
that release, keeping the tag, then dispatch on the tag again:

```bash
gh release delete vX.Y.Z --yes      # keeps the tag; never pass --cleanup-tag
gh workflow run release.yml --ref vX.Y.Z
```

**Abandon a tag.** A tag is never deleted. A tag above `main`'s release (the
highest tag `main` reaches) that
`main` cannot reach, that has no published release and that can never be
finished (its own `release.yml` cannot, for example) is abandoned: the next
patch of its series is cut from it, and the next candidate's dispatch names it.
A tag run never takes `abandon`.

```bash
make release-candidate VERSION=vX.Y.<Z+1> FROM=vX.Y.Z PICKS="<develop sha> …" ABANDON=vX.Y.Z
git push origin <candidate sha>:refs/heads/validate/release/vX.Y.<Z+1>
gh workflow run nightly.yml --ref validate/release/vX.Y.<Z+1>
gh workflow run release.yml --ref validate/release/vX.Y.<Z+1> -f version=vX.Y.<Z+1> -f abandon=vX.Y.Z
```

The abandoned version keeps its CHANGELOG section; the next release's pick
and its `develop` landing add the first line `Not released: abandoned,
superseded by vX.Y.<Z+1>.`. The tag step refuses an `abandon` tag that has any
GitHub release, is not above `main`'s release or is reachable from `main`. A
failed backport, below `main`'s release, cannot be abandoned: finish it by
dispatching on its tag, or cut its series' next patch from it, which then
holds what it shipped. An `X.Y` image tag the abandoned run moved stays there
until its series' next patch publishes.

**After the first publish,** make the nine packages public: each new
`ghcr.io/orkstack/<image>` starts private, and an anonymous pull fails until
it is public (on each package's settings page).

**Enable the merge gate.** The repository is public, so run
`make github-merge-gate` (check mode, read-only) and then
`make github-merge-gate APPLY=1`. Check mode refuses unless: you are an
administrator; the repository is public; for `QUEUE=1`, it is owned by an
organization; the default branch is `develop`; `origin/develop` is local
`develop`'s tree and holds `proof.yml`; the
GitHub Actions app has reported a successful `proof` check on `develop`'s tip or
on the head of the newest successful `proof.yml` run (a `validate/full/**`
push does it), and a successful `pr-title` check on the head of the newest
successful `pr-title.yml` run (any pull request with a good title does it);
squash merging is allowed (`allow_squash_merge`), with
`squash_merge_commit_title` `PR_TITLE` and `squash_merge_commit_message`
`PR_BODY`; Actions are enabled;
`.github/CODEOWNERS` names an account with write access (a warning with
`CODEOWNER_REVIEW=0`); and `MERGE_GATE_MODE` agrees with the applied
`develop-proof-gate` ruleset's `merge_queue` rule, which names `refs/heads/develop`
explicitly, so it cannot move with the default branch. It also checks the
release rulesets (§6) and the `release` environment's branch and tag policies.
A disabled `nightly.yml` is a

warning, and so is `allow_merge_commit` or `allow_rebase_merge` left on: the
ruleset refuses both anyway, and off they leave the merge box offering only
squash. The apply creates or updates the rulesets by name; every body is
unverified against the API until then, so read the API's answer before
anything else. The script fails closed on an API error: only a 404 reads as
"no such ruleset" or "variable unset", and a failed read or name lookup stops
the apply instead of posting a duplicate. `APPLY=1 QUEUE=1` adds the merge queue and then sets
`MERGE_GATE_MODE=queue` (it also finishes a half-applied queue, the rule
present and the variable unset); `APPLY=1` alone, later, unsets the variable first
and then removes the queue rule, so neither switch is ever looser than either
mode. After the first merge through a mode, run
`scripts/github-merge-gate.sh --verify-landed SHA` once. It is not run from a
private repository.

**Stop or clean up a proof.** `make proof-stop PROOF=proof/<name>` stops the
proof you started and the containers it labelled. A proof stopped this way (or
by a signal, or killed) leaves what its test processes owned: the passing
jobs' buckets its sweep did not reach (§2.1, its `integration/*.bucket`
files), each failing or killed process's bucket, Orker work roots and activity
containers. A bucket holds store volumes until it is removed, so a host that
kept them would run the next proof out of volumes.

`proofrun clean` removes them, and nothing else. Every local proof runs
`proofrun clean -remove` after its prerequisites are checked and before its
directory exists, keeps the listing as `cleanup.log`, and opens `setup.log`
with its summary, `cleanup: removed N buckets, N work roots, N containers of
dead proofs`; `scripts/integration.sh` runs it before each run, and
`make proof-clean` lists the same things (`REMOVE=1` removes them) by hand. It
reads the proof directories and `scripts/integration.sh` run directories of
every worktree of this repository, and removes:

- a bucket named `orkstack-<label>-<pid>-<suffix>` that a run recorded (its
  hand-off file, or the head of a process's log, where `s3bucket.Main` names
  the bucket it made) and the store still holds, or that the store lists;
- a work root under a worktree's `.data/work` (or `ORK_ORKER_WORKDIR`) named
  `<label>-p<pid>-<suffix>`. A dead root holding root-owned files (an
  activity container wrote them) is refused by the host's removal; it is
  emptied through a throwaway container of the first-party images' pinned
  alpine base instead, mounting only that root, with no privileged or host
  flags and a two-minute limit, and logged `removed through a container`. A
  failure there is listed and not retried;
- an activity container whose Orker id ends in a proof id and a pid
  (`proof.OrkerID`), or whose workspace lies in a work root that names a pid,
  whatever its Orker is called: a directory named `<label>-p<pid>-<suffix>`
  right under a worktree's `.data/work` (one since removed included) or
  `ORK_ORKER_WORKDIR`, read from the container's own mounts. A Playwright
  spec's Orkers work in such roots too, `e2e-<name>-p<pid>-<suffix>`
  (`orkerEnv` in `ui/e2e/harness.ts`);
- a proof's own container (its Temporal, its Playwright browser server),
  labelled `orkstack.proof`, whose owner (`orkstack.proof.owner`) is gone,
  and never one labelled with the id of a proof whose `proof.pid` says it
  still runs, whatever its owner label says. A proof's start sweeps these
  alone again, by the same rule, before it starts its own Temporal
  (`proofrun clean -remove -proof-containers`); on 2026-10-30 a live proof's
  browser server, labelled with a starter that had exited, was stopped that
  way 89 specs into its gate;

each only when the process its name records is gone, and never one whose pid
a still-running proof or `integration.sh` run recorded. A work root or a
container whose owner cannot be told is listed and left alone, and the
development bucket, the dev stack's work root and its Orker's containers are
never touched. The recorded names are the source of truth for buckets: the
development store, SeaweedFS 4.51 with its auth off, answers the S3 bucket
listing with no bucket at all.

## 11. Reference

### 11.1 Make targets

| Target | Does |
|---|---|
| `make check` | `make lint` (`go vet ./...`, gofmt, and `go tool staticcheck` with its default checks as built and with `-tags=integration`), `go vet -tags=integration ./...`, and `go test -short ./...` with the test cache kept, except for `GIT_STATE_PACKAGES` (the packages whose unit tests run git, whose reads the cache cannot see), run with `-count=1`; then `bun install --frozen-lockfile`, `bun run check` and `bun test test/` in `ui/`, the `ui-check` and `ui-unit` gates; no Docker |
| `make vuln` | `go tool govulncheck ./...` over the Go module, then `vuln-tools-buf` over the tool packages of `tools/buf`: the known vulnerabilities whose vulnerable code the module reaches. It needs the network, so it is in no proof gate; `ci.yml` and `nightly.yml` run it (§5) |
| `make proto-breaking` | `proofrun proto-bases` then `proofrun proto-check`: `buf breaking` of `proto/` against origin's release tags in the tree's history, under `buf.yaml`'s `WIRE_JSON` rules, by the buf `tools/buf` pins (built on the host; no Docker, no network once the tool module is fetched), and every removed element listed in `scripts/proto-removals.txt` with its BREAKING entry; `ci.yml` › `proto`, the full proof's `proto` gate and `make merge-check` run it (§5) |
| `make vuln-js` | `bun audit` over `ui/`: every advisory listed, a high or critical one fails unless `deploy/bun-audit.yaml` waives it. It needs the network, so it is in no proof gate; `nightly.yml` runs it (§5) |
| `make vuln-images` | build the release images for linux/amd64 (`make dist`, `make release-images`; `LAYOUTS=<dir>` scans layouts already built) and scan each with the Grype `deploy/grype-image.txt` pins, by `deploy/grype.yaml`: a fixed high or critical vulnerability fails. It needs the network, so it is in no proof gate; `nightly.yml` runs it (§5) |
| `make release-notes-check` | every published `vX.Y.Z` release's body, above its image footer, against `dist notes` of its `CHANGELOG.md` section: a release that differs fails, naming the version and its first differing line. It reads the releases with `gh` over the network, so it is in no proof gate; `nightly.yml` runs it (§5) |
| `make release-notes-publish VERSION=vX.Y.Z` | the one way to change a published release's notes: it rebuilds the body from the `CHANGELOG.md` section above the footer the release already has, shows the diff, and runs `gh release edit` only after a yes typed at a terminal; it refuses a release whose body has no footer (§10) |
| `make proof` | the full proof, the merge gate |
| `make proof-ui` | the same; the full proof already runs the UI suites |
| `make test-race` | the race gate's `go test`, without its ledger: `-race -short` over `RACE_PACKAGES` (default `./...`), `RACE_COUNT` times (default 1) |
| `make fuzz` | the fuzz lane: every Fuzz target, sharing `FUZZ_BUDGET` (default 45m) or given `FUZZTIME` each, logs and crashers under `FUZZ_OUT` |
| `make proof-nightly` | the nightly tier |
| `make proof-release` | the pre-release gate |
| `make proof-gpu` | the GPU-host tier's gate alone, on the GPU host (§2.4) |
| `make release-candidate` | build a release candidate locally and run every release check that needs no workflow: `VERSION=vX.Y.Z FROM=<develop sha or base tag>`, with `PICKS="<develop sha> …"`, `ABANDON=<tags>` and `ACCEPT_LOST=<paths>` as needed; it pushes nothing (§10, "Make a release") |
| `make release-tag` | tag HEAD after a passing release proof and a passing GPU-host-tier proof of it (`GPU=`, §2.4); it pushes nothing and never moves `main` |
| `make dist` | the release's binaries, archives and `SHA256SUMS` for `VERSION=vX.Y.Z` |
| `make release-images` | the release images as OCI layouts under `OUT`, for `PLATFORMS` |
| `make release-smoke` | build both for this machine and run `compose.yaml` on those images |
| `make quickstart-smoke` | run the README's Quickstart as written on a fresh clone of the working tree; `nightly.yml` › `quickstart` and `release.yml` › `artifacts` run it (§5) |
| `make examples-smoke` | the same, then every shipped example with no inputs on that stack, reaching `httpbin.org` and `github.com`; `nightly.yml` › `examples` runs it (§5) |
| `make proof-costs` | regenerate the integration and UI cost ledgers from a proof (`FROM=`, and for a CI proof `RUN_ID=`, `ALLOW_UNLANDED=1`) |
| `make proof-observability` | only the observability gate; never merge-eligible |
| `make proof-stop` | stop one proof and everything it started |
| `make proof-clean` | list, or with `REMOVE=1` remove, what test processes that are gone left (`proofrun clean`) |
| `make github-merge-gate` | check or apply the required-check settings |
| `make github-release-rulesets` | check, or with `APPLY=1` apply, the release rulesets (§6) |

### 11.2 The lists

| File | Format | A bad row |
|---|---|---|
| `scripts/proof-allowed-skips.txt` | suite, package, test, reason | a skip with no entry, or an entry naming no listed test, fails |
| `scripts/proof-nightly-tests.txt` | package, test, covering tests, approved, reason | a stale name or a missing covering test fails the plan |
| `scripts/proof-gpu-tests.txt` | package, test, covering tests, approved, reason; a `# paths:` header | a stale name or a missing covering test fails the GPU gate; a proof off the GPU host records every row `host-deferred` (§2.4) |
| `scripts/proof-nightly-specs.txt` | spec, covering specs, approved, reason | a stale spec or a missing covering spec fails the UI plan; a full proof defers the rows its base also carries |
| `scripts/proof-gpu-specs.txt` | spec, covering specs, approved, reason | the same checks, and a spec on the nightly list too is refused; a proof off the GPU host records every row `host-deferred` (§2.4) |
| `scripts/proof-quarantine.txt` | suite, package, test, owner, since, review-by, reason | structure, budget, a stale name, or an allowed-skip overlap fails; an expired entry stops excusing |
| `scripts/proof-test-costs.tsv` | package, test, seconds | an unmeasured test gets the conservative default |
| `scripts/proof-ui-costs.tsv` | spec file, wall seconds | an unmeasured spec gets 160 s |

### 11.3 `proofrun`

| Subcommand | Flags |
|---|---|
| `unit` | `-out DIR`, `-allow FILE`, `-quarantine FILE`, `-quarantine-base FILE`, `-race`, `-short`, `-count N` |
| `fuzz` | `-out DIR`, `-budget DURATION` or `-fuzztime DURATION`, one of the two |
| `proto-bases` | `-at COMMIT`, `-o FILE`; optional `-tags FILE` reads a pre-fetched local tag listing in `git ls-remote --tags` format instead of contacting the remote |
| `proto-check` | `-bases FILE` |
| `integration` | `-out DIR`, `-bin DIR`, `-jobs N`, `-namespace-prefix S`, `-costs FILE`, `-allow FILE`, `-quarantine FILE`, `-quarantine-base FILE`, `-run REGEX`, `-plan-only`, `-plan FILE`, `-shard K`, `-shards N`, `-matrix-out FILE`, `-nightly FILE`, `-nightly-mode MODE`, `-nightly-base FILE`, `-tier TIER`, `-proof-id S`, `-base-commit SHA`, `-merge-base SHA`, `-print-progress`, `-fail-fast`, `-ci`, `-lists-changed FILE`, `-pr-number N`, `-pr-head-sha SHA`, `-pr-base-sha SHA`, `-pr-contains-base BOOL`, `-ui-shards N`, `-nightly-specs FILE` |
| `compile` | `-out DIR` |
| `gpu` | `-out DIR`, `-list FILE`, `-base FILE`, `-host`, `-tier TIER`, `-bin DIR`, `-print-progress` (§2.4) |
| `ui-ledger` | `-report FILE`, `-list FILE`, `-plan FILE`, `-out DIR`, `-config FILE`, `-log FILE`, `-shard K`, `-part NAME` |
| `ui-plan` | `-list FILE`, `-costs FILE`, `-shards N`, `-out FILE`, `-matrix-out FILE`, `-nightly-mode MODE`, `-nightly-specs FILE`, `-nightly-specs-base FILE`, `-gpu-specs FILE`, `-gpu-specs-base FILE`, `-gpu-host`, `-run-files-out FILE` |
| `gpu-specs` | `-out DIR`, `-specs FILE`, `-list FILE`, `-report FILE` (repeatable), `-log FILE`, `-config FILE`, `-tier TIER` (§2.4) |
| `record` | `-dir DIR`, `-tier TIER`, `-name S`, `-commit SHA`, `-branch S`, `-tree-start SHA`, `-tree-end SHA`, `-clean-start BOOL`, `-clean-end BOOL`, `-base-ref REF`, `-base-commit SHA`, `-merge-base SHA`, `-jobs N`, `-ui-workers N`, `-temporal MODE`, `-temporal-image IMAGE`, `-temporal-address ADDR`, `-image-tag TAG`, `-images FILE`, `-image-tag-own`, `-gates-override S`, `-part NAME`, `-attempt N`, `-out-dir DIR`, `-plan FILE`, `-ui-plan FILE`, `-setup-log FILE`, `-status N` |
| `merge` | `-plan FILE`, `-ui-plan FILE`, `-parts DIR`, `-jobs DIR`, `-nightly-specs FILE`, `-out DIR`, `-name S`, `-ci-run-id S`, `-ci-attempt N`, `-ci-event S`, `-ci-url URL`, `-proto-bases FILE`, `-stopped`, `-gpu-tier` |
| `verify` | `-proof DIR`, `-nightly DIR`, `-gpu DIR`, `-proto-bases FILE`, `-release`, `-tag S`; or, for `release.yml`'s nightly check, `-commit SHA` with `-nightly DIR` and `-nightly-jobs FILE` |
| `temporal-args` | `-compose FILE` |
| `temporal-log` | `-container NAME`, `-out FILE`, `-max-bytes N`, `-timeout D` |
| `costs` | `-from DIR`, `-costs-out FILE`, `-ui-costs-out FILE`, `-run-id N`, `-repo OWNER/NAME`, `-allow-unlanded` |
| `push-layout` | `-layouts DIR`, `-registry HOST`, `-namespace S`, `-tag TAG`, `-out FILE` |
| `layout-digests` | `-layouts DIR`, `-registry HOST`, `-namespace S`, `-tag TAG`, `-out FILE` |
| `touches` | `-base REF`, `-gate-files` |
| `clean` | `-remove`, `-proof-containers` |
| `job-log` | none: the job log on standard input, the bounded log on standard output (§7) |
| `task-limits` | `-out FILE`, `-when start` or `-when failure`: rows appended under one header; exit 0 whatever it could read or write, 2 for a wrong invocation |
| `read-audit` | `-root DIR`, `-out FILE`, `-golist FILE`, `-testlog DIR=FILE` (repeatable), `-strace FILE` (repeatable), `-dir PATH` (repeatable), `-note TEXT` (repeatable, a header line): unites the files a test run, a traced process tree and `go list -test -deps -json` read, plus whole directories, into one report of repository-relative paths; a report and never a gate, and a path missing from it is not shown to be unread |
| `task-sample` | `-out FILE`, `-peak FILE`, `-interval D` (default 5s): samples until SIGTERM, SIGINT or SIGHUP, rewriting the peaks file whenever a peak rises; exit 0 whatever it could read or write |
| `pr-title` | `-title` the pull request's title: exit 0 for a Conventional Commit, 1 for anything else, an empty title included, 2 with no `-title` (§5, §6) |
| `base-ref` | `-ref-name S`, `-ref-type branch` or `tag`, `-pr-base S`, `-merge-group-base S`, `-commit SHA`, `-repo DIR`: prints the ref's base, `develop` or a release's base tag; a pull request or merge group into anything but `develop` exits 1 (§5) |
| `release-check` | `-kind candidate` or `tag`, `-ref-name S`, `-sha SHA`, `-version S`, `-abandon CSV`, `-accept-lost CSV`, `-releases FILE`, `-app-login S`, `-repo DIR`, `-output FILE`, `-summary FILE`: `release.yml` › `validate`'s release checks (§5) |
| `release-candidate` | `-version S`, `-from SHA or TAG`, `-picks "SHA …"`, `-abandon CSV`, `-accept-lost CSV`, `-continue`, `-repo DIR`: builds a candidate locally, runs the checks that need no workflow and pushes nothing (§10) |
| `bundle-message` | `-pick SHA`, `-message-file FILE`, `-out FILE`: a pick's commit message with its `Cherry-picked-from:` trailer (§10) |
| `release-main` | `-tag S`, `-remote URL`, `-releases FILE`, `-app-login S`, `-workdir DIR`: moves `main` to a highest release, by fast-forward or a merge whose tree is the release's, and prints what it did (§5) |


### 11.4 The scripts

`scripts/proof-observability.sh` runs the observability gate.
`scripts/proof-part.sh` runs one CI part. `scripts/proof-stop.sh` stops a
proof. `scripts/proof-clean.sh` lists and removes what test processes that are gone left (`proofrun clean`; every proof and `scripts/integration.sh` run it first).
`scripts/proof.sh` is the entry point behind every proof target.

### 11.5 Measured numbers

- The full proof's baseline on a 16-core host: about 90 minutes before
  sharding, with the integration suite at 3,693 s and Playwright at 1,598 s.
- The sharded CI graph's reference: ten integration shards, five UI shards and
  five activity-fixture shards (`shell`, `json`, `git`, `template`, `http`);
  about 306–426 runner-minutes was measured while there were four.
- Wall time of one full proof: 14.6 minutes sharded in CI (run 40438152385, a
  `validate/full/**` push, 2026-10-27, before the race gate joined the full
  tier), and 78.0 minutes as one local part on the 16-core host (2026-10-28,
  race gate included). That gap is why a CI proof is the default merge path
  (§10).
- `fast`'s cancel (§5) adds nothing to a green run. On a failing gate it
  cancels when `fast` ends, which was 12.3 and 16.2 minutes after the run
  began in runs 40797687107 and 41001701958, while their shards ended 13 to 22
  minutes in: it saves the runner time the shards had left then, which no run
  with the cancel has measured yet.
- `make check` (lint, `go vet -tags=integration ./...`, `go test -short ./...`,
  before it ran the UI's gates, which took 17 s and 4 s more when measured on
  2026-11-06), measured 2026-10-21 on a quiet 16-core host: with a warm build and test
  cache, 11 s at 16 CPUs and 7 s at 2 CPUs (`taskset -c 0-1`), since unchanged
  packages come from the test cache; with a cold build cache, 120 s at 16 CPUs
  and 377 s at 4 CPUs (`taskset -c 0-3`). A cold cache recompiles the suites
  and is the number the `ci.yml` › `check` job records on a runner, so a
  2-vCPU runner's cold `check` takes longer than the two-minute warm target.
  Those figures are from before staticcheck joined `make lint`.
- staticcheck in `make lint` (`go tool staticcheck ./...`, then the same with
  `-tags=integration`), measured 2026-10-28 on a 16-core host whose load
  average was 7–9. It keeps each package's results, so with nothing changed a
  run took 1.7 s at 2 CPUs (`taskset -c 0-1`). After edits to about thirty
  packages the two runs took 37 s and 14 s at 16 CPUs (5 m 19 s and 1 m 58 s of
  CPU). With a cold build cache and a cold staticcheck cache they took 69 s and
  14 s (9 m 48 s and 2 m 0 s of CPU), most of the first run being the
  dependencies' export data that `go vet` otherwise warms; after a cold
  `go vet ./...` (41 s, 6 m 22 s of CPU) they took 30 s and 14 s (4 m 37 s and
  2 m 1 s of CPU). So lint adds about 6.6 CPU-minutes on a cold runner, about
  four minutes on two vCPUs, if it parallelises as it did here; that is why
  the `ci.yml` › `check` step and the `proof.yml` › `fast` step each have five
  minutes more than they had. The
  runner's own figure replaces this estimate once a run has recorded it.
- The race gate (§2.3): `go test -race -short -count=1 ./...` took 573 s on
  2026-10-27 on a 16-core host whose load average was 15–29 for the whole run,
  another agent's race run beside it, `internal/engine` the long pole at 515 s
  and `internal/api` at 199 s; the unit gate, without `-short` and without the
  detector, takes 160–360 s alone. A second run took 632 s of wall under a load
  average of 30–70 and 1,744 CPU-seconds (user 1,664, sys 80). Dividing the
  CPU-seconds by 16 cores gives 110 s, which is not a floor: `internal/engine`
  is one long package, and its own path bounds the gate. Neither run was
  quiet, so neither is the gate's cost on the proof host; the first full proof
  that runs it is. A third run, of the `internal/engine` test binary alone
  (`-short`, one run) pinned to four CPUs with `taskset -c 12-15` under a load
  average of 15–30, took 545 s: the package is bound by a few long
  single-threaded tests (one took 172 s), not by cores, so four CPUs did not
  lengthen it. That is a data point for a 4-vCPU runner on this host's cores,
  not a measurement on one, and it leaves the 30-minute timeout per run (§2.3)
  about 3.3 times the longest package's time.
- A CI runner, as run 40411125174 recorded it (`ubuntu-24.04` on a private
  repository; that measurement is no longer taken): 4 CPUs and 16 GB, with
  14.3–14.8 GiB available
  before a part, sequential writes of 59–457 MB/s and reads of 235–534 MB/s
  on its work disk, and a p95 fsync of 0.2–10 ms; `PROOF_JOBS=2`, ten
  integration shards and five UI shards fit the budget.

## 12. Known gaps

- **The proto gate's Orker expand-then-use checks start at v0.5.0.** Every
  v0.4.x base predates `scripts/orker-rpcs.txt` and
  `scripts/engine-served-rpcs.txt`; against such a base the gate falls back to
  the base's buf image for served procedures and checks no removal or
  deprecation, and says so by name. The protection starts with bases from
  v0.5.0 on; for the v0.5 cycle the reviewer judges the expand-then-use rule.
- **The gate is not enforced yet.** The repository is public, so rulesets are
  available, but `scripts/github-merge-gate.sh`'s apply has not been run: no
  `develop-proof-gate` ruleset requires the `proof` check, and the companion
  `gate-files-owner-review` ruleset does not yet require the code-owner
  approval that `.github/CODEOWNERS` asks for on the proto removal list and
  other code-owned files. Until a maintainer runs `make github-merge-gate
  APPLY=1`, `develop` moves only by `AGENTS.md` §11.3's local path.
- **`main` is under a ruleset the script did not apply.** A ruleset named
  `main`, active since 2026-10-27 and made by hand, covers `main` (the default
  branch until `develop` replaced it): it refuses deletion, force pushes,
  creating and updating the ref, and unsigned commits, and its pull-request
  rule asks for one approval and a code-owner review, with the repository's
  admin role able to bypass it always. Its `update` rule names no App, so it
  would refuse `release.yml` › `release-main`; the release rulesets
  (`main-history`, `main-release`, §6) replace it before the first release
  made under `AGENTS.md` §11.3, "Releases". What it holds is read from the API
  (`gh api repos/orkstack/orkstack/rulesets`), not from the repository.
- **The release model has not run on GitHub yet.** Candidate branches, the
  tag run, `release-main`, the develop-first and carry checks and the release
  rulesets are proven by `proofrun`'s tests (`release-main` against a local
  smart-HTTP remote); v0.4.1 is the first release made this way.
- **The merge queue is optional and not applied.** The repository is
  organization-owned, so the queue could be (`APPLY=1 QUEUE=1`). Queue-less
  mode is the default: `proof` runs the real proof on the pull request, and
  `strict_required_status_checks_policy` makes the tested tree the landed
  tree.
- **A title is checked, not the subject that lands.** `pr-title` reads the pull
  request's title, and the repository's defaults make it the squash commit's
  subject, but whoever merges can edit the subject in GitHub's merge box and no
  check reads the edit. `make merge-check PROOF=` reads the subject on the local
  path, where nothing can change it afterwards. A squash through the gate, and
  `pr-title` itself, have not yet run on GitHub.
- **The full proof has passed on GitHub only on `validate/full/` pushes.**
  Runs 40388322907 and 40438152385 passed, but never as the required check of
  a pull request: the one `pull_request` run, a Dependabot pull request,
  failed, and no `merge_group` run exists. The pull-request and queue paths
  are unexercised until the gate is applied, and no test checks their shape.
- **The label gate has not run on GitHub.** No test holds the workflows' shape
  or evaluates their expressions, and these can only be seen there: that GitHub renders `verdict`'s `name:` so that
  the required check matches it, and renders a skipped one as anything but `proof`;
  that a later `proof` replaces the earlier red one of the same head on the merge
  box, as a close and reopen's does; that a `labeled` event's payload already lists
  the label; that the label's run gets the token its `permissions:` ask for, as an
  event from a person rather than from Dependabot; and that
  `scripts/github-merge-gate.sh --verify-landed SHA`, which reads the first `proof`
  check GitHub lists, finds the passing one when the head also holds the red one. Each fails closed: the pull request stays unmergeable, and
  pushing a new labelled head takes `proof.yml`'s own path.
- **Wall-clock budgets on fewer CPUs.** Each wall-clock budget is checked by the
  test that holds it. `internal/testsupport/proof`'s `Timing.Check` (Go) and
  `scaledBudgetMs` in `ui/e2e/budget.ts` (the Playwright specs) hold a
  measurement to its reference bound, scaled by 16 (the reference host's CPUs,
  `proof.ReferenceCPUs`) over the host's CPUs when the host has fewer than 16,
  and never below the reference bound. On a host with 16 or more CPUs the
  reference bound applies exactly. The host's CPU count is the larger of the
  CPUs the process may run on and the host's online CPUs, so `taskset` never
  widens a bound. Every check prints one line in the test's output,
  `timing held|miss: id=... measured=...s bound=...s reference=...s cpus=N label=...`,
  and a miss beyond its bound fails the test where it is checked. The scaled
  budgets are the soaks' live `GetRun` p95 (`getrun-live-p95`, 2 s on the
  reference host) in `TestIntegration_AFanOutAtAReducedItemCeilingMeetsItsThresholds`,
  `TestIntegration_AnItemCeilingRunCarriesOnAtAReducedCeiling`,
  `TestIntegration_ATaskCeilingRunCarriesOnAtAReducedCeiling` and the
  default-ceiling soaks, and the render budgets of
  `run-page-ceiling.spec.ts` and `run-page-reduced-ceiling.spec.ts` (7.5 s
  while the run is live, raised from 5 s on 2026-12-10, and 5 s once it has
  finished) and of `each-fan-out-ceiling.spec.ts` (5 s). The run page's 60 s wait for its header to
  draw is not scaled: a header that never draws within 60 s fails on any host.
  The other soak bounds (`getrun-archive-p95`, `events0-read` and
  `replay-slowest`) use `Timing.CheckReference` and are held to the reference
  on every host. On a 4-vCPU CI runner the scaled bounds are 8 s for the
  `GetRun` live p95, 30 s for a live run page at the task ceiling, and 20 s for
  a finished one and for the fan-out's pages. A reference bound changes only
  with the user's approval. A proof on a host of at least 16 CPUs enforces the
  reference budgets exactly; a tag proved on a smaller CI runner rests only on
  the scaled bound.

  Besides its budget, what bounds the soaks' live `GetRun` on every host is
  what it reads: the soaks' live `GetRun`s go through a counting reader, and each must read at least one history
  event, at most 110% of the events and at most 110% of the bytes the
  generation it read holds (the history is scanned once, in events and in
  bytes; the margin is for the instant between the read and the count), and
  at most 4 saved-state objects (a read takes 1 or 2). They fail the test on
  every runner, being counts and sizes, and were calibrated on 160 reads of
  the three tests on the reference host, the bytes on the last 40
  (`internal/engine/getrun_structure_test.go` holds the calibration). They
  bound what is read, not what reading it costs: a slower decode or a larger
  saved state shows only in the wall-clock numbers, which a proof on the
  reference host enforces, and the evidence records the cost per thousand events
  (`ms_per_1000_events`) and the saved-state bytes to read it by. The run
  page's budgets, live and finished, have no structural counterpart at all.
- **The scale tests are never raced.** The race gate runs `-short`, which
  skips the history-guard, ten-thousand-item and closure-cost tests, so those
  run under the race detector nowhere; the unit gate passes them without it
  (§2.3). A test that asserts an absolute cost and runs under `-short` must
  scale its bound under the detector (`raceBuild` in `internal/engine`), as the
  continuation and definition-reference tests do.
- **The nightly race repeat's skips are held to nothing.** The repeat is
  `-short`, and the nightly proof has no unit ledger to hold a skip to (the
  full proof's merger does, §7.1), so a test that skips there narrows what the
  lane hunts without failing it; the ledger summary counts the skips.
- **The nightly lanes' time grows with the code.** The race repeat runs three
  runs of its packages, so a new package lengthens a nightly; the CI job's
  limit (`proof.yml` › `race-repeat`) is its bound. The fuzz lane is bounded
  by construction: its budget is its whole time, shared by the targets, so a
  new target shortens every turn instead of lengthening the lane (§2.3), and
  a unit test fails when the targets no longer fit the budget at the minimum
  turn. What that leaves unmeasured: the lane's real overhead per target on a
  runner (the assumed 45 seconds is conservative, not measured there), and
  the fuzzing a turn of a minute or so finds, which is shorter than the two
  minutes each target had when the lane was a fixed time.
- **Nothing mechanical reads GitHub's nightly before a merge.** `make
  merge-check` asks for no nightly proof (rule A is retired, §6), and the
  `proof` check does not read `nightly.yml`, and since 2026-10-28 a red
  nightly holds no merge (`AGENTS.md` §11): it is read after a merge, by the
  latest run on `develop` (§10), and acted on as the next work. Between a merge
  and the next run the deferred tests have not seen `develop`'s tip, and a

  regression only they can see is found by that run, not at merge; the
  pre-release gate runs them all before a tag.
- **The observability gate first ran on GitHub in a release dispatch.**
  The release gate always runs it; its first run on a hosted runner was the
  dry run 40979860354 on 2026-10-30, and it passed there and in every release
  run since, v0.1.0's included.
- **`release.yml` passed on GitHub for v0.1.0, on its third attempt.**
  Release run 41080710050 (2026-10-30) published v0.1.0: its first attempt
  stopped in the `nightly` job, whose bounded wait for the nightly it checks
  ran out; its second failed in `publish`, after the tag had been made through
  the API, when the registry refused (`permission_denied: write_package`) the
  first push to an image package that did not exist yet; the third,
  re-running the failed jobs, kept that tag and published everything. The
  one-approval job graph, `artifacts` and its release smoke, the `nightly`
  job and its wait, and the tag made through the API have therefore all run
  there. `nightly.yml` has six jobs, `nightly`, `vuln`, `vuln-js`,
  `vuln-images`, `quickstart` and `examples`; `vuln-js`, `vuln-images`
  and `examples` have not run on GitHub yet, and the other three have, as has `proof.yml` as a
  reusable workflow through them (`workflow_call`); `quickstart` passed in nightly 41080705584 in 2 min 11 s,
  under the 40 minutes its job allows (5 minutes cold on the 16-CPU reference host). The
  first release dispatch (run 40979860354, a dry run on `main` under the old
  `tag` input) failed in `artifacts`, at the release smoke: the script handed
  docker the relative `dist/layouts`, which docker reads as a volume name; the
  script now resolves it.
  The release `gate`'s wall-clock budgets are scaled to its 4-vCPU runner (§12,
  "Wall-clock budgets on fewer CPUs"), so the runner's size alone does not fail
  a budget that holds at the scaled bound.
- **The proof's `race` part has run on GitHub.** The `race` part of the
  full and release tiers passed on hosted runners in the release dry run
  40979860354 on 2026-10-30, in the CI full proof 41001701958 of
  `validate/full/v0.1.0-4`, and in every attempt of release run 41080710050,
  v0.1.0's. The other lanes have run there too: the
  `vuln` jobs of `ci.yml` (run 40706033375) and `nightly.yml`, and the
  nightly's `race-repeat` part, passed in their first runs on 2026-10-28, and
  its `fuzz` part ran its whole 105-minute budget in nightly 40706217000 and
  found a real crasher (`pkg/artifacts`, a run-index status the writer never
  spells), kept as a seed.
- **`kind-orker.yml` has not passed on GitHub yet.** `scripts/kind-orker.sh`,
  and through it `scripts/k8s-orker-check.sh`, passed on a developer's host
  (kind v0.33.0, Kubernetes 1.37.0, containerd 2.3.4, Linux 7.2). Its first run
  on GitHub (40965501413, of `2d95c0f3` on 2026-10-29) built the cluster and
  the images, and on the hosted runner's kernel (7.0, inside kind) every
  prerequisite held and the user-namespaced shape passed its run with
  artifacts and both network modes, its cgroups and its cancel, in under four
  minutes. It
  then failed at the limits check, which still expected a task above the
  per-task cap to fail at dispatch after resource placement had moved that
  refusal to submit. The rest of the check, the privileged shape and the
  rootless measurement, after lifting the runner's AppArmor restriction, have
  not run there. The check has run against kind clusters only; a cluster of
  another make is checked by its operator.
- **`fast`'s cancel has not run on GitHub.** No test runs its step; the
  merger is proven over run
  40965510239, a release dry run whose `fast` failed on a product failure and
  which was then cancelled by hand while seven shards ran: its `proof` job
  still ran on `always()` and failed, and its cancelled shards read as parts
  no rule lets run again. Only a run can show that a cancel asked for from
  inside the run behaves the same, what conclusion GitHub gives `fast`'s own
  job, whose cancel step is running when the cancel arrives, and what the
  cancel saves (§11.5).
- **The nightly soaks' thresholds were measured on a 16-core host.** A threshold
  missed on a 4-vCPU public runner is never silently changed. The live `GetRun`
  p95 and the run page's render budget are scaled to the runner's CPUs (above),
  and the other soak bounds are held to the reference on every host, so a
  nightly's wall-clock miss beyond those bounds fails that nightly.
- **Base-cache sizing is unmeasured at concurrency.** The 8-entry, 128 MiB
  cache is documented arithmetic, not a measured miss rate; a setting needs a
  measurement first, with the user's approval.
- **Only the `release tags` ruleset refuses a tag pushed by hand.** `make
  release-tag` and `release.yml` › `publish` are the only paths that check a
  release proof, and a hand-pushed tag checks none. Until the ruleset holds the
  `creation` rule and the App's bypass (§10, "Set up the release's tag App"), it
  refuses moving and deleting a `v*` tag but not creating one, and for
  as long as it names another bypass actor that actor can push one. What it
  holds is read from the API (`gh api repos/orkstack/orkstack/rulesets`), not
  from the repository.
- **The tag step's push has not run on GitHub.** Its tests run the step as
  written with the real git against git's own http-backend behind a token check,
  with the action that mints the token stubbed. So the token's minting, GitHub's
  acceptance of the App's push under the ruleset, and whether GitHub asks that push
  for the `workflows` permission (§10, "Set up the release's tag App") are first
  seen when a release runs.
- **§11 3j**: no run moves an image tag between two attempts. The digest is
  pinned at create, so a moved tag never reaches a stored version; the claim is
  a known gap rather than a test.
- **An Orker-only Temporal cut is a named follow-up.** C28, C29 and C35 cut
  every worker's connection, the Orkers' included; a cut of one Orker's alone
  is not yet a dedicated test.
