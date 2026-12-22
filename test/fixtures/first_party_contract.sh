#!/usr/bin/env bash
#
# first_party_contract.sh — the per-image contract fixtures of the first-party
# transform images, activity-json, activity-git and activity-template, of
# activity-file's scratch, and of activity-http (docs/ACTIVITY_IMAGES.md).
#
# Like the mandatory Bash fixture (bash_activity_contract.sh, which stays
# standalone), it runs an image against the ABI with no Orkflow, no Temporal,
# no OrkStack binary and no SDK in any language: docker, jq, cat and a
# redirect. Every case builds one /orkstack workspace, runs the image under the
# contract's §9.2 flags with --network none, and checks what the image wrote.
# A case that stands for a task's `env:` adds `-e NAME=value` — exactly how the
# Orker passes `env:` to a container.
#
# For http the fixture builds one test-only image FROM <image>, tagged with
# this process's token and removed on exit. It adds the curl shim at
# /usr/local/bin/curl (records argv and execs /usr/bin/curl), a small loopback
# server of busybox nc plus handler (offline inside --network none), and strace
# (pinned strace~6.19, Alpine 3.24's base version) for H1. ALPINE_MIRRORS
# overrides the Alpine mirrors that test image's apk reads, as it does for the
# image Dockerfiles' ARG.
#
#   usage:  bash test/fixtures/first_party_contract.sh <json|git|template|file|http> <image>
#   exit:   0 all assertions passed
#           1 an assertion failed
#          77 a prerequisite is absent (AGENTS.md §11.1 skip convention);
#             ORK_REQUIRE_INFRA=1 turns that into a failure instead.
#
# There is no per-case skip: a missing prerequisite exits 77 BEFORE any case
# runs, so a completed run always prints `skipped: 0`.

set -uo pipefail

NAME=${1:-}
case "$NAME" in
  json|git|template|file|http) ;;
  *) printf 'usage: %s <json|git|template|file|http> <image>\n' "$0" >&2; exit 1 ;;
esac
IMAGE=${2:-localhost:5001/orkstack/activity-$NAME:dev}

GRACE=${ORK_ACTIVITY_TEST_GRACE:-5}          # cancellation grace period, seconds
DEADLINE=${ORK_ACTIVITY_TEST_DEADLINE:-30}   # bound on every wait, seconds

VALUES_MAX_BYTES=262144

# ---------------------------------------------------------------- reporting --

PASSED=0
FAILED=0
SKIPPED=0


bold()  { printf '\033[1m%s\033[0m\n' "$*"; }
info()  { printf '     %s\n' "$*"; }

section() {
    printf '\n'
    bold "── $1"
}

pass() { PASSED=$((PASSED + 1)); printf '  \033[32mPASS\033[0m %s\n' "$1"; }
fail() { FAILED=$((FAILED + 1)); printf '  \033[31mFAIL\033[0m %s\n' "$1"; }
skip() { SKIPPED=$((SKIPPED + 1)); printf '  \033[33mSKIP\033[0m %s\n' "$1"; }

check() {   # check <description> <expected> <actual>
    if [[ "$2" == "$3" ]]; then
        pass "$1"
    else
        fail "$1"
        info "expected: $2"
        info "actual:   $3"
    fi
}

contains() {  # contains <description> <needle> <haystack>
    if [[ "$3" == *"$2"* ]]; then
        pass "$1"
    else
        fail "$1"
        info "expected to contain: $2"
        info "actual: ${3:-(empty)}"
    fi
}

absent() {  # absent <description> <needle> <haystack>
    if [[ "$3" != *"$2"* ]]; then
        pass "$1"
    else
        fail "$1"
        info "must not contain: $2"
        info "actual: $3"
    fi
}

differs() {  # differs <description> <a> <b>
    if [[ -n "$2" && "$2" != "$3" ]]; then
        pass "$1"
    else
        fail "$1"
        info "first:  ${2:-(empty)}"
        info "second: ${3:-(empty)}"
    fi
}

# ------------------------------------------------------------ prerequisites --

skip_run() {
    printf '\n\033[33mSKIP\033[0m %s\n' "$1"
    if [[ "${ORK_REQUIRE_INFRA:-0}" == "1" ]]; then
        printf 'ORK_REQUIRE_INFRA=1, so a missing prerequisite is a failure.\n'
        exit 1
    fi
    exit 77
}

# The container CLI: docker, or any CLI that speaks its grammar, such as the
# podman CLI (ORK_DOCKER_BIN=podman). Every `docker` below is this one.
DOCKER_CLI=${ORK_DOCKER_BIN:-docker}
docker() { command "$DOCKER_CLI" "$@"; }

command -v "$DOCKER_CLI" >/dev/null 2>&1 || skip_run "$DOCKER_CLI is not installed"
docker version --format '{{.Server.Version}}' >/dev/null 2>&1 ||
    skip_run "the docker daemon is not reachable"
command -v jq >/dev/null 2>&1 || skip_run "jq is not installed"
command -v sha256sum >/dev/null 2>&1 || skip_run "sha256sum is not installed"
docker image inspect "$IMAGE" >/dev/null 2>&1 ||
    skip_run "image not present locally: $IMAGE (build it with: make -C images images)"

# ------------------------------------------------------------- the workspace --
#
# The workspace root MUST be on a path the container daemon can bind-mount
# (bash_activity_contract.sh explains why); probe it with a real bind mount.

bindable() {   # bindable <dir> — can the daemon actually bind-mount this?
    docker run --rm \
        --mount "type=bind,source=$1,destination=/probe,readonly" \
        docker.io/library/alpine:3.24 true >/dev/null 2>&1
}

ROOT=
for candidate in \
    "${ORK_ACTIVITY_TEST_WORKDIR:-}" \
    "${ORK_ORKER_WORKDIR:-}" \
    "$PWD/.data/contract-fixture" \
    "$HOME/.orkstack/contract-fixture" \
    "${TMPDIR:-/tmp}"
do
    [[ -n "$candidate" ]] || continue
    mkdir -p "$candidate" 2>/dev/null || continue
    probe=$(mktemp -d "$candidate/bindprobe.XXXXXX" 2>/dev/null) || continue
    if bindable "$probe"; then
        rmdir "$probe"
        ROOT=$(mktemp -d "$candidate/ork-first-party.XXXXXX")
        break
    fi
    rmdir "$probe" 2>/dev/null
done

if [[ -z "$ROOT" ]]; then
    skip_run "InfrastructureError/WORKDIR_NOT_BINDABLE: the daemon cannot bind-mount any candidate workspace root. Set ORK_ACTIVITY_TEST_WORKDIR to a path the daemon shares."
fi

CONTAINERS=()
TEST_HTTP_IMAGE=

# shellcheck disable=SC2329  # invoked by the EXIT trap below
cleanup() {
    for c in "${CONTAINERS[@]:-}"; do
        [[ -n "$c" ]] && docker rm -f "$c" >/dev/null 2>&1
    done
    if [[ -n "$TEST_HTTP_IMAGE" ]]; then
        docker image rm -f "$TEST_HTTP_IMAGE" >/dev/null 2>&1
    fi
    # The images run as 65532 and some cases leave directories that uid owns
    # (a git repository in tmp/, a checkout in shared/); a root container
    # opens them up so the host user can remove the whole root.
    docker run --rm --mount "type=bind,source=$ROOT,destination=/w" \
        docker.io/library/alpine:3.24 chmod -R a+rwX /w >/dev/null 2>&1
    chmod -R u+rwX "$ROOT" 2>/dev/null
    rm -rf "$ROOT"
}
trap cleanup EXIT

# mkws builds one per-attempt workspace as §3.1 specifies and echoes its path.
# A case may adjust task.json with a jq filter — limits.valuesMaxBytes,
# paths.shared, secrets, inputs.upstream, inputs.eachUpstream — and stage
# files with `put` before the run; `seal` sets the modes when the image runs.
# A task.json carrying paths.shared gets a shared/ directory, mounted at
# /orkstack/shared.
#
#   mkws <config-json> [task.json jq filter]
mkws() {
    local config=$1 filter=${2:-.} w
    w=$(mktemp -d "$ROOT/ws.XXXXXX")

    mkdir -p "$w/input/secrets" "$w/input/artifacts" "$w/input/upstream"
    mkdir -p "$w/output/artifacts" "$w/tmp"

    jq -n --arg image "$IMAGE" --argjson deadline "$DEADLINE" --argjson grace "$GRACE" \
          --argjson vmax "$VALUES_MAX_BYTES" '{
      schemaVersion: 1,
      idempotencyKey: "default/ork-first-party-fixture-1/t1",
      run: {id: "ork-first-party-fixture-1", namespace: "default",
            orkflow: {name: "first-party-fixture", version: "0.0.0",
                      definitionDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"}},
      task: {id: "t1", attempt: 1, pool: "main"},
      image: {reference: $image, pinned: $image,
              indexDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"},
      limits: {timeoutSeconds: $deadline, cancellationGracePeriodSeconds: $grace,
               valuesMaxBytes: $vmax, artifactMaxCount: 256, artifactMaxBytes: 5368709120,
               logMaxBytes: 16777216, commitMaxBytes: 4194304},
      network: "none",
      paths: {input: "/orkstack/input", config: "/orkstack/input/config.json",
              runInput: "/orkstack/input/run.json", secrets: "/orkstack/input/secrets",
              output: "/orkstack/output", values: "/orkstack/output/values.json",
              artifacts: "/orkstack/output/artifacts", tmp: "/orkstack/tmp"},
      inputs: {artifacts: [], upstream: []},
      secrets: []
    }' | jq "$filter" > "$w/input/task.json"

    printf '%s\n' "$config" > "$w/input/config.json"
    printf '{}\n' > "$w/input/run.json"
    if [[ "$(jq -r '.paths | has("shared")' "$w/input/task.json")" == true ]]; then
        mkdir -p "$w/shared"
    fi
    printf '%s' "$w"
}

# put <w> <path under the workspace> <content> — stage a file (no newline added).
put() {
    mkdir -p "$(dirname "$1/$2")"
    printf '%s' "$3" > "$1/$2"
}

# seal sets the §3.1 modes explicitly rather than inheriting them.
seal() {
    local w=$1
    find "$w/input" -type f -exec chmod 0444 {} +
    find "$w/input" -type d -exec chmod 0555 {} +
    chmod 1777 "$w/output" "$w/tmp"
    if [[ -e "$w/.artifacts-readonly" ]]; then
        chmod 0555 "$w/output/artifacts"
    else
        chmod 1777 "$w/output/artifacts"
    fi
    [[ -d "$w/shared" ]] && chmod 1777 "$w/shared"
    return 0
}

# docker_args emits the §9.2 profile for a workspace. Every flag is explicit.
docker_args() {
    local w=$1
    printf '%s\0' \
        --read-only \
        --cap-drop=ALL \
        --security-opt no-new-privileges \
        --pids-limit 512 \
        --memory 512m \
        --cpus 1 \
        --network none \
        --init \
        --workdir /orkstack \
        --label "ork.run=ork-first-party-fixture-1" \
        --tmpfs "/tmp:rw,nosuid,nodev,size=16m" \
        --mount "type=bind,source=$w/input,destination=/orkstack/input,readonly" \
        --mount "type=bind,source=$w/output,destination=/orkstack/output" \
        --mount "type=bind,source=$w/tmp,destination=/orkstack/tmp"
    if [[ -d "$w/shared" ]]; then
        printf '%s\0' --mount "type=bind,source=$w/shared,destination=/orkstack/shared"
    fi
}

# drun runs the image to completion and echoes its exit status. Arguments
# before `--` go to `docker run` (`-e NAME=value` for a task's env:,
# `--entrypoint …`); arguments after it follow the image. stdout lands in
# $w/stdout, stderr in $w/stderr, both in $w/container.log. With STDIN_DATA
# set, the container's stdin is a pipe holding it (`docker run -i`).
drun() {
    local w=$1; shift
    local pre=() post=() seen=0 a args=() rc
    for a in "$@"; do
        if (( seen )); then post+=("$a")
        elif [[ "$a" == -- ]]; then seen=1
        else pre+=("$a")
        fi
    done
    seal "$w"
    mapfile -d '' -t args < <(docker_args "$w")
    if [[ -n "${STDIN_DATA:-}" ]]; then
        printf '%s' "$STDIN_DATA" |
            docker run --rm -i "${args[@]}" "${pre[@]}" "$IMAGE" "${post[@]}" > "$w/stdout" 2> "$w/stderr"
        rc=${PIPESTATUS[1]}
    else
        docker run --rm "${args[@]}" "${pre[@]}" "$IMAGE" "${post[@]}" > "$w/stdout" 2> "$w/stderr" < /dev/null
        rc=$?
    fi
    cat "$w/stdout" "$w/stderr" > "$w/container.log"
    printf '%s' "$rc"
}

# run_detached starts the image and echoes the container id. Arguments after
# the workspace go to `docker run` (`-e NAME=value` for a task's env:).
run_detached() {
    local w=$1 args=() cid
    shift
    seal "$w"
    mapfile -d '' -t args < <(docker_args "$w")
    cid=$(docker run -d "${args[@]}" "$@" "$IMAGE" 2>"$w/run.err")
    CONTAINERS+=("$cid")
    printf '%s' "$cid"
}

# await_process blocks until the container's process list shows <pattern>
# (the tool the case wants to interrupt is RUNNING, not merely about to be),
# or the deadline passes. A bounded wait on an observable, never a sleep.
await_process() {
    local cid=$1 pattern=$2 deadline=$((SECONDS + DEADLINE))
    while (( SECONDS < deadline )); do
        if docker top "$cid" 2>/dev/null | grep -qF -- "$pattern"; then
            return 0
        fi
        if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" == "false" ]]; then
            return 1
        fi
    done
    return 1
}

# cancel_like_the_orker cancels a container the way the Orker does (AGENTS.md
# §3.3): SIGTERM through the runtime's `kill`, the grace period on a timer,
# then SIGKILL, and returns once the container has exited. The timer is the
# grace period itself, as the Orker's is, and it is called off the moment the
# container exits. The Orker never asks a runtime to `stop` a container, so
# neither does the fixture: whatever a runtime's own stop sequence does, an
# image is judged by the cancellation it will actually get.
cancel_like_the_orker() {
    local cid=$1 timer
    docker kill --signal TERM "$cid" >/dev/null 2>&1
    ( sleep "$GRACE"; docker kill --signal KILL "$cid" ) >/dev/null 2>&1 &
    timer=$!
    docker wait "$cid" >/dev/null 2>&1
    kill "$timer" 2>/dev/null
    wait "$timer" 2>/dev/null
}

# sigterm_case starts a workspace detached, waits for <process> to run,
# cancels the container as the Orker does, and checks it exited 1 inside the
# grace period. Arguments after <process> go to `docker run`.
sigterm_case() {
    local label=$1 w=$2 process=$3 cid started elapsed status
    shift 3
    cid=$(run_detached "$w" "$@")
    if [[ -z "$cid" ]]; then
        fail "$label: container started"
        info "$(cat "$w/run.err" 2>/dev/null)"
        return
    fi
    if ! await_process "$cid" "$process"; then
        fail "$label: $process started within ${DEADLINE}s"
        info "logs: $(docker logs "$cid" 2>&1 | tr '\n' '|')"
        return
    fi
    started=$SECONDS
    cancel_like_the_orker "$cid"
    elapsed=$((SECONDS - started))
    status=$(docker inspect -f '{{.State.ExitCode}}' "$cid" 2>/dev/null)
    docker rm -f "$cid" >/dev/null 2>&1
    check "$label: exited 1 on SIGTERM, not 137 (SIGKILL) or 143" "1" "$status"
    if (( elapsed < GRACE )); then
        pass "$label: honored SIGTERM inside the ${GRACE}s grace period (${elapsed}s)"
    else
        fail "$label: took ${elapsed}s, i.e. it was SIGKILLed at the grace boundary"
    fi
}

values() { jq -c "${2:-.}" "$1/output/values.json" 2>/dev/null; }
artifacts() { find "$1/output/artifacts" -mindepth 1 -maxdepth 1 -printf '%f\n' 2>/dev/null | sort | tr '\n' ' ' | sed 's/ $//'; }
first_line() { head -n 1 "$1/stdout"; }

# scratch_left lists what is directly in <dir>, sorted, on one line.
scratch_left() { find "$1" -mindepth 1 -maxdepth 1 -printf '%f\n' 2>/dev/null | sort | tr '\n' ' ' | sed 's/ $//'; }

# host_empties removes everything in <dir> as the user running the fixture,
# which is what the Orker's own removal is, and lists what stayed. On rootful
# Linux the images' uid 65532 is another user than this one, and a directory
# 65532 made 0755 is one this user can neither write nor chmod
# (docs/OCI_ACTIVITY_CONTRACT.md §10.1, rule 11). Where the daemon maps
# ownership (a VM-shared mount) or this user is root, it removes everything
# whatever the image did.
host_empties() {
    find "$1" -mindepth 1 -maxdepth 1 -exec rm -rf {} + 2>/dev/null
    scratch_left "$1"
}

bold "First-party image contract — activity-$NAME"
info "image:     $IMAGE"
info "grace:     ${GRACE}s"
info "workspace: $ROOT"

# ============================================================================
# activity-json
# ============================================================================

cases_json() {
    local w w2 rc h1 h2 big

    section "J1 query src over an object"
    w=$(mkws '{"op":"query","src":"doc.json","filter":"{a: .a, n: (.b | length)}"}')
    put "$w" input/doc.json '{"a":"x","b":[1,2,3]}'
    rc=$(drun "$w")
    check "J1 exit 0" "0" "$rc"
    check "J1 values.json is {\"result\":…}" '{"result":{"a":"x","n":3}}' "$(values "$w")"
    check "J1 values.json is mode 0644" "644" "$(stat -c %a "$w/output/values.json" 2>/dev/null)"

    section "J2 srcs is one array; src with slurp reads JSON Lines"
    w=$(mkws '{"op":"query","srcs":["a.json","b.json"],"filter":"."}')
    put "$w" input/a.json '{"doc":1}'
    put "$w" input/b.json '{"doc":2}'
    rc=$(drun "$w")
    check "J2 srcs: the filter sees [doc1,doc2]" '{"result":[{"doc":1},{"doc":2}]}' "$(values "$w")"
    w=$(mkws '{"op":"query","src":"lines.json","slurp":true,"filter":"map(.n) | add"}')
    put "$w" input/lines.json $'{"n":1}\n{"n":2}\n{"n":3}\n'
    rc=$(drun "$w")
    check "J2 src + slurp: true reads every value as one array" '{"result":6}' "$(values "$w")"

    section "J3 gather a fan-out's items"
    local gather_task='.inputs.eachUpstream = [{taskId: "fan", count: 3}]
      | .inputs.upstream = [
          {taskId: "fan", item: 2, valuesPath: "/orkstack/input/upstream/fan/2/values.json"},
          {taskId: "fan", item: 0, valuesPath: "/orkstack/input/upstream/fan/0/values.json"},
          {taskId: "fan", item: 1, valuesPath: "/orkstack/input/upstream/fan/1/values.json"},
          {taskId: "plain", valuesPath: "/orkstack/input/upstream/plain/values.json"}]'
    w=$(mkws '{"op":"query","gather":"fan","filter":"map(.result)"}' "$gather_task")
    put "$w" input/upstream/fan/0/values.json '{"result":"zero"}'
    put "$w" input/upstream/fan/1/values.json '{"result":"one"}'
    put "$w" input/upstream/fan/2/values.json '{"result":"two"}'
    put "$w" input/upstream/plain/values.json '{"result":"plain"}'
    rc=$(drun "$w")
    check "J3 items in item order, whatever task.json's order" '{"result":["zero","one","two"]}' "$(values "$w")"
    w=$(mkws '{"op":"query","gather":"fan","filter":"."}' '.inputs.eachUpstream = [{taskId: "fan", count: 0}]')
    rc=$(STDIN_DATA='[1]' drun "$w")
    check "J3 zero items gather [] — and stdin holding [1] is never read" '{"result":[]}' "$(values "$w")"
    w=$(mkws '{"op":"query","gather":"fan","filter":"."}' \
        '.inputs.eachUpstream = [{taskId: "fan", count: 3}] | .inputs.upstream = [{taskId: "fan", item: 0, valuesPath: "/orkstack/input/upstream/fan/0/values.json"}]')
    put "$w" input/upstream/fan/0/values.json '{"result":"zero"}'
    rc=$(drun "$w")
    check "J3 count mismatch exits 1" "1" "$rc"
    contains "J3 count mismatch names both counts" "lists 1 item values files for fan-out 'fan', but its item count is 3" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","gather":"nope","filter":"."}' "$gather_task")
    rc=$(drun "$w")
    check "J3 an id with no fan-out items exits 1" "1" "$rc"
    contains "J3 … with the gather message" "task.json lists no fan-out items for 'nope'" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","gather":"plain","filter":"."}' "$gather_task")
    put "$w" input/upstream/plain/values.json '{"result":"plain"}'
    rc=$(drun "$w")
    check "J3 an ordinary upstream exits 1" "1" "$rc"
    contains "J3 … pointing at src:" "src: upstream/plain/values.json" "$(cat "$w/stderr")"

    section "J4 vars, null_input and key types"
    w=$(mkws '{"op":"query","null_input":true,"vars":{"limit":"3","on":true},"filter":"[$vars.limit, $vars.on, .]"}')
    rc=$(drun "$w")
    check "J4 \$vars is bound and the input is null" '{"result":["3",true,null]}' "$(values "$w")"
    w=$(mkws '{"op":"query","null_input":true,"filter":"$vars"}')
    rc=$(drun "$w")
    check "J4 \$vars is {} when vars is absent" '{"result":{}}' "$(values "$w")"
    local v
    for v in '"x"' false null; do
        w=$(mkws "{\"op\":\"query\",\"null_input\":true,\"filter\":\"1\",\"vars\":$v}")
        rc=$(drun "$w")
        check "J4 vars: $v exits 1" "1" "$rc"
        contains "J4 vars: $v is refused, never read as {}" "with.vars must be an object" "$(cat "$w/stderr")"
    done
    w=$(mkws '{"op":"query","null_input":true,"filter":"1","as":false}')
    rc=$(drun "$w")
    check "J4 as: false exits 1" "1" "$rc"
    contains "J4 as: false names as" "with.as must be a string" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","null_input":"true","filter":"1"}')
    rc=$(drun "$w")
    check "J4 null_input: \"true\" exits 1" "1" "$rc"
    contains "J4 null_input: \"true\" names null_input" "with.null_input must be a boolean" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","src":"doc.json","slurp":null,"filter":"1"}')
    put "$w" input/doc.json '{}'
    rc=$(drun "$w")
    check "J4 slurp: null exits 1" "1" "$rc"
    contains "J4 slurp: null names slurp" "with.slurp must be a boolean" "$(cat "$w/stderr")"
    w=$(mkws '{"op":null}')
    rc=$(drun "$w")
    check "J4 op: null exits 2" "2" "$rc"
    contains "J4 op: null is an unknown op" "unknown op 'null'" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","src":"doc.json","null_input":false,"filter":".a"}')
    put "$w" input/doc.json '{"a":1}'
    rc=$(drun "$w")
    check "J4 null_input: false beside src runs (a boolean, not a source form)" '{"result":1}' "$(values "$w")"

    section "J5 exactly one source form"
    w=$(mkws '{"op":"query","filter":"1"}')
    rc=$(drun "$w")
    check "J5 no source form exits 1" "1" "$rc"
    contains "J5 … naming the four forms" "with.src, with.srcs, with.gather or with.null_input: true" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","filter":"1","src":"doc.json","null_input":true}')
    put "$w" input/doc.json '{}'
    rc=$(drun "$w")
    check "J5 two source forms exit 1" "1" "$rc"
    contains "J5 … naming the forms" "several are set (src, null_input)" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","filter":"1","srcs":["doc.json"],"slurp":true}')
    put "$w" input/doc.json '{}'
    rc=$(drun "$w")
    check "J5 slurp: true with srcs exits 1" "1" "$rc"
    contains "J5 … naming the forms" "applies only to with.src" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","filter":".","srcs":[]}')
    rc=$(STDIN_DATA='[1]' drun "$w")
    check "J5 srcs: [] exits 1 (stdin holding [1] is never read)" "1" "$rc"
    contains "J5 … naming srcs" "with.srcs names no file; use null_input: true to run the filter on null" "$(cat "$w/stderr")"

    section "J6 exactly one output"
    w=$(mkws '{"op":"query","null_input":true,"filter":"empty"}')
    rc=$(drun "$w")
    check "J6 empty exits 1" "1" "$rc"
    contains "J6 … no output" "the filter produced no output" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","null_input":true,"filter":"1,2"}')
    rc=$(drun "$w")
    check "J6 1,2 exits 1" "1" "$rc"
    contains "J6 … 2 outputs" "the filter produced 2 outputs" "$(cat "$w/stderr")"

    section "J7 as writes an artifact"
    w=$(mkws '{"op":"query","null_input":true,"filter":"\"hello\"","as":"greeting.txt"}')
    rc=$(drun "$w")
    check "J7 a string result is its bytes plus \\n" "$(printf 'hello\n' | od -An -tx1)" "$(od -An -tx1 < "$w/output/artifacts/greeting.txt" 2>/dev/null)"
    w=$(mkws '{"op":"query","null_input":true,"filter":"{a: 1, b: [true]}","as":"doc.json"}')
    rc=$(drun "$w")
    check "J7 anything else is compact JSON plus \\n" "$(printf '{"a":1,"b":[true]}\n' | od -An -tx1)" "$(od -An -tx1 < "$w/output/artifacts/doc.json" 2>/dev/null)"
    check "J7 values.json is {path,size_bytes,sha256}" '["path","sha256","size_bytes"]' "$(values "$w" 'keys')"
    check "J7 the sha256 matches the artifact" "$(sha256sum "$w/output/artifacts/doc.json" | cut -d' ' -f1)" "$(values "$w" '.sha256' | tr -d '"')"
    check "J7 path names the artifact" '"/orkstack/output/artifacts/doc.json"' "$(values "$w" '.path')"

    section "J8 merge"
    w=$(mkws '{"op":"merge","srcs":["a.json","b.json"]}')
    put "$w" input/a.json '{"x":{"keep":1,"leaf":1,"arr":[1,2]},"gone":1}'
    put "$w" input/b.json '{"x":{"leaf":2,"arr":[3]},"gone":null}'
    rc=$(drun "$w")
    check "J8 deep merge: leaf override, array replaced, later null wins" \
        '{"result":{"x":{"keep":1,"leaf":2,"arr":[3]},"gone":null}}' "$(values "$w")"
    w=$(mkws '{"op":"merge","srcs":["a.json"]}')
    put "$w" input/a.json '{}'
    rc=$(drun "$w")
    check "J8 one source exits 1" "1" "$rc"
    w=$(mkws '{"op":"merge","srcs":["a.json","arr.json"]}')
    put "$w" input/a.json '{}'
    put "$w" input/arr.json '[1]'
    rc=$(drun "$w")
    check "J8 a non-object source exits 1" "1" "$rc"
    contains "J8 … naming it" "/orkstack/input/arr.json" "$(cat "$w/stderr")"

    section "J9 path confinement"
    for v in ../etc/passwd /etc/passwd upstream; do
        w=$(mkws "{\"op\":\"query\",\"src\":\"$v\",\"filter\":\".\"}")
        rc=$(drun "$w")
        check "J9 src: $v exits 1" "1" "$rc"
    done

    section "J10 a task that mounts a secret is refused"
    w=$(mkws '{"op":"query","null_input":true,"filter":"1"}' '.secrets = [{name: "tok", path: "/orkstack/input/secrets/tok"}]')
    put "$w" input/secrets/tok 'TOKSECRET'
    rc=$(drun "$w")
    check "J10 exit 1" "1" "$rc"
    contains "J10 the secrets sentence" "this image reads no secret, and a task that mounts one is refused" "$(cat "$w/stderr")"

    section "J11 the values-size hint"
    w=$(mkws '{"op":"query","null_input":true,"filter":"[range(60)]"}' '.limits.valuesMaxBytes = 64')
    rc=$(drun "$w")
    check "J11 an over-limit result still exits 0 (the Orker refuses it, not the image)" "0" "$rc"
    check "J11 values.json is written" "true" "$(values "$w" 'has("result")')"
    contains "J11 stderr carries the as: hint" "write it as an artifact with as: <name>" "$(cat "$w/stderr")"

    section "J12 numbers — the image's half"
    w=$(mkws '{"op":"query","src":"n.json","filter":".n"}')
    put "$w" input/n.json '{"n":12345678901234567890}'
    rc=$(drun "$w")
    check "J12 an unchanged 20-digit integer keeps its literal text" '{"result":12345678901234567890}' "$(cat "$w/output/values.json" 2>/dev/null)"
    w=$(mkws '{"op":"query","src":"n.json","filter":".n","as":"n.json"}')
    put "$w" input/n.json '{"n":12345678901234567890}'
    rc=$(drun "$w")
    check "J12 … and as an artifact" "$(printf '12345678901234567890\n' | od -An -tx1)" "$(od -An -tx1 < "$w/output/artifacts/n.json" 2>/dev/null)"
    w=$(mkws '{"op":"query","null_input":true,"vars":{"n":"1e+06"},"filter":"[$vars.n | tonumber, ($vars.n | tonumber | floor)]"}')
    rc=$(drun "$w")
    check "J12 a templated 1e+06: tonumber | floor recovers 1000000" '{"result":[1E+6,1000000]}' "$(cat "$w/output/values.json" 2>/dev/null)"

    section "J13 the environment reaches the filter"
    w=$(mkws '{"op":"query","null_input":true,"filter":"[$ENV.HOME, $ENV.TZ, (0 | strflocaltime(\"%H\"))]"}')
    rc=$(drun "$w")
    check "J13(a) the image defaults" '{"result":["/orkstack/tmp","UTC","00"]}' "$(values "$w")"
    w=$(mkws '{"op":"query","null_input":true,"filter":"[$ENV.FOO, (0 | strflocaltime(\"%H\"))]"}')
    rc=$(drun "$w" -e FOO=bar -e TZ=Europe/Berlin)
    check "J13(b) a task's variable is visible and its TZ resolves through tzdata" '{"result":["bar","01"]}' "$(values "$w")"
    w=$(mkws '{"op":"query","null_input":true,"filter":"$ENV.HOSTNAME"}')
    rc=$(drun "$w")
    h1=$(values "$w" '.result')
    w2=$(mkws '{"op":"query","null_input":true,"filter":"$ENV.HOSTNAME"}')
    rc=$(drun "$w2")
    h2=$(values "$w2" '.result')
    check "J13(c) HOSTNAME is a non-empty string" "true" "$(values "$w" '.result | type == "string" and length > 0')"
    differs "J13(c) HOSTNAME differs in two containers (the README's runtime-set variable)" "$h1" "$h2"

    section "J14 op"
    w=$(mkws '{"filter":"1"}')
    rc=$(drun "$w")
    check "J14 missing op exits 2" "2" "$rc"
    contains "J14 … with.op is required" "with.op is required" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"transform"}')
    rc=$(drun "$w")
    check "J14 unknown op exits 2" "2" "$rc"

    section "J15 the version line"
    w=$(mkws '{"op":"query","null_input":true,"filter":"1"}')
    rc=$(drun "$w")
    contains "J15 stdout's first line names jq 1.8" "activity-json: jq-1.8." "$(first_line "$w")"

    section "J16 SIGTERM reaches jq"
    w=$(mkws '{"op":"query","null_input":true,"filter":"last(range(1e12))"}')
    sigterm_case "J16" "$w" "jq -c"

    section "J17 the filter is a program file"
    w=$(mkws '{"op":"query","null_input":true,"filter":"-1 | . + 2"}')
    rc=$(drun "$w")
    check "J17 a filter beginning with '-' is a program, never an option" '{"result":1}' "$(values "$w")"
    big=$(jq -cn '{op: "query", null_input: true, filter: (". #" + ("x" * 65533))}')
    w=$(mkws "$big")
    rc=$(drun "$w")
    check "J17 a 65536-byte filter runs" "0" "$rc"
    big=$(jq -cn '{op: "query", null_input: true, filter: (". #" + ("x" * 65534))}')
    w=$(mkws "$big")
    rc=$(drun "$w")
    check "J17 a 65537-byte filter exits 1" "1" "$rc"
    contains "J17 … naming the size" "with.filter is 65537 bytes, limit is 65536" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"query","null_input":true,"filter":5}')
    rc=$(drun "$w")
    check "J17 filter: 5 exits 1" "1" "$rc"
}

# ============================================================================
# activity-template
# ============================================================================

cases_template() {
    local w w2 rc a1 a2 i l1 l2

    section "T1 data and values: merged as dot, unmerged by name"
    w=$(mkws '{"op":"render","src":"t.tmpl","data":"d.json","values":{"b":{"c":9}}}')
    put "$w" input/d.json '{"a":1,"b":{"c":2,"d":3}}'
    put "$w" input/t.tmpl $'{{ .a }} {{ .b.c }} {{ .b.d }}|{{ (ds "data").b.c }}|{{ (ds "values").b.c }} {{ has (ds "values") "a" }}\n'
    rc=$(drun "$w")
    check "T1 exit 0" "0" "$rc"
    check "T1 dot is data * values; ds data and ds values are each unmerged" "1 9 3|2|9 false" "$(cat "$w/output/artifacts/t" 2>/dev/null)"

    section "T2 JSON and YAML datasources"
    w=$(mkws '{"op":"render","src":"t.tmpl","datasources":{"list":"list.json","conf":"conf.yaml"}}')
    put "$w" input/list.json '[{"n":"a"},{"n":"b"}]'
    put "$w" input/conf.yaml $'port: 8080\n'
    put "$w" input/t.tmpl $'{{ range ds "list" }}[{{ .n }}]{{ end }} {{ (ds "conf").port }}\n'
    rc=$(drun "$w")
    check "T2 a top-level array ranged over, and a YAML datasource" "[a][b] 8080" "$(cat "$w/output/artifacts/t" 2>/dev/null)"

    section "T3 exact datasource file names"
    w=$(mkws '{"op":"render","src":"t.tmpl","datasources":{"sp":"a b.json","pct":"a%41.json","q":"x?y.json"}}')
    put "$w" "input/a b.json" '{"n":"space"}'
    put "$w" "input/a%41.json" '{"n":"percent"}'
    put "$w" "input/aA.json" '{"n":"decoy"}'
    put "$w" "input/x?y.json" '{"n":"query"}'
    put "$w" input/t.tmpl $'{{ (ds "sp").n }} {{ (ds "pct").n }} {{ (ds "q").n }}\n'
    rc=$(drun "$w")
    check "T3 each name reads its own file (never the decoy aA.json)" "space percent query" "$(cat "$w/output/artifacts/t" 2>/dev/null)"

    section "T4 a missing key fails and publishes nothing"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'line 1\nline 2\n{{ .nope }}\n'
    rc=$(drun "$w")
    check "T4 exit 1" "1" "$rc"
    contains "T4 stderr names the key" "nope" "$(cat "$w/stderr")"
    check "T4 output/artifacts/ is empty (no truncated file)" "" "$(artifacts "$w")"

    section "T5 default rescues an empty value, not an absent key"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ index . "k" | default "d" }}\n'
    rc=$(drun "$w")
    check "T5 index . \"k\" | default \"d\" renders d" "d" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ .k | default "d" }}\n'
    rc=$(drun "$w")
    check "T5 .k | default \"d\" fails" "1" "$rc"

    section "T6 alternate delimiters"
    w=$(mkws '{"op":"render","src":"t.tmpl","values":{"y":"Y"},"left_delim":"[[","right_delim":"]]"}')
    put "$w" input/t.tmpl $'{{ .x }} [[ .y ]]\n'
    rc=$(drun "$w")
    check "T6 {{ }} verbatim, [[ ]] substituted" "{{ .x }} Y" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl","left_delim":"[["}')
    put "$w" input/t.tmpl 'x'
    rc=$(drun "$w")
    check "T6 half-set delimiters exit 1" "1" "$rc"
    w=$(mkws '{"op":"render","src":"t.tmpl","left_delim":"%%","right_delim":"%%"}')
    put "$w" input/t.tmpl 'x'
    rc=$(drun "$w")
    check "T6 equal delimiters exit 1" "1" "$rc"

    section "T7 the artifact is mode 0644"
    # The 0400 template must belong to the image's own uid to be readable at
    # all, so a first container (that uid) writes it into /orkstack/tmp.
    w=$(mkws '{"op":"render","src":"/orkstack/tmp/t.tmpl"}')
    rc=$(drun "$w" --entrypoint sh -- -c 'printf x > /orkstack/tmp/t.tmpl && chmod 0400 /orkstack/tmp/t.tmpl')
    check "T7 the template is mode 0400" "400" "$(stat -c %a "$w/tmp/t.tmpl" 2>/dev/null)"
    rc=$(drun "$w")
    check "T7 a 0400 template renders a 0644 artifact" "0:644" "$rc:$(stat -c %a "$w/output/artifacts/t" 2>/dev/null)"

    section "T8 a task that mounts a secret is refused"
    w=$(mkws '{"op":"render","src":"t.tmpl"}' '.secrets = [{name: "tok", path: "/orkstack/input/secrets/tok"}]')
    put "$w" input/t.tmpl 'x'
    put "$w" input/secrets/tok 'TOKSECRET'
    rc=$(drun "$w")
    check "T8 exit 1" "1" "$rc"
    contains "T8 the secrets sentence" "this image reads no secret" "$(cat "$w/stderr")"

    section "T9 datasource names and contents"
    for v in data 'a.b'; do
        w=$(mkws "{\"op\":\"render\",\"src\":\"t.tmpl\",\"datasources\":{\"$v\":\"d.json\"}}")
        put "$w" input/t.tmpl 'x'
        put "$w" input/d.json '{}'
        rc=$(drun "$w")
        check "T9 datasource name '$v' exits 1" "1" "$rc"
    done
    w=$(mkws '{"op":"render","src":"t.tmpl","datasources":{"broken":"d.json"}}')
    put "$w" input/t.tmpl 'x'
    put "$w" input/d.json '{"a":'
    rc=$(drun "$w")
    check "T9 a malformed JSON datasource exits 1" "1" "$rc"
    contains "T9 … naming it" "datasource 'broken' is not valid JSON" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"render","src":"t.tmpl","data":"d.json"}')
    put "$w" input/t.tmpl 'x'
    put "$w" input/d.json '[1]'
    rc=$(drun "$w")
    check "T9 data holding an array exits 1" "1" "$rc"

    section "T10 the environment reaches gomplate; with: wins where both speak"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ time.ZoneName }} {{ getenv "HOME" }}\n'
    rc=$(drun "$w")
    check "T10(a) the image defaults" "UTC /orkstack/tmp" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    local envs=(-e GREETING=hi -e TZ=Europe/Berlin -e 'GOMPLATE_LEFT_DELIM=[[' -e 'GOMPLATE_RIGHT_DELIM=]]')
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'[[ getenv "GREETING" ]] [[ (time.Unix 0).Local.Format "15:04 MST" ]] {{ .x }}\n'
    rc=$(drun "$w" "${envs[@]}")
    check "T10(b) a task's variable, its TZ through tzdata, gomplate's delimiter variables" "hi 01:00 CET {{ .x }}" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl","left_delim":"<<","right_delim":">>"}')
    put "$w" input/t.tmpl $'<< getenv "GREETING" >> [[ .x ]]\n'
    rc=$(drun "$w" "${envs[@]}")
    check "T10(c) with.left_delim/right_delim beat the variables" "hi [[ .x ]]" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ net.CIDRHost 1 "10.0.0.0/8" }}\n'
    rc=$(drun "$w" -e GOMPLATE_EXPERIMENTAL=true)
    check "T10(d) GOMPLATE_EXPERIMENTAL enables experimental functions" "10.0.0.1" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ net.CIDRHost 1 "10.0.0.0/8" }}\n'
    rc=$(drun "$w")
    check "T10(d) without it the same template exits 1" "1" "$rc"
    contains "T10(d) … experimental mode not enabled" "experimental mode not enabled" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"render","src":"t.tmpl","datasources":{"d":"d.txt"}}')
    put "$w" input/t.tmpl $'{{ (ds "d").a }}\n'
    put "$w" input/d.txt '{"a":1}'
    rc=$(drun "$w" -e GOMPLATE_TYPE_PARAM=t)
    check "T10(e) the type hint follows GOMPLATE_TYPE_PARAM" "1" "$(cat "$w/output/artifacts/t" 2>/dev/null)"

    local cfgenv=(-e GOMPLATE_CONFIG=/orkstack/input/c.yaml)
    w=$(mkws '{"op":"render","src":"t.tmpl","values":{"x":"X","y":"Y"}}')
    put "$w" input/c.yaml $'leftDelim: "[["\nrightDelim: "]]"\n'
    put "$w" input/t.tmpl $'[[ .x ]] {{ .y }}\n'
    rc=$(drun "$w" "${cfgenv[@]}")
    check "T10(f1) a configuration file reaches gomplate" "0:X {{ .y }}" "$rc:$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl","values":{"x":"X","y":"Y"},"left_delim":"<<","right_delim":">>"}')
    put "$w" input/c.yaml $'leftDelim: "[["\nrightDelim: "]]"\n'
    put "$w" input/t.tmpl $'<< .x >> [[ .y ]]\n'
    rc=$(drun "$w" "${cfgenv[@]}")
    check "T10(f2) with: delimiters beat the file's" "X [[ .y ]]" "$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl","values":{"x":"X","y":"Y"}}')
    put "$w" input/c.yaml $'chmod: "0600"\noutputFiles: [/orkstack/output/artifacts/stray]\n'
    put "$w" input/t.tmpl $'{{ .x }}\n'
    rc=$(drun "$w" "${cfgenv[@]}")
    check "T10(f3) exit 0" "0" "$rc"
    check "T10(f3) the image's --chmod wins" "644" "$(stat -c %a "$w/output/artifacts/t" 2>/dev/null)"
    check "T10(f3) the image's -o wins (no stray artifact)" "t" "$(artifacts "$w")"
    w=$(mkws '{"op":"render","src":"t.tmpl","values":{"x":"X","y":"Y"}}')
    put "$w" input/c.yaml $'missingKey: zero\n'
    put "$w" input/t.tmpl $'{{ .nope }}\n'
    rc=$(drun "$w" "${cfgenv[@]}")
    check "T10(f4) the image's --missing-key error beats the file's missingKey (gomplate 5.3.1)" "1:" "$rc:$(artifacts "$w")"
    contains "T10(f4) … gomplate's own message" "map has no entry for key" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"render","src":"t.tmpl","values":{"x":"X","y":"Y"}}')
    put "$w" input/c.yaml $'execPipe: true\npostExec: [cat]\n'
    put "$w" input/t.tmpl $'{{ .x }}\n'
    rc=$(drun "$w" "${cfgenv[@]}")
    check "T10(f5) execPipe exits 1" "1" "$rc"
    contains "T10(f5) … wrote no output file" "wrote no output file" "$(cat "$w/stderr")"
    check "T10(f5) output/artifacts/ is empty" "" "$(artifacts "$w")"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl 'x'
    rc=$(drun "$w" -e GOMPLATE_CONFIG=/orkstack/input/none.yaml)
    check "T10(f6) a configuration file that cannot be opened exits 1" "1" "$rc"
    contains "T10(f6) … gomplate's own message" "config file requested, but couldn't be opened" "$(cat "$w/stderr")"
    check "T10(f6) output/artifacts/ is empty" "" "$(artifacts "$w")"

    section "T11 the version line"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl 'x'
    rc=$(drun "$w")
    check "T11 stdout's first line" "activity-template: gomplate version 5.3.1" "$(first_line "$w")"

    section "T12 the artifact name"
    w=$(mkws '{"op":"render","src":"app.conf.tmpl"}')
    put "$w" input/app.conf.tmpl 'x'
    rc=$(drun "$w")
    check "T12 as defaults to basename(src) minus .tmpl" "app.conf" "$(artifacts "$w")"
    w=$(mkws '{"op":"render","src":"t.tmpl","as":"../x"}')
    put "$w" input/t.tmpl 'x'
    rc=$(drun "$w")
    check "T12 an unsafe as exits 1" "1" "$rc"

    section "T13 op"
    w=$(mkws '{"src":"t.tmpl"}')
    rc=$(drun "$w")
    check "T13 missing op exits 2" "2" "$rc"
    w=$(mkws '{"op":"draw"}')
    rc=$(drun "$w")
    check "T13 unknown op exits 2" "2" "$rc"

    section "T14 SIGTERM reaches gomplate"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl '{{ range math.Seq 1 100000 }}{{ range math.Seq 1 100000 }}{{ end }}{{ end }}'
    sigterm_case "T14" "$w" "gomplate --missing-key"
    check "T14 no artifact" "" "$(artifacts "$w")"

    section "T15 path confinement for every path key"
    local spec
    for spec in '{"src":"../t.tmpl"}|../t.tmpl' '{"src":"t.tmpl","data":"/etc/passwd"}|/etc/passwd' \
                '{"src":"t.tmpl","data":"../input/x.json"}|../input/x.json' \
                '{"src":"t.tmpl","datasources":{"d":"upstream"}}|/orkstack/input/upstream' \
                '{"src":"t.tmpl","datasources":{"d":"/etc/hosts"}}|/etc/hosts'; do
        w=$(mkws "$(jq -cn --argjson w "${spec%%|*}" '{op: "render"} + $w')")
        put "$w" input/t.tmpl 'x'
        put "$w" input/x.json '{}'
        rc=$(drun "$w")
        check "T15 ${spec%%|*} exits 1" "1" "$rc"
        contains "T15 … naming ${spec#*|}" "${spec#*|}" "$(cat "$w/stderr")"
        check "T15 … and publishes nothing" "" "$(artifacts "$w")"
    done

    section "T16 the caching inventory's witness"
    local tmpl=$'{{ time.Since (time.Parse "2006" "2020") }}\n{{ time.Until (time.Parse "2006" "2100") }}\n{{ jq "now" . }}\n{{ include "file:///etc/hostname" }}\n{{ getenv "HOSTNAME" "none" }}\n{{ uuid.V7 }}\n{{ net.GenerateMAC }}\n{{ crypto.EncryptAES "0123456789abcdef0123456789abcdef" "m" | base64.Encode }}\n{{ crypto.Ed25519GenerateKey | base64.Encode }}\n'
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl "$tmpl"
    a1=$(drun "$w")
    w2=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w2" input/t.tmpl "$tmpl"
    a2=$(drun "$w2")
    check "T16 both renders exit 0" "0 0" "$a1 $a2"
    for i in 1 2 3 4 5 6 7 8 9; do
        l1=$(grep -v '^$' "$w/output/artifacts/t" 2>/dev/null | sed -n "${i}p")
        l2=$(grep -v '^$' "$w2/output/artifacts/t" 2>/dev/null | sed -n "${i}p")
        differs "T16 line $i differs between two containers with identical inputs" "$l1" "$l2"
    done

    section "T17 key types"
    for spec in '"values":false|values' '"datasources":null|datasources' '"data":false|data' '"as":false|as' \
                '"left_delim":null,"right_delim":"]]"|left_delim'; do
        w=$(mkws "{\"op\":\"render\",\"src\":\"t.tmpl\",${spec%%|*}}")
        put "$w" input/t.tmpl 'x'
        rc=$(drun "$w")
        check "T17 ${spec%%|*} exits 1" "1" "$rc"
        contains "T17 … naming ${spec#*|}" "with.${spec#*|} must be" "$(cat "$w/stderr")"
    done
    w=$(mkws '{"op":null}')
    rc=$(drun "$w")
    check "T17 op: null exits 2" "2" "$rc"

    section "T18 the names gomplate 5 removed"
    for call in 'contains "abc" "b"' 'hasPrefix "ab" "a"' 'hasSuffix "ab" "b"' 'split "a,b" ","' \
                'splitN "a,b" "," 1' 'trim " x " " "' 'bool "true"'; do
        w=$(mkws '{"op":"render","src":"t.tmpl"}')
        put "$w" input/t.tmpl "{{ $call }}"$'\n'
        rc=$(drun "$w")
        check "T18 the removed bare ${call%% *} exits 1" "1:" "$rc:$(artifacts "$w")"
        contains "T18 … naming it" "function \\\"${call%% *}\\\" not defined" "$(cat "$w/stderr")"
    done
    for call in 'strings.Sort (coll.Slice "b" "a")|Sort' 'net.ParseIP "1.2.3.4"|ParseIP' \
                'net.ParseIPPrefix "1.2.3.0/24"|ParseIPPrefix' 'net.ParseIPRange "1.2.3.4-1.2.3.5"|ParseIPRange' \
                'conv.Bool "true"|Bool'; do
        w=$(mkws '{"op":"render","src":"t.tmpl"}')
        put "$w" input/t.tmpl "{{ ${call%%|*} }}"$'\n'
        rc=$(drun "$w")
        check "T18 the removed ${call%% *} exits 1" "1:" "$rc:$(artifacts "$w")"
        contains "T18 … naming it" "can't evaluate field ${call#*|} in type" "$(cat "$w/stderr")"
    done
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/c.yaml $'templates:\n  - p=file:///orkstack/input/p.tmpl\n'
    put "$w" input/p.tmpl 'P'
    put "$w" input/t.tmpl $'x\n'
    rc=$(drun "$w" "${cfgenv[@]}")
    check "T18 a configuration file listing templates as a sequence exits 1" "1:" "$rc:$(artifacts "$w")"
    contains "T18 … gomplate 5 reads a map" "cannot unmarshal !!seq" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ crypto.EncryptAES "0123456789abcdef0123456789abcdef" "m" | len }}\n'
    rc=$(drun "$w")
    check "T18 the deprecated alias crypto.EncryptAES still renders, with no GOMPLATE_EXPERIMENTAL" "0:32" "$rc:$(cat "$w/output/artifacts/t" 2>/dev/null)"
    contains "T18 … with gomplate's deprecation warning" "crypto.EncryptAES is deprecated - use crypto.AESEncrypt" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ env.HasEnv "TZ" }} {{ env.HasEnv "NO_SUCH_VARIABLE" }} {{ (env.Env).TZ }}\n'
    rc=$(drun "$w")
    check "T18 env.HasEnv and env.Env read the environment" "0:true false UTC" "$rc:$(cat "$w/output/artifacts/t" 2>/dev/null)"
    w=$(mkws '{"op":"render","src":"t.tmpl"}')
    put "$w" input/t.tmpl $'{{ strings.Contains "b" "abc" }} {{ slice (coll.Slice 1 2 3) 1 }}\n'
    rc=$(drun "$w")
    check "T18 strings.Contains takes the input last; bare slice is Go's builtin" "0:true [2 3]" "$rc:$(cat "$w/output/artifacts/t" 2>/dev/null)"
}

# ============================================================================
# activity-git (offline; the network cases are the integration suites')
# ============================================================================

GIT_ID=0123456789abcdef0123456789abcdef01234567

git_resolve_cfg() { jq -cn --arg u "$1" --arg r "$GIT_ID" '{op: "resolve", url: $u, ref: $r}'; }

cases_git() {
    local w rc u out c sha1 sha2 sha3 v ctr

    section "G1 HTTPS only"
    for u in 'http://h/r.git' 'git://h/r.git' 'ssh://h/r.git' 'file:///r.git' 'ext::sh%20-c%20x' 'HTTPS://h/r.git'; do
        w=$(mkws "$(git_resolve_cfg "$u")")
        rc=$(drun "$w")
        check "G1 $u exits 1" "1" "$rc"
        contains "G1 … must start with https://" "with.url must start with https://" "$(cat "$w/stderr")"
    done

    section "G2 the URL rule — and the URL is never echoed"
    local rule_ascii="must be a non-empty string of printable ASCII with no whitespace"
    for u in 'https://h/r .git' $'https://h/r\t.git' $'https://h/r\n.git' $'https://h/r.git\n' $'https://h/r\x7f.git' 'https://h/ré.git' ''; do
        w=$(mkws "$(git_resolve_cfg "$u")")
        rc=$(drun "$w")
        check "G2(a) $(printf '%q' "$u") exits 1" "1" "$rc"
        contains "G2(a) … $rule_ascii" "$rule_ascii" "$(cat "$w/stderr")"
        if [[ -n "$u" ]]; then
            absent "G2(a) … the URL appears nowhere" "$u" "$(cat "$w/container.log")"
        fi
    done
    w=$(mkws '{"op":"resolve","url":5}')
    rc=$(drun "$w")
    contains "G2(a) url: 5 — $rule_ascii" "$rule_ascii" "$(cat "$w/stderr")"
    w=$(mkws '{"op":"resolve"}')
    rc=$(drun "$w")
    contains "G2(a) url absent — with.url is required" "with.url is required" "$(cat "$w/stderr")"
    for u in 'https://h/r.git?private_token=QSECRET' 'https://h/r.git#main'; do
        w=$(mkws "$(git_resolve_cfg "$u")")
        rc=$(drun "$w")
        check "G2(b) $u exits 1" "1" "$rc"
        contains "G2(b) … no query string or fragment" "must not carry a query string (?) or fragment (#)" "$(cat "$w/stderr")"
        absent "G2(b) … the URL appears nowhere" "$u" "$(cat "$w/container.log")"
        absent "G2(b) … QSECRET appears nowhere" "QSECRET" "$(cat "$w/container.log")"
    done
    for u in 'https://user:TOKSECRET@h/r.git' 'https://user@h/r.git'; do
        w=$(mkws "$(git_resolve_cfg "$u")")
        rc=$(drun "$w")
        check "G2(c) $u exits 1" "1" "$rc"
        contains "G2(c) … must not carry credentials" "must not carry credentials" "$(cat "$w/stderr")"
        absent "G2(c) … the URL appears nowhere" "$u" "$(cat "$w/container.log")"
        absent "G2(c) … TOKSECRET appears nowhere" "TOKSECRET" "$(cat "$w/container.log")"
    done
    for u in 'https:///r.git' 'https://h:abc/r.git' 'https://h:/r.git' 'https://h%40x/r.git'; do
        w=$(mkws "$(git_resolve_cfg "$u")")
        rc=$(drun "$w")
        check "G2(d) $u exits 1" "1" "$rc"
        contains "G2(d) … must have a host[:port] authority" "must have a host[:port] authority" "$(cat "$w/stderr")"
        absent "G2(d) … the URL appears nowhere" "$u" "$(cat "$w/container.log")"
    done
    for u in 'https://[::1]:8443/r.git' 'https://git.example.com/a/b%20c.git' 'https://h/a@b.git'; do
        w=$(mkws "$(git_resolve_cfg "$u")")
        rc=$(drun "$w")
        check "G2(e) $u passes the rule (resolve of a commit id, no remote contact)" "0" "$rc"
    done

    section "G3 as and dest are exclusive"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "clone", url: "https://h/r.git", ref: $r, as: "a.tgz", dest: "/orkstack/shared/src"}')" \
        '.paths.shared = "/orkstack/shared"')
    rc=$(drun "$w")
    check "G3 as with dest exits 1" "1" "$rc"

    section "G4 dest: a pinned working tree"
    local clone_dest='{op: "clone", url: "https://h/r.git", ref: $r, dest: $d}'
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg d /orkstack/shared/src "$clone_dest")")
    rc=$(drun "$w")
    check "G4 dest without paths.shared exits 1" "1" "$rc"
    contains "G4 … needs a pinned task" "needs a pinned task" "$(cat "$w/stderr")"
    for v in /orkstack/tmp/x /orkstack/shared /orkstack/shared/a/../b; do
        w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg d "$v" "$clone_dest")" '.paths.shared = "/orkstack/shared"')
        rc=$(drun "$w")
        check "G4 dest: $v exits 1" "1" "$rc"
    done
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg d /orkstack/shared/src "$clone_dest")" '.paths.shared = "/orkstack/shared"')
    put "$w" shared/src/file 'x'
    rc=$(drun "$w")
    check "G4 a non-empty dest exits 1" "1" "$rc"
    contains "G4 … not empty" "already exists and is not empty" "$(cat "$w/stderr")"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg d /orkstack/shared/a/b/src "$clone_dest")" '.paths.shared = "/orkstack/shared"')
    rc=$(drun "$w")
    check "G4 parents: the fetch is the first network command, and fails offline" "1" "$rc"
    check "G4 parents: /orkstack/shared/a/b/ was made, and the failed attempt's staging directory is removed" "" \
        "$(scratch_left "$w/shared/a/b")"
    check "G4 parents: nothing half-made sits at dest" "absent" "$([[ -e "$w/shared/a/b/src" ]] && echo present || echo absent)"
    check "G4 parents: the Orker's user removes the parents the image made (the pin's end)" "" "$(host_empties "$w/shared")"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg d /orkstack/shared/l/src "$clone_dest")" '.paths.shared = "/orkstack/shared"')
    ln -s /orkstack/tmp "$w/shared/l"
    rc=$(drun "$w")
    check "G4 a symbolic-link parent exits 1" "1" "$rc"
    contains "G4 … naming it as a symbolic link" "/orkstack/shared/l is a symbolic link" "$(cat "$w/stderr")"
    check "G4 … and /orkstack/tmp stays empty" "" "$(find "$w/tmp" -mindepth 1 -maxdepth 1 -printf '%f ' 2>/dev/null)"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg d /orkstack/shared/f/src "$clone_dest")" '.paths.shared = "/orkstack/shared"')
    put "$w" shared/f 'x'
    rc=$(drun "$w")
    check "G4 a regular-file parent exits 1" "1" "$rc"
    contains "G4 … naming it as not a directory" "/orkstack/shared/f is not a directory" "$(cat "$w/stderr")"

    section "G5 token_secret and token_user"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "resolve", url: "https://h/r.git", ref: $r, token_secret: "a/b"}')")
    rc=$(drun "$w")
    check "G5 a malformed token_secret exits 1" "1" "$rc"
    contains "G5 … naming the expected path" "/orkstack/input/secrets/<name>" "$(cat "$w/stderr")"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "resolve", url: "https://h/r.git", ref: $r, token_secret: "nope"}')")
    rc=$(drun "$w")
    check "G5 a token_secret that is not mounted exits 1" "1" "$rc"
    contains "G5 … naming the expected path" "/orkstack/input/secrets/nope" "$(cat "$w/stderr")"
    for v in 'a b' 'u@h'; do
        w=$(mkws "$(jq -cn --arg r "$GIT_ID" --arg u "$v" '{op: "resolve", url: "https://h/r.git", ref: $r, token_user: $u}')")
        rc=$(drun "$w")
        check "G5 token_user: '$v' exits 1" "1" "$rc"
        contains "G5 … naming token_user" "with.token_user" "$(cat "$w/stderr")"
    done

    section "G6 depth"
    for v in -1 '"x"'; do
        w=$(mkws "{\"op\":\"clone\",\"url\":\"https://h/r.git\",\"ref\":\"$GIT_ID\",\"depth\":$v}")
        rc=$(drun "$w")
        check "G6 depth: $v exits 1" "1" "$rc"
    done

    section "G7 op"
    w=$(mkws '{"url":"https://h/r.git"}')
    rc=$(drun "$w")
    check "G7 missing op exits 2" "2" "$rc"
    w=$(mkws '{"op":"push","url":"https://h/r.git"}')
    rc=$(drun "$w")
    check "G7 unknown op exits 2" "2" "$rc"

    section "G8 a commit id resolves to itself; a 64-hex id is refused"
    w=$(mkws "$(git_resolve_cfg https://h/r.git)")
    rc=$(drun "$w")
    check "G8 exit 0 under --network none (no remote contact)" "0" "$rc"
    check "G8 values.json" "{\"commit\":\"$GIT_ID\",\"ref\":\"$GIT_ID\"}" "$(values "$w")"
    w=$(mkws "$(jq -cn --arg r "$(printf 'a%.0s' $(seq 64))" '{op: "resolve", url: "https://h/r.git", ref: $r}')")
    rc=$(drun "$w")
    check "G8 a 64-hex ref exits 1" "1" "$rc"
    contains "G8 … SHA-256 repositories are not supported" "SHA-256 repositories are not supported" "$(cat "$w/stderr")"

    section "G9 the version line"
    w=$(mkws "$(git_resolve_cfg https://h/r.git)")
    rc=$(drun "$w")
    contains "G9 stdout's first line names git 2.54" "activity-git: git version 2.54." "$(first_line "$w")"

    section "G10 ca_file"
    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "resolve", url: "https://h/r.git", ref: $r, ca_file: "missing.pem"}')")
    rc=$(drun "$w")
    check "G10 a missing ca_file exits 1" "1" "$rc"

    section "G11 the tarball is reproducible on this image's git"
    w=$(mkws '{}')
    local ident=(-e GIT_AUTHOR_NAME=fixture -e GIT_AUTHOR_EMAIL=fixture@example.invalid
                 -e GIT_COMMITTER_NAME=fixture -e GIT_COMMITTER_EMAIL=fixture@example.invalid
                 -e GIT_AUTHOR_DATE=2026-01-02T03:04:05Z -e GIT_COMMITTER_DATE=2026-01-02T03:04:05Z)
    # (a) setup — the only container that changes a default: the file
    # transport, for its fetches.
    rc=$(drun "$w" -e GIT_ALLOW_PROTOCOL=file "${ident[@]}" --entrypoint sh -- -c '
        set -e
        cd /orkstack/tmp
        git init -q src
        mkdir -p src/d
        printf "hello\n" > src/README
        printf "f\n" > src/d/f
        printf "#!/bin/sh\n" > src/run.sh
        chmod 0755 src/run.sh
        git -C src add -A
        git -C src commit -q -m fixture
        c=$(git -C src rev-parse HEAD)
        git init -q r1
        git init -q r2
        git -C r1 fetch -q --depth 1 file:///orkstack/tmp/src "$c"
        git -C r2 fetch -q --depth 1 file:///orkstack/tmp/src "$c"
        echo "$c"')
    c=$(tail -n 1 "$w/stdout")
    check "G11(a) setup committed and fetched the fixture tree" "0" "$rc"
    # (b) archive — no -e at all: exactly the image's default environment.
    rc=$(drun "$w" --entrypoint sh -- -c '
        set -e
        cd /orkstack/tmp
        git -C r1 archive --format=tar.gz -o /orkstack/tmp/a1 "$1"
        g=$(command -v git)
        PATH=/nonexistent "$g" -C r2 archive --format=tar.gz -o /orkstack/tmp/a2 "$1"
        uname -m' sh "$c")
    ctr=$(tail -n 1 "$w/stdout")
    check "G11(b) both archives succeeded, the second under an empty PATH (git compresses in-process)" "0" "$rc"
    sha1=$(sha256sum "$w/tmp/a1" 2>/dev/null | cut -d' ' -f1)
    sha2=$(sha256sum "$w/tmp/a2" 2>/dev/null | cut -d' ' -f1)
    if [[ -n "$sha1" && "$sha1" == "$sha2" ]]; then
        pass "G11(b) two archives of one commit are byte-identical on $ctr (sha256:$sha1)"
    else
        fail "G11(b) two archives of one commit are byte-identical on ${ctr:-?}"
        info "a1: ${sha1:-(missing)}"
        info "a2: ${sha2:-(missing)}"
    fi
    check "G11(b) the gzip header's MTIME is zero" " 00 00 00 00" "$(od -An -tx1 -j4 -N4 "$w/tmp/a1" 2>/dev/null)"
    out=$(TZ=UTC tar -tvzf "$w/tmp/a1" 2>/dev/null)
    differs "G11(b) the archive lists members" "$(printf '%s\n' "$out" | grep -c .)" "0"
    check "G11(b) every member carries the commit time" "$(printf '%s\n' "$out" | grep -c .)" "$(printf '%s\n' "$out" | grep -c '2026-01-02 03:04')"
    check "G11(b) no member has a ./ prefix" "0" "$(tar -tzf "$w/tmp/a1" 2>/dev/null | grep -c '^\./')"
    # (c) the environment reaches git: tar.umask changes the bytes.
    rc=$(drun "$w" -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=tar.umask -e GIT_CONFIG_VALUE_0=0077 \
        --entrypoint sh -- -c 'cd /orkstack/tmp && git -C r1 archive --format=tar.gz -o /orkstack/tmp/a3 "$1"' sh "$c")
    sha3=$(sha256sum "$w/tmp/a3" 2>/dev/null | cut -d' ' -f1)
    differs "G11(c) under tar.umask=0077 the digest changes (sha256:${sha3:-?})" "$sha3" "$sha1"
    check "G11(c) … and no member keeps a group or other bit" "0" \
        "$(tar -tvzf "$w/tmp/a3" 2>/dev/null | cut -c5-10 | grep -vc '^------$')"
    # (d) the GIT_ALLOW_PROTOCOL default is in force: a fresh repository must
    # connect, and the file transport is refused.
    rc=$(drun "$w" --entrypoint sh -- -c 'cd /orkstack/tmp && git init -q r3 && git -C r3 fetch --depth 1 file:///orkstack/tmp/src "$1"' sh "$c")
    check "G11(d) a file:// fetch exits 128 under the image default" "128" "$rc"
    contains "G11(d) … transport 'file' not allowed" "transport 'file' not allowed" "$(cat "$w/stderr")"

    section "G12 key types"
    for v in '"ref":null|ref' '"depth":null|depth' '"token_secret":false|token_secret' '"as":false|as' '"ca_file":null|ca_file'; do
        w=$(mkws "{\"op\":\"clone\",\"url\":\"https://h/r.git\",${v%%|*}}")
        rc=$(drun "$w")
        check "G12 ${v%%|*} exits 1" "1" "$rc"
        contains "G12 … naming ${v#*|}" "with.${v#*|} must be" "$(cat "$w/stderr")"
    done
    w=$(mkws '{"op":null,"url":"https://h/r.git"}')
    rc=$(drun "$w")
    check "G12 op: null exits 2" "2" "$rc"

    section "G13 the askpass helper alone"
    local askenv=(-e ACTIVITY_GIT_AUTHORITY=h.example:8443 -e ACTIVITY_GIT_USER=x-access-token
                  -e ACTIVITY_GIT_TOKEN_FILE=/orkstack/input/secrets/t
                  --entrypoint /usr/local/libexec/activity-git/askpass)
    w=$(mkws '{}')
    put "$w" input/secrets/t $'TOKSECRET\n'
    rc=$(drun "$w" "${askenv[@]}" -- "Username for 'https://h.example:8443': ")
    check "G13 the URL's own username prompt is answered" "0:x-access-token" "$rc:$(cat "$w/stdout")"
    rc=$(drun "$w" "${askenv[@]}" -- "Password for 'https://x-access-token@h.example:8443': ")
    check "G13 the URL's own password prompt is answered" "0:TOKSECRET" "$rc:$(cat "$w/stdout")"
    for v in "Username for 'https://other.example:8443': " "Password for 'https://x-access-token@h.example:9443': " \
             "Password for 'https://x-access-token@h.example': " "Username for 'http://h.example:8443': "; do
        rc=$(drun "$w" "${askenv[@]}" -- "$v")
        check "G13 [$v] gets no answer (exit 1, empty stdout)" "1:" "$rc:$(cat "$w/stdout")"
        absent "G13 … TOKSECRET appears nowhere" "TOKSECRET" "$(cat "$w/container.log")"
    done

    section "G14 the GIT_TRACE_REDACT refusal is git's own boolean rule"
    local tok='.secrets = [{name: "t", path: "/orkstack/input/secrets/t"}]'
    local cfg_tok
    cfg_tok=$(jq -cn --arg r "$GIT_ID" '{op: "resolve", url: "https://h/r.git", ref: $r, token_secret: "t"}')
    for v in 0 00 false no OFF ''; do
        w=$(mkws "$cfg_tok" "$tok")
        put "$w" input/secrets/t $'TOKSECRET\n'
        rc=$(drun "$w" -e "GIT_TRACE_REDACT=$v")
        check "G14 GIT_TRACE_REDACT='$v' (git reads it as false) exits 1" "1" "$rc"
        contains "G14 … naming the variable and its value" "GIT_TRACE_REDACT='$v'" "$(cat "$w/stderr")"
        check "G14 … values.json absent" "absent" "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
        absent "G14 … the token appears nowhere" "TOKSECRET" "$(cat "$w/container.log")"
    done
    w=$(mkws "$cfg_tok" "$tok")
    put "$w" input/secrets/t $'TOKSECRET\n'
    rc=$(drun "$w" -e GIT_TRACE_REDACT=maybe)
    check "G14 GIT_TRACE_REDACT=maybe (git cannot read it) exits 1" "1" "$rc"
    contains "G14 … git's own line" "bad boolean config value" "$(cat "$w/stderr")"
    contains "G14 … and the image's line" "GIT_TRACE_REDACT='maybe'" "$(cat "$w/stderr")"
    for v in true 1 ON 2 -1; do
        w=$(mkws "$cfg_tok" "$tok")
        put "$w" input/secrets/t $'TOKSECRET\n'
        rc=$(drun "$w" -e "GIT_TRACE_REDACT=$v")
        check "G14 GIT_TRACE_REDACT=$v (git reads it as true) exits 0" "0" "$rc"
        absent "G14 … the token appears nowhere" "TOKSECRET" "$(cat "$w/container.log")"
    done
    w=$(mkws "$cfg_tok" "$tok")
    put "$w" input/secrets/t $'TOKSECRET\n'
    rc=$(drun "$w" -e GIT_TRACE_REDACT=1 -e GIT_TRACE2=/dev/stdout)
    check "G14 trace lines on stdout do not confuse the check" "0" "$rc"
    w=$(mkws "$(git_resolve_cfg https://h/r.git)")
    rc=$(drun "$w" -e GIT_TRACE_REDACT=0)
    check "G14 GIT_TRACE_REDACT=0 without token_secret: no token, nothing refused" "0" "$rc"
    w=$(mkws "$cfg_tok" "$tok")
    put "$w" input/secrets/t $'TOKSECRET\n'
    rc=$(drun "$w" -e GIT_TRACE_CURL=1 -e GIT_CURL_VERBOSE=1)
    check "G14 tracing itself is honoured" "0" "$rc"
    absent "G14 … the token appears nowhere" "TOKSECRET" "$(cat "$w/container.log")"

    section "G15 nothing is left that the Orker's user cannot remove"
    # The image runs as 65532 and the Orker as the host's own user. On rootful
    # Linux those are two users, and the Orker can neither write nor chmod a
    # 0755 directory 65532 made. So the image removes its scratch on every exit
    # it takes, and makes every directory it creates under /orkstack/tmp and
    # /orkstack/shared writable by anyone, for the exit it never gets
    # (SIGKILL). The remote is a repository mounted read-only: with.url stays
    # https://, and the task's env: (url.<base>.insteadOf) points git at it,
    # with no network.
    local s src_c remote=() hang=() cid
    s=$(mkws '{}')
    rc=$(drun "$s" "${ident[@]}" --entrypoint sh -- -c '
        set -e
        umask 000
        cd /orkstack/tmp
        git init -q src
        mkdir -p src/d
        printf "v1\n" > src/VERSION
        printf "f\n" > src/d/f
        git -C src add -A
        git -C src commit -q -m fixture
        git -C src rev-parse HEAD')
    src_c=$(tail -n 1 "$s/stdout")
    check "G15 setup committed the fixture repository" "0" "$rc"
    remote=(--mount "type=bind,source=$s/tmp/src,destination=/remote,readonly"
            -e GIT_ALLOW_PROTOCOL=file -e GIT_CONFIG_COUNT=2
            -e GIT_CONFIG_KEY_0=url.file:///remote/.insteadOf -e GIT_CONFIG_VALUE_0=https://h/r.git
            -e GIT_CONFIG_KEY_1=safe.directory -e "GIT_CONFIG_VALUE_1=*")
    # A transport that never answers: git waits on `sleep` for the fetch.
    hang=(-e GIT_ALLOW_PROTOCOL=ext -e GIT_CONFIG_COUNT=1
          -e "GIT_CONFIG_KEY_0=url.ext::sleep 600.insteadOf" -e GIT_CONFIG_VALUE_0=https://h/r.git)

    w=$(mkws '{"op":"clone","url":"https://h/r.git"}')
    rc=$(drun "$w" "${remote[@]}")
    check "G15(a) a tarball clone of the remote's HEAD exits 0" "0" "$rc"
    check "G15(a) … and wrote the tarball" "src.tar.gz" "$(artifacts "$w")"
    check "G15(a) … of the remote's commit" "$src_c" "$(jq -r .commit "$w/output/values.json" 2>/dev/null)"
    check "G15(a) … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"

    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "clone", url: "https://h/r.git", ref: $r}')")
    rc=$(drun "$w" "${remote[@]}")
    check "G15(b) a clone of a commit the remote lacks exits 1, after git init" "1" "$rc"
    contains "G15(b) … in the fetch" "fetching '$GIT_ID'" "$(cat "$w/stderr")"
    check "G15(b) … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"

    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "clone", url: "https://h/r.git", ref: $r}')")
    sigterm_case "G15(c) SIGTERM during the fetch" "$w" "sleep 600" "${hang[@]}"
    check "G15(c) … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"

    w=$(mkws "$(jq -cn --arg r "$GIT_ID" '{op: "clone", url: "https://h/r.git", ref: $r}')")
    cid=$(run_detached "$w" "${hang[@]}")
    if [[ -n "$cid" ]] && await_process "$cid" "sleep 600"; then
        pass "G15(d) the fetch is running"
        docker kill --signal KILL "$cid" >/dev/null 2>&1
        docker wait "$cid" >/dev/null 2>&1
        differs "G15(d) SIGKILL during the fetch leaves the repository behind" "$(scratch_left "$w/tmp")" ""
        check "G15(d) … and the Orker's user removes all of it" "" "$(host_empties "$w/tmp")"
    else
        fail "G15(d) the fetch started within ${DEADLINE}s"
        info "$(cat "$w/run.err" 2>/dev/null)"
    fi
    [[ -n "$cid" ]] && docker rm -f "$cid" >/dev/null 2>&1

    w=$(mkws '{"op":"clone","url":"https://h/r.git","dest":"/orkstack/shared/a/b/src"}' '.paths.shared = "/orkstack/shared"')
    rc=$(drun "$w" "${remote[@]}")
    check "G15(e) a pinned checkout into /orkstack/shared/a/b/src exits 0" "0" "$rc"
    check "G15(e) … the working tree is there" "v1" "$(cat "$w/shared/a/b/src/VERSION" 2>/dev/null)"
    check "G15(e) … /orkstack/tmp holds nothing" "" "$(scratch_left "$w/tmp")"
    check "G15(e) … and the Orker's user removes the checkout and its parents (the pin's end)" "" "$(host_empties "$w/shared")"
}

# ============================================================================
# activity-file (its scratch; its operations are the integration suites')
# ============================================================================

cases_file() {
    local w rc src

    section "F1 tar leaves no staging directory"
    w=$(mkws '{"op":"tar","srcs":["a","b"],"as":"x.tar.gz"}')
    put "$w" input/a 'a'
    put "$w" input/b 'b'
    rc=$(drun "$w")
    check "F1 tar of two files exits 0" "0" "$rc"
    check "F1 … and wrote the archive" "x.tar.gz" "$(artifacts "$w")"
    check "F1 … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"
    w=$(mkws '{"op":"tar","srcs":["a","missing"],"as":"x.tar.gz"}')
    put "$w" input/a 'a'
    rc=$(drun "$w")
    check "F1 tar of a missing file exits 1, after staging the first" "1" "$rc"
    check "F1 … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"

    section "F2 untar leaves no extraction directory"
    # An archive whose directories are 0500: what tar extracts keeps the
    # archive's modes, so the image must open them up before removing them.
    w=$(mkws '{"op":"untar","src":"a.tar.gz","member":"d/sub/f"}')
    src=$(mktemp -d "$ROOT/src.XXXXXX")
    mkdir -p "$src/d/sub"
    printf 'f' > "$src/d/sub/f"
    chmod 0500 "$src/d/sub" "$src/d"
    mkdir -p "$w/input"
    tar -czf "$w/input/a.tar.gz" -C "$src" d
    chmod -R u+rwX "$src"
    rc=$(drun "$w")
    check "F2 untar of a nested member exits 0" "0" "$rc"
    check "F2 … and wrote it" "f" "$(cat "$w/output/artifacts/f" 2>/dev/null)"
    check "F2 … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"
    w=$(mkws '{"op":"untar","src":"a.tar.gz","member":"d"}')
    chmod 0500 "$src/d/sub" "$src/d"
    tar -czf "$w/input/a.tar.gz" -C "$src" d
    chmod -R u+rwX "$src"
    rc=$(drun "$w")
    check "F2 untar of a member that is a 0500 directory with children exits 1" "1" "$rc"
    contains "F2 … in tar, which cannot write into the 0500 directory it made" "activity-file: untar failed" "$(cat "$w/stderr")"
    check "F2 … and left nothing in /orkstack/tmp" "" "$(scratch_left "$w/tmp")"
}

# ============================================================================
# activity-http helpers
# ============================================================================

HTTP_PORT=18080

# http_respond writes a complete raw HTTP response to the workspace input.
http_respond() {
    local w=$1 status=$2 headers=$3 body=$4
    {
        printf '%s\r\n' "$status"
        if [[ -n "$headers" ]]; then printf '%s' "$headers"; fi
        printf '\r\n%s' "$body"
    } > "$w/input/fixture-response"
}

# http_run_server runs the test image's supervisor, which starts the loopback
# server when HTTP_FIXTURE_PORT is set and then execs entry.sh. Extra arguments
# are docker run options (`-e NAME=value`).
http_run_server() {
    local w=$1
    shift
    drun "$w" -e "HTTP_FIXTURE_PORT=$HTTP_PORT" "$@" --entrypoint /usr/local/bin/http-fixture-supervisor
}

shim_calls() {
    local f="$1/output/curl-shim.log"
    if [[ -f "$f" ]]; then grep -c '^CALL$' "$f"; else printf '0'; fi
}

shim_first_arg() {
    local f="$1/output/curl-shim.log"
    [[ -f "$f" ]] && awk '/^CALL$/{getline; sub(/^ARG:/, ""); print; exit}' "$f"
}

shim_has_pair() {
    local f="$1/output/curl-shim.log" a=$2 b=$3
    [[ -f "$f" ]] && grep -A1 -xF -- "ARG:$a" "$f" 2>/dev/null | grep -qxF -- "ARG:$b"
}

shim_urls() {
    local f="$1/output/curl-shim.log"
    [[ -f "$f" ]] && awk '/^ARG:--url$/{getline; sub(/^ARG:/, ""); print}' "$f"
}

shim_all_calls_have_flag() {
    local f="$1/output/curl-shim.log" flag=$2
    [[ -f "$f" ]] && [[ "$(grep -c '^CALL$' "$f")" -gt 0 && "$(grep -c '^CALL$' "$f")" -eq "$(grep -cxF -- "ARG:$flag" "$f")" ]]
}

http_requests() {
    local f="$1/output/http-requests.log"
    if [[ -f "$f" ]]; then grep -c . "$f"; else printf '0'; fi
}

# build_http_test_image builds the fixture-only image FROM <image>: the curl
# shim, the loopback server and strace for H1. Its tag carries this process's
# token and cleanup removes it.
build_http_test_image() {
    local ctx="$ROOT/http-fixture-image"
    mkdir -p "$ctx"
    TEST_HTTP_IMAGE="localhost:5001/orkstack-test/activity-http-fixture:p$$-${RANDOM}"

    cat > "$ctx/curl-shim" <<'SHIM'
#!/bin/sh
log=/orkstack/output/curl-shim.log
if [ -d /orkstack/output ]; then
  {
    printf 'CALL\n'
    for a in "$@"; do printf 'ARG:%s\n' "$a"; done
    if [ -f /tmp/activity-http/headers ]; then
      printf 'HEADER_FILE:/tmp/activity-http/headers mode=%s\n' "$(stat -c %a /tmp/activity-http/headers 2>/dev/null)"
    fi
  } >> "$log" 2>/dev/null || true
fi
exec /usr/bin/curl "$@"
SHIM

    cat > "$ctx/dd-shim" <<'DDSHIM'
#!/bin/sh
case " $* " in
  *" iflag=fullblock "*) ;;
  *) exec /bin/dd "$@" ;;
esac
case "${HTTP_FIXTURE_DD_FAIL:-}" in
  1)
    # Drain the FIFO so curl completes its write, then report a failed spool
    # write: curl succeeds, the spool gets none of the body.
    /bin/dd of=/dev/null 2>/dev/null
    exit 1
    ;;
  early)
    # Consume one byte, then fail: curl has opened the FIFO and is writing, so
    # the limiter's exit must terminate the transfer rather than hang it.
    /bin/dd bs=1 count=1 of=/dev/null 2>/dev/null
    exit 1
    ;;
  instant)
    # Fail without reading: the limiter may exit before curl opens the FIFO,
    # which must still terminate curl instead of blocking its open forever.
    exit 1
    ;;
esac
exec /bin/dd "$@"
DDSHIM

    cat > "$ctx/mkfifo-shim" <<'MKFIFOSHIM'
#!/bin/sh
if [ "${HTTP_FIXTURE_MKFIFO_READONLY:-}" = 1 ]; then
  # A FIFO its writer may not open: the limiter's read-only open succeeds and
  # blocks, while entry.sh's writer open fails before curl ever starts.
  exec /usr/bin/mkfifo -m 0444 "$@"
fi
exec /usr/bin/mkfifo "$@"
MKFIFOSHIM

    cat > "$ctx/http-fixture-handler" <<'HANDLER'
#!/bin/sh
resp=${HTTP_FIXTURE_RESPONSE:-/orkstack/input/fixture-response}
log=${HTTP_FIXTURE_LOG:-/orkstack/output/http-requests.log}
headers_log=${HTTP_FIXTURE_LOG_HEADERS:-}
redir_from=${HTTP_FIXTURE_REDIRECT_FROM:-}
redir_to=${HTTP_FIXTURE_REDIRECT_TO:-}
hang_path=${HTTP_FIXTURE_HANG_PATH:-}
stream_chunks=${HTTP_FIXTURE_STREAM_CHUNKS:-}
stream_chunk_bytes=${HTTP_FIXTURE_STREAM_CHUNK_BYTES:-2048}
stream_delay_us=${HTTP_FIXTURE_STREAM_DELAY_US:-}
stream_log=${HTTP_FIXTURE_STREAM_LOG:-}
if ! IFS= read -r first; then exit 0; fi
first=$(printf '%s' "$first" | tr -d '\r')
[ -n "$first" ] || exit 0
printf '%s\n' "$first" >> "$log" 2>/dev/null || true
target=$(printf '%s' "$first" | awk '{print $2}')
if [ -n "$headers_log" ]; then
  while IFS= read -r line; do
    line=$(printf '%s' "$line" | tr -d '\r')
    [ -z "$line" ] && break
    printf '%s\n' "$line" >> "$headers_log" 2>/dev/null || true
  done
else
  while IFS= read -r line; do
    line=$(printf '%s' "$line" | tr -d '\r')
    [ -z "$line" ] && break
  done
fi
if [ -n "$stream_chunks" ]; then
  chunk_file=/tmp/http-fixture-stream-chunk
  dd if=/dev/zero bs="$stream_chunk_bytes" count=1 2>/dev/null | tr '\000' 'A' > "$chunk_file" 2>/dev/null
  printf 'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n'
  chunk_hex=$(printf '%x' "$stream_chunk_bytes")
  i=1
  while [ "$i" -le "$stream_chunks" ]; do
    printf '%s\r\n' "$chunk_hex" || break
    if ! cat "$chunk_file" 2>/dev/null; then break; fi
    printf '\r\n' || break
    if [ -n "$stream_log" ]; then printf '%s\n' "$i" >> "$stream_log" 2>/dev/null || true; fi
    if [ -n "$stream_delay_us" ]; then usleep "$stream_delay_us" 2>/dev/null || true; fi
    i=$((i + 1))
  done
  printf '0\r\n\r\n' 2>/dev/null || true
  exit 0
fi
if [ -n "$redir_from" ] && [ "$target" = "$redir_from" ]; then
  printf 'HTTP/1.1 302 Found\r\nLocation: %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n' "$redir_to"
elif [ -n "$hang_path" ] && [ "$target" = "$hang_path" ]; then
  sleep 600
else
  cat "$resp" 2>/dev/null
fi
HANDLER

    cat > "$ctx/http-fixture-supervisor" <<'SUPERVISOR'
#!/bin/sh
if [ -n "${HTTP_FIXTURE_PORT:-}" ]; then
  sh -c 'nc -lk -s 127.0.0.1 -p "$1" -e /usr/local/bin/http-fixture-handler >/dev/null 2>&1 &' sh "$HTTP_FIXTURE_PORT"
  i=0
  while [ "$i" -lt 500 ]; do
    nc -z 127.0.0.1 "$HTTP_FIXTURE_PORT" >/dev/null 2>&1 && break
    i=$((i + 1))
    usleep 10000
  done
fi
if [ -n "${HTTP_FIXTURE_STRACE_LOG:-}" ]; then
  exec strace -f -v -e trace=execve -s 65535 -o "$HTTP_FIXTURE_STRACE_LOG" /usr/local/bin/entry.sh
fi
if [ -n "${HTTP_FIXTURE_LINGER_LOG:-}" ]; then
  /usr/local/bin/entry.sh &
  entry_pid=$!
  wait "$entry_pid"
  entry_rc=$?
  for p in /proc/[0-9]*; do
    [ "$p" = "/proc/$$" ] && continue
    [ -r "$p/cmdline" ] || continue
    cmd=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null) || continue
    case "$cmd" in
      "/bin/sh /usr/local/bin/entry.sh "*|"/usr/local/bin/entry.sh "*)
        printf '%s:%s\n' "${p#/proc/}" "$cmd" >> "$HTTP_FIXTURE_LINGER_LOG" ;;
    esac
  done
  exit "$entry_rc"
fi
exec /usr/local/bin/entry.sh
SUPERVISOR

    {
        printf 'FROM %s\n' "$IMAGE"
        cat <<'DOCKERFILE'
USER root
ARG ALPINE_MIRRORS="https://dl-cdn.alpinelinux.org/alpine https://mirror.leaseweb.com/alpine https://mirrors.dotsrc.org/alpine"
RUN set -f -- --no-cache --repositories-file /dev/null; \
    release="$(cut -d. -f1,2 /etc/alpine-release)"; \
    for m in $ALPINE_MIRRORS; do set -- "$@" -X "$m/v$release/main" -X "$m/v$release/community"; done; \
    log="$(mktemp)" || exit 1; try=1; pause=5; \
    until apk add "$@" 'strace~6.19' >"$log" 2>&1; do \
        cat "$log"; \
        grep -q '^WARNING: fetching .*/APKINDEX\.tar\.gz: ' "$log" && [ "$try" -lt 4 ] \
        || { rm -f "$log"; echo "fixture could not install strace from the Alpine mirrors of ALPINE_MIRRORS ($ALPINE_MIRRORS)" >&2; exit 1; }; \
        echo "fixture could not fetch an Alpine index (attempt $try of 4); trying again in $pause s" >&2; \
        sleep "$pause"; try=$((try + 1)); pause=$((pause * 2)); \
    done; \
    cat "$log"; rm -f "$log"
COPY curl-shim /usr/local/bin/curl
COPY dd-shim /usr/local/bin/dd
COPY mkfifo-shim /usr/local/bin/mkfifo
COPY http-fixture-handler /usr/local/bin/http-fixture-handler
COPY http-fixture-supervisor /usr/local/bin/http-fixture-supervisor
RUN chmod 0555 /usr/local/bin/curl /usr/local/bin/dd /usr/local/bin/mkfifo /usr/local/bin/http-fixture-handler /usr/local/bin/http-fixture-supervisor
USER 65532:65532
DOCKERFILE
    } > "$ctx/Dockerfile"
    chmod 0755 "$ctx/curl-shim" "$ctx/dd-shim" "$ctx/mkfifo-shim" "$ctx/http-fixture-handler" "$ctx/http-fixture-supervisor"

    local mirrors=${ALPINE_MIRRORS:-https://dl-cdn.alpinelinux.org/alpine https://mirror.leaseweb.com/alpine https://mirrors.dotsrc.org/alpine}
    if ! docker build --build-arg "ALPINE_MIRRORS=$mirrors" --tag "$TEST_HTTP_IMAGE" "$ctx" > "$ROOT/http-fixture-build.log" 2>&1; then
        cat "$ROOT/http-fixture-build.log"
        fail "http fixture test image failed to build from $IMAGE"
        return 1
    fi
    pass "http fixture test image built: $TEST_HTTP_IMAGE"
}

# ============================================================================
# activity-http
# ============================================================================

cases_http() {
    local w w2 rc url cfg base out canary canary2 label cval i j hname sname spec val key expected expected_query expected_url
    local loc tok_filter probe_out status elapsed cid started deadline sfile qextra bjson
    local start_cap start_query start_frag start_user start_pass loc_cap loc_query status_cap transport_cap hop_cap refusal_cap
    local h13_limit h13_filter h13_canary h13_query max_spool spool_size f h13_written
    local h14_limit h14_filter h14_canary h14_query h14_written
    local h15_limit h15_filter h15_canary h15_query

    section "HTTP test image (FROM $IMAGE, shim, strace and loopback server)"
    build_http_test_image || return 0
    IMAGE=$TEST_HTTP_IMAGE
    url="http://127.0.0.1:$HTTP_PORT"

    section "H1 canary secret never reaches argv, env, logs or values, and no canary remains in /orkstack/tmp after exit; header file is 0600 on /tmp"
    if ! probe_out=$(docker run --rm --read-only --cap-drop=ALL --security-opt no-new-privileges --network none --init \
        --entrypoint strace "$IMAGE" -f -e trace=execve -o /dev/null /bin/true 2>&1); then
        fail "H1 ptrace probe: strace could not trace /bin/true (Yama ptrace_scope or seccomp): $probe_out"
    else
        pass "H1 ptrace probe: strace can trace a child"
        canary='H1CANARY-SECRET-TOKEN'
        canary2='H1CANARY-SECOND-HEADER'
        w=$(mkws "$(jq -cn --arg u "$url/secret" '{op:"get", url:$u, bearer_token_secret:"tok", secret_headers:{"X-Second":"tok2"}}')" \
            '.secrets = [{name: "tok", path: "/orkstack/input/secrets/tok"}, {name: "tok2", path: "/orkstack/input/secrets/tok2"}]')
        put "$w" input/secrets/tok "$canary"$'\n'
        put "$w" input/secrets/tok2 "$canary2"$'\n'
        http_respond "$w" "HTTP/1.1 200 OK" $'Content-Type: application/json\r\n' '{"ok":true}'
        rc=$(http_run_server "$w" -e HTTP_FIXTURE_STRACE_LOG=/orkstack/output/strace.log \
            -e HTTP_FIXTURE_LOG_HEADERS=/orkstack/output/http-request-headers.log)
        check "H1 exit 0" "0" "$rc"
        check "H1 values status 200" "200" "$(values "$w" '.status')"
        check "H1 loopback server received one request" "1" "$(http_requests "$w")"
        for entry in "bearer:$canary" "secret-header:$canary2"; do
            label=${entry%%:*}
            cval=${entry#*:}
            absent "H1 $label canary absent from stdout/stderr" "$cval" "$(cat "$w/container.log" 2>/dev/null)"
            absent "H1 $label canary absent from values.json" "$cval" "$(cat "$w/output/values.json" 2>/dev/null)"
            absent "H1 $label canary absent from strace execve log" "$cval" "$(cat "$w/output/strace.log" 2>/dev/null)"
            absent "H1 $label canary absent from curl shim log" "$cval" "$(cat "$w/output/curl-shim.log" 2>/dev/null)"
            absent "H1 $label canary absent from /orkstack/tmp after exit" "$cval" "$(find "$w/tmp" -type f -exec cat {} + 2>/dev/null)"
        done
        contains "H1 strace recorded execve calls" "execve(" "$(cat "$w/output/strace.log" 2>/dev/null)"
        check "H1 header file is mode 600 on /tmp" "HEADER_FILE:/tmp/activity-http/headers mode=600" \
            "$(grep '^HEADER_FILE:' "$w/output/curl-shim.log" 2>/dev/null | head -n 1)"
        check "H1 /orkstack/tmp is empty after exit" "" "$(scratch_left "$w/tmp")"
        check "H1 server received the bearer header" "yes" \
            "$(grep -qxF 'Authorization: Bearer H1CANARY-SECRET-TOKEN' "$w/output/http-request-headers.log" 2>/dev/null && echo yes || echo no)"
        check "H1 server received the secret header" "yes" \
            "$(grep -qxF 'X-Second: H1CANARY-SECOND-HEADER' "$w/output/http-request-headers.log" 2>/dev/null && echo yes || echo no)"
    fi

    section "H2 secret-name rules and secret-file bytes"
    tok_filter='.secrets = [{name: "tok", path: "/orkstack/input/secrets/tok"}]'
    for sname in '.' '..' 'a/b' 'bad name' ''; do
        for key in bearer_token_secret secret_headers; do
            if [[ "$key" == bearer_token_secret ]]; then
                cfg=$(jq -cn --arg u "$url/x" --arg s "$sname" '{url:$u, bearer_token_secret:$s}')
            else
                cfg=$(jq -cn --arg u "$url/x" --arg s "$sname" '{url:$u, secret_headers:{"X-Test":$s}}')
            fi
            w=$(mkws "$cfg")
            rc=$(drun "$w")
            check "H2 $key secret name '$sname' exits 1" "1" "$rc"
            contains "H2 $key secret name '$sname' names with.$key" "with.$key" "$(cat "$w/stderr")"
            check "H2 $key secret name '$sname' makes no request" "0" "$(shim_calls "$w")"
        done
    done
    for key in bearer_token_secret secret_headers; do
        if [[ "$key" == bearer_token_secret ]]; then
            cfg=$(jq -cn --arg u "$url/x" --arg s $'tok\n' '{url:$u, bearer_token_secret:$s}')
        else
            cfg=$(jq -cn --arg u "$url/x" --arg s $'tok\n' '{url:$u, secret_headers:{"X-Test":$s}}')
        fi
        w=$(mkws "$cfg" "$tok_filter")
        rc=$(drun "$w")
        check "H2 $key trailing-LF secret name exits 1" "1" "$rc"
        contains "H2 $key trailing-LF secret name names with.$key" "with.$key" "$(cat "$w/stderr")"
        contains "H2 $key trailing-LF secret name refused as a secret name" "secret name" "$(cat "$w/stderr")"
        check "H2 $key trailing-LF secret name makes no request" "0" "$(shim_calls "$w")"
    done
    for key in bearer_token_secret secret_headers; do
        if [[ "$key" == bearer_token_secret ]]; then
            cfg=$(jq -cn --arg u "$url/x" '{url:$u, bearer_token_secret:"missing"}')
        else
            cfg=$(jq -cn --arg u "$url/x" '{url:$u, secret_headers:{"X-Test":"missing"}}')
        fi
        w=$(mkws "$cfg")
        rc=$(drun "$w")
        check "H2 $key missing secret exits 1" "1" "$rc"
        contains "H2 $key missing secret names its path" "/orkstack/input/secrets/missing" "$(cat "$w/stderr")"
        check "H2 $key missing secret makes no request" "0" "$(shim_calls "$w")"
    done
    for spec in empty spaces over cr lf nul two_lf; do
        w=$(mkws "$(jq -cn --arg u "$url/x" '{url:$u, bearer_token_secret:"tok"}')" "$tok_filter")
        sfile="$w/input/secrets/tok"
        case "$spec" in
            empty) : > "$sfile" ;;
            spaces) printf ' \t\n' > "$sfile" ;;
            over) head -c 8193 /dev/zero | tr '\000' 'a' > "$sfile" ;;
            cr) printf 'abc\rdef' > "$sfile" ;;
            lf) printf 'abc\ndef\n' > "$sfile" ;;
            nul) printf 'abc\0def' > "$sfile" ;;
            two_lf) printf 'abc\n\n' > "$sfile" ;;
        esac
        rc=$(drun "$w")
        check "H2 secret file '$spec' exits 1" "1" "$rc"
        check "H2 secret file '$spec' makes no request" "0" "$(shim_calls "$w")"
        case "$spec" in
            over) contains "H2 over-8-KiB secret names the limit" "limit is 8192" "$(cat "$w/stderr")" ;;
            spaces) contains "H2 blank secret names the blank rule" "empty or only spaces and tabs" "$(cat "$w/stderr")" ;;
            cr|lf|nul|two_lf) contains "H2 secret '$spec' names CR/LF/NUL" "NUL, CR or LF" "$(cat "$w/stderr")" ;;
        esac
    done
    for spec in lf crlf; do
        w=$(mkws "$(jq -cn --arg u "$url/secret" '{url:$u, bearer_token_secret:"tok", secret_headers:{"X-Second":"tok2"}}')" \
            '.secrets = [{name: "tok", path: "/orkstack/input/secrets/tok"}, {name: "tok2", path: "/orkstack/input/secrets/tok2"}]')
        if [[ "$spec" == lf ]]; then
            printf 'TOKEN12345\n' > "$w/input/secrets/tok"
            printf 'SECOND67890\n' > "$w/input/secrets/tok2"
        else
            printf 'TOKEN12345\r\n' > "$w/input/secrets/tok"
            printf 'SECOND67890\r\n' > "$w/input/secrets/tok2"
        fi
        http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
        rc=$(http_run_server "$w" -e HTTP_FIXTURE_LOG_HEADERS=/orkstack/output/http-request-headers.log)
        check "H2 trailing $spec secret request exits 0" "0" "$rc"
        check "H2 trailing $spec bearer line drops the line ending" "yes" \
            "$(grep -qxF 'Authorization: Bearer TOKEN12345' "$w/output/http-request-headers.log" 2>/dev/null && echo yes || echo no)"
        check "H2 trailing $spec secret header line drops the line ending" "yes" \
            "$(grep -qxF 'X-Second: SECOND67890' "$w/output/http-request-headers.log" 2>/dev/null && echo yes || echo no)"
    done

    section "H3 collisions, reserved names, userinfo, credential_origins and blank header values"
    w=$(mkws "$(jq -cn --arg u "$url/x" '{url:$u, headers:{"X-Test":"a"}, secret_headers:{"x-test":"tok"}}')" "$tok_filter")
    rc=$(drun "$w")
    check "H3 headers/secret_headers collision exits 1" "1" "$rc"
    contains "H3 headers/secret_headers collision names both keys" "with.headers and with.secret_headers" "$(cat "$w/stderr")"
    check "H3 headers/secret_headers collision makes no request" "0" "$(shim_calls "$w")"
    w=$(mkws "$(jq -cn --arg u "$url/x" '{url:$u, headers:{"Authorization":"Bearer x"}, bearer_token_secret:"tok"}')" "$tok_filter")
    rc=$(drun "$w")
    check "H3 headers/bearer collision exits 1" "1" "$rc"
    contains "H3 headers/bearer collision names both keys" "with.headers and with.bearer_token_secret" "$(cat "$w/stderr")"
    w=$(mkws "$(jq -cn --arg u "$url/x" '{url:$u, secret_headers:{"AUTHORIZATION":"tok"}, bearer_token_secret:"tok"}')" "$tok_filter")
    rc=$(drun "$w")
    check "H3 secret_headers/bearer collision exits 1" "1" "$rc"
    contains "H3 secret_headers/bearer collision names both keys" "with.secret_headers and with.bearer_token_secret" "$(cat "$w/stderr")"
    for hname in Host Content-Length Transfer-Encoding Connection; do
        for key in headers secret_headers; do
            if [[ "$key" == headers ]]; then
                cfg=$(jq -cn --arg u "$url/x" --arg h "$hname" '{url:$u, headers:{($h):"1"}}')
            else
                cfg=$(jq -cn --arg u "$url/x" --arg h "$hname" '{url:$u, secret_headers:{($h):"tok"}}')
            fi
            w=$(mkws "$cfg" "$tok_filter")
            rc=$(drun "$w")
            check "H3 reserved $hname in $key exits 1" "1" "$rc"
            contains "H3 reserved $hname in $key names with.$key" "with.$key" "$(cat "$w/stderr")"
            check "H3 reserved $hname in $key makes no request" "0" "$(shim_calls "$w")"
        done
    done
    for spec in bearer secret credential; do
        case "$spec" in
            bearer) cfg=$(jq -cn --arg u "http://user:pass@127.0.0.1:$HTTP_PORT/x" '{url:$u, bearer_token_secret:"tok"}') ;;
            secret) cfg=$(jq -cn --arg u "http://user:pass@127.0.0.1:$HTTP_PORT/x" '{url:$u, secret_headers:{"X-Test":"tok"}}') ;;
            credential) cfg=$(jq -cn --arg u "http://user:pass@127.0.0.1:$HTTP_PORT/x" --arg e "http://127.0.0.1:$HTTP_PORT" '{url:$u, credential_origins:[$e]}') ;;
        esac
        w=$(mkws "$cfg" "$tok_filter")
        rc=$(drun "$w")
        check "H3 userinfo with $spec guarded header exits 1" "1" "$rc"
        contains "H3 userinfo with $spec names userinfo" "userinfo" "$(cat "$w/stderr")"
        check "H3 userinfo with $spec makes no request" "0" "$(shim_calls "$w")"
    done
    for bad_entry in 'https://api.example.com/v1' 'https://api.example.com/?q=1' 'https://api.example.com/#f' 'https://api.example.com?q=1' 'https://api.example.com#f' 'https://user:pass@api.example.com'; do
        w=$(mkws "$(jq -cn --arg u 'https://api.example.com/' --arg e "$bad_entry" '{url:$u, headers:{"X-Test":"1"}, credential_origins:[$e]}')")
        rc=$(drun "$w")
        check "H3 credential_origins entry '$bad_entry' exits 1" "1" "$rc"
        contains "H3 credential_origins entry '$bad_entry' names the key" "with.credential_origins" "$(cat "$w/stderr")"
        check "H3 credential_origins entry '$bad_entry' makes no request" "0" "$(shim_calls "$w")"
    done
    w=$(mkws "$(jq -cn '{url:"https://api.example.com/x", headers:{"X-Test":"1"}, credential_origins:["https://api.example.com.evil.net"]}')")
    rc=$(drun "$w")
    check "H3 credential_origins suffix host mismatch exits 1" "1" "$rc"
    contains "H3 credential_origins suffix host mismatch names the key" "with.credential_origins" "$(cat "$w/stderr")"
    check "H3 credential_origins suffix host mismatch makes no request" "0" "$(shim_calls "$w")"
    for spec in "http://LOCALHOST:$HTTP_PORT/x|http://localhost:$HTTP_PORT/" 'http://127.0.0.1/x|http://127.0.0.1:80/'; do
        local match_url=${spec%%|*} match_origin=${spec#*|}
        w=$(mkws "$(jq -cn --arg u "$match_url" --arg e "$match_origin" '{url:$u, timeout_seconds:1, headers:{"X-Test":"1"}, credential_origins:[$e]}')")
        rc=$(drun "$w")
        check "H3 credential_origins match '$spec' passes validation and reaches curl" "1" "$(shim_calls "$w")"
        absent "H3 credential_origins match '$spec' is not refused" "with.credential_origins" "$(cat "$w/stderr")"
    done
    for bjson in '""' '"   "' '"\t"' 'null' '5' 'true' '{}'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$bjson" '{url:$u, headers:{"X-Test":$v}}')")
        rc=$(drun "$w")
        check "H3 blank/non-string header value $bjson exits 1" "1" "$rc"
        contains "H3 blank/non-string header value $bjson names with.headers" "with.headers" "$(cat "$w/stderr")"
        check "H3 blank/non-string header value $bjson makes no request" "0" "$(shim_calls "$w")"
    done
    w=$(mkws "$(jq -cn --arg u "$url/x" '{url:$u, timeout_seconds:1, headers:{"Authorization":"Bearer x","Proxy-Authorization":"Basic y","Cookie":"a=b"}}')")
    rc=$(drun "$w")
    check "H3 plain Authorization, Proxy-Authorization and Cookie reach curl" "1" "$(shim_calls "$w")"
    absent "H3 plain Authorization, Proxy-Authorization and Cookie are not refused" "with.headers" "$(cat "$w/stderr")"

    section "H4 fail_on_error, expect_status and timeout_seconds types, ranges and exclusivity"
    # (the origin-only redaction is exercised in H12; these lines also pin it)
    for val in '"true"' '1' 'null' '[]' '{}'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, fail_on_error:$v}')")
        rc=$(drun "$w")
        check "H4 fail_on_error $val exits 1" "1" "$rc"
        contains "H4 fail_on_error $val names the key" "with.fail_on_error" "$(cat "$w/stderr")"
        check "H4 fail_on_error $val makes no request" "0" "$(shim_calls "$w")"
    done
    for val in 'null' '"404"' '404' '[]' '[404,404]' '[99]' '[600]' '[404.5]' '["404"]' '[null]' '[true]'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, expect_status:$v}')")
        rc=$(drun "$w")
        check "H4 expect_status $val exits 1" "1" "$rc"
        contains "H4 expect_status $val names the key" "with.expect_status" "$(cat "$w/stderr")"
        check "H4 expect_status $val makes no request" "0" "$(shim_calls "$w")"
    done
    for val in '0' '-1' '"5"' 'null' 'true' '{}'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, timeout_seconds:$v}')")
        rc=$(drun "$w")
        check "H4 timeout_seconds $val exits 1" "1" "$rc"
        contains "H4 timeout_seconds $val names the key" "with.timeout_seconds" "$(cat "$w/stderr")"
        check "H4 timeout_seconds $val makes no request" "0" "$(shim_calls "$w")"
    done
    for spec in plain follow; do
        if [[ "$spec" == plain ]]; then
            cfg=$(jq -cn --arg u "$url/x" '{url:$u, timeout_seconds:0.0000001}')
        else
            cfg=$(jq -cn --arg u "$url/x" '{url:$u, timeout_seconds:0.0000001, follow_redirects:true}')
        fi
        w=$(mkws "$cfg")
        rc=$(drun "$w")
        check "H4 timeout_seconds 0.0000001 $spec exits 1" "1" "$rc"
        check "H4 timeout_seconds 0.0000001 $spec calls curl once" "1" "$(shim_calls "$w")"
        check "H4 timeout_seconds 0.0000001 $spec passes --max-time 0.001" "yes" \
            "$(shim_has_pair "$w" "--max-time" "0.001" && echo yes || echo no)"
        absent "H4 timeout_seconds 0.0000001 $spec does not pass 1E-7" "ARG:1E-7" "$(cat "$w/output/curl-shim.log" 2>/dev/null)"
    done
    for val in '"true"' '1' 'null' '[]'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, follow_redirects:$v}')")
        rc=$(drun "$w")
        check "H4 follow_redirects $val exits 1" "1" "$rc"
        contains "H4 follow_redirects $val names the key" "with.follow_redirects" "$(cat "$w/stderr")"
        check "H4 follow_redirects $val makes no request" "0" "$(shim_calls "$w")"
    done
    for val in true false; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, fail_on_error:$v, expect_status:[404]}')")
        rc=$(drun "$w")
        check "H4 fail_on_error $val with expect_status exits 1" "1" "$rc"
        contains "H4 fail_on_error $val with expect_status names exclusivity" "with.expect_status cannot be set with with.fail_on_error" "$(cat "$w/stderr")"
        check "H4 fail_on_error $val with expect_status makes no request" "0" "$(shim_calls "$w")"
    done
    w=$(mkws "$(jq -cn --arg u "$url/path" '{url:$u, fail_on_error:true}')")
    http_respond "$w" "HTTP/1.1 503 Service Unavailable" "" 'no'
    rc=$(http_run_server "$w")
    check "H4 fail_on_error 503 exits 1" "1" "$rc"
    check "H4 fail_on_error 503 prints the fixed line" "activity-http: status=503 expected=2xx method=GET url=$url/…" "$(cat "$w/stderr")"
    check "H4 fail_on_error 503 writes no values.json" "absent" "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
    w=$(mkws "$(jq -cn --arg u "$url/path" '{url:$u, expect_status:[404]}')")
    http_respond "$w" "HTTP/1.1 404 Not Found" "" 'no'
    rc=$(http_run_server "$w")
    check "H4 expect_status [404] accepts 404" "0" "$rc"
    check "H4 expect_status [404] reports status 404" "404" "$(values "$w" '.status')"
    w=$(mkws "$(jq -cn --arg u "$url/path" '{url:$u, expect_status:[404,410]}')")
    http_respond "$w" "HTTP/1.1 500 Internal Server Error" "" 'no'
    rc=$(http_run_server "$w")
    check "H4 expect_status [404,410] 500 exits 1" "1" "$rc"
    check "H4 expect_status list prints the fixed line" "activity-http: status=500 expected=404,410 method=GET url=$url/…" "$(cat "$w/stderr")"
    check "H4 expect_status failure writes no values.json" "absent" "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
    w=$(mkws "$(jq -cn --arg u "$url/path" '{url:$u, fail_on_error:false}')")
    http_respond "$w" "HTTP/1.1 503 Service Unavailable" "" 'no'
    rc=$(http_run_server "$w")
    check "H4 fail_on_error false accepts 503" "0" "$rc"
    check "H4 fail_on_error false reports status 503" "503" "$(values "$w" '.status')"

    section "H5 query encoding, lists, order, existing ? and refusals"
    for qextra in '{"query":"x"}' '{"query":[]}' '{"query":null}' '{"query":{"":"v"}}' '{"query":{"a":null}}' '{"query":{"a":{"b":"c"}}}' '{"query":{"a":[]}}' '{"query":{"a":[null]}}' '{"query":{"a":[{"b":1}]}}' '{"query":{"a":[[1]]}}' '{"query":{"a":1e2}}' '{"query":{"a":1.5}}' '{"query":{"a":[1e2]}}'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson e "$qextra" '{url:$u} + $e')")
        rc=$(drun "$w")
        check "H5 query shape $qextra exits 1" "1" "$rc"
        contains "H5 query shape $qextra names with.query" "with.query" "$(cat "$w/stderr")"
        check "H5 query shape $qextra makes no request" "0" "$(shim_calls "$w")"
    done
    w=$(mkws "$(jq -cn --arg u "$url/x#frag" '{url:$u, query:{a:"1"}}')")
    rc=$(drun "$w")
    check "H5 query with url fragment exits 1" "1" "$rc"
    contains "H5 query with url fragment names with.query" "with.query" "$(cat "$w/stderr")"
    check "H5 query with url fragment makes no request" "0" "$(shim_calls "$w")"
    expected_query='a=x%20y%2Fz%3Fq%26r%3Df%23g%25h%2B%C3%A9&n=-5&b=true&l=1&l=2&k%20e=v&order=last'
    expected_url="$url/enc?$expected_query"
    w=$(mkws "$(jq -cn --arg u "$url/enc" '{url:$u, query:{a:"x y/z?q&r=f#g%h+é", n:-5, b:true, l:["1","2"], "k e":"v", order:"last"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w")
    check "H5 encoded query request exits 0" "0" "$rc"
    check "H5 shim records the encoded query URL" "$expected_url" "$(shim_urls "$w")"
    check "H5 server receives the exact RawQuery" "yes" \
        "$(grep -qF "GET /enc?$expected_query HTTP/1.1" "$w/output/http-requests.log" 2>/dev/null && echo yes || echo no)"
    check "H5 start line shows only the origin and /…" "http GET $url/…" "$(first_line "$w")"
    contains "H5 result line shows only the origin and /…" "$url/… -> 200" "$(cat "$w/stdout")"
    absent "H5 logs do not print the request path" "/enc" "$(cat "$w/container.log")"
    absent "H5 logs do not print the encoded query" "$expected_query" "$(cat "$w/container.log")"
    w=$(mkws "$(jq -cn --arg u "$url/p?old=1" '{url:$u, query:{b:"2"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w")
    check "H5 existing ? request exits 0" "0" "$rc"
    check "H5 existing ? appends with &" "$url/p?old=1&b=2" "$(shim_urls "$w")"

    section "H6 ca_file paths, trust flags and /var/empty"
    for val in 'null' 'false' '5' '[]'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, ca_file:$v}')")
        rc=$(drun "$w")
        check "H6 ca_file type $val exits 1" "1" "$rc"
        contains "H6 ca_file type $val names with.ca_file" "with.ca_file" "$(cat "$w/stderr")"
        check "H6 ca_file type $val makes no request" "0" "$(shim_calls "$w")"
    done
    for spec in '../x' '/etc/passwd' '/tmp/foo' 'missing.pem' 'sub/../ca.pem'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --arg c "$spec" '{url:$u, ca_file:$c}')")
        rc=$(drun "$w")
        check "H6 ca_file path '$spec' exits 1" "1" "$rc"
        check "H6 ca_file path '$spec' makes no request" "0" "$(shim_calls "$w")"
    done
    w=$(mkws "$(jq -cn --arg u "$url/ca" '{url:$u, ca_file:"ca.pem"}')")
    put "$w" input/ca.pem $'-----BEGIN CERTIFICATE-----\n'
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w" -e CURL_CA_BUNDLE=/nonexistent -e SSL_CERT_FILE=/nonexistent -e SSL_CERT_DIR=/nonexistent)
    check "H6 valid ca_file request exits 0" "0" "$rc"
    check "H6 argv carries --cacert F" "yes" "$(shim_has_pair "$w" "--cacert" "/orkstack/input/ca.pem" && echo yes || echo no)"
    check "H6 argv carries --capath /var/empty" "yes" "$(shim_has_pair "$w" "--capath" "/var/empty" && echo yes || echo no)"
    w2=$(mkws '{"url":"http://example.test/"}')
    rc=$(drun "$w2" --entrypoint sh -- -c 'ls -A /var/empty')
    check "H6 /var/empty is empty" "0:" "$rc:$(cat "$w2/stdout")"

    section "H7 argv hardening, -K/x refusals, curlrc and glob-shaped URLs/Locations"
    for spec in '-K/x' '--config=/x' 'file:///x'; do
        w=$(mkws "$(jq -cn --arg u "$spec" '{url:$u}')")
        rc=$(drun "$w")
        check "H7 url '$spec' exits 1" "1" "$rc"
        contains "H7 url '$spec' names with.url" "with.url" "$(cat "$w/stderr")"
        check "H7 url '$spec' makes no curl call" "0" "$(shim_calls "$w")"
    done
    w=$(mkws "$(jq -cn --arg u "$url/ok" '{url:$u}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w")
    check "H7 valid request exits 0" "0" "$rc"
    check "H7 curl argv starts --disable" "--disable" "$(shim_first_arg "$w")"
    check "H7 argv carries --proto =http,https" "yes" "$(shim_has_pair "$w" "--proto" "=http,https" && echo yes || echo no)"
    check "H7 argv carries --url URL" "yes" "$(shim_has_pair "$w" "--url" "$url/ok" && echo yes || echo no)"
    check "H7 every call carries --globoff" "yes" "$(shim_all_calls_have_flag "$w" "--globoff" && echo yes || echo no)"
    w=$(mkws "$(jq -cn --arg u "$url/curlrc" '{url:$u}')")
    put "$w" input/curlhome/.curlrc $'insecure\nfail\n'
    http_respond "$w" "HTTP/1.1 503 Service Unavailable" "" 'no'
    rc=$(http_run_server "$w" -e CURL_HOME=/orkstack/input/curlhome)
    check "H7 CURL_HOME curlrc insecure/fail has no effect" "0:503" "$rc:$(values "$w" '.status')"
    w=$(mkws "$(jq -cn --arg u "$url/n[1-3]{a,b}" '{url:$u}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w")
    check "H7 glob-shaped url exits 0" "0" "$rc"
    check "H7 glob-shaped url makes exactly one request" "1" "$(http_requests "$w")"
    w=$(mkws "$(jq -cn --arg u "$url/start" '{url:$u, follow_redirects:true}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w" -e "HTTP_FIXTURE_REDIRECT_FROM=/start" -e 'HTTP_FIXTURE_REDIRECT_TO=/n[1-3]{a,b}')
    check "H7 glob-shaped Location exits 0" "0" "$rc"
    check "H7 glob-shaped Location makes exactly two requests" "2" "$(http_requests "$w")"

    section "H8 header shapes, values with CR/LF, bad names and Location shell characters"
    for bjson in '"x"' '["a"]' 'null'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$bjson" '{url:$u, headers:$v}')")
        rc=$(drun "$w")
        check "H8 headers $bjson exits 1" "1" "$rc"
        contains "H8 headers $bjson names with.headers" "with.headers" "$(cat "$w/stderr")"
        check "H8 headers $bjson makes no request" "0" "$(shim_calls "$w")"
    done
    for hname in 'Bad Name' 'X:Y' 'X(1)' ''; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --arg h "$hname" '{url:$u, headers:{($h):"v"}}')")
        rc=$(drun "$w")
        check "H8 bad header name '$hname' exits 1" "1" "$rc"
        contains "H8 bad header name '$hname' names with.headers" "with.headers" "$(cat "$w/stderr")"
        check "H8 bad header name '$hname' makes no request" "0" "$(shim_calls "$w")"
    done
    for key in headers secret_headers; do
        if [[ "$key" == headers ]]; then
            cfg=$(jq -cn --arg u "$url/x" --arg h $'X-Test\n' '{url:$u, headers:{($h):"v"}}')
        else
            cfg=$(jq -cn --arg u "$url/x" --arg h $'X-Test\n' '{url:$u, secret_headers:{($h):"tok"}}')
        fi
        w=$(mkws "$cfg" "$tok_filter")
        put "$w" input/secrets/tok 'secret-token'
        rc=$(drun "$w")
        check "H8 trailing-LF header name in $key exits 1" "1" "$rc"
        contains "H8 trailing-LF header name in $key names with.$key" "with.$key" "$(cat "$w/stderr")"
        check "H8 trailing-LF header name in $key makes no request" "0" "$(shim_calls "$w")"
    done
    for val in '"line1\nline2"' '"a\rb"' '"\u0000"'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, headers:{"X-Test":$v}}')")
        rc=$(drun "$w")
        check "H8 CR/LF/NUL header value $val exits 1" "1" "$rc"
        contains "H8 CR/LF/NUL header value $val names with.headers" "with.headers" "$(cat "$w/stderr")"
        check "H8 CR/LF/NUL header value $val makes no request" "0" "$(shim_calls "$w")"
    done
    for loc in \
        "http://127.0.0.1:$HTTP_PORT/\$(touch\${IFS}/orkstack/output/pwned)" \
        "http://127.0.0.1:$HTTP_PORT/\`touch\${IFS}/orkstack/output/pwned\`" \
        "http://127.0.0.1:$HTTP_PORT/;touch\${IFS}/orkstack/output/pwned"; do
        w=$(mkws "$(jq -cn --arg u "$url/start" '{url:$u, follow_redirects:true, headers:{"X-Test":"1"}}')")
        http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
        rc=$(http_run_server "$w" -e "HTTP_FIXTURE_REDIRECT_FROM=/start" -e "HTTP_FIXTURE_REDIRECT_TO=$loc")
        check "H8 Location '$loc' exits 0" "0" "$rc"
        check "H8 Location '$loc' stays a URL and is requested once" "2" "$(http_requests "$w")"
        check "H8 Location '$loc' makes two loop curl calls" "2" "$(shim_calls "$w")"
        check "H8 Location '$loc' keeps --url and --globoff on every call" "yes" \
            "$(shim_all_calls_have_flag "$w" "--globoff" && shim_all_calls_have_flag "$w" "--url" && echo yes || echo no)"
        check "H8 Location '$loc' executes no shell command" "absent" "$([[ -e "$w/output/pwned" ]] && echo present || echo absent)"
        absent "H8 Location '$loc' path absent from logs" "pwned" "$(cat "$w/container.log")"
    done

    section "H9 unparseable url, unparseable Location and string-typed headers leave no canary in logs"
    canary='H9URLCANARY'
    w=$(mkws "$(jq -cn --arg u "http://[${canary}" '{url:$u, follow_redirects:true, op:"post"}')")
    rc=$(drun "$w")
    check "H9 unparseable loop url exits 1" "1" "$rc"
    contains "H9 unparseable loop url names with.url" "with.url" "$(cat "$w/stderr")"
    contains "H9 unparseable loop url prints the fixed marker" "<unparseable url>" "$(cat "$w/container.log")"
    absent "H9 unparseable loop url canary absent from logs" "$canary" "$(cat "$w/container.log")"
    canary='H9URLCANARY2'
    w=$(mkws "$(jq -cn --arg u "http://[${canary}" '{url:$u}')")
    rc=$(drun "$w")
    check "H9 unparseable curl url exits 1" "1" "$rc"
    contains "H9 unparseable curl url prints the fixed marker" "<unparseable url>" "$(cat "$w/container.log")"
    absent "H9 unparseable curl url canary absent from logs" "$canary" "$(cat "$w/container.log")"
    canary='H9LOCATIONCANARY'
    w=$(mkws "$(jq -cn --arg u "$url/start" '{url:$u, follow_redirects:true, headers:{"X-Test":"1"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w" -e "HTTP_FIXTURE_REDIRECT_FROM=/start" -e "HTTP_FIXTURE_REDIRECT_TO=http://[${canary}")
    check "H9 unparseable Location exits 1" "1" "$rc"
    contains "H9 unparseable Location log shows the origin and /…" "$url/…" "$(cat "$w/container.log")"
    absent "H9 unparseable Location start path absent from logs" "/start" "$(cat "$w/container.log")"
    absent "H9 unparseable Location canary absent from logs" "$canary" "$(cat "$w/container.log")"
    canary='H9HEADERSCANARY'
    w=$(mkws "$(jq -cn --arg u "$url/x" --arg v "$canary" '{url:$u, headers:$v}')")
    rc=$(drun "$w")
    check "H9 string-typed headers exits 1" "1" "$rc"
    contains "H9 string-typed headers names with.headers" "with.headers" "$(cat "$w/stderr")"
    absent "H9 string-typed headers canary absent from logs" "$canary" "$(cat "$w/container.log")"

    section "H10 capture_body_as, JSON detection and response headers"
    for val in '5' 'true' 'null' '""' '"."' '".."' '"../x"' '"a/b"'; do
        w=$(mkws "$(jq -cn --arg u "$url/x" --argjson v "$val" '{url:$u, capture_body_as:$v}')")
        rc=$(drun "$w")
        check "H10 capture_body_as $val exits 1" "1" "$rc"
        contains "H10 capture_body_as $val names with.capture_body_as" "with.capture_body_as" "$(cat "$w/stderr")"
        check "H10 capture_body_as $val makes no request" "0" "$(shim_calls "$w")"
    done
    longname=$(printf 'a%.0s' $(seq 121))
    w=$(mkws "$(jq -cn --arg u "$url/x" --arg v "$longname" '{url:$u, capture_body_as:$v}')")
    rc=$(drun "$w")
    check "H10 capture_body_as 121-byte name exits 1" "1" "$rc"
    contains "H10 121-byte capture name names with.capture_body_as" "with.capture_body_as" "$(cat "$w/stderr")"
    w=$(mkws "$(jq -cn --arg u "$url/x" '{url:$u, op:"head", capture_body_as:"out"}')")
    rc=$(drun "$w")
    check "H10 capture_body_as with op head exits 1" "1" "$rc"
    contains "H10 capture_body_as with op head names head" "op: head" "$(cat "$w/stderr")"
    check "H10 capture_body_as with op head makes no request" "0" "$(shim_calls "$w")"

    for spec in false null 0 object ndjson; do
        case "$spec" in
            false) bjson='false' ;;
            null) bjson='null' ;;
            0) bjson='0' ;;
            object) bjson='{"a":1}' ;;
            ndjson) bjson=$'{"a":1}\n{"b":2}\n' ;;
        esac
        w=$(mkws "$(jq -cn --arg u "$url/j" '{url:$u}')")
        http_respond "$w" "HTTP/1.1 200 OK" "" "$bjson"
        rc=$(http_run_server "$w")
        check "H10 JSON body '$spec' exits 0" "0" "$rc"
        case "$spec" in
            false) check "H10 false body is json false" "true" "$(values "$w" 'has("json") and (.json == false)')" ;;
            null) check "H10 null body is json null" "true" "$(values "$w" 'has("json") and (.json == null)')" ;;
            0) check "H10 0 body is json 0" "true" "$(values "$w" 'has("json") and (.json == 0)')" ;;
            object) check "H10 object body is parsed json" "true" "$(values "$w" '.json.a == 1')" ;;
            ndjson) check "H10 NDJSON body has no json" "false" "$(values "$w" 'has("json")')" ;;
        esac
    done

    w=$(mkws "$(jq -cn --arg u "$url/cap" '{url:$u, capture_body_as:"out.json"}')")
    http_respond "$w" "HTTP/1.1 200 OK" $'X-Test: value\r\nSet-Cookie: a=b\r\nContent-Type: text/plain\r\n' '{"a":1}'
    rc=$(http_run_server "$w")
    check "H10 capture_body_as exit 0" "0" "$rc"
    check "H10 capture_body_as values keys" '["duration_ms","size_bytes","status"]' "$(values "$w" 'keys')"
    check "H10 capture_body_as status 200" "200" "$(values "$w" '.status')"
    check "H10 capture_body_as artifacts" "out.json out.json.headers" "$(artifacts "$w")"
    check "H10 capture_body_as body bytes" '{"a":1}' "$(cat "$w/output/artifacts/out.json" 2>/dev/null)"
    check "H10 capture_body_as headers artifact" $'X-Test: value\nSet-Cookie: a=b\nContent-Type: text/plain' \
        "$(cat "$w/output/artifacts/out.json.headers" 2>/dev/null)"
    check "H10 capture_body_as body artifact mode 0644" "644" "$(stat -c %a "$w/output/artifacts/out.json" 2>/dev/null)"

    w=$(mkws "$(jq -cn --arg u "$url/hdr" '{url:$u}')")
    {
        printf 'HTTP/1.1 103 Early Hints\r\nX-Interim: no\r\n\r\n'
        printf 'HTTP/1.1 200 OK: reason\r\nX-Final: yes\r\nSet-Cookie: a=b\r\nSET-COOKIE: c=d\r\nset-cookie2: e=f\r\nX-Empty:\r\nX-NoSpace:value\r\nX-Repeat: 1\r\nX-Repeat: 2\r\n\r\nbody'
    } > "$w/input/fixture-response"
    rc=$(http_run_server "$w")
    check "H10 final header block parsing exit 0" "0" "$rc"
    check "H10 final headers only, Set-Cookie dropped, repeats last, no-space and empty kept" \
        '["X-Empty","X-Final","X-NoSpace","X-Repeat"]' "$(values "$w" '.headers | keys')"
    check "H10 header values" "true" "$(values "$w" '.headers["X-Final"] == "yes" and .headers["X-Empty"] == "" and .headers["X-NoSpace"] == "value" and .headers["X-Repeat"] == "2" and .headers["X-Interim"] == null')"
    w=$(mkws "$(jq -cn --arg u "$url/trailer" '{url:$u}')")
    {
        printf 'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-Trailer\r\n\r\n5\r\nhello\r\n0\r\nX-Trailer: nope\r\n\r\n'
    } > "$w/input/fixture-response"
    rc=$(http_run_server "$w")
    check "H10 chunked trailer exit 0" "0" "$rc"
    check "H10 trailer is not in headers" "true" "$(values "$w" '.headers["X-Trailer"] == null and .size_bytes == 5')"

    section "H11 unwritable artifact and SIGTERM during a redirect chain"
    w=$(mkws "$(jq -cn --arg u "$url/cap" '{url:$u, capture_body_as:"out.json"}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    touch "$w/.artifacts-readonly"
    rc=$(http_run_server "$w")
    check "H11 unwritable artifact exits 1" "1" "$rc"
    check "H11 unwritable artifact writes no values.json" "absent" "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
    check "H11 unwritable artifact writes no artifact" "" "$(artifacts "$w")"
    w=$(mkws "$(jq -cn --arg u "$url/start" '{url:$u, follow_redirects:true, headers:{"X-Test":"1"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    cid=$(run_detached "$w" -e "HTTP_FIXTURE_PORT=$HTTP_PORT" \
        -e "HTTP_FIXTURE_REDIRECT_FROM=/start" \
        -e "HTTP_FIXTURE_REDIRECT_TO=http://127.0.0.1:$HTTP_PORT/hang" \
        -e "HTTP_FIXTURE_HANG_PATH=/hang" \
        --entrypoint /usr/local/bin/http-fixture-supervisor)
    if [[ -z "$cid" ]]; then
        fail "H11 SIGTERM container started"
    else
        deadline=$((SECONDS + DEADLINE))
        while (( SECONDS < deadline )); do
            if [[ "$(http_requests "$w")" -ge 2 ]]; then break; fi
            usleep 10000 2>/dev/null || sleep 0.01
        done
        if ! await_process "$cid" "curl"; then
            fail "H11 SIGTERM: second hop's curl started within ${DEADLINE}s"
            docker rm -f "$cid" >/dev/null 2>&1
        else
            started=$SECONDS
            cancel_like_the_orker "$cid"
            elapsed=$((SECONDS - started))
            status=$(docker inspect -f '{{.State.ExitCode}}' "$cid" 2>/dev/null)
            docker rm -f "$cid" >/dev/null 2>&1
            check "H11 SIGTERM during redirect chain exits 1" "1" "$status"
            check "H11 SIGTERM during redirect chain writes no values.json" "absent" \
                "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
            if (( elapsed < GRACE )); then
                pass "H11 SIGTERM during redirect chain honored inside the ${GRACE}s grace period (${elapsed}s)"
            else
                fail "H11 SIGTERM during redirect chain took ${elapsed}s, i.e. SIGKILLed at the grace boundary"
            fi
        fi
    fi

    section "H12 URL path, query, fragment and userinfo are redacted to the origin"
    start_cap='H12STARTCAP-4a7c'
    start_query='H12QUERYCAP-91d2'
    start_frag='H12FRAGCAP-30b8'
    start_user='H12USER-5ee1'
    start_pass='H12PASS-7730'
    local start_url="http://$start_user:$start_pass@127.0.0.1:$HTTP_PORT/$start_cap?token=$start_query#$start_frag"
    w=$(mkws "$(jq -cn --arg u "$start_url" '{op:"get", url:$u}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w")
    check "H12 start URL request exits 0" "0" "$rc"
    check "H12 start URL server received the real path and query" "yes" \
        "$(grep -qF "GET /$start_cap?token=$start_query HTTP/1.1" "$w/output/http-requests.log" 2>/dev/null && echo yes || echo no)"
    check "H12 start line shows only the origin and /…" "http GET $url/…" "$(first_line "$w")"
    check "H12 result line shows only the origin and /…" "http GET $url/… -> 200 (2 bytes)" "$(tail -n 1 "$w/stdout")"
    check "H12 start URL stderr is empty" "" "$(cat "$w/stderr")"
    for cval in "$start_cap" "$start_query" "$start_frag" "$start_user" "$start_pass"; do
        absent "H12 start URL '$cval' absent from stdout and stderr" "$cval" "$(cat "$w/container.log")"
        absent "H12 start URL '$cval' absent from values.json" "$cval" "$(cat "$w/output/values.json")"
    done
    absent "H12 start URL path absent from logs" "/$start_cap" "$(cat "$w/container.log")"

    loc_cap='H12LOCCAP-3c5b'
    loc_query='H12LOCQUERY-8f1a'
    w=$(mkws "$(jq -cn --arg u "$url/start" '{op:"get", url:$u, follow_redirects:true, headers:{"X-Loop":"1"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w" -e "HTTP_FIXTURE_REDIRECT_FROM=/start" -e "HTTP_FIXTURE_REDIRECT_TO=$url/$loc_cap?token=$loc_query")
    check "H12 same-origin redirect exits 0" "0" "$rc"
    check "H12 same-origin redirect follows the Location" "2" "$(http_requests "$w")"
    check "H12 redirect target request carried the real path and query" "yes" \
        "$(grep -qF "GET /$loc_cap?token=$loc_query HTTP/1.1" "$w/output/http-requests.log" 2>/dev/null && echo yes || echo no)"
    check "H12 hop 1 line shows only the origin and /…" "http hop 1 GET $url/…" "$(grep -m1 '^http hop 1 ' "$w/stdout")"
    check "H12 hop 2 line shows only the origin and /…" "http hop 2 GET $url/…" "$(grep -m1 '^http hop 2 ' "$w/stdout")"
    check "H12 redirect result line shows only the origin and /…" "http GET $url/… -> 200 (2 bytes)" "$(tail -n 1 "$w/stdout")"
    for cval in "$loc_cap" "$loc_query"; do
        absent "H12 redirect Location '$cval' absent from stdout and stderr" "$cval" "$(cat "$w/container.log")"
        absent "H12 redirect Location '$cval' absent from values.json" "$cval" "$(cat "$w/output/values.json")"
    done
    absent "H12 redirect Location path absent from logs" "/$loc_cap" "$(cat "$w/container.log")"

    status_cap='H12STATUSCAP-2d1e'
    w=$(mkws "$(jq -cn --arg u "$url/$status_cap" '{op:"get", url:$u, fail_on_error:true}')")
    http_respond "$w" "HTTP/1.1 503 Service Unavailable" "" 'no'
    rc=$(http_run_server "$w")
    check "H12 status failure exits 1" "1" "$rc"
    check "H12 status failure prints only the origin and /…" "activity-http: status=503 expected=2xx method=GET url=$url/…" "$(cat "$w/stderr")"
    absent "H12 status failure path absent from logs" "$status_cap" "$(cat "$w/container.log")"

    transport_cap='H12TRANSPORTCAP-6b04'
    w=$(mkws "$(jq -cn --arg u "http://127.0.0.1:1/$transport_cap?token=H12TRANSPORTQUERY" '{op:"get", url:$u, timeout_seconds:1}')")
    rc=$(drun "$w")
    check "H12 transport failure exits 1" "1" "$rc"
    contains "H12 transport failure prints the fixed prefix" "activity-http: transport failure: curl exited" "$(cat "$w/stderr")"
    contains "H12 transport failure line shows the origin and /…" "GET http://127.0.0.1:1/…" "$(cat "$w/stderr")"
    absent "H12 transport failure path absent from logs" "$transport_cap" "$(cat "$w/container.log")"
    absent "H12 transport failure query absent from logs" "H12TRANSPORTQUERY" "$(cat "$w/container.log")"

    hop_cap='H12HOPCAP-7e3f'
    w=$(mkws "$(jq -cn --arg u "$url/$hop_cap" '{op:"get", url:$u, follow_redirects:true, headers:{"X-Loop":"1"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w" -e "HTTP_FIXTURE_REDIRECT_FROM=/$hop_cap" -e "HTTP_FIXTURE_REDIRECT_TO=/$hop_cap")
    check "H12 hop limit exits 1" "1" "$rc"
    check "H12 hop limit prints only the origin and /…" "activity-http: too many redirects: hop 11 (limit is 10 hops) at $url/…" "$(cat "$w/stderr")"
    absent "H12 hop limit path absent from logs" "$hop_cap" "$(cat "$w/container.log")"

    refusal_cap='H12REFUSALCAP-9a11'
    w=$(mkws "$(jq -cn --arg u "$url/start" '{op:"get", url:$u, follow_redirects:true, headers:{"X-Loop":"1"}}')")
    http_respond "$w" "HTTP/1.1 200 OK" "" 'ok'
    rc=$(http_run_server "$w" -e "HTTP_FIXTURE_REDIRECT_FROM=/start" -e "HTTP_FIXTURE_REDIRECT_TO=http://localhost:$HTTP_PORT/$refusal_cap?token=H12REFUSALQUERY")
    check "H12 cross-origin refusal exits 1" "1" "$rc"
    check "H12 cross-origin refusal prints only the target origin" "activity-http: redirect to another origin is refused: http://localhost:$HTTP_PORT" "$(cat "$w/stderr")"
    absent "H12 cross-origin refusal path absent from logs" "$refusal_cap" "$(cat "$w/container.log")"
    absent "H12 cross-origin refusal query absent from logs" "H12REFUSALQUERY" "$(cat "$w/container.log")"

    canary='H12UNPARSEABLECAP-5c77'
    w=$(mkws "$(jq -cn --arg u "http://[$canary" '{op:"get", url:$u}')")
    rc=$(drun "$w")
    check "H12 unparseable url exits 1" "1" "$rc"
    contains "H12 unparseable url prints the fixed marker" "<unparseable url>" "$(cat "$w/container.log")"
    absent "H12 unparseable url canary absent from logs" "$canary" "$(cat "$w/container.log")"

    section "H13 response spool is bounded by task.json limits.artifactMaxBytes during transfer"
    h13_limit=4096
    h13_filter=".limits.artifactMaxBytes = $h13_limit"

    w=$(mkws "$(jq -cn --arg u "$url/h13-ok" '{url:$u, capture_body_as:"body.bin"}')" "$h13_filter")
    http_respond "$w" "HTTP/1.1 200 OK" $'Content-Type: application/json\r\n' '{"ok":true}'
    rc=$(http_run_server "$w")
    check "H13 normal response under the limit exits 0" "0" "$rc"
    check "H13 normal response reports its size" "11" "$(values "$w" '.size_bytes')"
    check "H13 normal response writes its artifact" '{"ok":true}' "$(cat "$w/output/artifacts/body.bin" 2>/dev/null)"
    check "H13 normal response values keys" '["duration_ms","size_bytes","status"]' "$(values "$w" 'keys')"

    w=$(mkws "$(jq -cn --arg u "$url/h13-exact" '{url:$u}')" "$h13_filter")
    { printf 'HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n'; head -c 4096 /dev/zero | tr '\000' 'E'; } > "$w/input/fixture-response"
    rc=$(http_run_server "$w")
    check "H13 response exactly at the limit exits 0" "0" "$rc"
    check "H13 response exactly at the limit reports 4096 bytes" "4096" "$(values "$w" '.size_bytes')"

    w=$(mkws "$(jq -cn --arg u "$url/h13-declared" '{url:$u, capture_body_as:"body.bin"}')" "$h13_filter")
    { printf 'HTTP/1.1 200 OK\r\nContent-Length: 4097\r\n\r\n'; head -c 4097 /dev/zero | tr '\000' 'D'; } > "$w/input/fixture-response"
    rc=$(http_run_server "$w")
    check "H13 declared Content-Length over the limit exits 1" "1" "$rc"
    contains "H13 declared Content-Length failure names the limit" \
        "activity-http: response body exceeds 4096 bytes (limits.artifactMaxBytes) as declared by Content-Length" "$(cat "$w/stderr")"
    contains "H13 declared Content-Length failure shows the origin and /…" "method=GET url=$url/…" "$(cat "$w/stderr")"
    check "H13 declared Content-Length over the limit writes no values.json" "absent" \
        "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
    check "H13 declared Content-Length over the limit writes no artifacts" "" "$(artifacts "$w")"

    h13_canary='H13STREAMCANARY-6a2f'
    h13_query='H13STREAMQUERY-91c7'
    w=$(mkws "$(jq -cn --arg u "$url/$h13_canary?token=$h13_query" '{url:$u}')" "$h13_filter")
    cid=$(run_detached "$w" -e "HTTP_FIXTURE_PORT=$HTTP_PORT" \
        -e "HTTP_FIXTURE_STREAM_CHUNKS=64" \
        -e "HTTP_FIXTURE_STREAM_CHUNK_BYTES=2048" \
        -e "HTTP_FIXTURE_STREAM_DELAY_US=20000" \
        -e "HTTP_FIXTURE_STREAM_LOG=/orkstack/output/http-stream.log" \
        --entrypoint /usr/local/bin/http-fixture-supervisor)
    if [[ -z "$cid" ]]; then
        fail "H13 chunked stream container started"
    else
        max_spool=0
        deadline=$((SECONDS + DEADLINE))
        while (( SECONDS < deadline )); do
            for f in "$w"/tmp/*; do
                [[ -f "$f" ]] || continue
                spool_size=$(stat -c %s "$f" 2>/dev/null || printf '0')
                (( spool_size > max_spool )) && max_spool=$spool_size
            done
            if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" != true ]]; then break; fi
            usleep 5000 2>/dev/null || sleep 0.01
        done
        if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" == true ]]; then
            fail "H13 chunked stream exits within the deadline"
            docker rm -f "$cid" >/dev/null 2>&1
        else
            status=$(docker inspect -f '{{.State.ExitCode}}' "$cid" 2>/dev/null)
            docker logs "$cid" > "$w/stdout" 2> "$w/stderr"
            docker rm -f "$cid" >/dev/null 2>&1
            cat "$w/stdout" "$w/stderr" > "$w/container.log"
            check "H13 chunked stream over the limit exits 1" "1" "$status"
            contains "H13 chunked stream failure names the limit" "activity-http: response body exceeds 4096 bytes (limits.artifactMaxBytes)" "$(cat "$w/stderr")"
            contains "H13 chunked stream failure shows the origin and /…" "method=GET url=$url/…" "$(cat "$w/stderr")"
            absent "H13 chunked stream path absent from logs" "$h13_canary" "$(cat "$w/container.log")"
            absent "H13 chunked stream query absent from logs" "$h13_query" "$(cat "$w/container.log")"
            check "H13 chunked stream writes no values.json" "absent" "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
            check "H13 chunked stream writes no artifacts" "" "$(artifacts "$w")"
            check "H13 response spool never exceeded the limit" "true" "$([[ "$max_spool" -le "$h13_limit" ]] && echo true || echo false)"
            h13_written=0
            [[ -f "$w/output/http-stream.log" ]] && h13_written=$(wc -l < "$w/output/http-stream.log" | tr -d ' ')
            check "H13 stream stopped before every chunk was sent" "true" "$([[ -n "$h13_written" && "$h13_written" -lt 64 ]] && echo true || echo false)"
            info "H13 max spool observed: $max_spool bytes; server chunks written: ${h13_written:-0}/64"
        fi
    fi

    section "H14 response spool read/write failures fail explicitly and publish nothing"
    h14_limit=4096
    h14_filter=".limits.artifactMaxBytes = $h14_limit"

    h14_canary='H14SPOOLCANARY-5b1e'
    h14_query='H14SPOOLQUERY-93d0'
    w=$(mkws "$(jq -cn --arg u "$url/$h14_canary?token=$h14_query" '{url:$u, capture_body_as:"body.bin"}')" "$h14_filter")
    http_respond "$w" "HTTP/1.1 200 OK" $'Content-Type: application/json\r\n' '{"ok":true}'
    rc=$(http_run_server "$w" -e HTTP_FIXTURE_DD_FAIL=1)
    check "H14 limiter spool-write failure exits 1" "1" "$rc"
    contains "H14 limiter failure names the response spool" \
        "activity-http: response spool failed: copying the response body into the spool failed" "$(cat "$w/stderr")"
    contains "H14 limiter failure shows the origin and /…" "method=GET url=$url/…" "$(cat "$w/stderr")"
    check "H14 limiter spool-write failure writes no values.json" "absent" \
        "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
    check "H14 limiter spool-write failure writes no artifacts" "" "$(artifacts "$w")"
    check "H14 limiter spool-write failure leaves /orkstack/tmp empty" "" "$(scratch_left "$w/tmp")"
    absent "H14 limiter failure path absent from logs" "$h14_canary" "$(cat "$w/container.log")"
    absent "H14 limiter failure query absent from logs" "$h14_query" "$(cat "$w/container.log")"

    h14_canary='H14STREAMSPOOL-2c7a'
    h14_query='H14STREAMQUERY-71e4'
    w=$(mkws "$(jq -cn --arg u "$url/$h14_canary?token=$h14_query" '{url:$u, capture_body_as:"body.bin"}')" "$h14_filter")
    cid=$(run_detached "$w" -e "HTTP_FIXTURE_PORT=$HTTP_PORT" \
        -e "HTTP_FIXTURE_STREAM_CHUNKS=64" \
        -e "HTTP_FIXTURE_STREAM_CHUNK_BYTES=2048" \
        -e "HTTP_FIXTURE_STREAM_DELAY_US=20000" \
        -e "HTTP_FIXTURE_STREAM_LOG=/orkstack/output/http-stream.log" \
        -e "HTTP_FIXTURE_DD_FAIL=early" \
        --entrypoint /usr/local/bin/http-fixture-supervisor)
    if [[ -z "$cid" ]]; then
        fail "H14 stream limiter container started"
    else
        deadline=$((SECONDS + DEADLINE))
        while (( SECONDS < deadline )); do
            if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" != true ]]; then break; fi
            usleep 5000 2>/dev/null || sleep 0.01
        done
        if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" == true ]]; then
            fail "H14 stream limiter failure terminates curl within the deadline"
            info "processes: $(docker top "$cid" 2>&1 | tr '\n' '|')"
            info "logs: $(docker logs "$cid" 2>&1 | tr '\n' '|')"
            docker rm -f "$cid" >/dev/null 2>&1
        else
            status=$(docker inspect -f '{{.State.ExitCode}}' "$cid" 2>/dev/null)
            docker logs "$cid" > "$w/stdout" 2> "$w/stderr"
            docker rm -f "$cid" >/dev/null 2>&1
            cat "$w/stdout" "$w/stderr" > "$w/container.log"
            check "H14 stream limiter failure exits 1" "1" "$status"
            contains "H14 stream limiter failure names the response spool" \
                "activity-http: response spool failed: copying the response body into the spool failed" "$(cat "$w/stderr")"
            contains "H14 stream limiter failure shows the origin and /…" "method=GET url=$url/…" "$(cat "$w/stderr")"
            check "H14 stream limiter failure writes no values.json" "absent" \
                "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
            check "H14 stream limiter failure writes no artifacts" "" "$(artifacts "$w")"
            check "H14 stream limiter failure leaves /orkstack/tmp empty" "" "$(scratch_left "$w/tmp")"
            absent "H14 stream limiter path absent from logs" "$h14_canary" "$(cat "$w/container.log")"
            absent "H14 stream limiter query absent from logs" "$h14_query" "$(cat "$w/container.log")"
            h14_written=0
            [[ -f "$w/output/http-stream.log" ]] && h14_written=$(wc -l < "$w/output/http-stream.log" | tr -d ' ')
            check "H14 stream stopped before every chunk was sent" "true" \
                "$([[ -n "$h14_written" && "$h14_written" -lt 64 ]] && echo true || echo false)"
            info "H14 stream limiter: server chunks written: ${h14_written:-0}/64"
        fi
    fi

    h14_canary='H14INSTANTSPOOL-4e6d'
    h14_query='H14INSTANTQUERY-0a8f'
    w=$(mkws "$(jq -cn --arg u "$url/$h14_canary?token=$h14_query" '{url:$u, capture_body_as:"body.bin"}')" "$h14_filter")
    http_respond "$w" "HTTP/1.1 200 OK" $'Content-Type: application/json\r\n' '{"ok":true}'
    cid=$(run_detached "$w" -e "HTTP_FIXTURE_PORT=$HTTP_PORT" \
        -e "HTTP_FIXTURE_DD_FAIL=instant" \
        --entrypoint /usr/local/bin/http-fixture-supervisor)
    if [[ -z "$cid" ]]; then
        fail "H14 instant limiter failure container started"
    else
        deadline=$((SECONDS + DEADLINE))
        while (( SECONDS < deadline )); do
            if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" != true ]]; then break; fi
            usleep 5000 2>/dev/null || sleep 0.01
        done
        if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" == true ]]; then
            fail "H14 instant limiter failure terminates curl within the deadline"
            info "processes: $(docker top "$cid" 2>&1 | tr '\n' '|')"
            docker rm -f "$cid" >/dev/null 2>&1
        else
            status=$(docker inspect -f '{{.State.ExitCode}}' "$cid" 2>/dev/null)
            docker logs "$cid" > "$w/stdout" 2> "$w/stderr"
            docker rm -f "$cid" >/dev/null 2>&1
            cat "$w/stdout" "$w/stderr" > "$w/container.log"
            check "H14 instant limiter failure exits 1" "1" "$status"
            contains "H14 instant limiter failure names the response spool" \
                "activity-http: response spool failed: copying the response body into the spool failed" "$(cat "$w/stderr")"
            contains "H14 instant limiter failure shows the origin and /…" "method=GET url=$url/…" "$(cat "$w/stderr")"
            check "H14 instant limiter failure writes no values.json" "absent" \
                "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
            check "H14 instant limiter failure writes no artifacts" "" "$(artifacts "$w")"
            check "H14 instant limiter failure leaves /orkstack/tmp empty" "" "$(scratch_left "$w/tmp")"
            absent "H14 instant limiter path absent from logs" "$h14_canary" "$(cat "$w/container.log")"
            absent "H14 instant limiter query absent from logs" "$h14_query" "$(cat "$w/container.log")"
        fi
    fi

    section "H15 response spool writer-open failure fails explicitly, reaps the limiter and publishes nothing"
    h15_limit=4096
    h15_filter=".limits.artifactMaxBytes = $h15_limit"
    h15_canary='H15WRITERCANARY-7d1f'
    h15_query='H15WRITERQUERY-42b8'
    w=$(mkws "$(jq -cn --arg u "$url/$h15_canary?token=$h15_query" '{url:$u, capture_body_as:"body.bin"}')" "$h15_filter")
    http_respond "$w" "HTTP/1.1 200 OK" $'Content-Type: application/json\r\n' '{"ok":true}'
    cid=$(run_detached "$w" \
        -e HTTP_FIXTURE_MKFIFO_READONLY=1 \
        -e HTTP_FIXTURE_LINGER_LOG=/orkstack/output/linger.log \
        --entrypoint /usr/local/bin/http-fixture-supervisor)
    if [[ -z "$cid" ]]; then
        fail "H15 writer-open failure container started"
    else
        deadline=$((SECONDS + DEADLINE))
        while (( SECONDS < deadline )); do
            if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" != true ]]; then break; fi
            usleep 5000 2>/dev/null || sleep 0.01
        done
        if [[ "$(docker inspect -f '{{.State.Running}}' "$cid" 2>/dev/null)" == true ]]; then
            fail "H15 writer-open failure completes within the deadline"
            info "processes: $(docker top "$cid" 2>&1 | tr '\n' '|')"
            docker rm -f "$cid" >/dev/null 2>&1
        else
            status=$(docker inspect -f '{{.State.ExitCode}}' "$cid" 2>/dev/null)
            docker logs "$cid" > "$w/stdout" 2> "$w/stderr"
            docker rm -f "$cid" >/dev/null 2>&1
            cat "$w/stdout" "$w/stderr" > "$w/container.log"
            check "H15 writer-open failure exits 1" "1" "$status"
            contains "H15 writer-open failure names the response spool" \
                "activity-http: response spool failed: opening the response spool for writing failed" "$(cat "$w/stderr")"
            contains "H15 writer-open failure shows the origin and /…" "method=GET url=$url/…" "$(cat "$w/stderr")"
            check "H15 writer-open failure writes no values.json" "absent" \
                "$([[ -e "$w/output/values.json" ]] && echo present || echo absent)"
            check "H15 writer-open failure writes no artifacts" "" "$(artifacts "$w")"
            check "H15 writer-open failure leaves /orkstack/tmp empty" "" "$(scratch_left "$w/tmp")"
            absent "H15 writer-open failure path absent from logs" "$h15_canary" "$(cat "$w/container.log")"
            absent "H15 writer-open failure query absent from logs" "$h15_query" "$(cat "$w/container.log")"
            check "H15 writer-open failure leaves no lingering entry.sh process" "" "$(cat "$w/output/linger.log" 2>/dev/null)"
            check "H15 writer-open failure makes no curl call" "0" "$(shim_calls "$w")"
        fi
    fi
}

"cases_$NAME"

# ---------------------------------------------------------------- the verdict --

printf '\n'
bold "── Result"
info "image:   $IMAGE"
info "passed:  $PASSED"
info "failed:  $FAILED"
info "skipped: $SKIPPED"
printf '\n'

if (( FAILED > 0 )); then
    printf '\033[31mFAIL\033[0m %s does not satisfy the activity-%s contract\n' "$IMAGE" "$NAME"
    exit 1
fi
printf '\033[32mPASS\033[0m %s satisfies the activity-%s contract\n' "$IMAGE" "$NAME"
exit 0
