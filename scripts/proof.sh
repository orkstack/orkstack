#!/usr/bin/env bash
# Produce the evidence for a change (AGENTS.md §11.2), in one of three tiers,
# with every gate's full output kept under one fresh, gitignored directory.
#
#   scripts/proof.sh [NAME]                     full proof    -> proof/NAME/
#   scripts/proof.sh --tier nightly|release [NAME]
#   ORK_PROOF_GPU_HOST=1 scripts/proof.sh --tier gpu [NAME]
#   scripts/proof.sh --part PART --plan FILE [--setup-log FILE] ...
#                                               one CI part -> proof/<id>-part-PART-aN/
#
# --base-ref REF names the ref the proof diffs against, recorded as its base_ref:
# develop (the default) or, for a picked release, its base tag (proofrun
# base-ref decides it in CI). --base-commit SHA pins the commit; the ref is
# never derived from it.
#
# A full, release or nightly proof runs its gates on one host and then writes
# one part (`local`) and merges it with `proofrun merge`, the same verdict the
# CI proof job runs over many parts. A --part invocation is one part of a CI
# proof: plan, build, fast, race, race-repeat, fuzz, integration:K, ui-e2e:K,
# activity-fixture:A or observability. See docs/PROOFS.md.
#
# The FULL proof is the merge gate (§11.3) and runs everything: lint, build,
# unit, vet-integration, this tree's activity images pushed under a tag of the
# proof's own, every test of every integration package (as separate processes,
# PROOF_JOBS at a time), the activity contract fixture on those images, the UI
# type-check, unit and Playwright suites, the race
# gate (the unit suites under the race detector, -short), and the
# observability gate.
#
# The NIGHTLY proof runs the deferred tests and spec files, and two lanes of
# its own: the race repeat (the concurrency-heavy packages' unit suites under
# the race detector, RACE_REPEAT_COUNT times) and the fuzz lane (every Fuzz
# target, sharing FUZZ_BUDGET). Both run alone, before the integration phase.
#
# The GPU-host tier runs the tests scripts/proof-gpu-tests.txt lists, on the
# GPU host, one at a time: a full proof with ORK_PROOF_GPU_HOST=1 runs them as
# its gpu gate after the integration phase, and --tier gpu (make proof-gpu)
# runs that gate alone. Without the flag a proof records them host-deferred.
# See docs/PROOFS.md, "The GPU-host tier".
#
# Exit status: 0 pass, 1 a gate failed, 2 an invalid invocation (an unknown
# option, an existing proof directory), 77 a prerequisite is absent.
# Arguments and prerequisites are checked BEFORE any output file is opened, so
# a refusal never leaves behind anything that reads like evidence.
#
# Each proof runs in its own process group with its own binaries
# (proof/NAME/bin) and its own Temporal container; scripts/proof-stop.sh
# proof/NAME stops exactly those. Nothing here kills by name or pattern.
#
# Environment:
#   PROOF_JOBS=6        integration test processes at a time (1 = one after another;
#                       measured clean at 6 on the proof host in two full
#                       proofs, docs/PROOFS.md §2.1)
#   PROOF_UI_WORKERS=2  Playwright workers: spec files at a time (the browser
#                       runs in a network namespace of its own, and every
#                       file owns its ports, bucket and namespace)
#   PROOF_GATES=a,b     run only these gates — debugging only, never merge-eligible
#   PROOF_TEMPORAL=own  `shared` uses make infra-up's Temporal — debugging only,
#                       never merge-eligible
#   FUZZ_BUDGET=130m    the nightly fuzz lane's whole time, shared equally by its
#                       Fuzz targets: a whole number of s, m or h (the CI fuzz
#                       step is limited to 145m, docs/PROOFS.md §2.3)
#   PROOF_FAIL_FAST=1   stop at the first failing gate: the fast gates run first,
#                       one after another, and a failure in any gate stops the
#                       gates still running and starts no other. 0 runs every
#                       gate to its end, as before; it changes no eligibility rule
#   ORK_TEST_IMAGE_TAG  set from outside: resolve those activity images instead
#                       of pushing this tree's — never merge-eligible
#   ORK_PROOF_GPU_HOST=1  this host is the GPU host (scripts/gpu-host-setup.sh):
#                       run the GPU-host tests; a missing GPU device, spec, lock
#                       directory or lock group exits 77
#
# proof/ is gitignored on purpose: the evidence is regenerated per change and
# quoted in the commit or pull request; what the repository keeps is the
# reproduction — the tests, specs and this script.
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO="$PWD"
SELF="$REPO/scripts/proof.sh"

# ---- its own session and process group ------------------------------------------
# A proof and everything it starts share one process group that holds nothing
# else — not the shell that started it, not the other commands of a pipeline
# it is part of — so stopping it stops exactly its own processes. The script
# re-runs itself in a new session and forwards INT, TERM and HUP to that
# group; asynchronous children of a non-interactive shell ignore SIGINT, so
# the forward is always a TERM.
if [ "${PROOF_SESSION:-}" != 1 ] || [ "$(ps -o sid= -p $$ | tr -d ' ')" != "$$" ]; then
	PROOF_SESSION=1 setsid "$SELF" "$@" &
	child=$!
	trap 'kill -TERM -- -"$child" 2>/dev/null || kill -TERM "$child" 2>/dev/null' INT TERM HUP
	while :; do
		wait "$child"
		status=$?
		kill -0 "$child" 2>/dev/null || break
	done
	exit "$status"
fi

say() { printf '%s\n' "$*"; }
invalid() {
	say "proof: $*" >&2
	exit 2
}
usage() { sed -n '2,71p' "$SELF" | sed 's/^# \{0,1\}//'; }

# ---- arguments (exit 2) -------------------------------------------------------
TIER=full
BASE=develop
NAME=""
PART=""
PLAN=""
UI_PLAN=""
LAYOUTS=""
PROOF_ID=""
ATTEMPT=1
BASE_COMMIT=""
MERGE_BASE=""
SHARDS=""
UI_SHARDS=""
SETUP_LOG=""
BASE_COMMIT_GIVEN=""
while [ $# -gt 0 ]; do
	case "$1" in
	--tier) [ $# -ge 2 ] || invalid "--tier needs a value"; TIER="$2"; shift 2 ;;
	--tier=*) TIER="${1#*=}"; shift ;;
	--part) [ $# -ge 2 ] || invalid "--part needs a name"; PART="$2"; shift 2 ;;
	--part=*) PART="${1#*=}"; shift ;;
	--plan) [ $# -ge 2 ] || invalid "--plan needs a file"; PLAN="$2"; shift 2 ;;
	--plan=*) PLAN="${1#*=}"; shift ;;
	--ui-plan) [ $# -ge 2 ] || invalid "--ui-plan needs a file"; UI_PLAN="$2"; shift 2 ;;
	--ui-plan=*) UI_PLAN="${1#*=}"; shift ;;
	--layouts) [ $# -ge 2 ] || invalid "--layouts needs a directory"; LAYOUTS="$2"; shift 2 ;;
	--layouts=*) LAYOUTS="${1#*=}"; shift ;;
	--proof-id) [ $# -ge 2 ] || invalid "--proof-id needs a value"; PROOF_ID="$2"; shift 2 ;;
	--proof-id=*) PROOF_ID="${1#*=}"; shift ;;
	--attempt) [ $# -ge 2 ] || invalid "--attempt needs a number"; ATTEMPT="$2"; shift 2 ;;
	--attempt=*) ATTEMPT="${1#*=}"; shift ;;
	--base-ref) [ $# -ge 2 ] || invalid "--base-ref needs a ref"; BASE="$2"; shift 2 ;;
	--base-ref=*) BASE="${1#*=}"; shift ;;
	--base-commit) [ $# -ge 2 ] || invalid "--base-commit needs a sha"; BASE_COMMIT="$2"; BASE_COMMIT_GIVEN=1; shift 2 ;;
	--base-commit=*) BASE_COMMIT="${1#*=}"; BASE_COMMIT_GIVEN=1; shift ;;
	--shards) [ $# -ge 2 ] || invalid "--shards needs a number"; SHARDS="$2"; shift 2 ;;
	--shards=*) SHARDS="${1#*=}"; shift ;;
	--ui-shards) [ $# -ge 2 ] || invalid "--ui-shards needs a number"; UI_SHARDS="$2"; shift 2 ;;
	--ui-shards=*) UI_SHARDS="${1#*=}"; shift ;;
	--setup-log) [ $# -ge 2 ] || invalid "--setup-log needs a file"; SETUP_LOG="$2"; shift 2 ;;
	--setup-log=*) SETUP_LOG="${1#*=}"; shift ;;
	-h | --help) usage; exit 0 ;;
	-*) invalid "unknown option $1 (see --help)" ;;
	*)
		[ -z "$NAME" ] || invalid "one proof name only: $NAME, then $1"
		NAME="$1"
		shift
		;;
	esac
done
case "$TIER" in
full | nightly | release | gpu) ;;
*) invalid "--tier must be full, nightly, release or gpu, not '$TIER'" ;;
esac
GPU_HOST="${ORK_PROOF_GPU_HOST:-}"
case "$GPU_HOST" in "" | 1) ;; *) invalid "ORK_PROOF_GPU_HOST must be 1 or unset, not '$GPU_HOST'" ;; esac
if [ "$TIER" = gpu ] && [ "$GPU_HOST" != 1 ]; then
	invalid "--tier gpu runs on the GPU host: set ORK_PROOF_GPU_HOST=1 (make proof-gpu does)"
fi
if [ "$TIER" = gpu ] && [ -n "$PART" ]; then
	invalid "--tier gpu is a local proof of the GPU host; no CI part runs it"
fi
# The runner's setup log (.github/actions/proof-fetch): every fetch attempt
# made before a CI part, copied into the part's directory so its part.json and
# the merged proof carry it. A local proof fetches nothing before itself.
if [ -n "$SETUP_LOG" ] && [ -z "$PART" ]; then
	invalid "--setup-log is a CI part's record of its runner's setup; a local proof has none"
fi
# A full proof diffs against develop, the branch a candidate fast-forwards: the
# gate lists are anchored to it (AGENTS.md §11.2). The base ref is recorded as
# given, never derived from a commit, so a full proof based elsewhere is
# ineligible.
[ -n "$BASE" ] || invalid "--base-ref names no ref"
for tool in git go; do
	if ! command -v "$tool" >/dev/null 2>&1; then
		say "proof: prerequisites absent, nothing measured, nothing written:
  - $tool on PATH"
		exit 77
	fi
done
if [ -n "$PART" ] && [ "$PART" != plan ]; then
	# Only the plan part reads history. Every other part takes the base and
	# merge base the plan recorded; on a shallow CI checkout neither commit
	# exists locally, and checking them would refuse a correct part.
	[ -n "$BASE_COMMIT" ] || invalid "--part $PART needs --base-commit (the plan's base_commit)"
else
	if [ -n "$BASE_COMMIT" ]; then
		git rev-parse --verify --quiet "$BASE_COMMIT^{commit}" >/dev/null || invalid "--base-commit $BASE_COMMIT is not a commit"
		BASE_COMMIT="$(git rev-parse "$BASE_COMMIT^{commit}")"
		git merge-base --is-ancestor "$BASE_COMMIT" HEAD || invalid "--base-commit $BASE_COMMIT is not an ancestor of HEAD: the proof must test a tree that lands"
	else
		git rev-parse --verify --quiet "$BASE^{commit}" >/dev/null || invalid "--base-ref $BASE is not a commit"
		BASE_COMMIT="$(git rev-parse "$BASE^{commit}")"
	fi
	if [ -z "$MERGE_BASE" ]; then
		MERGE_BASE="$(git merge-base "$BASE_COMMIT" HEAD)" || invalid "no merge base between $BASE_COMMIT and HEAD"
	fi
fi

if [ -z "$NAME" ]; then
	NAME="$(git branch --show-current 2>/dev/null | tr '/' '-')"
	NAME="${NAME:-detached}-$(date -u +%Y%m%dT%H%M%SZ)"
fi
[[ "$NAME" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || invalid "proof name '$NAME' must be letters, digits, '.', '_' or '-'"
if [ -n "$PART" ]; then
	PART_SLUG="${PART//:/-}"
	DIR="$REPO/proof/$NAME-part-$PART_SLUG-a$ATTEMPT"
else
	DIR="$REPO/proof/$NAME"
fi
[ -e "$DIR" ] && invalid "proof/$(basename "$DIR") already exists: a proof never reuses a directory, so yesterday's output can never be mistaken for today's"

PROOF_JOBS="${PROOF_JOBS:-6}"
PROOF_UI_WORKERS="${PROOF_UI_WORKERS:-2}"
PROOF_TEMPORAL="${PROOF_TEMPORAL:-own}"
PROOF_FAIL_FAST="${PROOF_FAIL_FAST:-1}"
[[ "$PROOF_JOBS" =~ ^[1-9][0-9]*$ ]] || invalid "PROOF_JOBS must be a positive integer"
[[ "$PROOF_UI_WORKERS" =~ ^[1-9][0-9]*$ ]] || invalid "PROOF_UI_WORKERS must be a positive integer"
case "$PROOF_TEMPORAL" in own | shared) ;; *) invalid "PROOF_TEMPORAL must be own or shared" ;; esac
case "$PROOF_FAIL_FAST" in 0 | 1) ;; *) invalid "PROOF_FAIL_FAST must be 1 (the default) or 0" ;; esac
FUZZ_BUDGET="${FUZZ_BUDGET:-130m}"
[[ "$FUZZ_BUDGET" =~ ^[1-9][0-9]*[smh]$ ]] || invalid "FUZZ_BUDGET must be a whole number of s, m or h, not '$FUZZ_BUDGET'"
REGISTRY="${ORK_LOCAL_REGISTRY:-localhost:5001}"
if [ -z "$PROOF_ID" ]; then
	PROOF_ID="pr-$(printf '%s' "$DIR" | sha256sum | cut -c1-12)"
fi
SHARDS="${SHARDS:-1}"
UI_SHARDS="${UI_SHARDS:-1}"
[[ "$SHARDS" =~ ^[1-9][0-9]*$ ]] || invalid "--shards must be a positive integer"
[[ "$UI_SHARDS" =~ ^[1-9][0-9]*$ ]] || invalid "--ui-shards must be a positive integer"
[[ "$ATTEMPT" =~ ^[1-9][0-9]*$ ]] || invalid "--attempt must be a positive integer"
IMAGE_TAG_OWN=1
if [ -n "${ORK_TEST_IMAGE_TAG:-}" ]; then
	IMAGE_TAG="$ORK_TEST_IMAGE_TAG"
	IMAGE_TAG_OWN=""
else
	IMAGE_TAG="$PROOF_ID"
fi

# The binaries every stack gate runs, in a local proof and in a CI part
# (scripts/proof-part.sh), linked by one `go build`: an -o that ends in a
# slash writes each main package's executable into that directory, named
# after its last path element (`go help build`), so the nine links share one
# build graph instead of nine.
STACK_BINARIES=(./cmd/ork ./cmd/orker ./cmd/orkctl ./test/tools/cosign-sign ./test/tools/deaf-poller ./test/tools/bucket-ensure ./test/tools/reclaim-run ./test/tools/generations ./test/tools/archive-legacy-run ./test/tools/archive-sized-run)

# The test tools that are modules of their own, each built from its own
# directory into the same bin/: test/tools/temporal-authz links
# go.temporal.io/server, whose graph the binaries above must never meet
# (TestBinaries_DoNotLinkTheTemporalServer).
NESTED_TOOLS=(./test/tools/temporal-authz)

# build_nested_tools builds NESTED_TOOLS into $1.
build_nested_tools() {
	local out="$1" tool
	for tool in "${NESTED_TOOLS[@]}"; do
		(cd "$tool" && GOWORK=off go build -o "$out/$(basename "$tool")" .) || return 1
	done
}

# The nightly race repeat (docs/PROOFS.md §2.3), local and in a CI part: the
# unit suites of the concurrency-heavy packages under the race detector,
# -short, RACE_REPEAT_COUNT times in one run, so a race that one run in several
# exposes is seen. The race gate itself runs every package once.
RACE_REPEAT_COUNT=3
RACE_REPEAT_PACKAGES=(./internal/engine/... ./internal/orker/... ./internal/api/... ./pkg/...)

# race_toolchain: the race detector links C code, so it needs cgo and a C
# compiler (go help build, -race). A gate that needs it refuses to start
# without, rather than failing in its first compile.
race_toolchain() {
	[ "$(go env CGO_ENABLED 2>/dev/null)" = 1 ] || return 1
	local cc
	cc="$(go env CC 2>/dev/null)"
	command -v "${cc%% *}" >/dev/null 2>&1
}

# proofrun runs before anything is written, so it is built first, into a
# temporary directory, and moved into the proof's bin/ later.
PR_TMP="$(mktemp -d)"
PR="$PR_TMP/proofrun"
if ! go build -o "$PR" ./test/tools/proofrun; then
	rm -rf "$PR_TMP"
	say "proof: cannot build test/tools/proofrun"
	exit 1
fi

# One part of a CI proof: its own host, its own gates, a part.json for the
# proof job's merger. It never decides a verdict (docs/PROOFS.md).
if [ -n "$PART" ]; then
	# shellcheck source=scripts/proof-part.sh
	. "$REPO/scripts/proof-part.sh"
	part_main "$PART"
	exit $?
fi

ALL_GATES="temporal binaries integration-compile lint proto build unit vet-integration images integration activity-fixture ui-check ui-unit alerts race race-repeat fuzz gpu ui-e2e observability"
declare -A RUN=()
SPEC_ARGS=()
cleanup_tmp() {
	if [ -n "$PR_TMP" ]; then rm -rf "$PR_TMP"; fi
}
trap cleanup_tmp EXIT

for g in lint proto build unit vet-integration images integration activity-fixture ui-check ui-unit alerts race ui-e2e observability; do RUN[$g]=1; done
if [ "$TIER" = nightly ]; then
	# The nightly tier runs the deferred tests and spec files and its two
	# lanes, and nothing else: the integration tests
	# scripts/proof-nightly-tests.txt names, the Playwright specs
	# scripts/proof-nightly-specs.txt names, the race repeat and the
	# fuzz lane.
	RUN=()
	RUN[integration]=1
	RUN[race-repeat]=1
	RUN[fuzz]=1
	mapfile -t SPEC_ARGS < <(grep -v '^[[:space:]]*#' scripts/proof-nightly-specs.txt 2>/dev/null |
		awk -F'\t' 'NF >= 4 && $1 != "" { gsub(/^[ \t]+|[ \t]+$/, "", $1); sub(/^ui\//, "", $1); print $1 }')
	if [ ${#SPEC_ARGS[@]} -gt 0 ]; then RUN[ui-e2e]=1; fi
fi
if [ "$TIER" = gpu ]; then
	# The GPU gate alone: the GPU-host list's tests, and the setup its stack
	# tests need (cmd/orkctl's run engines and Orkers on a Temporal of the
	# proof's own, from this tree's binaries and images), nothing else.
	RUN=()
	RUN[temporal]=1
	RUN[images]=1
	RUN[binaries]=1
fi
# On the GPU host every tier runs the GPU gate; elsewhere no proof does, and
# the merger records the list host-deferred.
if [ "$GPU_HOST" = 1 ]; then RUN[gpu]=1; fi
if [ -n "${PROOF_GATES:-}" ]; then
	# A full proof runs exactly the gates named (and the setup they need); a
	# nightly or release proof runs the named gates its tier has. Either way
	# the proof is not merge-eligible.
	for g in ${PROOF_GATES//,/ }; do
		[[ " $ALL_GATES " == *" $g "* ]] || invalid "PROOF_GATES names an unknown gate '$g' (gates: $ALL_GATES)"
	done
	if [ "$TIER" = full ]; then
		RUN=()
		for g in ${PROOF_GATES//,/ }; do RUN[$g]=1; done
	else
		for g in "${!RUN[@]}"; do
			[[ ",$PROOF_GATES," == *",$g,"* ]] || unset "RUN[$g]"
		done
	fi
fi
runs() { [ -n "${RUN[$1]:-}" ]; }
# The spec files scripts/proof-gpu-specs.txt lists, printed one per line
# relative to ui/. Never filtered silently: an absent file, or a line that is
# neither a comment nor blank and lacks four tab-separated columns, is an
# error (status 1, the line on stderr).
gpu_spec_files() {
	local f=scripts/proof-gpu-specs.txt
	[ -f "$f" ] || { echo "$f is absent" >&2; return 1; }
	awk -F'\t' '
		/^[[:space:]]*(#|$)/ { next }
		NF < 4 || $1 == "" { printf "%s:%d: want four tab-separated columns\n", FILENAME, NR > "/dev/stderr"; bad = 1; next }
		{ sub(/^ui\//, "", $1); print $1 }
		END { exit bad }' "$f"
}
# The GPU gate's Playwright half needs what the Playwright gate needs (its own
# Temporal, the store and registry, this tree's images, bun, the UI's
# dependencies) whenever the list has rows or cannot be read: a list that is
# present, well-formed and empty needs none.
gpu_specs_needed() {
	runs gpu || return 1
	local files
	files="$(gpu_spec_files 2>/dev/null)" || return 0
	[ -n "$files" ]
}
ui_stack() { runs ui-e2e || gpu_specs_needed; }
# What the stack gates need first: this tree's images, the binaries, a Temporal.
if runs integration || ui_stack || runs activity-fixture || runs observability; then
	if [ -n "$IMAGE_TAG_OWN" ]; then RUN[images]=1; fi
fi
if runs integration || ui_stack || runs observability; then
	RUN[binaries]=1
	RUN[temporal]=1
fi
if runs integration; then RUN[integration-compile]=1; fi

# ---- prerequisites, decided before a single file is written (exit 77) -------
tcp_open() { (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; }
store_health() {
	local code
	code="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:9000/ 2>/dev/null)"
	[ "$code" = 200 ] || [ "$code" = 403 ]
}
missing=""
need() { # <what> <command...>
	if ! "${@:2}" >/dev/null 2>&1; then
		missing="${missing}
  - $1"
	fi
}
MANIFEST_ACCEPT='Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json'
manifest() { # <repository> -> 0 when REGISTRY holds it under IMAGE_TAG
	curl -sf -o /dev/null -H "$MANIFEST_ACCEPT" "http://$REGISTRY/v2/orkstack/$1/manifests/$IMAGE_TAG"
}
if runs temporal || runs images || runs activity-fixture; then
	need "curl on PATH" command -v curl
	need "a docker daemon (docker info)" docker info
	need "the dev object store on 127.0.0.1:9000 (SeaweedFS; make infra-up)" store_health
	need "the local registry on $REGISTRY (make infra-up)" curl -sf -o /dev/null "http://$REGISTRY/v2/"
fi
if runs temporal; then
	if [ "$PROOF_TEMPORAL" = shared ]; then
		need "Temporal on 127.0.0.1:7233 (make infra-up; PROOF_TEMPORAL=shared)" tcp_open 127.0.0.1 7233
	else
		need "docker compose (the proof's Temporal is deploy/docker-compose.yml's temporal service)" docker compose version
	fi
fi
if runs images; then
	need "make on PATH" command -v make
	need "docker buildx (make -C images push)" docker buildx version
elif runs temporal || runs activity-fixture; then
	images="$(make -s -C "$REPO/images" print-images)" && [ -n "$images" ] ||
		need "the first-party image list (make -C images print-images)" false
	for image in $images; do
		need "$image:$IMAGE_TAG in $REGISTRY (ORK_TEST_IMAGE_TAG was set from outside)" manifest "$image"
	done
fi
if runs integration; then
	need "the cosign CLI on PATH (image-policy interop test)" command -v cosign
fi
# Dex, the identity provider of the sign-in interop test (internal/api) and
# of ui/e2e/signin.spec.ts: they never pull, so it is pulled here when the
# host lacks the image deploy/dex-image.txt pins.
dex_image() {
	local image
	image="$(grep -v '^#' "$REPO/deploy/dex-image.txt" | grep -v '^$' | head -n1)"
	[ -n "$image" ] || return 1
	docker image inspect "$image" >/dev/null 2>&1 || docker pull -q "$image"
}
if runs integration || ui_stack; then
	need "the Dex image deploy/dex-image.txt pins (docker pull it)" dex_image
fi
# The unit gate needs it too: proofrun's own tests run go test -race.
if runs race || runs race-repeat || runs unit; then
	need "cgo for the race detector: CGO_ENABLED=1 and a C compiler on PATH (go env CC)" race_toolchain
fi
if runs ui-check || runs ui-unit || ui_stack; then
	need "bun on PATH" command -v bun
fi
if runs ui-check || runs ui-unit || ui_stack; then
	need "ui/node_modules (cd ui && bun install)" test -d "$REPO/ui/node_modules"
fi
if runs alerts; then
	need "a docker daemon (docker info)" docker info
	need "the pinned Prometheus image (docker pull \"\$(scripts/check-alerts.sh --image)\")" \
		bash -c 'docker image inspect "$(scripts/check-alerts.sh --image)"'
fi
if ui_stack; then
	need "flock on PATH (the Playwright gate's host lock)" command -v flock
	need "the temporal CLI on PATH (ui/e2e/admin.spec.ts induces a real cluster failure with it)" command -v temporal
fi
if runs observability; then
	need "flock on PATH (the observability gate's host lock)" command -v flock
	need "jq on PATH" command -v jq
	need "the OTel Collector on 127.0.0.1:4318 (make infra-up-observability)" \
		curl -s -o /dev/null http://127.0.0.1:4318/v1/logs
	need "Loki on 127.0.0.1:3100 (make infra-up-observability)" curl -sf -o /dev/null http://127.0.0.1:3100/ready
	need "Tempo on 127.0.0.1:3200 (make infra-up-observability)" curl -sf -o /dev/null http://127.0.0.1:3200/ready
	need "Prometheus on 127.0.0.1:9090 (make infra-up-observability)" curl -sf -o /dev/null http://127.0.0.1:9090/-/ready
fi
# The GPU host (ORK_PROOF_GPU_HOST=1): scripts/gpu-host-setup.sh reports the
# host set up (its devices, the CDI spec, the lock group and directory), this
# process holds the lock group, and the lock directory is root's 0750.
GPU_LOCK_DIR=/run/orkstack/gpu-orker
# Each check captures its command's output first and then matches it: a
# `grep -q` that exits at its first match would end the pipeline's writer with
# SIGPIPE, which pipefail reports as a missing host.
gpu_host_set_up() {
	local said
	said=$("$REPO/scripts/gpu-host-setup.sh" 2>&1) || return 1
	case "$said" in
	"gpu-host-setup: this host is set up"* | *$'\n'"gpu-host-setup: this host is set up"*) return 0 ;;
	esac
	return 1
}
gpu_lock_group() {
	local groups
	groups=" $(id -nG) "
	case "$groups" in *" orkstack-gpu "*) return 0 ;; esac
	return 1
}
gpu_lock_dir() { [ -d "$GPU_LOCK_DIR" ] && [ "$(stat -c %a "$GPU_LOCK_DIR")" = 750 ]; }
if runs gpu; then
	need "a docker daemon (docker info)" docker info
	need "flock on PATH (the GPU gate's host lock)" command -v flock
	need "the GPU host set up: scripts/gpu-host-setup.sh prints the root steps it still needs" gpu_host_set_up
	need "the group orkstack-gpu in this process's groups (id -nG): log in again, or run the proof under newgrp orkstack-gpu" gpu_lock_group
	need "$GPU_LOCK_DIR, mode 0750 (scripts/gpu-host-setup.sh)" gpu_lock_dir
	# The GPU spec files (scripts/proof-gpu-specs.txt): well-formed, and, with
	# rows, a browser (the stack they share with the Playwright gate is probed
	# above through ui_stack).
	need "scripts/proof-gpu-specs.txt present with four tab-separated columns on every row (see its header)" gpu_spec_files
	if gpu_specs_needed; then
		need "the Playwright binary (cd ui && bun install)" test -x "$REPO/ui/node_modules/.bin/playwright"
	fi
fi
if [ -n "$missing" ]; then
	say "proof: prerequisites absent, nothing measured, nothing written:$missing"
	exit 77
fi
# What TestIntegration_NVIDIAEmulation needs, fetched once everything else is
# present and only by a tier that runs it: an unreachable registry or repository
# is a missing prerequisite, and an image or build that is not the pinned one
# fails the proof (scripts/nvidia-emulation.sh).
NVIDIA_HOOKS=""
if runs integration && [ "$TIER" != nightly ]; then
	NVIDIA_HOOKS="$("$REPO/scripts/nvidia-emulation.sh" 2>"$PR_TMP/nvidia-emulation.log")"
	case $? in
	0) ;;
	77)
		say "proof: prerequisites absent, nothing measured, nothing written:
  - what TestIntegration_NVIDIAEmulation needs: $(tail -n1 "$PR_TMP/nvidia-emulation.log")"
		exit 77
		;;
	*)
		say "proof: what TestIntegration_NVIDIAEmulation needs is not what is pinned, so the proof fails:"
		sed 's/^/  /' "$PR_TMP/nvidia-emulation.log"
		exit 1
		;;
	esac
fi
# The proto gate's base set and the tools/buf tool module: only a tier that
# runs the proto gate (full and release) reads origin's tags here, before any
# gate starts. The bases file stays under $PR_TMP until the proof directory
# exists; the download writes only the module cache.
PROTO_BASES=""
if runs proto; then
	if ! rev="$(git rev-parse HEAD)"; then
		say "proof: git rev-parse HEAD failed, so the proof fails"
		exit 1
	fi
	"$PR" proto-bases -at "$rev" -o "$PR_TMP/proto-bases.json" >"$PR_TMP/proto-bases.log" 2>&1
	rc=$?
	case $rc in
	0) ;;
	77)
		say "proof: prerequisites absent, nothing measured, nothing written:
  - origin's release tags for the proto gate: $(tail -n1 "$PR_TMP/proto-bases.log")"
		exit 77
		;;
	*)
		say "proof: origin's release tags could not be read for the proto gate, so the proof fails:"
		sed 's/^/  /' "$PR_TMP/proto-bases.log"
		exit 1
		;;
	esac
	"$REPO/scripts/tools-buf.sh" download >"$PR_TMP/tools-buf.log" 2>&1
	rc=$?
	case $rc in
	0) PROTO_BASES="$PR_TMP/proto-bases.json" ;;
	77)
		say "proof: prerequisites absent, nothing measured, nothing written:
  - the tools/buf module: $(tail -n1 "$PR_TMP/tools-buf.log")"
		exit 77
		;;
	*)
		say "proof: tools/buf download failed, so the proof fails:"
		sed 's/^/  /' "$PR_TMP/tools-buf.log"
		exit 1
		;;
	esac
fi

# ---- what dead proofs left -----------------------------------------------------
# A proof that was stopped or killed, and a failing test process, leave
# buckets that hold the object store's volumes, work roots and containers.
# Every proof removes them first, before its own directory exists: only what a
# process that is gone left, never what a running proof recorded (`proofrun
# clean`, docs/PROOFS.md §10). Housekeeping never fails the proof.
"$PR" clean -remove >"$PR_TMP/cleanup.log" 2>&1 || :
say "   $(grep -m1 '^cleanup:' "$PR_TMP/cleanup.log" || echo 'cleanup: did not finish (cleanup.log says why)')"

# ---- the evidence directory ---------------------------------------------------
mkdir -p "$REPO/proof"
mkdir "$DIR" 2>/dev/null || invalid "proof/$NAME already exists: a proof never reuses a directory"
mkdir "$DIR/artifacts" "$DIR/bin"
mv "$PR_TMP/cleanup.log" "$DIR/cleanup.log"
grep -m1 '^cleanup:' "$DIR/cleanup.log" >"$DIR/setup.log" || echo 'cleanup: did not finish (cleanup.log says why)' >"$DIR/setup.log"
mv "$PR" "$DIR/bin/proofrun"
if [ -n "$PROTO_BASES" ] && [ -f "$PROTO_BASES" ]; then cp "$PROTO_BASES" "$DIR/proto-bases.json"; fi
rm -rf "$PR_TMP"
PR_TMP=""
PR="$DIR/bin/proofrun"

proc_start() { sed -E 's/^.*\) //' "/proc/$1/stat" 2>/dev/null | awk '{print $20}'; }
printf '%s %s %s %s\n' "$$" "$$" "$(proc_start $$)" "$PROOF_ID" >"$DIR/proof.pid"
# The owner every container this proof starts is labelled with
# (orkstack.proof.owner): this shell, which lives as long as the proof. A
# sweep reads a container whose owner is gone as a dead proof's leftover, so
# a container started by a helper that exits (the Playwright gate's browser
# server, ui/e2e/browser-server.ts) is handed this owner, never its own.
PROOF_OWNER="$(hostname):$$:$(proc_start $$)"

# tree_hash is the tree of the WORKING TREE — staged and untracked files
# included, ignored ones excluded — through a temporary index: the exact
# content the proof measured, whatever is committed.
tree_hash() {
	local idx
	idx="$(mktemp)"
	rm -f "$idx"
	GIT_INDEX_FILE="$idx" git read-tree HEAD &&
		GIT_INDEX_FILE="$idx" git add -A . &&
		GIT_INDEX_FILE="$idx" git write-tree
	rm -f "$idx"
}
is_clean() { [ -z "$(git status --porcelain --untracked-files=all)" ]; }
TREE_START="$(tree_hash)"
CLEAN_START=false
if is_clean; then CLEAN_START=true; fi
git status --short --untracked-files=all >"$DIR/worktree-start.txt" 2>&1
git diff --stat "$MERGE_BASE" >"$DIR/diff.stat" 2>/dev/null || true

say "proof: $TIER proof -> $DIR (id $PROOF_ID, tree $TREE_START$([ "$CLEAN_START" = true ] || echo ', NOT clean'))"

# ---- cleanup of this proof's own group -------------------------------------------
TEMPORAL_NAME="orkstack-proof-$PROOF_ID-temporal"
TEMPORAL_STARTED=""
SAMPLER=""
IMAGES_BUILT=""
on_exit() {
	local code=$?
	trap '' TERM INT HUP
	if [ -n "$SAMPLER" ]; then kill "$SAMPLER" 2>/dev/null; fi
	if [ -n "$TEMPORAL_STARTED" ]; then
		# The proof's own Temporal runs with --rm: its server log, its end
		# bounded and compressed, is kept before the stop removes it.
		"$PR" temporal-log -container "$TEMPORAL_NAME" -out "$DIR/temporal-server.log.gz" >/dev/null ||
			say "proof: the Temporal server's log could not be kept"
		docker stop "$TEMPORAL_NAME" >/dev/null 2>&1
	fi
	# The Playwright suite's browser-server container (ui/e2e/browser-server.ts)
	# carries this proof's id; its global teardown stops it, unless the runner
	# was stopped first (fail-fast, a signal), in which case this does.
	docker ps -q --filter "label=orkstack.proof=$PROOF_ID" --filter label=orkstack.e2e=browser-server 2>/dev/null |
		xargs -r docker stop -t 5 >/dev/null 2>&1
	# The daemon's copies of this proof's own first-party image tags. They are
	# this proof's alone (pr-<hash of its directory>), and the registry keeps
	# the pushed images, so a re-run against the tag still resolves them.
	if [ -n "$IMAGES_BUILT" ]; then
		local a
		for a in $(make -s -C "$REPO/images" print-images 2>/dev/null); do
			docker image rm "$REGISTRY/orkstack/$a:$IMAGE_TAG" >/dev/null 2>&1
		done
	fi
	# Anything still running in this proof's own process group: ours by
	# construction, and nothing else's.
	kill -TERM -- -$$ 2>/dev/null
	exit "$code"
}
trap on_exit EXIT
trap 'say "proof: stopped by a signal"; exit 143' TERM INT HUP

# The resident memory of this proof's process group, sampled.
(
	while :; do
		ps -o rss= -g $$ 2>/dev/null | awk -v t="$(date +%s)" '{s+=$1} END {print t "\t" s}'
		sleep 30
	done
) >"$DIR/rss.tsv" &
SAMPLER=$!

GATES_TSV="$DIR/gates.tsv"
: >"$GATES_TSV"
run() { # <gate> <log> <command...>
	local gate="$1" logname="$2" logfile="$DIR/$2"
	shift 2
	say "== $gate: $*"
	local started=$SECONDS result=pass code=0 shown="$*"
	if [ -n "${RUN_TRACK:-}" ]; then
		# A gate that runs beside another: its command's pid is recorded, so
		# stop_running_gates can end it, by that pid and nothing else, when
		# another gate fails.
		"$@" >"$logfile" 2>&1 &
		local cpid=$!
		printf '%s\n' "$cpid" >"$DIR/running.$gate"
		wait "$cpid" || code=$?
		rm -f "$DIR/running.$gate"
		if [ "$code" -ne 0 ] && [ -f "$DIR/stop.$gate" ]; then
			result=stopped
			shown="$(cat "$DIR/stop.$gate")"
		fi
	else
		"$@" >"$logfile" 2>&1 || code=$?
	fi
	if [ "$code" -ne 0 ] && [ "$result" != stopped ]; then result=fail; fi
	local gate_hash=""
	if [ "$gate" = proto ] && [ -s "$DIR/proto-gate.sha256" ]; then gate_hash="$(head -n1 "$DIR/proto-gate.sha256")"; fi
	if [ -n "$gate_hash" ]; then
		printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$gate" "$result" "$((SECONDS - started))" "$logname" "$shown" "$gate_hash" >>"$GATES_TSV"
	else
		printf '%s\t%s\t%s\t%s\t%s\n' "$gate" "$result" "$((SECONDS - started))" "$logname" "$shown" >>"$GATES_TSV"
	fi
	case "$result" in
	pass) say "   $gate: pass ($((SECONDS - started))s) -> $logfile" ;;
	stopped) say "   $gate: $shown ($((SECONDS - started))s) -> $logfile" ;;
	*)
		say "   $gate: FAIL exit $code ($((SECONDS - started))s) -> $logfile"
		tail -n 40 "$logfile" | sed 's/^/      /'
		;;
	esac
	return "$code"
}

# Fail fast (PROOF_FAIL_FAST, on by default). A failed full proof can never
# become eligible — a proof is never rerun — so every minute after its first
# failing gate is wasted. FF_TRIGGER is that gate; once it is set no gate
# starts, the gates still running are stopped, and the verdict is written from
# what ran (the gates stopped or never started are recorded as such, and a
# proof that has one fails). With PROOF_FAIL_FAST=0 nothing here stops anything.
FF_TRIGGER=""
ff_check() {
	{ [ "$PROOF_FAIL_FAST" = 1 ] && [ -z "$FF_TRIGGER" ]; } || return 0
	FF_TRIGGER="$(awk -F'\t' '$2 == "fail" {print $1; exit}' "$GATES_TSV")"
	if [ -n "$FF_TRIGGER" ]; then
		say "proof: gate $FF_TRIGGER failed: no further gate starts, and the ones running are stopped (PROOF_FAIL_FAST=0 runs them all)"
	fi
}
step() { # <gate> <log> <command...>: a gate run alone, unless the proof has stopped
	runs "$1" || return 0
	[ -z "$FF_TRIGGER" ] || return 0
	run "$@"
	ff_check
}

BG=()
run_bg() { # run beside the others; wait_bg collects them
	(RUN_TRACK=1 run "$@") &
	BG+=($!)
}
step_bg() { # <gate> <log> <command...>: run_bg, unless the gate is not due or the proof has stopped
	runs "$1" || return 0
	[ -z "$FF_TRIGGER" ] || return 0
	run_bg "$@"
}
kill_tree() { # <pid>: it and its descendants, found by parent pid
	local child
	for child in $(ps -o pid= --ppid "$1" 2>/dev/null); do kill_tree "$child"; done
	kill -KILL "$1" 2>/dev/null
}
descendants() { # <pid>: the pids under it, found by parent pid
	local child
	for child in $(ps -o pid= --ppid "$1" 2>/dev/null); do
		printf '%s\n' "$child"
		descendants "$child"
	done
}
# stop_running_gates ends the gates running beside each other: SIGTERM to the
# command pid each recorded (proofrun integration, which then writes its
# ledger with every unfinished test as having no outcome, and make), a minute
# of grace, then SIGKILL to what is left of that pid's tree. A setup member is
# a shell function, whose subshell a SIGTERM ends at once while the docker or
# go command it waited on runs on, orphaned: so the pids under each command
# are found before the SIGTERM, and those still alive once it has ended are
# sent a SIGTERM of their own. Only pids this script recorded, or found under
# them by parent pid, are signalled — never a name or a pattern (AGENTS.md
# §11.1).
stop_running_gates() { # <failed gate>
	local f gate pid p k i alive pids=() kids=()
	for f in "$DIR"/running.*; do
		[ -e "$f" ] || continue
		gate="${f##*/running.}"
		pid="$(cat "$f" 2>/dev/null)"
		{ [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; } || continue
		printf 'stopped: %s failed\n' "$1" >"$DIR/stop.$gate"
		say "proof: stopping $gate (pid $pid): $1 failed"
		mapfile -t -O "${#kids[@]}" kids < <(descendants "$pid")
		kill -TERM "$pid" 2>/dev/null
		pids+=("$pid")
	done
	for i in $(seq 1 120); do
		alive=""
		for p in "${pids[@]}"; do
			if kill -0 "$p" 2>/dev/null; then alive=1; fi
		done
		[ -n "$alive" ] || break
		sleep 0.5
	done
	if [ -n "$alive" ]; then
		for p in "${pids[@]}"; do kill_tree "$p"; done
	fi
	for k in "${kids[@]}"; do kill -TERM "$k" 2>/dev/null; done
}
wait_bg() {
	local done_pid p rest
	while [ ${#BG[@]} -gt 0 ]; do
		done_pid=""
		wait -n -p done_pid "${BG[@]}" 2>/dev/null
		[ -n "$done_pid" ] || break
		rest=()
		for p in "${BG[@]}"; do
			if [ "$p" != "$done_pid" ]; then rest+=("$p"); fi
		done
		BG=("${rest[@]}")
		if [ -z "$FF_TRIGGER" ]; then
			ff_check
			if [ -n "$FF_TRIGGER" ]; then stop_running_gates "$FF_TRIGGER"; fi
		fi
	done
	BG=()
}

# ---- P1: the fast gates, one after another, before anything long ---------------
# Lint, build, unit, vet and the two UI gates run alone and in
# this order, before the Temporal, the images and the binaries the long gates
# need, and before any of them starts: a failure here is known in minutes, and
# the proof stops with nothing long started. The unit suites also run with
# nothing else on the host's CPU from this proof: mocked-environment tests can
# be load-sensitive.
#
# The gate lists are anchored to the base (AGENTS.md §11.2): an entry the
# change itself adds, or removes, excuses nothing until the base carries it.
git show "$BASE_COMMIT:scripts/proof-nightly-tests.txt" >"$DIR/nightly-base.txt" 2>/dev/null || : >"$DIR/nightly-base.txt"
git show "$BASE_COMMIT:scripts/proof-nightly-specs.txt" >"$DIR/nightly-specs-base.txt" 2>/dev/null || : >"$DIR/nightly-specs-base.txt"
git show "$BASE_COMMIT:scripts/proof-quarantine.txt" >"$DIR/quarantine-base.txt" 2>/dev/null || : >"$DIR/quarantine-base.txt"
git show "$BASE_COMMIT:scripts/proof-gpu-tests.txt" >"$DIR/gpu-base.txt" 2>/dev/null || : >"$DIR/gpu-base.txt"
git show "$BASE_COMMIT:scripts/proof-gpu-specs.txt" >"$DIR/gpu-specs-base.txt" 2>/dev/null || : >"$DIR/gpu-specs-base.txt"
# The gate files this change edits, and the rows its excusing lists add or
# remove (plan §6.4), computed whatever gates run. A failure is written into
# the file as an error entry, never as "no gate file changed", and makes the
# proof ineligible.
if ! "$PR" touches -base "$BASE_COMMIT" -gate-files >"$DIR/lists-changed.json" 2>"$DIR/lists-changed.log"; then
	say "WARNING: the gate files this change edits could not be listed: $(cat "$DIR/lists-changed.log")"
fi
in_ui() { (cd "$REPO/ui" && "$@"); }
step lint lint.log make lint
step proto proto.log env PROOF_PROTO_SHA256_OUT="$DIR/proto-gate.sha256" "$PR" proto-check -bases "$DIR/proto-bases.json"
step build build.log go build ./...
step unit unit.log env ORK_PROOF_DIR="$DIR/artifacts" "$PR" unit -out "$DIR" \
	-quarantine scripts/proof-quarantine.txt -quarantine-base "$DIR/quarantine-base.txt"
step vet-integration vet-integration.log go vet -tags=integration ./...
# Both UI gates read ui/.svelte-kit: `bun test` resolves $lib through its
# tsconfig, and `bun run check` regenerates it with svelte-kit sync. Generate
# it once before either runs, so a fresh checkout starts both from the same
# files; sync rewrites only what changed, so the check's own sync then writes
# nothing.
if [ -z "$FF_TRIGGER" ] && { runs ui-check || runs ui-unit; }; then
	in_ui ./node_modules/.bin/svelte-kit sync >"$DIR/ui-sync.log" 2>&1 || say "svelte-kit sync failed: $DIR/ui-sync.log"
fi
step ui-check ui-check.log in_ui bun run check
step ui-unit ui-unit.log in_ui bun test test/
# The kit's alert rules: promtool, at the Prometheus the kit pins, checks the
# rule files and the kit's config and runs every rule's cases (docs/RUNBOOKS.md).
# It needs Docker and the pinned image, and no network.
step alerts alerts.log scripts/check-alerts.sh
# The race gate and the nightly lanes run alone, after the cheap gates and
# before the setup: the detector multiplies every test's time several times
# over, so a race run beside other gates would only make both load-sensitive,
# and a race found here ends the proof before the long gates start. The race
# gate runs every package.
# None sets ORK_PROOF_DIR: the measurements the unit gate writes there are the
# unit gate's, and one taken under the detector is evidence of nothing.
step race race.log "$PR" unit -race -short -out "$DIR"
step race-repeat race-repeat.log "$PR" unit -race -short -count "$RACE_REPEAT_COUNT" -out "$DIR" "${RACE_REPEAT_PACKAGES[@]}"
step fuzz fuzz.log "$PR" fuzz -out "$DIR" -budget "$FUZZ_BUDGET"

# ---- P0: the setup, one concurrent group: Temporal, images, binaries, test binaries --
# Everything the long gates need, started together once the fast gates have
# passed, and collected by wait_bg: a failure of any member stops the others
# (stop_running_gates) and the proof, and each member is its own gates.tsv
# row as before, with a `setup` row for the group's wall. Nothing here is
# load-sensitive — no test runs until the group has ended — and the unit gate
# ran alone before it. A member runs in a subshell, so what start_temporal
# learns reaches the proof through temporal.env.
TEMPORAL_ADDRESS="127.0.0.1:7233"
TEMPORAL_IMAGE=""
SWEPT=""
# sweep_stale stops every proof's own container (a Temporal, a Playwright
# browser server) whose proof is gone: a proof that was SIGKILLed, or cut off
# by a usage limit, never ran its trap. It is `proofrun clean`'s rule, run on
# the proofs' containers alone: never one whose proof's proof.pid says it
# still runs, whatever its owner label says.
sweep_stale() {
	local name out
	if ! out="$("$PR" clean -remove -proof-containers 2>&1)"; then
		say "proof: the stale-container sweep could not run: $(printf '%s\n' "$out" | tail -n 1)"
	fi
	while IFS= read -r name; do
		say "proof: stopped stale $name (its proof is gone)"
		SWEPT="$SWEPT $name"
	done < <(printf '%s\n' "$out" | sed -n 's/^stopped \([^ ]*\)$/\1/p')
}
start_temporal() {
	local args port i
	if [ "$PROOF_TEMPORAL" = shared ]; then
		say "PROOF_TEMPORAL=shared: using 127.0.0.1:7233 — this proof is not merge-eligible"
		return 0
	fi
	sweep_stale
	mapfile -t args < <("$PR" temporal-args -compose deploy/docker-compose.yml)
	if [ ${#args[@]} -lt 1 ]; then
		say "no temporal service image in deploy/docker-compose.yml"
		return 1
	fi
	TEMPORAL_IMAGE="${args[0]}"
	say "starting $TEMPORAL_NAME: ${args[*]}"
	docker run -d --rm --name "$TEMPORAL_NAME" \
		--label "orkstack.proof=$PROOF_ID" \
		--label "orkstack.proof.owner=$PROOF_OWNER" \
		-p 127.0.0.1::7233 "${args[@]}" || return 1
	port="$(docker port "$TEMPORAL_NAME" 7233/tcp | head -n1 | awk -F: '{print $NF}')"
	if [ -z "$port" ]; then
		say "no published port for $TEMPORAL_NAME"
		return 1
	fi
	TEMPORAL_ADDRESS="127.0.0.1:$port"
	for i in $(seq 1 240); do
		if docker exec "$TEMPORAL_NAME" temporal operator cluster health --address 127.0.0.1:7233 2>/dev/null | grep -q SERVING; then
			say "Temporal $TEMPORAL_IMAGE serving at $TEMPORAL_ADDRESS ($(docker image inspect --format '{{index .RepoDigests 0}}' "$TEMPORAL_IMAGE" 2>/dev/null))"
			printf 'TEMPORAL_ADDRESS=%q\nTEMPORAL_IMAGE=%q\nSWEPT=%q\n' "$TEMPORAL_ADDRESS" "$TEMPORAL_IMAGE" "$SWEPT" >"$DIR/temporal.env"
			return 0
		fi
		sleep 0.5
	done
	say "$TEMPORAL_NAME never reported SERVING within 120s"
	docker logs "$TEMPORAL_NAME" 2>&1 | tail -n 40
	return 1
}
record_images() {
	local a digest
	: >"$DIR/images.tsv"
	local images
	if ! images="$(make -s -C images print-images)" || [ -z "$images" ]; then
		say "make -C images print-images named no image"
		return 1
	fi
	for a in $images; do
		digest="$(curl -sfI -H "$MANIFEST_ACCEPT" "http://$REGISTRY/v2/orkstack/$a/manifests/$IMAGE_TAG" |
			tr -d '\r' | awk -F': ' 'tolower($1)=="docker-content-digest" {print $2}')"
		if [ -z "$digest" ]; then
			say "$a:$IMAGE_TAG has no digest in $REGISTRY"
			return 1
		fi
		# images.tsv names an activity by its catalog name, as push-layout does,
		# and a source image by its repository.
		printf '%s\t%s\t%s\n' "${a#activity-}" "$REGISTRY/orkstack/$a:$IMAGE_TAG" "$digest" | tee -a "$DIR/images.tsv"
	done
}
push_images() {
	make -C images push TAG="$IMAGE_TAG" REGISTRY="$REGISTRY" || return 1
	record_images
}
build_binaries() {
	local pkg
	go build -o "$DIR/bin/" "${STACK_BINARIES[@]}" || return 1
	build_nested_tools "$DIR/bin" || return 1
	for pkg in "${STACK_BINARIES[@]}" "${NESTED_TOOLS[@]}"; do
		if [ ! -x "$DIR/bin/$(basename "$pkg")" ]; then
			say "go build wrote no $DIR/bin/$(basename "$pkg") for $pkg"
			return 1
		fi
		say "built $DIR/bin/$(basename "$pkg") from $pkg"
	done
}

if [ -z "$FF_TRIGGER" ]; then
	SETUP_STARTED=$SECONDS
	SETUP_MEMBERS=""
	for g in temporal images binaries integration-compile; do
		if runs "$g"; then SETUP_MEMBERS="$SETUP_MEMBERS $g"; fi
	done
	# Set here, in the proof's own shell, before the member starts: on_exit
	# stops the container by its exact name, whichever member failed.
	if runs temporal && [ "$PROOF_TEMPORAL" = own ]; then TEMPORAL_STARTED=1; fi
	if runs images; then IMAGES_BUILT=1; fi
	step_bg temporal temporal.log start_temporal
	step_bg images images.log push_images
	step_bg binaries binaries.log build_binaries
	step_bg integration-compile integration-compile.log "$PR" compile -out "$DIR/bin/test"
	if [ -z "$IMAGE_TAG_OWN" ] && { runs temporal || runs activity-fixture; }; then
		record_images >"$DIR/images.log" 2>&1
	fi
	wait_bg
	if [ -f "$DIR/temporal.env" ]; then
		# shellcheck source=/dev/null
		. "$DIR/temporal.env"
	fi
	if [ -n "$SETUP_MEMBERS" ]; then
		setup_result=pass
		for g in $SETUP_MEMBERS; do
			if [ "$(awk -F'\t' -v g="$g" '$1 == g {print $2; exit}' "$GATES_TSV")" != pass ]; then setup_result=fail; fi
		done
		for g in $SETUP_MEMBERS; do
			awk -F'\t' -v g="$g" '$1 == g {print g ": " $2 " in " $3 "s -> " $4; exit}' "$GATES_TSV"
		done >>"$DIR/setup.log"
		printf '%s\t%s\t%s\t%s\t%s\n' setup "$setup_result" "$((SECONDS - SETUP_STARTED))" setup.log "concurrent:$SETUP_MEMBERS" >>"$GATES_TSV"
		say "   setup: $setup_result ($((SECONDS - SETUP_STARTED))s wall, concurrent:$SETUP_MEMBERS)"
	fi
fi

# What every stack gate sees. The unit gate sees none of it.
STACK_ENV=(
	ORK_PROOF_ID="$PROOF_ID"
	ORK_PROOF_DIR="$DIR/artifacts"
	# The development store's key: no binary falls back to one, and the store
	# refuses any other (internal/testsupport/s3bucket).
	ORK_S3_ACCESS_KEY="${ORK_S3_ACCESS_KEY:-orkstack}"
	ORK_S3_SECRET_KEY="${ORK_S3_SECRET_KEY:-orkstack-secret}"
	ORK_TEMPORAL_ADDRESS="$TEMPORAL_ADDRESS"
	ORK_TEST_BIN_DIR="$DIR/bin"
	ORK_TEST_IMAGE_TAG="$IMAGE_TAG"
	ORK_TEST_REGISTRY="$REGISTRY"
	# The verified nvidia-cdi-hook builds of TestIntegration_NVIDIAEmulation.
	ORK_TEST_NVIDIA_HOOKS="${NVIDIA_HOOKS:-}"
	# No stop grace for any Orker a gate starts: the default is a day, and a
	# test, spec or smoke that stops an Orker while it runs a task must not
	# wait it out. One that sets its own wins.
	ORK_ORKER_STOP_GRACE="${ORK_ORKER_STOP_GRACE:-0s}"
)

# ---- P2: integration, with the Docker-only activity fixture beside it -----------
# The only gates that run beside tests. If either fails, the other is stopped
# (wait_bg, stop_running_gates) and Playwright and observability never start.
#
# The fixture starts only once the integration runner has finished its HEAVY
# jobs (proofrun writes integration-heavy-done between the heavy phase and the
# ordinary one): a heavy test asserts absolute wall-clock bounds measured on a
# quiet host, and the fixture's containers are exactly the load it must not
# see. If the integration gate ends without the marker (it failed or was
# stopped first), the wait ends with it. `exec` makes the fixture's own pid the
# one run() recorded, so stop_running_gates reaches make and not a wrapper.
fixture_after_heavy() {
	if runs integration; then
		while [ ! -e "$DIR/integration-heavy-done" ] && ! grep -q "^integration"$'\t' "$GATES_TSV"; do
			sleep 2
		done
	fi
	exec make -C images test TAG="$IMAGE_TAG" REGISTRY="$REGISTRY"
}

# ---- P3: the UI build, during the ordinary integration jobs ----------------------
# The vite build the Playwright gate's global setup would otherwise make first
# (ui/e2e/build-ui.ts, which global-setup.ts calls), and the listing the gate
# plans from, made while the ordinary integration jobs run: only once
# integration-heavy-done exists, the fixture's policy, so never beside a heavy
# test, or once the integration gate has passed without one. Both are only a
# head start and never a gate: the global setup rebuilds whenever the hash of
# the build's inputs differs from the one beside ui/build, which a failed or
# interrupted build never leaves, and the gate lists for itself when no
# listing was written. The gate waits for this to end before it starts.
UI_PREBUILD=""
ui_prebuild() {
	local started
	while [ ! -e "$DIR/integration-heavy-done" ] && ! grep -q "^integration"$'\t' "$GATES_TSV"; do
		sleep 2
	done
	if [ ! -e "$DIR/integration-heavy-done" ] && ! grep -q "^integration"$'\tpass\t' "$GATES_TSV"; then
		say "integration ended before its ordinary jobs: no pre-build, the Playwright gate builds the UI"
		return 0
	fi
	started=$SECONDS
	if ! (cd "$REPO/ui" && bun e2e/build-ui.ts); then
		say "ui-prebuild: the UI build failed after $((SECONDS - started))s: the Playwright gate builds it"
		return 1
	fi
	say "ui-prebuild: ui/build ready after $((SECONDS - started))s"
	if (cd "$REPO/ui" && env "${STACK_ENV[@]}" ORK_PROOF_DIR="$DIR/artifacts/ui" \
		"$REPO/ui/node_modules/.bin/playwright" test --list --reporter=json "${SPEC_ARGS[@]}" >"$DIR/ui-e2e-list.json.pre"); then
		mv "$DIR/ui-e2e-list.json.pre" "$DIR/ui-e2e-list.json"
		say "ui-prebuild: listed the specs into $DIR/ui-e2e-list.json"
	else
		rm -f "$DIR/ui-e2e-list.json.pre"
		say "ui-prebuild: playwright test --list failed: the Playwright gate lists for itself"
	fi
}
if [ -z "$FF_TRIGGER" ]; then
	if runs activity-fixture; then
		run_bg activity-fixture activity-fixture.log fixture_after_heavy
	fi
	if runs integration; then
		integ_args=(-out "$DIR" -bin "$DIR/bin/test" -jobs "$PROOF_JOBS" -namespace-prefix "$PROOF_ID" -tier "$TIER" -proof-id "$PROOF_ID" -base-ref "$BASE" -base-commit "$BASE_COMMIT" -merge-base "$MERGE_BASE" -print-progress -quarantine scripts/proof-quarantine.txt -quarantine-base "$DIR/quarantine-base.txt" -lists-changed "$DIR/lists-changed.json")
		if [ -f "$DIR/proto-bases.json" ]; then integ_args+=(-proto-bases "$DIR/proto-bases.json"); fi
		case "$TIER" in
		full) integ_args+=(-nightly-mode defer -nightly-base "$DIR/nightly-base.txt") ;;
		release) integ_args+=(-nightly-mode include) ;;
		nightly) integ_args+=(-nightly-mode only) ;;
		esac
		# The first failing test stops the run, and its ledger still lists
		# every test: the unfinished ones as having no outcome.
		if [ "$PROOF_FAIL_FAST" = 1 ]; then integ_args+=(-fail-fast); fi
		# A skip is not a pass: ORK_REQUIRE_INFRA turns every prerequisite skip
		# into a failure now that the prerequisites were probed above, and the
		# ledger fails any skip scripts/proof-allowed-skips.txt does not name.
		run_bg integration integration.log env "${STACK_ENV[@]}" ORK_REQUIRE_INFRA=1 "$PR" integration "${integ_args[@]}"
		if runs ui-e2e; then
			ui_prebuild >"$DIR/ui-prebuild.log" 2>&1 &
			UI_PREBUILD=$!
		fi
	fi
	wait_bg
fi
# The pre-build ends before the Playwright gate starts, so the two never
# build ui/build at once; a proof that has stopped ends it instead.
if [ -n "$UI_PREBUILD" ]; then
	if [ -n "$FF_TRIGGER" ]; then
		for p in $(descendants "$UI_PREBUILD"); do kill -TERM "$p" 2>/dev/null; done
		kill -TERM "$UI_PREBUILD" 2>/dev/null
		wait "$UI_PREBUILD" 2>/dev/null
	else
		say "== ui-prebuild: waiting for the UI pre-build -> $DIR/ui-prebuild.log"
		wait "$UI_PREBUILD"
		grep '^ui-prebuild:\|^integration ended' "$DIR/ui-prebuild.log" | sed 's/^/   /'
	fi
	UI_PREBUILD=""
fi

# ---- P3b: the GPU gate, on the GPU host only ----------------------------------------
# The GPU-host list's tests, one at a time, after the integration phase and
# alone: they share the host's GPUs and its GPU host lock. One proof's GPU
# gate runs on a host at a time; a second waits for the host-wide lock at most
# 45 minutes, naming the holder, then fails.
GPU_PROOF_LOCK=/tmp/orkstack-proof-gpu.lock
gpu_gate() {
	{
		if ! flock -n 8; then
			say "waiting for $GPU_PROOF_LOCK, held by: $(cat "$GPU_PROOF_LOCK" 2>/dev/null || echo unknown)"
			if ! flock -w 2700 8; then
				say "another proof's GPU gate held $GPU_PROOF_LOCK for 45 minutes: $(cat "$GPU_PROOF_LOCK" 2>/dev/null || echo unknown)"
				return 77
			fi
		fi
		printf 'proof %s, pid %s, since %s\n' "$NAME" "$$" "$(date -u +%FT%TZ)" >"$GPU_PROOF_LOCK"
		say "holding $GPU_PROOF_LOCK: one proof's GPU gate at a time on this host"
		local code=0
		env "${STACK_ENV[@]}" ORK_REQUIRE_INFRA=1 "$PR" gpu -out "$DIR" -base "$DIR/gpu-base.txt" -host -tier "$TIER" -print-progress || code=1
		# The gate's Playwright half, after the Go tests, still under the GPU lock.
		gpu_specs_gate || code=1
		return "$code"
	} 8>>"$GPU_PROOF_LOCK"
}
# The spec files scripts/proof-gpu-specs.txt lists (the spec twin of the list
# above): one at a time, alone, on one worker, each in its own report, then
# `proofrun gpu-specs` judges them into gpu-specs-tests.json. The Playwright
# phase of the merge gate never holds them (proofrun ui-plan). They take the
# same host-wide lock every Playwright run takes, so a proof's specs and these
# never overlap on the fixed ports (AGENTS.md §11.1). With no row there is
# nothing to run and the ledger is empty, so a proof on the GPU host always has one.
gpu_specs_gate() {
	local -a files=() reports=()
	local errs
	# Never filtered: an absent list or a malformed row stops the gate.
	if ! errs="$(gpu_spec_files 2>&1 >"$DIR/gpu-spec-files.txt")"; then
		say "scripts/proof-gpu-specs.txt cannot be read: $errs"
		return 1
	fi
	mapfile -t files <"$DIR/gpu-spec-files.txt"
	if [ ${#files[@]} -eq 0 ]; then
		"$PR" gpu-specs -out "$DIR" -tier "$TIER"
		return
	fi
	local lock="${XDG_RUNTIME_DIR:-/tmp}/orkstack-ui-e2e.lock" code=0 image f i=0 report pw="$REPO/ui/node_modules/.bin/playwright"
	local pwlog="$DIR/gpu-specs-playwright.log"
	: >"$pwlog"
	{
		if ! flock -w 7200 9; then
			say "another proof's Playwright specs held $lock for two hours"
			return 1
		fi
		say "holding $lock: one proof's Playwright specs at a time on this host"
		image="$(grep -v '^#' "$REPO/ui/e2e/browser-image.txt" | grep -v '^$' | head -n1)"
		if ! docker image inspect "$image" >/dev/null 2>&1; then
			say "pulling the browser-server image $image"
			docker pull "$image" >"$DIR/browser-image-pull.log" 2>&1 || { say "cannot pull $image: $DIR/browser-image-pull.log"; return 1; }
		fi
		(cd "$REPO/ui" && env "${STACK_ENV[@]}" ORK_PROOF_DIR="$DIR/artifacts/ui" "$pw" test --list --reporter=json "${files[@]}") \
			>"$DIR/gpu-specs-list.json" || { say "playwright test --list of the GPU specs failed"; return 1; }
		for f in "${files[@]}"; do
			i=$((i + 1))
			report="$DIR/gpu-specs-report-$i.json"
			say "GPU spec $f"
			(cd "$REPO/ui" && env "${STACK_ENV[@]}" ORK_PROOF_DIR="$DIR/artifacts/ui" ORK_PROOF_OWNER="$PROOF_OWNER" \
				PLAYWRIGHT_JSON_OUTPUT_FILE="$report" PLAYWRIGHT_JSON_OUTPUT_NAME="$report" \
				"$pw" test --workers 1 --reporter=list,json "$f") >>"$pwlog" 2>&1 || code=1
			if [ -s "$report" ]; then
				reports+=(-report "$report")
			else
				# Say which spec left nothing, and still judge the others.
				say "GPU spec $f produced no Playwright report ($report): it has no outcome"
				code=1
			fi
		done
	} 9>"$lock"
	if [ ${#reports[@]} -eq 0 ]; then
		say "no GPU spec produced a report"
		return 1
	fi
	"$PR" gpu-specs -out "$DIR" -tier "$TIER" -list "$DIR/gpu-specs-list.json" "${reports[@]}" \
		-log "$pwlog" -config "$REPO/ui/playwright.config.ts" || code=1
	return "$code"
}
step gpu gpu.log gpu_gate

# ---- P4: Playwright ------------------------------------------------------------------
# Spec files run PROOF_UI_WORKERS at a time: the browser runs in a network
# namespace of its own (ui/e2e/browser-server.ts, started by the suite's
# global setup from the image ui/e2e/browser-image.txt pins, pulled here when
# the host lacks it), and every file owns its bucket and its Temporal
# namespace. Each file still listens on FIXED ports and names fixed Orker
# work roots, unique across files but not across proofs (AGENTS.md §11.1), so
# two proofs' specs must never overlap: a host-wide lock enforces it, and a
# second proof waits here rather than failing on a port.
UI_LOCK="${XDG_RUNTIME_DIR:-/tmp}/orkstack-ui-e2e.lock"
ui_e2e() {
	{
		if ! flock -w 7200 9; then
			say "another proof's Playwright specs held $UI_LOCK for two hours"
			return 1
		fi
		say "holding $UI_LOCK: one proof's Playwright specs at a time on this host"
		ui_e2e_locked
	} 9>"$UI_LOCK"
}
browser_image() { grep -v '^#' "$REPO/ui/e2e/browser-image.txt" | grep -v '^$' | head -n1; }
ui_e2e_locked() {
	local pw="$REPO/ui/node_modules/.bin/playwright" code=0 image
	image="$(browser_image)"
	if ! docker image inspect "$image" >/dev/null 2>&1; then
		say "pulling the browser-server image $image"
		docker pull "$image" >"$DIR/browser-image-pull.log" 2>&1 || { say "cannot pull $image: $DIR/browser-image-pull.log"; return 1; }
	fi
	say "browser server image: $image"
	if [ -s "$DIR/ui-e2e-list.json" ]; then
		say "playwright test --list: listed by the UI pre-build during the ordinary integration jobs ($DIR/ui-e2e-list.json)"
	elif ! (cd "$REPO/ui" && env "${STACK_ENV[@]}" ORK_PROOF_DIR="$DIR/artifacts/ui" \
		"$pw" test --list --reporter=json "${SPEC_ARGS[@]}" >"$DIR/ui-e2e-list.json"); then
		say "playwright test --list failed"
		return 1
	fi
	# The full tier defers the spec files both nightly spec lists carry; the
	# nightly tier runs the listed ones alone; the pre-release gate runs what
	# it lists. The plan names the files to pass Playwright when it leaves a
	# listed one out.
	local plan_mode=include plan_specs=scripts/proof-nightly-specs.txt
	case "$TIER" in
	full) plan_mode=defer ;;
	nightly) plan_mode=only ;;
	esac
	"$PR" ui-plan -list "$DIR/ui-e2e-list.json" -costs scripts/proof-ui-costs.tsv \
		-shards 1 -out "$DIR/ui-plan.json" -nightly-mode "$plan_mode" \
		-nightly-specs "$plan_specs" -nightly-specs-base "$DIR/nightly-specs-base.txt" \
		-gpu-specs scripts/proof-gpu-specs.txt -gpu-specs-base "$DIR/gpu-specs-base.txt" ${GPU_HOST:+-gpu-host} \
		-run-files-out "$DIR/ui-run-files.txt" >>"$DIR/ui-e2e.log" 2>&1 || { say "proofrun ui-plan failed"; return 1; }
	local -a run_specs=()
	mapfile -t run_specs <"$DIR/ui-run-files.txt"
	if [ ${#run_specs[@]} -eq 0 ]; then run_specs=("${SPEC_ARGS[@]}"); fi
	# With one worker everything runs in one invocation. With more, the
	# parallel project runs first and the solo projects — the spec files
	# that assert a render budget, which only a quiet host can measure, and
	# network-change.spec.ts, whose host-namespace control sees every host
	# network change (ui/playwright.config.ts, `projects`) — run after it on
	# one worker; the ledger reads both reports as one run. Spec files come
	# BEFORE --project:
	# Playwright's --project takes every following word as a project name, so
	# a file after it is refused as an unknown project. --pass-with-no-tests,
	# because a nightly plan may hold no file of one project; the ledger still
	# fails every listed test without an outcome.
	local reports=()
	if [ "$PROOF_UI_WORKERS" -gt 1 ]; then
		# One browser server for both invocations, started here and stopped
		# here; each invocation's global setup finds it in the environment
		# (ui/e2e/global-setup.ts) and the second reuses the first's UI build
		# by its inputs' hash (ui/e2e/build-hash.ts).
		local server
		if server="$(cd "$REPO/ui" && ORK_PROOF_OWNER="$PROOF_OWNER" bun e2e/browser-server.ts start "$PROOF_ID" 2>>"$DIR/ui-e2e.log")"; then
			BROWSER_WS="$(printf '%s' "$server" | sed -n 's/.*"wsEndpoint":"\([^"]*\)".*/\1/p')"
			BROWSER_CONTAINER="$(printf '%s' "$server" | sed -n 's/.*"container":"\([^"]*\)".*/\1/p')"
			say "browser server for both invocations: $BROWSER_WS (container ${BROWSER_CONTAINER:0:12})"
		else
			say "cannot start the browser server once for the gate: each invocation starts its own"
			BROWSER_WS=""
			BROWSER_CONTAINER=""
		fi
		playwright_run "$DIR/ui-e2e-report.json" "$PROOF_UI_WORKERS" "${run_specs[@]}" --pass-with-no-tests --project chromium || code=1
		reports+=(-report "$DIR/ui-e2e-report.json")
		if [ "$code" -eq 0 ] || [ "$PROOF_FAIL_FAST" = 0 ]; then
			playwright_run "$DIR/ui-e2e-report-solo.json" 1 "${run_specs[@]}" --pass-with-no-tests --project chromium-solo-each-fan-out --project chromium-solo-run-page-ceiling --project chromium-solo-network-change || code=1
			reports+=(-report "$DIR/ui-e2e-report-solo.json")
		fi
		if [ -n "$BROWSER_CONTAINER" ]; then docker stop -t 5 "$BROWSER_CONTAINER" >/dev/null 2>&1; fi
		BROWSER_WS=""
		BROWSER_CONTAINER=""
	else
		playwright_run "$DIR/ui-e2e-report.json" 1 "${run_specs[@]}" || code=1
		reports+=(-report "$DIR/ui-e2e-report.json")
	fi
	"$PR" ui-ledger -list "$DIR/ui-e2e-list.json" "${reports[@]}" -plan "$DIR/ui-plan.json" \
		-log "$DIR/ui-e2e.log" -config "$REPO/ui/playwright.config.ts" -out "$DIR" \
		-part local || code=1
	return "$code"
}
# playwright_run <report> <workers> <playwright args...>: one invocation of the
# suite, its JSON report at <report>, its list output appended to the gate's log.
BROWSER_WS=""
BROWSER_CONTAINER=""
playwright_run() {
	local report="$1" workers="$2"
	shift 2
	(cd "$REPO/ui" && env "${STACK_ENV[@]}" ORK_PROOF_DIR="$DIR/artifacts/ui" ORK_PROOF_OWNER="$PROOF_OWNER" \
		${BROWSER_WS:+ORK_E2E_BROWSER_WS="$BROWSER_WS"} ${BROWSER_CONTAINER:+ORK_E2E_BROWSER_CONTAINER="$BROWSER_CONTAINER"} \
		PLAYWRIGHT_JSON_OUTPUT_FILE="$report" \
		PLAYWRIGHT_JSON_OUTPUT_NAME="$report" \
		"$REPO/ui/node_modules/.bin/playwright" test --workers "$workers" --reporter=list,json "$@")
}
step ui-e2e ui-e2e.log ui_e2e

# ---- P5: observability ------------------------------------------------------------------
# One real run through ork and orker with telemetry switched on; every
# signal it should have produced is queried back out of Loki, Tempo and
# Prometheus and asserted. Its admin ports are fixed (the gate checks
# them directly), so the script holds a host-wide lock.
step observability observability.log env "${STACK_ENV[@]}" scripts/proof-observability.sh

# ---- a proof that stopped: the gates it never started ------------------------------------
# Each is recorded with the gate that stopped the proof, so the verdict names
# it and the proof fails: a gate that did not run is never a pass.
if [ -n "$FF_TRIGGER" ]; then
	for g in $ALL_GATES; do
		if runs "$g" && ! grep -q "^$g"$'\t' "$GATES_TSV"; then
			printf '%s\tnot-started\t0\t-\tnot started: %s failed\n' "$g" "$FF_TRIGGER" >>"$GATES_TSV"
		fi
	done
fi

# ---- P6: the verdict ----------------------------------------------------------------------
kill "$SAMPLER" 2>/dev/null
SAMPLER=""
TREE_END="$(tree_hash)"
CLEAN_END=false
if is_clean; then CLEAN_END=true; fi

record_args=(
	-dir "$DIR" -tier "$TIER" -name "$NAME"
	-commit "$(git rev-parse HEAD)" -branch "$(git branch --show-current)"
	-tree-start "$TREE_START" -tree-end "$TREE_END"
	-clean-start="$CLEAN_START" -clean-end="$CLEAN_END"
	-base-ref "$BASE" -base-commit "$BASE_COMMIT" -merge-base "$MERGE_BASE"
	-jobs "$PROOF_JOBS" -ui-workers "$PROOF_UI_WORKERS"
)
if runs temporal; then
	record_args+=(-temporal "$PROOF_TEMPORAL" -temporal-image "$TEMPORAL_IMAGE" -temporal-address "$TEMPORAL_ADDRESS")
fi
if [ -f "$DIR/images.tsv" ]; then
	record_args+=(-image-tag "$IMAGE_TAG" -images "$DIR/images.tsv")
	if [ -n "$IMAGE_TAG_OWN" ]; then record_args+=(-image-tag-own); fi
fi
if [ -n "${PROOF_GATES:-}" ]; then record_args+=(-gates-override "$PROOF_GATES"); fi

README="$DIR/README.md"
# Every tier has one verdict path: one part, merged by the same code the CI
# proof job runs over many (plan §2.7).
mkdir -p "$DIR/parts/local-a1"
record_args+=(-part local -attempt 1 -out-dir "$DIR/parts/local-a1")
merge_args=(-plan "$DIR/integration-plan.json" -parts "$DIR/parts" -out "$DIR" -name "$NAME")
# A proof that stopped before `proofrun integration` ran has no plan: the
# merger then writes its failing verdict from the local part alone. A
# GPU-host-tier proof has none either: its verdict is its gpu gate's.
if [ "$TIER" = gpu ]; then
	merge_args=(-gpu-tier -parts "$DIR/parts" -out "$DIR" -name "$NAME")
elif [ -f "$DIR/integration-plan.json" ]; then
	record_args+=(-plan "$DIR/integration-plan.json")
else
	merge_args+=(-stopped)
fi
if [ -f "$DIR/ui-plan.json" ]; then record_args+=(-ui-plan "$DIR/ui-plan.json"); fi
"$PR" record "${record_args[@]}" >"$DIR/.part-record.txt" 2>&1
record_status=$?
if [ -f "$DIR/ui-plan.json" ]; then merge_args+=(-ui-plan "$DIR/ui-plan.json"); fi
"$PR" merge "${merge_args[@]}" >"$DIR/.merge.txt" 2>&1
status=$?
[ "$record_status" -eq 0 ] || status=1
[ "$status" -le 1 ] || status=1
say
say "proof: $(tail -n1 "$README") -> $README"
exit "$status"
