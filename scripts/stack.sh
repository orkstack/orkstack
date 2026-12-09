#!/usr/bin/env bash
# The whole OrkStack dev stack, up or down in one command.
#
#   scripts/stack.sh up      infra + engine + orker + UI dev server, then wait for health
#   scripts/stack.sh down    stop what up started (leaves data alone)
#   scripts/stack.sh status  what is running, and where
#
# Everything it starts is recorded in .run/: one pidfile and one log per
# process, each the leader of a process group of its own. A pidfile holds the
# pid and the process's start time (/proc/<pid>/stat), and down stops exactly
# those groups, each only while its pid still has that start time, so a pid the
# kernel has since given another process is never signalled. Then it stops any
# other process whose executable IS this worktree's bin/ork or bin/orker (read
# from /proc/<pid>/exe, never matched by name or pattern), because a stray
# Orker started by hand steals activities from every later run and looks like
# a code bug. ork and orker make themselves undumpable, which hides
# /proc/<pid>/exe from their own user, so such a stray is found only when it
# runs with process.allow_debug or predates that: a process make up never
# recorded is otherwise not found. Nothing else on the host — another
# worktree's stack, a proof, a test's binaries — is touched (AGENTS.md §11.1).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO="$PWD"
RUN_DIR="$REPO/.run"
COMPOSE=(docker compose -f "$REPO/deploy/docker-compose.yml")

# On a Linux host whose Docker bridge gateway is one of its own addresses, the
# example brokers are published there too, so a source image's container
# reaches them as host.docker.internal (deploy/docker-compose.bridge.yml).
# Docker Desktop's bridge lives in its VM, and its containers reach loopback
# already: there is nothing to add.
bridge_gateway() {
	local gw addrs
	[ "$(uname -s)" = Linux ] && command -v ip >/dev/null || return 1
	gw="$(docker network inspect bridge -f '{{range .IPAM.Config}}{{.Gateway}}{{end}}' 2>/dev/null)" || return 1
	[[ "$gw" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || return 1
	addrs="$(ip -4 -o addr show 2>/dev/null)" || return 1
	[[ "$addrs" == *" $gw/"* ]] || return 1
	printf '%s\n' "$gw"
}
if [ -z "${ORK_DEV_BRIDGE_ADDR:-}" ]; then
	ORK_DEV_BRIDGE_ADDR="$(bridge_gateway || true)"
fi
if [ -n "$ORK_DEV_BRIDGE_ADDR" ]; then
	export ORK_DEV_BRIDGE_ADDR
	COMPOSE+=(-f "$REPO/deploy/docker-compose.bridge.yml")
fi

# OBSERVABILITY=1 (make up-observability) adds the compose observability
# profile, its Collector, Loki, Tempo, Prometheus and Grafana, and points ork
# and orker at the Collector over OTLP: every signal is pushed, nothing is
# scraped, and no admin listener is opened. TASK_LOGS=1 also exports task
# logs. .run/observability records that this stack started the profile, so
# make down stops it only then (deploy/observability/README.md).
OBSERVABILITY="${OBSERVABILITY:-0}"
OBSERVABILITY_MARK="$RUN_DIR/observability"
observability_env() {
	export OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT:-http://127.0.0.1:4318}"
	export OTEL_METRICS_EXPORTER="${OTEL_METRICS_EXPORTER:-otlp}"
	export OTEL_LOGS_EXPORTER="${OTEL_LOGS_EXPORTER:-otlp}"
	export OTEL_TRACES_EXPORTER="${OTEL_TRACES_EXPORTER:-otlp}"
	export OTEL_METRIC_EXPORT_INTERVAL="${OTEL_METRIC_EXPORT_INTERVAL:-15000}"
	if [ "${TASK_LOGS:-0}" = 1 ]; then
		export ORK_ORKER_TASK_LOG_EXPORT=true
	fi
}

# Loopback, as deploy/docker-compose.yml publishes the infrastructure: the
# engine's API has no login, and only this host's own clients need it. The
# binary's own default stays every interface; ORK_HTTP_ADDR=:8080 make up asks
# for that here (CONTRIBUTING.md).
ENGINE_ADDR="${ORK_HTTP_ADDR:-127.0.0.1:8080}"
ENGINE_URL="http://127.0.0.1:${ENGINE_ADDR##*:}"
UI_PORT="${ORK_UI_PORT:-5173}"
UI_URL="http://localhost:$UI_PORT"

# The Orker's per-attempt work directory. It holds materialized artifacts and
# each activity container's workspace mount, so it must be bind-mountable BY THE
# DOCKER DAEMON, not merely writable here — and when the daemon lives in a VM
# those are different things. The Orker's own default is os.TempDir(), which on
# macOS is /var/folders/... and which colima, Lima and Rancher Desktop do not
# share into the VM: the container start then dies with "bind source path does
# not exist" on a path that plainly exists. Every one of those VMs shares the
# user's home, and the repo is under it, so .data/ is the one location that
# works everywhere without asking. `make reset` wipes it with the rest of .data.
WORK_DIR="${ORK_ORKER_WORKDIR:-$REPO/.data/work}"

# The stack authenticates by default (CONTRIBUTING.md, "The development
# stack"), as a deployment does: the engine in enforce; Dex, where people sign
# in (deploy/dex/config.yaml's users); a development issuer `dev` whose key
# pair lives under .data/identity; and two tokens test/tools/devtoken signs
# afresh at every `make up`, each living thirty days: dev-admin, which
# auth.admins lists and orkctl presents through ORK_TOKEN_FILE, and
# dev-orker, the Orker's own, bound to the orker role at main by
# auth.orkers. IDENTITY=0 runs it asserted instead: no Dex, nothing verified.
IDENTITY="${IDENTITY:-1}"
case "$IDENTITY" in
0) IDENTITY="" ;;
1) ;;
*) echo "IDENTITY is 1 (the default: the stack authenticates) or 0 (asserted), not \"$IDENTITY\"" >&2; exit 2 ;;
esac
IDENTITY_DIR="$REPO/.data/identity"
# The value examples/secret-on-memory.ork.yaml reads as env:EXAMPLE_SECRET:
# the Orker alone is started with it. It guards nothing.
EXAMPLE_SECRET="${EXAMPLE_SECRET:-example-value-guards-nothing}"
# The keys examples/orders-sqs.source.yaml presents to Moto, which takes any.
EXAMPLE_AWS_ACCESS_KEY_ID="${EXAMPLE_AWS_ACCESS_KEY_ID:-test}"
EXAMPLE_AWS_SECRET_ACCESS_KEY="${EXAMPLE_AWS_SECRET_ACCESS_KEY:-test}"
DEV_ORKER_ID="dev-orker"
# OIDC_ADDR is where Dex, the development identity provider, is published
# (test/tools/dexrun, deploy/dex/config.yaml; its issuer is
# https://$OIDC_ADDR/dex).
OIDC_ADDR="${OIDC_ADDR:-127.0.0.1:5556}"
DEX_DIR="$IDENTITY_DIR/dex"

# With IDENTITY=1 the Orker is attested by SPIRE (docs/AUTHENTICATION.md,
# "Attested Orkers"), as a deployment's would be: test/tools/spirerun runs a
# SPIRE server, an agent and spiffe-helper from the images deploy/spire-*.txt
# and deploy/spiffe-helper-image.txt pin, with the configuration the
# attestation tests use (internal/testsupport/spiretest). The helper keeps the
# Orker's JWT-SVID, its credential, and the trust domain's JWT bundle, which
# the engine's `spire` issuer reads as its keys, under $SPIRE_DIR. SPIRE=0
# gives the Orker the development issuer's token instead.
SPIRE="${SPIRE:-1}"
case "$SPIRE" in
0) SPIRE="" ;;
1) ;;
*) echo "SPIRE is 1 (the default: SPIRE attests the Orker) or 0 (a static token), not \"$SPIRE\"" >&2; exit 2 ;;
esac
[ -n "$IDENTITY" ] || SPIRE=""
SPIRE_DIR="$IDENTITY_DIR/spire"
SPIRE_AUDIENCE="orkstack-orker"
SPIRE_PREFIX="spiffe://orkstack.test/orker/"
SPIRE_ORKER_ID="spire/main/orker-0"
# ORKER_ATTESTATION is auth.orker_attestation (observe or enforce), kept in
# $ORKER_ATTESTATION_FILE once given, so a later plain `make up` boots at the
# rung the deployment's record may hold (an engine below it refuses to boot).
# examples/attested-orker.ork.yaml walks the ladder.
ORKER_ATTESTATION_FILE="$IDENTITY_DIR/orker-attestation"
if [ -n "${ORKER_ATTESTATION:-}" ]; then
	case "$ORKER_ATTESTATION" in
	observe | enforce) ;;
	*) echo "ORKER_ATTESTATION is observe or enforce, not \"$ORKER_ATTESTATION\"" >&2; exit 2 ;;
	esac
elif [ -s "$ORKER_ATTESTATION_FILE" ]; then
	ORKER_ATTESTATION="$(head -n1 "$ORKER_ATTESTATION_FILE")"
else
	ORKER_ATTESTATION="observe"
fi

# With IDENTITY=1 the Orker has a storage key of its own, as an Orker of a
# deployment must for task identity (docs/DEPLOY.md, "An Orker's own storage
# credential"): a SeaweedFS identity named for this worktree, granted the
# documented Orker policy on this stack's bucket alone (test/tools/seaweedscope)
# through the shared store's own `s3.configure`, which changes no other
# identity and not the key the engine signs with. make down removes it. A
# bucket shaped like a proof's own (internal/testsupport/s3bucket) is refused.
STORE_BUCKET="${ORK_S3_BUCKET:-orkstack-artifacts}"
STORE_CONTAINER="orkstack-seaweedfs-1"
STORE_URL="http://localhost:9000"
ORKER_STORE_SECRET="$IDENTITY_DIR/orker-store.secret"
ORKER_STORE_MARK="$RUN_DIR/orker-store-user"
# TASK_AUDIENCE is the one token audience the default namespace allows, the
# one deploy/dev/identity.ork.yaml asks for.
TASK_AUDIENCE="dev.orkstack.invalid"
# The task identity issuer the engine signs as, which Vault's JWT login
# binds (scripts/dev-seed.sh).
TASK_ISSUER="https://orkstack-dev.invalid"
# VAULT_CA is the development Vault's CA, copied from it at each `make up`
# (seed_examples): the provider vault's ca_file.
VAULT_CA="$RUN_DIR/vault-ca.pem"
# EXAMPLE_SECRET_FLOOR is the Orker's secret floor (orker.secret_allow): the
# examples' env:EXAMPLE_* values, and the policy strings of what the provider
# examples read (examples/README.md). compose.yaml's ORK_ORKER_SECRET_ALLOW
# is the same list, comma-joined.
EXAMPLE_SECRET_FLOOR=(
	"env:EXAMPLE_*"
	"aws:sts:arn:aws:iam::123456789012:role/orkstack-examples"
	"aws:ssm:/orkstack/examples/*"
	"aws:secretsmanager:orkstack/examples/*"
	"aws:kms:alias/orkstack-dev"
	"vault:auth:orkstack-examples"
	"vault:secret/data/orkstack/*"
	"vault:kv/orkstack/*"
	"vault:aws/creds/orkstack-examples"
)

# The image the mount probe uses. A small image most machines already hold, so
# the probe usually pulls nothing.
PROBE_IMAGE="${ORK_PROBE_IMAGE:-alpine:3.24}"

say() { printf '%s\n' "$*"; }
die() { printf '%s\n' "$*" >&2; exit 1; }

pidfile() { echo "$RUN_DIR/$1.pid"; }
logfile() { echo "$RUN_DIR/$1.log"; }

# proc_identity PID — what tells this process from any other that ever had its
# pid: on Linux the boot's id and the process's start time (field 22 of
# /proc/<pid>/stat, which an undumpable process still shows its own user);
# without /proc (macOS), what ps says it started at. Empty when there is no
# such process, or it is a zombie, which has ended.
proc_identity() {
	local stat state start boot
	if [ -e /proc/self/stat ]; then
		stat="$(sed -E 's/^.*\) //' "/proc/$1/stat" 2>/dev/null)" || return 0
		read -r state _ <<<"$stat" || return 0
		[ -n "$state" ] && [ "$state" != Z ] || return 0
		start="$(awk '{print $20}' <<<"$stat")"
		boot="$(cat /proc/sys/kernel/random/boot_id 2>/dev/null)"
		[ -n "$start" ] && echo "$start@$boot"
	else
		ps -o lstart= -p "$1" 2>/dev/null | tr -s ' ' | tr ' ' '_'
	fi
	return 0
}

# recorded NAME — the pid NAME's pidfile records, when that pid is still the
# process it recorded: the same identity. Nothing otherwise, and nothing for a
# pidfile that holds no identity (one an earlier release wrote) or a pid that
# is not a positive number: what cannot be confirmed is never signalled.
recorded() {
	local pf pid ident
	pf="$(pidfile "$1")"
	[ -f "$pf" ] || return 1
	read -r pid ident <"$pf" || true
	[[ "${pid:-}" =~ ^[1-9][0-9]*$ ]] || return 1
	[ -n "${ident:-}" ] || return 1
	[ "$(proc_identity "$pid")" = "$ident" ] || return 1
	echo "$pid"
}

# worktree_binary_pids — the pids whose executable is this worktree's
# bin/ork or bin/orker, by identity: /proc/<pid>/exe resolved and compared
# exactly, so bin/orkctl, another worktree's binaries and a proof's
# proof/<name>/bin never match.
# Without /proc (macOS), ps's comm column is the executable's full path for a
# process started by its absolute path, and is compared just as exactly.
worktree_binary_pids() {
	local p exe pid
	if [ -e /proc/self/exe ]; then
		for p in /proc/[0-9]*; do
			exe="$(readlink "$p/exe" 2>/dev/null)" || continue
			exe="${exe% (deleted)}"
			case "$exe" in
			"$REPO/bin/ork" | "$REPO/bin/orker") echo "${p#/proc/}" ;;
			esac
		done
		return 0
	fi
	ps -axo pid=,comm= 2>/dev/null | while read -r pid exe; do
		case "$exe" in
		"$REPO/bin/ork" | "$REPO/bin/orker") echo "$pid" ;;
		esac
	done
}

# alive NAME — true when the recorded process is still running: its pid, with
# the start time recorded with it.
alive() { recorded "$1" >/dev/null; }

# start NAME CMD... — run in the background, record pid and log, and confirm
# it is still alive a moment later. A process that exits during startup (the
# Orker losing a race to dial Temporal is the one seen in practice) must not
# be reported as started: "up" then lies, and the missing worker shows up much
# later as a run that never leaves RUNNING.
start() {
	local name="$1"
	shift
	if alive "$name"; then
		say "  $name already running (pid $(recorded "$name"))"
		return 0
	fi
	mkdir -p "$RUN_DIR"
	local attempt pid ident
	for attempt in 1 2 3; do
		# Its own session and process group, so stop reaches what it spawns
		# (bun's vite) and nothing else. A background job of this
		# non-interactive shell is never a group leader, so setsid does not
		# fork and $! is the new group's leader. Without setsid (macOS) the
		# process shares this shell's group and stop signals its pid alone.
		if command -v setsid >/dev/null 2>&1; then
			setsid "$@" >"$(logfile "$name")" 2>&1 &
		else
			"$@" >"$(logfile "$name")" 2>&1 &
		fi
		pid=$!
		ident=""
		for _ in 1 2 3 4 5; do
			ident="$(proc_identity "$pid")"
			[ -z "$ident" ] && kill -0 "$pid" 2>/dev/null || break
			sleep 0.1
		done
		if [ -z "$ident" ] && kill -0 "$pid" 2>/dev/null; then
			# Running, but what would tell it apart later cannot be read: this
			# shell's own child, signalled at once, never left unrecorded.
			say "  $name started but its identity cannot be read (attempt $attempt/3); stopping it"
			kill -KILL "$pid" 2>/dev/null || true
		elif [ -n "$ident" ]; then
			echo "$pid $ident" >"$(pidfile "$name")"
			sleep 2
			if alive "$name"; then
				say "  $name started (pid $pid), log $(logfile "$name")"
				return 0
			fi
			# Still the process it started but not up: it goes, with its group
			# when it leads one, and only while it is confirmed. One that has
			# ended took its record with it; what its group left is not touched.
			if [ "$(proc_identity "$pid")" = "$ident" ]; then
				if [ "$(ps -o pgid= -p "$pid" 2>/dev/null | tr -d ' ')" = "$pid" ]; then
					kill -KILL -- "-$pid" 2>/dev/null || true
				else
					kill -KILL "$pid" 2>/dev/null || true
				fi
			fi
		fi
		say "  $name exited during startup (attempt $attempt/3)"
		sed -n '$p' "$(logfile "$name")" | sed 's/^/    /'
	done
	rm -f "$(pidfile "$name")"
	die "$name would not stay up; full log at $(logfile "$name")"
}

# stop NAME — terminate the recorded process group politely, then firmly,
# and signal it only while it is confirmed to be what make up started. Its
# leader still has the identity recorded with it (recorded), or, once the
# leader has ended, the group it led still has members: a pid that names a
# live group is never given to a new process, so that group is still the one
# make up started. A pid the kernel has given another process, a pidfile that
# records no identity, and a pid that is not a positive number are left
# alone. The Orker is given 15 minutes: its 60 s stop grace, then the
# hand-back of what still runs (docs/DEPLOY.md, "Stop timeouts"); an idle one
# exits at once.
stop() {
	local name="$1" pf pid ident group="" ticks=40 gone=""
	[ "$name" = orker ] && ticks=3600
	pf="$(pidfile "$name")"
	[ -f "$pf" ] || return 0
	read -r pid ident <"$pf" || true
	if recorded "$name" >/dev/null; then
		if [ "$(ps -o pgid= -p "$pid" 2>/dev/null | tr -d ' ')" = "$pid" ]; then
			group=1
		fi
	elif command -v setsid >/dev/null 2>&1 && [[ "${pid:-}" =~ ^[1-9][0-9]*$ ]] && [ -n "${ident:-}" ] &&
		[ -z "$(proc_identity "$pid")" ] && kill -0 -- "-$pid" 2>/dev/null; then
		# Its leader, which setsid made a group leader, has ended and the group
		# it led still has members (bun's vite): still what make up started,
		# since a pid that names a live group is never given to another
		# process. Without setsid (macOS) the recorded pid led no group.
		group=1
	else
		say "  $name is not running (its recorded pid is gone, now another process's, or unconfirmed; left alone)"
		rm -f "$pf"
		return 0
	fi
	stop_signal "$name" "$pid" "$group" TERM
	for _ in $(seq 1 "$ticks"); do
		stop_confirmed "$name" "$pid" "$group" || { gone=1; break; }
		sleep 0.25
	done
	if [ -z "$gone" ]; then
		stop_signal "$name" "$pid" "$group" KILL
		for _ in $(seq 1 20); do
			stop_confirmed "$name" "$pid" "$group" || { gone=1; break; }
			sleep 0.25
		done
	fi
	if [ -z "$gone" ]; then
		say "  $name still runs after SIGKILL (pid $pid); its pidfile is kept"
		return 1
	fi
	say "  $name stopped (pid $pid)"
	rm -f "$pf"
}

# stop_confirmed NAME PID GROUP — what stop may still signal is the process it
# recorded: its leader with the recorded identity, or, for a group whose
# leader has ended, that group while it has members (no process can hold the
# leader's pid meanwhile).
stop_confirmed() {
	recorded "$1" >/dev/null && return 0
	[ -n "$3" ] && [ -z "$(proc_identity "$2")" ] && kill -0 -- "-$2" 2>/dev/null
}

# stop_signal NAME PID GROUP SIG — SIG to the recorded group, or to its pid
# alone, and only while stop_confirmed says it is still the one recorded.
stop_signal() {
	stop_confirmed "$1" "$2" "$3" || return 0
	if [ -n "$3" ]; then
		kill "-$4" -- "-$2" 2>/dev/null || true
	else
		kill "-$4" "$2" 2>/dev/null || true
	fi
}

# wait_for LABEL SECONDS CMD... — poll until the command succeeds.
wait_for() {
	local label="$1" seconds="$2"
	shift 2
	for _ in $(seq 1 $((seconds * 2))); do
		if "$@" >/dev/null 2>&1; then
			say "  $label ready"
			return 0
		fi
		sleep 0.5
	done
	die "timed out waiting for $label (see $RUN_DIR/*.log)"
}

# check_workdir_mountable — warn when the daemon cannot bind-mount WORK_DIR.
#
# Every activity container bind-mounts its workspace out of the Orker's work
# directory, so that directory has to exist INSIDE the daemon's world. When the
# daemon runs in a VM it sees only the paths that VM shares, and Docker reports
# an unshared path as "bind source path does not exist" — which reads like a
# missing file and sends you looking in the wrong place entirely. Better to say
# it here, once, at startup, than to have it surface as a failed task twenty
# minutes into a run.
#
# Never fatal: ork and the UI dev server start without Docker; only task
# execution needs it.
check_workdir_mountable() {
	command -v docker >/dev/null 2>&1 || return 0
	docker info >/dev/null 2>&1 || return 0
	# Do not pull. A machine that can run a containerized task already has an
	# image, and `make up` should not reach for the network to check a path.
	docker image inspect "$PROBE_IMAGE" >/dev/null 2>&1 || {
		say "  work dir $WORK_DIR (mount probe skipped: $PROBE_IMAGE not present locally)"
		return 0
	}
	local probe="$WORK_DIR/.mount-probe"
	mkdir -p "$probe"
	if docker run --rm --mount "type=bind,src=$probe,dst=/probe,readonly" \
		"$PROBE_IMAGE" true >/dev/null 2>&1; then
		rmdir "$probe" 2>/dev/null || true
		say "  work dir $WORK_DIR (daemon can bind-mount it)"
		return 0
	fi
	rmdir "$probe" 2>/dev/null || true
	say ""
	say "  WARNING: the docker daemon cannot bind-mount $WORK_DIR."
	say "  Every task will fail with"
	say "  \"bind source path does not exist\" even though the path is right here."
	say "  The daemon runs in a VM that does not share this path. Point"
	say "  ORK_ORKER_WORKDIR at a directory the VM does share — on macOS that is"
	say "  normally somewhere under \$HOME — and run 'make up' again."
	say "  colima: 'colima ssh -- mount | grep virtiofs' lists what it shares."
	say ""
}

# local_activity_catalog — the ORK_ACTIVITY_CATALOG document for this machine.
#
# §4.6 of the OCI Activity Contract puts this decision here: `make -C images push`
# pushes each first-party activity to localhost:5001/orkstack/activity-<name>:dev
# and the dev stack points ORK_ACTIVITY_CATALOG at that registry. The
# BUILT-IN catalog keeps naming the published ghcr.io references, which is what
# a real deployment must resolve; the local stack overrides it rather than the
# default weakening to something that only exists on a developer's laptop.
#
# It prints nothing when the images are not in the local registry, so the
# engine falls back to the published defaults and an apply of `uses: shell`
# fails loudly at apply time (§4.3) instead of silently running something else.
local_activity_catalog() {
	local registry="${ORK_LOCAL_REGISTRY:-localhost:5001}" name doc=""
	for name in $(make -s -C "$REPO/images" print-activities); do
		curl -sfo /dev/null \
			-H 'Accept: application/vnd.oci.image.index.v1+json' \
			"http://$registry/v2/orkstack/activity-$name/manifests/dev" || return 0
		doc="$doc  $name: $registry/orkstack/activity-$name:dev
"
	done
	printf 'activities:\n%s' "$doc"
}

# local_source_catalog — the ORK_SOURCE_CATALOG document for this machine: the
# first-party source names at the source images `make -C images push` pushed,
# or nothing when they are not there, so `uses: nats` falls back to ghcr.io
# and says so, as local_activity_catalog does for `uses: shell`.
local_source_catalog() {
	local registry="${ORK_LOCAL_REGISTRY:-localhost:5001}" image
	for image in source-nats source-sqs; do
		curl -sfo /dev/null \
			-H 'Accept: application/vnd.oci.image.index.v1+json' \
			"http://$registry/v2/orkstack/$image/manifests/dev" || return 0
	done
	printf 'sources:\n  nats: %s\n  nats-jetstream: %s\n  sqs: %s\n' \
		"$registry/orkstack/source-nats:dev" "$registry/orkstack/source-nats:dev" "$registry/orkstack/source-sqs:dev"
}

# wants_admin_addr — true when the operator exported anything that turns
# telemetry on (any OTEL_* variable, or ORK_ADMIN_ADDR itself). Only then does
# the generated config file gain a telemetry.admin_addr entry: a zero-config
# `make up` (nothing OTEL_*, no ORK_ADMIN_ADDR) must write a file that says
# nothing about telemetry at all, so its boot log and its absent admin
# listener stay byte-identical to before this file existed (docs/DEPLOY.md
# §7's zero-config promise, proven by scripts/proof-observability.sh's
# "zero-config control" phase).
wants_admin_addr() {
	[ -n "${ORK_ADMIN_ADDR:-}" ] && return 0
	# The observability profile is pushed to; it needs no listener.
	[ "$OBSERVABILITY" = 1 ] && return 1
	env | grep -q '^OTEL_' && return 0
	return 1
}

# build_probe_image — the Orker's reach probe image (docs/DEPLOY.md, "Source
# hosts"): deploy/Dockerfile's orker target around a static build of this
# tree's Orker, labelled with the commit bin/orker reports, pushed to the local
# registry and printed by digest. An Orker built from source has no release
# image to probe with, and hosts no event source without one of its own
# commit. bin/orker itself links the C library, which the distroless image
# lacks, so the image gets a CGO_ENABLED=0 build of the same commit.
build_probe_image() {
	local registry="${ORK_LOCAL_REGISTRY:-localhost:5001}" arch commit built ctx ref pinned
	commit="$("$REPO/bin/orker" --version | sed -n 's/^commit:[[:space:]]*//p')"
	case "$commit" in
	"" | unknown) die "bin/orker reports no commit, so no reach probe image can be shown to be its own" ;;
	esac
	# Called in a command substitution, where set -e does not reach: every
	# step says when it fails.
	arch="$(go env GOARCH)" && [ -n "$arch" ] || die "go env GOARCH named no architecture"
	ctx="$(mktemp -d)" && [ -d "$ctx" ] || die "no temporary directory for the reach probe image"
	trap 'rm -rf -- "$ctx"' RETURN
	mkdir -p "$ctx/dist/bin/linux-$arch" && cp "$REPO/LICENSE" "$ctx/LICENSE" ||
		die "the reach probe image's context was not written in $ctx"
	(cd "$REPO" && CGO_ENABLED=0 GOOS=linux go build -o "$ctx/dist/bin/linux-$arch/orker" ./cmd/orker) ||
		die "the reach probe's orker did not build"
	built="$("$ctx/dist/bin/linux-$arch/orker" --version | sed -n 's/^commit:[[:space:]]*//p')"
	[ "$built" = "$commit" ] || die "the reach probe's orker reports commit $built, bin/orker $commit"
	ref="$registry/orkstack/orker-probe:dev"
	docker build --quiet --provenance=false -f "$REPO/deploy/Dockerfile" --target orker \
		--build-arg "BUILD=$commit" -t "$ref" "$ctx" >/dev/null || die "the reach probe image did not build"
	docker push --quiet "$ref" >/dev/null || die "pushing $ref failed"
	pinned="$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$ref" |
		grep -m1 "^$registry/orkstack/orker-probe@sha256:")" || die "$ref has no digest in $registry after its push"
	printf '%s\n' "$pinned"
}

# write_run_config BACKEND WORKDIR HTTP_ADDR WS_ORIGINS CATALOG [PROBE_IMAGE] —
# renders .run/orkstack.yaml from exactly the values `up` computes (backend,
# workdir, http_addr, ws_allowed_origins — empty unless exported, which is the
# engine's same-origin default — the local activity catalog, and, with
# identity on, the reach probe image that makes the Orker a source host), plus
# telemetry.admin_addr when wants_admin_addr says so.
# Both binaries are started against this one file with --config; the
# ambient environment still wins over anything it sets
# (config.Document.Apply's precedence — docs/DEPLOY.md §1), so a variable
# exported by hand behaves exactly as it did before this file existed.
write_run_config() {
	local backend="$1" workdir="$2" http_addr="$3" ws_origins="$4" catalog="$5" probe_image="${6:-}"
	mkdir -p "$RUN_DIR"
	# engine.ws_allowed_origins is a KindList leaf (internal/config/config.go):
	# the file wants an actual YAML sequence, not the comma-joined string the
	# ORK_WS_ALLOWED_ORIGINS environment variable itself takes — Load renders
	# a YAML list back to that same comma-joined form once loaded, so the two
	# spellings carry identical meaning, just not the same syntax.
	local ws_yaml_list="[]"
	if [ -n "$ws_origins" ]; then
		ws_yaml_list="[$(printf '%s' "$ws_origins" | sed 's/,/, /g')]"
	fi
	{
		echo "# Generated by scripts/stack.sh — edit the environment or the script,"
		echo "# not this file; 'make up' overwrites it every time."
		echo "storage:"
		echo "  backend: $backend"
		# The development store's key. No binary falls back to one, and the
		# engine reads its definitions from the store whatever the backend.
		echo "  s3:"
		if [ -n "$IDENTITY" ]; then
			# The engine's key, and the Orker's own (grant_orker_store_key).
			echo "    access_key: {ork: orkstack, orker: $(orker_store_user)}"
			echo "    secret_key: {ork: orkstack-secret, orker: {file: $ORKER_STORE_SECRET}}"
		else
			echo "    access_key: orkstack"
			echo "    secret_key: orkstack-secret"
		fi
		echo "orker:"
		echo "  workdir: $workdir"
		# A minute's stop grace, so `make down` lets a running task finish
		# briefly and never waits a day; stop() gives the Orker 15 minutes.
		echo "  stop:"
		echo "    grace: 60s"
		if [ -n "$IDENTITY" ]; then
			echo "  engine:"
			echo "    url: $ENGINE_URL"
			echo "    auth:"
			echo "      method: token_file"
			if [ -n "$SPIRE" ]; then
				# The JWT-SVID spiffe-helper rewrites as it rotates; the Orker
				# reads it at every request. Its id is the SVID's path under
				# the issuer's prefix.
				echo "      token_file: $SPIRE_DIR/out/svid.jwt"
				echo "      attestor: spiffe"
			else
				echo "      token_file: $IDENTITY_DIR/orker.token"
			fi
			echo "  id: $([ -n "$SPIRE" ] && echo "$SPIRE_ORKER_ID" || echo "$DEV_ORKER_ID")"
		fi
		# A pin host, so examples/pinned-checkout.ork.yaml runs here as shipped.
		echo "  pins:"
		echo "    max_concurrent: 1"
		# The development Temporal asks its clients for no credential, so the
		# Orker hosts services only if told that is accepted (D6; AGENTS.md §6).
		# It says so in its log at every boot. Never in a deployment's config.
		echo "  services:"
		echo "    allow_open_cluster: true"
		if [ -n "$probe_image" ]; then
			# A source host, for two instances at a time
			# (docs/EVENT_SOURCES.md). A development host's firewall lets a
			# service's network reach other containers, which is the host's
			# doing; accepted here as in so many words, never in a deployment.
			echo "    allow_container_reach: true"
			echo "    probe_image: \"$probe_image\""
			echo "  event_sources:"
			echo "    max_instances: 2"
		fi
		# examples/secret-on-memory.ork.yaml reads env:EXAMPLE_SECRET, which
		# the Orker is started with; the floor admits that prefix and, with
		# identity on, what the provider examples read through the providers
		# namespace's grants (examples/automation/providers.ork.yaml), each by
		# its policy string (docs/PROVIDERS.md). A floor names only schemes
		# the Orker resolves, so the two providers' are listed too.
		local entry
		if [ -n "$IDENTITY" ]; then
			echo "  secret_schemes: [env, file, aws, vault]"
			echo "  secret_allow:"
			for entry in "${EXAMPLE_SECRET_FLOOR[@]}"; do
				echo "    - \"$entry\""
			done
		else
			echo "  secret_allow:"
			echo "    - env:EXAMPLE_*"
		fi
		# The development stack delivers webhooks to local stubs.
		echo "webhooks:"
		echo "  allowed_networks: [127.0.0.0/8, \"::1/128\"]"
		echo "engine:"
		echo "  http_addr: \"$http_addr\""
		echo "  ws_allowed_origins: $ws_yaml_list"
		# Run retention, enforced, and the artifact GC deleting what retired
		# runs held, as a deployment would run them; the product's default
		# keeps both off. A pass a minute, so a short run retention (the
		# retention example's namespace) is seen within minutes; the
		# maximum, a day, is set once the engine answers (below).
		echo "  cleanup:"
		echo "    enabled: true"
		echo "    interval: 1m"
		echo "    artifact_gc: delete"
		if [ -n "$catalog" ]; then
			printf '%s\n' "$catalog"
		fi
		if [ -n "$probe_image" ]; then
			# Event sources run only on a release (docs/EVENT_SOURCES.md):
			# every `make up` is the release `dev`, promoted once the Orker
			# has registered, so a rebuilt binary keeps its runs' release.
			echo "deployment:"
			echo "  build_id: dev"
			echo "event_sources:"
			echo "  enabled: true"
		fi
		if [ -n "$IDENTITY" ]; then
			echo "auth:"
			echo "  mode: enforce"
			echo "  admins:"
			echo "    - claims:dev:sub=dev-admin"
			echo "    - group:people:dev-admins"
			echo "  orkers:"
			echo "    - subject: claims:dev:sub=$DEV_ORKER_ID"
			echo "      pool: main"
			if [ -n "$SPIRE" ]; then
				# Every SPIFFE ID under main/ is an Orker of pool main,
				# attested by SPIRE; at enforce, only such an Orker holds
				# the Orker-only permissions there.
				echo "    - subject: claims:spire:sub=${SPIRE_PREFIX}main/*"
				echo "      pool: main"
				echo "      attested: spiffe"
			fi
			echo "  issuers:"
			echo "    dev:"
			echo "      issuer: orkstack-dev"
			echo "      kind: service"
			echo "      dedicated: true"
			echo "      audiences:"
			echo "        - orkstack"
			echo "      algorithms:"
			echo "        - ES256"
			echo "      max_lifetime: 720h"
			echo "      orker_id_claim: orker_id"
			echo "      jwks_file: $IDENTITY_DIR/dev-issuer.jwks.json"
			if [ -n "$SPIRE" ]; then
				# The development SPIRE: its keys are the JWT bundle
				# spiffe-helper writes.
				echo "    spire:"
				echo "      issuer: https://spire.orkstack.test"
				echo "      kind: service"
				echo "      attests: spiffe"
				echo "      spiffe_id_prefix: $SPIRE_PREFIX"
				echo "      dedicated: true"
				echo "      audiences:"
				echo "        - $SPIRE_AUDIENCE"
				echo "      algorithms:"
				echo "        - ES256"
				echo "      max_lifetime: 10m"
				echo "      jwks_file: $SPIRE_DIR/out/bundle.json"
			fi
			# People sign in to the UI and orkctl at Dex (the development
			# identity provider, deploy/dex/config.yaml's users).
			echo "    people:"
			echo "      issuer: https://$OIDC_ADDR/dex"
			echo "      kind: user"
			echo "      audiences:"
			echo "        - orkstack-web"
			echo "        - orkctl"
			echo "      algorithms:"
			echo "        - RS256"
			echo "      username_claim: email"
			echo "      require_verified_email: true"
			echo "      groups_claim: groups"
			echo "      max_lifetime: 2h"
			echo "      ca_file: $DEX_DIR/tls/ca.pem"
			echo "      login:"
			echo "        client_id: orkstack-web"
			echo "        client_secret:"
			echo "          source: file:$DEX_DIR/web-client.secret"
			echo "        cli_client_id: orkctl"
			echo "        device_flow: true"
			echo "        scopes:"
			echo "          - openid"
			echo "          - email"
			echo "          - groups"
			# Dex issues a refresh token only when the login asks for it.
			echo "          - offline_access"
			echo "  public_url: $UI_URL"
			if [ -n "$SPIRE" ]; then
				echo "  orker_attestation: $ORKER_ATTESTATION"
			fi
			echo "  signin:"
			echo "    key_files:"
			echo "      - $IDENTITY_DIR/signin.key"
			# enforce needs an engine signing key: it signs what one engine
			# hands another, and the task identity issuer's tokens. The
			# issuer is a name nothing resolves, so the engine serves its
			# discovery itself, on its own address, and never asks the issuer
			# for it. Nothing here caches the keys, so a new one signs at
			# once. The Orker's storage key is its own and scoped, so an
			# unscoped one is refused, as a deployment's default.
			echo "identity:"
			echo "  issuer: $TASK_ISSUER"
			echo "  serve_discovery: true"
			echo "  signing:"
			echo "    key_files:"
			echo "      - $IDENTITY_DIR/engine-signing.key"
			echo "    algorithm: ES256"
			echo "    activation_delay: 0s"
			echo "    verify_published: false"
			# Moto, the stack's stand-in for AWS, as the provider aws, and
			# the development Vault, over its own TLS, as the provider vault
			# (scripts/dev-seed.sh seeds both). Payload encryption is on with
			# two keys allowed: the one each encrypted example's namespace
			# selects (examples/automation/encrypted.ork.yaml,
			# examples/automation/encrypted-vault.ork.yaml). No namespace
			# selects a key until its document is applied, so every other run
			# stays in plaintext.
			echo "providers:"
			echo "  aws:"
			echo "    type: aws"
			echo "    region: us-east-1"
			echo "    sts_endpoint: http://127.0.0.1:4566"
			echo "    endpoint: http://127.0.0.1:4566"
			echo "  vault:"
			echo "    type: vault"
			echo "    address: https://127.0.0.1:8200"
			echo "    audience: vault.orkstack.invalid"
			echo "    ca_file: $VAULT_CA"
			echo "    kv2_mounts:"
			echo "      - secret"
			echo "payload_encryption:"
			echo "  enabled: true"
			echo "  engine_key_files:"
			echo "    - $IDENTITY_DIR/engine-payload.key"
			echo "  allowed_keys:"
			echo "    - \"aws arn:aws:iam::123456789012:role/orkstack-dev-payload-keys alias/orkstack-dev\""
			echo "    - \"vault orkstack-payload-keys transit/orkstack-dev\""
		fi
		if wants_admin_addr; then
			echo "telemetry:"
			echo "  admin_addr: {ork: \"127.0.0.1:9464\", orker: \"127.0.0.1:9465\"}"
		fi
	} >"$RUN_DIR/orkstack.yaml"
}

# seed_examples gives the stack's NATS, Moto and Vault what the examples read
# (scripts/dev-seed.sh). The stack runs without them, so a seed that fails is
# reported, with how to run it again, and does not stop `make up`.
seed_examples() {
	say "== example brokers and providers (NATS, Moto, Vault) =="
	local log
	mkdir -p "$RUN_DIR"
	log="$(logfile example-services)"
	if ! "${COMPOSE[@]}" up -d --wait nats moto vault >"$log" 2>&1; then
		tail -n 5 "$log" | sed 's/^/    /'
		say "  WARNING: NATS, Moto or Vault is not healthy ($log; docker compose -f deploy/docker-compose.yml ps);"
		say "  the event-source and provider examples need them: scripts/dev-seed.sh seeds them once they are up"
		return 0
	fi
	# Vault serves TLS with a CA it makes at each start: the seed, the
	# engine and the Orker trust the copy taken here. Its JWT login trusts
	# the engine's signing key, which identity's setup published.
	# A copy from an earlier start names a CA this Vault no longer serves:
	# it is removed first, and the new one moved into place whole.
	rm -f "$VAULT_CA"
	if ! "${COMPOSE[@]}" exec -T vault cat /vault/file/vault-ca.pem >"$VAULT_CA.tmp" 2>>"$log" || [ ! -s "$VAULT_CA.tmp" ]; then
		rm -f "$VAULT_CA.tmp"
		[ -z "$IDENTITY" ] || die "Vault's CA could not be read ($log): the engine and the Orker declare Vault as a provider and trust that CA"
		say "  WARNING: Vault's CA could not be read ($log); the Vault examples need it: make up again"
		return 0
	fi
	mv "$VAULT_CA.tmp" "$VAULT_CA"
	local pubkey=""
	if [ -n "$IDENTITY" ]; then
		pubkey="$IDENTITY_DIR/engine-signing.pub.pem"
	fi
	if ! ORK_DEV_VAULT_CACERT="$VAULT_CA" ORK_DEV_VAULT_JWT_PUBKEY="$pubkey" ORK_DEV_VAULT_MOTO_URL=http://moto:5000 \
		ORK_DEV_IDENTITY_ISSUER="$TASK_ISSUER" "$REPO/scripts/dev-seed.sh" | sed 's/^dev-seed: /  /'; then
		# With identity on, the provider examples are what this stack
		# declares: a seed that failed leaves them failing at run time.
		[ -z "$IDENTITY" ] || die "seeding failed: run scripts/dev-seed.sh to see why"
		say "  WARNING: seeding failed; run scripts/dev-seed.sh again to see why"
	fi
}

cmd_up() {
	if [ "$OBSERVABILITY" = 1 ]; then
		say "== infrastructure (Temporal, SeaweedFS) and the observability profile =="
		"${COMPOSE[@]}" --profile observability up -d --wait
		mkdir -p "$RUN_DIR"
		: >"$OBSERVABILITY_MARK"
		observability_env
		[ "${TASK_LOGS:-0}" = 1 ] && say "  task logs are exported too (TASK_LOGS=1): everything a task prints reaches Loki"
	else
		say "== infrastructure (Temporal, SeaweedFS, NATS, Moto, Vault) =="
		"${COMPOSE[@]}" up -d
	fi
	wait_for "temporal" 60 docker exec orkstack-temporal-1 \
		temporal operator cluster health --address 127.0.0.1:7233
	# The bucket, not just the port: on an empty volume the store serves S3 for
	# seconds before it creates its -bucket, and the engine and the Orker each
	# exit in that gap (deploy/docker-compose.yml).
	wait_for "object store (SeaweedFS)" 60 curl -fs -o /dev/null --head --aws-sigv4 aws:amz:us-east-1:s3 --user orkstack:orkstack-secret http://localhost:9000/orkstack-artifacts

	say "== binaries =="
	make build >/dev/null
	say "  bin/ork bin/orker bin/orkctl"
	if [ -n "$IDENTITY" ]; then
		setup_identity
		grant_orker_store_key
	fi
	# After identity's setup: Vault's JWT login trusts the key it publishes.
	seed_examples

	say "== engine and orker =="
	# Both processes get the SAME artifact backend. The engine archives runs
	# and stores the orkflow catalogue through it, the Orker writes task
	# artifacts through it, and the default is local (./.data/artifacts). Set
	# it on one process only and the stack splits its brain: artifacts in
	# the object store, archived runs on local disk, and `make reset` wiping the volume
	# leaves runs that a fresh engine still lists.
	local backend="${ORK_ARTIFACT_BACKEND:-s3}"
	# The browser talks to one origin. Here that is the UI dev server, which
	# proxies the Connect calls, /v1/ and the WebSockets to the engine with the
	# browser's Host header intact (ui/vite.config.ts), so the engine sees each
	# socket's Origin match its Host and admits it under its same-origin
	# default, exactly as it admits the UI it serves itself. Nothing is allowed
	# beyond that unless ORK_WS_ALLOWED_ORIGINS is exported.
	local ws_origins="${ORK_WS_ALLOWED_ORIGINS:-}"
	local catalog="${ORK_ACTIVITY_CATALOG:-$(local_activity_catalog)}"
	if [ -z "$catalog" ]; then
		say "  no first-party activity images in the local registry;"
		say "  'uses: shell' will resolve against ghcr.io — run 'make -C images push'"
	fi
	local sources="${ORK_SOURCE_CATALOG:-$(local_source_catalog)}"
	if [ -z "$sources" ]; then
		say "  no first-party source images in the local registry;"
		say "  'uses: nats' will resolve against ghcr.io — run 'make -C images push'"
	else
		catalog="${catalog:+$catalog
}$sources"
	fi
	mkdir -p "$WORK_DIR"
	check_workdir_mountable
	# Event sources need callers authenticated, so only identity's stack
	# hosts them.
	local probe_image=""
	if [ -n "$IDENTITY" ]; then
		probe_image="$(build_probe_image)" || exit 1
		say "  reach probe image $probe_image"
	else
		say "  IDENTITY=0: no event sources, which need callers authenticated"
	fi
	write_run_config "$backend" "$WORK_DIR" "$ENGINE_ADDR" "$ws_origins" "$catalog" "$probe_image"
	if [ -n "$IDENTITY" ]; then
		# The Orker asks the engine who its credential is at boot, so the
		# engine comes first.
		start ork "$REPO/bin/ork" --config "$RUN_DIR/orkstack.yaml"
		wait_for "engine api" 60 "$REPO/bin/orkctl" --server "$ENGINE_URL" orkflow list
		EXAMPLE_SECRET="$EXAMPLE_SECRET" EXAMPLE_AWS_ACCESS_KEY_ID="$EXAMPLE_AWS_ACCESS_KEY_ID" \
			EXAMPLE_AWS_SECRET_ACCESS_KEY="$EXAMPLE_AWS_SECRET_ACCESS_KEY" start orker "$REPO/bin/orker" --config "$RUN_DIR/orkstack.yaml"
	else
		EXAMPLE_SECRET="$EXAMPLE_SECRET" EXAMPLE_AWS_ACCESS_KEY_ID="$EXAMPLE_AWS_ACCESS_KEY_ID" \
			EXAMPLE_AWS_SECRET_ACCESS_KEY="$EXAMPLE_AWS_SECRET_ACCESS_KEY" start orker "$REPO/bin/orker" --config "$RUN_DIR/orkstack.yaml"
		start ork "$REPO/bin/ork" --config "$RUN_DIR/orkstack.yaml"
		wait_for "engine api" 60 "$REPO/bin/orkctl" --server "$ENGINE_URL" orkflow list
	fi
	# DescribeOrker is an activity the engine schedules onto the Orker's queue
	# (docs/OCI_ACTIVITY_CONTRACT.md §6.5), so a live count answers only when the Orker is actually
	# polling. A liveness check on the process alone would pass with an Orker
	# that dialled Temporal, failed, and is sitting there useless.
	#
	# The COUNT is what is waited on, not the command's exit status: ListPools
	# narrows rather than refuses, so it exits 0 for a pool with no Orker at
	# all.
	wait_for "orker (via the engine's DescribeOrker probe)" 60 \
		bash -c "\"$REPO/bin/orkctl\" --server \"$ENGINE_URL\" pool list --json | grep -q '\"liveOrkerCount\": [1-9]'"
	# A day's maximum run retention, which every namespace that sets none
	# inherits (docs/DEPLOY.md, "Run retention"). Setting it again changes
	# nothing.
	"$REPO/bin/orkctl" --server "$ENGINE_URL" admin retention set 24h --yes >"$RUN_DIR/retention.log" 2>&1 ||
		{ cat "$RUN_DIR/retention.log" >&2; die "the maximum run retention was not set"; }
	say "  finished runs are kept a day, then retired; the artifact GC deletes what they alone held"
	if [ -n "$IDENTITY" ]; then
		# The default namespace's tasks may ask for one audience. It is asked
		# for only when the policy lacks it: an update that changes nothing
		# stores default's document, and its policy then can no longer be
		# read or written.
		if ! "$REPO/bin/orkctl" --server "$ENGINE_URL" namespace get default -j 2>/dev/null |
			jq -e --arg a "$TASK_AUDIENCE" '(.namespace.identity.audiences // []) | index($a) != null' >/dev/null 2>&1; then
			"$REPO/bin/orkctl" --server "$ENGINE_URL" namespace update default --audience "$TASK_AUDIENCE" >/dev/null ||
				die "the default namespace was not given the task audience $TASK_AUDIENCE"
		fi
		say "  the default namespace's tasks may hold an identity for $TASK_AUDIENCE"
		# The release every run of this stack is pinned to; its Orker has
		# registered, so the promotion has something to carry it.
		# Asked until the cluster knows the release; a refusal that lasts is
		# shown as the engine gave it. Promoting it again changes nothing.
		local promoted=""
		for _ in $(seq 1 60); do
			if "$REPO/bin/orkctl" --server "$ENGINE_URL" release promote dev --yes >"$RUN_DIR/promote.log" 2>&1; then
				promoted=1
				break
			fi
			sleep 1
		done
		[ -n "$promoted" ] || { cat "$RUN_DIR/promote.log" >&2; die "the release dev was not promoted"; }
		say "  release dev is current; the Orker hosts event sources"
	fi

	say "== ui (dev server) =="
	if [ ! -d "$REPO/ui/node_modules" ]; then
		say "  installing ui dependencies"
		(cd "$REPO/ui" && bun install >/dev/null)
	fi
	# ORK_SERVER names the engine the dev server proxies to, as it does for
	# orkctl.
	start ui env ORK_SERVER="$ENGINE_URL" \
		bash -c "cd '$REPO/ui' && exec bun run dev --port $UI_PORT --strictPort"
	wait_for "ui" 90 curl -sf -o /dev/null "$UI_URL/orkflows"

	# The browser's own handshake, made the way the browser makes it: to the
	# dev server, from its origin, so the probe crosses the dev server's proxy
	# to the engine as the run page's socket does. Serving a page proves
	# nothing about the socket that page opens: the UI can render perfectly
	# while every run sits there never going live. The probe's run does not
	# exist, so an accepted upgrade answers 404; a refused one answers 403.
	local ws_probe
	ws_probe="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 \
		-H 'Connection: Upgrade' -H 'Upgrade: websocket' \
		-H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==' \
		-H "Origin: $UI_URL" \
		"$UI_URL/ws/runs/ork-probe-nonexistent?from_sequence=0" || true)"
	case "$ws_probe" in
	404) say "  websocket ready (through the dev server, origin $UI_URL accepted)" ;;
	401) [ -n "$IDENTITY" ] || die "the engine asked the websocket probe for a credential, and IDENTITY=0 runs it asserted"
		say "  websocket reaches the engine, which asks for a credential (the UI signs in first)" ;;
	403) die "the engine refuses the websockets the dev server proxies from $UI_URL: the proxy must pass the browser's Host through (ui/vite.config.ts); the UI would never go live" ;;
	*) die "unexpected websocket probe response through the dev server: $ws_probe" ;;
	esac
	say ""
	say "OrkStack is up."
	[ "$OBSERVABILITY" = 1 ] && say "  Grafana        http://localhost:3000  (dashboards: OrkStack, OrkStack / Run)"
	say "  UI             $UI_URL  (the dev server, with hot reload)"
	say "  Engine         $ENGINE_URL  (the API; the UI too, once built in with make ui)"
	say "  Temporal UI    http://localhost:8233"
	say "  SeaweedFS filer  http://localhost:8888  (S3 API: http://localhost:9000)"
	say ""
	say "  logs           $RUN_DIR/{ork,orker,ui}.log"
	if [ -n "$IDENTITY" ]; then
		say ""
		say "  The engine enforces. Present the development admin's token to orkctl:"
		say "    export ORK_TOKEN_FILE=$IDENTITY_DIR/admin.token"
		say "  Both tokens live thirty days; make up signs them afresh."
		say "  Or sign in at $UI_URL as dev@example.test, password \"password\" (an admin; deploy/dex/config.yaml"
		say "  lists the other users), and in a terminal with"
		say "    orkctl --server $ENGINE_URL login --issuer people --issuer-ca-file $DEX_DIR/tls/ca.pem"
		say "  A task that holds an identity, and prints its token's claims:"
		say "    orkctl --server $ENGINE_URL orkflow create deploy/dev/identity.ork.yaml"
		say "    orkctl --server $ENGINE_URL run submit dev-identity"
	fi
	say "  stop           make down"
}

# setup_identity makes the development issuer's key pair and the engine's
# signing key once, and signs the
# admin's and the Orker's tokens afresh, and exports the admin's for the
# orkctl calls this script makes.
setup_identity() {
	say "== identity (IDENTITY=0 turns it off) =="
	(cd "$REPO" && go build -o "$REPO/bin/devtoken" ./test/tools/devtoken)
	"$REPO/bin/devtoken" init -dir "$IDENTITY_DIR"
	# The sign-in key: 32 random bytes, made once.
	mkdir -p "$IDENTITY_DIR"
	if [ ! -s "$IDENTITY_DIR/signin.key" ]; then
		(umask 077 && head -c 32 /dev/urandom >"$IDENTITY_DIR/signin.key")
	fi
	# The engine's payload key, which keeps each run's key: the same, made once.
	if [ ! -s "$IDENTITY_DIR/engine-payload.key" ]; then
		(umask 077 && head -c 32 /dev/urandom >"$IDENTITY_DIR/engine-payload.key")
	fi
	start_dex
	if [ -n "$SPIRE" ]; then
		start_spire
		printf '%s\n' "$ORKER_ATTESTATION" >"$ORKER_ATTESTATION_FILE"
	fi
	"$REPO/bin/devtoken" sign -dir "$IDENTITY_DIR" -iss orkstack-dev -aud orkstack -sub dev-admin \
		-ttl 720h -out "$IDENTITY_DIR/admin.token"
	"$REPO/bin/devtoken" sign -dir "$IDENTITY_DIR" -iss orkstack-dev -aud orkstack -sub "$DEV_ORKER_ID" \
		-claim "orker_id=$DEV_ORKER_ID" -ttl 720h -out "$IDENTITY_DIR/orker.token"
	export ORK_TOKEN_FILE="$IDENTITY_DIR/admin.token"
	say "  issuer dev, tokens under $IDENTITY_DIR"
}

# DEX_CID records the container start_dex started: stop_dex stops that
# container, and no other.
DEX_CID="$RUN_DIR/dex.cid"

# start_dex runs Dex, the development identity provider, from the image
# deploy/dex-image.txt pins (pulled here when the daemon lacks it) with the
# users and clients deploy/dex/config.yaml holds, through test/tools/dexrun,
# which makes its certificate and the web client's secret under $DEX_DIR
# once. A Dex this worktree started before is stopped first.
start_dex() {
	local image out id
	(cd "$REPO" && go build -o "$REPO/bin/dexrun" ./test/tools/dexrun)
	stop_dex
	image="$(grep -v '^#' "$REPO/deploy/dex-image.txt" | grep -v '^$' | head -n1)"
	[ -n "$image" ] || die "deploy/dex-image.txt names no image"
	if ! docker image inspect "$image" >/dev/null 2>&1; then
		say "  pulling $image"
		docker pull -q "$image" >/dev/null || die "cannot pull $image"
	fi
	out="$(cd "$REPO" && "$REPO/bin/dexrun" start -dir "$DEX_DIR" -addr "$OIDC_ADDR" \
		-redirect "$UI_URL/v1/auth/callback/people")" || die "Dex did not start (bin/dexrun start)"
	id="$(printf '%s' "$out" | sed -n 's/.*"id":"\([0-9a-f]*\)".*/\1/p')"
	[ -n "$id" ] || die "bin/dexrun printed no container id: $out"
	mkdir -p "$RUN_DIR"
	printf '%s\n' "$id" >"$DEX_CID"
	say "  identity provider (Dex) at https://$OIDC_ADDR/dex"
}

# stop_dex stops the Dex start_dex recorded, by its container id; a container
# that is already gone is not an error.
stop_dex() {
	local id
	[ -f "$DEX_CID" ] || return 0
	id="$(head -n1 "$DEX_CID")"
	if [ -n "$id" ] && docker container inspect "$id" >/dev/null 2>&1; then
		docker stop -t 5 "$id" >/dev/null || return 1
	fi
	rm -f "$DEX_CID"
}

# SPIRE_CID records the containers start_spire started, one id a line:
# stop_spire stops those, and no other.
SPIRE_CID="$RUN_DIR/spire.cid"

# start_spire runs SPIRE through test/tools/spirerun (pulling an image the
# daemon lacks) and waits for the helper's first SVID and bundle. A SPIRE this
# worktree started that still runs, all three containers, is kept, as start
# keeps a running engine and Orker: a new server would sign with new keys
# under them. One that runs in part is stopped first; the server keeps
# nothing between starts, so each start issues the Orker's SPIFFE ID afresh.
start_spire() {
	local out ids running=0 id
	if [ -f "$SPIRE_CID" ]; then
		while read -r id; do
			[ "$(docker inspect --format '{{.State.Running}}' "$id" 2>/dev/null)" = true ] && running=$((running + 1))
		done <"$SPIRE_CID"
		if [ "$running" -eq 3 ] && [ -s "$SPIRE_DIR/out/svid.jwt" ]; then
			say "  SPIRE already running (server $(head -c 12 "$SPIRE_CID")); the Orker is $SPIRE_ORKER_ID"
			return 0
		fi
	fi
	(cd "$REPO" && go build -o "$REPO/bin/spirerun" ./test/tools/spirerun)
	stop_spire || die "the SPIRE this worktree started before did not stop (docker stop failed); its containers are in $SPIRE_CID"
	out="$(cd "$REPO" && "$REPO/bin/spirerun" start -dir "$SPIRE_DIR" \
		-workload "/orker/main/${SPIRE_ORKER_ID#spire/main/}" -audience "$SPIRE_AUDIENCE")" ||
		die "SPIRE did not start (bin/spirerun start); SPIRE=0 runs the stack without it"
	local key id
	ids=""
	for key in server agent helper; do
		id="$(printf '%s' "$out" | sed -n "s/.*\"$key\":\"\([0-9a-f]*\)\".*/\1/p")"
		[ -n "$id" ] && ids="$ids $id"
	done
	# Recorded before anything else can fail, so make down stops what runs.
	mkdir -p "$RUN_DIR"
	printf '%s\n' $ids >"$SPIRE_CID"
	[ "$(wc -l <"$SPIRE_CID")" -eq 3 ] || die "bin/spirerun printed no id of each of its three containers: $out"
	say "  SPIRE attests the Orker ($SPIRE_ORKER_ID, auth.orker_attestation: $ORKER_ATTESTATION)"
}

# stop_spire stops the containers start_spire recorded, by their ids; one that
# is already gone is not an error.
stop_spire() {
	[ -f "$SPIRE_CID" ] || return 0
	if [ -x "$REPO/bin/spirerun" ]; then
		# shellcheck disable=SC2046 # one id a line
		"$REPO/bin/spirerun" stop $(cat "$SPIRE_CID") || return 1
	else
		local id
		while read -r id; do
			[ -n "$id" ] || continue
			docker container inspect "$id" >/dev/null 2>&1 || continue
			docker stop -t 2 "$id" >/dev/null || return 1
		done <"$SPIRE_CID"
	fi
	rm -f "$SPIRE_CID"
}

# orker_store_user is this worktree's Orker's SeaweedFS identity and access
# key: one per worktree, so two worktrees' stacks never share or remove each
# other's.
orker_store_user() {
	local sum
	sum="$( (printf '%s' "$REPO" | sha256sum 2>/dev/null || printf '%s' "$REPO" | shasum -a 256) | cut -c1-12)"
	case "$sum" in
	[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]) ;;
	*) die "neither sha256sum nor shasum hashed the worktree's path" ;;
	esac
	printf 'orkstack-dev-orker-%s' "$sum"
}

# store_shell CMD runs one command of SeaweedFS's `weed shell` in the shared
# store's container, its input on stdin, so a secret is on no command line of
# this host. s3.configure reads, changes and writes the store's one identity
# list, so every worktree's change is made under one host-wide lock, where
# flock exists.
STORE_LOCK="${XDG_RUNTIME_DIR:-/tmp}/orkstack-store-identities.lock"
store_shell() {
	if command -v flock >/dev/null 2>&1; then
		printf '%s\n' "$1" | flock -w 60 "$STORE_LOCK" docker exec -i "$STORE_CONTAINER" weed shell
	else
		printf '%s\n' "$1" | docker exec -i "$STORE_CONTAINER" weed shell
	fi
}

# store_answer KEY SECRET is the HTTP status the store answers a signed read of
# a key under metadata/probes/ that does not exist: 404 to a key the Orker's
# policy grants, 403 to one it does not reach.
# store_listing is the store's identity list, s3.configure's own JSON. It
# holds every identity's secrets, so it is only ever piped to jq -e, whose
# answer is its exit status.
store_listing() {
	store_shell "s3.configure" 2>/dev/null | sed -n '/^{/,$p'
}

# The key is given to curl on stdin (-K -), never on its command line.
store_answer() {
	printf 'user = "%s:%s"\n' "$1" "$2" | curl -s -K - -o /dev/null -w '%{http_code}' \
		--aws-sigv4 aws:amz:us-east-1:s3 "$STORE_URL/$STORE_BUCKET/metadata/probes/make-up-$$-$RANDOM"
}

# grant_orker_store_key gives this worktree's Orker its own key, made once
# under .data/identity, with the documented policy on STORE_BUCKET, and waits
# until the store lists it with exactly that policy and honours it. weed
# shell's own exit status says little, so the store is asked. Granting the
# same again changes nothing.
grant_orker_store_key() {
	local user actions secret
	case "$STORE_BUCKET" in
	orkstack-*-[0-9]*-[0-9]*) die "ORK_S3_BUCKET=$STORE_BUCKET is shaped like a proof's own bucket; make up grants nothing on it" ;;
	esac
	user="$(orker_store_user)"
	(cd "$REPO" && go build -o "$REPO/bin/seaweedscope" ./test/tools/seaweedscope)
	actions="$("$REPO/bin/seaweedscope" -bucket "$STORE_BUCKET")" && [ -n "$actions" ] ||
		die "no SeaweedFS actions for bucket $STORE_BUCKET (bin/seaweedscope)"
	if [ ! -s "$ORKER_STORE_SECRET" ]; then
		(umask 077 && head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$ORKER_STORE_SECRET")
	fi
	secret="$(cat "$ORKER_STORE_SECRET")"
	[ -n "$secret" ] || die "$ORKER_STORE_SECRET is empty: remove it, and make up makes another"
	mkdir -p "$RUN_DIR"
	# A key this worktree was granted under another name (it has moved) is
	# removed first, so none is left behind on the shared store.
	if [ -f "$ORKER_STORE_MARK" ] && [ "$(head -n1 "$ORKER_STORE_MARK")" != "$user" ]; then
		revoke_orker_store_key || die "the key this worktree was granted before, $(head -n1 "$ORKER_STORE_MARK"), was not removed"
	fi
	printf '%s\n' "$user" >"$ORKER_STORE_MARK"
	# Its output repeats the store's identities, secrets and all: never shown.
	store_shell "s3.configure -user=$user -access_key=$user -secret_key=$secret -actions=$actions -apply" >/dev/null 2>&1 ||
		die "the store did not take the Orker's key ($STORE_CONTAINER, weed shell s3.configure)"
	store_listing | jq -e --arg u "$user" --arg a "$actions" \
		'[.identities[]? | select(.name == $u)] | length == 1 and ((.[0].actions // []) | sort) == ($a | split(",") | sort)' >/dev/null ||
		die "the store does not list the Orker's key $user with the Orker policy on $STORE_BUCKET"
	local _
	for _ in $(seq 1 30); do
		if [ "$(store_answer "$user" "$secret")" = 404 ]; then
			say "  the Orker's own storage key $user, scoped to $STORE_BUCKET"
			return 0
		fi
		sleep 0.5
	done
	die "the store does not honour the Orker's key $user on $STORE_BUCKET"
}

# revoke_orker_store_key removes the key grant_orker_store_key recorded, and
# no other, while the store runs, and keeps the record until the store no
# longer lists it; with no record, or no running store, there is nothing to
# remove now.
revoke_orker_store_key() {
	local user
	[ -f "$ORKER_STORE_MARK" ] || return 0
	user="$(head -n1 "$ORKER_STORE_MARK")"
	# The record is this worktree's own, so the identity it names is too,
	# even where the worktree has since moved and is named another.
	case "$user" in
	orkstack-dev-orker-[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]) ;;
	*) say "  $ORKER_STORE_MARK names no key make up grants: left as it is"; return 1 ;;
	esac
	if [ "$(docker container inspect -f '{{.State.Running}}' "$STORE_CONTAINER" 2>/dev/null)" != true ]; then
		say "  the store is not running: the Orker's key $user stays, and make down removes it once the store runs"
		return 0
	fi
	store_shell "s3.configure -user=$user -delete -apply" >/dev/null 2>&1 || true
	if ! store_listing | jq -e --arg u "$user" '(.identities | type) == "array" and all(.identities[]; .name != $u)' >/dev/null; then
		say "  the store still lists the Orker's storage key $user"
		return 1
	fi
	rm -f -- "$ORKER_STORE_MARK"
	say "  the Orker's storage key $user removed"
}

cmd_down() {
	local survived=""
	say "== stopping engine, orker and ui =="
	stop ui || survived="$survived ui"
	stop ork || survived="$survived ork"
	stop orker || survived="$survived orker"
	stop_dex || survived="$survived dex"
	stop_spire || survived="$survived spire"
	# A worker started by hand from this worktree's bin/ outlives any pidfile
	# and steals activities from every later run. It is found by the identity
	# of its executable, never by name or pattern (AGENTS.md §11.1), and only
	# where its own user may read it: an undumpable ork or orker that make up
	# did not start is not found.
	local pid stray
	for pid in $(worktree_binary_pids); do
		say "  stopping pid $pid: it runs this worktree's bin/ork or bin/orker, and make up did not start it"
		kill -TERM "$pid" 2>/dev/null || true
	done
	for _ in $(seq 1 40); do
		[ -n "$(worktree_binary_pids)" ] || break
		sleep 0.25
	done

	revoke_orker_store_key || survived="$survived orker-store-key"

	# Temporal, the object store, the registry and the example brokers are
	# shared: other checkouts, proofs and lanes on this machine run on them, so
	# they stay up (make infra-down stops them). The observability profile's
	# own services are removed when this worktree's make up-observability
	# started them, though another checkout may be reading them too.
	if [ -e "$OBSERVABILITY_MARK" ]; then
		say "== stopping the observability profile =="
		local base profile only
		base="$("${COMPOSE[@]}" config --services | sort)" ||
			die "docker compose config failed: the observability profile was left running"
		profile="$("${COMPOSE[@]}" --profile observability config --services | sort)" ||
			die "docker compose config --profile observability failed: the profile was left running"
		only="$(comm -13 <(printf '%s\n' "$base") <(printf '%s\n' "$profile") | grep . || true)"
		# shellcheck disable=SC2086 # one service name per word
		[ -z "$only" ] || "${COMPOSE[@]}" --profile observability rm --stop --force $only
		rm -f -- "$OBSERVABILITY_MARK"
	fi
	say "  the shared infrastructure stays up; make infra-down stops it"

	# What make up recorded is checked by its record; a stray by its exe,
	# which an undumpable one hides (AGENTS.md §11.1).
	[ -z "$survived" ] || die "what make up started survived:$survived (its record is kept in $RUN_DIR)"
	stray="$(worktree_binary_pids | tr '\n' ' ')"
	[ -z "$stray" ] || die "processes running this worktree's bin/ork or bin/orker survived: pids $stray"
	say "OrkStack is down. Data is kept; make reset wipes it."
}

cmd_status() {
	local any=0
	for name in orker ork ui; do
		if alive "$name"; then
			say "  $name    running (pid $(recorded "$name"))"
			any=1
		else
			say "  $name    stopped"
		fi
	done
	if [ -f "$DEX_CID" ] && docker container inspect "$(head -n1 "$DEX_CID")" >/dev/null 2>&1; then
		say "  dex      running (container $(head -c 12 "$DEX_CID"))"
	fi
	if [ -f "$SPIRE_CID" ] && docker container inspect "$(head -n1 "$SPIRE_CID")" >/dev/null 2>&1; then
		say "  spire    running (server $(head -c 12 "$SPIRE_CID"), auth.orker_attestation: $ORKER_ATTESTATION)"
	fi
	say ""
	"${COMPOSE[@]}" ps --format 'table {{.Service}}\t{{.Status}}' 2>/dev/null || true
	[ "$any" -eq 1 ] && say "" && say "  UI (dev server) $UI_URL   engine $ENGINE_URL"
	return 0
}

case "${1:-}" in
up) cmd_up ;;
down) cmd_down ;;
status) cmd_status ;;
*) die "usage: $(basename "$0") {up|down|status}" ;;
esac
