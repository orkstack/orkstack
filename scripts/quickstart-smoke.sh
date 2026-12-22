#!/usr/bin/env bash
# make quickstart-smoke: the README's Quickstart, run as written on a fresh
# clone of this working tree, end to end.
# make release-smoke VERSION=vX.Y.Z: the same stack on one release's own
# images, built for this machine, before anything is published.
#
# Without --release (the quickstart):
#   1. commits the working tree, tracked and untracked files alike, to a
#      scratch bare repository named orkstack.git (this checkout's refs,
#      index and files are untouched), so the README's
#      `git clone … && cd orkstack` runs as written with only its URL
#      replaced by that repository's path;
#   2. runs the README's Quickstart commands as written, in bash, from an
#      empty directory: the clone builds and starts the stack, and orkctl,
#      from its image, creates each_fan_out and watches a run of it to the end.
# With --release VERSION [--layouts DIR]:
#   1. make dist, which builds the web UI into ork first (make ui, in the
#      pinned bun image), and make release-images (this machine's
#      platform), unless --layouts DIR names layouts already built
#      (release.yml builds them; a relative DIR is read from the caller's
#      directory);
#   2. the stack's own registry takes every image, copied byte for byte from
#      its layout by the pinned skopeo image, and each pushed digest is
#      checked against the layout's; each is then signed by digest with a
#      throwaway key, by the pinned cosign image and the command and signing
#      config (deploy/cosign-signing-config.json, which names no service)
#      release.yml's publish signs with, and verified with `cosign verify`,
#      and a file is signed as publish signs SHA256SUMS, with no network, and
#      verified with `cosign verify-blob` and with openssl;
#   3. compose.yaml, with deploy/release-smoke.yaml naming those images by tag
#      and digest instead of building any, starts with `up -d --wait`;
#      orkctl's image reports VERSION and creates each_fan_out, and the
#      archive's orkctl submits it and watches it to the end.
# With --examples (make examples-smoke, the quickstart only): every shipped
# example too, as a reader runs it: created, submitted with no inputs, ending
# where examples/README.md says, and the automation document applied and its
# schedule fired. These reach httpbin.org and github.com, so this is a nightly
# job of its own (nightly.yml, `examples`), which no release waits on.
# Then, either way: the run SUCCEEDED and merge logged a to d; for a release,
# OrkStack's own verifier accepts those signatures: with the throwaway key in
# the image policy, each_fan_out runs to SUCCEEDED in a namespace that
# requires it, and is refused in one that requires a key that signed nothing;
# the engine serves the web UI on its own port, the real build and not the
# placeholder, the build's gallery lists the example, and the engine accepts
# the UI's WebSocket from its own origin; and the script removes what it
# started, by its own names and labels, whatever happened.
#
# Everything it creates carries its token: the compose project, the images it
# builds or pulls, the Orker's id and work directory, and free ports (set
# through the ORKSTACK_* variables compose.yaml reads, never by editing a
# command). It stops nothing it did not start. Exit 0 pass, 1 a check failed,
# 2 an invalid invocation, 77 a missing prerequisite.
set -euo pipefail
# A relative --layouts is the caller's, read before the script moves.
CALLER="$PWD"
cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO="$PWD"

usage() {
	echo "usage: scripts/quickstart-smoke.sh [--examples | --release vMAJOR.MINOR.PATCH [--layouts DIR]]" >&2
	exit 2
}
VERSION=""
LAYOUTS=""
EXAMPLES=""
while [ $# -gt 0 ]; do
	case "$1" in
	--release) [ $# -ge 2 ] || usage; VERSION="$2"; shift 2 ;;
	--layouts) [ $# -ge 2 ] && [ -n "$2" ] || usage; LAYOUTS="$2"; shift 2 ;;
	--examples) EXAMPLES=1; shift ;;
	*) usage ;;
	esac
done
if [ -n "$EXAMPLES" ] && [ -n "$VERSION" ]; then
	echo "quickstart-smoke: --examples runs on the quickstart, not with --release" >&2
	exit 2
fi
if [ -n "$VERSION" ]; then
	[[ "$VERSION" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "quickstart-smoke: $VERSION is not vMAJOR.MINOR.PATCH" >&2; exit 2; }
elif [ -n "$LAYOUTS" ]; then
	echo "quickstart-smoke: --layouts needs --release" >&2
	exit 2
fi
[ -z "$LAYOUTS" ] || [[ "$LAYOUTS" == /* ]] || LAYOUTS="$CALLER/$LAYOUTS"

need() {
	printf 'quickstart-smoke: %s\n' "$*" >&2
	exit 77
}
fail() {
	printf 'quickstart-smoke: FAIL: %s\n' "$*" >&2
	exit 1
}
say() { printf '%s\n' "$*"; }
# submitted_run LOG prints the run id `orkctl run submit` wrote to LOG, or nothing,
# and exits 0 either way, so that its caller's check says why. A run id is opaque:
# nothing here reads its shape.
submitted_run() {
	{ grep -m1 -oE '^Submitted run [^[:space:]]+' "$1" || true; } | cut -d' ' -f3
}

{ command -v docker >/dev/null && docker info >/dev/null 2>&1; } || need "Docker is not running"
docker compose version >/dev/null 2>&1 || need "docker compose (v2) is not installed"
command -v git >/dev/null || need "git is not installed"
command -v curl >/dev/null || need "curl is not installed"
command -v python3 >/dev/null || need "python3 is not installed (free ports)"
if [ -n "$VERSION" ]; then
	command -v go >/dev/null || need "go is not installed (the dist tool reads the layouts)"
	SKOPEO="$(grep -v '^#' "$REPO/deploy/skopeo-image.txt" | head -1)"
	[ -n "$SKOPEO" ] || need "deploy/skopeo-image.txt names no image"
	COSIGN="$(grep -v '^#' "$REPO/deploy/cosign-image.txt" | head -1)"
	[ -n "$COSIGN" ] || need "deploy/cosign-image.txt names no image"
	[ -s "$REPO/deploy/cosign-signing-config.json" ] || need "deploy/cosign-signing-config.json is missing"
	command -v openssl >/dev/null || need "openssl is not installed (it checks the checksum signature as the docs do)"
	command -v jq >/dev/null || need "jq is not installed (it reads the checksum signature out of its bundle, as publish does)"
fi
# The image that clears the Orker's root-owned work directory: the pinned
# docker CLI compose.yaml already runs.
CLEANER="$(grep -m1 -oE 'docker:[^ @]+@sha256:[0-9a-f]{64}' "$REPO/compose.yaml")"
[ -n "$CLEANER" ] || need "compose.yaml names no pinned docker CLI image"

export ORKSTACK_DOCKER_SOCKET
ORKSTACK_DOCKER_SOCKET="$(docker context inspect --format '{{.Endpoints.docker.Host}}' | sed 's|^unix://||')"
[ -S "$ORKSTACK_DOCKER_SOCKET" ] || need "the Docker daemon is not on a local unix socket ($ORKSTACK_DOCKER_SOCKET)"

TOKEN="qs-$$-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
PROJECT="orkstack-$TOKEN"
# Absolute, as every path docker run -v mounts must be: a relative one is
# read as a named volume.
WORK="$(mktemp -d "${TMPDIR:-/tmp}/orkstack-$TOKEN.XXXXXX")"
WORK="$(cd "$WORK" && pwd -P)"
free_port() { python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1]);s.close()'; }

export COMPOSE_PROJECT_NAME="$PROJECT"
export ORKSTACK_API_PORT ORKSTACK_TEMPORAL_UI_PORT ORKSTACK_REGISTRY_PORT ORKSTACK_DEX_PORT
ORKSTACK_API_PORT="$(free_port)"
ORKSTACK_DEX_PORT="$(free_port)"
ORKSTACK_TEMPORAL_UI_PORT="$(free_port)"
ORKSTACK_REGISTRY_PORT="$(free_port)"
# The Orker runs on the host's network, so the cluster, the store and its own
# admin listener are on host ports too.
export ORKSTACK_TEMPORAL_PORT ORKSTACK_S3_PORT ORKSTACK_ORKER_ADMIN_PORT
ORKSTACK_TEMPORAL_PORT="$(free_port)"
ORKSTACK_S3_PORT="$(free_port)"
ORKSTACK_ORKER_ADMIN_PORT="$(free_port)"
# The observability kit: the Collector the Orker pushes to, and Grafana.
export ORKSTACK_OTLP_PORT ORKSTACK_GRAFANA_PORT
ORKSTACK_OTLP_PORT="$(free_port)"
ORKSTACK_GRAFANA_PORT="$(free_port)"
# The brokers, where an event source's instance reads them: on Linux on the
# Docker bridge's address (ORK_DEV_BRIDGE_ADDR, as examples/orders_nats.source.yaml
# tells a reader to set), elsewhere on loopback, which Docker Desktop reaches
# as host.docker.internal.
export ORKSTACK_NATS_PORT ORKSTACK_MOTO_PORT ORK_DEV_BRIDGE_ADDR
ORKSTACK_NATS_PORT="$(free_port)"
ORKSTACK_MOTO_PORT="$(free_port)"
# The providers' loopback ports, where the engine and the Orker reach Moto
# and Vault (x-providers): free ones, so a dev stack's Vault on 8200 or
# another quickstart's Moto is no conflict.
export ORKSTACK_MOTO_LOOPBACK_PORT ORKSTACK_VAULT_PORT
ORKSTACK_MOTO_LOOPBACK_PORT="$(free_port)"
ORKSTACK_VAULT_PORT="$(free_port)"
if [ -z "${ORK_DEV_BRIDGE_ADDR:-}" ] && [ "$(uname -s)" = Linux ]; then
	ORK_DEV_BRIDGE_ADDR="$(docker network inspect bridge -f '{{range .IPAM.Config}}{{.Gateway}}{{end}}')" ||
		{ echo "quickstart-smoke: the Docker bridge has no gateway address" >&2; exit 77; }
fi
ORK_DEV_BRIDGE_ADDR="${ORK_DEV_BRIDGE_ADDR:-127.0.0.1}"
export ORKSTACK_ORKER_ID="$TOKEN"
export ORKSTACK_WORKDIR="$WORK/orker-work"
REGISTRY="127.0.0.1:$ORKSTACK_REGISTRY_PORT"

# The checkout compose runs from: the clone, or this repository for a release.
if [ -n "$VERSION" ]; then
	STACK="$REPO"
	FILES=(-f "$REPO/compose.yaml" -f "$REPO/deploy/release-smoke.yaml")
else
	STACK="$WORK/run/orkstack"
	FILES=(-f "$STACK/compose.yaml")
fi
dc() {
	docker compose -p "$PROJECT" --project-directory "$STACK" "${FILES[@]}" "$@"
}
# admin_token copies the admin token the identity step minted out of its
# volume and points every orkctl and curl of the host at it: the engine
# authenticates every request, and the smoke never signs in at Dex.
admin_token() {
	dc run --rm -T --no-deps --entrypoint cat identity /admin/admin.token >"$WORK/admin.token" ||
		fail "the identity step minted no admin token"
	[ -s "$WORK/admin.token" ] || fail "the identity step's admin token is empty"
	export ORK_TOKEN_FILE="$WORK/admin.token"
}

cleanup() {
	local rc=$?
	set +e
	if [ -f "$STACK/compose.yaml" ]; then
		[ "$rc" -eq 0 ] || dc logs --no-color --tail 80 activities identity dex release ork orker >&2 2>/dev/null
		# --rmi local removes the images compose built and named after the
		# project; the activities it built are named by the registry's port.
		dc down -v --remove-orphans --rmi local --timeout 50 >/dev/null 2>&1
	fi
	docker ps -aq --filter "label=ork.orker=$TOKEN" | xargs -r docker rm -f >/dev/null 2>&1
	docker images --format '{{.Repository}}:{{.Tag}}' | grep -F "$REGISTRY/" | xargs -r docker image rm >/dev/null 2>&1
	docker images --digests --format '{{.Repository}}@{{.Digest}}' | grep -F "$REGISTRY/" | xargs -r docker image rm >/dev/null 2>&1
	# The Orker wrote its work directory as root.
	[ -d "$ORKSTACK_WORKDIR" ] && docker run --rm --entrypoint rm -v "$WORK:/w" "$CLEANER" -rf /w/orker-work >/dev/null 2>&1
	# The Orker kept tasks' secrets, and any identity files, in a directory
	# named by this run's own id under the host's /dev/shm, as root
	# (orker.secrets.dir, orker.identity.dir): only its boot mark is left once
	# its attempts ended, and no later boot reuses the id to reap it.
	local shm='rm -rf /s/orkstack-secrets-*/"$1" /s/orkstack-[0-9]*/"$1"; ! ls -d /s/orkstack-secrets-*/"$1" /s/orkstack-[0-9]*/"$1" 2>/dev/null'
	docker run --rm --entrypoint sh -v /dev/shm:/s "$CLEANER" -c "$shm" sh "$TOKEN" >/dev/null 2>&1 ||
		{ echo "quickstart-smoke: /dev/shm still holds this run's Orker directory ($TOKEN)" >&2; rc=1; }
	rm -rf -- "$WORK"
	local left
	left="$(docker ps -aq --filter "label=ork.orker=$TOKEN"; docker ps -aq --filter "label=com.docker.compose.project=$PROJECT")"
	[ -z "$left" ] || { echo "quickstart-smoke: containers survived teardown: $left" >&2; rc=1; }
	exit "$rc"
}
trap cleanup EXIT
mkdir -p "$ORKSTACK_WORKDIR"

if [ -z "$VERSION" ]; then
	say "== quickstart smoke ($TOKEN)"
	# The working tree as a commit of its own, written with a scratch index so
	# this checkout's index and refs never move. It has no parent, so a shallow
	# checkout (CI's) pushes it as well as a full one.
	export GIT_INDEX_FILE="$WORK/index"
	git -C "$REPO" read-tree HEAD
	git -C "$REPO" add -A
	tree="$(git -C "$REPO" write-tree)"
	unset GIT_INDEX_FILE
	commit="$(GIT_AUTHOR_NAME=smoke GIT_AUTHOR_EMAIL=smoke@invalid GIT_COMMITTER_NAME=smoke GIT_COMMITTER_EMAIL=smoke@invalid \
		git -C "$REPO" commit-tree --no-gpg-sign -m "quickstart smoke" "$tree")"
	git init -q --bare "$WORK/orkstack.git"
	git -C "$REPO" -c core.hooksPath=/dev/null push -q "$WORK/orkstack.git" "$commit:refs/heads/main"
	git -C "$WORK/orkstack.git" symbolic-ref HEAD refs/heads/main
	say "  tree $tree"

	# The README's commands, as written: only the clone's URL is this tree's.
	readme="$(git -C "$WORK/orkstack.git" show main:README.md)"
	commands="$(awk '/^## Quickstart$/{q=1; next} q && /^## /{exit} q && /^```bash$/{f=1; next} f && /^```$/{exit} f{print}' <<<"$readme")"
	# The README clones main, the released line; the bare clone serves this
	# tree as its main (D4).
	clone='git clone -b main https://github.com/orkstack/orkstack.git && cd orkstack'
	[ "$(head -1 <<<"$commands")" = "$clone" ] || fail "the README's Quickstart does not start with: $clone"
	{
		echo 'set -euo pipefail'
		echo 'shopt -s expand_aliases'
		sed "1s|https://github.com/orkstack/orkstack.git|$WORK/orkstack.git|" <<<"$commands"
	} >"$WORK/quickstart.sh"
	say "== the README's Quickstart, in $WORK/run"
	sed 's/^/  $ /' <<<"$commands"
	mkdir -p "$WORK/run"
	start=$(date +%s)
	(cd "$WORK/run" && bash -x "$WORK/quickstart.sh") >"$WORK/quickstart.log" 2>&1 ||
		{ tail -60 "$WORK/quickstart.log" >&2; fail "a Quickstart command failed"; }
	say "  ran in $(($(date +%s) - start)) s"
	watch_log="$WORK/quickstart.log"
	admin_token
	# The files a reader makes, or has orkctl write, beside the commands:
	# mounted into the orkctl container at /reader, which it sees them as.
	# The image's nonroot user writes there, so the directory, inside the
	# smoke's own private one, is writable by anyone.
	READER_DIR="$WORK/reader" READER_SEEN=/reader
	mkdir -p "$READER_DIR" && chmod 0777 "$READER_DIR"
	orkctl() { dc run --rm -T --no-deps -v "$READER_DIR:$READER_SEEN" orkctl "$@"; }
else
	say "== release smoke $VERSION ($TOKEN, linux/$(go env GOARCH))"
	# Every archive is stamped with the commit's time, never the clock.
	export SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(git -C "$REPO" log -1 --format=%ct)}"
	DIST_TOOL=(go run ./internal/dist/cmd/dist)
	if [ -z "$LAYOUTS" ]; then
		say "== build: make dist (the UI, then the binaries), make release-images"
		make -s dist VERSION="$VERSION"
		LAYOUTS="$WORK/layouts"
		make -s release-images VERSION="$VERSION" OUT="$LAYOUTS" PLATFORMS="linux/$(go env GOARCH)"
	fi
	[ -d "$LAYOUTS" ] || need "no layouts at $LAYOUTS"
	LAYOUTS="$(cd "$LAYOUTS" && pwd -P)"
	"${DIST_TOOL[@]}" digests -layouts "$LAYOUTS" >"$WORK/images.tsv"
	say "$(wc -l <"$WORK/images.tsv" | tr -d ' ') images:"
	sed 's/^/  /' "$WORK/images.tsv"
	# deploy/release-smoke.yaml names each image SMOKE_<NAME>_IMAGE.
	while IFS=$'\t' read -r name digest; do
		variable="SMOKE_$(tr 'a-z-' 'A-Z_' <<<"$name")_IMAGE"
		export "$variable=$REGISTRY/orkstack/$name:$TOKEN@$digest"
	done <"$WORK/images.tsv"

	say "== registry: push each layout byte for byte"
	dc up -d --wait registry >/dev/null
	while IFS=$'\t' read -r name digest; do
		docker run --rm --network host -v "$LAYOUTS:/layouts:ro" "$SKOPEO" copy --quiet --all --preserve-digests \
			--dest-tls-verify=false "oci:/layouts/$name" "docker://$REGISTRY/orkstack/$name:$TOKEN"
		got="sha256:$(docker run --rm --network host "$SKOPEO" inspect --raw --tls-verify=false \
			"docker://$REGISTRY/orkstack/$name:$TOKEN" | sha256sum | cut -d' ' -f1)"
		[ "$got" = "$digest" ] || fail "$name: pushed $got, the layout says $digest"
		say "  $name $digest"
	done <"$WORK/images.tsv"

	say "== sign: each image by digest, with a throwaway key, as publish signs"
	# publish's command and signing config (.github/workflows/release.yml),
	# mounted where publish mounts it; only the key, the registry, and
	# --allow-insecure-registry for its plain HTTP differ. `other` signs
	# nothing: the namespace that requires it is the refusal.
	export COSIGN_PASSWORD="$TOKEN"
	cos() { docker run --rm --network "${COS_NETWORK:-host}" --user "$(id -u):$(id -g)" -e HOME=/tmp -e COSIGN_PRIVATE_KEY -e COSIGN_PASSWORD -v "$WORK/keys:/keys" -v "$REPO/deploy/cosign-signing-config.json:/signing-config.json:ro" "$COSIGN" "$@"; }
	for key in release other; do
		mkdir -p "$WORK/keys/$key"
		cos generate-key-pair --output-key-prefix "/keys/$key/cosign" >"$WORK/keys.log" 2>&1 || { cat "$WORK/keys.log" >&2; fail "cosign generate-key-pair"; }
	done
	export COSIGN_PRIVATE_KEY
	COSIGN_PRIVATE_KEY="$(cat "$WORK/keys/release/cosign.key")"
	while IFS=$'\t' read -r name digest; do
		ref="$REGISTRY/orkstack/$name@$digest"
		cos sign --key env://COSIGN_PRIVATE_KEY --signing-config /signing-config.json --allow-insecure-registry --yes "$ref" >"$WORK/sign.log" 2>&1 ||
			{ cat "$WORK/sign.log" >&2; fail "cosign sign $ref"; }
		cos verify --key /keys/release/cosign.pub --insecure-ignore-tlog=true --allow-insecure-registry "$ref" >"$WORK/sign.log" 2>&1 ||
			{ cat "$WORK/sign.log" >&2; fail "cosign verify $ref"; }
		cos download signature --allow-insecure-registry "$ref" 2>"$WORK/sign.log" | jq -es 'length > 0 and all(.[]; .mediaType == "application/vnd.dev.sigstore.bundle.v0.3+json" and ((.verificationMaterial.tlogEntries // []) | length == 0))' >/dev/null ||
			{ cat "$WORK/sign.log" >&2; fail "$ref: a signature in the registry is not a bundle without a transparency-log entry"; }
		say "  $name signed, cosign verify accepts it, and its bundle records no transparency-log entry"
	done <"$WORK/images.tsv"
	# SHA256SUMS's signing, on a file of the smoke's own, with no network as
	# publish signs it: the docs' two checks, on the bundle and on the
	# signature publish extracts from it.
	cp "$WORK/images.tsv" "$WORK/keys/SUMS"
	COS_NETWORK=none cos sign-blob --key env://COSIGN_PRIVATE_KEY --signing-config /signing-config.json --yes --bundle /keys/SUMS.sigstore.json /keys/SUMS >"$WORK/sign.log" 2>&1 ||
		{ cat "$WORK/sign.log" >&2; fail "cosign sign-blob"; }
	COS_NETWORK=none cos verify-blob --key /keys/release/cosign.pub --insecure-ignore-tlog=true --bundle /keys/SUMS.sigstore.json /keys/SUMS >"$WORK/sign.log" 2>&1 ||
		{ cat "$WORK/sign.log" >&2; fail "cosign verify-blob"; }
	jq -e '(.verificationMaterial.tlogEntries // []) | length == 0' "$WORK/keys/SUMS.sigstore.json" >/dev/null ||
		fail "the checksum bundle carries a transparency-log entry"
	jq -er .messageSignature.signature "$WORK/keys/SUMS.sigstore.json" >"$WORK/keys/SUMS.sig" || fail "the bundle carries no message signature"
	openssl dgst -sha256 -verify "$WORK/keys/release/cosign.pub" -signature <(base64 -d "$WORK/keys/SUMS.sig") "$WORK/keys/SUMS" >/dev/null ||
		fail "openssl does not verify the blob signature"
	unset COSIGN_PRIVATE_KEY
	say "  a blob signed, and cosign verify-blob and openssl accept it"

	say "== up: the release's images"
	# The identity and release steps are quickstart helpers no release
	# publishes (deploy/source/Dockerfile's quickstart-tools): built here.
	dc build identity release >"$WORK/build-tools.log" 2>&1 || { cat "$WORK/build-tools.log" >&2; fail "build the quickstart's helpers"; }
	dc up -d --wait --no-build --quiet-pull
	admin_token

	say "== orkctl (its image)"
	got="$(dc run --rm -T --no-deps orkctl version)"
	grep -q "^orkctl: *$VERSION\$" <<<"$got" || fail "orkctl version says: $got"
	say "  version $VERSION"
	COMMIT="${SOURCE_COMMIT:-$(git -C "$REPO" rev-parse HEAD)}"
	grep -q "^commit: *$COMMIT\$" <<<"$got" || fail "orkctl version does not name commit $COMMIT: $got"
	for daemon in ork orker; do
		got="$(dc run --rm -T --no-deps "$daemon" --version)"
		grep -q "^$daemon: *$VERSION\$" <<<"$got" && grep -q "^commit: *$COMMIT\$" <<<"$got" ||
			fail "$daemon --version does not name $VERSION at $COMMIT: $got"
	done
	say "  commit $COMMIT, from each of the three images"
	dc run --rm -T --no-deps orkctl orkflow create examples/each_fan_out.ork.yaml >"$WORK/apply.log" || { cat "$WORK/apply.log" >&2; fail "create"; }
	say "  created each_fan_out"

	say "== orkctl (the archive's binary)"
	mkdir -p "$WORK/archive"
	tar -xzf "$REPO/dist/orkctl-linux-$(go env GOARCH).tar.gz" -C "$WORK/archive"
	ORKCTL="$(find "$WORK/archive" -type f -name orkctl | head -1)"
	[ -x "$ORKCTL" ] || fail "dist/orkctl-linux-$(go env GOARCH).tar.gz holds no executable orkctl"
	got="$("$ORKCTL" version)"
	grep -q "^commit: *$COMMIT\$" <<<"$got" || fail "the archive's orkctl does not name commit $COMMIT: $got"
	say "  commit $COMMIT"
	export ORK_SERVER="http://127.0.0.1:$ORKSTACK_API_PORT"
	watch_log="$WORK/watch.log"
	"$ORKCTL" run submit each_fan_out -w >"$watch_log" 2>&1 || { cat "$watch_log" >&2; fail "run submit --watch"; }
	orkctl() { "$ORKCTL" "$@"; }
	READER_DIR="$WORK/reader" READER_SEEN="$WORK/reader"
	mkdir -p "$READER_DIR"
fi

say "== the run"
run="$(submitted_run "$watch_log")"
[ -n "$run" ] || fail "no run id in: $(tail -3 "$watch_log")"
grep -q "finished with status SUCCEEDED" "$watch_log" || fail "the run did not finish SUCCEEDED: $(tail -3 "$watch_log")"
say "  $run SUCCEEDED"
orkctl run logs "$run" -t merge >"$WORK/merge.log"
[ "$(tr -d '\r' <"$WORK/merge.log" | grep -xE '[abcd]' | tr -d '\n')" = "abcd" ] || fail "merge's log is: $(cat "$WORK/merge.log")"
say "  merge logged a b c d"

if [ -n "$EXAMPLES" ]; then
	say "== every shipped example, with no inputs"
	# check_example NAME STATUS 'TASK=WANT ...' [submit flags ...]: a run of NAME
	# ends STATUS and each TASK ends WANT, where HIT means it succeeded from a memo
	# and STATUS/CODE also requires its error.code to be CODE. With ns set, the
	# run is submitted and read in that namespace: only a call's own ns= sets
	# it, never the caller's environment.
	unset ns
	check_example() {
		local name="$1" want="$2" tasks="$3" log run
		shift 3
		log="$WORK/example-$name.log"
		# -w exits non-zero for a failed run, which one of these means to be.
		orkctl ${ns:+-n "$ns"} run submit "$name" "$@" -w >"$log" 2>&1 || true
		run="$(submitted_run "$log")"
		[ -n "$run" ] || { cat "$log" >&2; fail "$name: no run id"; }
		# The usage step reads the run's attempts where it ran.
		printf '%s\n' "${ns:-default}" >"$WORK/example-$name.ns"
		orkctl ${ns:+-n "$ns"} -j run get "$run" >"$WORK/example-$name.json" || fail "$name: run get $run"
		python3 - "$WORK/example-$name.json" "$want" "$tasks" <<'PY' || { tail -40 "$log" >&2; fail "$name: run $run"; }
import json
import sys

path, want, tasks = sys.argv[1:]
doc = json.load(open(path))
run = doc.get("run", doc)


def status(value):
    return value.removeprefix("STATUS_")


problems = []
if status(run.get("status", "")) != want:
    problems.append(f"the run ended {run.get('status')}, want {want}")
by_id = {t["taskId"]: t for t in run.get("taskRuns", [])}
for pair in tasks.split():
    task, expected = pair.split("=", 1)
    got = by_id.get(task, {})
    if expected == "HIT":
        if "HIT" not in got.get("cache", {}).get("outcome", ""):
            problems.append(f"{task} did not hit its memo: {got.get('cache')}")
        continue
    want_status, _, want_code = expected.partition("/")
    if status(got.get("status", "")) != want_status:
        problems.append(f"{task} ended {got.get('status')}, want {want_status}")
    if want_code:
        got_code = (got.get("error") or {}).get("code", "")
        if got_code != want_code:
            problems.append(f"{task} failed with {got_code}, want {want_code}")
if problems:
    print("\n".join(problems), file=sys.stderr)
    sys.exit(1)
PY
		say "  $name: $want"
	}
	apply_example() {
		orkctl orkflow create "examples/$1.ork.yaml" >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "create $1"; }
	}
	# The provider examples run in the namespace providers, as their headers
	# say: its automation document declares the grants they read through, and
	# default has none, so they are created there alone.
	providers_applied=""
	provider_example() {
		local name="$1" file="examples/$1.ork.yaml"
		shift
		# A file of the reader's own making, as the example's header says.
		if [ -f "$READER_DIR/$name.ork.yaml" ]; then file="$READER_SEEN/$name.ork.yaml"; fi
		if [ -z "$providers_applied" ]; then
			orkctl automation apply examples/automation/providers.ork.yaml >"$WORK/apply.log" 2>&1 ||
				{ cat "$WORK/apply.log" >&2; fail "$name: apply examples/automation/providers.ork.yaml"; }
			providers_applied=1
		fi
		orkctl -n providers orkflow create "$file" >"$WORK/apply.log" 2>&1 ||
			{ cat "$WORK/apply.log" >&2; fail "$name: create it in the namespace providers"; }
		ns=providers check_example "$name" "$@"
	}
	# masked NAME TASK TEXT...: the task's log in the namespace providers
	# shows each TEXT, whose value is masked (***).
	masked() {
		local name="$1" task="$2" log="$WORK/example-$1-$2-logs.log"
		shift 2
		orkctl -n providers run logs "$(submitted_run "$WORK/example-$name.log")" -t "$task" >"$log" 2>&1 ||
			{ cat "$log" >&2; fail "$name: read $task's log"; }
		for text in "$@"; do
			grep -qF "$text" "$log" || { cat "$log" >&2; fail "$name: $task's log does not show '$text'"; }
		done
		# And none of the values scripts/dev-seed.sh seeded, unmasked.
		for value in "hello from parameter store" ssm-example-token-guards-nothing sm-example-password-guards-nothing \
			"hello from vault" kv1-example-password-guards-nothing "hello from kms"; do
			if grep -qF "$value" "$log"; then fail "$name: $task's log shows a secret's value"; fi
		done
	}
	# The one block two examples compose goes first, in a command of its own, as
	# their headers say.
	apply_example notify_block
	S=SUCCEEDED
	for file in "$STACK"/examples/*.ork.yaml; do
		name="$(basename "$file" .ork.yaml)"
		# notify_block went first; the provider examples are created in the
		# namespace providers, by provider_example.
		[[ $name =~ ^(notify_block|secrets_from_aws|secrets_from_kms|aws_credentials|secrets_from_vault|vault_credentials)$ ]] ||
			apply_example "$name"
		case "$name" in
		approval_gate) check_example "$name" "$S" "assess=$S approval=SKIPPED apply=$S announce=$S tell_requester=SKIPPED" ;;
		bake_then_verify) check_example "$name" "$S" "change=$S bake=$S verify=$S" ;;
		checksum_block)
			# A block with an artifact input: only hand_off_artifacts starts it.
			if orkctl run submit "$name" >"$WORK/example-$name.log" 2>&1; then fail "$name: a submit was accepted"; fi
			grep -q ARTIFACT_INPUT_UNSUPPORTED "$WORK/example-$name.log" || { cat "$WORK/example-$name.log" >&2; fail "$name: the refusal names no ARTIFACT_INPUT_UNSUPPORTED"; }
			say "  $name: refused at submit, as its header says"
			;;
		aws_credentials)
			provider_example "$name" "$S" "keys=$S"
			masked "$name" keys "its secret key, masked: ***" "an identity token for dev.orkstack.invalid: ***"
			;;
		concurrency_latest) check_example "$name" "$S" "build=$S" ;;
		concurrency_limit) check_example "$name" "$S" "deploy=$S notify=$S" ;;
		config_from_git)
			check_example "$name" "$S" "resolve=$S clone=$S readme=$S tmpl=$S prepare=$S render=$S manifest=$S"
			check_example "$name" "$S" "readme=HIT tmpl=HIT prepare=HIT manifest=HIT"
			;;
		decide_and_route) check_example "$name" "$S" "decide=$S direct=$S canary=SKIPPED hold=SKIPPED notify_owner=SKIPPED report=$S" ;;
		encrypted_run)
			# As its header says: in the namespace the automation document
			# beside it declares, which selects the quickstart's key on Moto
			# (compose.yaml). The run must be encrypted, not only succeed.
			orkctl automation apply examples/automation/encrypted.ork.yaml >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "$name: apply examples/automation/encrypted.ork.yaml"; }
			orkctl -n encrypted orkflow create examples/encrypted_run.ork.yaml >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "$name: create it in the namespace encrypted"; }
			ns=encrypted check_example "$name" "$S" "card=$S receipt=$S"
			python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(d.get("run", d).get("payloadEncrypted") is not True)' \
				"$WORK/example-$name.json" || fail "$name: the run in the namespace encrypted is not encrypted"
			say "  $name: encrypted"
			# And under the key Vault's transit engine holds, in the
			# namespace encrypted_vault.
			orkctl automation apply examples/automation/encrypted_vault.ork.yaml >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "$name: apply examples/automation/encrypted_vault.ork.yaml"; }
			orkctl -n encrypted_vault orkflow create examples/encrypted_run.ork.yaml >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "$name: create it in the namespace encrypted_vault"; }
			ns=encrypted_vault check_example "$name" "$S" "card=$S receipt=$S"
			python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(d.get("run", d).get("payloadEncrypted") is not True)' \
				"$WORK/example-$name.json" || fail "$name: the run in the namespace encrypted_vault is not encrypted"
			say "  $name: encrypted at Vault"
			;;
		each_fan_out) check_example "$name" "$S" "list=$S convert=$S merge=$S" ;;
		each_lines) check_example "$name" "$S" "rows=$S per_row=$S per_batch=$S report=$S" ;;
		hand_off_artifacts) check_example "$name" "$S" "build=$S checksum=$S verify=$S" ;;
		http_authenticated) check_example "$name" "$S" "whoami=$S gone=$S" ;;
		http_post) check_example "$name" "$S" "publish=$S archive=$S summarize=$S" ;;
		idempotent_submit) check_example "$name" "$S" "mark=$S" ;;
		inputs_and_escaping) check_example "$name" "$S" "regional=$S publish=SKIPPED archive=$S" ;;
		notify_block) check_example "$name" "$S" "body=$S post=$S" ;;
		oom_killed) check_example "$name" FAILED "allocate=FAILED/CONTAINER_OOM_KILLED" ;;
		order_saga)
			check_example "$name" "$S" "shipped=$S release=SKIPPED refund=SKIPPED report=$S notify=$S"
			check_example "$name" FAILED "shipped=FAILED release=$S refund=$S report=$S notify=$S" -i shipping_api=https://httpbin.org/absent
			;;
		orders_identity) check_example "$name" "$S" "receive=$S" ;;
		orders_nats) check_example "$name" "$S" "receive=$S" ;;
		orders_sqs) check_example "$name" "$S" "echo=$S" ;;
		pinned_checkout) check_example "$name" "$S" "resolve=$S checkout=$S validate=$S merge=$S package=$S checksum=$S" ;;
		poll_until_ready) check_example "$name" "$S" "wait_ready=$S fetch=$S summarize=$S" ;;
		resume_after_failure)
			check_example "$name" FAILED "build=$S deploy=FAILED"
			# The step its header names: the same run, resumed, succeeds.
			run="$(submitted_run "$WORK/example-$name.log")"
			orkctl run resume "$run" --reason "deploy fixed" --yes --wait >"$WORK/example-$name-resume.log" 2>&1 ||
				{ cat "$WORK/example-$name-resume.log" >&2; fail "$name: resume $run"; }
			orkctl -j run get "$run" >"$WORK/example-$name-resumed.json" || fail "$name: run get $run"
			python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); r=d.get("run", d); sys.exit(r.get("status","").removeprefix("STATUS_") != "SUCCEEDED")' \
				"$WORK/example-$name-resumed.json" || fail "$name: the resumed run $run did not end SUCCEEDED"
			say "  $name: resumed, SUCCEEDED"
			;;
		run_context) check_example "$name" "$S" "describe=$S last_attempt=$S only_scheduled=SKIPPED" ;;
		run_retention)
			check_example "$name" "$S" "report=$S"
			# The steps its header names: a run in a namespace that keeps its
			# runs a minute, checked for retirement once the rest is done.
			orkctl namespace create short_lived --run-retention 1m >"$WORK/retire-namespace.log" 2>&1 ||
				{ cat "$WORK/retire-namespace.log" >&2; fail "$name: namespace create short_lived"; }
			orkctl -n short_lived orkflow create "examples/$name.ork.yaml" >"$WORK/apply.log" 2>&1 ||
				{ cat "$WORK/apply.log" >&2; fail "$name: create in short_lived"; }
			orkctl -n short_lived run submit "$name" -w >"$WORK/retire-run.log" 2>&1 ||
				{ cat "$WORK/retire-run.log" >&2; fail "$name: the run in short_lived did not succeed"; }
			retire_run="$(submitted_run "$WORK/retire-run.log")"
			[ -n "$retire_run" ] || fail "$name: no run id in short_lived"
			;;
		run_timeout) check_example "$name" "$S" "work=$S tidy=$S" ;;
		secret_on_memory)
			check_example "$name" "$S" "check=$S"
			orkctl run logs "$(submitted_run "$WORK/example-$name.log")" --task check >"$WORK/example-$name-logs.log" 2>&1 || { cat "$WORK/example-$name-logs.log" >&2; fail "$name: read its log"; }
			grep -q 'its value, masked: \*\*\*' "$WORK/example-$name-logs.log" || { cat "$WORK/example-$name-logs.log" >&2; fail "$name: its log does not show the value masked"; }
			if grep -q example-value-guards-nothing "$WORK/example-$name-logs.log"; then fail "$name: its log shows the secret's value"; fi
			# mask: false: the identifier as it is (compose.yaml's
			# EXAMPLE_AWS_ACCESS_KEY_ID).
			grep -q 'an identifier, unmasked: test' "$WORK/example-$name-logs.log" || { cat "$WORK/example-$name-logs.log" >&2; fail "$name: its log masks the unmasked identifier"; }
			;;
		secrets_from_aws)
			provider_example "$name" "$S" "read=$S"
			masked "$name" read "greeting: 26 bytes, ***" "api-token: 32 bytes, ***" "db-password: 34 bytes, ***"
			;;
		secrets_from_kms)
			# The one step its header asks of a reader: a ciphertext of the
			# stack's key, for the namespace providers, in place of the
			# placeholder. The quickstart's Moto, on its loopback port.
			moto="http://127.0.0.1:$ORKSTACK_MOTO_LOOPBACK_PORT"
			curl -sf -X POST "$moto/" -H 'Content-Type: application/x-amz-json-1.1' -H 'X-Amz-Target: TrentService.Encrypt' \
				-H 'Authorization: AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/kms/aws4_request, SignedHeaders=host, Signature=x' \
				-d "{\"KeyId\":\"alias/orkstack-dev\",\"Plaintext\":\"$(printf 'hello from kms' | base64)\",\"EncryptionContext\":{\"ork:namespace\":\"providers\"}}" \
				>"$WORK/kms-encrypt.json" || fail "$name: Moto at $moto did not encrypt"
			blob="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["CiphertextBlob"])' "$WORK/kms-encrypt.json")" ||
				fail "$name: Moto's answer holds no CiphertextBlob"
			sed "s|^\( *\)ciphertext: .*|\1ciphertext: $blob|" "examples/$name.ork.yaml" >"$READER_DIR/$name.ork.yaml"
			provider_example "$name" "$S" "read=$S"
			masked "$name" read "greeting: 14 bytes, ***"
			;;
		secrets_from_vault)
			provider_example "$name" "$S" "read=$S login=$S"
			masked "$name" read "password: 35 bytes, ***"
			masked "$name" login "masked: ***"
			;;
		vault_credentials)
			provider_example "$name" "$S" "keys=$S"
			masked "$name" keys "its secret masked: ***"
			;;
		*) fail "$name has no stated result here: add it, so a new example runs with no inputs too" ;;
		esac
	done

	say "== walkthroughs (examples/README.md)"
	# Automation: the export of default applies with nothing drifted.
	orkctl automation export >"$READER_DIR/default.ork.yaml" 2>"$WORK/export.log" || { cat "$WORK/export.log" >&2; fail "automation export"; }
	orkctl automation apply "$READER_SEEN/default.ork.yaml" --check >"$WORK/export-check.log" 2>&1 ||
		{ cat "$READER_DIR/default.ork.yaml" "$WORK/export-check.log" >&2; fail "the export of default does not apply unchanged"; }
	say "  automation export: applies with nothing drifted"
	# Namespaces: a hold refuses a submit, and its release admits one.
	orkctl namespace update default --hold "smoke walkthrough" >"$WORK/hold.log" 2>&1 || { cat "$WORK/hold.log" >&2; fail "namespace update --hold"; }
	if orkctl run submit concurrency_latest >"$WORK/held-submit.log" 2>&1; then
		orkctl namespace update default --release-hold >"$WORK/hold.log" 2>&1 ||
			{ cat "$WORK/hold.log" >&2; say "  the hold on default could not be released: release it by hand"; }
		fail "a submit to a held namespace was accepted"
	fi
	grep -q "smoke walkthrough" "$WORK/held-submit.log" || { cat "$WORK/held-submit.log" >&2; fail "the held refusal does not carry the hold's reason"; }
	orkctl namespace update default --release-hold >"$WORK/hold.log" 2>&1 || { cat "$WORK/hold.log" >&2; fail "namespace update --release-hold"; }
	orkctl run submit concurrency_latest -w >"$WORK/released-submit.log" 2>&1 || { cat "$WORK/released-submit.log" >&2; fail "a submit after the hold's release"; }
	say "  namespace hold: refused, then released"
	# Runs: again, compared by status, and the evidence of the first.
	run_a="$(submitted_run "$WORK/example-decide_and_route.log")"
	[ -n "$run_a" ] || fail "no run of decide_and_route to run again"
	orkctl run again "$run_a" >"$WORK/again.log" 2>&1 || { cat "$WORK/again.log" >&2; fail "run again $run_a"; }
	run_b="$(submitted_run "$WORK/again.log")"
	[ -n "$run_b" ] || { cat "$WORK/again.log" >&2; fail "run again printed no run id"; }
	orkctl run watch "$run_b" >"$WORK/again-watch.log" 2>&1 || { cat "$WORK/again-watch.log" >&2; fail "run again's run $run_b did not succeed"; }
	orkctl run diff "$run_a" "$run_b" --only status >"$WORK/diff.log" 2>&1 || { cat "$WORK/diff.log" >&2; fail "run diff"; }
	grep -q "0 of 6 tasks differ; 6 identical" "$WORK/diff.log" || { cat "$WORK/diff.log" >&2; fail "run diff by status found a difference"; }
	orkctl run evidence export "$run_a" -o "$READER_SEEN/evidence.tar.gz" >"$WORK/evidence.log" 2>&1 || { cat "$WORK/evidence.log" >&2; fail "run evidence export"; }
	orkctl run evidence verify "$READER_SEEN/evidence.tar.gz" >"$WORK/verify.log" 2>&1 || { cat "$WORK/verify.log" >&2; fail "run evidence verify"; }
	grep -q "present members against MANIFEST.json" "$WORK/verify.log" || { cat "$WORK/verify.log" >&2; fail "run evidence verify verified nothing"; }
	say "  run again, run diff and run evidence: as the walkthrough says"

	say "== usage"
	# The Orker sees its tasks' cgroups (compose.yaml's orker: pid and cgroup
	# host), so an attempt's record says what its container used. Most tasks
	# here end within the first reading's 100 ms (ENDED_BEFORE_FIRST_SAMPLE),
	# so at least one attempt of all the examples' runs must be measured. Each
	# run is read in the namespace check_example ran it in (encrypted_run's is
	# its own). run_retention's run in short_lived is not read here: it is
	# retired within minutes, and its records are checked as reclaimed below.
	: >"$WORK/attempts.jsonl"
	for log in "$WORK"/example-*.log; do
		run="$(submitted_run "$log")"
		[ -n "$run" ] || continue
		run_ns="$(cat "${log%.log}.ns" 2>/dev/null || echo default)"
		orkctl -n "$run_ns" -j run attempts "$run" | tr -d '\n' >>"$WORK/attempts.jsonl" || fail "run attempts $run"
		echo >>"$WORK/attempts.jsonl"
	done
	measured="$(python3 -c 'import collections, json, sys
seen, why = [], collections.Counter()
for line in open(sys.argv[1]):
    if not line.strip():
        continue
    for a in json.loads(line).get("attempts", []):
        u = a.get("measured") or {}
        if u.get("method", "").removeprefix("MEASUREMENT_METHOD_") in ("CGROUP_V2", "CGROUP_V1"):
            seen.append(a.get("taskId", "?"))
        else:
            why[u.get("unmeasuredReason") or u.get("method") or "unset"] += 1
reasons = ", ".join(str(n) + " " + r for r, n in sorted(why.items()))
print(str(len(seen)) + " measured (" + " ".join(sorted(set(seen))) + "); unmeasured: " + reasons if seen else "none: " + reasons)' "$WORK/attempts.jsonl")" ||
		fail "the examples' attempts: unreadable"
	case "$measured" in
	none*) fail "no attempt of the examples has measured usage ($measured)" ;;
	esac
	say "  $measured"

	say "== the event source"
	# examples/orders_nats.source.yaml as its header says: created as shipped,
	# then one created order published to the stack's NATS, which starts one
	# run of orders_nats for that order. The source reads NATS where the smoke
	# published it: the bridge address on Linux, which needs no hosts entry on
	# a runner, or host.docker.internal on loopback, and the smoke's own port.
	broker="$ORK_DEV_BRIDGE_ADDR"
	[ "$broker" != 127.0.0.1 ] || broker=host.docker.internal
	orkctl event-source create orders -f examples/orders_nats.source.yaml \
		--with "url=nats://$broker:$ORKSTACK_NATS_PORT" >"$WORK/source.log" 2>&1 ||
		{ cat "$WORK/source.log" >&2; fail "create the event source orders"; }
	dc run --rm -T --no-deps --entrypoint nats seed -s nats://nats:4222 \
		pub orders.created '{"kind":"created","id":"A-1"}' >"$WORK/publish.log" 2>&1 ||
		{ cat "$WORK/publish.log" >&2; fail "publish an order to NATS"; }
	sourced=""
	for _ in $(seq 1 90); do
		orkctl -j event-source receipts orders >"$WORK/receipts.json" 2>"$WORK/receipts.err" || true
		sourced="$(python3 -c 'import json, sys
receipts = json.load(open(sys.argv[1])).get("receipts", [])
print(next((r.get("runId", "") for r in receipts if r.get("outcome", "").endswith("ACCEPTED")), ""))' "$WORK/receipts.json" 2>/dev/null || true)"
		[ -z "$sourced" ] || break
		sleep 2
	done
	[ -n "$sourced" ] || { cat "$WORK/receipts.json" "$WORK/receipts.err" >&2; orkctl event-source get orders >&2 || true; fail "the order was not accepted"; }
	orkctl run watch "$sourced" >"$WORK/sourced.log" 2>&1 || { cat "$WORK/sourced.log" >&2; fail "the run $sourced the order started"; }
	orkctl -j run get "$sourced" >"$WORK/sourced.json" || fail "run get $sourced"
	python3 -c 'import json, sys
run = json.load(open(sys.argv[1])); run = run.get("run", run)
ok = run.get("status", "").removeprefix("STATUS_") == "SUCCEEDED" and run.get("input", {}).get("data", {}).get("order") == "A-1"
sys.exit(0 if ok else 1)' "$WORK/sourced.json" || { cat "$WORK/sourced.json" >&2; fail "the run $sourced did not succeed for the order A-1"; }
	say "  orders: one order accepted, $sourced SUCCEEDED for A-1"
	orkctl event-source delete orders >"$WORK/source.log" 2>&1 || { cat "$WORK/source.log" >&2; fail "delete the event source orders"; }

	say "== the automation document"
	automation=(examples/poll_until_ready.ork.yaml examples/approval_gate.ork.yaml)
	orkctl orkflow create "${automation[@]}" >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "create the Orkflows the automation document names"; }
	orkctl automation apply examples/automation/examples.ork.yaml >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "apply the automation document"; }
	orkctl automation apply examples/automation/examples.ork.yaml --check >"$WORK/apply.log" 2>&1 || { cat "$WORK/apply.log" >&2; fail "the automation document drifted"; }
	orkctl schedule fire poll_exports >"$WORK/fire.log" 2>&1 || { cat "$WORK/fire.log" >&2; fail "schedule fire"; }
	scheduled=""
	for _ in $(seq 1 60); do
		orkctl -j run list -F origin.kind=SCHEDULE >"$WORK/scheduled.json"
		scheduled="$(python3 -c 'import json, sys; runs = json.load(open(sys.argv[1])).get("runs", []); print(runs[0]["id"] if runs else "")' "$WORK/scheduled.json")"
		[ -z "$scheduled" ] || break
		sleep 2
	done
	[ -n "$scheduled" ] || fail "the fired schedule started no run"
	orkctl run watch "$scheduled" >"$WORK/scheduled.log" 2>&1 || { tail -40 "$WORK/scheduled.log" >&2; fail "the scheduled run $scheduled did not succeed"; }
	orkctl schedule delete poll_exports >/dev/null
	say "  applied with no namespace to create; the fired schedule's run $scheduled SUCCEEDED"
	# The document's webhook delivers that run's RUN_SUCCEEDED to the stack's
	# receiver, which prints each delivery's headers and body.
	delivered=""
	for _ in $(seq 1 60); do
		dc logs --no-color --no-log-prefix webhook-receiver >"$WORK/receiver.log" 2>&1 || true
		# It prints each delivery's headers, one to a line, then its body.
		if grep -qF "\"x-ork-run-id\": \"$scheduled\"" "$WORK/receiver.log" &&
			grep -qF '"x-ork-event": "RUN_SUCCEEDED"' "$WORK/receiver.log"; then
			delivered=1
			break
		fi
		sleep 2
	done
	[ -n "$delivered" ] || { tail -40 "$WORK/receiver.log" >&2; fail "the webhook delivered no RUN_SUCCEEDED of $scheduled to the receiver"; }
	say "  the webhook delivered $scheduled's RUN_SUCCEEDED to the receiver"

	say "== telemetry"
	# The engine and the Orker push metrics to the Collector, which writes
	# them to Prometheus: both services' series are there.
	exported=""
	for _ in $(seq 1 60); do
		dc exec -T prometheus wget -q -O - 'http://127.0.0.1:9090/api/v1/query?query=count%20by%20(job)%20(target_info)' \
			>"$WORK/prometheus.json" 2>/dev/null || true
		if python3 -c 'import json, sys
jobs = {r["metric"].get("job") for r in json.load(open(sys.argv[1]))["data"]["result"]}
sys.exit(0 if {"ork", "orker"} <= jobs else 1)' "$WORK/prometheus.json" 2>/dev/null; then
			exported=1
			break
		fi
		sleep 2
	done
	[ -n "$exported" ] || { cat "$WORK/prometheus.json" >&2; fail "Prometheus holds no metrics of both ork and orker"; }
	[ "$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$ORKSTACK_GRAFANA_PORT/api/health")" = 200 ] ||
		fail "Grafana does not answer on 127.0.0.1:$ORKSTACK_GRAFANA_PORT"
	say "  Prometheus holds ork's and orker's metrics; Grafana answers"

	say "== run retention"
	# examples/run_retention.ork.yaml's run in short_lived: retired a minute
	# after it finished, at the next minutely cleanup pass, or the one after
	# it while the cluster is still deleting its execution. Its record stays;
	# its attempt records and its log are removed.
	retired=""
	for _ in $(seq 1 60); do
		orkctl -n short_lived -j run attempts "$retire_run" >"$WORK/retire-attempts.json" 2>"$WORK/retire-attempts.err" || true
		if python3 -c 'import json, sys
timings = json.load(open(sys.argv[1])).get("timings", [])
sys.exit(0 if timings and all(t.get("reclaimed") for t in timings) else 1)' "$WORK/retire-attempts.json" 2>/dev/null; then
			retired=1
			break
		fi
		sleep 5
	done
	[ -n "$retired" ] || { cat "$WORK/retire-attempts.json" "$WORK/retire-attempts.err" >&2; fail "run_retention's run $retire_run in short_lived was not retired within five minutes"; }
	orkctl -n short_lived -j run get "$retire_run" >"$WORK/retire-get.json" || fail "run get $retire_run after its retirement"
	python3 -c 'import json, sys; d = json.load(open(sys.argv[1])); r = d.get("run", d); sys.exit(r.get("status", "").removeprefix("STATUS_") != "SUCCEEDED")' \
		"$WORK/retire-get.json" || fail "the retired run $retire_run no longer reads SUCCEEDED"
	orkctl -n short_lived run logs "$retire_run" -t report >"$WORK/retire-logs.log" 2>&1 || true
	if grep -q "removed when the run is retired" "$WORK/retire-logs.log"; then fail "the retired run $retire_run still has its log"; fi
	say "  $retire_run retired: its record reads SUCCEEDED, its log and attempt records are gone"
fi

if [ -n "$VERSION" ]; then
	say "== signatures: OrkStack's own verifier, at create, submit and dispatch"
	"$ORKCTL" admin image-policy set --signing-key "release=$WORK/keys/release/cosign.pub" \
		--signing-key "other=$WORK/keys/other/cosign.pub" >"$WORK/policy.log" 2>&1 || { cat "$WORK/policy.log" >&2; fail "admin image-policy set"; }
	"$ORKCTL" namespace create signed --require-signed-by cosign:release >"$WORK/policy.log" 2>&1 || { cat "$WORK/policy.log" >&2; fail "namespace create signed"; }
	"$ORKCTL" namespace create other_signer --require-signed-by cosign:other >"$WORK/policy.log" 2>&1 || { cat "$WORK/policy.log" >&2; fail "namespace create other_signer"; }
	# The refusal shows the policy is judged, not waved through: the key
	# `other` signed nothing.
	if "$ORKCTL" -n other_signer orkflow create "$REPO/examples/each_fan_out.ork.yaml" >"$WORK/refused.log" 2>&1; then
		fail "a namespace that requires a key that signed nothing accepted each_fan_out"
	fi
	grep -q 'none verifies with key "other"' "$WORK/refused.log" || fail "the refusal is not the signature's: $(cat "$WORK/refused.log")"
	say "  refused under cosign:other: $(grep -m1 -o 'none verifies with key "other"' "$WORK/refused.log")"
	"$ORKCTL" -n signed orkflow create "$REPO/examples/each_fan_out.ork.yaml" >"$WORK/signed.log" 2>&1 || { cat "$WORK/signed.log" >&2; fail "create under cosign:release"; }
	"$ORKCTL" -n signed run submit each_fan_out -w >"$WORK/signed.log" 2>&1 || { cat "$WORK/signed.log" >&2; fail "run submit --watch under cosign:release"; }
	signed_run="$(submitted_run "$WORK/signed.log")"
	[ -n "$signed_run" ] || fail "no run id in: $(tail -3 "$WORK/signed.log")"
	grep -q "finished with status SUCCEEDED" "$WORK/signed.log" || fail "the signed run did not finish SUCCEEDED: $(tail -3 "$WORK/signed.log")"
	say "  $signed_run SUCCEEDED in a namespace that requires cosign:release"
fi

say "== ui"
# The engine serves the UI on its own port: a client route boots from the
# build's index.html, whose scripts are the build's content-hashed files
# under /_app/immutable/. The placeholder an ork built without the UI serves
# names none, so this tells the real build from it.
UI="http://127.0.0.1:$ORKSTACK_API_PORT"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$UI/orkflows")" = 200 ] || fail "$UI/orkflows does not answer 200"
# Read whole before grep, so grep's early exit cannot fail curl under pipefail.
page="$(curl -s "$UI/orkflows")"
grep -qF '/_app/immutable/' <<<"$page" || fail "$UI/orkflows is not the UI's build (no /_app/immutable/ in it): ork serves the placeholder"
gallery="$(curl -s "$UI/orkflows/+new/examples.json")"
grep -q 'each_fan_out' <<<"$gallery" || fail "the UI's example gallery ($UI/orkflows/+new/examples.json) does not list each_fan_out"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$UI/orkflows/+new/examples/each_fan_out.ork.yaml")" = 200 ] ||
	fail "$UI/orkflows/+new/examples/each_fan_out.ork.yaml does not answer 200"
# The browser's handshake from the page's own origin, the host it connects
# to: the bridge's default admits it. A refused upgrade answers 403.
ws="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 \
	-H 'Connection: Upgrade' -H 'Upgrade: websocket' \
	-H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==' \
	-H "Origin: $UI" -H "Authorization: Bearer $(cat "$ORK_TOKEN_FILE")" \
	"$UI/ws/runs/ork-probe-nonexistent?from_sequence=0" || true)"
[ "$ws" = 404 ] || fail "the engine answers the UI's WebSocket with $ws (403 means it refuses its own origin)"
say "  /orkflows is the UI's build, the gallery lists each_fan_out, the WebSocket from the UI's origin is accepted"

say "quickstart-smoke: PASS (${VERSION:-quickstart}, $TOKEN)"
