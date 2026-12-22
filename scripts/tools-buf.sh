#!/usr/bin/env bash
# tools-buf.sh — download and build the buf tool module (tools/buf) with an
# explicit Go environment, never the user's go env file or a go.work.
#
#   scripts/tools-buf.sh download        go -C tools/buf mod download, then list -deps
#   scripts/tools-buf.sh build <out>     build buf at the pinned version to <out>
#
# Exit status: 0 success, 77 a missing prerequisite (transport failure, or the
# host's Go older than tools/buf's go line), 1 any other failure, 2 usage.
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TRANSPORT_FILE="$REPO/scripts/transport-errors.txt"

usage() {
	echo "usage: scripts/tools-buf.sh download | build <out>" >&2
	exit 2
}

# transport_phrases prints the transport sections of transport-errors.txt
# (git/curl/ssh and Go client), not the refusal section.
transport_phrases() {
	awk '
		/^#/ {
			l = tolower($0)
			if (l ~ /^# *refusal/) sec = "refusal"
			else if (l ~ /^# *git/) sec = "transport"
			else if (l ~ /^# *go/) sec = "transport"
			next
		}
		/^[[:space:]]*$/ { next }
		sec == "transport" { print }
	' "$TRANSPORT_FILE"
}

# classify_failure is the download failure classification, in the security
# order design PROTO-BREAKING point 5 states: checksum/security first, then a
# too-old host Go, then transport (77), then proxy/version errors and anything
# else (1).
classify_download_failure() {
	local log="$1"
	if grep -Eiq 'checksum mismatch|SECURITY ERROR' "$log"; then
		return 1
	fi
	if grep -Eiq 'requires go >=' "$log"; then
		grep -Eio 'requires go >= *[0-9][^ )]*' "$log" | head -n1 >&2 || true
		return 77
	fi
	if transport_phrases | grep -Fiq -f - "$log"; then
		return 77
	fi
	if grep -Eiq '410 Gone|unknown revision|invalid version' "$log"; then
		return 1
	fi
	return 1
}

# run_go sets the explicit environment every go command of this script runs
# under (its first argument is GOPROXY). With GOENV=off, empty
# GONOSUMDB/GOPRIVATE/GOINSECURE override the go env file instead of falling
# back to it.
run_go() {
	local proxy="$1"
	shift
	env \
		GOWORK=off GOENV=off GOFLAGS=-mod=readonly \
		GOPROXY="$proxy" \
		GOSUMDB=sum.golang.org \
		GONOSUMDB= GOPRIVATE= GOINSECURE= \
		GOTOOLCHAIN=local \
		"$@"
}

cmd="${1:-}"
case "$cmd" in
download)
	[ "$#" -eq 1 ] || usage
	log="$(mktemp)"
	trap 'rm -f "$log"' EXIT
	# mod download fetches the module graph; list -deps fetches every module
	# the buf build's whole graph needs, so build with GOPROXY=off needs no
	# network.
	if ! run_go https://proxy.golang.org go -C "$REPO/tools/buf" mod download >"$log" 2>&1 ||
		! run_go https://proxy.golang.org go -C "$REPO/tools/buf" list -deps github.com/bufbuild/buf/cmd/buf >>"$log" 2>&1; then
		classify_download_failure "$log"
		rc=$?
		cat "$log" >&2
		exit "$rc"
	fi
	;;
build)
	[ "$#" -eq 2 ] || usage
	out="$2"
	[ -n "$out" ] || usage
	log="$(mktemp)"
	trap 'rm -f "$log"' EXIT
	if ! run_go off go -C "$REPO/tools/buf" build -o "$out" github.com/bufbuild/buf/cmd/buf >"$log" 2>&1; then
		if grep -Eiq 'requires go >=' "$log"; then
			cat "$log" >&2
			exit 77
		fi
		cat "$log" >&2
		exit 1
	fi
	;;
*)
	usage
	;;
esac
