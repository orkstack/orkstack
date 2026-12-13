#!/usr/bin/env bash
# read-audit.sh OUT: report which repository files the unit lane reads
# (docs/PROOFS.md, "The read audit"). A report, never a gate: a path missing
# from it is not shown to be unread. It runs each package's unit test binary
# from that package's directory (no -short, as the unit gate runs) with -test.testlogfile (the record `go test`
# itself keeps to decide a cached result is stale), unites that with
# `go list -test -deps -json` (the compiled and embedded files no run-time
# trace shows) and the whole directories a container reads (docker build
# contexts, bind-mount sources), then reduces them to repository-relative
# paths. A package that could not be built or wrote no log is named in the
# report; a broken toolchain or module fails the run (exit 2) rather than
# publishing a near-empty report. Never run on the shared proof host.
set -uo pipefail
out="${1:?usage: read-audit.sh OUT}"
root="$(git rev-parse --show-toplevel)"
cd "$root"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
audit="$work/proofrun"
go build -o "$audit" ./test/tools/proofrun || exit 2

go list -test -deps -json ./... >"$work/golist.json" 2>"$work/golist.err" || { cat "$work/golist.err" >&2; exit 2; }
[ -s "$work/golist.json" ] || { echo "read-audit: go list produced nothing" >&2; exit 2; }
go list -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}} {{.Dir}}{{end}}' ./... >"$work/pkgs.txt" 2>"$work/pkgs.err" || { cat "$work/pkgs.err" >&2; exit 2; }
[ -s "$work/pkgs.txt" ] || { echo "read-audit: no package with tests" >&2; exit 2; }

args=()
skipped=()
n=0
while read -r pkg dir; do
	n=$((n + 1))
	bin="$work/t$n.test"
	if ! go test -c -o "$bin" "$pkg" >/dev/null 2>&1 || [ ! -f "$bin" ]; then
		skipped+=("$pkg (did not build)")
		continue
	fi
	log="$work/t$n.log"
	# A clean environment: the test binary needs no runner variable. -count=1
	# is the binary's default; the log is per package and never cached.
	# No -short, as the unit gate runs. A panic, a timeout or an os.Exit in
	# TestMain leaves the log empty or cut short: such a package is named in
	# the report, never counted as audited.
	status=0
	(cd "$dir" && env -i PATH="$PATH" HOME="${HOME:-/nonexistent}" GOCACHE="$(go env GOCACHE)" GOPATH="$(go env GOPATH)" \
		"$bin" -test.count=1 -test.timeout=10m -test.testlogfile="$log" >/dev/null 2>&1) || status=$?
	if [ -f "$log" ] && [ "$(head -n1 "$log")" = "# test log" ]; then
		args+=(-testlog "$dir=$log")
		[ "$status" -ne 0 ] && skipped+=("$pkg (tests failed, exit $status: its reads before the failure are counted)")
	else
		skipped+=("$pkg (no complete log, exit $status)")
	fi
done <"$work/pkgs.txt"

notes=(-note "packages with a complete log: $((${#args[@]}/2)) of $n; named below: ${#skipped[@]}")
for s in "${skipped[@]}"; do notes+=(-note "not audited: $s"); done

"$audit" read-audit -root "$root" -out "$out" -golist "$work/golist.json" \
	-dir deploy -dir images -dir test/fixtures "${notes[@]}" "${args[@]}"
exit $?
