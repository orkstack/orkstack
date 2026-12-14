#!/usr/bin/env bash
# release-notes.sh — keep every published release's notes equal to its
# CHANGELOG.md section.
#
#   make release-notes-check                      every published vX.Y.Z
#   make release-notes-check ANCESTORS_ONLY=1     only those whose tag is an
#                                                 ancestor of HEAD
#   make release-notes-publish VERSION=vX.Y.Z     republish one, after a diff and a yes
#
# A release's notes are its CHANGELOG.md section, word for word (docs/PROOFS.md
# §10). check compares the body each published release shows, above its image
# footer, with `dist notes-check` against this tree's CHANGELOG.md, and fails
# naming each version that differs and its first differing line. publish
# rebuilds one release's body from the section, keeps the footer the release
# already has (its digests), shows the diff, and edits the release only after
# a yes typed at a terminal; it refuses a release whose body has no footer. A
# release body is never edited by hand.
#
# check --ancestors-only is the mode nightly.yml runs off develop (on a release
# candidate): it checks only the published releases whose tags are ancestors
# of HEAD, so a backport's tree, which lacks the newer series' sections,
# passes; release.yml's CHANGELOG checks cover the rest (docs/PROOFS.md §10).
# A published tag this checkout does not hold fails it: only a full clone
# (fetch-depth 0) can say a tag is not an ancestor.
#
# Both read the releases over the network with gh, so they are in no proof;
# nightly.yml runs check. ORK_RELEASE_REPO names another repository
# (default orkstack/orkstack). Exit: 0 in sync or published, 1 a release
# differs or a step failed, 2 an invalid invocation.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

REPO="${ORK_RELEASE_REPO:-orkstack/orkstack}"
usage() {
	echo "usage: scripts/release-notes.sh check [--ancestors-only] | publish vX.Y.Z" >&2
	exit 2
}
[ $# -ge 1 ] || usage
for tool in gh jq; do
	command -v "$tool" >/dev/null || { echo "release-notes: $tool is not on PATH" >&2; exit 1; }
done

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
go build -o "$work/dist" ./internal/dist/cmd/dist

# body TAG FILE writes the body the release TAG publishes now into FILE,
# ending in exactly one newline, so a republish never grows its footer.
body() {
	local text
	text="$(gh release view "$1" --repo "$REPO" --json body --jq .body)"
	printf '%s\n' "$text" >"$2"
}

case "$1" in
check)
	ancestors_only=0
	case "$#:${2:-}" in
	1:) ;;
	2:--ancestors-only) ancestors_only=1 ;;
	*) usage ;;
	esac
	# gh's answer goes to a file first, so a gh that fails, or answers with
	# anything but a JSON list, stops the check: a process substitution would
	# hide its exit status, and an empty list would read as "nothing to check".
	gh release list --repo "$REPO" --limit 1000 --json tagName,isDraft >"$work/releases.json" ||
		{ echo "release-notes: could not list $REPO's releases with gh: nothing was checked" >&2; exit 1; }
	jq -e 'type == "array"' "$work/releases.json" >/dev/null 2>&1 ||
		{ echo "release-notes: gh's answer for $REPO's releases is not a JSON list: nothing was checked" >&2; exit 1; }
	jq -r '.[] | select(.isDraft | not) | .tagName' "$work/releases.json" >"$work/tags.all" ||
		{ echo "release-notes: cannot read the tags in gh's answer: nothing was checked" >&2; exit 1; }
	mapfile -t tags < <(grep -E '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$' "$work/tags.all" | sort -V || true)
	if [ ${#tags[@]} -eq 0 ]; then
		echo "release-notes: $REPO has no published vX.Y.Z release"
		exit 0
	fi
	failed=0
	for tag in "${tags[@]}"; do
		if [ "$ancestors_only" = 1 ]; then
			if ! git rev-parse --verify --quiet "refs/tags/$tag^{commit}" >/dev/null; then
				echo "release-notes: $tag is published, and this checkout does not hold its tag: fetch every tag (fetch-depth 0)" >&2
				failed=1
				continue
			fi
			rc=0
			git merge-base --is-ancestor "refs/tags/$tag" HEAD || rc=$?
			case "$rc" in
			0) ;;
			1)
				echo "release-notes: $tag is not an ancestor of HEAD; not checked here"
				continue
				;;
			*)
				echo "release-notes: cannot tell whether $tag is an ancestor of HEAD (git merge-base exit $rc)" >&2
				failed=1
				continue
				;;
			esac
		fi
		body "$tag" "$work/$tag.md"
		"$work/dist" notes-check -version "$tag" -body "$work/$tag.md" || failed=1
	done
	exit "$failed"
	;;
publish)
	[ $# -eq 2 ] || usage
	tag="$2"
	body "$tag" "$work/published.md"
	"$work/dist" notes-republish -version "$tag" -body "$work/published.md" >"$work/new.md"
	if "$work/dist" notes-check -version "$tag" -body "$work/published.md" >/dev/null 2>&1; then
		echo "release-notes: $tag already matches its CHANGELOG.md section; nothing to publish"
		exit 0
	fi
	diff -u --label "$tag as published" --label "$tag from CHANGELOG.md" "$work/published.md" "$work/new.md" || true
	if [ ! -t 0 ]; then
		echo "release-notes: publishing needs a yes typed at a terminal; nothing was published" >&2
		exit 1
	fi
	read -r -p "Publish this body to the $tag release of $REPO? [y/N] " answer
	case "$answer" in
	y | Y | yes) ;;
	*) echo "release-notes: nothing was published"; exit 1 ;;
	esac
	gh release edit "$tag" --repo "$REPO" --notes-file "$work/new.md" >/dev/null
	body "$tag" "$work/after.md"
	"$work/dist" notes-check -version "$tag" -body "$work/after.md"
	;;
*)
	usage
	;;
esac
