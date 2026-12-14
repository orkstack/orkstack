#!/usr/bin/env bash
# github-merge-gate.sh — enable, or check, the GitHub side of the merge gate.
#
#   make github-merge-gate                 check only (default)
#   make github-merge-gate APPLY=1         apply the queue-less mode
#   make github-merge-gate APPLY=1 QUEUE=1 also apply the merge queue
#                                          (APPLY=1 alone switches back)
#   make github-merge-gate CODEOWNER_REVIEW=0   leave code-owner review out
#   make github-release-rulesets           the release rulesets, a dry run
#   make github-release-rulesets APPLY=1   apply them
#   scripts/github-merge-gate.sh --verify-landed SHA
#
# Every change lands on develop, the default branch, and the merge gate is
# develop's (develop-proof-gate, its ref named explicitly, so it cannot move
# if the default branch changes). main holds only released code; the release
# rulesets keep it so (docs/PROOFS.md §10): main-history and develop-history
# (no deletion, no force push, no bypass), main-release (only the release App
# updates main), release-candidates (only the repository admin pushes a
# validate/release/** candidate, which runs its own release.yml) and the
# hand-made "release tags" ruleset, adopted by name (only the release App
# creates, moves or deletes a v* tag). No ruleset on main may ever add
# required_linear_history: main moves by a merge after an out-of-band patch.
# The release rulesets are applied apart from the merge gate, by
# --release-rulesets; the App's id comes from RELEASE_APP_ID, or from the
# existing "release tags" ruleset's one App bypass.
#
# The gate is built and not enforced until the apply is run: rulesets and
# branch protection are refused on a private repository, and this script is
# the one command that applies them to a public one. Check mode is read-only.
#
# Every ruleset body is UNVERIFIED against the API until it has been applied:
# this script's apply has not been run. Read the API's answer
# before anything else.
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

APPLY="${APPLY:-0}"
QUEUE="${QUEUE:-0}"
CODEOWNER_REVIEW="${CODEOWNER_REVIEW:-1}"
MODE=check
VERIFY_LANDED=""
RELEASE_RULESETS=0
while [ $# -gt 0 ]; do
	case "$1" in
	--check) MODE=check; shift ;;
	--apply) MODE=apply; shift ;;
	--verify-landed) VERIFY_LANDED="$2"; shift 2 ;;
	--release-rulesets) RELEASE_RULESETS=1; shift ;;
	-h | --help) sed -n '2,35p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
	*) echo "unknown argument: $1" >&2; exit 2 ;;
	esac
done
[ "$APPLY" = 1 ] && MODE=apply

fail=0
bad() { printf 'FAIL: %s\n' "$*"; fail=1; }
ok() { printf 'ok:   %s\n' "$*"; }
warn() { printf 'warn: %s\n' "$*"; }

# gh_read <args…>: gh's answer in GH_OUT. Status 0 is an answer, 44 is a 404
# (the resource is absent), anything else is an error that is never to be read
# as "absent": a caller fails closed on it. On a failure GH_OUT holds gh's
# stderr, so the caller's message carries gh's reason.
GH_OUT=""
gh_read() {
	local errf rc
	errf="$(mktemp)"
	GH_OUT="$(gh "$@" 2>"$errf")"
	rc=$?
	if [ "$rc" -ne 0 ]; then
		GH_OUT="$(tr '\n' ' ' <"$errf" | sed -E 's/ +$//')"
		[ -n "$GH_OUT" ] || GH_OUT="gh exited $rc with no message"
		if grep -q 'HTTP 404' "$errf"; then rc=44; fi
	fi
	rm -f "$errf"
	return "$rc"
}

for tool in gh git jq; do
	command -v "$tool" >/dev/null 2>&1 || { bad "$tool is not on PATH"; echo "github-merge-gate: cannot check"; exit 1; }
done
if ! gh auth status >/dev/null 2>&1; then
	bad "gh auth status failed"
	echo "github-merge-gate: cannot check"; exit 1
fi

owner="$(gh repo view --json owner --jq .owner.login 2>/dev/null)"
name="$(gh repo view --json name --jq .name 2>/dev/null)"
[ -n "$owner" ] && [ -n "$name" ] || { bad "not in a GitHub repository"; exit 1; }
repo="$owner/$name"
api="repos/$repo"

# The release rulesets of docs/PROOFS.md §10, one file each under
# scripts/github/; checked (a dry run that writes nothing) unless APPLY=1.
release_rulesets="main-history main-release develop-history release-candidates release-tags"
if [ "$RELEASE_RULESETS" = 1 ]; then
	gh_read api "$api/rulesets" || { bad "cannot read the rulesets of $repo: $GH_OUT"; exit 1; }
	existing="$GH_OUT"
	app_id="${RELEASE_APP_ID:-}"
	if [ -z "$app_id" ]; then
		tags_id="$(jq -r '[.[]? | select(.name == "release tags") | .id][0] // ""' <<<"$existing")"
		if [ -n "$tags_id" ]; then
			gh_read api "$api/rulesets/$tags_id" || { bad "cannot read ruleset $tags_id (release tags): $GH_OUT"; exit 1; }
			app_id="$(jq -r '[.bypass_actors[]? | select(.actor_type == "Integration") | .actor_id] | if length == 1 then .[0] | tostring else "" end' <<<"$GH_OUT")"
		fi
	fi
	if [[ "$app_id" =~ ^[0-9]+$ ]]; then
		ok "the release App is integration $app_id"
	elif [ "$MODE" = apply ]; then
		bad "no release App id: set RELEASE_APP_ID, or keep exactly one App bypass on the \"release tags\" ruleset"
		exit 1
	else
		warn "no release App id: RELEASE_APP_ID, or the \"release tags\" ruleset's one App bypass, is needed to apply"
		app_id=0
	fi
	for file in $release_rulesets; do
		src="scripts/github/ruleset-$file.json"
		body="$(jq --argjson app "$app_id" '(.bypass_actors[]? | select(.actor_type == "Integration") | .actor_id) |= $app' "$src")" ||
			{ bad "cannot read $src"; exit 1; }
		rs_name="$(jq -r .name <<<"$body")"
		jq -e '[.rules[]? | select(.type == "required_linear_history")] | length == 0' >/dev/null <<<"$body" ||
			{ bad "$src adds required_linear_history: main moves by a merge after an out-of-band patch"; exit 1; }
		id="$(jq -r --arg n "$rs_name" '[.[]? | select(.name == $n) | .id][0] // ""' <<<"$existing")"
		verb=create
		[ -z "$id" ] || verb=update
		if [ "$MODE" = apply ]; then
			echo "UNVERIFIED against the API until applied once: --- $src"
			printf '%s\n' "$body"
			if [ "$verb" = update ]; then
				printf '%s\n' "$body" | gh api --method PUT "$api/rulesets/$id" --input - >/dev/null || { bad "updating $rs_name failed; read the API's answer above"; exit 1; }
			else
				printf '%s\n' "$body" | gh api --method POST "$api/rulesets" --input - >/dev/null || { bad "creating $rs_name failed; read the API's answer above"; exit 1; }
			fi
			ok "${verb}d ruleset $rs_name"
		else
			echo "would $verb $rs_name, from $src:"
			printf '%s\n' "$body"
		fi
	done
	if [ "$MODE" = apply ]; then
		echo "github-release-rulesets: applied."
	else
		echo "github-release-rulesets: a dry run; nothing was written. APPLY=1 applies these bodies."
	fi
	exit "$fail"
fi

if [ -n "$VERIFY_LANDED" ]; then
	# The first merge through either mode: prove that the artifact's tree is
	# the landed commit's tree.
	# Pass the commit that landed on develop. The queue-less mode lands a
	# GitHub-made squash commit that carries no check run and has one parent (the
	# run is on the pull request's head, which only GitHub can name), so the pull
	# request that landed it is asked for when the landed commit has none; the
	# squash commit's tree equals the head's merged tree, because the branch
	# contains develop's old tip.
	sha="$(git rev-parse "$VERIFY_LANDED")"
	tree="$(git rev-parse "$sha^{tree}")"
	tmp="$(mktemp -d)"
	trap 'rm -rf "$tmp"' EXIT
	proof_run_of() { # <sha> -> the run id in RUN_ID; status 1 on an API error
		gh_read api "$api/commits/$1/check-runs" --jq '[.check_runs[] | select(.name=="proof" and .app.id==15368)][0].details_url // ""' || return 1
		RUN_ID="$(printf '%s\n' "$GH_OUT" | sed -E 's#.*/runs/([0-9]+).*#\1#')"
		case "$RUN_ID" in *[!0-9]*) RUN_ID="" ;; esac
		return 0
	}
	RUN_ID=""
	proof_run_of "$sha" || { bad "cannot read the check runs of $sha: $GH_OUT"; exit 1; }
	run_id="$RUN_ID"
	from="$sha"
	if [ -z "$run_id" ]; then
		gh_read api "$api/commits/$sha/pulls" --jq "[.[] | select(.merge_commit_sha == \"$sha\")][0].head.sha // \"\"" ||
			{ bad "cannot read the pull requests of $sha: $GH_OUT"; exit 1; }
		head_sha="$GH_OUT"
		if [ -n "$head_sha" ]; then
			proof_run_of "$head_sha" || { bad "cannot read the check runs of $head_sha: $GH_OUT"; exit 1; }
			run_id="$RUN_ID"
			from="$head_sha"
		fi
	fi
	[ -n "$run_id" ] || { bad "no proof check run on $sha, nor on the head of a pull request that landed it"; exit 1; }
	# A pattern download puts each artifact in a directory of its own name;
	# the run's last attempt is the proof that decided the check.
	gh run download "$run_id" -R "$repo" -p "proof-$run_id-a*" -D "$tmp" 2>/dev/null || true
	proof_dir="$(find "$tmp" -mindepth 1 -maxdepth 1 -type d -name "proof-$run_id-a*" 2>/dev/null | sort -V | tail -n1)"
	if [ -z "$proof_dir" ] && [ -f "$tmp/proof.json" ]; then
		proof_dir="$tmp"
	fi
	[ -n "$proof_dir" ] && [ -f "$proof_dir/proof.json" ] || { bad "proof run $run_id left no proof-$run_id-a* artifact with a proof.json"; exit 1; }
	got="$(jq -r .tree "$proof_dir/proof.json" 2>/dev/null)"
	if [ "$got" = "$tree" ]; then
		[ "$from" = "$sha" ] || ok "$sha carries no proof check run; read the pull request head $from"
		ok "proof run $run_id ($(basename "$proof_dir")) measured tree $tree, which is $sha's tree"
		exit 0
	fi
	bad "proof run $run_id measured tree ${got:-<none>}, and $sha's tree is $tree"
	exit 1
fi

repo_json="$(gh api "$api" 2>/dev/null)" || { bad "cannot read $api"; exit 1; }
visibility="$(jq -r '.visibility // ""' <<<"$repo_json")"
owner_type="$(jq -r '.owner.type // ""' <<<"$repo_json")"
admin="$(jq -r '.permissions.admin // false' <<<"$repo_json")"
squash="$(jq -r '.allow_squash_merge // false' <<<"$repo_json")"
squash_title="$(jq -r '.squash_merge_commit_title // ""' <<<"$repo_json")"
squash_message="$(jq -r '.squash_merge_commit_message // ""' <<<"$repo_json")"
merge_commit="$(jq -r '.allow_merge_commit // false' <<<"$repo_json")"
rebase_merge="$(jq -r '.allow_rebase_merge // false' <<<"$repo_json")"

[ "$admin" = true ] && ok "you are an administrator of $repo" || bad "you are not an administrator of $repo"
[ "$visibility" = public ] && ok "$repo is public" || bad "$repo is $visibility: rulesets are refused on a private repository; the gate is not enforced until it is public"
[ "$owner_type" = Organization ] && ok "$repo is owned by an Organization" || {
	if [ "$QUEUE" = 1 ]; then
		bad "the merge queue needs an Organization-owned repository, and $repo is owned by a User:"
		echo "      1. convert the $owner account to an organization, or"
		echo "      2. transfer $repo to an organization."
		echo "      The queue-less mode needs neither: run without QUEUE=1."
	else
		ok "$repo is owned by a User; the queue-less mode needs no organization"
	fi
}
[ "$squash" = true ] && ok "squash merging is allowed" || bad "allow_squash_merge is false: both modes land one squash commit whose parent is develop's old tip"
default_branch="$(jq -r '.default_branch // ""' <<<"$repo_json")"
[ "$default_branch" = develop ] && ok "the default branch is develop" || bad "the default branch is ${default_branch:-unknown}, want develop: pull requests, Dependabot and the schedules follow it"
[ "$squash_title" = PR_TITLE ] && ok "a squash commit's subject is its pull request's title" || bad "squash_merge_commit_title is ${squash_title:-unset}, want PR_TITLE: the pr-title check validates the title, and any other default can land a subject nobody checked"
[ "$squash_message" = PR_BODY ] && ok "a squash commit's body is its pull request's description" || bad "squash_merge_commit_message is ${squash_message:-unset}, want PR_BODY: the description names the tests that prove the change and quotes the proof"
[ "$merge_commit" = true ] && warn "allow_merge_commit is true: the ruleset refuses a merge commit anyway; turn it off so the merge box offers only squash"
[ "$rebase_merge" = true ] && warn "allow_rebase_merge is true: the ruleset refuses a rebase anyway; turn it off so the merge box offers only squash"

git fetch origin develop --quiet 2>/dev/null || bad "git fetch origin develop failed"
origin_tree="$(git rev-parse origin/develop^{tree} 2>/dev/null)"
local_tree="$(git rev-parse develop^{tree} 2>/dev/null)"
if [ -n "$origin_tree" ] && [ "$origin_tree" = "$local_tree" ]; then
	ok "origin/develop is the merged tree"
else
	bad "origin/develop (${origin_tree:-none}) is not local develop (${local_tree:-none}): push develop before enabling the gate"
fi
if git cat-file -e origin/develop:.github/workflows/proof.yml 2>/dev/null; then
	ok "origin/develop holds .github/workflows/proof.yml"
else
	bad "origin/develop has no .github/workflows/proof.yml"
fi
# Precondition 10: CODEOWNERS exists and names an account that can approve,
# that is, one with write access. Otherwise the owner-review ruleset blocks
# every pull request that touches a gate file.
owners_fail() { if [ "$CODEOWNER_REVIEW" = 1 ]; then bad "$* (CODEOWNER_REVIEW=0 leaves code-owner review out)"; else warn "$*; code-owner review is off"; fi; }
if git cat-file -e origin/develop:.github/CODEOWNERS 2>/dev/null; then
	ok "origin/develop holds .github/CODEOWNERS"
	writers=""
	for owner in $(git show origin/develop:.github/CODEOWNERS 2>/dev/null | sed -e 's/#.*//' | tr -s ' \t' '\n' | grep '^@' | sort -u); do
		who="${owner#@}"
		case "$who" in
		*/*)
			# A team: its permission on this repository.
			push="$(gh api -H 'Accept: application/vnd.github.v3.repository+json' "orgs/${who%%/*}/teams/${who#*/}/repos/$repo" --jq '.permissions.push // false' 2>/dev/null || true)"
			[ "$push" = true ] && writers="$writers $owner"
			;;
		*)
			perm="$(gh api "$api/collaborators/$who/permission" --jq '.permission // ""' 2>/dev/null || true)"
			case "$perm" in admin | maintain | write) writers="$writers $owner" ;; esac
			;;
		esac
	done
	if [ -n "$writers" ]; then
		ok "CODEOWNERS names an account with write access:$writers"
	else
		owners_fail "CODEOWNERS at origin/develop names no account with write access to $repo"
	fi
else
	owners_fail "origin/develop has no .github/CODEOWNERS"
fi

actions_enabled="$(gh api "$api/actions/permissions" --jq '.enabled // false' 2>/dev/null)"
[ "$actions_enabled" = true ] && ok "Actions are enabled" || bad "Actions are disabled"

nightly="$(gh api "$api/actions/workflows/nightly.yml" 2>/dev/null | jq -r '.state // ""' 2>/dev/null)"
if [ "$nightly" = active ]; then
	ok "nightly.yml is active"
else
	warn "nightly.yml is ${nightly:-missing}; GitHub disables a schedule after 60 days without activity: gh workflow enable nightly.yml"
fi

full_develop="$(gh api "$api/actions/workflows/full-develop.yml" 2>/dev/null | jq -r '.state // ""' 2>/dev/null)"
if [ "$full_develop" = active ]; then
	ok "full-develop.yml is active"
else
	warn "full-develop.yml is ${full_develop:-missing}; GitHub disables a schedule after 60 days without activity: gh workflow enable full-develop.yml"
fi

# Precondition 6: the GitHub Actions app has reported a successful `proof`
# check on some commit: develop's tip, or the head of the newest successful run
# of proof.yml (a pull request's head, or a validate/full push). A required
# check with an integration_id needs that report first. GitHub's commits
# endpoint takes a SHA or a branch, never a remote-tracking name.
check_success() { # <sha> <check name>
	gh api "$api/commits/$1/check-runs?check_name=$2" 2>/dev/null |
		jq --arg name "$2" '[.check_runs[]? | select(.name==$name and .app.id==15368 and .conclusion=="success")] | length' 2>/dev/null || echo 0
}
develop_sha="$(git rev-parse origin/develop 2>/dev/null)"
check_proof=0
[ -n "$develop_sha" ] && check_proof="$(check_success "$develop_sha" proof)"
if ! [ "${check_proof:-0}" -gt 0 ] 2>/dev/null; then
	run_sha="$(gh api "$api/actions/workflows/proof.yml/runs?status=success&per_page=1" --jq '.workflow_runs[0].head_sha // ""' 2>/dev/null || true)"
	[ -n "$run_sha" ] && check_proof="$(check_success "$run_sha" proof)"
fi
if [ "${check_proof:-0}" -gt 0 ] 2>/dev/null; then
	ok "the GitHub Actions app (15368) has reported a successful proof check"
else
	bad "no successful proof check from the GitHub Actions app (15368) yet: run proof.yml once (a validate/full/** push or a pull request with ci:proof) before requiring it"
fi

# The same for pr-title, which reports only on a pull request's head: the head
# of the newest successful run of pr-title.yml.
check_title=0
title_sha="$(gh api "$api/actions/workflows/pr-title.yml/runs?status=success&per_page=1" --jq '.workflow_runs[0].head_sha // ""' 2>/dev/null || true)"
[ -n "$title_sha" ] && check_title="$(check_success "$title_sha" pr-title)"
if [ "${check_title:-0}" -gt 0 ] 2>/dev/null; then
	ok "the GitHub Actions app (15368) has reported a successful pr-title check"
else
	bad "no successful pr-title check from the GitHub Actions app (15368) yet: open a pull request with a Conventional Commit title once before requiring it"
fi

# A 404 is "absent"; any other error is not, and fails closed.
rulesets='[]'
rulesets_read=false
if gh_read api "$api/rulesets"; then
	rulesets="$GH_OUT"
	rulesets_read=true
elif [ $? -eq 44 ]; then
	rulesets_read=true
else
	bad "cannot read the rulesets of $repo: $GH_OUT"
fi
# The release rulesets and the release environment (docs/PROOFS.md §10):
# reported here, applied by make github-release-rulesets APPLY=1. A read that
# failed is said once, never reported as every ruleset "not applied".
if [ "$rulesets_read" = true ]; then
	for file in $release_rulesets; do
		rs_name="$(jq -r .name "scripts/github/ruleset-$file.json")"
		if jq -e --arg n "$rs_name" 'any(.[]?; .name == $n)' >/dev/null 2>&1 <<<"$rulesets"; then
			ok "ruleset $rs_name is applied"
		else
			warn "ruleset $rs_name is not applied: make github-release-rulesets APPLY=1"
		fi
	done
else
	bad "cannot tell which release rulesets are applied: the rulesets of $repo could not be read"
fi
if gh_read api "$api/environments/release/deployment-branch-policies" --jq '.branch_policies[]? | .name + " " + .type'; then
	policies="$(sort <<<"$GH_OUT" | grep -v '^$' || true)"
	if [ "$policies" = "$(printf 'v* tag\nvalidate/release/v* branch')" ]; then
		ok "the release environment admits exactly branch validate/release/v* and tag v*"
	else
		warn "the release environment admits [$(tr '\n' ';' <<<"$policies")], want exactly branch validate/release/v* and tag v*: scripts/release-signing-setup.sh sets them"
	fi
elif [ $? -eq 44 ]; then
	warn "the release environment has no deployment policies: scripts/release-signing-setup.sh sets them"
else
	bad "cannot read the release environment's deployment policies: $GH_OUT"
fi
mode_var=""
mode_read=ok
if gh_read api "$api/actions/variables/MERGE_GATE_MODE"; then
	mode_var="$(jq -r '.value // ""' <<<"$GH_OUT" 2>/dev/null)"
elif [ $? -ne 44 ]; then
	mode_read=failed
	bad "cannot read the MERGE_GATE_MODE variable ($GH_OUT): a read that failed is not 'unset'"
fi
# The variable must agree with what is applied now — the existing
# develop-proof-gate ruleset's merge_queue rule — never with the requested mode:
# the apply below changes both, in the order that is never looser than either
# mode (docs/PROOFS.md §10, "Enable the merge gate").
gate_id="$(jq -r '[.[]? | select(.name == "develop-proof-gate") | .id][0] // ""' <<<"$rulesets" 2>/dev/null || true)"
applied_queue=false
if [ -n "$gate_id" ]; then
	if gh_read api "$api/rulesets/$gate_id"; then
		jq -e '[.rules[]? | select(.type == "merge_queue")] | length > 0' >/dev/null 2>&1 <<<"$GH_OUT" && applied_queue=true
	else
		bad "cannot read ruleset $gate_id (develop-proof-gate): $GH_OUT"
	fi
fi
if [ "$mode_read" = failed ]; then
	: # already reported; no comparison can be trusted
elif [ "$applied_queue" = true ] && [ "${mode_var:-}" = queue ]; then
	ok "MERGE_GATE_MODE=queue agrees with develop-proof-gate's merge_queue rule"
elif [ "$applied_queue" = false ] && [ "${mode_var:-}" != queue ]; then
	ok "MERGE_GATE_MODE is ${mode_var:-unset}, and no merge_queue rule is applied: queue-less"
elif [ "$applied_queue" = true ] && [ "$MODE" = apply ] && [ "$QUEUE" = 1 ]; then
	# A half-applied queue (the rule landed, the variable did not): this very
	# apply finishes it, rule first and variable last.
	warn "develop-proof-gate has a merge_queue rule and MERGE_GATE_MODE is ${mode_var:-unset}: a half-applied queue; this apply sets the variable"
elif [ "$applied_queue" = true ]; then
	bad "develop-proof-gate has a merge_queue rule, and MERGE_GATE_MODE is ${mode_var:-unset}: pull requests would refuse what the queue lands. Fix: gh variable set MERGE_GATE_MODE --body queue, or APPLY=1 QUEUE=1"
else
	bad "MERGE_GATE_MODE=${mode_var}, and develop-proof-gate has no merge_queue rule: pull requests would skip the containment check with no queue to land them. Fix: gh variable delete MERGE_GATE_MODE"
fi
want_queue=false
[ "$QUEUE" = 1 ] && want_queue=true
if [ "$want_queue" != "$applied_queue" ]; then
	echo "      this invocation asks for the $([ "$want_queue" = true ] && echo queue || echo queue-less) mode; APPLY=1 switches to it"
fi

if [ "$fail" -ne 0 ]; then
	echo
	echo "github-merge-gate: NOT ready to apply. The gate is not enforced."
	[ "$MODE" = apply ] && exit 1
	exit 1
fi

if [ "$MODE" = check ]; then
	echo
	echo "github-merge-gate: every precondition holds. APPLY=1 applies the queue-less mode."
	echo "The gate is not enforced yet: APPLY writes the rulesets."
	exit 0
fi

echo
echo "UNVERIFIED against the API: this body has never been applied."
echo "--- scripts/github/ruleset-develop.json"
cat scripts/github/ruleset-develop.json

body="scripts/github/ruleset-develop.json"
if [ "$QUEUE" = 1 ]; then
	echo "UNVERIFIED against the API: this body has never been applied."
	echo "--- scripts/github/ruleset-develop-queue.json"
	cat scripts/github/ruleset-develop-queue.json
	merged="$(mktemp)"
	jq -s '.[0].rules += .[1].rules |
	       .[0].rules = (.[0].rules | map(if .type == "required_status_checks" then .parameters.strict_required_status_checks_policy = false else . end))' \
		scripts/github/ruleset-develop.json scripts/github/ruleset-develop-queue.json >"$merged"
	body="$merged"
fi

apply_ruleset() { # <name> <body>
	local name="$1" body="$2" id
	# A failed lookup must not read as "no such ruleset": that would POST a duplicate.
	gh_read api "$api/rulesets" --jq "[.[] | select(.name == \"$name\") | .id][0] // empty" || { bad "cannot list the rulesets to find $name: $GH_OUT"; return 1; }
	id="$GH_OUT"
	if [ -n "$id" ]; then
		gh api --method PUT "$api/rulesets/$id" --input "$body" >/dev/null || return 1
		ok "updated ruleset $name"
	else
		gh api --method POST "$api/rulesets" --input "$body" >/dev/null || return 1
		ok "created ruleset $name"
	fi
}

# Never looser than either mode in between: leaving the queue, the variable
# goes first (pull requests check containment again while the queue still
# lands); entering it, the variable goes last (the queue lands before pull
# requests stop checking).
unset_mode_var() {
	if [ -n "${mode_var:-}" ]; then
		gh api --method DELETE "$api/actions/variables/MERGE_GATE_MODE" >/dev/null || { bad "deleting MERGE_GATE_MODE failed"; exit 1; }
	fi
	ok "MERGE_GATE_MODE unset: queue-less"
}
set_mode_var() {
	if [ -z "${mode_var:-}" ]; then
		gh api --method POST "$api/actions/variables" -f name=MERGE_GATE_MODE -f value=queue >/dev/null ||
			{ bad "setting MERGE_GATE_MODE failed"; exit 1; }
	elif [ "$mode_var" != queue ]; then
		gh api --method PATCH "$api/actions/variables/MERGE_GATE_MODE" -f name=MERGE_GATE_MODE -f value=queue >/dev/null ||
			{ bad "setting MERGE_GATE_MODE failed"; exit 1; }
	fi
	ok "MERGE_GATE_MODE=queue"
}

[ "$QUEUE" = 1 ] || unset_mode_var

apply_ruleset develop-proof-gate "$body" || { bad "applying develop-proof-gate failed; read the API's answer above"; exit 1; }

if [ "$CODEOWNER_REVIEW" = 1 ]; then
	echo "UNVERIFIED against the API: this body has never been applied."
	echo "--- scripts/github/ruleset-owners.json"
	cat scripts/github/ruleset-owners.json
	apply_ruleset gate-files-owner-review scripts/github/ruleset-owners.json || { bad "applying gate-files-owner-review failed"; exit 1; }
fi

[ "$QUEUE" = 1 ] && set_mode_var

echo
echo "github-merge-gate: applied. Run --verify-landed SHA once after the first merge through the gate."
