#!/bin/sh
# images/activity-http/entry.sh — one HTTP request, reported as data.
#
# Structure is activity-shell's (§10.2): `set -u` not `set -eu`, `umask 022`
# (rule 7), and the background-and-trap `run_supervised` (rule 2a) so SIGTERM
# reaches the workload AND values.json still gets written. run_supervised is
# never called inside $( ) or a pipeline (rule 2b).
#
# URL handling is trurl's: trurl is the curl project's URL tool on libcurl's own
# URL API, so its parsing, origin comparison and redirect resolution are
# curl's. What was weighed and rejected: curl --location/--follow alone (it
# forwards custom headers across origins, and turns a request with a body
# into a bound-less GET on 301/302/303); an sh parser (it would differ from
# curl's parser); and Go net/http or httpie (they drop only Authorization and
# Cookie, and would need a new runtime).
#
# Request headers (plain, secret, and the bearer's Authorization) are written
# into /tmp/activity-http/headers, mode 0600 under umask 077, and curl reads
# them with `--header @<file>`. Secret bytes never enter a shell variable or any
# argv; they are copied from their files with `head -c`.
#
# Scratch under /orkstack/tmp is emptied by the EXIT trap; /tmp is the
# container's tmpfs and goes away with the container. No TERM trap is added for
# cleanup: run_supervised sets and clears its own TERM/INT trap on every call.
set -u
umask 022

CONFIG=/orkstack/input/config.json
INPUT=/orkstack/input
TASK=$INPUT/task.json
SECRETS=/orkstack/input/secrets
OUTPUT=/orkstack/output
VALUES=$OUTPUT/values.json
VALUES_TMP=$OUTPUT/values.json.tmp
ARTIFACTS=$OUTPUT/artifacts
TMP=/orkstack/tmp
HEADER_DIR=/tmp/activity-http
HEADER_FILE=$HEADER_DIR/headers

# json_max_bytes bounds the `json` convenience field. The response body spool
# itself is bounded during transfer by RESPONSE_MAX_BYTES, read below from
# task.json's limits.artifactMaxBytes: that is the Orker's per-artifact limit,
# and the body artifact is held to it without spooling more than it first.
JSON_MAX_BYTES=1048576
RESPONSE_MAX_BYTES=

cleanup() {
    rm -rf "$HEADER_DIR" 2>/dev/null
    rm -f "$VALUES_TMP" 2>/dev/null
    find "$TMP" -mindepth 1 -maxdepth 1 -exec rm -rf {} + 2>/dev/null
}
trap cleanup EXIT

run_supervised() {
    "$@" &
    child=$!
    trap 'kill -TERM "$child" 2>/dev/null' TERM INT
    wait "$child"
    rc=$?
    if [ "$rc" -gt 128 ]; then
        wait "$child"
        rc=$?
    fi
    trap - TERM INT
    return "$rc"
}

fail() {
    echo "activity-http: $1" >&2
    exit 1
}

# The response body is written to $TMP/body, on the Orker's host disk through
# the attempt's tmp bind. Bound that spool while it transfers: task.json's
# limits.artifactMaxBytes is the largest output artifact this attempt may
# write, and a body over it cannot be captured as one anyway. A body exactly
# at the limit is kept; a byte past it fails explicitly before it is stored.
RESPONSE_MAX_BYTES=$(jq -er '.limits.artifactMaxBytes | select(type == "number" and . > 0 and . == floor)' "$TASK" 2>/dev/null) ||
    fail "reading task.json limits.artifactMaxBytes failed"

# resolve_read turns a configured source into an absolute container path and
# leaves the result in RESOLVED. It is deliberately NOT a $( ) helper: `fail`
# inside a command substitution would exit only the subshell and let the script
# carry on with an empty path — the same subshell hazard as §10.1 rule 2b.
#
# Relative paths resolve under /orkstack/input; absolute paths must already
# be inside the workspace. A `..` component is refused rather than
# normalized, so a path can never be argued out of the workspace
# (images/activity-file/README.md, "Paths").
RESOLVED=
resolve_read() {
    _p=$1
    [ -n "$_p" ] || fail "empty source path"
    case "$_p" in
      /*) ;;
      *) _p="$INPUT/$_p" ;;
    esac
    case "/$_p/" in
      */../*) fail "source path may not contain '..': $1" ;;
    esac
    case "$_p" in
      /orkstack/*) ;;
      *) fail "source path must be inside /orkstack: $1" ;;
    esac
    [ -f "$_p" ] || fail "not a regular file: $_p"
    RESOLVED=$_p
}

# show_url prints a redacted URL: only scheme, host, port and the fixed `/…`
# marker, never the path, query, fragment or userinfo. An unparseable URL
# prints the fixed text <unparseable url>, never the raw string.
show_url() {
    _su=$1
    _sb=$(trurl --verify --default-port --url "$_su" --get '{scheme}://{host}:{port}' 2>/dev/null)
    _sb_rc=$?
    if [ "$_sb_rc" -ne 0 ] || [ -z "$_sb" ]; then
        printf '%s' '<unparseable url>'
        return 0
    fi
    printf '%s/…' "$_sb"
}

# show_origin prints only a redacted origin for a failure message that must
# name another origin and nothing else.
show_origin() {
    _ou=$1
    _ob=$(trurl --verify --default-port --url "$_ou" --get '{scheme}://{puny:host}:{port}' 2>/dev/null)
    _ob_rc=$?
    if [ "$_ob_rc" -ne 0 ] || [ -z "$_ob" ]; then
        printf '%s' '<unparseable origin>'
    else
        printf '%s' "$_ob"
    fi
}

# origin_key writes the origin tuple `{scheme} {puny:host} {port} {zoneid}`
# (default port, host lower-cased ASCII) of URL $1 to file $2, failing with
# message $3 when trurl cannot parse it or prints nothing.
origin_key() {
    _ok_url=$1
    _ok_out=$2
    _ok_msg=$3
    trurl --verify --default-port --url "$_ok_url" --get '{scheme} {puny:host} {port} {zoneid}' > "$_ok_out.raw" 2>/dev/null || fail "$_ok_msg"
    [ -s "$_ok_out.raw" ] || fail "$_ok_msg"
    LC_ALL=C awk '{ printf "%s %s %s %s\n", $1, tolower($2), $3, $4 }' "$_ok_out.raw" > "$_ok_out" || fail "could not compare origins"
    rm -f "$_ok_out.raw"
}

# check_secret validates one mounted secret file and leaves the number of
# bytes to copy (excluding one trailing LF or CRLF) in SECRET_COPY_N. The
# secret's bytes only flow through head/tr/od/wc, never a shell variable.
SECRET_COPY_N=
check_secret() {
    _cs_key=$1
    _cs_name=$2
    _cs_path=$SECRETS/$_cs_name
    [ -f "$_cs_path" ] || fail "$_cs_key names no mounted secret: expected a regular file at $_cs_path — declare it in the task's secrets:"
    _cs_size=$(wc -c < "$_cs_path") || fail "reading the secret for $_cs_key failed"
    _cs_size=${_cs_size##* }
    [ "$_cs_size" -le 8192 ] || fail "$_cs_key secret is $_cs_size bytes, limit is 8192"
    _cs_content=$(tr -d ' \t\000\r\n' < "$_cs_path" | wc -c) || fail "reading the secret for $_cs_key failed"
    _cs_content=${_cs_content##* }
    [ "$_cs_content" -gt 0 ] || fail "$_cs_key secret is empty or only spaces and tabs"
    _cs_n=$_cs_size
    if [ "$_cs_n" -gt 0 ]; then
        _cs_last=$(od -An -tu1 -j "$((_cs_n - 1))" -N 1 < "$_cs_path" 2>/dev/null) || fail "reading the secret for $_cs_key failed"
        _cs_last=${_cs_last##* }
        if [ "$_cs_last" = 10 ]; then
            _cs_n=$((_cs_n - 1))
            if [ "$_cs_n" -gt 0 ]; then
                _cs_prev=$(od -An -tu1 -j "$((_cs_n - 1))" -N 1 < "$_cs_path" 2>/dev/null) || fail "reading the secret for $_cs_key failed"
                _cs_prev=${_cs_prev##* }
                if [ "$_cs_prev" = 13 ]; then
                    _cs_n=$((_cs_n - 1))
                fi
            fi
        fi
    fi
    _cs_clean=$(tr -d '\000\r\n' < "$_cs_path" | wc -c) || fail "reading the secret for $_cs_key failed"
    _cs_clean=${_cs_clean##* }
    [ "$_cs_clean" -eq "$_cs_n" ] || fail "$_cs_key secret contains a NUL, CR or LF (a single trailing LF or CRLF is allowed)"
    SECRET_COPY_N=$_cs_n
}

# run_response_limiter copies at most RESPONSE_MAX_BYTES bytes from FIFO $1 to
# file $2 (which the caller prepared and truncated) and writes `1` to file $3
# when the stream has at least one more byte (`0` otherwise). It opens the
# FIFO's read end itself and closes it on exit, so a writer past the limit gets
# EPIPE/SIGPIPE rather than spooling on.
#
# dd with iflag=fullblock copies exact blocks of 64 KiB and then the exact
# remainder; a shell read, head -c or cat would buffer past the ceiling or need
# byte-at-a-time syscalls. The one extra byte is read into a file and counted
# with wc, never into $2, so the spool stops at the ceiling. curl's
# --max-filesize also refuses a declared larger Content-Length up front; it is
# not relied on alone because a chunked or close-delimited response has no
# declared size.
#
# Every read, write or marker failure exits non-zero (11–15); the caller waits
# for this process and reports a redacted spool failure, never a short or
# partial successful body.
run_response_limiter() {
    _rl_fifo=$1
    _rl_out=$2
    _rl_over=$3
    exec 3<"$_rl_fifo" || exit 11
    # Once the reader is open the writer's open has rendezvoused. On any later
    # failure remove the FIFO pathname before exiting: curl's own open then
    # fails at once if it has not opened the FIFO yet, rather than blocking
    # forever for a reader that is gone.
    _rl_abort() {
        rm -f "$_rl_fifo" 2>/dev/null
        exit "$1"
    }
    _rl_bs=65536
    _rl_full=$((RESPONSE_MAX_BYTES / _rl_bs))
    _rl_rem=$((RESPONSE_MAX_BYTES % _rl_bs))
    if [ "$_rl_full" -gt 0 ]; then
        dd bs="$_rl_bs" count="$_rl_full" iflag=fullblock <&3 2>/dev/null >> "$_rl_out" || _rl_abort 12
    fi
    if [ "$_rl_rem" -gt 0 ]; then
        dd bs="$_rl_rem" count=1 iflag=fullblock <&3 2>/dev/null >> "$_rl_out" || _rl_abort 12
    fi
    _rl_extra_file="$_rl_out.extra"
    dd bs=1 count=1 iflag=fullblock <&3 2>/dev/null > "$_rl_extra_file" || _rl_abort 13
    _rl_extra=$(wc -c < "$_rl_extra_file") || _rl_abort 13
    rm -f "$_rl_extra_file" || _rl_abort 13
    _rl_extra=${_rl_extra##* }
    case "$_rl_extra" in
      0) ;;
      1) ;;
      *) _rl_abort 13 ;;
    esac
    if [ "$_rl_extra" = 1 ]; then
        printf '1\n' > "$_rl_over" || _rl_abort 15
    else
        printf '0\n' > "$_rl_over" || _rl_abort 15
    fi
}

# run_curl invokes the one curl request (or hop). Every call has --disable
# first, --proto =http,https, --globoff and --url. The write-out goes to a file,
# never into $( ). $2 is plain, follow or loop; $3 is whether the body is sent;
# $4 is the --max-time value or empty.
run_curl() {
    _ru_url=$1
    _ru_mode=$2
    _ru_body=$3
    _ru_maxtime=$4
    set -- curl --disable --proto '=http,https' --silent \
        --globoff --url "$_ru_url" \
        --dump-header "$TMP/headers-dump"
    if [ "$method" = HEAD ]; then
        # No response body to bound or report; keep the final headers only.
        set -- "$@" --output /dev/null
    else
        # Prepare the spool before either curl or the limiter starts, so a
        # failure to create or truncate it fails here rather than stranding a
        # writer on a FIFO whose reader already exited.
        rm -f "$TMP/body.fifo" "$TMP/body" "$TMP/body.over" "$TMP/body.extra"
        : > "$TMP/body" || fail "could not prepare the response spool"
        mkfifo "$TMP/body.fifo" || fail "could not create the response spool"
        set -- "$@" --output "$TMP/body.fifo" --max-filesize "$RESPONSE_MAX_BYTES"
    fi
    if [ "$_ru_mode" = loop ]; then
        set -- "$@" --write-out '%{http_code}\n%{time_total}\n%{redirect_url}\n'
    else
        set -- "$@" --write-out '%{http_code}\n%{time_total}\n%{url_effective}\n'
    fi
    if [ "$_ru_mode" = follow ]; then
        set -- "$@" --follow --max-redirs 10 --proto-redir "$proto_redir"
    fi
    if [ "$method" = HEAD ]; then
        set -- "$@" --head
    else
        set -- "$@" --request "$method"
    fi
    if [ "$_ru_body" = yes ]; then
        set -- "$@" --data-binary "@$TMP/request-body"
        if [ "$default_content_type" = yes ]; then
            set -- "$@" --header 'Content-Type: application/json'
        fi
    fi
    if [ -s "$HEADER_FILE" ]; then
        set -- "$@" --header "@$HEADER_FILE"
    fi
    if [ "$has_ca" = yes ]; then
        set -- "$@" --cacert "$ca_file_path" --capath /var/empty
    fi
    if [ "$_ru_maxtime" != "" ]; then
        set -- "$@" --max-time "$_ru_maxtime"
    fi
    if [ "$method" = HEAD ]; then
        run_supervised "$@" > "$TMP/meta" 2>/dev/null
        return $?
    fi
    run_response_limiter "$TMP/body.fifo" "$TMP/body" "$TMP/body.over" 2>/dev/null &
    _ru_reader=$!
    # Hold the FIFO's write side open until curl has finished, so the reader
    # waits for EOF from curl rather than seeing none when curl never opened
    # the FIFO (a connection failure). Opening it also synchronizes with the
    # reader's read-only open, which blocks until a writer appears.
    #
    # A bare `exec 9>...` redirection error is a special-builtin error and
    # exits busybox ash at once, before anything can report it; `command`
    # keeps the redirection in this shell on success while returning failure,
    # so the writer-open error takes this image's redacted spool path after
    # the blocked limiter is killed, reaped, and the FIFO removed.
    if ! { command exec 9>"$TMP/body.fifo"; } 2>/dev/null; then
        rm -f "$TMP/body.fifo"
        exec 3>&-
        kill "$_ru_reader" 2>/dev/null
        wait "$_ru_reader" 2>/dev/null
        fail "response spool failed: opening the response spool for writing failed method=$method url=$(show_url "$_ru_url")"
    fi
    run_supervised "$@" > "$TMP/meta" 2>/dev/null
    _ru_rc=$?
    exec 9>&-
    wait "$_ru_reader"
    _ru_limiter_rc=$?
    rm -f "$TMP/body.fifo"
    if [ "$_ru_limiter_rc" -ne 0 ]; then
        case "$_ru_limiter_rc" in
          11) _ru_spool="opening the response spool failed" ;;
          12) _ru_spool="copying the response body into the spool failed" ;;
          13) _ru_spool="reading the response body spool failed" ;;
          15) _ru_spool="writing the response spool state failed" ;;
          *) _ru_spool="the response limiter failed (exit $_ru_limiter_rc)" ;;
        esac
        fail "response spool failed: $_ru_spool method=$method url=$(show_url "$_ru_url")"
    fi
    if ! _ru_over=$(cat "$TMP/body.over" 2>/dev/null); then
        fail "response spool failed: reading the response spool state failed method=$method url=$(show_url "$_ru_url")"
    fi
    _ru_over=${_ru_over##* }
    case "$_ru_over" in
      0|1) ;;
      *) fail "response spool failed: invalid response spool state method=$method url=$(show_url "$_ru_url")" ;;
    esac
    if [ "$_ru_over" = 1 ]; then
        fail "response body exceeds $RESPONSE_MAX_BYTES bytes (limits.artifactMaxBytes) method=$method url=$(show_url "$_ru_url")"
    fi
    if [ "$_ru_rc" -eq 63 ]; then
        fail "response body exceeds $RESPONSE_MAX_BYTES bytes (limits.artifactMaxBytes) as declared by Content-Length method=$method url=$(show_url "$_ru_url")"
    fi
    return "$_ru_rc"
}

# --------------------------------------------------------------------- the op --

op=$(jq -r '.op // "get"' "$CONFIG" 2>/dev/null) || fail "reading with.op failed"
case "$op" in
  get|post|put|patch|delete|head) ;;
  *) echo "activity-http: unknown op '$op'" >&2; exit 2 ;;
esac
method=$(printf '%s' "$op" | tr '[:lower:]' '[:upper:]')

# ---------------------------------------------------- with:, before the request --

# 1. url: a JSON string matching ^https?://, at most 8 KiB, with no whitespace
# or control bytes. A refused url is never echoed.
jq -e 'has("url")' "$CONFIG" >/dev/null 2>&1 || fail "with.url is required"
jq -e '(.url | type) == "string" and (.url | utf8bytelength) >= 1 and (.url | utf8bytelength) <= 8192 and (.url | test("^https?://")) and ((.url | test("[[:space:][:cntrl:]]")) | not)' "$CONFIG" >/dev/null 2>&1 ||
    fail "with.url must be a string starting with http:// or https://, at most 8192 bytes, with no whitespace or control characters"
url=$(jq -r '.url' "$CONFIG" 2>/dev/null) || fail "reading with.url failed"

# 2. Every key's type. A key that is absent means its documented default.

has_body=no
body_type=
if jq -e 'has("body") and .body != null' "$CONFIG" >/dev/null 2>&1; then
    body_type=$(jq -r '.body | type' "$CONFIG" 2>/dev/null) || fail "reading with.body failed"
    case "$body_type" in
      string|object|array) has_body=yes ;;
      *) fail "with.body must be a string, a mapping or a list, got $body_type" ;;
    esac
fi

has_plain_headers=no
if jq -e 'has("headers")' "$CONFIG" >/dev/null 2>&1; then
    jq -e 'if (.headers | type) == "object" then true else false end' "$CONFIG" >/dev/null 2>&1 || fail "with.headers must be an object"
    jq -e '.headers | to_entries | all(if (.value | type) == "string" then (.value | explode | any(. != 32 and . != 9)) else false end)' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.headers values must be non-blank strings"
    jq -e '.headers | to_entries | all(if (.value | type) == "string" then ((.value | explode | any(. == 0 or . == 10 or . == 13)) | not) else false end)' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.headers values must not contain CR, LF or NUL"
    jq -e '.headers | keys | map(test("\\A[!#$%&\u0027*+.^_`|~0-9A-Za-z-]+\\z")) | all' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.headers contains a header name that is not an RFC 9110 token"
    jq -e '.headers | keys | map(ascii_downcase) | all(. != "host" and . != "content-length" and . != "transfer-encoding" and . != "connection")' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.headers may not set Host, Content-Length, Transfer-Encoding or Connection"
    if jq -e '.headers | length > 0' "$CONFIG" >/dev/null 2>&1; then has_plain_headers=yes; fi
fi

has_secret_headers=no
secret_headers_set=no
if jq -e 'has("secret_headers")' "$CONFIG" >/dev/null 2>&1; then
    secret_headers_set=yes
    jq -e 'if (.secret_headers | type) == "object" then true else false end' "$CONFIG" >/dev/null 2>&1 || fail "with.secret_headers must be an object"
    jq -e '.secret_headers | keys | map(test("\\A[!#$%&\u0027*+.^_`|~0-9A-Za-z-]+\\z")) | all' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.secret_headers contains a header name that is not an RFC 9110 token"
    jq -e '.secret_headers | keys | map(ascii_downcase) | all(. != "host" and . != "content-length" and . != "transfer-encoding" and . != "connection")' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.secret_headers may not set Host, Content-Length, Transfer-Encoding or Connection"
    jq -e '.secret_headers | to_entries | all(if (.value | type) == "string" then true else false end)' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.secret_headers values must be secret names"
    jq -e '.secret_headers | to_entries | all(if (.value | type) == "string" then (.value | test("\\A[A-Za-z0-9._-]{1,128}\\z")) and .value != "." and .value != ".." else false end)' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.secret_headers values must be secret names matching ^[A-Za-z0-9._-]{1,128}\$ and not '.' or '..'"
    if jq -e '.secret_headers | length > 0' "$CONFIG" >/dev/null 2>&1; then has_secret_headers=yes; fi
fi

has_bearer=no
if jq -e 'has("bearer_token_secret")' "$CONFIG" >/dev/null 2>&1; then
    jq -e '.bearer_token_secret | if type == "string" then test("\\A[A-Za-z0-9._-]{1,128}\\z") and . != "." and . != ".." else false end' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.bearer_token_secret must be a secret name matching ^[A-Za-z0-9._-]{1,128}\$ and not '.' or '..'"
    has_bearer=yes
fi

has_fail_on_error=no
fail_on_error_set=no
if jq -e 'has("fail_on_error")' "$CONFIG" >/dev/null 2>&1; then
    fail_on_error_set=yes
    jq -e '.fail_on_error | type == "boolean"' "$CONFIG" >/dev/null 2>&1 || fail "with.fail_on_error must be a boolean"
    if jq -e '.fail_on_error == true' "$CONFIG" >/dev/null 2>&1; then has_fail_on_error=yes; fi
fi

has_expect=no
expect_text=
if jq -e 'has("expect_status")' "$CONFIG" >/dev/null 2>&1; then
    jq -e '.expect_status as $a | if ($a | type) != "array" then false elif ($a | length) == 0 then false else ($a | all(.[]; if type == "number" then (. == (. | floor)) and . >= 100 and . <= 599 else false end)) and (($a | unique | length) == ($a | length)) end' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.expect_status must be a non-empty array of distinct integers from 100 to 599"
    has_expect=yes
    expect_text=$(jq -r '.expect_status | map(tostring) | join(",")' "$CONFIG" 2>/dev/null) || fail "reading with.expect_status failed"
fi
if [ "$fail_on_error_set" = yes ] && [ "$has_expect" = yes ]; then
    fail "with.expect_status cannot be set with with.fail_on_error"
fi

has_timeout=no
timeout=
if jq -e 'has("timeout_seconds")' "$CONFIG" >/dev/null 2>&1; then
    jq -e '.timeout_seconds | if type == "number" then . > 0 else false end' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.timeout_seconds must be a number greater than 0"
    timeout=$(jq -r '.timeout_seconds' "$CONFIG" 2>/dev/null) || fail "reading with.timeout_seconds failed"
    has_timeout=yes
fi

has_capture=no
capture_as=
if jq -e 'has("capture_body_as")' "$CONFIG" >/dev/null 2>&1; then
    jq -e '.capture_body_as | type == "string"' "$CONFIG" >/dev/null 2>&1 || fail "with.capture_body_as must be a string"
    capture_as=$(jq -r '.capture_body_as' "$CONFIG" 2>/dev/null) || fail "reading with.capture_body_as failed"
    case "$capture_as" in
      ""|.|..) fail "with.capture_body_as may not be '$capture_as'" ;;
      */*) fail "with.capture_body_as may not contain '/': $capture_as" ;;
    esac
    case "$capture_as" in
      *..*) fail "with.capture_body_as may not contain '..': $capture_as" ;;
    esac
    _cap_n=$(printf '%s' "$capture_as" | wc -c) || fail "reading with.capture_body_as failed"
    _cap_n=${_cap_n##* }
    [ "$_cap_n" -le 128 ] || fail "with.capture_body_as is $_cap_n bytes, limit is 128: $capture_as"
    [ "$((_cap_n + 8))" -le 128 ] || fail "with.capture_body_as is too long: $capture_as.headers exceeds the 128-byte artifact name limit"
    [ "$op" != head ] || fail "with.capture_body_as cannot be used with op: head"
    has_capture=yes
fi

has_query=no
if jq -e 'has("query")' "$CONFIG" >/dev/null 2>&1; then
    has_query=yes
    jq -e '.query | if type == "object" then true else false end' "$CONFIG" >/dev/null 2>&1 || fail "with.query must be an object"
    jq -e '.query | keys | all((length > 0))' "$CONFIG" >/dev/null 2>&1 || fail "with.query keys must not be empty"
    jq -e '.query | all(.[]; if (type == "string") or (type == "boolean") or (type == "number") then true elif type == "array" then (length > 0 and all(.[]; if (type == "string") or (type == "boolean") or (type == "number") then true else false end)) else false end)' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.query values must be a string, number, boolean, or a non-empty list of those"
    jq -e 'def qnum: if type == "number" then (tostring | test("^-?[0-9]+$")) else true end; .query | all(.[]; if type == "array" then all(.[]; qnum) else qnum end)' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.query numbers must spell a decimal integer"
    case "$url" in
      *'#'*) fail "with.query cannot be used with a URL containing a fragment (#)" ;;
    esac
fi

has_follow=no
if jq -e 'has("follow_redirects")' "$CONFIG" >/dev/null 2>&1; then
    jq -e '.follow_redirects | type == "boolean"' "$CONFIG" >/dev/null 2>&1 || fail "with.follow_redirects must be a boolean"
    if jq -e '.follow_redirects == true' "$CONFIG" >/dev/null 2>&1; then has_follow=yes; fi
fi

has_ca=no
ca_file_path=
if jq -e 'has("ca_file")' "$CONFIG" >/dev/null 2>&1; then
    jq -e '.ca_file | type == "string"' "$CONFIG" >/dev/null 2>&1 || fail "with.ca_file must be a string"
    _ca_value=$(jq -r '.ca_file' "$CONFIG" 2>/dev/null) || fail "reading with.ca_file failed"
    resolve_read "$_ca_value"
    [ -r "$RESOLVED" ] || fail "with.ca_file is not readable: $RESOLVED"
    ca_file_path=$RESOLVED
    has_ca=yes
fi

has_credential_origins=no
if jq -e 'has("credential_origins")' "$CONFIG" >/dev/null 2>&1; then
    has_credential_origins=yes
    jq -e '.credential_origins | if type == "array" then all(.[]; type == "string") else false end' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.credential_origins must be an array of origin strings"
fi

# --------------------------------------------------------- header rules --

if jq -e '((.headers // {}) | keys | map(ascii_downcase)) as $h | ((.secret_headers // {}) | keys | map(ascii_downcase)) as $s | ($h | map(select(. as $x | ($s | index($x)) != null)) | length) == 0' "$CONFIG" >/dev/null 2>&1; then :; else
    fail "with.headers and with.secret_headers must not set the same header name (case-insensitive)"
fi
if [ "$has_bearer" = yes ]; then
    jq -e '((.headers // {}) | keys | map(ascii_downcase) | index("authorization")) == null' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.headers and with.bearer_token_secret must not both set the Authorization header"
    jq -e '((.secret_headers // {}) | keys | map(ascii_downcase) | index("authorization")) == null' "$CONFIG" >/dev/null 2>&1 ||
        fail "with.secret_headers and with.bearer_token_secret must not both set the Authorization header"
fi

has_userinfo=no
_rest=${url#*://}
_auth=${_rest%%[/?#]*}
case "$_auth" in
  *@*) has_userinfo=yes ;;
esac
if [ "$has_userinfo" = yes ]; then
    [ "$has_bearer" = no ] || fail "with.url must not carry userinfo with with.bearer_token_secret"
    [ "$secret_headers_set" = no ] || fail "with.url must not carry userinfo with with.secret_headers"
    [ "$has_credential_origins" = no ] || fail "with.url must not carry userinfo with with.credential_origins"
fi

# TLS key logging is refused when the task writes headers of its own.
writes_headers=no
if [ "$has_plain_headers" = yes ] || [ "$has_secret_headers" = yes ] || [ "$has_bearer" = yes ]; then
    writes_headers=yes
fi
if [ "$writes_headers" = yes ] && [ -n "${SSLKEYLOGFILE+x}" ]; then
    fail "SSLKEYLOGFILE must not be set when with.headers, with.secret_headers or with.bearer_token_secret writes a header"
fi

# credential_origins: validate every entry and, when the task writes headers
# of its own, require the url's origin to be one of them.
if [ "$has_credential_origins" = yes ]; then
    _origins_n=$(jq -r '.credential_origins | length' "$CONFIG" 2>/dev/null) || fail "reading with.credential_origins failed"
    _origins_n=${_origins_n##* }
    _origin_match=no
    _url_origin=
    if [ "$writes_headers" = yes ]; then
        origin_key "$url" "$TMP/url-origin" "with.url cannot be parsed by trurl"
        { read -r _url_origin; } < "$TMP/url-origin" || fail "reading with.url's origin failed"
    fi
    _oi=0
    while [ "$_oi" -lt "$_origins_n" ]; do
        _origin=$(jq -r --argjson i "$_oi" '.credential_origins[$i]' "$CONFIG" 2>/dev/null) || fail "reading with.credential_origins failed"
        [ -n "$_origin" ] || fail "with.credential_origins entry $_oi could not be parsed"
        case "$_origin" in
          *'?'*|*'#'*|*@*) fail "with.credential_origins entry $_oi must be an origin with no path other than /, query, fragment or userinfo" ;;
        esac
        _origin_path=$(trurl --verify --url "$_origin" --get '{path}' 2>/dev/null) || fail "with.credential_origins entry $_oi could not be parsed"
        [ -n "$_origin_path" ] || fail "with.credential_origins entry $_oi could not be parsed"
        [ "$_origin_path" = "/" ] || fail "with.credential_origins entry $_oi must be an origin with no path other than /, query, fragment or userinfo"
        origin_key "$_origin" "$TMP/entry-origin" "with.credential_origins entry $_oi could not be parsed"
        { read -r _entry_origin; } < "$TMP/entry-origin" || fail "reading with.credential_origins entry $_oi origin failed"
        if [ "$writes_headers" = yes ] && [ "$_entry_origin" = "$_url_origin" ]; then
            _origin_match=yes
        fi
        _oi=$((_oi + 1))
    done
    if [ "$writes_headers" = yes ] && [ "$_origin_match" != yes ]; then
        fail "with.credential_origins must include the origin of with.url when the task writes headers of its own"
    fi
fi

# ----------------------------------------------------- query, secrets, body --

query_string=
if [ "$has_query" = yes ]; then
    query_string=$(jq -r '(.query | to_entries | map(. as $e | (if ($e.value | type) == "array" then $e.value else [$e.value] end)[] | . as $item | "\($e.key | @uri)=\($item | tostring | @uri)") | join("&"))' "$CONFIG" 2>/dev/null) || fail "encoding with.query failed"
    if [ -n "$query_string" ]; then
        case "$url" in
          *'?'*) url="$url&$query_string" ;;
          *) url="$url?$query_string" ;;
        esac
    fi
fi

if [ "$has_secret_headers" = yes ]; then
    _sh_count=$(jq -r '.secret_headers | length' "$CONFIG" 2>/dev/null) || fail "reading with.secret_headers failed"
    _sh_count=${_sh_count##* }
    _shi=0
    while [ "$_shi" -lt "$_sh_count" ]; do
        _sh_secret=$(jq -r --argjson i "$_shi" '.secret_headers | to_entries | .[$i].value' "$CONFIG" 2>/dev/null) || fail "reading with.secret_headers failed"
        check_secret "with.secret_headers" "$_sh_secret"
        _shi=$((_shi + 1))
    done
fi
_b_secret=
if [ "$has_bearer" = yes ]; then
    _b_secret=$(jq -r '.bearer_token_secret' "$CONFIG" 2>/dev/null) || fail "reading with.bearer_token_secret failed"
    check_secret "with.bearer_token_secret" "$_b_secret"
fi

# One header file, under umask 077 only for this step. Outputs keep 022.
( umask 077; mkdir -p "$HEADER_DIR" && : > "$HEADER_FILE" ) || fail "could not create the header file"
jq -r '(.headers // {}) | to_entries[] | "\(.key): \(.value)"' "$CONFIG" >> "$HEADER_FILE" 2>/dev/null ||
    fail "writing the header file failed"
if [ "$has_secret_headers" = yes ]; then
    _sh_count=$(jq -r '.secret_headers | length' "$CONFIG" 2>/dev/null) || fail "reading with.secret_headers failed"
    _sh_count=${_sh_count##* }
    _shi=0
    while [ "$_shi" -lt "$_sh_count" ]; do
        _sh_name=$(jq -r --argjson i "$_shi" '.secret_headers | keys_unsorted | .[$i]' "$CONFIG" 2>/dev/null) || fail "reading with.secret_headers failed"
        _sh_secret=$(jq -r --arg n "$_sh_name" '.secret_headers[$n]' "$CONFIG" 2>/dev/null) || fail "reading with.secret_headers failed"
        check_secret "with.secret_headers" "$_sh_secret"
        printf '%s: ' "$_sh_name" >> "$HEADER_FILE" || fail "writing the header file failed"
        head -c "$SECRET_COPY_N" < "$SECRETS/$_sh_secret" >> "$HEADER_FILE" 2>/dev/null || fail "writing the header file failed"
        printf '\n' >> "$HEADER_FILE" || fail "writing the header file failed"
        _shi=$((_shi + 1))
    done
fi
if [ "$has_bearer" = yes ]; then
    check_secret "with.bearer_token_secret" "$_b_secret"
    printf 'Authorization: Bearer ' >> "$HEADER_FILE" || fail "writing the header file failed"
    head -c "$SECRET_COPY_N" < "$SECRETS/$_b_secret" >> "$HEADER_FILE" 2>/dev/null || fail "writing the header file failed"
    printf '\n' >> "$HEADER_FILE" || fail "writing the header file failed"
fi

default_content_type=no
if [ "$body_type" = object ] || [ "$body_type" = array ]; then
    if jq -e '([((.headers // {}) | keys[] | ascii_downcase), ((.secret_headers // {}) | keys[] | ascii_downcase)] | index("content-type")) == null' "$CONFIG" >/dev/null 2>&1; then
        default_content_type=yes
    fi
fi

if [ "$has_body" = yes ]; then
    case "$body_type" in
      string)
        jq -j '.body' "$CONFIG" > "$TMP/request-body" 2>/dev/null || fail "writing the request body failed"
        ;;
      object|array)
        jq -cj '.body' "$CONFIG" > "$TMP/request-body" 2>/dev/null || fail "writing the request body failed"
        ;;
    esac
fi

# ca_file replaces curl's trust store; the explicit flags win, and these
# variables are unset so the task's environment cannot add another store.
if [ "$has_ca" = yes ]; then
    unset CURL_CA_BUNDLE SSL_CERT_FILE SSL_CERT_DIR
fi

# ------------------------------------------------------------------ the request --

# Redirect mode:
#   plain  — follow_redirects is off; one request.
#   follow — follow_redirects with a GET or HEAD with no body and no header of
#            its own; curl's own --follow, --max-redirs 10 and --proto-redir.
#   loop   — follow_redirects for anything else; one supervised curl per hop,
#            same-origin only, with the task's headers.
mode=plain
if [ "$has_follow" = yes ]; then
    if [ "$writes_headers" = no ] && [ "$has_body" = no ]; then
        case "$op" in
          get|head) mode=follow ;;
          *) mode=loop ;;
        esac
    else
        mode=loop
    fi
fi

case "$url" in
  https://*) proto_redir='=https' ;;
  *) proto_redir='=http,https' ;;
esac

echo "http $method $(show_url "$url")"

if [ "$mode" = loop ]; then
    _parsed_url=$(trurl --verify --url "$url" --get '{url}' 2>/dev/null) || fail "with.url cannot be parsed by trurl"
    [ -n "$_parsed_url" ] || fail "with.url cannot be parsed by trurl"
    if [ "$has_timeout" = yes ]; then
        _now=$(cut -d' ' -f1 /proc/uptime) || fail "could not read /proc/uptime"
        _deadline=$(LC_ALL=C awk -v n="$_now" -v t="$timeout" 'BEGIN { printf "%.6f", n + t }') || fail "could not compute the timeout deadline"
    fi
    hop=1
    redirects=0
    current_url=$url
    body_enabled=$has_body
    total_secs=0
    while :; do
        if [ "$has_timeout" = yes ]; then
            _now=$(cut -d' ' -f1 /proc/uptime) || fail "could not read /proc/uptime"
            _maxtime=$(LC_ALL=C awk -v n="$_now" -v d="$_deadline" 'BEGIN { r = d - n; if (r <= 0) exit 1; if (r < 0.001) r = 0.001; printf "%.3f", r }') ||
                fail "redirect chain exceeded timeout_seconds"
        else
            _maxtime=
        fi
        echo "http hop $hop $method $(show_url "$current_url")"
        run_curl "$current_url" loop "$body_enabled" "$_maxtime"
        rc=$?
        if [ "$rc" -ne 0 ]; then
            fail "transport failure: curl exited $rc at hop $hop $method $(show_url "$current_url")"
        fi
        code= secs= next=
        { read -r code; read -r secs; read -r next; } < "$TMP/meta" || fail "reading curl's output failed"
        if [ -z "$code" ] || [ "$code" = 000 ]; then
            fail "transport failure: curl reported status ${code:-000} at hop $hop $method $(show_url "$current_url")"
        fi
        total_secs=$(LC_ALL=C awk -v a="$total_secs" -v b="$secs" 'BEGIN { printf "%.9f", a + b }') || fail "computing duration failed"
        case "$code" in
          3[0-9][0-9])
            if [ -n "$next" ]; then
                next_url=$(trurl --verify --accept-space --url "$next" --get '{url}' 2>/dev/null) || fail "redirect target from hop $hop could not be parsed at $(show_url "$current_url")"
                [ -n "$next_url" ] || fail "redirect target from hop $hop could not be parsed at $(show_url "$current_url")"
                origin_key "$current_url" "$TMP/cur-origin" "origin of hop $hop could not be parsed"
                { read -r cur_origin; } < "$TMP/cur-origin" || fail "reading hop origin failed"
                origin_key "$next_url" "$TMP/next-origin" "redirect target from hop $hop could not be parsed"
                { read -r next_origin; } < "$TMP/next-origin" || fail "reading redirect origin failed"
                if [ "$cur_origin" != "$next_origin" ]; then
                    fail "redirect to another origin is refused: $(show_origin "$next_url")"
                fi
                case "$code" in
                  303)
                    if [ "$method" != HEAD ]; then
                        method=GET
                    fi
                    body_enabled=no
                    ;;
                  301|302)
                    if [ "$method" != GET ] && [ "$method" != HEAD ]; then
                        fail "a 301/302 on $method is not followed: curl would resend it as GET without its body; use 307/308 or follow_redirects: false"
                    fi
                    if [ "$method" = GET ] && [ "$body_enabled" = yes ]; then
                        fail "a 301/302 on GET is not followed: curl would resend it as GET without its body; use 307/308 or follow_redirects: false"
                    fi
                    ;;
                esac
                redirects=$((redirects + 1))
                if [ "$redirects" -gt 10 ]; then
                    fail "too many redirects: hop $redirects (limit is 10 hops) at $(show_url "$next_url")"
                fi
                hop=$((hop + 1))
                current_url=$next_url
                continue
            fi
            ;;
        esac
        break
    done
    final_url=$current_url
else
    _maxtime=
    if [ "$has_timeout" = yes ]; then
        _maxtime=$timeout
        if LC_ALL=C awk -v t="$timeout" 'BEGIN { exit !(t < 0.001) }'; then
            _maxtime=0.001
        fi
    fi
    run_curl "$url" "$mode" "$has_body" "$_maxtime"
    rc=$?
    if [ "$mode" = follow ] && [ "$rc" -eq 47 ]; then
        fail "too many redirects: hop 11 (limit is 10 hops) at $(show_url "$url")"
    fi
    if [ "$rc" -ne 0 ]; then
        fail "transport failure: curl exited $rc $method $(show_url "$url")"
    fi
    code= secs= next=
    { read -r code; read -r secs; read -r next; } < "$TMP/meta" || fail "reading curl's output failed"
    if [ -z "$code" ] || [ "$code" = 000 ]; then
        fail "transport failure: curl reported status ${code:-000} $method $(show_url "$url")"
    fi
    total_secs=$secs
    if [ -n "$next" ]; then final_url=$next; else final_url=$url; fi
fi

if [ "$method" = HEAD ] || [ ! -f "$TMP/body" ]; then
    : > "$TMP/body" || fail "clearing the response body failed"
fi

if [ "$has_follow" = yes ]; then
    case "$code" in
      301|302|303|307|308)
        fail "redirect $code without a usable Location"
        ;;
    esac
fi

# -------------------------------------------------------- final status, output --

status_ok=yes
if [ "$has_fail_on_error" = yes ]; then
    case "$code" in
      2[0-9][0-9]) ;;
      *) status_ok=no ;;
    esac
elif [ "$has_expect" = yes ]; then
    case ",$expect_text," in
      *",$code,"*) ;;
      *) status_ok=no ;;
    esac
fi
if [ "$status_ok" != yes ]; then
    if [ "$has_fail_on_error" = yes ]; then
        expected_status=2xx
    else
        expected_status=$expect_text
    fi
    fail "status=$code expected=$expected_status method=$method url=$(show_url "$final_url")"
fi

# The final header block starts at the last line matching ^HTTP/ and ends at
# the first blank line after it. A field matches ^([^:]+):[ \t]*(.*)$; the
# regex runs only on lines after the block's status line.
jq -Rs '
  split("\n")
  | map(if endswith("\r") then .[:-1] else . end)
  | . as $lines
  | (reduce range(0; ($lines | length)) as $i (null;
      if ($lines[$i] | startswith("HTTP/")) then $i else . end)) as $start
  | if $start == null then []
    else
      ($lines[$start + 1:]
       | reduce .[] as $line ({stop: false, fields: []};
           if .stop then .
           elif $line == "" then .stop = true
           elif ($line | test("^[^:]+:[ \t]*.*$")) then
             ($line | capture("^(?<k>[^:]+):[ \t]*(?<v>.*)$")) as $m
             | .fields += [$m]
           else . end)
       | .fields)
    end
' < "$TMP/headers-dump" > "$TMP/header-fields.json" 2>/dev/null || fail "reading response headers failed"

size=$(wc -c < "$TMP/body") || fail "reading the response body failed"
size=${size##* }

if [ "$has_capture" = yes ]; then
    jq -j 'map("\(.k): \(.v)") | join("\n") + (if length > 0 then "\n" else "" end)' "$TMP/header-fields.json" > "$TMP/header-lines" 2>/dev/null ||
        fail "writing the artifact failed"
    cp "$TMP/body" "$ARTIFACTS/$capture_as" || fail "writing the artifact failed"
    chmod 0644 "$ARTIFACTS/$capture_as" || fail "writing the artifact failed"
    cp "$TMP/header-lines" "$ARTIFACTS/$capture_as.headers" || fail "writing the artifact failed"
    chmod 0644 "$ARTIFACTS/$capture_as.headers" || fail "writing the artifact failed"
    jq -n --argjson status "$code" --argjson secs "$total_secs" --argjson size "$size" \
       '{status:$status, duration_ms:(($secs*1000000|round)/1000), size_bytes:$size}' \
       > "$VALUES_TMP" 2>/dev/null || fail "writing values.json failed"
else
    jq -n --slurpfile fields "$TMP/header-fields.json" '
      reduce ($fields[0][] | select((.k | ascii_downcase) != "set-cookie" and (.k | ascii_downcase) != "set-cookie2")) as $f ({}; .[$f.k] = $f.v)
    ' > "$TMP/headers.json" 2>/dev/null || fail "building response headers failed"
    if [ "$size" -le "$JSON_MAX_BYTES" ] && jq empty "$TMP/body" >/dev/null 2>&1 && jq -en '[inputs] | length == 1' "$TMP/body" >/dev/null 2>&1; then
        jq -n --argjson status "$code" --slurpfile headers "$TMP/headers.json" --argjson secs "$total_secs" --argjson size "$size" \
           '{status:$status, headers:$headers[0], duration_ms:(($secs*1000000|round)/1000), size_bytes:$size, json: input}' \
           "$TMP/body" > "$VALUES_TMP" 2>/dev/null || fail "writing values.json failed"
    else
        jq -n --argjson status "$code" --slurpfile headers "$TMP/headers.json" --argjson secs "$total_secs" --argjson size "$size" \
           '{status:$status, headers:$headers[0], duration_ms:(($secs*1000000|round)/1000), size_bytes:$size}' \
           > "$VALUES_TMP" 2>/dev/null || fail "writing values.json failed"
    fi
fi
mv "$VALUES_TMP" "$VALUES" || fail "writing values.json failed"

echo "http $method $(show_url "$final_url") -> $code ($size bytes)"
exit 0
