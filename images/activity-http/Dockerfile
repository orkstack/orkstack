# images/activity-http/Dockerfile
#
# Same Dockerfile contract as activity-shell (§10.1): digest-pinned base,
# non-root USER, no VOLUME, exec-form ENTRYPOINT. Annotations sit above their
# instructions because Dockerfile has no inline comment — see the note in
# images/activity-shell/Dockerfile.
#
# jq reads and writes the JSON; curl performs the request. Neither is an SDK —
# they are the Unix tools for the job, and any image may use them.
FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

# zlib~1.4: zlib 1.4 fixes CVE-2026-4738, and alpine 3.24.4, the newest 3.24
# base, still ships 1.3.2, so the package is upgraded here. Drop it once the
# pinned base carries zlib 1.4.
# libcrypto3 and libssl3: 3.5.9-r1 fixes CVE-2026-88823, CVE-2026-95691,
# CVE-2026-95692 and CVE-2026-107496, and the same base still ships 3.5.9-r0.
# Drop them once the pinned base carries 3.5.9-r1.
# busybox, busybox-binsh and ssl_client: 1.37.0-r32 fixes CVE-2026-140044, and
# the same base still ships 1.37.0-r31. Drop them once the pinned base carries
# 1.37.0-r32.
# curl~8.23, jq~1.8 and trurl~0.16 follow activity-git's bounds: a `~x.y`
# constraint admits patch releases of that minor version and refuses another. trurl is
# the curl project's URL tool (Alpine community, 0.16.1, against the same
# libcurl as curl); entry.sh uses its parser instead of a shell parser.
# The Alpine mirrors apk reads, as one: see the note in
# images/activity-shell/Dockerfile.
ARG ALPINE_MIRRORS="https://dl-cdn.alpinelinux.org/alpine https://mirror.leaseweb.com/alpine https://mirrors.dotsrc.org/alpine"
RUN set -f -- --no-cache --repositories-file /dev/null; \
    release="$(cut -d. -f1,2 /etc/alpine-release)"; \
    for m in $ALPINE_MIRRORS; do set -- "$@" -X "$m/v$release/main" -X "$m/v$release/community"; done; \
    log="$(mktemp)" || exit 1; try=1; pause=5; \
    until apk add "$@" 'zlib~1.4' 'libcrypto3>=3.5.9-r1' 'libssl3>=3.5.9-r1' 'busybox>=1.37.0-r32' 'busybox-binsh>=1.37.0-r32' 'ssl_client>=1.37.0-r32' 'jq~1.8' 'curl~8.23' 'trurl~0.16' ca-certificates >"$log" 2>&1; do \
        cat "$log"; \
        grep -q '^WARNING: fetching .*/APKINDEX\.tar\.gz: ' "$log" && [ "$try" -lt 4 ] \
        || { rm -f "$log"; echo "apk could not install this image's packages from the Alpine mirrors of ALPINE_MIRRORS ($ALPINE_MIRRORS). If it says breaks: world[NAME>=VERSION] above, none of them carries that security fix yet, and a mirror catches up within hours: build again later, or name a current one with --build-arg ALPINE_MIRRORS=https://<mirror>/alpine" >&2; exit 1; }; \
        echo "apk could not fetch an Alpine index (attempt $try of 4); trying again in $pause s" >&2; \
        sleep "$pause"; try=$((try + 1)); pause=$((pause * 2)); \
    done; \
    cat "$log"; rm -f "$log"

# Build-time smoke: trurl must support the options entry.sh relies on. The
# build fails when it does not (the package could move or break).
RUN set -eu; \
    got="$(trurl --verify --default-port --url 'https://[fe80::1%25eth0]:8443/x' --get '{scheme} {puny:host} {port} {zoneid}' | sed 's/ *$//')"; \
    [ "$got" = 'https [fe80::1] 8443 eth0' ] || { echo "trurl smoke: default-port/host/zoneid = '$got'" >&2; exit 1; }; \
    got="$(trurl --verify --default-port --url 'https://bücher.example/' --get '{puny:host}')"; \
    [ "$got" = 'xn--bcher-kva.example' ] || { echo "trurl smoke: puny:host = '$got'" >&2; exit 1; }; \
    got="$(trurl --verify --default-port --url 'https://api.example.com/a' --redirect '/b' --get '{url}')"; \
    [ "$got" = 'https://api.example.com:443/b' ] || { echo "trurl smoke: redirect = '$got'" >&2; exit 1; }; \
    same_a="$(trurl --verify --default-port --url 'https://api.example.com:443/a' --get '{scheme} {puny:host} {port} {zoneid}' | sed 's/ *$//')"; \
    same_b="$(trurl --verify --default-port --url 'https://api.example.com/b' --get '{scheme} {puny:host} {port} {zoneid}' | sed 's/ *$//')"; \
    [ "$same_a" = "$same_b" ] || { echo "trurl smoke: same-origin mismatch: '$same_a' vs '$same_b'" >&2; exit 1; }; \
    got="$(trurl --verify --accept-space --url 'https://h/a b' --get '{url}')"; \
    [ "$got" = 'https://h/a%20b' ] || { echo "trurl smoke: accept-space = '$got'" >&2; exit 1; }; \
    got="$(trurl --verify --default-port --url 'https://api.example.com\@evil.net/' --get '{scheme} {puny:host} {port}' | sed 's/ *$//')"; \
    [ "$got" = 'https evil.net 443' ] || { echo "trurl smoke: backslash-userinfo = '$got'" >&2; exit 1; }; \
    if got="$(trurl --verify --url 'https://{a,b}/' --get '{url}' 2>/dev/null)"; then echo "trurl smoke: glob-shaped host parsed" >&2; exit 1; fi; \
    [ -z "$got" ] || { echo "trurl smoke: glob-shaped host produced '$got'" >&2; exit 1; }

COPY entry.sh /usr/local/bin/entry.sh
RUN chmod 0555 /usr/local/bin/entry.sh

# Never root.
USER 65532:65532

# The with: contract, the icon and the descriptions, declared
# (docs/ACTIVITY_IMAGES.md, "Declaring the interface"). Optional: the engine
# checks a document's with: against the interface at validate and apply, and
# clients draw the icon and show the descriptions; the container never reads
# them. The three lines are generated from interface.ork.yaml by
# `go run ./internal/schemas/cmd/genschemas`: edit that file, never these lines.
LABEL org.orkstack.activity.interface='{"schemaVersion":1,"fields":{"bearer_token_secret":{"type":"string"},"body":{"type":"string|object|array"},"ca_file":{"type":"string"},"capture_body_as":{"type":"string"},"credential_origins":{"type":"array"},"expect_status":{"type":"array"},"fail_on_error":{"type":"boolean"},"follow_redirects":{"type":"boolean"},"headers":{"type":"object"},"query":{"type":"object"},"secret_headers":{"type":"object"},"timeout_seconds":{"type":"number"},"url":{"type":"string","required":true}},"ops":{"delete":{},"get":{},"head":{},"patch":{},"post":{},"put":{}},"defaultOp":"get","values":{"duration_ms":{"type":"number"},"headers":{"type":"object"},"json":{"type":"object"},"size_bytes":{"type":"number"},"status":{"type":"number"}}}'
LABEL org.orkstack.activity.icon='<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16"><circle cx="8" cy="8" r="6" fill="none" stroke="currentColor" stroke-width="1.4"/><ellipse cx="8" cy="8" rx="2.5" ry="6" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M2.2 8h11.6" stroke="currentColor" stroke-width="1.4"/></svg>'
LABEL org.orkstack.activity.docs='{"schemaVersion":1,"description":"Performs one HTTP request and reports the response as data. Its logs and failure lines print only a request URL\u0027s origin (`scheme://host:port/…`), never its path, query, fragment or userinfo. Any response it receives is a success, whatever its status, unless `fail_on_error` or `expect_status` says otherwise; the task fails when the request cannot be made, a `with:` rule is broken, or a redirect rule refuses.","fields":{"bearer_token_secret":"The name of a `secrets:` entry whose file holds a bearer token; sends `Authorization: Bearer` with its bytes, without putting the token in an argument or a shell variable.","body":"The request body. A string is sent as written; a mapping or a list is sent as compact JSON, with a `Content-Type: application/json` default unless `headers` or `secret_headers` sets one.","ca_file":"A PEM bundle in the workspace that replaces the trust store for this task. Relative paths resolve under `/orkstack/input`; a `..` component is refused, as in the `git` image.","capture_body_as":"Writes the response body as an output artifact of this name and the final response headers as `<name>.headers`; `values.json` then keeps only `status`, `duration_ms` and `size_bytes`. A plain file name whose `<name>.headers` fits 128 bytes; refused with `op: head`.","credential_origins":"A list of origins pinning where a task that writes headers of its own may send them: `url` must reduce by trurl to the same scheme, host, port and zone id as one entry. Entries carry no path other than `/`, query, fragment or userinfo; `url` carries no userinfo when this key or a secret header key is set.","expect_status":"A list of distinct final HTTP status codes from 100 to 599 that count as success; any other status fails with exit 1 and writes no values. Cannot be set together with `fail_on_error`.","fail_on_error":"When true, a final status outside 200 to 299 fails the task with exit 1 and one fixed `status=… expected=2xx …` line, and no values are written. Cannot be set together with `expect_status`.","follow_redirects":"When true, follows redirects up to 10 hops. A GET or HEAD with no body and no header of its own uses curl\u0027s redirect handling; any other task uses a same-origin hop loop that refuses a change of origin.","headers":"Request headers, one per key, such as `Accept: application/json`. Values must be non-blank strings, header names must be HTTP tokens, and `Host`, `Content-Length`, `Transfer-Encoding` and `Connection` are refused. Plain values live in the definition; prefer `secret_headers` for credentials.","query":"Query parameters appended to `url` and `@uri`-encoded in key order; a list repeats the key. Values are a string, number, boolean, or non-empty list of those, and numbers must spell a decimal integer. A `url` with a fragment (`#`) is refused.","secret_headers":"An object mapping a header name to the name of a `secrets:` entry, sending each header value from that secret\u0027s file.","timeout_seconds":"How long the whole request, or a redirect chain, may take in seconds, before the task fails. Must be a number greater than 0.","url":"The absolute `http://` or `https://` URL to request: at most 8192 bytes, with no whitespace or control characters."},"ops":{"delete":{"description":"Sends a DELETE request."},"get":{"description":"Sends a GET request; the op used when `op` is absent."},"head":{"description":"Sends a HEAD request: the response has headers and no body."},"patch":{"description":"Sends a PATCH request with `body`."},"post":{"description":"Sends a POST request with `body`."},"put":{"description":"Sends a PUT request with `body`."}},"values":{"duration_ms":"Wall-clock time of the request in milliseconds, summed across redirect hops.","headers":"The final response headers, with a repeated header keeping its last value and `Set-Cookie` and `Set-Cookie2` omitted. Present only without `capture_body_as`.","json":"The parsed response body, present only when it is one valid JSON value of at most 1 MiB and `capture_body_as` is not set; the value may be any JSON value, including `false`, `null` and `0`.","size_bytes":"Size of the final response body in bytes.","status":"The final HTTP status code. A non-2xx status is reported here unless `fail_on_error` or `expect_status` rejects it."}}'

# Exec form, mandatory.
ENTRYPOINT ["/usr/local/bin/entry.sh"]
