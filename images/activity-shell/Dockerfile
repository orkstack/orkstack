# images/activity-shell/Dockerfile
#
# The Dockerfile contract of docs/OCI_ACTIVITY_CONTRACT.md §10.1, applied.
# Every rule it names is visible here:
#
#   rule 1  ENTRYPOINT in exec form (shell form does not forward SIGTERM)
#   rule 3  USER is not root
#   rule 4  no VOLUME — it would shadow the workspace mounts
#   rule 5  the base image is digest-pinned inside the Dockerfile
#
# The annotations live above their instructions, never trailing them: a
# Dockerfile has no inline comment, so `USER 65532:65532   # never root`
# makes the group literally "65532   # never root" and the daemon refuses the
# container with "unable to find group".
#
# alpine 3.24's index digest, the base every first-party image pins and the
# Orker's boot probe runs (orker.BindProbeImage).
FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf

# jq is the only "SDK": a JSON reader.
# zlib~1.4: zlib 1.4 fixes CVE-2026-4738, and alpine 3.24.4, the newest 3.24
# base, still ships 1.3.2, so the package is upgraded here. Drop it once the
# pinned base carries zlib 1.4.
# libcrypto3 and libssl3: 3.5.9-r1 fixes CVE-2026-88823, CVE-2026-95691,
# CVE-2026-95692 and CVE-2026-107496, and the same base still ships 3.5.9-r0.
# Drop them once the pinned base carries 3.5.9-r1.
# busybox, busybox-binsh and ssl_client: 1.37.0-r32 fixes CVE-2026-140044, and
# the same base still ships 1.37.0-r31. Drop them once the pinned base carries
# 1.37.0-r32.
# ALPINE_MIRRORS are the Alpine mirrors apk reads, as one repository: apk
# merges every repository it is given and takes each package's newest version,
# so a version pinned below installs while any one mirror carries it, and a
# mirror that lags (each does, by hours) or cannot be reached breaks nothing.
# The image's own /etc/apk/repositories is left as the base wrote it. When no
# mirror carries a pinned fix yet, the build fails at once saying so and what
# to do: a lag lasts hours, and a retry would only hide it.
# apk does not fetch an index again when the fetch fails (a DNS blip in the
# builder makes it say "WARNING: fetching .../APKINDEX.tar.gz: ..." and then
# refuse), so apk add runs again, at most four times in all, 5, 10 and 20 s
# apart, only when its output says an index could not be fetched; any other
# refusal fails at once. Its output is shown every time.
# Weighed (ecc:search-first) and not taken: a base digest that already carries
# the fixes (the best, used whenever Docker Hub has one; alpine:3.24 still has
# none), fewer than three mirrors (every mirror lags at times, dl-cdn's CDN
# included: on 2026-12-09 one of its edges and mirrors.edge.kernel.org lagged
# at once),
# defeating a stale CDN edge (apk builds each index URL itself, so no query can
# bust it) or reading Alpine's origin hosts (not on its public mirror list),
# apko/melange lockfiles (they resolve against the same mirrors and replace the
# Dockerfile toolchain), retrying apk add on any failure (it hides a refusal),
# and a retry of apk's or BuildKit's own (apk 3.0.9's --help lists only
# --timeout, for a connection that makes no progress; BuildKit runs a RUN once).
# A build arg, so a builder that reaches only its own mirror names it.
ARG ALPINE_MIRRORS="https://dl-cdn.alpinelinux.org/alpine https://mirror.leaseweb.com/alpine https://mirrors.dotsrc.org/alpine"
RUN set -f -- --no-cache --repositories-file /dev/null; \
    release="$(cut -d. -f1,2 /etc/alpine-release)"; \
    for m in $ALPINE_MIRRORS; do set -- "$@" -X "$m/v$release/main" -X "$m/v$release/community"; done; \
    log="$(mktemp)" || exit 1; try=1; pause=5; \
    until apk add "$@" 'zlib~1.4' 'libcrypto3>=3.5.9-r1' 'libssl3>=3.5.9-r1' 'busybox>=1.37.0-r32' 'busybox-binsh>=1.37.0-r32' 'ssl_client>=1.37.0-r32' jq >"$log" 2>&1; do \
        cat "$log"; \
        grep -q '^WARNING: fetching .*/APKINDEX\.tar\.gz: ' "$log" && [ "$try" -lt 4 ] \
        || { rm -f "$log"; echo "apk could not install this image's packages from the Alpine mirrors of ALPINE_MIRRORS ($ALPINE_MIRRORS). If it says breaks: world[NAME>=VERSION] above, none of them carries that security fix yet, and a mirror catches up within hours: build again later, or name a current one with --build-arg ALPINE_MIRRORS=https://<mirror>/alpine" >&2; exit 1; }; \
        echo "apk could not fetch an Alpine index (attempt $try of 4); trying again in $pause s" >&2; \
        sleep "$pause"; try=$((try + 1)); pause=$((pause * 2)); \
    done; \
    cat "$log"; rm -f "$log"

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
LABEL org.orkstack.activity.interface='{"schemaVersion":1,"ops":{"eval":{"fields":{"command":{"type":"array","required":true}}},"exec":{"fields":{"command":{"type":"array","required":true}}},"script":{"fields":{"command":{"type":"array"},"interpreter":{"type":"string"},"script":{"type":"string","required":true}}}},"defaultOp":"exec","values":{"exit_code":{"type":"number"},"script_path":{"type":"string"},"value":{"type":"string"}}}'
LABEL org.orkstack.activity.icon='<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16"><rect x="1.75" y="1.75" width="12.5" height="12.5" rx="2.5" fill="none" stroke="currentColor" stroke-width="1.4"/><path d="M10 5.6c-.4-.6-1.1-.9-2-.9-1.1 0-1.9.6-1.9 1.4 0 .9.8 1.2 1.9 1.5 1.1.3 1.9.7 1.9 1.6 0 .9-.8 1.5-1.9 1.5-.9 0-1.6-.3-2-.9M8 3.6v1.1M8 11.2v1.2" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linecap="round"/></svg>'
LABEL org.orkstack.activity.docs='{"schemaVersion":1,"description":"Runs a command, a script or an expression in the container and reports how it ended. `command` is argv, never a shell string, so a rendered value cannot become code.","ops":{"eval":{"description":"Runs `command` as argv and reports its stdout as `value`. A non-zero exit is reported in `exit_code`, not as a failure.","fields":{"command":"The argv to run, one element per argument. What it prints on stdout becomes `value`."}},"exec":{"description":"Runs `command` as argv; its exit status is the task\u0027s. The op used when `op` is absent.","fields":{"command":"The argv to run, one element per argument, never handed to a shell."}},"script":{"description":"Writes `script` to a file and runs it; its exit status is the task\u0027s.","fields":{"command":"Arguments passed to the script as its positional parameters.","interpreter":"The program that runs the script, such as `python3`. Without it the script\u0027s own shebang line decides, and `sh` runs a script without one.","script":"The program text, written to `/orkstack/tmp/script` and made executable."}}},"values":{"exit_code":"The exit status of the command or script.","script_path":"Where `op: script` wrote the script.","value":"What the command of `op: eval` printed on stdout."}}'

# Exec form, mandatory.
ENTRYPOINT ["/usr/local/bin/entry.sh"]
