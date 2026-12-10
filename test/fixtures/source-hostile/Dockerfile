# The hostile event-source fixtures: one image per MODE (entry.sh lists them
# and what each does), each failing exactly the check of `orkctl service
# test` its mode is about, or, for fill and nest, passing only because the
# answer filesystem's bound held.
#
#   docker build --build-arg MODE=ignore-term -t source-hostile-ignore-term test/fixtures/source-hostile
FROM alpine:3.24@sha256:be2656061b536c1883c4034790e21d0a09c5aaaf51968b89368a3c0371ea2c9a
ARG MODE
RUN test -n "$MODE"
# The Alpine mirrors apk reads, as one: see the note in
# images/activity-shell/Dockerfile.
ARG ALPINE_MIRRORS="https://dl-cdn.alpinelinux.org/alpine https://mirror.leaseweb.com/alpine https://mirrors.dotsrc.org/alpine"
RUN set -f -- --no-cache --repositories-file /dev/null; \
    release="$(cut -d. -f1,2 /etc/alpine-release)"; \
    for m in $ALPINE_MIRRORS; do set -- "$@" -X "$m/v$release/main" -X "$m/v$release/community"; done; \
    log="$(mktemp)" || exit 1; try=1; pause=5; \
    until apk add "$@" 'zlib~1.4' bash jq coreutils findutils >"$log" 2>&1; do \
        cat "$log"; \
        grep -q '^WARNING: fetching .*/APKINDEX\.tar\.gz: ' "$log" && [ "$try" -lt 4 ] \
        || { rm -f "$log"; echo "apk could not install this image's packages from the Alpine mirrors of ALPINE_MIRRORS ($ALPINE_MIRRORS). If it says breaks: world[NAME>=VERSION] above, none of them carries that security fix yet, and a mirror catches up within hours: build again later, or name a current one with --build-arg ALPINE_MIRRORS=https://<mirror>/alpine" >&2; exit 1; }; \
        echo "apk could not fetch an Alpine index (attempt $try of 4); trying again in $pause s" >&2; \
        sleep "$pause"; try=$((try + 1)); pause=$((pause * 2)); \
    done; \
    cat "$log"; rm -f "$log"
RUN printf '%s' "$MODE" > /etc/hostile-mode
COPY entry.sh /usr/local/bin/entry.sh
RUN chmod 0555 /usr/local/bin/entry.sh
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/entry.sh"]
LABEL org.orkstack.service.contract='1'
LABEL org.orkstack.service.profile='event-source/1'
LABEL org.orkstack.service.interface='{"schemaVersion":1,"profile":"event-source","eventSource":{"delivery":"DELIVERY_CLASS_AT_LEAST_ONCE","maxConcurrency":1,"deadLetter":true,"extendsLeases":true}}'
