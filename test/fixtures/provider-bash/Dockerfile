# The mandatory Bash provider fixture (docs/PROVIDER_CONTRACT.md, "A provider
# in Bash"): bash, jq and coreutils, and nothing of OrkStack's. It runs as
# whatever non-root uid the Orker gives it.
FROM alpine:3.24@sha256:be2656061b536c1883c4034790e21d0a09c5aaaf51968b89368a3c0371ea2c9a
RUN apk add --no-cache 'zlib~1.4' bash jq coreutils
COPY entry.sh /usr/local/bin/entry.sh
RUN chmod 0555 /usr/local/bin/entry.sh
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/entry.sh"]
LABEL org.orkstack.service.contract='1'
LABEL org.orkstack.service.profile='provider/1'
LABEL org.orkstack.service.interface='{"schemaVersion":1,"profile":"provider","with":{"lifetimeSeconds":{"type":"number","default":3600},"mode":{"type":"string"},"reach":{"type":"array"},"secrets":{"type":"object"}},"provider":{"secrets":true,"credentials":true,"renew":true,"close":true}}'
