# The Go provider fixture (docs/PROVIDER_CONTRACT.md): one static binary of
# the standard library, and nothing of OrkStack's. Build the binary into the
# build context first:
#
#   CGO_ENABLED=0 go build -o CONTEXT/provider-go ./test/fixtures/provider-go
#   docker build -f test/fixtures/provider-go/Dockerfile CONTEXT
FROM gcr.io/distroless/static-debian13:nonroot@sha256:18f4cc26c9ffa7f20a359298be7deadac5c607c8e03a02b8119f1a5fc2f82c99
COPY provider-go /usr/local/bin/provider-go
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/provider-go"]
LABEL org.orkstack.service.contract='1'
LABEL org.orkstack.service.profile='provider/1'
LABEL org.orkstack.service.interface='{"schemaVersion":1,"profile":"provider","with":{"lifetimeSeconds":{"type":"number","default":3600},"secrets":{"type":"object"}},"provider":{"secrets":true,"credentials":true,"renew":true,"close":true}}'
