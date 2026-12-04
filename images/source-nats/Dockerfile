# images/source-nats/Dockerfile — the first-party NATS JetStream event-source image.
#
# Built from images/sources (the module both source images share), the build
# context `make -C images image-source-nats` gives it:
#
#   docker build -f images/source-nats/Dockerfile images/sources
#
# The same contract as any third-party source image (AGENTS.md §9,
# docs/EVENT_SOURCE_IMAGES.md): digest-pinned bases, one static binary, a
# non-root user and no shell. The Orker runs it as its own uid whatever this
# file says.
FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine@sha256:0a5f7fe796599ff487605987432e7619ae45beeb2fba4c2ce0b907879932aebf AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags='-s -w' -o /out/source-nats ./cmd/source-nats

FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931
COPY --from=build /out/source-nats /usr/local/bin/source-nats
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/source-nats"]
LABEL org.orkstack.service.contract='1'
LABEL org.orkstack.service.profile='event-source/1'
LABEL org.orkstack.service.interface='{"schemaVersion":1,"profile":"event-source","with":{"ack_wait_seconds":{"type":"number","default":60},"consumer":{"type":"string"},"max_deliver":{"type":"number","default":5},"stream":{"type":"string","required":true},"subject":{"type":"string"},"url":{"type":"string","required":true}},"eventSource":{"delivery":"DELIVERY_CLASS_AT_LEAST_ONCE","maxConcurrency":16,"deadLetter":true,"extendsLeases":true}}'
