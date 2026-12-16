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
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags='-s -w' -o /out/source-nats ./cmd/source-nats

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/source-nats /usr/local/bin/source-nats
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/source-nats"]
LABEL org.orkstack.service.contract='1'
LABEL org.orkstack.service.profile='event-source/1'
LABEL org.orkstack.service.interface='{"schemaVersion":1,"profile":"event-source","with":{"ack_wait_seconds":{"type":"number","default":60},"consumer":{"type":"string"},"max_deliver":{"type":"number","default":5},"stream":{"type":"string","required":true},"subject":{"type":"string"},"url":{"type":"string","required":true}},"eventSource":{"delivery":"DELIVERY_CLASS_AT_LEAST_ONCE","maxConcurrency":16,"deadLetter":true,"extendsLeases":true}}'
