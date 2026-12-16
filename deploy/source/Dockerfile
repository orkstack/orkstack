# OrkStack built from this checkout, for the quickstart compose file at the
# repository root (compose.yaml, docs/GETTING_STARTED.md): one target each for
# ork, orker and orkctl, with the web UI built into ork, which serves it on
# its API port.
#
# The release images are deploy/Dockerfile's, built from the binaries
# `make dist` writes; these compile the same commands here instead, so a
# clone and Docker are all the quickstart needs. Each runtime stage is the
# release's own, on the same pinned base (TestSourceDockerfile_StagesAreTheReleasesOwn),
# and every base is pinned by its multi-arch index digest (AGENTS.md §11.1).
# deploy/source/Dockerfile.dockerignore admits only what these stages copy.

# The web UI, built once on the build platform (its output is HTML,
# JavaScript and CSS), with the repository's examples, which its gallery
# reads at build time. Its version is the commit's time when
# SOURCE_DATE_EPOCH is passed, as `make ui` passes it, so one commit builds
# the same bytes.
FROM --platform=$BUILDPLATFORM oven/bun:1.4.4@sha256:1d22548f177f4ff38e0c15baa3c2c46c6c2060ba2d1bc573bb4720b407548f1d AS ui-build
WORKDIR /src/ui
COPY ui/package.json ui/bun.lock ui/bunfig.toml ./
RUN bun install --frozen-lockfile
COPY examples/ /src/examples/
COPY ui/ ./
ARG SOURCE_DATE_EPOCH
RUN bun run build

# The UI's build alone, at the root of an empty image: the binaries stage
# compiles it into ork, and `make ui` exports it (--target ui, a local
# output) into internal/webui/dist for an ork built outside Docker.
FROM scratch AS ui
COPY --from=ui-build /src/ui/build/ /

# The three commands, compiled once on the build platform for the target's
# architecture: static binaries, so the distroless bases run them as they are,
# with the release's build tags (internal/dist BuildTags: the time zone
# database linked in). The context never carries internal/webui/dist, so the
# UI ork embeds (internal/webui) is always the ui stage's, never a build left
# in the checkout.
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS binaries
ARG TARGETARCH
ARG VERSION=dev
# The context holds no .git, so a build reports a commit only when told one:
# with none its binaries say `commit: unknown`. The quickstart tells it one
# (compose.yaml, ORKSTACK_COMMIT, `quickstart` by default), because an Orker
# hosts event sources only with a reach probe image of its own commit, which
# the orker stage below is labelled with (docs/DEPLOY.md, "Source hosts").
ARG COMMIT=
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/ cmd/
COPY gen/go/ gen/go/
COPY internal/ internal/
COPY pkg/ pkg/
COPY --from=ui / internal/webui/dist/
RUN --mount=type=cache,target=/go/pkg/mod \
	--mount=type=cache,target=/root/.cache/go-build \
	CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH GOTOOLCHAIN=local \
	go build -trimpath -buildvcs=false -tags timetzdata -ldflags "-X main.version=${VERSION} -X main.commit=${COMMIT}" -o /out/ ./cmd/ork ./cmd/orker ./cmd/orkctl

FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931 AS ork
COPY LICENSE /usr/share/doc/orkstack/LICENSE
COPY --from=binaries /out/ork /usr/local/bin/ork
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/ork"]

FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931 AS orkctl
COPY LICENSE /usr/share/doc/orkstack/LICENSE
COPY --from=binaries /out/orkctl /usr/local/bin/orkctl
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/orkctl"]

# The Orker drives the docker CLI against the host's daemon, through the
# socket compose.yaml mounts: that makes it root on the host whatever user it
# runs as, so it runs as root and says so.
FROM docker:29.10.2-cli@sha256:cc8dfc3346c62e18fef4a763004e6a4a09edbe23c2796b5a531bc416fea27439 AS docker-cli

FROM gcr.io/distroless/static-debian13:latest@sha256:1a64f46364620465ef9e9a8f5413757dfdf22695e050bbfd7303eeaf17a59383 AS orker
ARG COMMIT=
# The commit its binary reports, which a reach probe image must carry to be
# this Orker's own (deploy/Dockerfile labels a release's the same way).
LABEL org.orkstack.build="${COMMIT}"
COPY LICENSE /usr/share/doc/orkstack/LICENSE
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=binaries /out/orker /usr/local/bin/orker
USER root
ENTRYPOINT ["/usr/local/bin/orker"]

# The quickstart's own helpers, never a release image: devtoken, which makes
# the stack's keys, Dex's certificate and the two tokens once
# (compose.yaml's identity service), and orkctl, which makes the release
# current (its release service), on the docker CLI's Alpine base above, for
# the shell their compose services run them from.
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS tools
ARG TARGETARCH
WORKDIR /src
COPY --from=binaries /src/ ./
COPY test/tools/devtoken/ test/tools/devtoken/
RUN --mount=type=cache,target=/go/pkg/mod \
	--mount=type=cache,target=/root/.cache/go-build \
	CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH GOTOOLCHAIN=local \
	go build -trimpath -buildvcs=false -o /tools/ ./test/tools/devtoken

FROM docker-cli AS quickstart-tools
COPY LICENSE /usr/share/doc/orkstack/LICENSE
COPY --from=tools /tools/devtoken /usr/local/bin/devtoken
COPY --from=binaries /out/orkctl /usr/local/bin/orkctl
