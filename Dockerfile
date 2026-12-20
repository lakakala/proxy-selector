# syntax=docker/dockerfile:1

ARG GO_IMAGE=golang:1.27-alpine
ARG ALPINE_IMAGE=alpine:3

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS builder

ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=dev

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu && \
    VERSION_CLEAN="${VERSION#v}" && \
    GOOS_VAL="${TARGETOS:-linux}" && \
    GOARCH_VAL="${TARGETARCH:-$(go env GOARCH)}" && \
    CGO_ENABLED=0 GOOS="${GOOS_VAL}" GOARCH="${GOARCH_VAL}" \
      go build -buildvcs=false -trimpath -tags with_utls \
      -ldflags "-s -w -X main.version=${VERSION_CLEAN}" \
      -o /out/proxy-selector ./cmd/proxy-selector && \
    CGO_ENABLED=0 GOOS="${GOOS_VAL}" GOARCH="${GOARCH_VAL}" \
      go build -buildvcs=false -trimpath \
      -ldflags "-s -w -X main.version=${VERSION_CLEAN}" \
      -o /out/proxy-selector-ctl ./cmd/proxy-selector-ctl

# Prepare architecture-independent runtime files (CA certs, tzdata, user/group,
# and service directories) on $BUILDPLATFORM so cross-architecture builds work
# without requiring QEMU binfmt emulation.
FROM --platform=$BUILDPLATFORM ${ALPINE_IMAGE} AS rootfs

ARG UID=10001
ARG GID=10001

RUN set -eu && \
    umask 022 && \
    apk add --no-cache ca-certificates tzdata && \
    addgroup -g "${GID}" proxy-selector && \
    adduser -D -H -h /var/lib/proxy-selector -s /sbin/nologin -u "${UID}" -G proxy-selector proxy-selector && \
    mkdir -p \
      /rootfs/etc/ssl/certs \
      /rootfs/etc/proxy-selector \
      /rootfs/usr/share \
      /rootfs/usr/share/doc/proxy-selector/examples \
      /rootfs/var/lib/proxy-selector && \
    cp -a /etc/passwd /etc/group /etc/shadow /rootfs/etc/ && \
    cp -a /etc/ssl/certs/ca-certificates.crt /rootfs/etc/ssl/certs/ca-certificates.crt && \
    if [ -e /etc/ssl/cert.pem ] || [ -L /etc/ssl/cert.pem ]; then \
      cp -a /etc/ssl/cert.pem /rootfs/etc/ssl/cert.pem; \
    fi && \
    cp -a /usr/share/zoneinfo /rootfs/usr/share/zoneinfo && \
    chown 0:"${GID}" /rootfs/etc/proxy-selector && \
    chmod 0750 /rootfs/etc/proxy-selector && \
    chown "${UID}:${GID}" /rootfs/var/lib/proxy-selector && \
    chmod 0750 /rootfs/var/lib/proxy-selector

FROM ${ALPINE_IMAGE} AS runtime

ARG UID=10001
ARG GID=10001
ARG VERSION=dev
ARG REVISION=""
ARG CREATED=""
ARG SOURCE="https://github.com/lakakala/proxy-selector"

LABEL org.opencontainers.image.title="proxy-selector" \
      org.opencontainers.image.description="Multi-protocol proxy router and upstream selector" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.source="${SOURCE}"

COPY --from=rootfs /rootfs/ /
COPY --from=builder --chown=0:0 --chmod=0755 /out/proxy-selector /usr/bin/proxy-selector
COPY --from=builder --chown=0:0 --chmod=0755 /out/proxy-selector-ctl /usr/bin/proxy-selector-ctl
COPY --chown=0:${GID} --chmod=0640 packaging/docker/config.yaml /etc/proxy-selector/config.yaml
COPY --chown=0:0 --chmod=0644 examples/*.yaml /usr/share/doc/proxy-selector/examples/

WORKDIR /var/lib/proxy-selector

EXPOSE 1080/tcp 1080/udp 8080/tcp

USER ${UID}:${GID}

ENTRYPOINT ["/usr/bin/proxy-selector"]
CMD ["-c", "/etc/proxy-selector/config.yaml"]
