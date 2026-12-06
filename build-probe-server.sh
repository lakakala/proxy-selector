#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

TARGET_OS="${GOOS:-}"
TARGET_ARCH="${GOARCH:-}"
CGO_ENABLED="${CGO_ENABLED:-0}"
RAW_VERSION="${VERSION:-}"
OUTPUT="${OUTPUT:-}"
DEBUG=0
RUN_TEST=0

usage() {
    cat <<'EOF'
Usage: ./build-probe-server.sh [options]

Options:
  -o, --output <path>     Output binary path (default: ./probe-server)
  -v, --version <version> Version string injected into main.version
      --os <goos>         Target GOOS (default: host OS)
      --arch <goarch>     Target GOARCH (default: host arch)
      --debug             Keep debug symbols (disable -trimpath and -s -w)
      --test              Run go vet and go test for probe-server before building
  -h, --help              Show this help message

Environment variables:
  OUTPUT, VERSION, GOOS, GOARCH, CGO_ENABLED
EOF
}

require_arg() {
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Error: option '$1' requires a value." >&2
        exit 1
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -o|--output)
            require_arg "$@"
            OUTPUT="$2"
            shift 2
            ;;
        -v|--version)
            require_arg "$@"
            RAW_VERSION="$2"
            shift 2
            ;;
        --os)
            require_arg "$@"
            TARGET_OS="$2"
            shift 2
            ;;
        --arch)
            require_arg "$@"
            TARGET_ARCH="$2"
            shift 2
            ;;
        --debug)
            DEBUG=1
            shift
            ;;
        --test)
            RUN_TEST=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Error: unknown option '$1'." >&2
            usage >&2
            exit 1
            ;;
    esac
done

if ! command -v go >/dev/null 2>&1; then
    echo "Error: go is required but not found in PATH." >&2
    exit 1
fi

HOST_OS="$(go env GOHOSTOS)"
HOST_ARCH="$(go env GOHOSTARCH)"
TARGET_OS="${TARGET_OS:-$HOST_OS}"
TARGET_ARCH="${TARGET_ARCH:-$HOST_ARCH}"

if [[ -z "$RAW_VERSION" ]]; then
    RAW_VERSION="$(git describe --tags --always --dirty 2>/dev/null || echo "dev")"
fi
VERSION="${RAW_VERSION#v}"

if [[ -z "$OUTPUT" ]]; then
    OUTPUT="./probe-server"
    if [[ "$TARGET_OS" == "windows" ]]; then
        OUTPUT="./probe-server.exe"
    fi
fi

if [[ "$RUN_TEST" -eq 1 ]]; then
    echo "==> Running go vet and go test for probe-server"
    GOOS="$HOST_OS" GOARCH="$HOST_ARCH" go vet ./internal/speedtest/... ./cmd/probe-server/...
    GOOS="$HOST_OS" GOARCH="$HOST_ARCH" go test ./internal/speedtest/... ./cmd/probe-server/...
fi

BUILD_ARGS=(
    -buildvcs=false
)

LDFLAGS="-X main.version=${VERSION}"
if [[ "$DEBUG" -eq 0 ]]; then
    BUILD_ARGS+=(-trimpath)
    LDFLAGS="-s -w ${LDFLAGS}"
fi

mkdir -p "$(dirname "$OUTPUT")"

echo "==> Building probe-server ${TARGET_OS}/${TARGET_ARCH} (version ${VERSION}) -> ${OUTPUT}"
CGO_ENABLED="$CGO_ENABLED" GOOS="$TARGET_OS" GOARCH="$TARGET_ARCH" \
    go build "${BUILD_ARGS[@]}" -ldflags "$LDFLAGS" -o "$OUTPUT" ./cmd/probe-server

echo "==> Build succeeded: ${OUTPUT}"
