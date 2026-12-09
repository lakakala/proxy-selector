#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

TARGET_OS="${GOOS:-}"
TARGET_ARCH="${GOARCH:-}"
CGO_ENABLED="${CGO_ENABLED:-0}"
RAW_VERSION="${VERSION:-}"
OUTPUT="${OUTPUT:-}"
TARGET="${TARGET:-}"
DEBUG=0
RUN_TEST=0

usage() {
    cat <<'EOF'
Usage: ./build.sh [options]

Options:
  -o, --output <path>       Output binary path (default: ./proxy-selector and ./proxy-selector-ctl when --target all)
      --target <target>     Build target: all, server, or ctl (default: all, or server when -o is set)
  -v, --version <version>   Version string injected into main.version
      --os <goos>           Target GOOS (default: host OS)
      --arch <goarch>       Target GOARCH (default: host arch)
      --debug               Keep debug symbols (disable -trimpath and -s -w)
      --test                Run go vet and go test before building
  -h, --help                Show this help message

Environment variables:
  OUTPUT, TARGET, VERSION, GOOS, GOARCH, CGO_ENABLED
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
        --target)
            require_arg "$@"
            TARGET="$2"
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

if [[ -z "$TARGET" ]]; then
    if [[ -n "$OUTPUT" ]]; then
        TARGET="server"
    else
        TARGET="all"
    fi
fi

case "$TARGET" in
    all|server|ctl)
        ;;
    *)
        echo "Error: unknown --target '${TARGET}' (expected all, server, or ctl)." >&2
        exit 1
        ;;
esac

if [[ "$TARGET" == "all" && -n "$OUTPUT" ]]; then
    echo "Error: -o/--output cannot be combined with --target all; specify --target server or --target ctl." >&2
    exit 1
fi

if [[ -z "$RAW_VERSION" ]]; then
    RAW_VERSION="$(git describe --tags --always --dirty 2>/dev/null || echo "dev")"
fi
VERSION="${RAW_VERSION#v}"

EXT=""
if [[ "$TARGET_OS" == "windows" ]]; then
    EXT=".exe"
fi

if [[ "$RUN_TEST" -eq 1 ]]; then
    echo "==> Running go vet and go test for proxy-selector"
    GOOS="$HOST_OS" GOARCH="$HOST_ARCH" go vet -tags with_utls ./...
    GOOS="$HOST_OS" GOARCH="$HOST_ARCH" go test -tags with_utls ./...
fi

COMMON_ARGS=(-buildvcs=false)
LDFLAGS="-X main.version=${VERSION}"
if [[ "$DEBUG" -eq 0 ]]; then
    COMMON_ARGS+=(-trimpath)
    LDFLAGS="-s -w ${LDFLAGS}"
fi

build_binary() {
    local name="$1"
    local pkg="$2"
    local out="$3"
    local extra_tags="$4"

    mkdir -p "$(dirname "$out")"
    local args=("${COMMON_ARGS[@]}")
    if [[ -n "$extra_tags" ]]; then
        args+=(-tags "$extra_tags")
    fi

    echo "==> Building ${name} ${TARGET_OS}/${TARGET_ARCH} (version ${VERSION}) -> ${out}"
    CGO_ENABLED="$CGO_ENABLED" GOOS="$TARGET_OS" GOARCH="$TARGET_ARCH" \
        go build "${args[@]}" -ldflags "$LDFLAGS" -o "$out" "$pkg"
    echo "==> Build succeeded: ${out}"
}

if [[ "$TARGET" == "all" || "$TARGET" == "server" ]]; then
    server_out="${OUTPUT:-./proxy-selector${EXT}}"
    build_binary "proxy-selector" "./cmd/proxy-selector" "$server_out" "with_utls"
fi

if [[ "$TARGET" == "all" || "$TARGET" == "ctl" ]]; then
    ctl_out="${OUTPUT:-./proxy-selector-ctl${EXT}}"
    build_binary "proxy-selector-ctl" "./cmd/proxy-selector-ctl" "$ctl_out" ""
fi
