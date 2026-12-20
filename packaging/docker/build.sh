#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

IMAGE="${IMAGE:-proxy-selector}"
PLATFORMS="${PLATFORMS:-}"
RAW_VERSION="${VERSION:-}"
SOURCE="${SOURCE:-https://github.com/lakakala/proxy-selector}"
GO_IMAGE="${GO_IMAGE:-}"
ALPINE_IMAGE="${ALPINE_IMAGE:-}"
BUILDER="${BUILDER:-}"
PROVENANCE="${PROVENANCE:-false}"
MODE=""
OCI_TAR=""
NO_CACHE=0
TAGS=()

if [[ -n "${TAG:-}" ]]; then
    TAGS+=("$TAG")
fi

usage() {
    cat <<'EOF'
Usage: ./packaging/docker/build.sh [options]

Build proxy-selector container images for linux/amd64 and linux/arm64 using Docker Buildx.

Options:
  -i, --image <name>        Image repository name (default: proxy-selector)
  -t, --tag <tag>           Image tag; may be specified multiple times (default: <version>)
  -v, --version <version>   Version string injected into binaries and OCI label (default: git describe or dev)
  -p, --platform <list>     Target platforms, comma-separated (default: linux/amd64,linux/arm64;
                            for --load without -p, defaults to host platform)
      --load                Load built image into local Docker daemon
      --push                Push multi-arch image manifest to registry
      --oci-tar <path>      Export multi-arch OCI image archive to <path>
      --builder <name>      Use a specific docker buildx builder
      --go-image <image>    Override builder Go base image (GO_IMAGE build-arg)
      --alpine-image <img>  Override runtime Alpine base image (ALPINE_IMAGE build-arg)
      --source <url>        Override org.opencontainers.image.source label
      --no-cache            Do not use cache when building the image
  -h, --help                Show this help message

Environment variables:
  IMAGE, TAG, VERSION, PLATFORMS, BUILDER, SOURCE, GO_IMAGE, ALPINE_IMAGE, PROVENANCE

Examples:
  # Build and load for current host architecture
  ./packaging/docker/build.sh --load -t dev

  # Build and export a multi-arch (amd64 + arm64) OCI archive
  ./packaging/docker/build.sh --platform linux/amd64,linux/arm64 --oci-tar dist/proxy-selector-oci.tar

  # Build and push a multi-arch manifest list to GHCR
  ./packaging/docker/build.sh -i ghcr.io/lakakala/proxy-selector -t 0.6.0 -t latest -v 0.6.0 --push
EOF
}

require_arg() {
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Error: option '$1' requires a value." >&2
        exit 1
    fi
}

set_mode() {
    local next="$1"
    if [[ -n "$MODE" && "$MODE" != "$next" ]]; then
        echo "Error: --load, --push, and --oci-tar are mutually exclusive." >&2
        exit 1
    fi
    MODE="$next"
}

normalize_platform() {
    local raw="$1"
    case "$raw" in
        amd64|x86_64|linux/amd64|linux/x86_64)
            echo "linux/amd64"
            ;;
        arm64|aarch64|linux/arm64|linux/aarch64)
            echo "linux/arm64"
            ;;
        *)
            echo "$raw"
            ;;
    esac
}

normalize_platforms() {
    local input="$1"
    local out=()
    local item
    IFS=',' read -r -a items <<<"$input"
    for item in "${items[@]}"; do
        item="${item//[[:space:]]/}"
        if [[ -z "$item" ]]; then
            continue
        fi
        out+=("$(normalize_platform "$item")")
    done
    local IFS=','
    echo "${out[*]}"
}

detect_host_platform() {
    case "$(uname -m)" in
        x86_64|amd64)
            echo "linux/amd64"
            ;;
        aarch64|arm64)
            echo "linux/arm64"
            ;;
        *)
            echo "Error: unsupported host architecture $(uname -m); specify --platform explicitly." >&2
            exit 1
            ;;
    esac
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -i|--image)
            require_arg "$@"
            IMAGE="$2"
            shift 2
            ;;
        -t|--tag)
            require_arg "$@"
            TAGS+=("$2")
            shift 2
            ;;
        -v|--version)
            require_arg "$@"
            RAW_VERSION="$2"
            shift 2
            ;;
        -p|--platform)
            require_arg "$@"
            PLATFORMS="$2"
            shift 2
            ;;
        --load)
            set_mode "load"
            shift
            ;;
        --push)
            set_mode "push"
            shift
            ;;
        --oci-tar)
            require_arg "$@"
            set_mode "oci-tar"
            OCI_TAR="$2"
            shift 2
            ;;
        --builder)
            require_arg "$@"
            BUILDER="$2"
            shift 2
            ;;
        --go-image)
            require_arg "$@"
            GO_IMAGE="$2"
            shift 2
            ;;
        --alpine-image)
            require_arg "$@"
            ALPINE_IMAGE="$2"
            shift 2
            ;;
        --source)
            require_arg "$@"
            SOURCE="$2"
            shift 2
            ;;
        --no-cache)
            NO_CACHE=1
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

if ! command -v docker >/dev/null 2>&1; then
    echo "Error: docker is required but not found in PATH." >&2
    exit 1
fi

if ! docker buildx version >/dev/null 2>&1; then
    echo "Error: docker buildx plugin is required." >&2
    exit 1
fi

if [[ -z "$RAW_VERSION" ]]; then
    RAW_VERSION="$(git describe --tags --always --dirty 2>/dev/null || echo "dev")"
fi
VERSION="${RAW_VERSION#v}"

if [[ "${#TAGS[@]}" -eq 0 ]]; then
    TAGS+=("$VERSION")
fi

if [[ -z "$PLATFORMS" ]]; then
    if [[ "$MODE" == "load" ]]; then
        PLATFORMS="$(detect_host_platform)"
    else
        PLATFORMS="linux/amd64,linux/arm64"
    fi
else
    PLATFORMS="$(normalize_platforms "$PLATFORMS")"
fi

REVISION="$(git rev-parse HEAD 2>/dev/null || echo "")"
CREATED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

cmd=(docker buildx build)
if [[ -n "$BUILDER" ]]; then
    cmd+=(--builder "$BUILDER")
fi

cmd+=(
    --platform "$PLATFORMS"
    --provenance="$PROVENANCE"
    --build-arg "VERSION=${VERSION}"
    --build-arg "REVISION=${REVISION}"
    --build-arg "CREATED=${CREATED}"
    --build-arg "SOURCE=${SOURCE}"
)

if [[ -n "$GO_IMAGE" ]]; then
    cmd+=(--build-arg "GO_IMAGE=${GO_IMAGE}")
fi
if [[ -n "$ALPINE_IMAGE" ]]; then
    cmd+=(--build-arg "ALPINE_IMAGE=${ALPINE_IMAGE}")
fi
if [[ "$NO_CACHE" -eq 1 ]]; then
    cmd+=(--no-cache)
fi

for tag in "${TAGS[@]}"; do
    cmd+=(-t "${IMAGE}:${tag}")
done

case "$MODE" in
    load)
        cmd+=(--load)
        ;;
    push)
        cmd+=(--push)
        ;;
    oci-tar)
        mkdir -p "$(dirname "$OCI_TAR")"
        cmd+=(--output "type=oci,dest=${OCI_TAR}")
        ;;
    "")
        echo "==> No output mode (--load/--push/--oci-tar) specified; running cache-only multi-arch build check."
        ;;
esac

cmd+=(-f Dockerfile .)

echo "==> Building container image ${IMAGE} (version=${VERSION}, platforms=${PLATFORMS}, mode=${MODE:-check})"
if ! "${cmd[@]}"; then
    if [[ "$PLATFORMS" == *","* ]]; then
        cat >&2 <<'EOF'

Hint: Multi-platform export (--push or --oci-tar) requires a docker-container buildx builder
or Docker Engine with containerd image store enabled. You can create one with:
  docker buildx create --name multiarch --driver docker-container --use
  docker buildx inspect --bootstrap
EOF
    fi
    exit 1
fi

if [[ "$MODE" == "oci-tar" ]]; then
    echo "==> Exported multi-arch OCI archive: ${OCI_TAR}"
    ls -lh "$OCI_TAR"
fi
