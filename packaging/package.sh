#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RAW_VERSION="${1:-${VERSION:-}}"
if [[ -z "$RAW_VERSION" ]]; then
    RAW_VERSION="$(git describe --tags --exact-match 2>/dev/null || echo "0.0.0-dev")"
fi
VERSION="${RAW_VERSION#v}"

RELEASE="${RELEASE:-1}"
MAINTAINER="${MAINTAINER:-proxy-selector maintainers}"
HOMEPAGE="${HOMEPAGE:-}"
OUT_DIR="${OUT_DIR:-dist}"
ARCHES="${ARCHES:-amd64 arm64}"
TARGETS="${TARGETS:-proxy-selector probe-server}"

if ! command -v nfpm >/dev/null 2>&1; then
    echo "nfpm is required but not found in PATH." >&2
    echo "Install it with: go install github.com/goreleaser/nfpm/v2/cmd/nfpm@v2.49.0" >&2
    exit 1
fi

BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

mkdir -p "$OUT_DIR"
rm -f "$OUT_DIR"/proxy-selector*.deb "$OUT_DIR"/proxy-selector*.rpm \
      "$OUT_DIR"/probe-server*.deb "$OUT_DIR"/probe-server*.rpm \
      "$OUT_DIR"/SHA256SUMS

export VERSION RELEASE MAINTAINER HOMEPAGE

for target in $TARGETS; do
    case "$target" in
        proxy-selector)
            nfpm_cfg="packaging/nfpm.yaml"
            pkg_path="./cmd/proxy-selector"
            build_tags=(-tags with_utls)
            ;;
        probe-server)
            nfpm_cfg="packaging/nfpm-probe-server.yaml"
            pkg_path="./cmd/probe-server"
            build_tags=()
            ;;
        *)
            echo "Unknown target: ${target} (expected proxy-selector or probe-server)" >&2
            exit 1
            ;;
    esac

    for arch in $ARCHES; do
        binary_path="${BUILD_DIR}/${target}-${arch}"
        echo "==> Building ${target} linux/${arch} (version ${VERSION})"
        CGO_ENABLED=0 GOOS=linux GOARCH="$arch" \
            go build -buildvcs=false -trimpath "${build_tags[@]}" \
            -ldflags "-s -w -X main.version=${VERSION}" \
            -o "$binary_path" "$pkg_path"

        export ARCH="$arch"
        export BINARY_PATH="$binary_path"

        echo "==> Packaging ${target} deb for ${arch}"
        nfpm package --config "$nfpm_cfg" --packager deb --target "$OUT_DIR"

        echo "==> Packaging ${target} rpm for ${arch}"
        nfpm package --config "$nfpm_cfg" --packager rpm --target "$OUT_DIR"
    done
done

(
    cd "$OUT_DIR"
    LC_ALL=C sha256sum *.deb *.rpm > SHA256SUMS
)

echo "==> Packaged artifacts in ${OUT_DIR}:"
ls -lh "$OUT_DIR"
