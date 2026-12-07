#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RAW_VERSION="${1:-${VERSION:-}}"
if [[ -z "$RAW_VERSION" ]]; then
    RAW_VERSION="$(git describe --tags --exact-match 2>/dev/null || echo "0.0.0-dev")"
fi
VERSION="${RAW_VERSION#v}"

BASE_RELEASE="${RELEASE:-1}"
DISTRO="${DISTRO:-}"
MAINTAINER="${MAINTAINER:-proxy-selector maintainers}"
HOMEPAGE="${HOMEPAGE:-}"
OUT_DIR="${OUT_DIR:-dist}"
ARCHES="${ARCHES:-amd64 arm64}"
TARGETS="${TARGETS:-proxy-selector probe-server}"
PACKAGERS="${PACKAGERS-deb rpm}"
BUILD_TARBALLS="${BUILD_TARBALLS:-1}"

if [[ -n "$PACKAGERS" ]] && ! command -v nfpm >/dev/null 2>&1; then
    echo "nfpm is required for PACKAGERS='${PACKAGERS}' but not found in PATH." >&2
    echo "Install it with: CGO_ENABLED=0 go install github.com/goreleaser/nfpm/v2/cmd/nfpm@v2.49.0" >&2
    exit 1
fi

BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

mkdir -p "$OUT_DIR"
rm -f "$OUT_DIR"/proxy-selector*.deb "$OUT_DIR"/proxy-selector*.rpm "$OUT_DIR"/proxy-selector*.tar.gz \
      "$OUT_DIR"/probe-server*.deb "$OUT_DIR"/probe-server*.rpm "$OUT_DIR"/probe-server*.tar.gz \
      "$OUT_DIR"/SHA256SUMS

export VERSION MAINTAINER HOMEPAGE

for target in $TARGETS; do
    case "$target" in
        proxy-selector)
            nfpm_cfg="packaging/nfpm.yaml"
            build_script="./build-proxy-selector.sh"
            ;;
        probe-server)
            nfpm_cfg="packaging/nfpm-probe-server.yaml"
            build_script="./build-probe-server.sh"
            ;;
        *)
            echo "Unknown target: ${target} (expected proxy-selector or probe-server)" >&2
            exit 1
            ;;
    esac

    for arch in $ARCHES; do
        binary_path="${BUILD_DIR}/${target}-${arch}"
        echo "==> Building ${target} linux/${arch} (version ${VERSION}${DISTRO:+, distro ${DISTRO}})"
        CGO_ENABLED=0 "$build_script" --os linux --arch "$arch" -v "$VERSION" -o "$binary_path"

        export ARCH="$arch"
        export BINARY_PATH="$binary_path"

        for packager in $PACKAGERS; do
            case "$packager" in
                deb)
                    if [[ -n "$DISTRO" ]]; then
                        export RELEASE="${BASE_RELEASE}~${DISTRO}"
                    else
                        export RELEASE="${BASE_RELEASE}"
                    fi
                    ;;
                rpm)
                    if [[ -n "$DISTRO" ]]; then
                        export RELEASE="${BASE_RELEASE}.${DISTRO}"
                    else
                        export RELEASE="${BASE_RELEASE}"
                    fi
                    ;;
                *)
                    echo "Unknown packager: ${packager} (expected deb or rpm)" >&2
                    exit 1
                    ;;
            esac

            echo "==> Packaging ${target} ${packager} for ${arch} (release ${RELEASE})"
            nfpm package --config "$nfpm_cfg" --packager "$packager" --target "$OUT_DIR"
        done

        if [[ "$BUILD_TARBALLS" -eq 1 ]]; then
            stage_dir="${BUILD_DIR}/tar-${target}-${arch}"
            mkdir -p "${stage_dir}/examples"
            cp "$binary_path" "${stage_dir}/${target}"
            chmod 0755 "${stage_dir}/${target}"
            if [[ "$target" == "proxy-selector" ]]; then
                cp README.md "${stage_dir}/README.md"
                cp examples/*.yaml "${stage_dir}/examples/"
            else
                cp examples/probe-server.yaml "${stage_dir}/examples/probe-server.yaml"
            fi

            if [[ -n "$DISTRO" ]]; then
                tarball_name="${target}_${VERSION}_${DISTRO}_${arch}.tar.gz"
            else
                tarball_name="${target}_${VERSION}_linux_${arch}.tar.gz"
            fi
            echo "==> Archiving ${tarball_name}"
            tar -C "$stage_dir" -czf "${OUT_DIR}/${tarball_name}" .
        fi
    done
done

(
    cd "$OUT_DIR"
    shopt -s nullglob
    files=( *.deb *.rpm *.tar.gz )
    if [[ "${#files[@]}" -eq 0 ]]; then
        echo "Error: no artifacts produced in ${OUT_DIR}" >&2
        exit 1
    fi
    LC_ALL=C sha256sum "${files[@]}" > SHA256SUMS
)

echo "==> Packaged artifacts in ${OUT_DIR}:"
ls -lh "$OUT_DIR"
