#!/usr/bin/env bash
set -euo pipefail

RAW_VERSION="${1:-${VERSION:-}}"
if [[ -z "$RAW_VERSION" ]]; then
    echo "Error: version argument is required" >&2
    exit 1
fi
VERSION="${RAW_VERSION#v}"

DISTRO="${DISTRO:?DISTRO must be set}"
ARCH="${ARCH:-${ARCHES:?ARCH or ARCHES must be set}}"
PACKAGER="${PACKAGER:-${PACKAGERS:?PACKAGER or PACKAGERS must be set}}"
OUT_DIR="${OUT_DIR:-dist}"

case "$ARCH" in
    amd64)
        EXPECT_UNAME="x86_64"
        EXPECT_FILE_ARCH="x86-64"
        EXPECT_RPM_ARCH="x86_64"
        ;;
    arm64)
        EXPECT_UNAME="aarch64"
        EXPECT_FILE_ARCH="ARM aarch64"
        EXPECT_RPM_ARCH="aarch64"
        ;;
    *)
        echo "Error: unsupported ARCH=${ARCH}" >&2
        exit 1
        ;;
esac

GOT_UNAME="$(uname -m)"
if [[ "$GOT_UNAME" != "$EXPECT_UNAME" ]]; then
    echo "Error: container architecture mismatch: uname -m=${GOT_UNAME}, want ${EXPECT_UNAME}" >&2
    exit 1
fi

echo "==> Verifying SHA256SUMS in ${OUT_DIR}"
(cd "$OUT_DIR" && sha256sum -c SHA256SUMS)

apt_update_resilient() {
    if [[ "$DISTRO" == "debian11" ]]; then
        echo "==> Configuring Debian 11 apt sources to archive.debian.org"
        rm -f /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources
        cat >/etc/apt/sources.list <<'EOF'
deb http://archive.debian.org/debian bullseye main
deb http://archive.debian.org/debian-security bullseye-security main
deb http://archive.debian.org/debian bullseye-updates main
EOF
        apt-get -o Acquire::Check-Valid-Until=false update
        return 0
    fi
    apt-get update
}

ensure_file_cmd() {
    if command -v file >/dev/null 2>&1; then
        return 0
    fi
    case "$PACKAGER" in
        deb)
            apt-get install -y --no-install-recommends file
            ;;
        rpm)
            dnf install -y file
            ;;
    esac
}

verify_elf() {
    local bin="$1"
    local info
    info="$(file "$bin")"
    echo "    ${info}"
    grep -q "$EXPECT_FILE_ARCH" <<<"$info"
    grep -q "statically linked" <<<"$info"
}

case "$PACKAGER" in
    deb)
        export DEBIAN_FRONTEND=noninteractive
        apt_update_resilient
        ensure_file_cmd
        ;;
    rpm)
        ensure_file_cmd
        ;;
    *)
        echo "Error: unsupported PACKAGER=${PACKAGER}" >&2
        exit 1
        ;;
esac

verify_dir="$(mktemp -d)"
trap 'rm -rf "$verify_dir"' EXIT

echo "==> Verifying standalone tarball for ${DISTRO}/${ARCH}"
tarball="${OUT_DIR}/proxy-selector_${VERSION}_${DISTRO}_${ARCH}.tar.gz"
test -f "$tarball"
extract_dir="${verify_dir}/tar-proxy-selector"
mkdir -p "$extract_dir"
tar -xzf "$tarball" -C "$extract_dir"
verify_elf "${extract_dir}/proxy-selector"
test "$("${extract_dir}/proxy-selector" -version)" = "$VERSION"
verify_elf "${extract_dir}/proxy-selector-ctl"
test "$("${extract_dir}/proxy-selector-ctl" -version)" = "$VERSION"
test -f "${extract_dir}/examples/speedtest.yaml"
test -f "${extract_dir}/examples/probe_server.yaml"
test -f "${extract_dir}/examples/mixed_vmess.yaml"
test -f "${extract_dir}/examples/tcp_forward.yaml"

verify_installed_proxy_selector() {
    verify_elf /usr/bin/proxy-selector
    test "$(/usr/bin/proxy-selector -version)" = "$VERSION"
    verify_elf /usr/bin/proxy-selector-ctl
    test "$(/usr/bin/proxy-selector-ctl -version)" = "$VERSION"
    id proxy-selector
    test "$(stat -c '%U:%G %a' /usr/bin/proxy-selector)" = "root:root 755"
    test "$(stat -c '%U:%G %a' /usr/bin/proxy-selector-ctl)" = "root:root 755"
    test "$(stat -c '%U:%G %a' /usr/lib/systemd/system/proxy-selector.service)" = "root:root 644"
    test "$(stat -c '%U:%G %a' /etc/proxy-selector)" = "root:proxy-selector 750"
    test "$(stat -c '%U:%G %a' /etc/proxy-selector/config.yaml)" = "root:proxy-selector 640"
    test "$(stat -c '%U:%G %a' /var/lib/proxy-selector)" = "proxy-selector:proxy-selector 750"
    test -f /usr/share/doc/proxy-selector/examples/outputs.yaml
    test -f /usr/share/doc/proxy-selector/examples/speedtest.yaml
    test -f /usr/share/doc/proxy-selector/examples/probe_server.yaml
    test -f /usr/share/doc/proxy-selector/examples/mixed_vmess.yaml
    test -f /usr/share/doc/proxy-selector/examples/tcp_forward.yaml
}

if [[ "$PACKAGER" == "deb" ]]; then
    ps_debs=( "${OUT_DIR}"/proxy-selector_*"${DISTRO}"_"${ARCH}".deb )
    test "${#ps_debs[@]}" -eq 1

    echo "==> Inspecting ${ps_debs[0]}"
    dpkg-deb --info "${ps_debs[0]}"
    dpkg-deb --contents "${ps_debs[0]}"

    echo "==> Installing and smoke testing proxy-selector deb on ${DISTRO}/${ARCH}"
    apt-get install -y --no-install-recommends \
        -o "Dpkg::Options::=--path-include=/usr/share/doc/proxy-selector/*" \
        "${ps_debs[0]}"
    verify_installed_proxy_selector
    echo "# preserved-check" >> /etc/proxy-selector/config.yaml
    apt-get remove -y proxy-selector
    test -f /etc/proxy-selector/config.yaml
else
    ps_rpms=( "${OUT_DIR}"/proxy-selector-*"${DISTRO}"."${EXPECT_RPM_ARCH}".rpm )
    test "${#ps_rpms[@]}" -eq 1

    echo "==> Inspecting ${ps_rpms[0]}"
    rpm -qp --nosignature -i "${ps_rpms[0]}"
    rpm -qp --nosignature -l "${ps_rpms[0]}"
    rpm -qp --nosignature --scripts "${ps_rpms[0]}"
    test "$(rpm -qp --nosignature --qf '%{ARCH}\n' "${ps_rpms[0]}")" = "$EXPECT_RPM_ARCH"

    echo "==> Installing and smoke testing proxy-selector rpm on ${DISTRO}/${ARCH}"
    dnf install -y "${ps_rpms[0]}"
    verify_installed_proxy_selector
    echo "# preserved-check" >> /etc/proxy-selector/config.yaml
    dnf remove -y proxy-selector
    test -f /etc/proxy-selector/config.yaml || test -f /etc/proxy-selector/config.yaml.rpmsave
fi

echo "==> Container verification passed for ${DISTRO}/${ARCH}"
