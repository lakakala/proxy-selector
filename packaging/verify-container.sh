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

echo "==> Verifying standalone tarballs for ${DISTRO}/${ARCH}"
for pkg in proxy-selector probe-server; do
    tarball="${OUT_DIR}/${pkg}_${VERSION}_${DISTRO}_${ARCH}.tar.gz"
    test -f "$tarball"
    extract_dir="${verify_dir}/tar-${pkg}"
    mkdir -p "$extract_dir"
    tar -xzf "$tarball" -C "$extract_dir"
    verify_elf "${extract_dir}/${pkg}"
    test "$("${extract_dir}/${pkg}" -version)" = "$VERSION"
done
test -f "${verify_dir}/tar-proxy-selector/examples/speedtest.yaml"
test -f "${verify_dir}/tar-proxy-selector/examples/mixed_vmess.yaml"
test -f "${verify_dir}/tar-probe-server/examples/probe-server.yaml"

verify_installed_proxy_selector() {
    verify_elf /usr/bin/proxy-selector
    test "$(/usr/bin/proxy-selector -version)" = "$VERSION"
    id proxy-selector
    test "$(stat -c '%U:%G %a' /usr/bin/proxy-selector)" = "root:root 755"
    test "$(stat -c '%U:%G %a' /usr/lib/systemd/system/proxy-selector.service)" = "root:root 644"
    test "$(stat -c '%U:%G %a' /etc/proxy-selector)" = "root:proxy-selector 750"
    test "$(stat -c '%U:%G %a' /etc/proxy-selector/config.yaml)" = "root:proxy-selector 640"
    test "$(stat -c '%U:%G %a' /var/lib/proxy-selector)" = "proxy-selector:proxy-selector 750"
    test -f /usr/share/doc/proxy-selector/examples/outputs.yaml
    test -f /usr/share/doc/proxy-selector/examples/speedtest.yaml
    test -f /usr/share/doc/proxy-selector/examples/mixed_vmess.yaml
}

verify_installed_probe_server() {
    verify_elf /usr/bin/probe-server
    test "$(/usr/bin/probe-server -version)" = "$VERSION"
    id probe-server
    test "$(stat -c '%U:%G %a' /usr/bin/probe-server)" = "root:root 755"
    test "$(stat -c '%U:%G %a' /usr/lib/systemd/system/probe-server.service)" = "root:root 644"
    test "$(stat -c '%U:%G %a' /etc/probe-server)" = "root:probe-server 750"
    test "$(stat -c '%U:%G %a' /etc/probe-server/config.yaml)" = "root:probe-server 640"
    test -f /usr/share/doc/probe-server/examples/probe-server.yaml
    if /usr/bin/probe-server -listen 127.0.0.1:0 >/dev/null 2>&1; then
        echo "Error: probe-server unexpectedly succeeded without a token" >&2
        exit 1
    fi
}

if [[ "$PACKAGER" == "deb" ]]; then
    ps_debs=( "${OUT_DIR}"/proxy-selector_*"${DISTRO}"_"${ARCH}".deb )
    probe_debs=( "${OUT_DIR}"/probe-server_*"${DISTRO}"_"${ARCH}".deb )
    test "${#ps_debs[@]}" -eq 1
    test "${#probe_debs[@]}" -eq 1

    for deb in "${ps_debs[0]}" "${probe_debs[0]}"; do
        echo "==> Inspecting ${deb}"
        dpkg-deb --info "$deb"
        dpkg-deb --contents "$deb"
    done

    echo "==> Installing and smoke testing proxy-selector deb on ${DISTRO}/${ARCH}"
    apt-get install -y --no-install-recommends \
        -o "Dpkg::Options::=--path-include=/usr/share/doc/proxy-selector/*" \
        "${ps_debs[0]}"
    verify_installed_proxy_selector
    echo "# preserved-check" >> /etc/proxy-selector/config.yaml
    apt-get remove -y proxy-selector
    test -f /etc/proxy-selector/config.yaml

    echo "==> Installing and smoke testing probe-server deb on ${DISTRO}/${ARCH}"
    apt-get install -y --no-install-recommends \
        -o "Dpkg::Options::=--path-include=/usr/share/doc/probe-server/*" \
        "${probe_debs[0]}"
    verify_installed_probe_server
    echo "# preserved-check" >> /etc/probe-server/config.yaml
    apt-get remove -y probe-server
    test -f /etc/probe-server/config.yaml
else
    ps_rpms=( "${OUT_DIR}"/proxy-selector-*"${DISTRO}"."${EXPECT_RPM_ARCH}".rpm )
    probe_rpms=( "${OUT_DIR}"/probe-server-*"${DISTRO}"."${EXPECT_RPM_ARCH}".rpm )
    test "${#ps_rpms[@]}" -eq 1
    test "${#probe_rpms[@]}" -eq 1

    for rpm_pkg in "${ps_rpms[0]}" "${probe_rpms[0]}"; do
        echo "==> Inspecting ${rpm_pkg}"
        rpm -qp --nosignature -i "$rpm_pkg"
        rpm -qp --nosignature -l "$rpm_pkg"
        rpm -qp --nosignature --scripts "$rpm_pkg"
        test "$(rpm -qp --nosignature --qf '%{ARCH}\n' "$rpm_pkg")" = "$EXPECT_RPM_ARCH"
    done

    echo "==> Installing and smoke testing proxy-selector rpm on ${DISTRO}/${ARCH}"
    dnf install -y "${ps_rpms[0]}"
    verify_installed_proxy_selector
    echo "# preserved-check" >> /etc/proxy-selector/config.yaml
    dnf remove -y proxy-selector
    test -f /etc/proxy-selector/config.yaml || test -f /etc/proxy-selector/config.yaml.rpmsave

    echo "==> Installing and smoke testing probe-server rpm on ${DISTRO}/${ARCH}"
    dnf install -y "${probe_rpms[0]}"
    verify_installed_probe_server
    echo "# preserved-check" >> /etc/probe-server/config.yaml
    dnf remove -y probe-server
    test -f /etc/probe-server/config.yaml || test -f /etc/probe-server/config.yaml.rpmsave
fi

echo "==> Container verification passed for ${DISTRO}/${ARCH}"
