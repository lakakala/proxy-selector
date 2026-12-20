#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 3 ]]; then
    echo "Usage: $0 <image> <expected_version> <expected_arch>" >&2
    echo "  <expected_arch>: amd64 (or x86_64) | arm64 (or aarch64)" >&2
    exit 1
fi

IMAGE="$1"
VERSION="${2#v}"
RAW_ARCH="$3"

case "$RAW_ARCH" in
    amd64|x86_64)
        ARCH="amd64"
        EXPECT_UNAME="x86_64"
        ;;
    arm64|aarch64)
        ARCH="arm64"
        EXPECT_UNAME="aarch64"
        ;;
    *)
        echo "Error: unsupported expected_arch '${RAW_ARCH}' (expected amd64 or arm64)" >&2
        exit 1
        ;;
esac

PLATFORM="linux/${ARCH}"

echo "==> Inspecting image metadata for ${IMAGE} (${PLATFORM})"
IMG_OS="$(docker image inspect --format '{{.Os}}' "$IMAGE")"
IMG_ARCH="$(docker image inspect --format '{{.Architecture}}' "$IMAGE")"
IMG_USER="$(docker image inspect --format '{{.Config.User}}' "$IMAGE")"
IMG_WORKDIR="$(docker image inspect --format '{{.Config.WorkingDir}}' "$IMAGE")"

echo "    Os=${IMG_OS} Architecture=${IMG_ARCH} User=${IMG_USER} WorkingDir=${IMG_WORKDIR}"
test "$IMG_OS" = "linux"
test "$IMG_ARCH" = "$ARCH"
test "$IMG_USER" = "10001:10001"
test "$IMG_WORKDIR" = "/var/lib/proxy-selector"

echo "==> Verifying container architecture, user, permissions, CA certs, and tzdata"
GOT_UNAME="$(docker run --rm --platform "$PLATFORM" --entrypoint sh "$IMAGE" -c 'uname -m')"
echo "    uname -m=${GOT_UNAME}"
test "$GOT_UNAME" = "$EXPECT_UNAME"

docker run --rm --platform "$PLATFORM" --entrypoint sh "$IMAGE" -eu -c '
    test "$(id -u)" = "10001"
    test "$(id -g)" = "10001"
    test "$(id -un)" = "proxy-selector"
    test "$(id -gn)" = "proxy-selector"
    test -x /usr/bin/proxy-selector
    test -x /usr/bin/proxy-selector-ctl
    test -r /etc/proxy-selector/config.yaml
    test ! -w /etc/proxy-selector/config.yaml
    test -w /var/lib/proxy-selector
    test -s /etc/ssl/certs/ca-certificates.crt
    test -f /usr/share/zoneinfo/Asia/Shanghai
    test -f /usr/share/doc/proxy-selector/examples/outputs.yaml
    test -f /usr/share/doc/proxy-selector/examples/probe_server.yaml
    test -f /usr/share/doc/proxy-selector/examples/speedtest.yaml
    test -f /usr/share/doc/proxy-selector/examples/mixed_vmess.yaml
    test -f /usr/share/doc/proxy-selector/examples/tcp_forward.yaml
'

echo "==> Verifying binary versions"
GOT_SERVER_VER="$(docker run --rm --platform "$PLATFORM" "$IMAGE" -version)"
GOT_CTL_VER="$(docker run --rm --platform "$PLATFORM" --entrypoint proxy-selector-ctl "$IMAGE" -version)"
echo "    proxy-selector=${GOT_SERVER_VER}, proxy-selector-ctl=${GOT_CTL_VER}"
test "$GOT_SERVER_VER" = "$VERSION"
test "$GOT_CTL_VER" = "$VERSION"

echo "==> Running end-to-end daemon startup and proxy-selector-ctl smoke test"
CID=""
cleanup() {
    if [[ -n "$CID" ]]; then
        docker rm -f "$CID" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

CID="$(docker run -d --platform "$PLATFORM" "$IMAGE")"

STATUS_JSON=""
for _ in $(seq 1 30); do
    if STATUS_JSON="$(docker exec "$CID" proxy-selector-ctl status --json 2>/dev/null)"; then
        break
    fi
    if [[ "$(docker inspect --format '{{.State.Running}}' "$CID")" != "true" ]]; then
        echo "Error: container exited unexpectedly during startup:" >&2
        docker logs "$CID" >&2 || true
        exit 1
    fi
    sleep 0.5
done

if [[ -z "$STATUS_JSON" ]]; then
    echo "Error: timed out waiting for proxy-selector-ctl status:" >&2
    docker logs "$CID" >&2 || true
    exit 1
fi

echo "$STATUS_JSON"

if command -v python3 >/dev/null 2>&1; then
    STATUS_JSON="$STATUS_JSON" EXPECT_VERSION="$VERSION" python3 - <<'PY'
import json, os, sys

data = json.loads(os.environ["STATUS_JSON"])
want_ver = os.environ["EXPECT_VERSION"]

assert data.get("version") == want_ver, f"version={data.get('version')!r}, want {want_ver!r}"
assert data.get("pid") == 1, f"pid={data.get('pid')!r}, want 1"
assert data.get("config_path") == "/etc/proxy-selector/config.yaml", f"config_path={data.get('config_path')!r}"
assert data.get("control_socket") == "/var/lib/proxy-selector/control.sock", f"control_socket={data.get('control_socket')!r}"

inputs = {(i.get("type"), i.get("address")) for i in data.get("inputs", [])}
assert any(t == "socks5" and a in ("0.0.0.0:1080", "[::]:1080") for t, a in inputs), f"missing socks5 input in {inputs}"
assert any(t == "http" and a in ("0.0.0.0:8080", "[::]:8080") for t, a in inputs), f"missing http input in {inputs}"

outputs = {(o.get("key"), o.get("type")) for o in data.get("outputs", [])}
assert ("direct", "direct") in outputs, f"missing direct output in {outputs}"
print("    JSON status assertions passed.")
PY
else
    grep -q "\"version\": \"${VERSION}\"" <<<"$STATUS_JSON"
    grep -q '"pid": 1' <<<"$STATUS_JSON"
    grep -q '"control_socket": "/var/lib/proxy-selector/control.sock"' <<<"$STATUS_JSON"
    grep -Eq '"(0\.0\.0\.0|\[::\]):1080"' <<<"$STATUS_JSON"
    grep -Eq '"(0\.0\.0\.0|\[::\]):8080"' <<<"$STATUS_JSON"
    grep -q '"direct"' <<<"$STATUS_JSON"
fi

docker exec "$CID" proxy-selector-ctl outputs >/dev/null
docker exec "$CID" proxy-selector-ctl conns >/dev/null

echo "==> Verifying graceful SIGTERM shutdown"
docker stop -t 10 "$CID" >/dev/null
EXIT_CODE="$(docker inspect --format '{{.State.ExitCode}}' "$CID")"
echo "    ExitCode=${EXIT_CODE}"
if [[ "$EXIT_CODE" != "0" ]]; then
    echo "Error: expected graceful exit code 0, got ${EXIT_CODE}" >&2
    docker logs "$CID" >&2 || true
    exit 1
fi

echo "==> Container image verification passed for ${IMAGE} (${PLATFORM}, version ${VERSION})"
