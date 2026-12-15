#!/usr/bin/env bash
set -euo pipefail

if ! command -v go >/dev/null 2>&1; then
    echo "Error: go is required but not found in PATH." >&2
    exit 1
fi

# Strip non-interactive early-return guard in ~/.bashrc on Linux so PATH exports
# apply in non-interactive shells that source ~/.bashrc (e.g. via BASH_ENV).
if [[ "$(uname -s)" == "Linux" && -f "${HOME}/.bashrc" ]]; then
    sed -i '/case \$- in/,/esac/d' "${HOME}/.bashrc" 2>/dev/null || true
fi

# Download the Go toolchain declared in go.mod (via GOTOOLCHAIN=auto) and
# populate the module cache.
go mod download

GO_BIN_DIR="$(go env GOBIN)"
if [[ -z "${GO_BIN_DIR}" ]]; then
    GO_BIN_DIR="$(go env GOPATH | cut -d: -f1)/bin"
fi
mkdir -p "${GO_BIN_DIR}"

case ":${PATH}:" in
    *":${GO_BIN_DIR}:"*) ;;
    *)
        export PATH="${GO_BIN_DIR}:${PATH}"
        ;;
esac

if [[ "$(uname -s)" == "Linux" && -f "${HOME}/.bashrc" ]]; then
    path_export="export PATH=\"${GO_BIN_DIR}:\$PATH\""
    grep -qxF "${path_export}" "${HOME}/.bashrc" || echo "${path_export}" >> "${HOME}/.bashrc"
fi

# Install nFPM v2.49.0 (matching packaging/package.sh and .github/workflows/release.yml)
# for local .deb and .rpm packaging.
NFPM_VERSION="2.49.0"
if ! command -v nfpm >/dev/null 2>&1; then
    os="$(uname -s)"
    arch="$(uname -m)"
    nfpm_arch=""
    nfpm_sha256=""

    if [[ "${os}" == "Linux" ]]; then
        case "${arch}" in
            x86_64|amd64)
                nfpm_arch="x86_64"
                nfpm_sha256="2afaa5ffb5e3493402e31e7c67a5a1fb42133e3f66fc315ca0051934125561c7"
                ;;
            aarch64|arm64)
                nfpm_arch="arm64"
                nfpm_sha256="d4eee71839e92c68cbd3b101640bad32d2856fc551acae0635be9118e48c9d9c"
                ;;
        esac
    fi

    if [[ -n "${nfpm_arch}" ]] && command -v curl >/dev/null 2>&1 && command -v sha256sum >/dev/null 2>&1; then
        tmp_dir="$(mktemp -d)"
        trap 'rm -rf "${tmp_dir}"' EXIT
        tarball="${tmp_dir}/nfpm.tar.gz"
        curl -fsSL -o "${tarball}" \
            "https://github.com/goreleaser/nfpm/releases/download/v${NFPM_VERSION}/nfpm_${NFPM_VERSION}_Linux_${nfpm_arch}.tar.gz"
        echo "${nfpm_sha256}  ${tarball}" | sha256sum -c -
        tar -xzf "${tarball}" -C "${GO_BIN_DIR}" nfpm
        chmod 0755 "${GO_BIN_DIR}/nfpm"
        rm -rf "${tmp_dir}"
        trap - EXIT
    else
        CGO_ENABLED=0 go install "github.com/goreleaser/nfpm/v2/cmd/nfpm@v${NFPM_VERSION}"
    fi
fi
