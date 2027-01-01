#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Build and install hardened cowsql/raft (v0.22.1+) from source on Ubuntu/Debian Linux.
# Replaces Ubuntu 24.04's packaged libraft 0.22.0 which segfaults inside raft_uv when
# a peer port is blackholed (e.g. iptables DROP).
set -euo pipefail

RAFT_VERSION="${RAFT_VERSION:-v0.22.1}"
RAFT_MIN_VERSION="${RAFT_MIN_VERSION:-0.22.1}"
RAFT_REPO="${RAFT_REPO:-https://github.com/cowsql/raft.git}"
RAFT_TARBALL_URL="${RAFT_TARBALL_URL:-https://github.com/cowsql/raft/archive/refs/tags/${RAFT_VERSION}.tar.gz}"
RAFT_PREFIX="${RAFT_PREFIX:-/usr/local}"
RAFT_FORCE_REBUILD="${RAFT_FORCE_REBUILD:-0}"

export PKG_CONFIG_PATH="${RAFT_PREFIX}/lib/pkgconfig:${PKG_CONFIG_PATH:-}"

if [[ "${RAFT_FORCE_REBUILD}" != "1" ]] \
   && command -v pkg-config >/dev/null 2>&1 \
   && pkg-config --exists raft \
   && pkg-config --atleast-version="${RAFT_MIN_VERSION}" raft; then
    echo "cowsql/raft $(pkg-config --modversion raft) already installed (>= ${RAFT_MIN_VERSION}); skipping build."
    exit 0
fi

SUDO=""
if [[ "$(id -u)" -ne 0 ]]; then
    if command -v sudo >/dev/null 2>&1; then
        SUDO="sudo"
    else
        echo "ERROR: root privileges or sudo required to install into ${RAFT_PREFIX}" >&2
        exit 1
    fi
fi

# Install build prerequisites on Ubuntu/Debian if any required tool is missing.
missing_tools=0
for tool in autoreconf libtoolize pkg-config make gcc; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        missing_tools=1
        break
    fi
done
if ! command -v git >/dev/null 2>&1 && ! command -v curl >/dev/null 2>&1; then
    missing_tools=1
fi

if [[ "${missing_tools}" -eq 1 ]] && command -v apt-get >/dev/null 2>&1; then
    ${SUDO} apt-get update
    ${SUDO} apt-get install -y --no-install-recommends \
        autoconf \
        automake \
        libtool \
        pkg-config \
        build-essential \
        git \
        curl \
        ca-certificates \
        libuv1-dev
fi

WORKDIR="$(mktemp -d)"
trap 'rm -rf "${WORKDIR}"' EXIT

SRC_DIR="${WORKDIR}/raft"
fetched=0

if command -v git >/dev/null 2>&1; then
    echo "Cloning cowsql/raft ${RAFT_VERSION} from ${RAFT_REPO}..."
    if git clone --depth 1 --branch "${RAFT_VERSION}" "${RAFT_REPO}" "${SRC_DIR}"; then
        fetched=1
    else
        echo "WARN: git clone failed; falling back to release tarball..." >&2
        rm -rf "${SRC_DIR}"
    fi
fi

if [[ "${fetched}" -eq 0 ]]; then
    if ! command -v curl >/dev/null 2>&1; then
        echo "ERROR: neither git clone succeeded nor curl is available to fetch ${RAFT_TARBALL_URL}" >&2
        exit 1
    fi
    echo "Downloading cowsql/raft ${RAFT_VERSION} tarball from ${RAFT_TARBALL_URL}..."
    mkdir -p "${SRC_DIR}"
    curl -fsSL "${RAFT_TARBALL_URL}" | tar -xz --strip-components=1 -C "${SRC_DIR}"
fi

cd "${SRC_DIR}"
autoreconf -i
./configure --prefix="${RAFT_PREFIX}" --enable-uv --without-lz4
make -j"$(nproc 2>/dev/null || echo 2)"
${SUDO} make install

if command -v ldconfig >/dev/null 2>&1; then
    if [[ -d /etc/ld.so.conf.d ]]; then
        echo "${RAFT_PREFIX}/lib" | ${SUDO} tee /etc/ld.so.conf.d/towerdb-raft.conf >/dev/null
    fi
    ${SUDO} ldconfig
fi

# Verify installation via pkg-config.
if ! pkg-config --exists raft; then
    echo "ERROR: pkg-config cannot find 'raft' after installation (PKG_CONFIG_PATH=${PKG_CONFIG_PATH})" >&2
    exit 1
fi

INSTALLED_VERSION="$(pkg-config --modversion raft)"
if ! pkg-config --atleast-version="${RAFT_MIN_VERSION}" raft; then
    echo "ERROR: installed raft version ${INSTALLED_VERSION} is older than required ${RAFT_MIN_VERSION}" >&2
    exit 1
fi

echo "Successfully installed cowsql/raft ${INSTALLED_VERSION} into ${RAFT_PREFIX}"
echo "  cflags: $(pkg-config --cflags raft)"
echo "  libs:   $(pkg-config --libs raft)"
