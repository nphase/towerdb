# SPDX-License-Identifier: BUSL-1.1
FROM ubuntu:24.04 AS linux
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build python3 python3-redis redis-tools redis-server haproxy openssl libssl-dev \
    pkg-config libraft-dev libuv1-dev liburing-dev git ca-certificates clang clang-format \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /tmp/build
FROM linux AS spdk
RUN apt-get update -qq && apt-get install -y --no-install-recommends \
    python3-pyelftools python3-pip meson libnuma-dev libssl-dev libaio-dev libuuid1 uuid-dev \
    libjson-c-dev libkeyutils-dev libfuse3-dev libarchive-dev libelf-dev libiscsi-dev nasm autoconf automake libtool \
    libbsd-dev libcap-dev python3-setuptools python3-yaml python3-tabulate python3-typing-extensions \
    && rm -rf /var/lib/apt/lists/*
RUN git clone --depth 1 -b v25.05 https://github.com/spdk/spdk /opt/spdk && \
    cd /opt/spdk && git submodule update --init --depth 1 dpdk isa-l isa-l-crypto
RUN apt-get update -qq && apt-get install -y --no-install-recommends libncurses-dev
RUN cd /opt/spdk && \
    ./configure --disable-tests --disable-unit-tests --disable-examples --without-vhost --without-virtio \
    --without-crypto --without-ocf && make -j4
ENV PKG_CONFIG_PATH=/opt/spdk/build/lib/pkgconfig:/opt/spdk/dpdk/build/lib/pkgconfig
