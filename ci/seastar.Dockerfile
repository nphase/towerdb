# SPDX-License-Identifier: BUSL-1.1
# Build the spdk stage first. Only the optional comparison image needs Seastar.
ARG SPDK_IMAGE=towerdb-spdk
FROM ${SPDK_IMAGE}
RUN apt-get update -qq && apt-get install -y --no-install-recommends \
    libboost-filesystem-dev libboost-program-options-dev libboost-thread-dev libboost-test-dev \
    libc-ares-dev libfmt-dev libgnutls28-dev libhwloc-dev liblz4-dev libpciaccess-dev \
    libprotobuf-dev libsctp-dev libxml2-dev libyaml-cpp-dev protobuf-compiler ragel \
    systemtap-sdt-dev valgrind xfslibs-dev \
    && rm -rf /var/lib/apt/lists/*
RUN git clone --depth 1 --branch seastar-25.05.0 https://github.com/scylladb/seastar.git /opt/seastar \
    && test "$(git -C /opt/seastar rev-parse HEAD)" = 8df8212e53577e1d8477a5c901457cd61d88afc7
RUN cmake -S /opt/seastar -B /opt/seastar/build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_CXX_FLAGS=-DSEASTAR_DEFAULT_ALLOCATOR -DSeastar_DPDK=OFF -DSeastar_IO_URING=OFF \
    -DSeastar_APPS=OFF -DSeastar_DEMOS=OFF -DSeastar_TESTING=OFF -DSeastar_DOCS=OFF
RUN cmake --build /opt/seastar/build --parallel 3 && cmake --install /opt/seastar/build
