#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Invoke only in the offline SPDK allocator build image with fresh /out.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_PACKED_TRANSPORT=ON -DCMAKE_BUILD_TYPE=Release
cmake --build /out/build -j3 --target towerd latency towerd_packed latency_packed packed_pages
cd /opt/spdk/app/nvmf_tgt
cp /src/ci/read_target.c packed_target.c
cp /src/ci/packed_socket.c /src/ci/packed_stream.h /src/ci/packed_epoll.h /src/ci/packed_work.h .
CFLAGS="-DTOWER_PACKED_CLOCK -DTOWER_PDU_RECEIVE" \
    LDFLAGS="-Wl,--wrap=spdk_nvmf_request_exec,--wrap=spdk_nvmf_request_complete,--wrap=readv,--wrap=writev,--wrap=sendmsg,--wrap=epoll_wait,--wrap=epoll_ctl,--wrap=io_submit,--wrap=fsync" \
    make -j2 APP=tower_reads C_SRCS="packed_target.c packed_socket.c"
cp tower_reads /out/build/
