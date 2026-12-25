#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Invoke only in the offline SPDK allocator build image with fresh /out.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build /out/build -j3 --target towerd towerd_packed latency_packed packed_pages
cd /opt/spdk/app/nvmf_tgt
cp /src/ci/read_target.c packed_target.c
CFLAGS="-DTOWER_PACKED_CLOCK" \
    LDFLAGS="-Wl,--wrap=spdk_nvmf_request_exec,--wrap=spdk_nvmf_request_complete" \
    make -j2 APP=tower_reads C_SRCS=packed_target.c
cp tower_reads /out/build/
