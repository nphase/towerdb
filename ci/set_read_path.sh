#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Only for the disposable, network-isolated allocator image.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
[[ $# == 0 || ( $# == 1 && $1 == --pilot ) ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
out=$(mktemp -d /out/controller-reads.XXXXXXXX)
echo "Saving four-controller recordings under $out"
mkdir "$out/build"
(
    cd /opt/spdk/app/nvmf_tgt
    cp /src/ci/read_target.c .
    cp read_target.c sync_target.c
    wraps="-Wl,--wrap=spdk_nvmf_request_exec,--wrap=spdk_nvmf_request_complete"
    LDFLAGS="$wraps" make -j2 APP=tower_reads C_SRCS=read_target.c
    CFLAGS="-DTOWER_FSYNC_TRACE" LDFLAGS="$wraps,--wrap=fsync" make -j2 APP=tower_syncs C_SRCS=sync_target.c
    cp tower_reads tower_syncs "$out/build/"
)
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_endpoints towerctl latency route_counts
run_series() {
    local name=$1
    shift
    python3 -B /src/ci/set_read_trial.py "$out/$name" "$@"
    python3 -B /src/ci/set_read_report.py "$out/$name" "$@" --replay > "$out/$name.jsonl"
}
run_series pilot --pilot
if [[ $# == 0 ]]; then
    run_series base
    run_series sync --fsync
    run_series cores --placement
else
    run_series sync-pilot --pilot --fsync
fi
