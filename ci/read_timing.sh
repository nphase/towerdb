#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Only inside the single-use SPDK image. Do not mount host device nodes.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
[[ $# == 0 || ( $# == 1 && $1 == --pilot ) ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
out=$(mktemp -d /out/reads.XXXXXXXX)
echo "Recording in $out"
(
    cd /opt/spdk/app/nvmf_tgt
    cp /src/ci/read_target.c .
    LDFLAGS="-Wl,--wrap=spdk_nvmf_request_exec,--wrap=spdk_nvmf_request_complete" \
        make -j2 APP=tower_reads C_SRCS=read_target.c
    cp tower_reads "$out/"
)
cd "$out"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd_endpoints latency_steps towerd latency towerctl
run_schedule() {
    local series=$1
    shift
    python3 -B /src/ci/endpoint_trial.py "$out/$series" "$@"
    python3 -B /src/ci/read_timing.py --collect "$out/$series" "$@" > "$series.jsonl"
    python3 -B /src/ci/read_timing.py --results "$series.jsonl" "$@"
}
run_schedule pilot --pilot
if [[ $# == 0 ]]; then
    run_schedule series
    run_schedule paired --paired
fi
