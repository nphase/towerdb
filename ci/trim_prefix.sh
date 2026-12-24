#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# All target data lives in temporary files on this guest.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/trim.XXXXXXXX)
echo "Results under $out"
mkdir -p /out/build
cd /out/build
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts
export TMPDIR=/dev/shm
if [[ ${1:-all} == pressure ]]; then
    python3 -B /src/ci/batch_pressure.py > "$out/pressure.jsonl"
    exit
fi
if [[ ${1:-all} != minute ]]; then
    python3 -B /src/ci/trim_runtime.py > "$out/runtime.jsonl"
fi
if [[ ${1:-all} != runtime ]]; then
    python3 -B /src/ci/headroom_trial.py "$out/minute" --trim-prefix
fi
