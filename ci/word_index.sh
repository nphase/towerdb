#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Temporary SPDK AIO images only. No networking or physical devices.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/word.XXXXXXXX)
echo "Saving results under $out"
mkdir -p /out/build
cd /out/build
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl route_counts latency
case "${1:-all}" in
    all|recovery) python3 -B /src/ci/word_trial.py "$out" ;;
    minute) ;;
    *) echo "expected all, recovery or minute" >&2; exit 2 ;;
esac
if [[ "${1:-all}" != recovery ]]; then
    python3 -B /src/ci/compact_churn.py "$out/minute" --word
fi
