#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Only private files and loopback in the disposable allocator image.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
[[ $# == 0 || ( $# == 1 && $1 == --pilot ) ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/flush-target.XXXXXXXX)
echo "Saving controller recordings under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts progress_tests
./progress_tests
python3 -B /src/ci/build_flush_target.py "$PWD"
python3 -B /src/ci/flush_stats.py "$out/stats.jsonl"
python3 -B /src/ci/flush_faults.py "$out/faults.jsonl"
python3 -B /src/ci/flush_trial.py "$out/pilot" --pilot
python3 -B /src/ci/flush_report.py "$out/pilot" --pilot --replay
if [[ $# == 0 ]]; then
    status=0
    python3 -B /src/ci/flush_trial.py "$out/minute" || status=$?
    python3 -B /src/ci/flush_report.py "$out/minute" --replay
    exit "$status"
fi
