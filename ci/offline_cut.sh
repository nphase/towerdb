#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Disposable file-backed namespaces only.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/offline-cut.XXXXXXXX)
echo "Saving under $out"
mkdir "$out/build" "$out/results"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency live_verify route_counts offline_schedule
ctest -R '^(offline_fixture|offline_cut|offline_schedule|offline_stride)$' --output-on-failure
export TMPDIR=/dev/shm
python3 -B /src/ci/live_interruption.py "$out/results" --replacement
python3 -B /src/ci/timeout_trial.py "$out/results/lanes" --owner-lanes
python3 -B /src/ci/timeout_trial.py "$out/results/pause" --late-exit
python3 -B /src/ci/offline_cut_report.py "$out/results"
