#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Private controllers only. Do not mount any storage devices.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/headroom.XXXXXXXX)
echo "Saving results under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts engine_tests reactor_tests crash_tests
ctest -R '^(reactor|crash|engine)$' --output-on-failure
export TMPDIR=/dev/shm
python3 -B /src/ci/headroom_trial.py "$out/results"
python3 -B /src/ci/headroom_runtime.py > "$out/results/runtime.jsonl"
python3 -B /src/ci/headroom_wave.py > "$out/results/wave.jsonl"
python3 -B /src/ci/headroom_report.py "$out/results"
