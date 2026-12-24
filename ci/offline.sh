#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Use disposable controllers only. No physical NVMe access.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/offline.XXXXXXXX)
echo "Saving under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts offline_schedule engine_tests replacement_tests
ctest -R '^(engine|replacement|offline_fixture|offline_schedule|offline_stride)$' --output-on-failure
python3 -B /src/ci/offline_trial.py "$out/results"
python3 -B /src/ci/offline_runtime.py "$out/results"
mkdir "$out/results/repeat"
python3 -B /src/ci/offline_runtime.py "$out/results/repeat"
python3 -B /src/ci/join_boundary.py > "$out/results/boundary.jsonl"
./offline_schedule 100000000000 1000000000000 8 > "$out/results/schedule.json"
python3 -B /src/ci/offline_report.py "$out/results"
