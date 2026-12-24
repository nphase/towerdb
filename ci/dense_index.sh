#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Temporary AIO files only. Run without networking or physical devices.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/dense-index.XXXXXXXX)
echo "Saving placement, probe and cold-read measurements under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts index_capacity index_profile
ctest -R '^index_profile' --output-on-failure
./index_profile 0 100000000000 64 36 1562609288 8 > "$out/profile.json"
./index_capacity dense 99750000000 250000000 64 4 6250437158 > "$out/dense.json"
./index_capacity compact 99750000000 250000000 64 4 > "$out/compact.json"
python3 -B /src/ci/inspect_trial.py > "$out/inspection.jsonl"
python3 -B /src/ci/dense_span.py > "$out/spans.jsonl"
python3 -B /src/ci/dense_trial.py "$out/trials"
cp "$out/trials/live.jsonl" "$out/trials/collisions.jsonl" "$out/"
python3 -B /src/ci/compact_churn.py "$out/minute" --dense
python3 -B /src/ci/dense_report.py "$out"
