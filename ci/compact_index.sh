#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Use only private files in an isolated allocator container.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/compact-index.XXXXXXXX)
echo "Saving compact index measurements under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts index_capacity
./route_counts 99750000000 250000000 4 > "$out/routes.json"
for layout in standard compact; do
    ./index_capacity "$layout" 99750000000 250000000 64 4 > "$out/$layout.json"
done
python3 -B /src/ci/inspect_trial.py > "$out/inspection.jsonl"
python3 -B /src/ci/compact_collision.py "$out/collisions.jsonl"
python3 -B /src/ci/compact_trial.py "$out/live.jsonl"
python3 -B /src/ci/compact_churn.py "$out/minute"
python3 -B /src/ci/compact_report.py "$out"
