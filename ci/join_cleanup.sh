#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Private controllers only. Do not mount any storage devices.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/join-cleanup.XXXXXXXX)
echo "Saving results under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts reactor_tests crash_tests
ctest -R '^(reactor|crash)$' --output-on-failure
python3 -B /src/ci/join_boundary.py > "$out/boundary.jsonl"
python3 -B /src/ci/join_burst.py > "$out/burst.jsonl"
python3 -B /src/ci/join_cleanup.py "$out/minute"
python3 -B /src/ci/join_cleanup.py "$out/reverse" --reverse
python3 -B /src/ci/join_cleanup.py "$out/idle" --settle
python3 -B /src/ci/join_report.py "$out"
