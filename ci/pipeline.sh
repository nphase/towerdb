#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Collect the isolated Linux trials before publishing a loopback test port.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/pipeline.XXXXXXXX)
echo "Recording in $out"
mkdir "$out/linux" "$out/summary"
cd "$out/linux"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd latency towerctl towerd_seastar
python3 -B /src/tests/request_pipeline.py ./latency
python3 -B /src/ci/pipeline_trial.py "$out/guest"
TMPDIR=/dev/shm python3 -B /src/ci/pipeline_restart.py > "$out/summary/restarts.jsonl"
python3 -B /src/ci/pipeline_report.py --collect "$out/guest" > "$out/summary/linux.jsonl"
