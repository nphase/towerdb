#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Run inside the allocator image without networking or physical devices.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/descriptor-fua.XXXXXXXX)
echo "Saving barrier checks and controller traces under $out"
mkdir "$out/stock" "$out/fixture"
options=(-S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release)
cd "$out/stock"
cmake "${options[@]}"
cmake --build . -j3 --target towerd towerd_seastar
python3 -B /src/ci/fua_transport.py "$out/transport.json"

cd "$out/fixture"
cmake "${options[@]}" -DCMAKE_CXX_FLAGS=-DTOWER_FUA_LOOPBACK
cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts
python3 -B /src/ci/build_flush_target.py .
python3 -B /src/ci/fua_faults.py "$out/faults.jsonl"
python3 -B /src/ci/fua_pause.py "$out/pauses.jsonl"
python3 -B /src/ci/fua_sampling.py "$out/samples.jsonl"
python3 -B /src/ci/fua_trial.py "$out/pilot" --pilot
python3 -B /src/ci/fua_report.py "$out" --pilot --replay
status=0
python3 -B /src/ci/fua_trial.py "$out/pair" --pair || status=$?
python3 -B /src/ci/fua_report.py "$out" --pair --replay
python3 -B /src/ci/fua_trial.py "$out/minute" || status=$?
python3 -B /src/ci/fua_report.py "$out" --replay
exit "$status"
