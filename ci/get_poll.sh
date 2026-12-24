#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Isolated loopback SPDK targets only. Never mount a host device.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/get-poll.XXXXXXXX)
echo "Recording in $out"
cd "$out"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd_rx latency_arrivals towerd latency towerctl towerd_seastar reactor_tests
ctest -R '^reactor$' --output-on-failure
python3 -B /src/ci/get_poll_trial.py "$out/trials"
TMPDIR=/dev/shm python3 -B /src/ci/get_poll_runtime.py > runtime.jsonl
python3 -B /src/ci/get_poll_report.py --collect "$out/trials" > runs.jsonl
python3 -B /src/ci/get_poll_report.py --results "$out"
