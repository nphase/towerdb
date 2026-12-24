#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Temporary loopback SPDK target only. No device or host network mounts.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/rx.XXXXXXXX)
echo "Recording in $out"
cd "$out"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd_rx latency_arrivals towerd latency towerctl rx_socket_tests
ctest -R '^rx_socket$' --output-on-failure
python3 -B /src/ci/rx_trial.py "$out/trials"
python3 -B /src/ci/rx_report.py --collect "$out/trials" > results.jsonl
python3 -B /src/ci/rx_report.py --results results.jsonl
