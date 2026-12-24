#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Build and run on file-backed NVMe/TCP targets inside an isolated Linux guest.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/poll.XXXXXXXX)
echo "Saving under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerctl latency route_counts churn_tests
ctest -R '^churn$' --output-on-failure
export TMPDIR=/dev/shm
python3 -B /src/ci/poll_trial.py "$out/results"
python3 -B /src/ci/poll_report.py "$out/results"
