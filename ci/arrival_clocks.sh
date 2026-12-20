#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Only inside a network-isolated, single-use SPDK image without device mounts.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
[[ $# == 0 || ( $# == 1 && $1 == --pilot ) ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
out=$(mktemp -d /out/arrivals.XXXXXXXX)
echo "Recording in $out"
cd "$out"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd_arrivals latency_arrivals towerd latency towerctl
python3 -B /src/ci/arrival_trial.py "$out/trials" "$@"
python3 -B /src/ci/arrival_clocks.py --collect "$out/trials" "$@" > results.jsonl
python3 -B /src/ci/arrival_clocks.py --results results.jsonl "$@"
