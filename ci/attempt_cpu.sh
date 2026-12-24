#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
# Build and run on file-backed NVMe/TCP targets inside the isolated Linux fixture.
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/attempts.XXXXXXXX)
echo "Saving under $out"
mkdir "$out/build"
cd "$out/build"
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerctl latency route_counts churn_tests
ctest -R '^(churn|capture_replay)$' --output-on-failure
(
  cd /opt/spdk/app/nvmf_tgt
  cp /src/ci/target_watch.c .
  make APP=tower_target C_SRCS=target_watch.c -j2
  cp tower_target "$out/build/"
)
export TMPDIR=/dev/shm
for order in GTTGTGGT TGGTGTTG; do
  python3 -B /src/ci/live_hosts.py loopback "$out/$order" --order "$order" --even-pairs \
    --window 1 16 --capture-attempts --capture-target
  python3 -B /src/ci/attempt_report.py "$out/$order" "$order"
done
