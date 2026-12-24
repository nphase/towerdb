#!/usr/bin/env bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
[[ -f /.dockerenv && -d /out && -d /opt/spdk/app/nvmf_tgt ]]
umask 077
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
export PYTHONPATH=/src/ci:/src/tests:/src/tools
out=$(mktemp -d /out/cache.XXXXXXXX)
echo "Results under $out"
mkdir -p /out/build
cd /out/build
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j3 --target towerd towerd_seastar latency read_path_tests
./read_path_tests
export TMPDIR=/dev/shm
case ${1:-short} in
    short|pilot) python3 -B /src/ci/protect_trial.py "$out" "$@" ;;
    smoke|minute|onset|onset-smoke) python3 -B /src/ci/protect_group.py "$out" "$@" ;;
    *) exit 2 ;;
esac
