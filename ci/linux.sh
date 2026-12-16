#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release "$@"
cmake --build . -j4
ctest --output-on-failure
if [[ $(uname -m) == aarch64 ]]; then
    (cd /src && CXX=g++ bash ci/arm-crc.sh && CXX=clang++ bash ci/arm-crc.sh)
fi
./engine_tests direct
python3 /src/tests/redis_compat.py ./towerd
./towerd --file /tmp/load --pages 32768 --keys 8192 --shards 2 --durability periodic &
pid=$!
trap 'kill "$pid" || true' EXIT
sleep .5
python3 /src/tools/load.py --rate 5000 --seconds 10
redis-cli -p 6380 INFO
