#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build . -j4 --target towerd latency
for ms in 10 100; do
  ./towerd --file /tmp/interval-$ms --pages 16384 --keys 2048 --shards 4 --durability periodic --flush-ms "$ms" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  sleep .3
  echo "interval_ms=$ms"
  ./latency 6380 4 5000 10
  sleep .5
  redis-cli -p 6380 INFO
  kill "$pid"
  wait "$pid"
  trap - EXIT
done
