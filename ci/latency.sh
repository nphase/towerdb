#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
for mode in buffered periodic durable; do
  ./towerd --file /tmp/bench-$mode --pages 65536 --keys 8192 --shards 2 --durability "$mode" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  sleep .3
  echo "mode=$mode"
  ./latency 6380 4 5000 10
  redis-cli -p 6380 INFO
  kill "$pid"
  wait "$pid"
  trap - EXIT
done
