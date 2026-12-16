#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Called in the Release build directory on a disposable eight-vCPU Linux host.
set -euo pipefail
scratch=$(mktemp -d "$1/durable.XXXXXXXX")
cmake -S ../previous -B old -DCMAKE_BUILD_TYPE=Release > old-build.log
cmake --build old -j4 --target towerd >> old-build.log
TMPDIR="$scratch" python3 -B ../tests/restart.py ./towerd ./latency --direct --overlap-reads --prefill

run() {
  local revision=$1 iteration=$2 exe=./towerd start
  local -a options=()
  case "$revision" in
    previous) exe=./old/towerd ;;
    default) ;;
    overlap) options=(--overlap-reads) ;;
    prefill) options=(--prefill) ;;
    both) options=(--prefill --overlap-reads) ;;
    *) exit 2 ;;
  esac
  echo "CASE $revision $iteration"
  start=$(date +%s%N)
  taskset -c 0-5 "$exe" --file "$scratch/$revision-$iteration" --shards 4 --keys 8192 \
    --pages 32768 --direct --durability durable "${options[@]}" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  for _ in {1..1200}; do
    kill -0 "$pid"
    if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
    sleep .05
  done
  kill -0 "$pid"
  test "$(redis-cli -p 6380 PING)" = PONG
  echo "startup_ms=$(( ($(date +%s%N) - start) / 1000000 ))"
  taskset -c 6-7 timeout 120 ./latency 6380 4 3000 12 4096 8192
  redis-cli -p 6380 INFO | grep -E '^(keys|rejected_commands|pages_read|pages_written|checkpoints|cache_mib|commit_generations|overlap_reads|gets_during_commit|commit_queue_stops):'
  kill "$pid"
  wait "$pid"
  trap - EXIT
}
for rev in previous default overlap prefill both; do run "$rev" 1; done
for rev in both prefill overlap default previous; do run "$rev" 2; done
