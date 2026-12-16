#!/bin/bash
# Called from the current build directory with a fresh scratch mount.
# Supply the baseline checkout at ../previous (d2e988d).
set -euo pipefail
scratch=$1
cmake -S ../previous -B old -DCMAKE_BUILD_TYPE=Release > /tmp/tower-old
cmake --build old -j4 --target towerd >> /tmp/tower-old
TMPDIR="$scratch" python3 -B ../tests/restart.py ./towerd ./latency --direct
run() {
  local revision=$1 mode=$2 iteration=$3
  local exe=./towerd
  if [[ "$revision" == old ]]; then exe=./old/towerd; fi
  local prefix="$scratch/$revision-$mode-$iteration"
  taskset -c 0-5 "$exe" --file "$prefix" --shards 4 --keys 8192 --pages 65536 --direct --durability "$mode" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  sleep .5
  kill -0 "$pid"
  echo "CASE $revision $mode $iteration"
  taskset -c 6-7 timeout 90 ./latency 6380 4 1000 12 4096 8192
  redis-cli -p 6380 INFO | grep -E '^(keys|rejected_commands|pages_read|pages_written|checkpoints):'
  sleep 2
  redis-cli -p 6380 INFO | grep '^pages_read:' | sed 's/^/idle_/'
  kill "$pid"
  wait "$pid"
  trap - EXIT
}
for mode in periodic durable; do
  run old "$mode" 1
  run new "$mode" 1
  run new "$mode" 2
  run old "$mode" 2
done
