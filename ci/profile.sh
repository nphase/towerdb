#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Called in the Release build directory on a disposable eight-vCPU Linux host.
set -euo pipefail
scratch=$(mktemp -d "$1/profile.XXXXXXXX")
cmake -S ../previous -B old -DCMAKE_BUILD_TYPE=Release > old-build.log
cmake --build old -j4 --target towerd >> old-build.log
hz=$(getconf CLK_TCK)

ticks() {
  awk '{print $14 + $15}' "/proc/$pid/stat"
}

run() {
  local revision=$1 iteration=$2 bytes=$3 exe=./towerd start cpu elapsed
  local -a options=()
  case "$revision" in
    previous) exe=./old/towerd ;;
    default) ;;
    profile) options=(--profile-get) ;;
    short) options=(--profile-get --poll-us 500) ;;
    long) options=(--profile-get --poll-us 5000) ;;
    poll) options=(--poll-us 5000) ;;
    *) exit 2 ;;
  esac
  echo "CASE $revision $iteration $bytes"
  taskset -c 0-5 "$exe" --file "$scratch/$revision-$iteration-$bytes" --shards 4 --keys 8192 \
    --pages 32768 --direct --durability durable --overlap-reads --prefill "${options[@]}" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  for _ in {1..1200}; do
    kill -0 "$pid"
    if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
    sleep .05
  done
  kill -0 "$pid"
  test "$(redis-cli -p 6380 PING)" = PONG
  start=$(date +%s%N)
  cpu=$(ticks)
  taskset -c 6-7 timeout 120 ./latency 6380 4 3000 12 4096 "$bytes"
  cpu=$(( $(ticks) - cpu ))
  elapsed=$(( $(date +%s%N) - start ))
  awk -v t="$cpu" -v hz="$hz" -v ns="$elapsed" 'BEGIN { printf "server_millicpu:%.0f\n", t * 1e12 / (hz * ns) }'
  redis-cli -p 6380 INFO | grep -E '^(keys|rejected_commands|pages_read|pages_written|checkpoints|cache_mib|commit_generations|overlap_reads|gets_during_commit|commit_queue_stops|poll_us|profile_get|get_[a-z0-9_]+):'
  kill "$pid"
  wait "$pid"
  trap - EXIT
}
for rev in previous default profile short long poll; do run "$rev" 1 8192; done
for rev in profile long; do run "$rev" 1 128; done
for rev in long profile; do run "$rev" 2 128; done
for rev in poll long short profile default previous; do run "$rev" 2 8192; done
