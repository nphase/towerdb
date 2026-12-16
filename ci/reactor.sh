#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Benchmark an existing dedicated SPDK fixture. Run from the Release build directory.
# The caller owns initialization on blank scratch space. This overwrites bench:* keys.
set -euo pipefail
transport=${1:?supply the SPDK transport for a disposable TowerDB namespace}
backend=--nvme-pcie
if [[ $transport == "trtype:TCP "* ]]; then backend=--nvme-tcp; fi
hz=$(getconf CLK_TCK)
workload=()
ticks() { awk '{print $14 + $15}' "/proc/$pid/stat"; }

load() {
  local start cpu elapsed
  start=$(date +%s%N)
  cpu=$(ticks)
  taskset -c 6-7 timeout 90 ./latency 6380 "$1" "$2" 8 4096 8192 "${workload[@]}"
  cpu=$(( $(ticks) - cpu ))
  elapsed=$(( $(date +%s%N) - start ))
  awk -v t="$cpu" -v hz="$hz" -v ns="$elapsed" 'BEGIN { printf "server_millicpu:%.0f\n", t * 1e12 / (hz * ns) }'
  redis-cli -p 6380 INFO | grep -E '^(keys|rejected_commands|shards|checkpoints|overlap_reads|gets_during_commit|reactor_gets_completed_during_commit|commit_queue_stops|reactor_commands_deferred|reactor_queue_depth|reactor_queue_peak|reactor_(active|slot|drain|maintenance|command)_[a-z0-9_]+|async_commits|async_writes|async_data_writes|async_data_pages|reactor_gets_completed_during_data|cache_mib|cache_page_hits|cache_page_misses|commit_generations|reactor|read_depth|poll_us|async_read_full|async_gets|async_read_peak|profile_get|get_[a-z0-9_]+):'
}

run() {
  local -a options=()
  case "$1" in
    worker) ;;
    inline) options=(--reactor) ;;
    async) options=(--reactor --read-depth 8) ;;
    overlap|queued) options=(--reactor --read-depth 8 --overlap-reads) ;;
    overlap64|queued64) options=(--reactor --read-depth 8 --cache-mib 64 --overlap-reads) ;;
    data) options=(--reactor --read-depth 8 --overlap-reads --async-writes) ;;
    data64) options=(--reactor --read-depth 8 --cache-mib 64 --overlap-reads --async-writes) ;;
    cache4) options=(--reactor --read-depth 8 --cache-mib 4) ;;
    cache64) options=(--reactor --read-depth 8 --cache-mib 64) ;;
    poll) options=(--reactor --read-depth 8 --poll-us 1500) ;;
    *) exit 2 ;;
  esac
  echo "CASE $1 $2"
  taskset -c 0-3 ./towerd "$backend" "$transport" --durability durable --profile-get --keys 8192 "${options[@]}" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  for _ in {1..3600}; do
    kill -0 "$pid"
    if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
    sleep .05
  done
  kill -0 "$pid"
  test "$(redis-cli -p 6380 PING)" = PONG
  load 4 1000
  load 16 4500
  kill -TERM "$pid"
  wait "$pid"
  trap - EXIT
}
case "${2:-full}" in
  full) modes=(worker inline async poll) ;;
  pair) modes=(async worker) ;;
  publication) modes=(async overlap cache64 overlap64); workload=(128 90) ;;
  data)
    modes=(queued data queued64 data64)
    workload=(128 90)
    ;;
  skew) modes=(async cache4 cache64); workload=(128 90) ;;
  *) exit 2 ;;
esac
for mode in "${modes[@]}"; do run "$mode" 1; done
for ((i=${#modes[@]}-1;i>=0;i--)); do run "${modes[i]}" 2; done
