#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Run in the isolated SPDK test container with two read-only source mounts.
set -euo pipefail
order=(src before before src)
if [[ ${1:-} == --original-first ]]; then
    order=(before src src before)
    shift
fi
if [[ $# == 0 ]]; then set -- 4500; fi
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
for tree in before src; do
    cmake -S "/$tree" -B "/tmp/$tree" -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build "/tmp/$tree" -j5 --target towerd
done
cmake --build /tmp/src -j5 --target latency
hz=$(getconf CLK_TCK)
ticks() { awk '{print $14 + $15}' "/proc/$server/stat"; }

trial() (
    local tree=$1 dist=$2 rate=$3
    shift 3
    echo "CASE $tree $dist $rate"
    export PATH="/opt/spdk/scripts:$PATH"
    nqn=nqn.2025-01.io.towerdb:test
    /opt/spdk/build/bin/nvmf_tgt --no-pci --no-huge -s 1024 -m 0x2 > /tmp/target.log 2>&1 &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
    for _ in {1..100}; do
        kill -0 "$pid"
        if rpc.py rpc_get_methods > /dev/null 2>&1; then break; fi
        sleep .1
    done
    rpc.py -t 10 nvmf_create_transport -t TCP
    rpc.py bdev_malloc_create -b scratch 512 4096
    rpc.py nvmf_create_subsystem "$nqn" -a -s TOWER0001
    rpc.py nvmf_subsystem_add_ns "$nqn" scratch
    rpc.py nvmf_subsystem_add_listener "$nqn" -t tcp -a 127.0.0.1 -s 4420
    transport="trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
    taskset -c 0-3 "/tmp/$tree/towerd" --nvme-tcp "$transport" --keys 8192 --initialize \
        --durability durable --reactor --read-depth 8 --cache-mib 4 --overlap-reads --async-writes &
    server=$!
    trap 'kill "$server" "$pid" 2>/dev/null || true' EXIT
    for _ in {1..100}; do
        kill -0 "$server"
        if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
        sleep .05
    done
    test "$(redis-cli -p 6380 PING)" = PONG
    start=$(date +%s%N)
    cpu=$(ticks)
    taskset -c 6-7 timeout 60 /tmp/src/latency 6380 16 "$rate" 8 4096 8192 "$@"
    cpu=$(( $(ticks) - cpu ))
    elapsed=$(( $(date +%s%N) - start ))
    awk -v t="$cpu" -v hz="$hz" -v ns="$elapsed" 'BEGIN { printf "server_millicpu:%.0f\n", t * 1e12 / (hz * ns) }'
    info=$(redis-cli -p 6380 INFO | tr -d '\r')
    grep -E '^(keys|rejected_commands|cache_page_hits|cache_page_misses|async_gets|hardware_crc32c|profile_get|async_commits|checkpoints):' <<< "$info"
    grep -qx 'rejected_commands:0' <<< "$info"
    grep -qx 'keys:4096' <<< "$info"
    grep -qx 'profile_get:0' <<< "$info"
    kill -TERM "$server"
    wait "$server"
    kill -TERM "$pid"
    wait "$pid"
    trap - EXIT
)
for rate in "$@"; do
    for tree in "${order[@]}"; do trial "$tree" uniform "$rate"; done
    for tree in "${order[@]}"; do trial "$tree" hot "$rate" 128 90; done
done
