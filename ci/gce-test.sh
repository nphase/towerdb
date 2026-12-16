#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Test only on a fresh isolated VM with a new scratch local SSD.
set -euo pipefail
test "${TOWER_NEW_GCE_SCRATCH:-}" = format-new-ephemeral-ssd || exit 2
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq >/tmp/tower-install 2>&1
apt-get install -y -qq cmake g++ redis-tools >>/tmp/tower-install 2>&1
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release > /tmp/tower-build
cmake --build build -j6 >> /tmp/tower-build
cd build
ctest --output-on-failure
lsblk -o NAME,MODEL,SIZE,TYPE
disk=/dev/disk/by-id/google-local-nvme-ssd-0
test -b "$disk"
test -z "$(wipefs --noheadings --output TYPE "$disk")"
mkfs.ext4 -q "$disk"
mkdir /mnt/tower
mount -o noatime "$disk" /mnt/tower
if [[ "${TOWER_COMPARE:-0}" == profile ]]; then
  bash ../ci/profile.sh /mnt/tower
  umount /mnt/tower
  exit 0
fi
if [[ "${TOWER_COMPARE:-0}" == durable ]]; then
  bash ../ci/durable.sh /mnt/tower
  umount /mnt/tower
  exit 0
fi
if [[ "${TOWER_COMPARE:-0}" == 1 || "${TOWER_COMPARE:-0}" == cache ]]; then
  bash ../ci/readpath.sh /mnt/tower
  umount /mnt/tower
  exit 0
fi
./disk_bench direct /mnt/tower/baseline
for mode in buffered periodic durable; do
  taskset -c 0-5 ./towerd --file /mnt/tower/test-$mode --pages 131072 --keys 8192 --shards 4 --durability "$mode" &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  sleep .5
  echo "MODE_$mode"
  taskset -c 6-7 ./latency 6380 4 5000 10
  redis-cli -p 6380 INFO
  kill "$pid"
  wait "$pid"
  trap - EXIT
done
if [[ "${TOWER_STEADY:-0}" -gt 0 ]]; then
  taskset -c 0-5 ./towerd --file /mnt/tower/steady --pages 16384 --keys 2048 --shards 4 --durability periodic &
  pid=$!
  trap 'kill "$pid" || true' EXIT
  sleep .5
  echo "MODE_steady_periodic"
  taskset -c 6-7 ./latency 6380 4 5000 "$TOWER_STEADY"
  redis-cli -p 6380 INFO
  kill "$pid"
  wait "$pid"
  trap - EXIT
fi
umount /mnt/tower
