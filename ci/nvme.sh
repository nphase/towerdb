#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
export PATH="/opt/spdk/scripts:$PATH"
nqn=nqn.2025-01.io.towerdb:test
memory=1024
size=128
case "${1:-}" in
  "") ;;
  --skew) memory=4096; size=3072 ;;
  --publication|--data) memory=5120; size=4096 ;;
  *) exit 2 ;;
esac
/opt/spdk/build/bin/nvmf_tgt --no-pci --no-huge -s "$memory" -m 0x2 > /tmp/target.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; tail -10 /tmp/target.log' EXIT
for _ in {1..100}; do if rpc.py rpc_get_methods > /dev/null 2>&1; then break; fi; sleep .1; done
rpc.py -t 10 nvmf_create_transport -t TCP
rpc.py bdev_malloc_create -b scratch "$size" 4096
rpc.py nvmf_create_subsystem "$nqn" -a -s TOWER0001
rpc.py nvmf_subsystem_add_ns "$nqn" scratch
rpc.py nvmf_subsystem_add_listener "$nqn" -t tcp -a 127.0.0.1 -s 4420
if [[ -n ${1:-} ]]; then
  transport="trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
  (
    ./towerd --nvme-tcp "$transport" --keys 8192 --initialize &
    server=$!
    trap 'kill "$server" 2>/dev/null || true' EXIT
    for _ in {1..100}; do
      kill -0 "$server"
      if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
      sleep .1
    done
    kill -0 "$server"
    test "$(redis-cli -p 6380 PING)" = PONG
    kill -TERM "$server"
    wait "$server"
    trap - EXIT
  )
  bash /src/ci/reactor.sh "$transport" "${1#--}"
  exit
fi
./disk_bench tcp "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
python3 -B /src/tests/nvme.py ./towerd "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"

# A dedicated temporary image lets both drivers verify the same committed bytes.
image=$(mktemp /tmp/towerdb-aio.XXXXXXXX)
truncate -s 64M "$image"
nqn=nqn.2025-01.io.towerdb:read-bench
rpc.py bdev_aio_create "$image" reads 4096
rpc.py nvmf_create_subsystem "$nqn" -a -s TOWER0002
rpc.py nvmf_subsystem_add_ns "$nqn" reads
rpc.py nvmf_subsystem_add_listener "$nqn" -t tcp -a 127.0.0.1 -s 4420
transport="trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
(
  ./towerd --nvme-tcp "$transport" --keys 1024 --initialize &
  server=$!
  trap 'kill "$server" 2>/dev/null || true' EXIT
  for _ in {1..100}; do
    kill -0 "$server"
    if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
    sleep .1
  done
  kill -0 "$server"
  ./latency 6380 2 100 1 128 8192
  kill -TERM "$server"
  wait "$server"
  trap - EXIT
)
before=$(sha256sum "$image")
tcp=$(./read_bench tcp "$transport" 128 8192 2048 | grep -E '^READ backend=tcp .*pages_read=6144 ')
echo "$tcp"
rpc.py nvmf_delete_subsystem "$nqn"
rpc.py bdev_aio_delete reads
direct=$(./read_bench direct "$image" 128 8192 2048 | grep -E '^READ backend=direct .*pages_read=6144 ')
echo "$direct"
[[ $tcp =~ generation=[0-9]+ && $direct =~ generation=[0-9]+ ]]
[[ $(grep -oE 'generation=[0-9]+' <<< "$tcp") == "$(grep -oE 'generation=[0-9]+' <<< "$direct")" ]]
[[ $(sha256sum "$image") == "$before" ]]
echo "SPDK and Linux recovered the same fixture without modifying it"

# Delay write completions on a separate RAM target to test socket ordering.
nqn=nqn.2025-01.io.towerdb:delay
rpc.py bdev_malloc_create -b delay_base 32 4096
rpc.py bdev_delay_create -b delay_base -d delayed -r 0 -t 0 -w 500000 -n 500000
rpc.py nvmf_create_subsystem "$nqn" -a -s TOWER0003
rpc.py nvmf_subsystem_add_ns "$nqn" delayed
rpc.py nvmf_subsystem_add_listener "$nqn" -t tcp -a 127.0.0.1 -s 4420
transport="trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
timeout 60 python3 -B /src/tests/nvme_delay.py ./towerd "$transport"
